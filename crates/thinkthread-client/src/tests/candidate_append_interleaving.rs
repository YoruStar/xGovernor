use super::*;
use std::sync::{Mutex, OnceLock};
use tokio::sync::{mpsc, Semaphore};

tokio::task_local! {
    static DRIVER: usize;
}

struct Event {
    driver: usize,
    phase: &'static str,
    admission: JointAdmission,
    native: JointNativeIntent,
    error: Option<String>,
}
struct Schedule {
    seq: u32,
    events: mpsc::UnboundedSender<Event>,
    before: [Semaphore; 2],
    after: [Semaphore; 2],
}
fn schedules() -> &'static Mutex<BTreeMap<PathBuf, Arc<Schedule>>> {
    static SCHEDULES: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Schedule>>>> = OnceLock::new();
    SCHEDULES.get_or_init(Default::default)
}
struct Registration(PathBuf);
impl Drop for Registration {
    fn drop(&mut self) {
        schedules().lock().unwrap().remove(&self.0);
    }
}

pub(crate) async fn boundary(
    config: &ManagementConfig,
    admission: &JointAdmission,
    native: &JointNativeIntent,
    phase: &'static str,
    error: Option<String>,
) {
    let schedule = schedules()
        .lock()
        .unwrap()
        .get(&config.runtime_root)
        .cloned();
    let Some(schedule) = schedule else { return };
    if native.journal.as_ref().unwrap().seq != schedule.seq {
        return;
    }
    let driver = DRIVER.with(|driver| *driver);
    schedule
        .events
        .send(Event {
            driver,
            phase,
            admission: admission.clone(),
            native: native.clone(),
            error,
        })
        .unwrap();
    let gate = if phase == "before_append" {
        &schedule.before
    } else {
        &schedule.after
    };
    gate[driver].acquire().await.unwrap().forget();
}

async fn event(events: &mut mpsc::UnboundedReceiver<Event>, driver: usize, phase: &str) -> Event {
    let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.driver, driver);
    assert_eq!(event.phase, phase);
    event
}

async fn overlap(seq: u32, winner: usize) {
    let mut f = fixture();
    f.owner_timeout_ms = 30_000;
    let mut p = profile(&f);
    p.research_limits.wall_timeout_ms = 30_000;
    let router = f.router(p, true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = Arc::new(app(&f, &router, true));
    let (events, mut receiver) = mpsc::unbounded_channel();
    let schedule = Arc::new(Schedule {
        seq,
        events,
        before: std::array::from_fn(|_| Semaphore::new(0)),
        after: std::array::from_fn(|_| Semaphore::new(0)),
    });
    let key = f.configurations["A"].runtime_root.clone();
    assert!(schedules()
        .lock()
        .unwrap()
        .insert(key.clone(), schedule.clone())
        .is_none());
    let _registration = Registration(key);
    let request_app = application.clone();
    let request = tokio::spawn(DRIVER.scope(0, async move {
        request_app
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .map(|_| ())
    }));
    let first = event(&mut receiver, 0, "before_append").await;
    let recovery_app = application.clone();
    let recovery =
        tokio::spawn(DRIVER.scope(
            1,
            async move { recovery_app.reconcile_snapshot_intents().await },
        ));
    let second = event(&mut receiver, 1, "before_append").await;
    let identities = [first, second];
    let a = &identities[0].admission;
    let x = &identities[0].native;
    let y = &identities[1].native;
    assert_eq!(
        serde_json::to_value(a).unwrap(),
        serde_json::to_value(&identities[1].admission).unwrap()
    );
    assert_eq!(x.step, y.step);
    assert_eq!(x.method, y.method);
    assert_eq!(x.params, y.params);
    assert_eq!(x.digest, y.digest);
    assert_eq!(
        x.journal.as_ref().unwrap().target,
        y.journal.as_ref().unwrap().target
    );
    assert_ne!(x.operation_id, y.operation_id);
    assert_ne!(
        x.journal.as_ref().unwrap().domain_request_id,
        y.journal.as_ref().unwrap().domain_request_id
    );
    let repo = router.repository();
    let before = repo.get_joint_operation(a.clone()).await.unwrap();
    assert!(!before
        .operation
        .native
        .iter()
        .any(|(n, _)| n.step == x.step));
    assert!(before.operation.native.iter().all(|(_, o)| o
        .as_ref()
        .is_some_and(|o| o.state == NativeOperationState::Completed)));
    schedule.before[winner].add_permits(1);
    let accepted = event(&mut receiver, winner, "after_append").await;
    assert!(accepted.error.is_none());
    let loser = 1 - winner;
    schedule.before[loser].add_permits(1);
    let rejected = event(&mut receiver, loser, "after_append").await;
    let error = rejected.error.as_ref().unwrap();
    assert!(error.contains("candidate step changed"), "{error}");
    schedule.after[loser].add_permits(1);
    let (winner_task, loser_task) = if winner == 0 {
        (request, recovery)
    } else {
        (recovery, request)
    };
    let loser_error = tokio::time::timeout(Duration::from_secs(10), loser_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(loser_error, SessionDomainError::Conflict { ref message } if message == "candidate step changed")
    );
    let stored = repo.get_joint_operation(a.clone()).await.unwrap();
    let rows: Vec<_> = stored
        .operation
        .native
        .iter()
        .filter(|(n, _)| n.step == x.step)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, accepted.native);
    assert!(rows[0].1.is_none());
    assert!(stored.publication.is_none());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let fences: u64 = db
        .query_row(
            "SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder=?1",
            [&a.intent_id],
            |r| r.get(0),
        )
        .unwrap();
    let reserved: u64 = db
        .query_row(
            "SELECT count(*) FROM joint_reservations WHERE intent_id=?1 AND state='reserved'",
            [&a.intent_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fences, 2);
    assert_eq!(reserved, 1);
    let trace = mutations(&f);
    assert!(!trace.iter().any(
        |v| v["params"]["operationId"] == accepted.native.operation_id
            || v["params"]["operationId"] == rejected.native.operation_id
    ));
    eprintln!(
        "CANDIDATE_INTERLEAVING {}",
        json!({
            "seq":seq,"winner":(["request","recovery"][winner]),
            "admission":a,"accepted":accepted.native,"rejected":rejected.native,
            "append_error":error,"caller_error":loser_error.to_string(),
            "predecessors":before.operation.native,"stored":rows[0],
            "held_fences":fences,"reserved_checkpoints":reserved,"published":false,
            "sent_before_release":false
        })
    );
    drop(db);
    schedule.after[winner].add_permits(1);
    tokio::time::timeout(Duration::from_secs(15), winner_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let trace = mutations(&f);
    assert_eq!(
        trace
            .iter()
            .filter(|v| v["params"]["operationId"] == accepted.native.operation_id)
            .count(),
        1
    );
    assert_eq!(
        trace
            .iter()
            .filter(|v| v["params"]["operationId"] == rejected.native.operation_id)
            .count(),
        0
    );
    let published = repo.get_joint_operation(a.clone()).await.unwrap();
    assert!(published.publication.is_some());
    eprintln!(
        "CANDIDATE_INTERLEAVING_FINISHED {}",
        json!({
            "intent_id":a.intent_id,"winner_sends":1,"loser_sends":0,
            "published_after_winner_release":true
        })
    );
}

#[tokio::test]
async fn request_and_recovery_generate_different_fork_identities_before_append() {
    overlap(1, 0).await;
    overlap(1, 1).await;
}
#[tokio::test]
async fn request_and_recovery_generate_different_capture_identities_before_append() {
    overlap(3, 0).await;
    overlap(3, 1).await;
}

#[tokio::test]
async fn recovery_after_append_reuses_identity_and_rejects_the_stale_request() {
    for seq in [1, 3] {
        let mut f = fixture();
        f.owner_timeout_ms = 30_000;
        let mut p = profile(&f);
        p.research_limits.wall_timeout_ms = 30_000;
        let router = f.router(p, true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = Arc::new(app(&f, &router, true));
        let (events, mut receiver) = mpsc::unbounded_channel();
        let schedule = Arc::new(Schedule {
            seq,
            events,
            before: std::array::from_fn(|_| Semaphore::new(0)),
            after: std::array::from_fn(|_| Semaphore::new(0)),
        });
        let key = f.configurations["A"].runtime_root.clone();
        assert!(schedules()
            .lock()
            .unwrap()
            .insert(key.clone(), schedule.clone())
            .is_none());
        let _registration = Registration(key);
        let request_app = application.clone();
        let request = tokio::spawn(DRIVER.scope(0, async move {
            request_app
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
        }));
        let before = event(&mut receiver, 0, "before_append").await;
        schedule.before[0].add_permits(1);
        let accepted = event(&mut receiver, 0, "after_append").await;
        assert!(accepted.error.is_none());
        tokio::time::timeout(
            Duration::from_secs(15),
            DRIVER.scope(1, application.reconcile_snapshot_intents()),
        )
        .await
        .unwrap()
        .unwrap();
        let state = router
            .repository()
            .get_joint_operation(before.admission.clone())
            .await
            .unwrap();
        assert!(state.publication.is_some());
        assert!(receiver.try_recv().is_err());
        schedule.after[0].add_permits(1);
        let stale_error = tokio::time::timeout(Duration::from_secs(15), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(stale_error, SessionDomainError::Conflict { ref message } if message == "candidate owner changed")
        );
        let trace = mutations(&f);
        assert_eq!(
            trace
                .iter()
                .filter(|v| v["params"]["operationId"] == accepted.native.operation_id)
                .count(),
            1
        );
        let identities: Vec<_> = state
            .operation
            .native
            .iter()
            .filter(|(n, _)| n.step == accepted.native.step)
            .collect();
        assert_eq!(identities.len(), 1);
        assert_eq!(identities[0].0, accepted.native);
        eprintln!(
            "CANDIDATE_APPEND_CONTROL {}",
            json!({
                "seq":seq,"admission":before.admission,"stored":identities[0],
                "identity_count":1,"sends":1,"published":true,"recovery_generated_identity":false,
                "stale_request_error":stale_error.to_string()
            })
        );
    }
}
