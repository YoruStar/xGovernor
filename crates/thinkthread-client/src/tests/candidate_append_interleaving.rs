use super::*;
use std::sync::{Mutex, OnceLock};
use tokio::sync::{mpsc, Semaphore};

struct Event {
    phase: &'static str,
    admission: JointAdmission,
    native: JointNativeIntent,
    error: Option<String>,
}
struct Schedule {
    seq: u32,
    events: mpsc::UnboundedSender<Event>,
    before: Semaphore,
    after: Semaphore,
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
    schedule
        .events
        .send(Event {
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
    gate.acquire().await.unwrap().forget();
}
async fn event(events: &mut mpsc::UnboundedReceiver<Event>, phase: &str) -> Event {
    let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.phase, phase);
    event
}
fn schedule(
    f: &Fixture,
    seq: u32,
) -> (Registration, Arc<Schedule>, mpsc::UnboundedReceiver<Event>) {
    let (events, receiver) = mpsc::unbounded_channel();
    let s = Arc::new(Schedule {
        seq,
        events,
        before: Semaphore::new(0),
        after: Semaphore::new(0),
    });
    let key = f.configurations["A"].runtime_root.clone();
    assert!(schedules()
        .lock()
        .unwrap()
        .insert(key.clone(), s.clone())
        .is_none());
    (Registration(key), s, receiver)
}
async fn published(
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
) -> JointOperationRecordV1 {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let s = repo.get_joint_operation(a.clone()).await.unwrap();
            if s.publication.is_some() {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn request_recovery_and_other_routers_share_one_candidate_driver() {
    for seq in [1, 3] {
        for cancel in [false, true] {
            let mut f = fixture();
            f.owner_timeout_ms = 30_000;
            let mut p = profile(&f);
            p.research_limits.wall_timeout_ms = 30_000;
            let router = f.router(p.clone(), true).unwrap();
            f.open(&router, "A", "source").await.unwrap();
            let application = Arc::new(app(&f, &router, true));
            let (_registration, schedule, mut receiver) = schedule(&f, seq);
            let request_app = application.clone();
            let request = tokio::spawn(async move {
                request_app
                    .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                    .await
            });
            let before = event(&mut receiver, "before_append").await;
            let repo = router.repository();
            let pending = repo
                .get_joint_operation(before.admission.clone())
                .await
                .unwrap()
                .operation;
            let other = f.router(p, true).unwrap();
            let recovery = app(&f, &other, true);
            for phase in ["before_append", "after_append"] {
                let (x, y) = tokio::join!(
                    application.reconcile_snapshot_intents(),
                    recovery.reconcile_snapshot_intents()
                );
                x.unwrap();
                y.unwrap();
                assert!(receiver.try_recv().is_err());
                assert_eq!(
                    mutations(&f)
                        .iter()
                        .filter(|v| v["params"]["operationId"] == before.native.operation_id)
                        .count(),
                    0
                );
                if phase == "before_append" {
                    schedule.before.add_permits(1);
                    let appended = event(&mut receiver, "after_append").await;
                    assert!(appended.error.is_none());
                    assert_eq!(appended.native, before.native);
                }
            }
            let source = pending
                .request
                .candidate
                .as_ref()
                .unwrap()
                .source_snapshot
                .clone();
            let busy = other
                .checkpoint(
                    pending.request.context.clone(),
                    source.clone(),
                    other.repository(),
                )
                .await
                .unwrap_err();
            assert!(matches!(busy, SessionDomainError::Unavailable { .. }));
            if cancel {
                request.abort();
            }
            schedule.after.add_permits(1);
            let done = published(&repo, &before.admission).await;
            if cancel {
                assert!(request.await.unwrap_err().is_cancelled());
            } else {
                request.await.unwrap().unwrap();
            }
            let count = mutations(&f).len();
            other
                .reconcile(pending.clone(), other.repository())
                .await
                .unwrap();
            let saved = other
                .checkpoint(pending.request.context, source, other.repository())
                .await
                .unwrap();
            assert!(
                matches!(done.publication,Some(JointPublication::Checkpoint{record}) if record==saved)
            );
            assert_eq!(count, mutations(&f).len());
            let sends = mutations(&f);
            let mut ids = BTreeSet::new();
            for call in &sends {
                assert!(ids.insert(call["params"]["operationId"].as_str().unwrap()));
            }
            assert_eq!(
                sends
                    .iter()
                    .filter(|v| v["params"]["operationId"] == before.native.operation_id)
                    .count(),
                1
            );
            eprintln!("single driver seq={seq} cancelled_waiter={cancel} recovery_busy=skipped sends=1 replay=original");
        }
    }
}

#[tokio::test]
async fn load_and_compensation_are_exclusive_during_native_waits() {
    for loading in [false, true] {
        let mut f = fixture();
        f.owner_timeout_ms = 30_000;
        let mut p = load_profile(&f);
        p.research_limits.wall_timeout_ms = 30_000;
        let router = f.router(p.clone(), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = Arc::new(app(&f, &router, true));
        let mut checkpoint_id = String::new();
        if loading {
            checkpoint_id = application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .unwrap()
                .checkpoint_id;
        }
        let mut fault = if loading {
            json!({"gate_method":"thinkthread.restore","gate_target":"child","release_gate_lock":true})
        } else {
            json!({"capture_field":"sessionFormat","capture_value":{"id":"different","version":1},"backing_only":true,"gate_method":"checkpoint.remove","gate_checkpoint_role":"proof","release_gate_lock":true})
        };
        // The fixture records the mutation before withholding its response.
        fault["drop_method"] = Value::Null;
        control(&f, fault);
        let gate = f.root.path().join("A/state.json.gate");
        std::fs::write(&gate, b"").unwrap();
        let call = application.clone();
        let request = tokio::spawn(async move {
            if loading {
                call.load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&checkpoint_id, "loaded"),
                )
                .await
                .map(|_| ())
            } else {
                call.checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                    .await
                    .map(|_| ())
            }
        });
        let marker = f.root.path().join("A/state.json.gate.reached");
        tokio::time::timeout(Duration::from_secs(10), async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let reached: Value = serde_json::from_slice(&std::fs::read(marker).unwrap()).unwrap();
        let original = reached["params"]["operationId"].as_str().unwrap();
        let calls = mutations(&f).len();
        let other = f.router(p, true).unwrap();
        let recovery = app(&f, &other, true);
        for _ in 0..2 {
            let (a, b) = tokio::join!(
                application.reconcile_snapshot_intents(),
                recovery.reconcile_snapshot_intents()
            );
            a.unwrap();
            b.unwrap();
        }
        assert_eq!(calls, mutations(&f).len());
        let pending = router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap();
        assert!(pending
            .iter()
            .any(|p| p.native.iter().any(|(n, _)| n.operation_id == original)));
        std::fs::remove_file(gate).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(15), request)
            .await
            .unwrap()
            .unwrap();
        if loading {
            result.unwrap();
        } else {
            assert!(result.is_err());
        }
        application.reconcile_snapshot_intents().await.unwrap();
        let sends = mutations(&f);
        assert_eq!(
            sends
                .iter()
                .filter(|v| v["params"]["operationId"] == original)
                .count(),
            1
        );
        assert!(router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
            .is_empty());
        eprintln!("candidate native wait loading={loading} recovery=skipped original_uuid={original} sends=1");
    }
}

#[tokio::test]
async fn permit_is_rechecked_after_waiting_for_the_original_driver() {
    let mut f = fixture();
    f.owner_timeout_ms = 30_000;
    let mut p = profile(&f);
    p.research_limits.wall_timeout_ms = 30_000;
    let router = f.router(p, true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let app = Arc::new(app(&f, &router, true));
    let (_registration, schedule, mut receiver) = schedule(&f, 3);
    let application = app.clone();
    let request = tokio::spawn(async move {
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
    });
    let before = event(&mut receiver, "before_append").await;
    let pending = router
        .repository()
        .get_joint_operation(before.admission.clone())
        .await
        .unwrap()
        .operation;
    schedule.before.add_permits(1);
    event(&mut receiver, "after_append").await;
    let repo = router.repository();
    let source = pending
        .request
        .candidate
        .as_ref()
        .unwrap()
        .source_snapshot
        .clone();
    let mut replay = Box::pin(router.checkpoint(pending.request.context, source, repo));
    tokio::select! {biased; result=&mut replay=>panic!("driver should be busy: {result:?}"), _=tokio::time::sleep(Duration::from_millis(50))=>{}}
    f.clock.0.store(1001, Ordering::SeqCst);
    schedule.after.add_permits(1);
    request.await.unwrap().unwrap();
    assert!(replay.await.is_err());
    assert!(published(&router.repository(), &before.admission)
        .await
        .publication
        .is_some());
}

#[tokio::test]
async fn recovery_drives_first_and_waiting_request_reads_the_original_publication() {
    let mut f = fixture();
    f.owner_timeout_ms = 30_000;
    let mut p = profile(&f);
    p.research_limits.wall_timeout_ms = 30_000;
    let router = f.router(p, true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = Arc::new(app(&f, &router, true));
    control(&f, json!({"drop_method":"checkpoint.create"}));
    assert!(application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    control(&f, json!({}));
    let pending = router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.request.candidate.is_some())
        .unwrap();
    let context = pending.request.context.clone();
    let source = pending
        .request
        .candidate
        .as_ref()
        .unwrap()
        .source_snapshot
        .clone();
    let (_registration, schedule, mut receiver) = schedule(&f, 1);
    let recovery = application.clone();
    let task = tokio::spawn(async move { recovery.reconcile_snapshot_intents().await });
    let before = event(&mut receiver, "before_append").await;
    schedule.before.add_permits(1);
    event(&mut receiver, "after_append").await;
    let repository = router.repository();
    let mut request = Box::pin(router.checkpoint(context, source, repository));
    tokio::select! {biased; r=&mut request=>panic!("recovery owns the driver: {r:?}"), _=tokio::time::sleep(Duration::from_millis(50))=>{}}
    schedule.after.add_permits(1);
    let saved = request.await.unwrap();
    task.await.unwrap().unwrap();
    let done = router
        .repository()
        .get_joint_operation(before.admission)
        .await
        .unwrap();
    assert!(matches!(done.publication,Some(JointPublication::Checkpoint{record}) if record==saved));
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["params"]["operationId"] == before.native.operation_id)
            .count(),
        1
    );
}

#[tokio::test]
async fn http_waiter_timeout_leaves_the_admitted_candidate_driver_running() {
    let mut f = fixture();
    f.owner_timeout_ms = 120_000;
    let mut p = profile(&f);
    p.research_limits.wall_timeout_ms = 120_000;
    let router = f.router(p, true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let http = xgovernor_server::create_router(
        xgovernor_server::SessionHttpState::new(application.clone()),
        Some(xgovernor_server::TokenTable::new(
            std::collections::HashMap::from([("synthetic-admin-bearer".into(), ctx)]),
        )),
        Some(Role::Admin),
        None,
    );
    let (_registration, schedule, mut receiver) = schedule(&f, 1);
    let request = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_secs(30),
            call(
                &http,
                "POST",
                "/api/v1/sessions/checkpoint",
                Some("synthetic-admin-bearer"),
                json!({"runtime_id":"source"}),
            ),
        )
        .await
    });
    let before = event(&mut receiver, "before_append").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    assert!(request.await.unwrap().is_err());
    application.reconcile_snapshot_intents().await.unwrap();
    assert!(receiver.try_recv().is_err());
    schedule.before.add_permits(1);
    event(&mut receiver, "after_append").await;
    schedule.after.add_permits(1);
    let done = published(&router.repository(), &before.admission).await;
    assert!(done.publication.is_some());
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["params"]["operationId"] == before.native.operation_id)
            .count(),
        1
    );
    eprintln!(
        "HTTP waiter deadline=30s admitted_driver=continued original_uuid={} sends=1",
        before.native.operation_id
    );
}

async fn recovery_compensation_precedes_waiting_request(loading: bool) {
    let mut f = fixture();
    f.owner_timeout_ms = 30_000;
    let mut p = load_profile(&f);
    p.research_limits.wall_timeout_ms = 30_000;
    let router = f.router(p.clone(), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = Arc::new(app(&f, &router, true));
    let saved = if loading {
        let saved = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap();
        router
            .repository()
            .get_joint_checkpoint(&saved.checkpoint_id)
            .await
            .unwrap()
    } else {
        None
    };
    control(
        &f,
        if loading {
            json!({"fail_method":"thinkthread.fork","fail_action":"live_fork","failure_code":"ChildDerivationFailed","drop_method":"thinkthread.fork"})
        } else {
            json!({"drop_method":"checkpoint.create"})
        },
    );
    let initial = if let Some(k) = &saved {
        application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&k.checkpoint_id, "loaded"),
            )
            .await
            .map(|_| ())
    } else {
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .map(|_| ())
    };
    assert!(matches!(
        initial,
        Err(SessionDomainError::Unavailable { .. })
    ));
    let repo = router.repository();
    let pending = repo
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| {
            if loading {
                p.request.candidate_load.is_some()
            } else {
                p.request.candidate.is_some()
            }
        })
        .unwrap();
    let gate = f.root.path().join("A/state.json.gate");
    std::fs::write(&gate, b"").unwrap();
    control(
        &f,
        if loading {
            json!({"gate_method":"thinkthread.stop","gate_target":"child","release_gate_lock":true})
        } else {
            json!({"capture_field":"sessionFormat","capture_value":{"id":"different","version":1},"backing_only":true,"gate_method":"checkpoint.remove","gate_checkpoint_role":"proof","release_gate_lock":true})
        },
    );
    let other = f.router(p, true).unwrap();
    let recovery_app = app(&f, &other, true);
    let recovery = tokio::spawn(async move { recovery_app.reconcile_snapshot_intents().await });
    let marker = gate.with_extension("gate.reached");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        repo.get_joint_operation(pending.admission.clone())
            .await
            .unwrap()
            .operation
            .stage,
        "compensating"
    );
    let replay = || {
        let context = pending.request.context.clone();
        let repo = repo.clone();
        let router = router.clone();
        let saved = saved.clone();
        let source = pending
            .request
            .candidate
            .as_ref()
            .map(|c| c.source_snapshot.clone());
        async move {
            if let Some(k) = saved {
                router
                    .load(
                        context,
                        k.clone(),
                        load_request(&k.checkpoint_id, "loaded"),
                        repo,
                    )
                    .await
                    .map(|_| ())
            } else {
                router
                    .checkpoint(context, source.unwrap(), repo)
                    .await
                    .map(|_| ())
            }
        }
    };
    let mut waiting = Box::pin(replay());
    tokio::select! {biased; r=&mut waiting=>panic!("recovery must own the driver: {r:?}"), _=tokio::time::sleep(Duration::from_millis(50))=>{}}
    std::fs::remove_file(gate).unwrap();
    assert!(matches!(
        waiting.await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    recovery.await.unwrap().unwrap();
    let done = repo
        .get_joint_operation(pending.admission.clone())
        .await
        .unwrap();
    assert_eq!(done.operation.stage, "compensated");
    assert!(done.publication.is_none());
    assert!(!repo
        .pending_joint_operations()
        .await
        .unwrap()
        .iter()
        .any(|p| p.admission.intent_id == pending.admission.intent_id));
    let found = repo
        .find_joint_operation(pending.admission.intent_id.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&found).unwrap(),
        serde_json::to_value(&done).unwrap()
    );
    assert!(repo
        .find_joint_operation("missing-intent".into())
        .await
        .unwrap()
        .is_none());
    let state = owned_snapshot::database(&f.root.path().join("db"));
    let calls = mutations(&f);
    for _ in 0..2 {
        assert!(matches!(
            replay().await,
            Err(SessionDomainError::Unavailable { .. })
        ));
        if let Some(k) = &saved {
            assert!(matches!(
                application
                    .load_checkpoint(
                        &SecurityContext::admin("operator"),
                        load_request(&k.checkpoint_id, "loaded")
                    )
                    .await,
                Err(SessionDomainError::Unavailable { .. })
            ));
        }
        application.reconcile_snapshot_intents().await.unwrap();
        assert_eq!(state, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(calls, mutations(&f));
    }
    // A different native identity remains a conflict even after compensation.
    let mut changed = done.operation.request.clone();
    changed.native[0].operation_id = uuid::Uuid::new_v4().to_string();
    changed.native[0]
        .journal
        .as_mut()
        .unwrap()
        .domain_request_id = format!("req-{}", changed.native[0].operation_id);
    changed.native[0].validate_candidate_identity().unwrap();
    assert!(matches!(
        repo.prepare_joint_operation(changed).await,
        Err(SessionDomainError::Conflict { message }) if message == "joint operation identity conflict"
    ));
    assert_eq!(state, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(calls, mutations(&f));
    // Synthetic terminal rows exercise the lookup independently of pending enumeration.
    for stage in ["published", "released", "settled"] {
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        db.execute(
            "UPDATE joint_operations SET stage=?1 WHERE id=?2",
            rusqlite::params![stage, pending.admission.intent_id],
        )
        .unwrap();
        drop(db);
        let terminal = owned_snapshot::database(&f.root.path().join("db"));
        assert_eq!(
            repo.find_joint_operation(pending.admission.intent_id.clone())
                .await
                .unwrap()
                .unwrap()
                .operation
                .stage,
            stage
        );
        assert!(matches!(
            replay().await,
            Err(SessionDomainError::Unavailable { .. })
        ));
        assert_eq!(
            terminal,
            owned_snapshot::database(&f.root.path().join("db"))
        );
        assert_eq!(calls, mutations(&f));
    }
    eprintln!("compensated replay loading={loading} waited=true public_same_runtime_retry={loading} new_mutations=0 durable_state=unchanged identity_conflict=retained all_terminal_stages=read");
}

#[tokio::test]
async fn checkpoint_waiter_reads_compensated_recovery_without_new_steps() {
    recovery_compensation_precedes_waiting_request(false).await;
}

#[tokio::test]
async fn load_same_runtime_retry_reads_compensated_recovery_without_new_steps() {
    recovery_compensation_precedes_waiting_request(true).await;
}
