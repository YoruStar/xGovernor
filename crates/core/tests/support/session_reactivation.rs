use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

struct Pause {
    entered: Semaphore,
    resume: Semaphore,
}
impl Default for Pause {
    fn default() -> Self {
        Self {
            entered: Semaphore::new(0),
            resume: Semaphore::new(0),
        }
    }
}
impl Pause {
    async fn wait(&self) {
        self.entered.add_permits(1);
        self.resume.acquire().await.unwrap().forget();
    }
    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self) {
        self.resume.add_permits(1);
    }
}

struct Repository {
    sqlite: Arc<SqliteSessionRepository>,
    failed_read: Pause,
    pause_failed: AtomicBool,
    idle_write: Pause,
    pause_write: AtomicBool,
    fail_get: AtomicBool,
    fail_save: AtomicUsize,
}
#[async_trait]
impl SessionRepository for Repository {
    async fn get(&self, id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        if self.fail_get.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        let record = self.sqlite.get(id).await?;
        if id == "A"
            && record
                .as_ref()
                .is_some_and(|r| r.status == SessionStatus::Failed)
            && self.pause_failed.swap(false, Ordering::SeqCst)
        {
            self.failed_read.wait().await;
        }
        Ok(record)
    }
    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        let activating = record.runtime_id == "A" && record.status == SessionStatus::Idle;
        let fault = if activating {
            self.fail_save.swap(0, Ordering::SeqCst)
        } else {
            0
        };
        if activating && self.pause_write.swap(false, Ordering::SeqCst) {
            self.idle_write.wait().await;
        }
        if fault == 1 {
            return Err(injected());
        }
        self.sqlite.save(record).await?;
        if fault == 2 {
            return Err(injected());
        }
        Ok(())
    }
    async fn list_active(
        &self,
        tenant: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        self.sqlite.list_active(tenant, limit).await
    }
    async fn quota_session_owners(&self) -> Result<HashMap<String, String>, SessionDomainError> {
        self.sqlite.quota_session_owners().await
    }
}
fn injected() -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: "injected repository failure".into(),
    }
}
#[derive(Default)]
struct Runtime {
    attachment: Pause,
    pause: AtomicBool,
    fail: AtomicUsize,
    calls: AtomicUsize,
    other_calls: AtomicUsize,
}
#[async_trait]
impl AgentRuntime for Runtime {
    fn runtime_kind(&self) -> &str {
        "test"
    }
    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        BTreeSet::new()
    }
    async fn start(
        &self,
        _: RuntimeStartRequest,
        _: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn stop(&self, _: &str) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn attach(&self, _: &str, _: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, id: &str) -> Result<bool, RuntimeError> {
        if id == "A" {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.pause.swap(false, Ordering::SeqCst) {
                self.attachment.wait().await;
            }
            if self
                .fail
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
                .is_ok()
            {
                return Err(RuntimeError::Internal {
                    message: "attachment failed".into(),
                });
            }
        } else {
            self.other_calls.fetch_add(1, Ordering::SeqCst);
        }
        Ok(true)
    }
    async fn submit_turn(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        CompletingRuntime::default().submit_turn(input).await
    }
    async fn answer_interaction(&self, _: RuntimeInteractionInput) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn cancel(&self, _: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}
struct Fixture {
    _dir: tempfile::TempDir,
    records: Arc<Repository>,
    runtime: Arc<Runtime>,
    app: SessionApplication,
    ctx: SecurityContext,
}
impl Fixture {
    async fn new(status: SessionStatus) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sqlite =
            Arc::new(SqliteSessionRepository::open(&dir.path().join("sessions.db")).unwrap());
        for id in ["A", "B", "C"] {
            let mut record = test_record();
            record.runtime_id = id.into();
            record.tenant_id = Some("tenant-a".into());
            record.status = if id == "A" {
                status
            } else {
                SessionStatus::Failed
            };
            sqlite.save(record).await.unwrap();
        }
        let records = Arc::new(Repository {
            sqlite,
            failed_read: Pause::default(),
            pause_failed: AtomicBool::new(false),
            idle_write: Pause::default(),
            pause_write: AtomicBool::new(false),
            fail_get: AtomicBool::new(false),
            fail_save: AtomicUsize::new(0),
        });
        let runtime = Arc::new(Runtime::default());
        let app = Self::build(records.clone(), runtime.clone());
        app.restore_tenant_session_counts().await.unwrap();
        Self {
            _dir: dir,
            records,
            runtime,
            app,
            ctx: quota_tenant_ctx(1),
        }
    }
    fn build(records: Arc<dyn SessionRepository>, runtime: Arc<Runtime>) -> SessionApplication {
        SessionApplication::new(
            runtime,
            test_provider_managers(),
            records,
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        )
    }
    async fn restored(&self) -> SessionApplication {
        // Open a new connection, so recovery uses durable data rather than the wrapper.
        let sqlite =
            Arc::new(SqliteSessionRepository::open(&self._dir.path().join("sessions.db")).unwrap());
        let app = Self::build(sqlite, self.runtime.clone());
        app.restore_tenant_session_counts().await.unwrap();
        app
    }
    async fn blocked(&self, app: &SessionApplication, id: &str) {
        let before = self.runtime.other_calls.load(Ordering::SeqCst);
        assert!(matches!(
            app.open(&self.ctx, open(id)).await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        assert_eq!(
            self.runtime.other_calls.load(Ordering::SeqCst),
            before,
            "quota must precede attachment side effects"
        );
    }
}
fn open(id: &str) -> SessionOpenRequest {
    serde_json::from_value(
        serde_json::json!({"runtime_id":id,"conversation_id":"test","sender_id":"test"}),
    )
    .unwrap()
}
async fn waiting<T>(task: &mut tokio::task::JoinHandle<T>) {
    assert!(tokio::time::timeout(Duration::from_millis(80), task)
        .await
        .is_err());
}

#[tokio::test]
async fn terminal_release_serializes_with_reactivation_and_restored_counts() {
    let f = Fixture::new(SessionStatus::Idle).await;
    f.records.pause_failed.store(true, Ordering::SeqCst);
    let mut events = f
        .app
        .submit_turn(
            &f.ctx,
            serde_json::from_value(serde_json::json!({"runtime_id":"A","text":"fail-for-quota"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .events
        .unwrap();
    f.records.failed_read.reached().await;
    let app = f.app.clone();
    let ctx = f.ctx.clone();
    let mut reactivate = tokio::spawn(async move { app.open(&ctx, open("A")).await });
    waiting(&mut reactivate).await;
    f.blocked(&f.app, "B").await;
    f.runtime.pause.store(true, Ordering::SeqCst);
    f.records.failed_read.release();
    f.runtime.attachment.reached().await;
    f.blocked(&f.app, "B").await;
    f.runtime.attachment.release();
    reactivate.await.unwrap().unwrap();
    while events.recv().await.is_some() {}
    f.blocked(&f.app, "B").await;
    f.blocked(&f.restored().await, "B").await;
    assert_eq!(
        f.records.sqlite.quota_session_owners().await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn concurrent_reactivations_do_not_release_another_requests_reservation() {
    let f = Fixture::new(SessionStatus::Failed).await;
    f.runtime.pause.store(true, Ordering::SeqCst);
    f.runtime.fail.store(1, Ordering::SeqCst);
    let app = f.app.clone();
    let ctx = f.ctx.clone();
    let first = tokio::spawn(async move {
        app.submit_turn(
            &ctx,
            serde_json::from_value(serde_json::json!({"runtime_id":"A","text":"retry"})).unwrap(),
        )
        .await
    });
    f.runtime.attachment.reached().await;
    let app = f.app.clone();
    let ctx = f.ctx.clone();
    let mut second = tokio::spawn(async move { app.open(&ctx, open("A")).await });
    waiting(&mut second).await;
    f.blocked(&f.app, "B").await;
    // Pause the second attachment as soon as the first relinquishes ownership.
    f.runtime.pause.store(true, Ordering::SeqCst);
    f.runtime.attachment.release();
    assert!(first.await.unwrap().is_err());
    f.runtime.attachment.reached().await;
    f.blocked(&f.app, "B").await;
    f.runtime.attachment.release();
    second.await.unwrap().unwrap();
    f.blocked(&f.app, "C").await;
    f.blocked(&f.restored().await, "B").await;
    assert_eq!(f.runtime.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn reactivation_errors_read_back_before_releasing_the_slot() {
    for fault in ["get", "save-before", "save-after"] {
        let f = Fixture::new(SessionStatus::Failed).await;
        f.runtime.pause.store(true, Ordering::SeqCst);
        let app = f.app.clone();
        let ctx = f.ctx.clone();
        let pending = tokio::spawn(async move { app.open(&ctx, open("A")).await });
        f.runtime.attachment.reached().await;
        f.blocked(&f.app, "B").await;
        match fault {
            "get" => f.records.fail_get.store(true, Ordering::SeqCst),
            "save-before" => f.records.fail_save.store(1, Ordering::SeqCst),
            _ => f.records.fail_save.store(2, Ordering::SeqCst),
        }
        f.runtime.attachment.release();
        assert!(pending.await.unwrap().is_err());
        let restored = f.restored().await;
        if fault == "save-after" {
            assert_eq!(
                f.records.get("A").await.unwrap().unwrap().status,
                SessionStatus::Idle
            );
            f.blocked(&f.app, "B").await;
            f.blocked(&restored, "B").await;
        } else {
            assert_eq!(
                f.records.get("A").await.unwrap().unwrap().status,
                SessionStatus::Failed
            );
            f.app.open(&f.ctx, open("B")).await.unwrap();
            restored.open(&f.ctx, open("B")).await.unwrap();
        }
    }
}

#[tokio::test]
async fn cancelled_reactivation_keeps_ownership_until_attachment_and_readback_finish() {
    let f = Fixture::new(SessionStatus::Failed).await;
    f.runtime.pause.store(true, Ordering::SeqCst);
    let app = f.app.clone();
    let ctx = f.ctx.clone();
    let cancelled = tokio::spawn(async move { app.open(&ctx, open("A")).await });
    f.runtime.attachment.reached().await;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    f.blocked(&f.app, "B").await;
    f.records.pause_failed.store(true, Ordering::SeqCst);
    f.runtime.attachment.release();
    f.records.failed_read.reached().await;
    assert_eq!(
        f.records.sqlite.get("A").await.unwrap().unwrap().status,
        SessionStatus::Failed
    );
    f.blocked(&f.app, "B").await;
    f.runtime.fail.store(1, Ordering::SeqCst);
    f.records.failed_read.release();
    // This waits for the cancelled worker's owned lock and durable readback.
    assert!(f.app.open(&f.ctx, open("A")).await.is_err());
    assert_eq!(
        f.records.get("A").await.unwrap().unwrap().status,
        SessionStatus::Failed
    );
    f.app.open(&f.ctx, open("B")).await.unwrap();
    f.blocked(&f.app, "C").await;
    f.blocked(&f.restored().await, "C").await;
}

#[tokio::test]
async fn cancellation_during_commit_keeps_the_durable_active_session_counted() {
    let f = Fixture::new(SessionStatus::Failed).await;
    f.records.pause_write.store(true, Ordering::SeqCst);
    let app = f.app.clone();
    let ctx = f.ctx.clone();
    let cancelled = tokio::spawn(async move { app.open(&ctx, open("A")).await });
    f.records.idle_write.reached().await;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    f.blocked(&f.app, "B").await;
    f.records.idle_write.release();
    // The next attachment cannot overtake the still-running commit.
    f.app.open(&f.ctx, open("A")).await.unwrap();
    assert_eq!(
        f.records.get("A").await.unwrap().unwrap().status,
        SessionStatus::Idle
    );
    f.blocked(&f.app, "B").await;
    f.blocked(&f.restored().await, "B").await;
}
