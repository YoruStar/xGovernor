use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use agent_runtime_protocol::{
    AgentRuntime, RuntimeCancelRequest, RuntimeError, RuntimeEvent, RuntimeEventReceiver,
    RuntimeExecutionContext, RuntimeInteractionRequest as RuntimeInteractionInput,
    RuntimeStartRequest, RuntimeTurnRequest as RuntimeTurnInput,
};
use async_trait::async_trait;
use session_protocol::*;
use tokio::sync::{mpsc, Mutex};
use xgovernor_core::*;
use xgovernor_manager::InstanceManager;

use backend;

struct SnapshotLifecycle {
    local: Arc<backend::local::LocalProvider>,
    fail_snapshot_delete: bool,
    snapshot_deletes: Option<Arc<Mutex<Vec<String>>>>,
}

#[async_trait]
impl provider_protocol::ProviderLifecycle for SnapshotLifecycle {
    async fn create(
        &self,
        request: provider_protocol::ProviderCreateRequest,
    ) -> Result<provider_protocol::ProviderInstance, provider_protocol::ProviderControlError> {
        let mut instance = self.local.create(request).await?;
        instance
            .capabilities
            .lifecycle
            .insert(provider_protocol::ProviderCapability::Snapshot);
        Ok(instance)
    }

    async fn load(
        &self,
        request: provider_protocol::ProviderLoadRequest,
    ) -> Result<provider_protocol::ProviderInstance, provider_protocol::ProviderControlError> {
        self.create(provider_protocol::ProviderCreateRequest {
            backend_id: request.backend_id,
            owner_ref: request.owner_ref,
            reason: request.reason,
            resource_limits: request.resource_limits,
            provider_options: serde_json::json!({
                "workspace_root": std::env::current_dir().unwrap().to_string_lossy()
            }),
            correlation: request.correlation,
        })
        .await
    }

    async fn pause(
        &self,
        request: provider_protocol::ProviderPauseRequest,
    ) -> Result<provider_protocol::ProviderSnapshot, provider_protocol::ProviderControlError> {
        self.local.pause(request).await
    }

    async fn checkpoint(
        &self,
        request: provider_protocol::ProviderCheckpointRequest,
    ) -> Result<provider_protocol::ProviderSnapshot, provider_protocol::ProviderControlError> {
        Ok(provider_protocol::ProviderSnapshot {
            snapshot_id: provider_protocol::ProviderSnapshotId(format!(
                "{}-snapshot",
                request.instance_id
            )),
            provider: provider_protocol::ProviderKind("local".into()),
            source_instance_id: Some(request.instance_id),
            serialized_handle: None,
            metadata: serde_json::Value::Null,
            created_at_ms: 1,
        })
    }

    async fn delete(
        &self,
        request: provider_protocol::ProviderDeleteRequest,
    ) -> Result<provider_protocol::ProviderDeleteOutcome, provider_protocol::ProviderControlError>
    {
        if let Some(snapshot_id) = request.snapshot_id {
            if let Some(deletes) = &self.snapshot_deletes {
                deletes.lock().await.push(snapshot_id.0.clone());
            }
            if self.fail_snapshot_delete {
                return Err(provider_protocol::ProviderControlError::Transport {
                    message: "snapshot delete failed".into(),
                });
            }
            return Ok(provider_protocol::ProviderDeleteOutcome {
                backend_id: request.backend_id,
                provider: provider_protocol::ProviderKind("local".into()),
                instance_id: None,
                deleted: true,
                retained_snapshots: Vec::new(),
                deleted_snapshots: vec![snapshot_id],
                correlation: request.correlation,
            });
        }
        self.local.delete(request).await
    }

    async fn inspect(
        &self,
        request: provider_protocol::ProviderInspectRequest,
    ) -> Result<provider_protocol::ProviderInstanceStatus, provider_protocol::ProviderControlError>
    {
        self.local.inspect(request).await
    }

    async fn list_instances(
        &self,
    ) -> Result<Vec<provider_protocol::ProviderInstance>, provider_protocol::ProviderControlError>
    {
        self.local.list_instances().await
    }
}

fn snapshot_provider_managers(fail_snapshot_delete: bool) -> HashMap<String, Arc<InstanceManager>> {
    snapshot_provider_managers_with_deletes(fail_snapshot_delete, None)
}

fn snapshot_provider_managers_with_deletes(
    fail_snapshot_delete: bool,
    snapshot_deletes: Option<Arc<Mutex<Vec<String>>>>,
) -> HashMap<String, Arc<InstanceManager>> {
    use backend::{OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger};
    use provider_protocol::{ProviderKind, ProviderLifecycle};
    use xgovernor_manager::InstanceManagerConfig;

    let local = Arc::new(backend::local::LocalProvider::new());
    let lifecycle: Arc<dyn ProviderLifecycle> = Arc::new(SnapshotLifecycle {
        local: Arc::clone(&local),
        fail_snapshot_delete,
        snapshot_deletes,
    });
    let attach: Arc<dyn OperationAttach> = local;
    let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        SqliteProviderInstanceLedger::open_in_memory().expect("open test provider ledger"),
    );
    [(
        "local".to_string(),
        Arc::new(InstanceManager::new(
            lifecycle,
            attach,
            ledger,
            ProviderKind("local".into()),
            InstanceManagerConfig::new(100, 100),
        )),
    )]
    .into_iter()
    .collect()
}

async fn start_test_provider(providers: &HashMap<String, Arc<InstanceManager>>, runtime_id: &str) {
    providers["local"]
        .start_instance(
            runtime_id.into(),
            provider_protocol::BackendId("local".into()),
            "test".into(),
            serde_json::json!({
                "workspace_root": std::env::current_dir().unwrap().to_string_lossy()
            }),
        )
        .await
        .expect("start test provider instance");
}

fn test_provider_managers() -> HashMap<String, Arc<InstanceManager>> {
    use backend::local::LocalProvider;
    use backend::{OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger};
    use provider_protocol::{ProviderKind, ProviderLifecycle};
    use xgovernor_manager::InstanceManagerConfig;

    let provider = Arc::new(LocalProvider::new());
    let lifecycle: Arc<dyn ProviderLifecycle> = provider.clone();
    let attach: Arc<dyn OperationAttach> = provider;
    let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        SqliteProviderInstanceLedger::open_in_memory().expect("open test provider ledger"),
    );
    [(
        "local".to_string(),
        Arc::new(InstanceManager::new(
            lifecycle,
            attach,
            ledger,
            ProviderKind("local".into()),
            InstanceManagerConfig::new(100, 100),
        )),
    )]
    .into_iter()
    .collect()
}

fn admin_ctx() -> SecurityContext {
    SecurityContext::admin("test")
}

fn tenant_ctx() -> SecurityContext {
    SecurityContext::tenant("tenant-a", "test")
}

/// Shared `list_active` logic for the in-memory test doubles below
/// ([`MemoryRepository`], [`MapRepository`]) so each one only has to
/// supply its records; the filter/sort/cap semantics stay in one place
/// rather than being duplicated per double.
fn select_active(
    records: impl Iterator<Item = SessionRecord>,
    tenant_id: Option<&str>,
    limit: usize,
) -> SessionListPage {
    let mut matching: Vec<SessionRecord> = records
        .filter(|record| {
            matches!(
                record.status,
                SessionStatus::Opening
                    | SessionStatus::Idle
                    | SessionStatus::Running
                    | SessionStatus::Paused
            )
        })
        .filter(|record| match tenant_id {
            None => true,
            Some(id) => record.tenant_id.as_deref() == Some(id),
        })
        .collect();
    matching.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));
    let total_active = matching.len() as u32;
    matching.truncate(limit);
    SessionListPage {
        sessions: matching,
        total_active,
    }
}

struct EmptyRepository;

#[async_trait]
impl SessionRepository for EmptyRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(Some(test_record()))
    }

    async fn save(&self, _record: SessionRecord) -> Result<(), SessionDomainError> {
        Ok(())
    }

    async fn list_active(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: Vec::new(),
            total_active: 0,
        })
    }
}

fn test_record() -> SessionRecord {
    SessionRecord {
        execution_backing: Default::default(),
        runtime_id: "runtime-1".into(),
        conversation_id: "conversation-1".into(),
        sender_id: "sender-1".into(),
        status: xgovernor_core::SessionStatus::Idle,
        created_at_ms: 1,
        updated_at_ms: 1,
        workspace: xgovernor_core::WorkspaceFacts {
            workspace_id: "workspace-1".into(),
            root: ".".into(),
            access: xgovernor_core::WorkspaceAccess::ReadWrite,
            revision: None,
            metadata: serde_json::Value::Null,
        },
        isolation: xgovernor_core::IsolationFacts {
            boundary: xgovernor_core::IsolationBoundary::Host,
            workspace_access: xgovernor_core::WorkspaceAccess::ReadWrite,
            network: xgovernor_core::NetworkIsolation::None,
            metadata: serde_json::json!({"backend_id": "local"}),
        },
        capabilities: xgovernor_core::EffectiveCapabilities {
            sandbox: Default::default(),
            runtime: [
                xgovernor_core::RuntimeCapability::ModelOverride,
                xgovernor_core::RuntimeCapability::ReasoningControl,
                xgovernor_core::RuntimeCapability::Interaction,
            ]
            .into_iter()
            .collect(),
        },
        runtime: xgovernor_core::OpaqueRuntimeState {
            runtime_kind: "test".into(),
            schema_version: 1,
            state: serde_json::Value::Null,
        },
        llm: None,
        lease: None,
        lineage: None,
        last_error: None,
        tenant_id: None,
        created_by: "test".to_string(),
    }
}

struct FixedTurnId;

impl TurnIdGenerator for FixedTurnId {
    fn next_turn_id(&self) -> String {
        "turn-fixed".into()
    }
}

impl RuntimeIdGenerator for FixedTurnId {
    fn next_runtime_id(&self) -> String {
        "runtime-fixed".into()
    }
}

impl Clock for FixedTurnId {
    fn now_ms(&self) -> u64 {
        42
    }
}

struct UnusedEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for UnusedEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        unreachable!("turn submission does not normalize an open request")
    }
}

struct TestEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for TestEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        Ok(NormalizedSessionEnvironment {
            workspace: xgovernor_core::WorkspaceFacts {
                workspace_id: "workspace-normalized".into(),
                root: std::env::current_dir()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                access: xgovernor_core::WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: xgovernor_core::IsolationFacts {
                boundary: xgovernor_core::IsolationBoundary::Container,
                workspace_access: xgovernor_core::WorkspaceAccess::ReadWrite,
                network: xgovernor_core::NetworkIsolation::Restricted,
                metadata: serde_json::Value::Null,
            },
            sandbox_capabilities: [xgovernor_core::SandboxCapability::Exec]
                .into_iter()
                .collect(),
            llm: None,
            lease: None,
        })
    }
}

struct SnapshotTestEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for SnapshotTestEnvironment {
    async fn normalize(
        &self,
        ctx: &SecurityContext,
        request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        let mut normalized = TestEnvironment.normalize(ctx, request).await?;
        normalized
            .sandbox_capabilities
            .insert(SandboxCapability::Snapshot);
        Ok(normalized)
    }
}

/// Simulates a buggy normalizer that ignores `ctx` entirely and always
/// grants a host isolation boundary — i.e. it does *not* call
/// `enforce_workspace_axiom` itself. Used to prove the fail-closed second
/// gate in `SessionApplication::open` (§0/§7 step 2) rejects a tenant
/// session on its own, without depending on the normalizer having gotten
/// the `(role, workspace, provider)` check right.
struct BuggyHostBoundaryEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for BuggyHostBoundaryEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        Ok(NormalizedSessionEnvironment {
            workspace: xgovernor_core::WorkspaceFacts {
                workspace_id: "workspace-buggy".into(),
                root: std::env::current_dir()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                access: xgovernor_core::WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: xgovernor_core::IsolationFacts {
                boundary: xgovernor_core::IsolationBoundary::Host,
                workspace_access: xgovernor_core::WorkspaceAccess::ReadWrite,
                network: xgovernor_core::NetworkIsolation::None,
                metadata: serde_json::Value::Null,
            },
            sandbox_capabilities: [xgovernor_core::SandboxCapability::Exec]
                .into_iter()
                .collect(),
            llm: None,
            lease: None,
        })
    }
}

#[derive(Default)]
struct MemoryRepository(Mutex<Option<SessionRecord>>);

#[async_trait]
impl SessionRepository for MemoryRepository {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(self
            .0
            .lock()
            .await
            .clone()
            .filter(|record| record.runtime_id == runtime_id))
    }

    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        *self.0.lock().await = Some(record);
        Ok(())
    }

    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(select_active(
            self.0.lock().await.clone().into_iter(),
            tenant_id,
            limit,
        ))
    }
}

#[derive(Default)]
struct CompletingRuntime {
    started: Mutex<Option<RuntimeStartRequest>>,
    submitted: Mutex<Option<RuntimeTurnInput>>,
    stopped: Mutex<bool>,
}

#[async_trait]
impl AgentRuntime for CompletingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        *self.started.lock().await = Some(request);
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        *self.stopped.lock().await = true;
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let fail = input.text == "fail-for-quota";
        *self.submitted.lock().await = Some(input);
        let (tx, rx) = mpsc::channel(2);
        tx.send(if fail {
            RuntimeEvent::Failed {
                error: agent_runtime_protocol::RuntimeFailure {
                    code: "injected".into(),
                    message: "injected failure".into(),
                    retryable: false,
                    details: serde_json::Value::Null,
                },
                usage: SessionUsage::default(),
            }
        } else {
            RuntimeEvent::Completed {
                outcome: session_protocol::SessionTurnOutcome::Complete,
                usage: SessionUsage::default(),
            }
        })
        .await
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn receipt_and_stream_share_the_server_assigned_turn_id() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let submission = application
        .submit_turn(
            &admin_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(submission.receipt.turn_id, "turn-fixed");
    assert_eq!(
        submission.receipt.accepted_kind,
        SessionAcceptedInputKind::Turn
    );
    let mut events = submission.events.expect("new turn carries an event stream");
    let event = events.recv().await.unwrap();
    let event = serde_json::to_value(event).unwrap();
    assert_eq!(event["runtime_id"], submission.receipt.runtime_id);
    assert_eq!(event["turn_id"], submission.receipt.turn_id);
    assert_eq!(event["kind"], "turn_completed");
}

#[tokio::test]
async fn open_normalizes_intent_and_persists_opaque_runtime_state() {
    let repository = Arc::new(MemoryRepository::default());
    let runtime = Arc::new(CompletingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let response = application
        .open(
            &admin_ctx(),
            SessionOpenRequest {
                runtime_id: None,
                runtime_kind: None,
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: Default::default(),
                llm: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();

    assert_eq!(response.runtime_id, "runtime-fixed");
    assert_eq!(response.runtime_kind, "test");
    assert_eq!(response.workspace.workspace_id, "workspace-normalized");
    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(stored.runtime.runtime_kind, "test");
    assert_eq!(stored.runtime.schema_version, 1);
    assert_eq!(stored.runtime.state, serde_json::Value::Null);
    let started = runtime.started.lock().await.clone().unwrap();
    assert_eq!(started.conversation_id, "conversation");
    assert_eq!(started.sender_id, "sender");
}

#[tokio::test]
async fn runtime_registry_uses_default_and_explicit_kinds() {
    #[derive(Default)]
    struct XiaooTestRuntime(CompletingRuntime);

    #[async_trait]
    impl AgentRuntime for XiaooTestRuntime {
        fn runtime_kind(&self) -> &str {
            "xiaoo"
        }
        fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
            BTreeSet::new()
        }
        async fn start(
            &self,
            request: RuntimeStartRequest,
            context: RuntimeExecutionContext,
        ) -> Result<(), RuntimeError> {
            self.0.start(request, context).await
        }
        async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
            self.0.stop(runtime_id).await
        }
        async fn attach(
            &self,
            runtime_id: &str,
            context: RuntimeExecutionContext,
        ) -> Result<(), RuntimeError> {
            self.0.attach(runtime_id, context).await
        }
        async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
            Ok(true)
        }
        async fn submit_turn(
            &self,
            input: RuntimeTurnInput,
        ) -> Result<RuntimeEventReceiver, RuntimeError> {
            self.0.submit_turn(input).await
        }
        async fn answer_interaction(
            &self,
            input: RuntimeInteractionInput,
        ) -> Result<(), RuntimeError> {
            self.0.answer_interaction(input).await
        }
        async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
            self.0.cancel(request).await
        }
    }

    let pi = Arc::new(CompletingRuntime::default());
    let xiaoo = Arc::new(XiaooTestRuntime::default());
    let application = SessionApplication::with_runtime_registry(
        "test",
        [
            RuntimeRegistration::new(
                pi.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
            RuntimeRegistration::new(
                xiaoo.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
        ],
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
    )
    .unwrap();

    application
        .open(&admin_ctx(), open_request(Default::default()))
        .await
        .unwrap();
    assert!(pi.started.lock().await.is_some());

    let unknown = application
        .open(
            &admin_ctx(),
            SessionOpenRequest {
                runtime_id: Some("other".into()),
                runtime_kind: Some("unknown".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(unknown, SessionDomainError::InvalidRequest { .. }));

    // Use a separate repository so the fixed id from the default-open
    // branch cannot trigger re-attach instead of a fresh explicit open.
    let explicit = SessionApplication::with_runtime_registry(
        "test",
        [
            RuntimeRegistration::new(pi, test_provider_managers(), Arc::new(TestEnvironment)),
            RuntimeRegistration::new(
                xiaoo.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
        ],
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
    )
    .unwrap();
    explicit
        .open(
            &admin_ctx(),
            SessionOpenRequest {
                runtime_kind: Some("xiaoo".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap();
    assert!(xiaoo.0.started.lock().await.is_some());
}

fn open_request(workspace: session_protocol::WorkspaceSpec) -> SessionOpenRequest {
    SessionOpenRequest {
        runtime_id: None,
        runtime_kind: None,
        conversation_id: "conversation".into(),
        sender_id: "sender".into(),
        workspace,
        deployment: Default::default(),
        requested_capabilities: Default::default(),
        llm: None,
        ext: [(
            "test".to_string(),
            serde_json::json!({"backend_id": "local"}),
        )]
        .into_iter()
        .collect(),
        lease: Default::default(),
    }
}

/// §0/§7 step 2, enforcement point 2: the fail-closed assertion in
/// `open()` must reject a non-admin session even when the normalizer
/// itself never checks `ctx` — this is the whole point of it being a
/// second, independent gate rather than trusting the normalizer alone.
#[tokio::test]
async fn open_fails_closed_when_a_buggy_normalizer_grants_host_boundary_to_a_tenant() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(BuggyHostBoundaryEnvironment),
        Arc::new(FixedTurnId),
    );
    let error = application
        .open(&tenant_ctx(), open_request(Default::default()))
        .await
        .unwrap_err();
    assert!(matches!(error, SessionDomainError::InvalidRequest { .. }));
}

/// Same buggy normalizer, but an admin caller must still go through —
/// the fail-closed gate only fires for non-admin `ctx`, admin keeps its
/// "百无禁忌" bypass (`docs/tenancy_design.md` §0).
#[tokio::test]
async fn open_still_succeeds_for_admin_even_with_a_host_boundary_normalizer() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(BuggyHostBoundaryEnvironment),
        Arc::new(FixedTurnId),
    );
    application
        .open(&admin_ctx(), open_request(Default::default()))
        .await
        .unwrap();
}

/// The second half of the §0 invariant — `workspace 来源 ≠ LocalPath` —
/// fires independently of the isolation-boundary check above, even when
/// the normalizer (here `TestEnvironment`, `Container` boundary) got the
/// boundary right.
#[tokio::test]
async fn open_fails_closed_when_a_tenant_requests_a_local_path_workspace() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let error = application
        .open(
            &tenant_ctx(),
            open_request(session_protocol::WorkspaceSpec::LocalPath {
                path: "/etc".into(),
            }),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, SessionDomainError::InvalidRequest { .. }));
}

// --- enforce_workspace_axiom (§5.4 triple) -----------------------------

#[test]
fn axiom_admin_passes_regardless_of_workspace_or_provider() {
    let workspace = session_protocol::WorkspaceSpec::LocalPath {
        path: "/etc".into(),
    };
    assert!(enforce_workspace_axiom(&admin_ctx(), &workspace, false).is_ok());
    assert!(enforce_workspace_axiom(&admin_ctx(), &workspace, true).is_ok());
}

#[test]
fn axiom_tenant_on_a_non_sandbox_provider_is_always_rejected() {
    let local = session_protocol::WorkspaceSpec::LocalPath {
        path: "/etc".into(),
    };
    let git = session_protocol::WorkspaceSpec::Git {
        url: "https://example.com/repo.git".into(),
        reference: None,
        subdirectory: None,
    };
    assert!(enforce_workspace_axiom(&tenant_ctx(), &local, false).is_err());
    assert!(enforce_workspace_axiom(&tenant_ctx(), &git, false).is_err());
    assert!(enforce_workspace_axiom(&tenant_ctx(), &Default::default(), false).is_err());
}

#[test]
fn axiom_tenant_on_a_sandbox_provider_requires_git() {
    let local = session_protocol::WorkspaceSpec::LocalPath {
        path: "/etc".into(),
    };
    assert!(enforce_workspace_axiom(&tenant_ctx(), &local, true).is_err());
    assert!(enforce_workspace_axiom(&tenant_ctx(), &Default::default(), true).is_err());
}

#[test]
fn axiom_tenant_git_over_https_with_no_embedded_credentials_is_allowed() {
    let git = session_protocol::WorkspaceSpec::Git {
        url: "https://example.com/org/repo.git".into(),
        reference: Some("main".into()),
        subdirectory: None,
    };
    assert!(enforce_workspace_axiom(&tenant_ctx(), &git, true).is_ok());
}

#[test]
fn axiom_tenant_git_rejects_non_https_schemes() {
    for url in [
        "http://example.com/repo.git",
        "ssh://git@example.com/repo.git",
        "git://example.com/repo.git",
        "file:///etc/passwd",
    ] {
        let git = session_protocol::WorkspaceSpec::Git {
            url: url.into(),
            reference: None,
            subdirectory: None,
        };
        assert!(
            enforce_workspace_axiom(&tenant_ctx(), &git, true).is_err(),
            "expected {url} to be rejected"
        );
    }
}

#[test]
fn axiom_tenant_git_rejects_embedded_credentials() {
    let git = session_protocol::WorkspaceSpec::Git {
        url: "https://user:secret@example.com/repo.git".into(),
        reference: None,
        subdirectory: None,
    };
    assert!(enforce_workspace_axiom(&tenant_ctx(), &git, true).is_err());
}

#[tokio::test]
async fn capability_gate_rejects_before_runtime_submission() {
    let mut record = test_record();
    record.capabilities.runtime.clear();
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(record))));
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let error = application
        .submit_turn(
            &admin_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: Some(Default::default()),
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .err()
        .expect("missing model override capability must fail");
    assert!(matches!(
        error,
        SessionDomainError::UnsupportedCapability { capability, .. }
            if capability == "model_override"
    ));
}

#[tokio::test]
async fn turn_entry_is_projected_to_the_runtime_adapter() {
    let runtime = Arc::new(CompletingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    application
        .submit_turn(
            &admin_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: session_protocol::SessionEntryContext {
                    entry_kind: Some("channel".into()),
                    instance_id: Some("feishu-tenant-1".into()),
                    message_id: Some("message-1".into()),
                    reply_to_message_id: Some("message-0".into()),
                },
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();

    let input = runtime.submitted.lock().await.clone().unwrap();
    assert_eq!(input.entry.kind.as_deref(), Some("channel"));
    assert_eq!(input.entry.instance_id.as_deref(), Some("feishu-tenant-1"));
    assert_eq!(input.entry.message_id.as_deref(), Some("message-1"));
    assert_eq!(
        input.entry.reply_to_message_id.as_deref(),
        Some("message-0")
    );
}

// -- Phase 2: lease-gated close/detach/heartbeat/cancel, and fork --------

/// An `AgentRuntime` that overrides `export_state` (unlike
/// `CompletingRuntime`), so `fork`'s happy path can be exercised without
/// stubbing out the entire adapter surface.
#[derive(Default)]
struct ForkableRuntime {
    started: Mutex<Option<RuntimeStartRequest>>,
}

#[async_trait]
impl AgentRuntime for ForkableRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        [agent_runtime_protocol::RuntimeCapability::StateExport]
            .into_iter()
            .collect()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        *self.started.lock().await = Some(request);
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        unreachable!("the fork tests never submit a turn")
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn export_state(&self, _runtime_id: &str) -> Result<OpaqueRuntimeState, RuntimeError> {
        Ok(OpaqueRuntimeState {
            runtime_kind: "forkable".into(),
            schema_version: 1,
            state: serde_json::json!({"turns": 3}),
        })
    }
}

#[tokio::test]
async fn submit_turn_rejects_when_another_client_holds_the_lease() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    let error = application
        .submit_turn(
            &admin_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: SessionLeaseClaim {
                    client_id: Some("client-b".into()),
                    ..Default::default()
                },
            },
        )
        .await
        .err()
        .expect("a different client's turn submission must be rejected");
    assert!(matches!(
        error,
        SessionDomainError::LeaseConflict { holder_client_id, .. }
            if holder_client_id.as_deref() == Some("client-a")
    ));
}

#[tokio::test]
async fn close_rejects_when_another_client_holds_the_lease() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    let error = application
        .close(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("a different client's close must be rejected");
    assert!(matches!(error, SessionDomainError::LeaseConflict { .. }));
}

#[tokio::test]
async fn close_by_the_lease_holder_stops_the_runtime_and_tombstones_the_record() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let runtime = Arc::new(CompletingRuntime::default());
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .close(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("the lease holder's close must succeed");
    assert_eq!(response.status, SessionLifecycleStatus::Closed);
    assert!(*runtime.stopped.lock().await, "close must stop the runtime");

    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(
        stored.status,
        xgovernor_core::SessionStatus::Closed,
        "close tombstones the record instead of deleting it"
    );
    assert!(
        lease_table.check_holder("runtime-1", None).await.is_ok(),
        "close must remove the lease so a later open starts clean"
    );
}

#[tokio::test]
async fn close_by_a_new_client_succeeds_once_the_prior_holders_lease_goes_stale() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::with_stale_threshold_ms(0));
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    // `close` uses `check_holder` (read-only): a stale prior holder must
    // not block a new client, mirroring
    // `session_lease::check_holder_does_not_take_over_stale_lease`.
    let response = application
        .close(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .expect("a stale prior holder must not block a new client's close");
    assert_eq!(response.status, SessionLifecycleStatus::Closed);
}

#[tokio::test]
async fn detach_releases_only_the_callers_own_lease_and_leaves_the_runtime_running() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let runtime = Arc::new(CompletingRuntime::default());
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    // A different client's detach is a no-op (matches
    // `SessionLeaseTable::detach`'s "only releases self lease" contract).
    application
        .detach(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .expect("detach must succeed even when the caller does not hold the lease");
    assert!(
        lease_table
            .check_holder("runtime-1", Some("client-b"))
            .await
            .is_err(),
        "client-a must still hold the lease"
    );

    let response = application
        .detach(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("the holder's detach must succeed");
    assert_eq!(response.status, SessionLifecycleStatus::Idle);
    assert!(
        lease_table.check_holder("runtime-1", None).await.is_ok(),
        "lease must be released after detach"
    );
    assert!(
        !*runtime.stopped.lock().await,
        "detach must not stop the runtime"
    );
}

#[tokio::test]
async fn open_rejects_an_explicitly_empty_runtime_id() {
    // `runtime_id: None` is filled from the generator; an explicit `Some("")`
    // used to be taken at face value and persisted, which is how a row with
    // `runtime_id = ''` gets into the database in the first place. An empty id
    // can never name a real session.
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );

    let error = application
        .open(
            &admin_ctx(),
            SessionOpenRequest {
                runtime_id: Some(String::new()),
                runtime_kind: None,
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: Default::default(),
                llm: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .err()
        .expect("an explicitly empty runtime_id must be rejected");
    assert!(
        matches!(error, SessionDomainError::InvalidRequest { .. }),
        "expected InvalidRequest for an empty runtime_id, got {error:?}"
    );
}

#[tokio::test]
async fn heartbeat_without_lease_enforcement_is_a_no_op_accept() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let response = application
        .heartbeat(&admin_ctx(), "runtime-1", SessionLeaseClaim::default())
        .await
        .expect("heartbeat must be accepted when lease enforcement is off");
    assert!(response.accepted);
    assert_eq!(response.lease_expires_at_ms, None);
}

#[tokio::test]
async fn heartbeat_requires_a_client_id_when_lease_enforcement_is_on() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(Arc::new(SessionLeaseTable::new()));

    let error = application
        .heartbeat(&admin_ctx(), "runtime-1", SessionLeaseClaim::default())
        .await
        .err()
        .expect("an anonymous heartbeat must be rejected once lease enforcement is on");
    assert!(matches!(error, SessionDomainError::LeaseRequired { .. }));
}

#[tokio::test]
async fn heartbeat_auto_reacquires_when_no_lease_is_currently_held() {
    // Mirrors `SessionLeaseTable::heartbeat`'s `None` arm: an empty table
    // (e.g. after a `detach`, or a daemon restart) lets the next
    // heartbeat re-acquire without a round trip through `open`.
    let lease_table = Arc::new(SessionLeaseTable::new());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .heartbeat(
            &admin_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("heartbeat on an unheld session must auto-acquire");
    assert!(response.accepted);
    assert!(response.lease_expires_at_ms.is_some());

    // client-a is now the recorded holder; a different client's
    // heartbeat must fail against it.
    let error = lease_table
        .heartbeat("runtime-1", "client-b", None, None)
        .await
        .err()
        .expect("a different client must not be able to heartbeat client-a's lease");
    assert!(matches!(
        error,
        LeaseCheckFailure::Busy { holder_client_id, .. } if holder_client_id == "client-a"
    ));
}

#[tokio::test]
async fn cancel_delegates_to_the_runtime_without_a_lease_check() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    // client-b does not hold the lease, but cancel is not lease-gated.
    application
        .cancel(&admin_ctx(), "runtime-1", None)
        .await
        .expect("cancel must not require holding the write lease");
}

#[tokio::test]
async fn fork_fails_with_unsupported_capability_when_the_adapter_has_not_implemented_export_state()
{
    let mut parent = test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .insert(RuntimeCapability::StateExport);
    parent.capabilities.runtime.insert(RuntimeCapability::Fork);
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository(Mutex::new(Some(parent)))),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let error = application
        .fork(
            &admin_ctx(),
            SessionForkRequest {
                parent_runtime_id: "runtime-1".into(),
                runtime_id: None,
                conversation_id: None,
                sender_id: None,
                workspace: None,
                deployment: None,
                requested_capabilities: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .err()
        .expect("fork must fail when the adapter has not implemented export_state");
    assert!(matches!(
        error,
        SessionDomainError::UnsupportedCapability { capability, .. }
            if capability == "state_export"
    ));
}

#[tokio::test]
async fn fork_starts_a_new_runtime_from_the_parents_exported_state() {
    let mut parent = test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .insert(RuntimeCapability::StateExport);
    parent.capabilities.runtime.insert(RuntimeCapability::Fork);
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(parent))));
    let runtime = Arc::new(ForkableRuntime::default());
    let providers = snapshot_provider_managers(false);
    start_test_provider(&providers, "runtime-1").await;
    let application = SessionApplication::new(
        runtime.clone(),
        providers,
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let response = application
        .fork(
            &admin_ctx(),
            SessionForkRequest {
                parent_runtime_id: "runtime-1".into(),
                runtime_id: None,
                conversation_id: None,
                sender_id: None,
                workspace: None,
                deployment: None,
                requested_capabilities: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .expect("fork must succeed against an adapter that implements export_state");

    assert_eq!(response.runtime_id, "runtime-fixed");
    assert_eq!(response.conversation_id, "conversation-1");

    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(
        stored
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.parent_runtime_id.as_deref()),
        Some("runtime-1"),
        "the forked record must carry lineage back to its parent"
    );
    assert_eq!(stored.runtime.state, serde_json::json!({"turns": 3}));

    let started = runtime.started.lock().await.clone().unwrap();
    assert_eq!(started.runtime_id, "runtime-fixed");
    assert_eq!(
        started.state.unwrap().state,
        serde_json::json!({"turns": 3})
    );
}

fn plain_turn_request(client_request_id: Option<&str>) -> SessionTurnRequest {
    SessionTurnRequest {
        runtime_id: "runtime-1".into(),
        text: "hello".into(),
        entry: Default::default(),
        llm: None,
        reasoning_effort: None,
        client_request_id: client_request_id.map(str::to_string),
        ext: Default::default(),
        lease: Default::default(),
    }
}

/// Retry a submission until the turn gate frees up (the forwarding task
/// releases it asynchronously after the terminal event), failing the test
/// if it stays occupied well past any plausible forwarding delay.
async fn submit_when_gate_frees(
    application: &SessionApplication,
    request: SessionTurnRequest,
) -> SessionSubmission {
    for _ in 0..200 {
        match application.submit_turn(&admin_ctx(), request.clone()).await {
            Ok(submission) => return submission,
            Err(SessionDomainError::Conflict { .. }) => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(other) => panic!("unexpected submit error while waiting for gate: {other:?}"),
        }
    }
    panic!("turn gate was never released");
}

/// Runtime whose turns stay open until the test completes them through
/// the stashed sender.
#[derive(Default)]
struct HoldingRuntime {
    turn_sender: Mutex<Option<mpsc::Sender<RuntimeEvent>>>,
    cancellations: Mutex<Vec<RuntimeCancelRequest>>,
}

#[async_trait]
impl AgentRuntime for HoldingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = mpsc::channel(4);
        *self.turn_sender.lock().await = Some(tx);
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.cancellations.lock().await.push(request);
        Ok(())
    }
}

#[tokio::test]
async fn second_submit_while_a_turn_is_active_is_rejected_with_conflict() {
    let runtime = Arc::new(HoldingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let mut first = application
        .submit_turn(&admin_ctx(), plain_turn_request(None))
        .await
        .expect("first submission must be accepted");

    let error = application
        .submit_turn(&admin_ctx(), plain_turn_request(None))
        .await
        .err()
        .expect("second submission must be rejected while the first turn is active");
    assert!(
        matches!(error, SessionDomainError::Conflict { ref message }
                if message.contains(&first.receipt.turn_id)),
        "conflict must name the active turn: {error:?}"
    );

    // Complete the first turn and drain it to its terminal event.
    let sender = runtime.turn_sender.lock().await.take().unwrap();
    sender
        .send(RuntimeEvent::Completed {
            outcome: session_protocol::SessionTurnOutcome::Complete,
            usage: SessionUsage::default(),
        })
        .await
        .unwrap();
    drop(sender);
    let mut events = first.events.take().expect("new turn has an event stream");
    while let Some(event) = events.recv().await {
        if matches!(event, session_protocol::SessionEvent::TurnCompleted { .. }) {
            break;
        }
    }

    // The gate frees once the forwarding task finishes.
    submit_when_gate_frees(&application, plain_turn_request(None)).await;
}

/// Immediately-completing runtime that counts how many turns the adapter
/// actually received — the observable difference between a replayed
/// receipt and an accidentally restarted turn.
#[derive(Default)]
struct CountingRuntime {
    submissions: std::sync::atomic::AtomicU32,
    state_export: bool,
}

#[async_trait]
impl AgentRuntime for CountingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        if self.state_export {
            BTreeSet::from([agent_runtime_protocol::RuntimeCapability::StateExport])
        } else {
            BTreeSet::new()
        }
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        self.submissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(2);
        tx.send(RuntimeEvent::Completed {
            outcome: session_protocol::SessionTurnOutcome::Complete,
            usage: SessionUsage::default(),
        })
        .await
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

struct SequencedIds(std::sync::atomic::AtomicU32);
impl RuntimeIdGenerator for SequencedIds {
    fn next_runtime_id(&self) -> String {
        format!(
            "runtime-{}",
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        )
    }
}

impl TurnIdGenerator for SequencedIds {
    fn next_turn_id(&self) -> String {
        let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        format!("turn-{n}")
    }
}

#[tokio::test]
async fn duplicate_client_request_id_replays_the_receipt_without_a_new_turn() {
    let runtime = Arc::new(CountingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(SequencedIds(std::sync::atomic::AtomicU32::new(1))),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let mut first = application
        .submit_turn(&admin_ctx(), plain_turn_request(Some("req-1")))
        .await
        .expect("first submission must be accepted");
    assert_eq!(first.receipt.turn_id, "turn-1");
    let mut events = first.events.take().expect("new turn has an event stream");
    while events.recv().await.is_some() {}

    // Retry with the same key: same turn_id, no new stream, and — the
    // load-bearing assertion — the adapter never saw a second turn.
    let replay = submit_when_gate_frees(&application, plain_turn_request(Some("req-1"))).await;
    assert_eq!(replay.receipt.turn_id, "turn-1");
    assert!(
        replay.events.is_none(),
        "a replay must not open a new stream"
    );
    assert_eq!(
        runtime
            .submissions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    // A different key is a genuinely new turn.
    let second = submit_when_gate_frees(&application, plain_turn_request(Some("req-2"))).await;
    assert_eq!(second.receipt.turn_id, "turn-2");
    assert!(second.events.is_some());
    assert_eq!(
        runtime
            .submissions
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

/// Runtime whose event stream closes without ever producing a terminal
/// event (a crashed runtime process, from the governor's point of view).
struct VanishingRuntime;

#[async_trait]
impl AgentRuntime for VanishingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn gate_is_released_after_a_stream_closes_without_a_terminal_event() {
    let application = SessionApplication::new(
        Arc::new(VanishingRuntime),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let mut submission = application
        .submit_turn(&admin_ctx(), plain_turn_request(None))
        .await
        .expect("submission must be accepted");
    let mut events = submission
        .events
        .take()
        .expect("new turn has an event stream");
    let event = events.recv().await.expect("synthesized terminal event");
    let event = serde_json::to_value(event).unwrap();
    assert_eq!(event["kind"], "turn_failed");
    assert_eq!(event["error"]["code"], "event_stream_closed");

    // The synthesized failure must also release the single-turn slot.
    submit_when_gate_frees(&application, plain_turn_request(None)).await;
}

// -- Phase 3: quota admission (§7 step 4) --------------------------------

fn quota_tenant_ctx(max_sessions: u32) -> SecurityContext {
    SecurityContext::tenant("tenant-a", "test").with_quota(TenantQuota {
        max_sessions: Some(max_sessions),
        ..Default::default()
    })
}

fn tenant_test_record() -> SessionRecord {
    SessionRecord {
        execution_backing: Default::default(),
        tenant_id: Some("tenant-a".to_string()),
        ..test_record()
    }
}

/// A `SessionRepository` keyed by `runtime_id`, unlike `MemoryRepository`
/// (single-slot — overwritten on every `save`). Needed for the fork quota
/// test, which must keep the parent record addressable while a distinct
/// child record is saved alongside it.
#[derive(Default)]
struct MapRepository(Mutex<HashMap<String, SessionRecord>>);

#[async_trait]
impl SessionRepository for MapRepository {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(self.0.lock().await.get(runtime_id).cloned())
    }

    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        self.0
            .lock()
            .await
            .insert(record.runtime_id.clone(), record);
        Ok(())
    }

    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(select_active(
            self.0.lock().await.values().cloned(),
            tenant_id,
            limit,
        ))
    }
}

/// Fails `start` exactly once, then succeeds on every subsequent call —
/// lets a test observe that a failed `open`'s quota reservation was
/// rolled back, by immediately retrying and expecting success.
#[derive(Default)]
struct FirstStartFailsRuntime {
    already_failed: Mutex<bool>,
}

#[async_trait]
impl AgentRuntime for FirstStartFailsRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let mut already_failed = self.already_failed.lock().await;
        if !*already_failed {
            *already_failed = true;
            return Err(RuntimeError::Internal {
                message: "boom".into(),
            });
        }
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        unreachable!("this test never submits a turn")
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn open_rejects_a_second_session_once_tenant_max_sessions_is_reached() {
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = quota_tenant_ctx(1);

    application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r1".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .expect("first session is within quota");

    let error = application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r2".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SessionDomainError::QuotaExceeded { scope, limit }
            if scope == "sessions" && limit == 1
    ));
}

#[tokio::test]
async fn restored_tenant_session_count_enforces_quota_after_restart() {
    let repository = Arc::new(MapRepository::default());
    repository
        .0
        .lock()
        .await
        .insert("existing".into(), tenant_test_record());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    application.restore_tenant_session_counts().await.unwrap();

    let error = application
        .open(
            &quota_tenant_ctx(1),
            SessionOpenRequest {
                runtime_id: Some("new".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SessionDomainError::QuotaExceeded { scope, limit }
            if scope == "sessions" && limit == 1
    ));
}

#[tokio::test]
async fn unlimited_session_tracking_cannot_decrement_a_restored_sessions_slot() {
    let repository = Arc::new(MapRepository::default());
    repository
        .0
        .lock()
        .await
        .insert("runtime-1".into(), tenant_test_record());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    application.restore_tenant_session_counts().await.unwrap();
    application
        .open(
            &tenant_ctx(),
            SessionOpenRequest {
                runtime_id: Some("unlimited".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap();
    application
        .close(&tenant_ctx(), "unlimited", Default::default())
        .await
        .unwrap();

    let error = application
        .open(
            &quota_tenant_ctx(1),
            SessionOpenRequest {
                runtime_id: Some("limited".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SessionDomainError::QuotaExceeded { limit: 1, .. }
    ));
}

fn test_checkpoint_record() -> xgovernor_core::CheckpointRecord {
    let record = tenant_test_record();
    xgovernor_core::CheckpointRecord {
        checkpoint_id: "checkpoint-1".into(),
        source_runtime_id: record.runtime_id,
        provider_snapshot_id: "snapshot-1".into(),
        runtime_state: record.runtime,
        workspace: record.workspace,
        isolation: record.isolation,
        capabilities: record.capabilities,
        owner_ref: "tenant/tenant-a".into(),
        tenant_id: Some("tenant-a".into()),
        created_by: Some("test".into()),
        created_at_ms: 1,
    }
}

fn checkpoint_manager_record() -> xgovernor_core::CheckpointRecord {
    let mut record = test_checkpoint_record();
    record.isolation.metadata = serde_json::json!({"backend_id": "local"});
    record
}

#[tokio::test]
async fn tenant_can_delete_own_checkpoint_and_metadata() {
    let repository = Arc::new(xgovernor_core::SqliteSessionRepository::open_in_memory().unwrap());
    repository
        .save_checkpoint(checkpoint_manager_record())
        .await
        .unwrap();
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        snapshot_provider_managers(false),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let result = application
        .delete_checkpoint(
            &tenant_ctx(),
            SessionCheckpointDeleteRequest {
                checkpoint_id: "checkpoint-1".into(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();
    assert!(result.deleted);
    assert_eq!(
        repository.get_checkpoint("checkpoint-1").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn checkpoint_delete_failure_retains_intent_and_hides_checkpoint() {
    let repository = Arc::new(xgovernor_core::SqliteSessionRepository::open_in_memory().unwrap());
    repository
        .save_checkpoint(checkpoint_manager_record())
        .await
        .unwrap();
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime {
            ..Default::default()
        }),
        snapshot_provider_managers(true),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let request = || SessionCheckpointDeleteRequest {
        checkpoint_id: "checkpoint-1".into(),
        lease: Default::default(),
    };
    let other = SecurityContext::tenant("tenant-b", "other");
    assert!(matches!(
        application.delete_checkpoint(&other, request()).await,
        Err(SessionDomainError::NotFound { .. })
    ));
    assert!(matches!(
        application
            .delete_checkpoint(&tenant_ctx(), request())
            .await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    assert!(repository
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
    let intents = repository.operation_intents().await.unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].0, "delete:checkpoint-1");
    assert_eq!(intents[0].1["checkpoint"], "checkpoint-1");
    assert!(matches!(
        application
            .delete_checkpoint(&tenant_ctx(), request())
            .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    assert!(application.reconcile_snapshot_intents().await.is_err());
    let retry = repository.operation_intents().await.unwrap();
    assert_eq!(retry[0].1["retry_count"], 1);
    assert!(retry[0].1["last_error"].as_str().is_some());
    application.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        repository.operation_intents().await.unwrap()[0].1["retry_count"],
        1
    );
}

/// An admin `ctx` has no `tenant_id`, so `open` never even reads this
/// quota — admin bypasses tenant-scoped admission entirely regardless of
/// what happens to be attached (`docs/tenancy_design.md` §0: 百无禁忌).
#[tokio::test]
async fn open_admin_ignores_max_sessions_even_if_a_quota_is_attached() {
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = SecurityContext::admin("root").with_quota(TenantQuota {
        max_sessions: Some(0),
        ..Default::default()
    });

    application
        .open(&ctx, open_request(Default::default()))
        .await
        .expect("admin is never subject to a tenant session quota");
}

#[tokio::test]
async fn close_releases_the_tenant_session_slot_so_a_new_open_can_reuse_it() {
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = quota_tenant_ctx(1);

    application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r1".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .expect("first session is within quota");

    application
        .close(&ctx, "r1", SessionLeaseClaim::default())
        .await
        .expect("close must succeed");

    application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r2".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .expect("the freed slot must admit a new session");
}

#[tokio::test]
async fn open_rolls_back_the_reservation_when_runtime_start_fails() {
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(FirstStartFailsRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = quota_tenant_ctx(1);

    application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r1".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .expect_err("runtime.start is rigged to fail on its first call");

    // If the failed attempt's reservation had leaked, this second,
    // independent open would incorrectly bounce off the quota even
    // though no session actually exists yet.
    application
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: Some("r2".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .expect("the rolled-back slot must be available to a fresh attempt");
}

#[tokio::test]
async fn fork_counts_against_the_same_tenant_session_quota() {
    let repository = Arc::new(MapRepository::default());
    let mut parent = tenant_test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .insert(RuntimeCapability::StateExport);
    parent.capabilities.runtime.insert(RuntimeCapability::Fork);
    repository
        .0
        .lock()
        .await
        .insert("runtime-1".to_string(), parent);
    let providers = snapshot_provider_managers(false);
    start_test_provider(&providers, "runtime-1").await;
    let application = SessionApplication::new(
        Arc::new(ForkableRuntime::default()),
        providers,
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = quota_tenant_ctx(1);
    let sequence = std::cell::Cell::new(0);
    let fork_request = || {
        let id = sequence.get();
        sequence.set(id + 1);
        SessionForkRequest {
            parent_runtime_id: "runtime-1".into(),
            runtime_id: Some(format!("fork-{id}")),
            conversation_id: None,
            sender_id: None,
            workspace: None,
            deployment: None,
            requested_capabilities: Default::default(),
            lease: Default::default(),
        }
    };

    application
        .fork(&ctx, fork_request())
        .await
        .expect("first fork is within quota");

    let error = application.fork(&ctx, fork_request()).await.unwrap_err();
    assert!(matches!(
        error,
        SessionDomainError::QuotaExceeded { scope, limit }
            if scope == "sessions" && limit == 1
    ));
}

// ---- Phase 3b: audit logging (§6) -------------------------------
//
// No `tracing-subscriber` dependency exists in this workspace (only
// `tracing` itself), so this hand-rolls a capture harness — but a naive
// per-test `tracing::subscriber::set_default(...)` (thread-local guard)
// is genuinely racy here and was tried first: `tracing-core`'s callsite
// `Interest` cache and its companion global max-level hint are
// process-wide state, recomputed by *whichever* thread happens to
// construct a `Dispatch` at that moment (`Dispatch::new` registers +
// triggers a rebuild internally). While only one dispatcher has *ever*
// been registered process-wide, that rebuild resolves "the current
// subscriber" via `dispatcher::get_default()` on the *registering*
// thread — which, depending on scheduling, is not necessarily seeing
// the dispatch being constructed yet. Two of these tests each doing
// their own `set_default`/guard-drop dance were observed to
// intermittently clobber the global max-level hint back down while
// another, unrelated, concurrently-running test's events were in
// flight — reproduced empirically (a loop of 5 runs of `cargo test -p
// xgovernor-core application::` failed 3/5 times, a different test each
// time, even after adding an explicit `rebuild_interest_cache()` call).
//
// The fix: install exactly one subscriber, exactly once, as the true
// process-wide default (`set_global_default`, not the thread-local
// `set_default`) behind a `OnceLock` — so there is only ever one
// `Dispatch::new()` call in the whole test binary, and every thread's
// `dispatcher::get_default()` resolves to it directly with no per-test
// registration churn left to race on. Events are bucketed by the
// capturing thread's `ThreadId` so concurrently-running tests (each on
// its own OS thread — `cargo test` schedules one thread per test, and
// `#[tokio::test]` defaults to a current-thread runtime that never
// migrates a task mid-`.await`) don't see each other's events. Each
// test *drains* (not just reads) its own bucket, so a setup call earlier
// in the same test doesn't pollute the assertion.

#[derive(Default)]
struct FieldRecorder(HashMap<String, String>);

impl tracing::field::Visit for FieldRecorder {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

#[derive(Clone, Default)]
struct AuditCapture(Arc<std::sync::Mutex<HashMap<std::thread::ThreadId, Vec<String>>>>);

impl AuditCapture {
    /// Remove and return every "audit"-target event captured so far on
    /// the calling thread, each rendered as a space-joined, key-sorted
    /// `"field=value"` line so assertions can use plain `contains(...)`
    /// checks instead of parsing. Draining (not cloning) means a call
    /// made earlier in the same test (e.g. a setup `open()` before the
    /// `close()` under test) doesn't leak into a later assertion.
    fn drain_events_for_current_thread(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .remove(&std::thread::current().id())
            .unwrap_or_default()
    }
}

impl tracing::Subscriber for AuditCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "audit"
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != "audit" {
            return;
        }
        let mut recorder = FieldRecorder::default();
        event.record(&mut recorder);
        let mut fields: Vec<_> = recorder.0.into_iter().collect();
        fields.sort();
        let line = fields
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(" ");
        self.0
            .lock()
            .unwrap()
            .entry(std::thread::current().id())
            .or_default()
            .push(line);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// The one-and-only `AuditCapture`, installed as the process's real
/// global default tracing subscriber on first call. Safe to call from
/// every test — `OnceLock` serializes the install to a single
/// execution; later calls just hand back the same handle.
fn audit_capture() -> AuditCapture {
    static CAPTURE: std::sync::OnceLock<AuditCapture> = std::sync::OnceLock::new();
    CAPTURE
        .get_or_init(|| {
            let capture = AuditCapture::default();
            // `set_global_default` succeeds at most once per process;
            // ignore `Err` from a second racing call (`OnceLock` already
            // guarantees only one of them constructs `capture`, but the
            // registration call itself races against no one once this
            // closure runs, so this is defensive, not load-bearing).
            let _ = tracing::subscriber::set_global_default(capture.clone());
            // Force one recompute against the dispatch we just made the
            // true global default, closing the narrow first-registration
            // race described above for this one-time install too.
            tracing::callsite::rebuild_interest_cache();
            capture
        })
        .clone()
}

#[tokio::test]
async fn open_emits_an_audit_event_with_principal_tenant_and_runtime_id_on_success() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();
    capture.drain_events_for_current_thread();

    application
        .open(&tenant_ctx(), open_request(Default::default()))
        .await
        .expect("open must succeed");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(
        events.len(),
        1,
        "exactly one audit event per call: {events:?}"
    );
    let event = &events[0];
    assert!(event.contains("operation=open"), "{event}");
    assert!(event.contains("principal=test"), "{event}");
    assert!(event.contains("tenant=tenant-a"), "{event}");
    assert!(event.contains("result=ok"), "{event}");
    assert!(
        event.contains("runtime_id=runtime-fixed"),
        "server-assigned runtime_id must be captured, not just the (absent) requested one: {event}"
    );
}

#[tokio::test]
async fn open_emits_an_audit_event_with_the_error_on_a_rejected_request() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();
    capture.drain_events_for_current_thread();
    let ctx = quota_tenant_ctx(0);

    application
        .open(&ctx, open_request(Default::default()))
        .await
        .expect_err("zero quota must reject the open");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert!(event.contains("operation=open"), "{event}");
    assert!(event.contains("result=error"), "{event}");
    assert!(event.contains("error="), "{event}");
    assert!(
        event.contains("runtime_id=-"),
        "a rejected open never reaches the server-assigned id, and the \
             request itself specified none: {event}"
    );
}

#[tokio::test]
async fn close_emits_an_audit_event_using_the_caller_supplied_runtime_id() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();

    application
        .open(&admin_ctx(), open_request(Default::default()))
        .await
        .expect("open must succeed");
    // Discard the `open`'s own audit event — only `close`'s is under test.
    capture.drain_events_for_current_thread();

    application
        .close(&admin_ctx(), "runtime-fixed", SessionLeaseClaim::default())
        .await
        .expect("close must succeed");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert!(event.contains("operation=close"), "{event}");
    assert!(event.contains("runtime_id=runtime-fixed"), "{event}");
    assert!(event.contains("result=ok"), "{event}");
}

#[tokio::test]
async fn external_operations_roundtrip_bytes_and_enforce_identity_lease_and_capabilities() {
    use base64::Engine;
    let dir = tempfile::tempdir().unwrap();
    let providers = test_provider_managers();
    providers["local"]
        .start_instance(
            "runtime-1".into(),
            provider_protocol::BackendId("local".into()),
            "test".into(),
            serde_json::json!({"workspace_root":dir.path()}),
        )
        .await
        .unwrap();
    let mut record = test_record();
    record.tenant_id = Some("tenant-a".into());
    record.capabilities.sandbox = [
        SandboxCapability::Exec,
        SandboxCapability::FileRead,
        SandboxCapability::FileWrite,
    ]
    .into_iter()
    .collect();
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(record))));
    let leases = Arc::new(SessionLeaseTable::new());
    leases.acquire("runtime-1", "owner", None, None).await;
    let app = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        providers,
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(leases);
    let lease = SessionLeaseClaim {
        client_id: Some("owner".into()),
        ..Default::default()
    };
    let write = SessionFileWriteRequest {
        runtime_id: "runtime-1".into(),
        path: "nested/data.bin".into(),
        content_base64: base64::engine::general_purpose::STANDARD.encode([0, 1, 255, 128]),
        create_parents: true,
        lease: lease.clone(),
    };
    assert!(matches!(
        app.write_file(&SecurityContext::tenant("tenant-b", "other"), write.clone())
            .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    let mut wrong = write.clone();
    wrong.lease.client_id = Some("intruder".into());
    assert!(matches!(
        app.write_file(&tenant_ctx(), wrong).await,
        Err(SessionDomainError::LeaseConflict { .. })
    ));
    let result = app.write_file(&tenant_ctx(), write.clone()).await.unwrap();
    assert_eq!(result.bytes_written, 4);
    let read = app
        .read_file(
            &tenant_ctx(),
            SessionFileReadRequest {
                runtime_id: "runtime-1".into(),
                path: write.path.clone(),
                lease: lease.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(read.content_base64, write.content_base64);
    assert!(read.evidence.is_none());
    assert_eq!(
        serde_json::to_value(&read).unwrap(),
        serde_json::json!({
            "path": read.path,
            "content_base64": "AAH/gA==",
            "media_type": null
        })
    );
    let output = app
        .exec(
            &tenant_ctx(),
            SessionExecRequest {
                runtime_id: "runtime-1".into(),
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf hello; printf error >&2; exit 7".into(),
                ],
                cwd: None,
                env: Default::default(),
                timeout_ms: Some(1000),
                lease: lease.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(output.stdout, "hello");
    assert_eq!(output.stderr, "error");
    assert_eq!(output.exit_code, Some(7));
    let mut invalid = write.clone();
    invalid.content_base64 = "!!!".into();
    assert!(matches!(
        app.write_file(&tenant_ctx(), invalid).await,
        Err(SessionDomainError::InvalidRequest { .. })
    ));
    app.write_file(&tenant_ctx(), write.clone()).await.unwrap(); // error released the operation claim
    repository
        .0
        .lock()
        .await
        .as_mut()
        .unwrap()
        .capabilities
        .sandbox
        .remove(&SandboxCapability::FileWrite);
    assert!(matches!(
        app.write_file(&tenant_ctx(), write).await,
        Err(SessionDomainError::UnsupportedCapability { .. })
    ));
}

#[tokio::test]
async fn active_turn_blocks_external_operations_and_checkpoint() {
    let mut record = test_record();
    record.capabilities.sandbox = [SandboxCapability::FileWrite, SandboxCapability::Snapshot]
        .into_iter()
        .collect();
    record
        .capabilities
        .runtime
        .insert(RuntimeCapability::Checkpoint);
    let runtime = Arc::new(HoldingRuntime {
        turn_sender: Mutex::new(None),
        ..Default::default()
    });
    let app = SessionApplication::new(
        runtime,
        test_provider_managers(),
        Arc::new(MemoryRepository(Mutex::new(Some(record)))),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    app.submit_turn(
        &admin_ctx(),
        SessionTurnRequest {
            runtime_id: "runtime-1".into(),
            text: "hold".into(),
            entry: Default::default(),
            llm: None,
            reasoning_effort: None,
            client_request_id: None,
            ext: Default::default(),
            lease: Default::default(),
        },
    )
    .await
    .unwrap();
    let write = SessionFileWriteRequest {
        runtime_id: "runtime-1".into(),
        path: "file".into(),
        content_base64: "".into(),
        create_parents: false,
        lease: Default::default(),
    };
    assert!(matches!(
        app.write_file(&admin_ctx(), write).await,
        Err(SessionDomainError::Conflict { .. })
    ));
    assert!(matches!(
        app.checkpoint(
            &admin_ctx(),
            SessionCheckpointRequest {
                runtime_id: "runtime-1".into(),
                name: None,
                requested_scope: None,
                lease: Default::default()
            }
        )
        .await,
        Err(SessionDomainError::Conflict { .. })
    ));
}

#[path = "application_test/session_contract.rs"]
mod session_contract;

#[path = "application_test/cancel_checkpoint.rs"]
mod cancel_contract;

#[path = "application_test/snapshot_recovery.rs"]
mod snapshot_recovery;

#[tokio::test]
async fn persisted_joint_sessions_never_fall_back_to_split_cleanup() {
    let mut record = test_record();
    record.execution_backing = SessionExecutionBacking::JointV1 {
        binding: JointBinding {
            owner_kind: "joint-test".into(),
            binding_id: "binding-1".into(),
            configuration_revision: "revision-1".into(),
        },
    };
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(record.clone()))));
    let runtime = Arc::new(CompletingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = SecurityContext::admin("joint-test");
    assert!(application
        .close(&ctx, &record.runtime_id, Default::default())
        .await
        .is_err());
    assert!(application
        .check_alive(&ctx, &record.runtime_id)
        .await
        .is_err());
    assert!(!*runtime.stopped.lock().await);
    assert!(runtime.started.lock().await.is_none());
    assert_eq!(
        repository.get(&record.runtime_id).await.unwrap(),
        Some(record)
    );
}

struct JointProjectionRepository(MemoryRepository);
#[async_trait]
impl SessionRepository for JointProjectionRepository {
    fn supports_joint_transactions(&self) -> bool {
        true
    }
    async fn get(&self, id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        self.0.get(id).await
    }
    async fn save(&self, _: SessionRecord) -> Result<(), SessionDomainError> {
        panic!("joint terminal must not use split save")
    }
    async fn list_active(
        &self,
        tenant: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        self.0.list_active(tenant, limit).await
    }
}
struct JointProjectionOwner {
    unresolved: bool,
    observed: Arc<std::sync::atomic::AtomicBool>,
}
#[async_trait]
impl JointSessionLifecycle for JointProjectionOwner {
    fn owner_kind(&self) -> &str {
        "joint-test"
    }
    fn configuration_revision(&self) -> &str {
        "revision-1"
    }
    async fn submit_turn(
        &self,
        _: JointOperationContext,
        _: SessionRecord,
        _: SessionTurnRequest,
        turn_id: String,
        _: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnSubmission, SessionDomainError> {
        let observed = self.observed.clone();
        let unresolved = self.unresolved;
        Ok(JointTurnSubmission {
            turn_id,
            terminal: Some(Box::pin(async move {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                observed.store(true, std::sync::atomic::Ordering::SeqCst);
                if unresolved {
                    return Err(SessionDomainError::Unavailable {
                        message: "transport EOF".into(),
                    });
                }
                Ok(JointTurnTerminal {
                    cancelled: false,
                    execution_invalidated: false,
                    message_id: Some("private-message".into()),
                    reply: Some("full reply".into()),
                    failure: None,
                    completed_at_ms: 3,
                })
            })),
        })
    }
}
#[tokio::test]
async fn joint_terminal_projection_survives_subscriber_loss_and_never_invents_usage() {
    for (unresolved, abandon) in [(false, false), (true, false), (false, true)] {
        let mut record = test_record();
        record.execution_backing = SessionExecutionBacking::JointV1 {
            binding: JointBinding {
                owner_kind: "joint-test".into(),
                binding_id: "binding".into(),
                configuration_revision: "revision-1".into(),
            },
        };
        let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let runtime = Arc::new(CompletingRuntime::default());
        let app = SessionApplication::with_runtime_registry(
            "test",
            [RuntimeRegistration::new(
                runtime.clone(),
                test_provider_managers(),
                Arc::new(UnusedEnvironment),
            )
            .with_joint_lifecycle(Arc::new(JointProjectionOwner {
                unresolved,
                observed: observed.clone(),
            }))],
            Arc::new(JointProjectionRepository(MemoryRepository(Mutex::new(
                Some(record),
            )))),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
        )
        .unwrap();
        let request =
            serde_json::from_value(serde_json::json!({"runtime_id":"runtime-1","text":"hello"}))
                .unwrap();
        let submitted = app.submit_turn(&admin_ctx(), request).await.unwrap();
        assert!(!observed.load(std::sync::atomic::Ordering::SeqCst));
        let mut events = submitted.events.unwrap();
        if abandon {
            drop(events);
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while !observed.load(std::sync::atomic::Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        } else {
            let mut projected = vec![];
            while let Some(event) = events.recv().await {
                projected.push(serde_json::to_value(event).unwrap());
            }
            assert_eq!(projected.len(), if unresolved { 1 } else { 2 });
            let terminal = projected.last().unwrap();
            assert_eq!(
                terminal["kind"],
                if unresolved {
                    "turn_failed"
                } else {
                    "turn_completed"
                }
            );
            assert_eq!(terminal["usage"], "unknown");
            assert!(projected.iter().all(
                |e| e["runtime_id"] == "runtime-1" && e["turn_id"] == submitted.receipt.turn_id
            ));
            assert!(!serde_json::to_string(&projected)
                .unwrap()
                .contains("private-message"));
        }
        assert!(runtime.submitted.lock().await.is_none());
        assert!(!*runtime.stopped.lock().await);
    }
}

struct OpenDisconnectGate {
    stage: &'static str,
    used: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Semaphore,
    proceed: tokio::sync::Semaphore,
    failures: std::sync::Mutex<BTreeSet<&'static str>>,
    failures_hit: std::sync::Mutex<BTreeSet<&'static str>>,
}
impl OpenDisconnectGate {
    fn new(stage: &'static str) -> Arc<Self> {
        Arc::new(Self {
            stage,
            used: false.into(),
            entered: tokio::sync::Semaphore::new(0),
            proceed: tokio::sync::Semaphore::new(0),
            failures: Default::default(),
            failures_hit: Default::default(),
        })
    }
    fn admission_write_failed(&self) -> bool {
        self.failures_hit
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.starts_with("opening_save_") || s.starts_with("intent_"))
    }
    fn failing(&self, stage: &'static str) -> bool {
        let failing = self.failures.lock().unwrap().contains(stage);
        if failing {
            self.failures_hit.lock().unwrap().insert(stage);
        }
        failing
    }
    async fn hit(&self, stage: &str) {
        if self.stage == stage && !self.used.swap(true, std::sync::atomic::Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.proceed.acquire().await.unwrap().forget();
        }
    }
}
struct DisconnectRuntime {
    inner: CompletingRuntime,
    live: std::sync::Mutex<BTreeSet<String>>,
    gate: Arc<OpenDisconnectGate>,
}
#[async_trait]
impl AgentRuntime for DisconnectRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }
    fn capabilities(&self) -> BTreeSet<agent_runtime_protocol::RuntimeCapability> {
        [agent_runtime_protocol::RuntimeCapability::StateExport]
            .into_iter()
            .collect()
    }
    async fn probe_llm(&self, _: &RuntimeStartRequest) -> Result<(), RuntimeError> {
        self.gate.hit("probe").await;
        if self.gate.failing("probe") {
            return Err(RuntimeError::InvalidRequest {
                code: "invalid_request".into(),
                message: "model authentication failed".into(),
            });
        }
        Ok(())
    }
    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let id = request.runtime_id.clone();
        self.inner.start(request, context).await?;
        self.live.lock().unwrap().insert(id);
        *self.inner.stopped.lock().await = false;
        self.gate.hit("runtime_start").await;
        Ok(())
    }
    async fn stop(&self, id: &str) -> Result<(), RuntimeError> {
        if self.gate.failing("runtime_stop") {
            return Err(RuntimeError::WorkerUnavailable {
                retryable: true,
                message: "runtime stop failed".into(),
            });
        }
        self.live.lock().unwrap().remove(id);
        self.inner.stop(id).await
    }
    async fn attach(&self, id: &str, context: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        self.inner.attach(id, context).await
    }
    async fn check_alive(&self, id: &str) -> Result<bool, RuntimeError> {
        Ok(self.live.lock().unwrap().contains(id))
    }
    async fn export_state(&self, _: &str) -> Result<OpaqueRuntimeState, RuntimeError> {
        self.gate.hit("export").await;
        if self.gate.failing("export") {
            return Err(RuntimeError::WorkerUnavailable {
                retryable: true,
                message: "export failed".into(),
            });
        }
        Ok(OpaqueRuntimeState {
            runtime_kind: "test".into(),
            schema_version: 1,
            state: serde_json::Value::Null,
        })
    }
    async fn describe_llm(&self, _: &str) -> Result<Option<ResolvedLlmDescriptor>, RuntimeError> {
        self.gate.hit("describe").await;
        if self.gate.failing("describe") {
            return Err(RuntimeError::WorkerUnavailable {
                retryable: true,
                message: "describe failed".into(),
            });
        }
        Ok(None)
    }
    async fn submit_turn(
        &self,
        request: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        self.inner.submit_turn(request).await
    }
    async fn answer_interaction(
        &self,
        request: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        self.inner.answer_interaction(request).await
    }
    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.inner.cancel(request).await
    }
}
struct DisconnectRepository {
    inner: Arc<dyn SessionRepository>,
    gate: Arc<OpenDisconnectGate>,
}
#[async_trait]
impl SessionRepository for DisconnectRepository {
    async fn operation_intents(
        &self,
    ) -> Result<Vec<(String, serde_json::Value)>, SessionDomainError> {
        if self.gate.admission_write_failed() && self.gate.failing("recovery_intents") {
            return Err(SessionDomainError::Unavailable {
                message: "intent verification unavailable".into(),
            });
        }
        let intents = self.inner.operation_intents().await?;
        self.gate.hit("intent_scan").await;
        Ok(intents)
    }

    async fn get_checkpoint(
        &self,
        id: &str,
    ) -> Result<Option<CheckpointRecord>, SessionDomainError> {
        self.inner.get_checkpoint(id).await
    }

    async fn save_checkpoint(&self, record: CheckpointRecord) -> Result<(), SessionDomainError> {
        self.inner.save_checkpoint(record).await
    }
    async fn save_operation_intent(
        &self,
        id: &str,
        body: serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        let stage = if body["kind"] == "load" {
            Some("intent_initial")
        } else if body["kind"] == "fork" {
            if body.get("history").is_none() {
                Some("intent_initial")
            } else if body["snapshot"]
                .as_str()
                .is_some_and(|s| s.starts_with("request:"))
            {
                Some("intent_history")
            } else {
                Some("intent_snapshot")
            }
        } else {
            None
        };
        let (before, after) = match stage {
            Some("intent_initial") => ("intent_initial_before", "intent_initial_after"),
            Some("intent_history") => ("intent_history_before", "intent_history_after"),
            Some("intent_snapshot") => ("intent_snapshot_before", "intent_snapshot_after"),
            _ => ("never_before", "never_after"),
        };
        if self.gate.failing(before) {
            return Err(SessionDomainError::Unavailable {
                message: "intent save failed".into(),
            });
        }
        self.inner.save_operation_intent(id, body).await?;
        if self.gate.failing(after) {
            return Err(SessionDomainError::Unavailable {
                message: "intent save committed but acknowledgement failed".into(),
            });
        }
        Ok(())
    }
    async fn delete_operation_intent(&self, id: &str) -> Result<(), SessionDomainError> {
        self.gate.hit("delete_intent").await;
        if self.gate.failing("delete_intent") {
            return Err(SessionDomainError::Unavailable {
                message: "journal delete failed".into(),
            });
        }
        self.inner.delete_operation_intent(id).await?;
        if self.gate.failing("delete_intent_after") {
            return Err(SessionDomainError::Unavailable {
                message: "journal delete committed but acknowledgement failed".into(),
            });
        }
        Ok(())
    }

    async fn get(&self, id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        if self.gate.admission_write_failed() && self.gate.failing("recovery_get") {
            return Err(SessionDomainError::Unavailable {
                message: "record verification unavailable".into(),
            });
        }
        self.inner.get(id).await
    }
    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        let idle = record.status == SessionStatus::Idle;
        let opening = record.status == SessionStatus::Opening;
        let closed = record.status == SessionStatus::Closed;
        if opening && self.gate.failing("opening_save_before") {
            return Err(SessionDomainError::Unavailable {
                message: "initial Opening save failed".into(),
            });
        }
        let confirmed = idle && record.last_error.is_none();
        if confirmed {
            self.gate.hit("confirmation_before").await;
            if self.gate.failing("confirmation_before") {
                return Err(SessionDomainError::Unavailable {
                    message: "confirmation save failed".into(),
                });
            }
        }
        if opening
            && self.gate.used.load(std::sync::atomic::Ordering::SeqCst)
            && self.gate.failing("opening_rewrite")
        {
            return Err(SessionDomainError::Unavailable {
                message: "Opening rewrite failed".into(),
            });
        }
        if idle {
            self.gate.hit("save_before").await;
            if self.gate.failing("save_before") {
                return Err(SessionDomainError::Unavailable {
                    message: "save before commit failed".into(),
                });
            }
        }
        if record.status == SessionStatus::Closed && self.gate.failing("save_closed") {
            return Err(SessionDomainError::Unavailable {
                message: "close save failed".into(),
            });
        }
        self.inner.save(record).await?;
        if opening && self.gate.failing("opening_save_after") {
            return Err(SessionDomainError::Unavailable {
                message: "initial Opening save committed but acknowledgement failed".into(),
            });
        }
        if closed && self.gate.failing("save_closed_after") {
            return Err(SessionDomainError::Unavailable {
                message: "Closed save committed but acknowledgement failed".into(),
            });
        }
        if confirmed {
            self.gate.hit("confirmation_after").await;
            if self.gate.failing("confirmation_after") {
                return Err(SessionDomainError::Unavailable {
                    message: "confirmation save committed but acknowledgement failed".into(),
                });
            }
        }
        if opening {
            self.gate.hit("opening_saved").await;
        }
        if idle {
            self.gate.hit("save_after").await;
            if self.gate.failing("save_after") {
                return Err(SessionDomainError::Unavailable {
                    message: "save after commit failed".into(),
                });
            }
        }
        Ok(())
    }
    async fn active_session_counts_by_tenant(
        &self,
    ) -> Result<HashMap<String, usize>, SessionDomainError> {
        self.inner.active_session_counts_by_tenant().await
    }
    async fn list_active(
        &self,
        tenant: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        self.inner.list_active(tenant, limit).await
    }
}
struct DisconnectProvider {
    local: backend::local::LocalProvider,
    gate: Arc<OpenDisconnectGate>,
}
#[async_trait]
impl provider_protocol::ProviderLifecycle for DisconnectProvider {
    async fn create(
        &self,
        request: provider_protocol::ProviderCreateRequest,
    ) -> Result<provider_protocol::ProviderInstance, provider_protocol::ProviderControlError> {
        let mut instance = self.local.create(request).await?;
        instance
            .capabilities
            .lifecycle
            .insert(provider_protocol::ProviderCapability::Snapshot);
        self.gate.hit("provider_create").await;
        Ok(instance)
    }
    async fn load(
        &self,
        request: provider_protocol::ProviderLoadRequest,
    ) -> Result<provider_protocol::ProviderInstance, provider_protocol::ProviderControlError> {
        self.create(provider_protocol::ProviderCreateRequest {
            backend_id: request.backend_id,
            owner_ref: request.owner_ref,
            reason: request.reason,
            resource_limits: request.resource_limits,
            provider_options: request.provider_options,
            correlation: request.correlation,
        })
        .await
    }
    async fn pause(
        &self,
        request: provider_protocol::ProviderPauseRequest,
    ) -> Result<provider_protocol::ProviderSnapshot, provider_protocol::ProviderControlError> {
        self.local.pause(request).await
    }
    async fn checkpoint(
        &self,
        request: provider_protocol::ProviderCheckpointRequest,
    ) -> Result<provider_protocol::ProviderSnapshot, provider_protocol::ProviderControlError> {
        Ok(provider_protocol::ProviderSnapshot {
            provider: provider_protocol::ProviderKind("local".into()),
            snapshot_id: provider_protocol::ProviderSnapshotId("independent-snapshot".into()),
            source_instance_id: Some(request.instance_id),
            serialized_handle: None,
            created_at_ms: 1,
            metadata: serde_json::Value::Null,
        })
    }
    async fn delete(
        &self,
        request: provider_protocol::ProviderDeleteRequest,
    ) -> Result<provider_protocol::ProviderDeleteOutcome, provider_protocol::ProviderControlError>
    {
        if self.gate.failing("provider_delete") {
            return Err(provider_protocol::ProviderControlError::Transport {
                message: "provider delete failed".into(),
            });
        }
        if let Some(snapshot_id) = request.snapshot_id {
            return Ok(provider_protocol::ProviderDeleteOutcome {
                backend_id: request.backend_id,
                provider: provider_protocol::ProviderKind("local".into()),
                instance_id: None,
                deleted: true,
                retained_snapshots: vec![],
                deleted_snapshots: vec![snapshot_id],
                correlation: request.correlation,
            });
        }
        self.local.delete(request).await
    }
    async fn inspect(
        &self,
        request: provider_protocol::ProviderInspectRequest,
    ) -> Result<provider_protocol::ProviderInstanceStatus, provider_protocol::ProviderControlError>
    {
        self.local.inspect(request).await
    }
    async fn list_instances(
        &self,
    ) -> Result<Vec<provider_protocol::ProviderInstance>, provider_protocol::ProviderControlError>
    {
        self.local.list_instances().await
    }
}
#[async_trait]
impl backend::OperationAttach for DisconnectProvider {
    async fn attach(
        &self,
        instance: &provider_protocol::ProviderInstance,
    ) -> Result<
        Arc<dyn operation_protocol::OperationBackend>,
        provider_protocol::ProviderControlError,
    > {
        let backend = backend::OperationAttach::attach(&self.local, instance).await?;
        self.gate.hit("provider_attach").await;
        Ok(backend)
    }
}

#[tokio::test]
async fn disconnected_open_cleans_every_resource_and_publication_window() {
    use provider_protocol::ProviderLifecycle;
    use std::time::Duration;
    for stage in [
        "probe",
        "provider_create",
        "provider_attach",
        "runtime_start",
        "export",
        "describe",
        "save_before",
        "save_after",
        "unread_delivery",
    ] {
        let gate = OpenDisconnectGate::new(if stage == "unread_delivery" {
            "save_after"
        } else {
            stage
        });
        let runtime = Arc::new(DisconnectRuntime {
            inner: CompletingRuntime::default(),
            live: Default::default(),
            gate: gate.clone(),
        });
        let records = Arc::new(DisconnectRepository {
            inner: Arc::new(MapRepository::default()),
            gate: gate.clone(),
        });
        let provider = Arc::new(DisconnectProvider {
            local: backend::local::LocalProvider::new(),
            gate: gate.clone(),
        });
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            provider_protocol::ProviderKind("local".into()),
            xgovernor_manager::InstanceManagerConfig::new(20, 1024),
        ));
        let app = SessionApplication::new(
            runtime.clone(),
            [("local".into(), manager.clone())].into_iter().collect(),
            records.clone(),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(TestEnvironment),
            Arc::new(FixedTurnId),
        );
        let ctx = SecurityContext::tenant("disconnect", "test").with_quota(TenantQuota {
            max_sessions: Some(1),
            ..Default::default()
        });
        let request: SessionOpenRequest = serde_json::from_value(serde_json::json!({"runtime_id":"abandoned","conversation_id":"test","sender_id":"test","workspace":{"kind":"git","url":"https://example.invalid/test.git"}})).unwrap();
        let mut opening = Box::pin(app.open(&ctx, request.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = gate.entered.acquire() => {}
                result = &mut opening => panic!("{stage}: completed before pause: {result:?}"),
            }
        })
        .await
        .unwrap();
        if stage == "unread_delivery" {
            gate.proceed.add_permits(1);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(opening);
        gate.proceed.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let record = records.get("abandoned").await.unwrap();
                if manager.global_active_count() == 0
                    && !runtime.check_alive("abandoned").await.unwrap()
                    && record
                        .as_ref()
                        .is_none_or(|r| r.status == SessionStatus::Closed)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            provider.list_instances().await.unwrap().is_empty(),
            "{stage}"
        );
        let mut replacement = request.clone();
        replacement.runtime_id = Some("replacement".into());
        app.open(&ctx, replacement.clone()).await.unwrap();
        let mut over_limit = request;
        over_limit.runtime_id = Some("over-limit".into());
        assert!(
            matches!(
                app.open(&ctx, over_limit).await,
                Err(SessionDomainError::QuotaExceeded { .. })
            ),
            "{stage}: successful admission must still count"
        );
        app.close(&ctx, "replacement", Default::default())
            .await
            .unwrap();
        assert_eq!(manager.global_active_count(), 0);
        if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(std::path::Path::new(&dir).join(format!("disconnect-window-{stage}.json")), serde_json::json!({"window":stage,"no_provider_instances":true,"no_running_runtime":true,"record":records.get("abandoned").await.unwrap().map(|r|format!("{:?}",r.status)),"replacement_admitted":true,"successful_open_counts":true,"quota_after_close":0}).to_string()).unwrap();
        }
    }
}

#[tokio::test]
async fn duplicate_open_waits_for_abandoned_publication_cleanup() {
    use provider_protocol::ProviderLifecycle;
    use std::time::Duration;
    let gate = OpenDisconnectGate::new("save_after");
    let runtime = Arc::new(DisconnectRuntime {
        inner: CompletingRuntime::default(),
        live: Default::default(),
        gate: gate.clone(),
    });
    let records = Arc::new(DisconnectRepository {
        inner: Arc::new(MapRepository::default()),
        gate: gate.clone(),
    });
    let provider = Arc::new(DisconnectProvider {
        local: backend::local::LocalProvider::new(),
        gate: gate.clone(),
    });
    let manager = Arc::new(InstanceManager::new(
        provider.clone(),
        provider.clone(),
        Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        provider_protocol::ProviderKind("local".into()),
        xgovernor_manager::InstanceManagerConfig::new(20, 1024),
    ));
    let app = SessionApplication::new(
        runtime.clone(),
        [("local".into(), manager.clone())].into_iter().collect(),
        records.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = SecurityContext::tenant("disconnect", "test").with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    let request: SessionOpenRequest = serde_json::from_value(serde_json::json!({"runtime_id":"unacknowledged","conversation_id":"test","sender_id":"test","workspace":{"kind":"git","url":"https://example.invalid/test.git"}})).unwrap();
    let mut opening = Box::pin(app.open(&ctx, request.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = gate.entered.acquire() => {}
            result = &mut opening => panic!("open completed before publication pause: {result:?}"),
        }
    })
    .await
    .unwrap();
    gate.proceed.add_permits(1);
    // Keep the first open future unpolled: its response has not been consumed.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        records.get("unacknowledged").await.unwrap().unwrap().status,
        SessionStatus::Idle
    );
    let retry_app = app.clone();
    let retry_ctx = ctx.clone();
    let retry = tokio::spawn(async move { retry_app.open(&retry_ctx, request).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let attached_before_acknowledgement = retry.is_finished();
    drop(opening);
    let retry_result = tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if records
                .get("unacknowledged")
                .await
                .unwrap()
                .is_some_and(|r| matches!(r.status, SessionStatus::Closed | SessionStatus::Failed))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(std::path::Path::new(&dir).join("duplicate-open-publication.json"), serde_json::json!({"attached_before_acknowledgement":attached_before_acknowledgement,"retry_succeeded":retry_result.is_ok(),"record_status":format!("{:?}",records.get("unacknowledged").await.unwrap().unwrap().status),"active_record":false,"provider_active":manager.global_active_count(),"provider_instances":provider.list_instances().await.unwrap().len(),"runtime_alive":runtime.check_alive("unacknowledged").await.unwrap()}).to_string()).unwrap();
    }
    assert!(
        !attached_before_acknowledgement,
        "duplicate open must wait for publication acknowledgement"
    );
    assert!(
        matches!(retry_result, Err(SessionDomainError::NotFound { .. })),
        "abandoned published session cannot be attached"
    );
    assert!(provider.list_instances().await.unwrap().is_empty());
    assert_eq!(manager.global_active_count(), 0);
    assert!(!runtime.check_alive("unacknowledged").await.unwrap());
}

struct OpenCleanupFixture {
    app: SessionApplication,
    runtime: Arc<DisconnectRuntime>,
    records: Arc<DisconnectRepository>,
    provider: Arc<DisconnectProvider>,
    manager: Arc<InstanceManager>,
    gate: Arc<OpenDisconnectGate>,
}
impl OpenCleanupFixture {
    fn new(stage: &'static str) -> Self {
        let gate = OpenDisconnectGate::new(stage);
        let runtime = Arc::new(DisconnectRuntime {
            inner: CompletingRuntime::default(),
            live: Default::default(),
            gate: gate.clone(),
        });
        let records = Arc::new(DisconnectRepository {
            inner: Arc::new(SqliteSessionRepository::open_in_memory().unwrap()),
            gate: gate.clone(),
        });
        let provider = Arc::new(DisconnectProvider {
            local: backend::local::LocalProvider::new(),
            gate: gate.clone(),
        });
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            provider_protocol::ProviderKind("local".into()),
            xgovernor_manager::InstanceManagerConfig::new(20, 1024),
        ));
        let app = SessionApplication::new(
            runtime.clone(),
            [("local".into(), manager.clone())].into_iter().collect(),
            records.clone(),
            Arc::new(FixedTurnId),
            Arc::new(SequencedIds(std::sync::atomic::AtomicU32::new(0))),
            Arc::new(SnapshotTestEnvironment),
            Arc::new(FixedTurnId),
        );
        Self {
            app,
            runtime,
            records,
            provider,
            manager,
            gate,
        }
    }
    fn application_with_records(&self, records: Arc<dyn SessionRepository>) -> SessionApplication {
        SessionApplication::new(
            self.runtime.clone(),
            [("local".into(), self.manager.clone())]
                .into_iter()
                .collect(),
            records,
            Arc::new(FixedTurnId),
            Arc::new(SequencedIds(std::sync::atomic::AtomicU32::new(0))),
            Arc::new(SnapshotTestEnvironment),
            Arc::new(FixedTurnId),
        )
    }
    fn request(id: &str) -> SessionOpenRequest {
        serde_json::from_value(serde_json::json!({"runtime_id":id,"conversation_id":"test","sender_id":"test","workspace":{"kind":"git","url":"https://example.invalid/test.git"}})).unwrap()
    }
    async fn wait_status(&self, id: &str, status: SessionStatus) -> SessionRecord {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(record) = self.records.get(id).await.unwrap() {
                    if record.status == status {
                        return record;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    }
}
fn cleanup_evidence(name: &str, value: serde_json::Value) {
    if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            std::path::Path::new(&dir).join(format!("{name}.json")),
            serde_json::to_vec_pretty(&value).unwrap(),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn unread_open_does_not_block_other_sessions() {
    use std::time::Duration;
    let f = OpenCleanupFixture::new("save_after");
    let ctx = SecurityContext::tenant("publication", "test");
    let mut opening = Box::pin(f.app.open(&ctx, OpenCleanupFixture::request("unread")));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = f.gate.entered.acquire() => {}
            result = &mut opening => panic!("open finished before pause: {result:?}"),
        }
    })
    .await
    .unwrap();
    f.gate.proceed.add_permits(1);
    // The A future is kept alive without polling its queued response. Reaching
    // this same-ID barrier proves that acknowledgement has not completed.
    let mut same_id = Box::pin(f.app.open(&ctx, OpenCleanupFixture::request("unread")));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut same_id)
            .await
            .is_err()
    );
    let mut same_checkpoint = Box::pin(f.app.checkpoint(
        &ctx,
        serde_json::from_value(serde_json::json!({"runtime_id":"unread"})).unwrap(),
    ));
    let checkpoint_wait =
        tokio::time::timeout(Duration::from_millis(100), &mut same_checkpoint).await;
    let other = tokio::time::timeout(Duration::from_secs(5), async {
        f.app
            .open(&ctx, OpenCleanupFixture::request("independent"))
            .await
            .unwrap();
        let checkpoint = f
            .app
            .checkpoint(
                &ctx,
                serde_json::from_value(serde_json::json!({"runtime_id":"independent"})).unwrap(),
            )
            .await
            .unwrap();
        assert!(f
            .records
            .inner
            .get_checkpoint(&checkpoint.checkpoint_id)
            .await
            .unwrap()
            .is_some());
        f.app
            .close(&ctx, "independent", Default::default())
            .await
            .unwrap();
    })
    .await;
    // Drop dependent futures before cleaning up A, even on the negative control.
    drop(same_id);
    drop(same_checkpoint);
    drop(opening);
    f.wait_status("unread", SessionStatus::Closed).await;
    cleanup_evidence(
        "independent-publication",
        serde_json::json!({"other_open_checkpoint_close_completed":other.is_ok(),"same_runtime_blocked":true,"unread_closed":true}),
    );
    other.expect("unread open blocked an unrelated open, checkpoint or close");
    assert!(
        checkpoint_wait.is_err(),
        "same-ID checkpoint did not wait: {checkpoint_wait:?}"
    );
    assert_eq!(f.manager.global_active_count(), 0);
    assert!(f.runtime.live.lock().unwrap().is_empty());
}

#[tokio::test]
async fn abandoned_open_retains_quota_until_cleanup_is_confirmed() {
    use provider_protocol::ProviderLifecycle;
    use std::time::Duration;
    let ctx = SecurityContext::tenant("cleanup", "test").with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    for stage in [
        "export",
        "describe",
        "save_before",
        "save_after",
        "unread_delivery",
    ] {
        for cleanup in ["none", "runtime_stop", "provider_delete", "save_closed"] {
            let pause = if stage == "unread_delivery" {
                "save_after"
            } else {
                stage
            };
            let f = OpenCleanupFixture::new(pause);
            if stage != "unread_delivery" {
                f.gate.failures.lock().unwrap().insert(stage);
            }
            if cleanup != "none" {
                f.gate.failures.lock().unwrap().insert(cleanup);
            }
            let mut opening = Box::pin(f.app.open(&ctx, OpenCleanupFixture::request("abandoned")));
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    _ = f.gate.entered.acquire() => {}
                    result = &mut opening => panic!("{stage}/{cleanup}: completed before pause: {result:?}"),
                }
            }).await.unwrap();
            if stage == "unread_delivery" {
                f.gate.proceed.add_permits(1);
                // Queue delivery while the caller remains suspended.
                let mut visible = Box::pin(f.app.check_visible(&ctx, "abandoned"));
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), &mut visible)
                        .await
                        .is_err()
                );
            }
            drop(opening);
            f.gate.proceed.add_permits(1);
            let retained = cleanup != "none";
            // check_alive crosses the per-runtime barrier, so cleanup has
            // finished (successfully or with an error) before we inspect it.
            let alive =
                tokio::time::timeout(Duration::from_secs(5), f.app.check_alive(&ctx, "abandoned"))
                    .await
                    .unwrap()
                    .unwrap();
            let record = f.records.get("abandoned").await.unwrap().unwrap();
            assert_eq!(
                record.status,
                if retained {
                    if matches!(stage, "save_after" | "unread_delivery") {
                        SessionStatus::Idle
                    } else {
                        SessionStatus::Opening
                    }
                } else {
                    SessionStatus::Closed
                },
                "{stage}/{cleanup}"
            );
            let expected_instances =
                usize::from(matches!(cleanup, "runtime_stop" | "provider_delete"));
            assert_eq!(
                f.manager.global_active_count(),
                expected_instances,
                "{stage}/{cleanup}"
            );
            assert_eq!(
                f.provider.list_instances().await.unwrap().len(),
                expected_instances
            );
            assert_eq!(alive, cleanup == "runtime_stop");
            assert_eq!(
                f.runtime.check_alive("abandoned").await.unwrap(),
                cleanup == "runtime_stop"
            );
            if retained {
                assert!(f.gate.failures_hit.lock().unwrap().contains(cleanup));
                assert!(matches!(
                    f.app
                        .open(&ctx, OpenCleanupFixture::request("abandoned"))
                        .await,
                    Err(SessionDomainError::Unavailable { .. })
                ));
                assert!(
                    matches!(
                        f.app
                            .open(
                                &ctx,
                                OpenCleanupFixture::request("replacement-before-restore")
                            )
                            .await,
                        Err(SessionDomainError::QuotaExceeded { .. })
                    ),
                    "{stage}/{cleanup}: running counter released quota before cleanup"
                );
                // Reconstruct the admission counter from the actual SQLite row.
                f.app.restore_tenant_session_counts().await.unwrap();
                assert!(
                    matches!(
                        f.app
                            .open(&ctx, OpenCleanupFixture::request("replacement"))
                            .await,
                        Err(SessionDomainError::QuotaExceeded { .. })
                    ),
                    "{stage}/{cleanup}: released quota before cleanup"
                );
                assert_eq!(
                    f.records
                        .active_session_counts_by_tenant()
                        .await
                        .unwrap()
                        .get("cleanup"),
                    Some(&1)
                );
                f.gate.failures.lock().unwrap().clear();
                f.app
                    .close(&ctx, "abandoned", Default::default())
                    .await
                    .unwrap();
            }
            f.gate.failures.lock().unwrap().clear();
            f.app
                .open(&ctx, OpenCleanupFixture::request("replacement"))
                .await
                .unwrap();
            assert!(matches!(
                f.app
                    .open(&ctx, OpenCleanupFixture::request("over-limit"))
                    .await,
                Err(SessionDomainError::QuotaExceeded { .. })
            ));
            f.app
                .close(&ctx, "replacement", Default::default())
                .await
                .unwrap();
            assert_eq!(f.manager.global_active_count(), 0);
            assert!(f.provider.list_instances().await.unwrap().is_empty());
            assert!(f.runtime.live.lock().unwrap().is_empty());
            cleanup_evidence(
                &format!("cleanup-{stage}-{cleanup}"),
                serde_json::json!({"window":stage,"cleanup_failure":cleanup,"retained_until_cleanup":retained,"record_before_retry":format!("{:?}",record.status),"active_instances_before_retry":expected_instances,"runtime_alive_before_retry":alive,"quota_rejected_before_restore":retained,"quota_restored_from_sqlite":retained,"replacement_admitted_after_cleanup":true,"normal_open_counts":true,"final_instances":0}),
            );
        }
    }
}

#[tokio::test]
async fn ordinary_preflight_failure_releases_tenant_quota() {
    let f = OpenCleanupFixture::new("never");
    f.gate.failures.lock().unwrap().insert("probe");
    let ctx = SecurityContext::tenant("preflight", "test").with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    assert!(matches!(
        f.app
            .open(&ctx, OpenCleanupFixture::request("rejected"))
            .await,
        Err(SessionDomainError::InvalidRequest { .. })
    ));
    assert!(f.records.get("rejected").await.unwrap().is_none());
    assert_eq!(f.manager.global_active_count(), 0);
    f.gate.failures.lock().unwrap().clear();
    f.app
        .open(&ctx, OpenCleanupFixture::request("accepted"))
        .await
        .unwrap();
    f.app
        .close(&ctx, "accepted", Default::default())
        .await
        .unwrap();
    assert_eq!(f.manager.global_active_count(), 0);
}

#[tokio::test]
async fn creation_targets_share_the_open_publication_barrier() {
    use std::time::Duration;
    for kind in ["load", "fork"] {
        let f = OpenCleanupFixture::new("opening_saved");
        let ctx = SecurityContext::tenant("creation", "test");
        f.gate.used.store(true, std::sync::atomic::Ordering::SeqCst);
        f.app
            .open(&ctx, OpenCleanupFixture::request("parent"))
            .await
            .unwrap();
        f.app.check_visible(&ctx, "parent").await.unwrap();
        f.app
            .open(&ctx, OpenCleanupFixture::request("unrelated"))
            .await
            .unwrap();
        f.app.check_visible(&ctx, "unrelated").await.unwrap();
        let checkpoint = f
            .app
            .checkpoint(
                &ctx,
                serde_json::from_value(serde_json::json!({"runtime_id":"parent"})).unwrap(),
            )
            .await
            .unwrap();
        f.gate
            .used
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let mut opening = Box::pin(f.app.open(&ctx, OpenCleanupFixture::request("target")));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = f.gate.entered.acquire() => {}
                result = &mut opening => panic!("open finished before allocation: {result:?}"),
            }
        })
        .await
        .unwrap();
        let initial = f.records.get("target").await.unwrap().unwrap();
        assert_eq!(initial.status, SessionStatus::Opening);
        assert_eq!(f.manager.global_active_count(), 2);
        let app = f.app.clone();
        let other_ctx = ctx.clone();
        let mut competing = Box::pin(async move {
            if kind == "load" {
                app.load_checkpoint(&other_ctx, serde_json::from_value(serde_json::json!({"checkpoint_id":checkpoint.checkpoint_id,"runtime_id":"target"})).unwrap()).await
            } else {
                app.fork(
                    &other_ctx,
                    serde_json::from_value(
                        serde_json::json!({"parent_runtime_id":"parent","runtime_id":"target"}),
                    )
                    .unwrap(),
                )
                .await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut competing)
                .await
                .is_err(),
            "{kind}: target bypassed the open barrier"
        );
        assert_eq!(f.records.get("target").await.unwrap(), Some(initial));
        assert_eq!(f.manager.global_active_count(), 2);
        // While the competing target is waiting, it must not own the global
        // snapshot transaction and prevent an unrelated checkpoint.
        tokio::time::timeout(
            Duration::from_secs(5),
            f.app.checkpoint(
                &ctx,
                serde_json::from_value(serde_json::json!({"runtime_id":"unrelated"})).unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        f.gate.proceed.add_permits(1);
        let opened = tokio::time::timeout(Duration::from_secs(5), &mut opening)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.runtime_id, "target");
        let error = tokio::time::timeout(Duration::from_secs(5), competing)
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, SessionDomainError::Conflict { .. }),
            "{kind}: {error:?}"
        );
        assert_eq!(
            f.records
                .get("target")
                .await
                .unwrap()
                .unwrap()
                .conversation_id,
            "test"
        );
        assert_eq!(f.manager.global_active_count(), 3);
        assert!(f.runtime.check_alive("target").await.unwrap());
        f.app
            .close(&ctx, "target", Default::default())
            .await
            .unwrap();
        assert!(f.runtime.check_alive("parent").await.unwrap());
        f.app
            .close(&ctx, "parent", Default::default())
            .await
            .unwrap();
        f.app
            .close(&ctx, "unrelated", Default::default())
            .await
            .unwrap();
        cleanup_evidence(
            &format!("creation-barrier-{kind}"),
            serde_json::json!({"competing_blocked":true,"opening_unchanged":true,"independent_checkpoint_completed":true,"target_conflict":true,"target_and_parent_preserved":true,"final_instances":f.manager.global_active_count()}),
        );
    }
}

#[tokio::test]
async fn creation_targets_reject_existing_records_and_order_multiple_ids() {
    use std::time::Duration;
    let f = OpenCleanupFixture::new("never");
    let ctx = SecurityContext::tenant("creation", "test");
    f.app
        .open(&ctx, OpenCleanupFixture::request("a"))
        .await
        .unwrap();
    f.app
        .open(&ctx, OpenCleanupFixture::request("z"))
        .await
        .unwrap();
    let checkpoint = f
        .app
        .checkpoint(
            &ctx,
            serde_json::from_value(serde_json::json!({"runtime_id":"a"})).unwrap(),
        )
        .await
        .unwrap();
    let a = f.records.get("a").await.unwrap().unwrap();
    for target in ["a", "z"] {
        assert!(matches!(f.app.load_checkpoint(&ctx, serde_json::from_value(serde_json::json!({"checkpoint_id":checkpoint.checkpoint_id,"runtime_id":target})).unwrap()).await, Err(SessionDomainError::Conflict { .. })));
    }
    let fork_a = f.app.fork(
        &ctx,
        serde_json::from_value(serde_json::json!({"parent_runtime_id":"a","runtime_id":"z"}))
            .unwrap(),
    );
    let fork_z = f.app.fork(
        &ctx,
        serde_json::from_value(serde_json::json!({"parent_runtime_id":"z","runtime_id":"a"}))
            .unwrap(),
    );
    let (left, right) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(fork_a, fork_z)
    })
    .await
    .unwrap();
    assert!(matches!(left, Err(SessionDomainError::Conflict { .. })));
    assert!(matches!(right, Err(SessionDomainError::Conflict { .. })));
    assert!(matches!(
        f.app
            .fork(
                &ctx,
                serde_json::from_value(
                    serde_json::json!({"parent_runtime_id":"a","runtime_id":"a"})
                )
                .unwrap()
            )
            .await,
        Err(SessionDomainError::Conflict { .. })
    ));
    let foreign = SecurityContext::tenant("foreign", "test");
    assert!(matches!(
        f.app
            .load_checkpoint(
                &foreign,
                serde_json::from_value(
                    serde_json::json!({"checkpoint_id":checkpoint.checkpoint_id,"runtime_id":"a"})
                )
                .unwrap()
            )
            .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    assert_eq!(f.records.get("a").await.unwrap(), Some(a));
    f.app.close(&ctx, "a", Default::default()).await.unwrap();
    assert!(matches!(
        f.app
            .load_checkpoint(
                &ctx,
                serde_json::from_value(
                    serde_json::json!({"checkpoint_id":checkpoint.checkpoint_id,"runtime_id":"a"})
                )
                .unwrap()
            )
            .await,
        Err(SessionDomainError::Conflict { .. })
    ));
    f.app.close(&ctx, "z", Default::default()).await.unwrap();
    cleanup_evidence(
        "creation-target-checks",
        serde_json::json!({"existing_targets_rejected":true,"opposing_ids_completed":true,"same_parent_target_rejected":true,"foreign_target_not_found":true,"closed_target_not_overwritten":true}),
    );
}

#[tokio::test]
async fn incomplete_open_fence_survives_combined_failures_and_reopen() {
    use std::time::Duration;
    for stage in ["save_after", "unread_delivery"] {
        for cleanup in ["runtime_stop", "provider_delete", "save_closed"] {
            let f = OpenCleanupFixture::new("save_after");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sessions.sqlite");
            let durable = Arc::new(SqliteSessionRepository::open(&path).unwrap());
            let records = Arc::new(DisconnectRepository {
                inner: durable.clone(),
                gate: f.gate.clone(),
            });
            let app = f.application_with_records(records.clone());
            let ctx = SecurityContext::tenant("fence", "test").with_quota(TenantQuota {
                max_sessions: Some(1),
                ..Default::default()
            });
            f.gate
                .failures
                .lock()
                .unwrap()
                .extend([cleanup, "opening_rewrite"]);
            if stage == "save_after" {
                f.gate.failures.lock().unwrap().insert("save_after");
            }
            let mut opening = Box::pin(app.open(&ctx, OpenCleanupFixture::request("pending")));
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    _ = f.gate.entered.acquire() => {}
                    result = &mut opening => panic!("completed before publication: {result:?}"),
                }
            })
            .await
            .unwrap();
            if stage == "unread_delivery" {
                f.gate.proceed.add_permits(1);
                let mut visible = Box::pin(app.check_visible(&ctx, "pending"));
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), &mut visible)
                        .await
                        .is_err()
                );
            }
            drop(opening);
            f.gate.proceed.add_permits(1);
            let _ = tokio::time::timeout(Duration::from_secs(5), app.check_alive(&ctx, "pending"))
                .await
                .unwrap()
                .unwrap();
            let record = records.get("pending").await.unwrap().unwrap();
            assert_eq!(record.status, SessionStatus::Idle);
            assert!(
                matches!(
                    app.open(&ctx, OpenCleanupFixture::request("pending")).await,
                    Err(SessionDomainError::Unavailable { .. })
                ),
                "{stage}/{cleanup}: attached an incomplete open"
            );
            assert!(matches!(
                app.open(&ctx, OpenCleanupFixture::request("replacement"))
                    .await,
                Err(SessionDomainError::QuotaExceeded { .. })
            ));
            let reopened = Arc::new(SqliteSessionRepository::open(&path).unwrap());
            let restored = f.application_with_records(reopened.clone());
            restored.restore_tenant_session_counts().await.unwrap();
            restored.reconcile_snapshot_intents().await.unwrap();
            assert!(reopened
                .operation_intents()
                .await
                .unwrap()
                .iter()
                .any(|(_, b)| b["kind"] == "open"));
            assert!(matches!(
                restored
                    .open(&ctx, OpenCleanupFixture::request("pending"))
                    .await,
                Err(SessionDomainError::Unavailable { .. })
            ));
            assert!(matches!(
                restored.check_visible(&ctx, "pending").await,
                Err(SessionDomainError::Unavailable { .. })
            ));
            assert!(matches!(
                restored
                    .open(&ctx, OpenCleanupFixture::request("replacement"))
                    .await,
                Err(SessionDomainError::QuotaExceeded { .. })
            ));
            f.gate.failures.lock().unwrap().clear();
            restored
                .close(&ctx, "pending", Default::default())
                .await
                .unwrap();
            assert!(reopened.operation_intents().await.unwrap().is_empty());
            restored
                .open(&ctx, OpenCleanupFixture::request("replacement"))
                .await
                .unwrap();
            restored
                .close(&ctx, "replacement", Default::default())
                .await
                .unwrap();
            cleanup_evidence(
                &format!("durable-fence-{stage}-{cleanup}"),
                serde_json::json!({"database_state":"idle","pending_intent_retained":true,"attachment_rejected_before_restart":true,"quota_rejected_before_restore":true,"database_reopened":true,"attachment_rejected_after_restart":true,"quota_rejected_after_restore":true,"close_retry_succeeded":true,"final_instances":f.manager.global_active_count()}),
            );
        }
    }
}

#[tokio::test]
async fn closed_open_intent_restores_quota_and_repeated_close_preserves_siblings() {
    use std::time::Duration;
    let f = OpenCleanupFixture::new("save_after");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("quota.sqlite");
    let records = Arc::new(DisconnectRepository {
        inner: Arc::new(SqliteSessionRepository::open(&path).unwrap()),
        gate: f.gate.clone(),
    });
    let app = f.application_with_records(records.clone());
    let ctx = SecurityContext::tenant("closed-intent", "test").with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    f.gate.failures.lock().unwrap().insert("delete_intent");
    let mut opening = Box::pin(app.open(&ctx, OpenCleanupFixture::request("a")));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! { _ = f.gate.entered.acquire() => {}, result = &mut opening => panic!("completed before gate: {result:?}") }
    }).await.unwrap();
    drop(opening);
    f.gate.proceed.add_permits(1);
    app.check_alive(&ctx, "a").await.unwrap();
    assert!(f
        .gate
        .failures_hit
        .lock()
        .unwrap()
        .contains("delete_intent"));
    assert_eq!(
        records.get("a").await.unwrap().unwrap().status,
        SessionStatus::Closed
    );
    assert!(matches!(
        app.open(&ctx, OpenCleanupFixture::request("b-running"))
            .await,
        Err(SessionDomainError::QuotaExceeded { .. })
    ));
    let reopened = Arc::new(SqliteSessionRepository::open(&path).unwrap());
    let restored = f.application_with_records(reopened.clone());
    restored.restore_tenant_session_counts().await.unwrap();
    let restored_count = reopened
        .active_session_counts_by_tenant()
        .await
        .unwrap()
        .get("closed-intent")
        .copied()
        .unwrap_or(0);
    let b = restored.open(&ctx, OpenCleanupFixture::request("b")).await;
    let b_rejected_before_cleanup = matches!(b, Err(SessionDomainError::QuotaExceeded { .. }));
    // Follow through even on an undercounting implementation: if B was already
    // admitted, retrying A must still never release B's slot.
    f.gate.failures.lock().unwrap().clear();
    restored.close(&ctx, "a", Default::default()).await.unwrap();
    if b_rejected_before_cleanup {
        restored
            .open(&ctx, OpenCleanupFixture::request("b"))
            .await
            .unwrap();
    } else {
        b.unwrap();
    }
    restored.close(&ctx, "a", Default::default()).await.unwrap();
    restored.reclaim(&ctx, "a").await.unwrap();
    let c = restored.open(&ctx, OpenCleanupFixture::request("c")).await;
    let c_rejected = matches!(c, Err(SessionDomainError::QuotaExceeded { .. }));
    cleanup_evidence(
        "closed-intent-quota",
        serde_json::json!({"closed_with_intent":true,"restored_count":restored_count,"b_rejected_until_a_retires":b_rejected_before_cleanup,"c_rejected_after_repeated_close_a":c_rejected}),
    );
    if c.is_ok() {
        restored.close(&ctx, "c", Default::default()).await.unwrap();
    }
    restored.close(&ctx, "b", Default::default()).await.unwrap();
    assert!(
        b_rejected_before_cleanup,
        "Closed plus open intent must still own quota after restore"
    );
    assert!(c_rejected, "retry close released a sibling session's quota");
    assert_eq!(restored_count, 1);
}

async fn confirmation_failure_keeps_quota(fault: &'static str, marker_cleared: bool) {
    use std::time::Duration;
    let f = OpenCleanupFixture::new(fault);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("confirmation.sqlite");
    let records = Arc::new(DisconnectRepository {
        inner: Arc::new(SqliteSessionRepository::open(&path).unwrap()),
        gate: f.gate.clone(),
    });
    let app = f.application_with_records(records.clone());
    let ctx = SecurityContext::tenant("confirmation", "test").with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    f.gate.failures.lock().unwrap().insert(fault);
    // The caller consumes success before the selected confirmation write.
    app.open(&ctx, OpenCleanupFixture::request("a"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), f.gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    f.gate.proceed.add_permits(1);
    app.check_alive(&ctx, "a").await.unwrap();
    assert!(f.gate.failures_hit.lock().unwrap().contains(fault));
    let record = records.get("a").await.unwrap().unwrap();
    assert_eq!(record.status, SessionStatus::Idle);
    assert_eq!(record.last_error.is_none(), marker_cleared);
    assert!(records
        .operation_intents()
        .await
        .unwrap()
        .iter()
        .any(|(id, b)| id == "open:a" && b["kind"] == "open"));
    assert!(matches!(
        app.open(&ctx, OpenCleanupFixture::request("a")).await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    assert!(matches!(
        app.open(&ctx, OpenCleanupFixture::request("b-running"))
            .await,
        Err(SessionDomainError::QuotaExceeded { .. })
    ));
    let reopened = Arc::new(SqliteSessionRepository::open(&path).unwrap());
    let recovery_records = Arc::new(DisconnectRepository {
        inner: reopened.clone(),
        gate: f.gate.clone(),
    });
    let restored = f.application_with_records(recovery_records);
    restored.restore_tenant_session_counts().await.unwrap();
    assert_eq!(
        reopened
            .active_session_counts_by_tenant()
            .await
            .unwrap()
            .get("confirmation"),
        Some(&1)
    );
    assert!(matches!(
        restored.open(&ctx, OpenCleanupFixture::request("a")).await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    assert!(matches!(
        restored
            .open(&ctx, OpenCleanupFixture::request("b-reopened"))
            .await,
        Err(SessionDomainError::QuotaExceeded { .. })
    ));
    if fault == "delete_intent" {
        assert!(restored.close(&ctx, "a", Default::default()).await.is_err());
        assert_eq!(
            reopened.get("a").await.unwrap().unwrap().status,
            SessionStatus::Closed
        );
        assert_eq!(
            reopened
                .active_session_counts_by_tenant()
                .await
                .unwrap()
                .get("confirmation"),
            Some(&1)
        );
        assert!(matches!(
            restored
                .open(&ctx, OpenCleanupFixture::request("still-blocked"))
                .await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
    }
    f.gate.failures.lock().unwrap().clear();
    restored.close(&ctx, "a", Default::default()).await.unwrap();
    assert!(reopened.operation_intents().await.unwrap().is_empty());
    restored
        .open(&ctx, OpenCleanupFixture::request("b"))
        .await
        .unwrap();
    restored.close(&ctx, "a", Default::default()).await.unwrap();
    assert!(matches!(
        restored.open(&ctx, OpenCleanupFixture::request("c")).await,
        Err(SessionDomainError::QuotaExceeded { .. })
    ));
    restored.close(&ctx, "b", Default::default()).await.unwrap();
    assert_eq!(f.manager.global_active_count(), 0);
    cleanup_evidence(
        &format!("confirmation-{fault}"),
        serde_json::json!({"caller_consumed_success":true,"fault_hit":true,"record_marker_cleared":marker_cleared,"intent_retained":true,"attachment_rejected_running_and_reopened":true,"quota_rejected_running_and_reopened":true,"close_releases_only_once":true}),
    );
}

#[tokio::test]
async fn confirmation_save_failures_retain_quota_and_block_attachment_after_reopen() {
    confirmation_failure_keeps_quota("confirmation_before", false).await;
    confirmation_failure_keeps_quota("confirmation_after", true).await;
}

#[tokio::test]
async fn only_open_intent_blocks_attachment_and_retires_once_after_reopen() {
    confirmation_failure_keeps_quota("delete_intent", true).await;
}

#[tokio::test]
async fn committed_close_errors_update_only_their_own_quota_slot() {
    for fault in ["save_closed_after", "delete_intent_after"] {
        let f = OpenCleanupFixture::new("never");
        let ctx = SecurityContext::tenant("ambiguous-close", "test").with_quota(TenantQuota {
            max_sessions: Some(1),
            ..Default::default()
        });
        f.app
            .open(&ctx, OpenCleanupFixture::request("a"))
            .await
            .unwrap();
        f.app.check_visible(&ctx, "a").await.unwrap();
        f.gate.failures.lock().unwrap().insert(fault);
        assert!(f.app.close(&ctx, "a", Default::default()).await.is_err());
        assert!(f.gate.failures_hit.lock().unwrap().contains(fault));
        // Both durable predicates are false despite the acknowledgement error.
        assert!(f.records.quota_session_owners().await.unwrap().is_empty());
        f.gate.failures.lock().unwrap().clear();
        f.app
            .open(&ctx, OpenCleanupFixture::request("b"))
            .await
            .unwrap();
        f.app.close(&ctx, "a", Default::default()).await.unwrap();
        assert!(matches!(
            f.app.open(&ctx, OpenCleanupFixture::request("c")).await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        f.app.close(&ctx, "b", Default::default()).await.unwrap();
        cleanup_evidence(
            &format!("quota-transition-{fault}"),
            serde_json::json!({"committed_failure_observed":true,"replacement_admitted_after_nonholding_transition":true,"repeated_close_preserves_replacement":true}),
        );
    }
}

#[tokio::test]
async fn unverified_initial_save_has_retryable_admission_recovery() {
    for write in ["opening_save_before", "opening_save_after"] {
        for verification in ["recovery_get", "recovery_intents"] {
            if write == "opening_save_after" && verification == "recovery_intents" {
                continue;
            }
            for retry in ["open", "close", "reclaim", "restore"] {
                let f = OpenCleanupFixture::new("never");
                let ctx = SecurityContext::tenant("unverified", "test").with_quota(TenantQuota {
                    max_sessions: Some(1),
                    ..Default::default()
                });
                f.gate
                    .failures
                    .lock()
                    .unwrap()
                    .extend([write, verification]);
                assert!(f
                    .app
                    .open(&ctx, OpenCleanupFixture::request("pending"))
                    .await
                    .is_err());
                assert!(f.gate.failures_hit.lock().unwrap().contains(write));
                assert!(f.gate.failures_hit.lock().unwrap().contains(verification));
                assert_eq!(f.manager.global_active_count(), 0);
                assert!(f.runtime.live.lock().unwrap().is_empty());
                // Leave only the verification fault active: another ID cannot
                // consume quota while the original admission remains unknown.
                f.gate.failures.lock().unwrap().remove(write);
                assert!(f
                    .app
                    .open(&ctx, OpenCleanupFixture::request("unrelated"))
                    .await
                    .is_err());
                let foreign = SecurityContext::tenant("foreign", "test");
                assert!(matches!(
                    f.app.close(&foreign, "pending", Default::default()).await,
                    Err(SessionDomainError::NotFound { .. })
                ));
                f.gate.failures.lock().unwrap().clear();
                let durable = write == "opening_save_after";
                match retry {
                    "open" => {
                        let result = f
                            .app
                            .open(&ctx, OpenCleanupFixture::request("pending"))
                            .await;
                        if durable {
                            assert!(matches!(
                                result,
                                Err(SessionDomainError::Unavailable { .. })
                            ));
                        } else {
                            result.unwrap();
                        }
                        f.app
                            .close(&ctx, "pending", Default::default())
                            .await
                            .unwrap();
                    }
                    "close" => {
                        let result = f.app.close(&ctx, "pending", Default::default()).await;
                        if durable {
                            result.unwrap();
                        } else {
                            assert!(matches!(result, Err(SessionDomainError::NotFound { .. })));
                        }
                    }
                    "reclaim" => {
                        let result = f.app.reclaim(&ctx, "pending").await;
                        if durable {
                            result.unwrap();
                        } else {
                            assert!(matches!(result, Err(SessionDomainError::NotFound { .. })));
                        }
                    }
                    _ => {
                        f.app.restore_tenant_session_counts().await.unwrap();
                        if durable {
                            f.app
                                .close(&ctx, "pending", Default::default())
                                .await
                                .unwrap();
                        }
                    }
                }
                f.app
                    .open(&ctx, OpenCleanupFixture::request("replacement"))
                    .await
                    .unwrap();
                assert!(matches!(
                    f.app
                        .open(&ctx, OpenCleanupFixture::request("over-limit"))
                        .await,
                    Err(SessionDomainError::QuotaExceeded { .. })
                ));
                f.app
                    .close(&ctx, "replacement", Default::default())
                    .await
                    .unwrap();
                assert_eq!(f.manager.global_active_count(), 0);
                cleanup_evidence(
                    &format!("unverified-{write}-{verification}-{retry}"),
                    serde_json::json!({"write_fault":write,"verification_fault":verification,"recovery":retry,"original_record_durable":durable,"no_resources_before_recovery":true,"replacement_admitted":true,"normal_quota_enforced":true}),
                );
            }
        }
    }
}

#[tokio::test]
async fn branch_intent_save_failures_recover_admission_without_touching_source() {
    for kind in ["load", "fork"] {
        let phases: &[&'static str] = if kind == "load" {
            &["intent_initial_before", "intent_initial_after"]
        } else {
            &[
                "intent_initial_before",
                "intent_initial_after",
                "intent_history_before",
                "intent_history_after",
                "intent_snapshot_before",
                "intent_snapshot_after",
            ]
        };
        for &fault in phases {
            for verification_failed in [false, true] {
                let f = OpenCleanupFixture::new("never");
                let ctx =
                    SecurityContext::tenant("branch-admission", "test").with_quota(TenantQuota {
                        max_sessions: Some(2),
                        ..Default::default()
                    });
                f.app
                    .open(&ctx, OpenCleanupFixture::request("parent"))
                    .await
                    .unwrap();
                f.app.check_visible(&ctx, "parent").await.unwrap();
                let checkpoint = f
                    .app
                    .checkpoint(
                        &ctx,
                        serde_json::from_value(serde_json::json!({"runtime_id":"parent"})).unwrap(),
                    )
                    .await
                    .unwrap();
                f.gate.failures.lock().unwrap().insert(fault);
                if verification_failed {
                    f.gate.failures.lock().unwrap().insert("recovery_get");
                }
                let result = if kind == "load" {
                    f.app.load_checkpoint(&ctx, serde_json::from_value(serde_json::json!({"checkpoint_id":checkpoint.checkpoint_id,"runtime_id":"target"})).unwrap()).await
                } else {
                    f.app.fork(&ctx, serde_json::from_value(serde_json::json!({"parent_runtime_id":"parent","runtime_id":"target"})).unwrap()).await
                };
                assert!(result.is_err(), "{kind}/{fault}");
                assert!(f.gate.failures_hit.lock().unwrap().contains(fault));
                if verification_failed {
                    assert!(f.gate.failures_hit.lock().unwrap().contains("recovery_get"));
                }
                f.gate.failures.lock().unwrap().clear();
                if verification_failed {
                    // A missing record still has a same-ID close path which
                    // retries cleanup from the retained admission handles.
                    assert!(
                        matches!(
                            f.app.close(&ctx, "target", Default::default()).await,
                            Err(SessionDomainError::NotFound { .. })
                        ),
                        "{kind}/{fault}"
                    );
                }
                assert!(f.records.get("target").await.unwrap().is_none());
                assert!(!f
                    .records
                    .operation_intents()
                    .await
                    .unwrap()
                    .iter()
                    .any(|(_, b)| b["target"] == "target"));
                assert_eq!(f.manager.global_active_count(), 1, "{kind}/{fault}");
                assert!(f.runtime.check_alive("parent").await.unwrap());
                f.app
                    .open(&ctx, OpenCleanupFixture::request("target"))
                    .await
                    .unwrap();
                assert!(matches!(
                    f.app
                        .open(&ctx, OpenCleanupFixture::request("over-limit"))
                        .await,
                    Err(SessionDomainError::QuotaExceeded { .. })
                ));
                f.app
                    .close(&ctx, "target", Default::default())
                    .await
                    .unwrap();
                f.app
                    .close(&ctx, "parent", Default::default())
                    .await
                    .unwrap();
                cleanup_evidence(
                    &format!("branch-{kind}-{fault}-{verification_failed}"),
                    serde_json::json!({"kind":kind,"fault":fault,"verification_failed":verification_failed,"source_preserved":true,"target_record_absent_after_cleanup":true,"target_intent_retired":true,"same_id_readmitted":true,"normal_quota_enforced":true,"final_instances":f.manager.global_active_count()}),
                );
            }
        }
    }
}

#[tokio::test]
async fn unpublished_branch_cleanup_failures_retain_a_retry_path() {
    for cleanup_fault in ["runtime_stop", "provider_delete"] {
        let f = OpenCleanupFixture::new("never");
        let ctx = SecurityContext::tenant("cleanup-retry", "test").with_quota(TenantQuota {
            max_sessions: Some(2),
            ..Default::default()
        });
        f.app
            .open(&ctx, OpenCleanupFixture::request("parent"))
            .await
            .unwrap();
        f.app.check_visible(&ctx, "parent").await.unwrap();
        let write_fault = if cleanup_fault == "runtime_stop" {
            "save_before"
        } else {
            "intent_snapshot_before"
        };
        f.gate
            .failures
            .lock()
            .unwrap()
            .extend([write_fault, cleanup_fault]);
        assert!(f
            .app
            .fork(
                &ctx,
                serde_json::from_value(
                    serde_json::json!({"parent_runtime_id":"parent","runtime_id":"target"})
                )
                .unwrap()
            )
            .await
            .is_err());
        assert!(f.gate.failures_hit.lock().unwrap().contains(cleanup_fault));
        assert!(f
            .app
            .open(&ctx, OpenCleanupFixture::request("unrelated"))
            .await
            .is_err());
        assert!(f
            .app
            .close(&ctx, "target", Default::default())
            .await
            .is_err());
        f.gate.failures.lock().unwrap().clear();
        // Recovery is an explicit retry too: it must finish pending cleanup
        // before replacing the in-memory admission set with durable owners.
        f.app.restore_tenant_session_counts().await.unwrap();
        assert!(f.records.get("target").await.unwrap().is_none());
        assert!(!f
            .records
            .operation_intents()
            .await
            .unwrap()
            .iter()
            .any(|(_, b)| b["target"] == "target"));
        assert!(f.runtime.check_alive("parent").await.unwrap());
        f.app
            .open(&ctx, OpenCleanupFixture::request("target"))
            .await
            .unwrap();
        assert!(matches!(
            f.app
                .open(&ctx, OpenCleanupFixture::request("over-limit"))
                .await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        f.app
            .close(&ctx, "target", Default::default())
            .await
            .unwrap();
        f.app
            .close(&ctx, "parent", Default::default())
            .await
            .unwrap();
        cleanup_evidence(
            &format!("admission-cleanup-{cleanup_fault}"),
            serde_json::json!({"cleanup_failure_hit":true,"retained_until_explicit_recovery":true,"source_preserved":true,"same_id_readmitted":true,"final_instances":f.manager.global_active_count()}),
        );
    }
}

#[tokio::test]
async fn admission_retry_waits_for_snapshot_recovery_to_finish() {
    use std::time::Duration;
    let f = OpenCleanupFixture::new("intent_scan");
    f.gate.used.store(true, std::sync::atomic::Ordering::SeqCst);
    let ctx = SecurityContext::tenant("recovery-order", "test").with_quota(TenantQuota {
        max_sessions: Some(2),
        ..Default::default()
    });
    f.app
        .open(&ctx, OpenCleanupFixture::request("parent"))
        .await
        .unwrap();
    f.app.check_visible(&ctx, "parent").await.unwrap();
    f.gate
        .failures
        .lock()
        .unwrap()
        .extend(["intent_history_before", "recovery_get"]);
    assert!(f
        .app
        .fork(
            &ctx,
            serde_json::from_value(
                serde_json::json!({"parent_runtime_id":"parent","runtime_id":"target"})
            )
            .unwrap()
        )
        .await
        .is_err());
    f.gate.failures.lock().unwrap().clear();
    f.gate
        .used
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let app = f.app.clone();
    let recovering = tokio::spawn(async move { app.reconcile_snapshot_intents().await });
    tokio::time::timeout(Duration::from_secs(5), f.gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let mut retry = Box::pin(f.app.open(&ctx, OpenCleanupFixture::request("target")));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut retry)
            .await
            .is_err(),
        "target reused before old snapshot recovery finished"
    );
    f.gate.proceed.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), recovering)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap();
    assert!(f.runtime.check_alive("parent").await.unwrap());
    assert!(f.runtime.check_alive("target").await.unwrap());
    f.app
        .close(&ctx, "target", Default::default())
        .await
        .unwrap();
    f.app
        .close(&ctx, "parent", Default::default())
        .await
        .unwrap();
    cleanup_evidence(
        "admission-recovery-order",
        serde_json::json!({"retry_waited_for_background_recovery":true,"source_preserved":true,"new_target_preserved":true,"final_instances":f.manager.global_active_count()}),
    );
}

#[tokio::test]
async fn failed_session_reactivation_obeys_quota_before_and_after_recovery() {
    for recovery in [false, true] {
        let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
        for (id, status) in [
            ("failed", SessionStatus::Failed),
            ("sibling", SessionStatus::Idle),
        ] {
            let mut record = test_record();
            record.runtime_id = id.into();
            record.tenant_id = Some("tenant-a".into());
            record.status = status;
            records.save(record).await.unwrap();
        }
        let build = || {
            SessionApplication::new(
                Arc::new(CompletingRuntime::default()),
                test_provider_managers(),
                records.clone(),
                Arc::new(FixedTurnId),
                Arc::new(FixedTurnId),
                Arc::new(UnusedEnvironment),
                Arc::new(FixedTurnId),
            )
        };
        let app = build();
        app.restore_tenant_session_counts().await.unwrap();
        let app = if recovery {
            let restored = build();
            restored.restore_tenant_session_counts().await.unwrap();
            restored
        } else {
            app
        };
        let ctx = tenant_ctx().with_quota(TenantQuota {
            max_sessions: Some(1),
            ..Default::default()
        });
        let request = || {
            serde_json::from_value(serde_json::json!({"runtime_id":"failed","conversation_id":"test","sender_id":"test"})).unwrap()
        };
        assert!(matches!(
            app.open(&ctx, request()).await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        assert_eq!(
            records.get("failed").await.unwrap().unwrap().status,
            SessionStatus::Failed
        );
        app.close(&ctx, "sibling", Default::default())
            .await
            .unwrap();
        app.open(&ctx, request()).await.unwrap();
        assert_eq!(
            records.get("failed").await.unwrap().unwrap().status,
            SessionStatus::Idle
        );
        let mut other = test_record();
        other.runtime_id = "other-failed".into();
        other.tenant_id = Some("tenant-a".into());
        other.status = SessionStatus::Failed;
        records.save(other).await.unwrap();
        let blocked=serde_json::from_value(serde_json::json!({"runtime_id":"other-failed","conversation_id":"test","sender_id":"test"})).unwrap();
        assert!(matches!(
            app.open(&ctx, blocked).await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        app.close(&ctx, "failed", Default::default()).await.unwrap();
        app.close(&ctx, "failed", Default::default()).await.unwrap();
    }
}

#[tokio::test]
async fn failed_turn_releases_quota_before_terminal_delivery() {
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    for (id, status) in [
        ("failing", SessionStatus::Idle),
        ("replacement", SessionStatus::Failed),
    ] {
        let mut record = test_record();
        record.runtime_id = id.into();
        record.tenant_id = Some("tenant-a".into());
        record.status = status;
        records.save(record).await.unwrap();
    }
    let app = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        records.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = tenant_ctx().with_quota(TenantQuota {
        max_sessions: Some(1),
        ..Default::default()
    });
    app.restore_tenant_session_counts().await.unwrap();
    let request =
        serde_json::from_value(serde_json::json!({"runtime_id":"failing","text":"fail-for-quota"}))
            .unwrap();
    let mut events = app
        .submit_turn(&ctx, request)
        .await
        .unwrap()
        .events
        .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(event, SessionEvent::TurnFailed { .. }) {
            break;
        }
    }
    assert_eq!(
        records.get("failing").await.unwrap().unwrap().status,
        SessionStatus::Failed
    );
    let replacement = serde_json::from_value(
        serde_json::json!({"runtime_id":"replacement","conversation_id":"test","sender_id":"test"}),
    )
    .unwrap();
    app.open(&ctx, replacement).await.unwrap();
    let blocked = serde_json::from_value(
        serde_json::json!({"runtime_id":"failing","conversation_id":"test","sender_id":"test"}),
    )
    .unwrap();
    assert!(matches!(
        app.open(&ctx, blocked).await,
        Err(SessionDomainError::QuotaExceeded { .. })
    ));
}

#[path = "support/session_reactivation.rs"]
mod session_reactivation;
