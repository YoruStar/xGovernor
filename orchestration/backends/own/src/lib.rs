//! Run-owned execution over the shared execution platform.
mod diff;
#[cfg(test)]
mod e2b_test_fixture;
mod host;
mod package;
mod policy_input;
use policy_input::PolicyInput;
mod root_verify;
pub use package::WorkspaceUpload;
mod reap;
pub use reap::{lock_run, RunLock};
mod runtime;
mod store;

use async_trait::async_trait;
use base64::Engine;
use orchestration_contract::execution::*;
use platform_contracts_agent::{
    AgentRuntime, ResolvedModel, RuntimeEvent, RuntimeExtensions, RuntimeTraceCoverage,
    RuntimeTurnOutcome, RuntimeTurnRequest, RuntimeTurnTrace, RuntimeUsage, MODEL_IDLE_TIMEOUT,
    TOOL_IDLE_TIMEOUT,
};
use platform_contracts_operation::{
    capability::{
        exec::ExecResult,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    ExecutionState, OperationError,
};
use platform_execution::{
    self as execution, OperationExecutionExt, SnapshotAccess, SnapshotManifest, TurnGate,
};
use platform_sandbox::{quota::InstanceManager, worktree::WorktreeProvider};
use runtime::{CaptureIntent, ProvisionIntent};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, RwLock};
use uuid::Uuid;

pub(crate) fn error(code: ErrorCode, message: impl Into<String>) -> BackendError {
    BackendError::Rejected {
        code,
        message: message.into(),
    }
}
pub(crate) fn internal(e: impl std::fmt::Display) -> BackendError {
    error(ErrorCode::Internal, e.to_string())
}
fn file_read_error(err: OperationError) -> BackendError {
    match err {
        OperationError::PermissionDenied { .. } | OperationError::SandboxPolicyDenied { .. } => {
            error(ErrorCode::FilePermissionDenied, "file read denied")
        }
        OperationError::Transport { .. } => {
            error(ErrorCode::FileTransportError, "file read transport failed")
        }
        _ => error(ErrorCode::FileReadFailed, "file read failed"),
    }
}

enum MutationFailure {
    Definite(BackendError),
    Uncertain(BackendError),
}
impl From<BackendError> for MutationFailure {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Rejected {
                code: ErrorCode::Internal,
                ..
            } => Self::Uncertain(error),
            _ => Self::Definite(error),
        }
    }
}
impl MutationFailure {
    fn project(self, operation: &OperationIdentity) -> BackendError {
        match self {
            Self::Definite(error) => error,
            Self::Uncertain(BackendError::Rejected { message, .. }) => {
                BackendError::OutcomeUnknown {
                    operation: operation.clone(),
                    message,
                }
            }
            Self::Uncertain(error) => error,
        }
    }
}

fn unknown(op: &OperationIdentity) -> BackendError {
    BackendError::OutcomeUnknown {
        operation: op.clone(),
        message: "mutation is unresolved; reconcile this identity".into(),
    }
}
fn id() -> String {
    Uuid::new_v4().to_string()
}

#[derive(Clone, Serialize, Deserialize)]
struct BranchRecord {
    released: bool,
    output: String,
    #[serde(default)]
    root: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct StateRecord {
    manifest: SnapshotManifest,
    expires_at: String,
}
#[derive(Clone, Serialize, Deserialize)]
struct JobRecord {
    branch: String,
    agent: bool,
    turn_id: String,
    state: JobState,
    #[serde(default)]
    cancelling: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<PendingSettlement>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingSettlement {
    state: JobState,
    cleanup_pending: bool,
}

/// One backend per persisted run. The owner, grants, network policy and model
/// bootstrap are trusted inputs from run admission, never from algorithm args.
#[derive(Clone)]
pub struct OwnBackend(
    Arc<Inner>,
    orchestration_workspace_pack::limits::WorkspaceLimits,
);
#[derive(Clone, Copy, PartialEq, Eq)]
enum Environment {
    E2b,
    Docker,
    Worktree,
}

impl Environment {
    fn backend_id(self) -> &'static str {
        match self {
            Self::E2b => "e2b",
            Self::Docker => "docker",
            Self::Worktree => "worktree",
        }
    }

    fn network_options(self, policy: NetworkPolicy) -> serde_json::Value {
        match self {
            Self::E2b => {
                serde_json::json!({"allow_internet_access": policy == NetworkPolicy::AllowInternet})
            }
            Self::Docker if policy == NetworkPolicy::Offline => {
                serde_json::json!({"network_mode":"none"})
            }
            Self::Docker => serde_json::json!({"network_mode":"bridge","isolate_peers":true}),
            Self::Worktree => serde_json::json!({"offline": policy == NetworkPolicy::Offline}),
        }
    }
}

/// Host-selected assets for a local checkout. Only the paths enter the run ledger.
#[derive(Default)]
pub struct WorktreeEnvironment {
    pub paths: Vec<String>,
    pub known_secrets: Vec<String>,
}

struct WorktreeSource {
    environment: WorktreeEnvironment,
    provider: Arc<WorktreeProvider>,
    repository: String,
    _execution_lock: RunLock,
}

const JOB_POLL_INTERVAL: Duration = Duration::from_millis(20);

type BranchLock = AsyncMutex<()>;
type BranchGuard = OwnedMutexGuard<()>;

tokio::task_local! {
    pub static ROLE_OPTIONS: Option<Value>;
}

struct Inner {
    runtime: Arc<dyn AgentRuntime>,
    manager: Arc<InstanceManager>,
    provider_options: serde_json::Value,
    owner: String,
    context: CallContext,
    grants: BTreeSet<Capability>,
    policy: NetworkPolicy,
    environment: Environment,
    snapshot_ttl: Option<chrono::Duration>,
    workspace_upload: OnceLock<WorkspaceUpload>,
    artifact_options: OnceLock<Value>,
    binary_sensitive: OnceLock<Arc<diff::SensitiveCheck>>,
    worktree: Option<WorktreeSource>,
    llm: Option<ResolvedModel>,
    bootstrap: RuntimeExtensions,
    store: store::Store,
    locks: Mutex<HashMap<String, Arc<BranchLock>>>,
    settlements: Mutex<HashMap<String, PendingSettlement>>,
    turns: TurnGate,
    turn_traces: Mutex<HashMap<String, RuntimeTurnTrace>>,
    turn_activity: Mutex<HashMap<String, TurnActivity>>,
    progress: Mutex<HashMap<String, Vec<RuntimeProgress>>>,
    snapshots: SnapshotAccess,
    run_gate: Arc<RwLock<()>>,
    reclaim_gate: AsyncMutex<()>,
}

impl OwnBackend {
    pub fn set_workspace_limits(
        &mut self,
        limits: orchestration_workspace_pack::limits::WorkspaceLimits,
    ) {
        self.1 = limits;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
    ) -> BackendResult<Self> {
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            provider_options,
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::E2b,
            None,
            None,
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    /// Admit a run against a host-configured Docker provider and coordinator.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_docker(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        provider: &platform_sandbox::docker::DockerProvider,
    ) -> BackendResult<Self> {
        let ttl = provider.snapshot_ttl().ok_or_else(|| {
            error(
                ErrorCode::Unsupported,
                "Docker filesystem snapshots are required",
            )
        })?;
        let ttl = chrono::Duration::from_std(ttl).map_err(internal)?;
        provider
            .preflight()
            .await
            .map_err(|e| error(ErrorCode::Unsupported, e.to_string()))?;
        if policy == NetworkPolicy::AllowInternet {
            provider
                .preflight_isolated_bridge()
                .await
                .map_err(|e| error(ErrorCode::CapabilityDenied, e.to_string()))?;
        }
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            provider_options,
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::Docker,
            Some(ttl),
            None,
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    /// Register the run's trusted local Git source.
    #[allow(clippy::too_many_arguments)]
    pub fn open_worktree(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        provider: Arc<WorktreeProvider>,
        repository: String,
        environment: WorktreeEnvironment,
    ) -> BackendResult<Self> {
        if policy == NetworkPolicy::Offline {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "worktree does not support offline execution",
            ));
        }
        if repository.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "worktree repository identity is required",
            ));
        }
        let directory = provider.run_directory().to_path_buf();
        let execution_lock = lock_run(&directory).map_err(internal)?.ok_or_else(|| {
            error(
                ErrorCode::BranchBusy,
                "run is locked by its worker or recovery process",
            )
        })?;
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            serde_json::json!({}),
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::Worktree,
            None,
            Some(WorktreeSource {
                provider,
                repository,
                environment,
                _execution_lock: execution_lock,
            }),
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    #[allow(clippy::too_many_arguments)]
    fn open_for_environment(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        environment: Environment,
        snapshot_ttl: Option<chrono::Duration>,
        worktree: Option<WorktreeSource>,
    ) -> BackendResult<Self> {
        if environment == Environment::E2b && platform_deployment::limits::e2b_lenient_cleanup() {
            return Err(error(
                ErrorCode::Unsupported,
                "strict E2B cleanup is required",
            ));
        }
        if owner.is_empty() || context.run_id.is_empty() || context.plugin_id.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "owner, run and plugin identities are required",
            ));
        }
        let store = store::Store::open(path)?;
        let mut admission = serde_json::json!({"run":context.run_id,"plugin":context.plugin_id,"grants":grants,"network_policy":policy,"owner":owner});
        admission["execution_version"] = serde_json::json!(1);
        if environment != Environment::E2b {
            admission["environment"] = serde_json::json!(environment.backend_id());
        }
        if let Some(source) = &worktree {
            admission["worktree"] = serde_json::json!({
                "repository": source.repository,
                "environment_paths": source.environment.paths,
            });
        }
        if let Some(old) = store.get::<serde_json::Value>("admission", "run")? {
            if old != admission {
                return Err(error(
                    ErrorCode::CapabilityDenied,
                    "persisted run admission differs",
                ));
            }
        } else {
            store.put("admission", "run", &admission)?;
        }
        let backend = Self(
            Arc::new(Inner {
                runtime,
                manager,
                provider_options,
                owner,
                context,
                grants,
                policy,
                environment,
                snapshot_ttl,
                workspace_upload: OnceLock::new(),
                artifact_options: OnceLock::new(),
                binary_sensitive: OnceLock::new(),
                worktree,
                llm,
                bootstrap,
                store,
                locks: Mutex::new(HashMap::new()),
                turn_traces: Mutex::new(HashMap::new()),
                turn_activity: Mutex::new(HashMap::new()),
                progress: Mutex::default(),
                settlements: Mutex::default(),
                turns: TurnGate::default(),
                snapshots: SnapshotAccess::default(),
                run_gate: Arc::new(RwLock::new(())),
                reclaim_gate: AsyncMutex::new(()),
            }),
            Default::default(),
        );
        Ok(backend)
    }
    fn check(&self, c: &CallContext, cap: Option<Capability>) -> BackendResult<()> {
        if c.run_id != self.0.context.run_id || c.plugin_id != self.0.context.plugin_id {
            return Err(error(
                ErrorCode::RunNotFound,
                "run is not owned by this caller",
            ));
        }
        if c.timeout_ms == Some(0) {
            return Err(error(
                ErrorCode::InvalidParams,
                "timeout_ms must be positive",
            ));
        }
        if cap.is_some_and(|cap| !self.0.grants.contains(&cap)) {
            return Err(error(ErrorCode::CapabilityDenied, "capability not granted"));
        }
        Ok(())
    }
    fn lock(&self, branch: &str) -> BackendResult<BranchGuard> {
        self.check_idle(branch)?;
        self.branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "branch has an active mutation"))
    }

    fn with_turn_trace(&self, job: &str, mut state: JobState) -> JobState {
        let trace = match &mut state {
            JobState::Completed(result) => &mut result.trace,
            JobState::Failed(result) => &mut result.trace,
            _ => return state,
        };
        *trace = self.0.turn_traces.lock().unwrap().remove(job);
        state
    }

    fn branch_lock(&self, branch: &str) -> Arc<BranchLock> {
        self.0
            .locks
            .lock()
            .unwrap()
            .entry(branch.into())
            .or_insert_with(|| Arc::new(BranchLock::new(())))
            .clone()
    }

    fn check_idle(&self, branch: &str) -> BackendResult<()> {
        if self
            .0
            .store
            .list::<JobRecord>("job")?
            .iter()
            .any(|(_, job)| {
                job.branch == branch
                    && !matches!(job.state, JobState::Completed(_) | JobState::Failed(_))
            })
        {
            return Err(error(ErrorCode::BranchBusy, "branch has an unresolved job"));
        }
        Ok(())
    }

    fn branch(&self, branch: &str) -> BackendResult<BranchRecord> {
        if !self.run_live()? {
            return Err(error(
                ErrorCode::BranchNotFound,
                "run resources are reclaiming",
            ));
        }
        self.0
            .store
            .get::<BranchRecord>("branch", branch)?
            .filter(|b| !b.released && !b.root)
            .ok_or_else(|| error(ErrorCode::BranchNotFound, "branch not found"))
    }
    fn state(&self, state: &str) -> BackendResult<StateRecord> {
        if self
            .0
            .store
            .get::<bool>("retiring_snapshot", state)?
            .unwrap_or(false)
        {
            return Err(error(ErrorCode::StateExpired, "snapshot is retiring"));
        }
        let s = self
            .0
            .store
            .get::<StateRecord>("state", state)?
            .ok_or_else(|| error(ErrorCode::StateExpired, "snapshot not found"))?;
        if self.0.environment == Environment::Docker
            && chrono::DateTime::parse_from_rfc3339(&s.expires_at).map_err(internal)?
                <= chrono::Utc::now()
        {
            return Err(error(ErrorCode::StateExpired, "snapshot expired"));
        }
        Ok(s)
    }
    async fn read<T>(
        &self,
        c: &CallContext,
        f: impl Future<Output = BackendResult<T>>,
    ) -> BackendResult<T> {
        execution::with_timeout(c.timeout_ms.map(Duration::from_millis), f)
            .await
            .map_err(|_| error(ErrorCode::DeadlineExceeded, "read deadline expired"))?
    }
    async fn mutation<
        R: Serialize + Send,
        F: Future<Output = Result<MutationResult, MutationFailure>> + Send + 'static,
    >(
        &self,
        c: &MutationContext,
        method: &str,
        request: &R,
        f: F,
    ) -> BackendResult<MutationResult> {
        let deadline = c
            .admission_timeout(method)
            .map(|wait| Instant::now() + wait);
        self.dispatch_mutation(c, method, request, deadline, None, f)
            .await
    }

    fn replay_mutation(
        &self,
        op: &OperationIdentity,
        result: BackendResult<MutationResult>,
    ) -> BackendResult<MutationResult> {
        if matches!(&result, Err(BackendError::OutcomeUnknown { .. })) {
            return result;
        }
        match self.0.store.resolution(op)? {
            OperationResolution::Unknown => Err(unknown(op)),
            _ => result,
        }
    }

    async fn dispatch_mutation<
        R: Serialize + Send,
        F: Future<Output = Result<MutationResult, MutationFailure>> + Send + 'static,
    >(
        &self,
        c: &MutationContext,
        method: &str,
        request: &R,
        deadline: Option<Instant>,
        run_guard: Option<OwnedRwLockReadGuard<()>>,
        f: F,
    ) -> BackendResult<MutationResult> {
        let op = OperationIdentity {
            run_id: c.call.run_id.clone(),
            method: method.into(),
            idempotency_key: c.idempotency_key.clone(),
        };
        if let Some(result) = self.0.store.begin(
            method,
            &c.idempotency_key,
            serde_json::to_value(request).map_err(internal)?,
        )? {
            return self.replay_mutation(&op, result);
        }
        let backend = self.clone();
        let identity = op.clone();
        let method = method.to_string();
        let task = tokio::spawn(async move {
            let _run_guard = run_guard;
            let _gate = if _run_guard.is_some() || method == "host.reclaim_run" {
                None
            } else {
                Some(backend.0.run_gate.read().await)
            };
            let admitted = matches!(method.as_str(), "host.renew_run_lease" | "host.reclaim_run")
                .then_some(Ok(()))
                .unwrap_or_else(|| backend.require_live());
            let result = async {
                admitted?;
                f.await
            }
            .await
            .map_err(|error: MutationFailure| error.project(&identity));
            backend.0.store.finish(&identity, &result)?;
            result
        });
        // Timeout drops only the join handle: the supervised mutation continues,
        // retaining its branch guard and original durable operation identity.
        match execution::with_deadline(deadline, task).await {
            Ok(Ok(result)) => result,
            _ => Err(unknown(&op)),
        }
    }
    /// Register an already-open, run-owned execution instance as the root.
    /// This is an admission/bootstrap action, outside the algorithm interface.
    pub async fn register_root(&self, runtime_id: &str) -> BackendResult<Snapshot> {
        self.check(&self.0.context, Some(Capability::Snapshot))?;
        self.require_live()?;
        let workspace = self.execution_workspace(runtime_id)?;
        let backend = self.0.manager.backend_for(runtime_id).map_err(internal)?;
        self.verify_root_instance(runtime_id).await?;
        if self.0.environment == Environment::Docker {
            let git = platform_contracts_operation::BackendPath(format!(
                "{}/.git",
                workspace.root.trim_end_matches('/')
            ));
            if backend.files().stat(&git).await.map_err(internal)?.exists {
                return Err(error(
                    ErrorCode::InvalidParams,
                    "Docker root must omit Git history",
                ));
            }
        }
        self.0.store.put(
            "branch",
            runtime_id,
            &BranchRecord {
                released: false,
                output: String::new(),
                root: true,
            },
        )?;
        let context = MutationContext {
            call: self.0.context.clone(),
            idempotency_key: format!("root:{runtime_id}"),
        };
        let backend = self.clone();
        let source = runtime_id.to_string();
        let result = self
            .mutation(
                &context,
                "host.snapshot",
                &serde_json::json!({"branch_id":source}),
                async move {
                    let _guard = backend.lock(&source)?;
                    backend
                        .freeze_artifact_policy(
                            &source,
                            startup_deadline(&backend.0.context),
                            None,
                            &[],
                        )
                        .await?;
                    backend
                        .save_snapshot(&source)
                        .await
                        .map(MutationResult::Snapshot)
                        .map_err(Into::into)
                },
            )
            .await?;
        match result {
            MutationResult::Snapshot(value) => self.snapshot_receipt(value),
            _ => Err(internal("invalid root snapshot result")),
        }
    }
    fn snapshot_receipt(&self, mut snapshot: Snapshot) -> BackendResult<Snapshot> {
        if self.0.environment != Environment::Docker {
            snapshot.expires_at = self.run_lease_expiry()?;
        }
        Ok(snapshot)
    }

    fn job(&self, job: &str) -> BackendResult<JobRecord> {
        self.0
            .store
            .get("job", job)?
            .ok_or_else(|| error(ErrorCode::JobNotFound, "job not found"))
    }
    fn terminal(&self, job: &str, state: JobState) -> BackendResult<()> {
        let record = self.job(job)?;
        if matches!(record.state, JobState::Completed(_) | JobState::Failed(_)) {
            return Ok(());
        }
        if let JobState::Completed(result) = &state {
            if let Some(mut branch) = self.0.store.get::<BranchRecord>("branch", &record.branch)? {
                branch.output.clone_from(&result.output);
                self.0.store.put("branch", &record.branch, &branch)?;
            }
        }
        self.0.store.update("job", job, |record: &mut JobRecord| {
            record.state = state;
            record.pending = None;
        })?;
        Ok(())
    }

    fn settle_job(
        &self,
        _guard: &BranchGuard,
        job: String,
        state: JobState,
        cleanup_pending: bool,
    ) {
        if !cleanup_pending && self.terminal(&job, state.clone()).is_ok() {
            return;
        }
        let pending = PendingSettlement {
            state,
            cleanup_pending,
        };
        if self
            .0
            .store
            .update("job", &job, |record: &mut JobRecord| {
                record.pending = Some(pending.clone());
            })
            .is_err()
        {
            self.0.settlements.lock().unwrap().insert(job, pending);
        }
    }

    // Cleanup controls branch access separately from the execution result.
    fn execution_result(&self, job: &str) -> BackendResult<JobState> {
        // Check memory first. Reclamation removes the fallback only after
        // committing the terminal state, so a reader cannot miss both.
        if let Some(pending) = self.0.settlements.lock().unwrap().get(job) {
            return Ok(pending.state.clone());
        }
        let record = self.job(job)?;
        Ok(record.pending.map_or(record.state, |pending| pending.state))
    }

    async fn cancel_inner(&self, job: &str) -> BackendResult<CancelJobResponse> {
        let receipt = |state| CancelJobResponse {
            job_id: job.into(),
            status: match state {
                JobState::Completed(_) => CancelJobStatus::Completed,
                JobState::Failed(_) => CancelJobStatus::Failed,
                _ => CancelJobStatus::Cancelling,
            },
        };
        let state = self.execution_result(job)?;
        if matches!(state, JobState::Completed(_) | JobState::Failed(_)) {
            return Ok(receipt(state));
        }
        let mut signal = false;
        let r = self.0.store.update("job", job, |r: &mut JobRecord| {
            if !r.cancelling
                && r.pending.is_none()
                && !matches!(r.state, JobState::Completed(_) | JobState::Failed(_))
            {
                r.cancelling = true;
                signal = true;
            }
        })?;
        if !signal {
            return Ok(receipt(self.execution_result(job)?));
        }
        if r.agent {
            execution::cancel_turn(self.0.runtime.as_ref(), &r.branch, Some(&r.turn_id))
                .await
                .map_err(|e| internal(format!("{e:?}")))?;
        } else {
            let backend = self.0.manager.backend_for(&r.branch).map_err(internal)?;
            backend.cancel_turn(job).await.map_err(internal)?;
        }
        // The worker that owns the execution guard publishes its terminal only
        // after execution control has confirmed all descendants stopped.
        Ok(CancelJobResponse {
            job_id: job.into(),
            status: CancelJobStatus::Cancelling,
        })
    }
    /// Retry run-owned cleanup and expire published snapshots.
    pub async fn heartbeat(&self) -> BackendResult<()> {
        let _run = self.0.run_gate.read().await;
        let blocked = self.quarantined_runtimes(&[]).await?;
        let diff = self.reconcile_diff_baselines(&blocked);
        let provisions = self.reconcile_provisions(&blocked).await;
        let captures = self.reconcile_capture_intents_except(&blocked).await;
        let snapshots = self.expire_snapshots(&blocked).await;
        let jobs = self.reconcile_jobs(&blocked).await;
        diff.and(provisions).and(captures).and(snapshots).and(jobs)
    }

    /// Reclaim run-owned resources through the same gate as lease expiration.
    /// Failed or uncertain identities remain durable for subsequent recovery.
    pub async fn cleanup(&self) -> BackendResult<()> {
        let budget = Duration::from_millis(self.0.context.timeout_ms.unwrap_or(120_000));
        let reclaimed = self.reclaim_resources(budget, false, &[]).await?;
        if reclaimed.status == ReclaimStatus::Complete && reclaimed.message.is_empty() {
            Ok(())
        } else if reclaimed.message.is_empty() {
            Err(internal("run resources remain after reclamation"))
        } else {
            Err(internal(reclaimed.message))
        }
    }

    async fn quarantined_runtimes(&self, unverified: &[String]) -> BackendResult<Vec<String>> {
        let (branches, mut blocked) = self.0.store.scan::<BranchRecord>("branch")?;
        let (provisions, damaged_provisions) = self.0.store.scan::<ProvisionIntent>("provision")?;
        let (baselines, damaged_baselines) = self.0.store.scan::<bool>(diff::BASELINE)?;
        blocked.extend_from_slice(unverified);
        blocked.extend(damaged_provisions);
        blocked.extend(damaged_baselines);
        if blocked.iter().any(String::is_empty) {
            return Err(internal(
                "cannot identify the runtime of a quarantined record",
            ));
        }
        let mut runtimes = branches
            .into_iter()
            .map(|(runtime, _)| runtime)
            .chain(provisions.into_iter().map(|(runtime, _)| runtime))
            .chain(baselines.into_iter().map(|(runtime, _)| runtime))
            .collect::<std::collections::HashSet<_>>();
        runtimes.extend(
            self.0
                .store
                .list::<CaptureIntent>("capture")?
                .into_iter()
                .map(|(_, capture)| capture.source),
        );
        runtimes.extend(
            self.0
                .store
                .list::<StateRecord>("state")?
                .into_iter()
                .map(|(_, state)| state.manifest.workspace.workspace_id),
        );
        for runtime in runtimes.into_iter().filter(|runtime| !runtime.is_empty()) {
            if let Err(error) = self.0.manager.validate_cleanup_reservation(&runtime).await {
                eprintln!("retained unverified runtime {runtime:?}: {error}");
                blocked.push(runtime);
            }
        }
        Ok(blocked)
    }

    async fn cleanup_except(&self, unverified: &[String]) -> BackendResult<()> {
        let blocked = self.quarantined_runtimes(unverified).await?;
        let branches = self.0.store.list::<BranchRecord>("branch")?;
        for (job, record) in self.0.store.list::<JobRecord>("job")? {
            if !blocked.contains(&record.branch)
                && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            {
                let _ = self.cancel_inner(&job).await;
            }
        }
        let mut failure = None;
        for (branch, record) in branches {
            if !record.released && !blocked.contains(&branch) {
                let result = if self.0.store.get::<bool>(diff::BASELINE, &branch)?.is_some() {
                    self.reclaim_diff_baseline(&branch).await
                } else {
                    self.reclaim_branch(&branch, false).await
                };
                if let Err(error) = result {
                    failure.get_or_insert(error);
                }
            }
        }
        for (snapshot, record) in self.0.store.list::<StateRecord>("state")? {
            let source = &record.manifest.workspace.workspace_id;
            if blocked.contains(source) || (source.is_empty() && !blocked.is_empty()) {
                continue;
            }
            if let Err(error) = self.delete_snapshot(&snapshot).await {
                failure.get_or_insert(error);
            }
        }
        if let Err(error) = self.reconcile_capture_intents_except(&blocked).await {
            failure.get_or_insert(error);
        }
        if !blocked.is_empty() {
            failure
                .get_or_insert_with(|| internal("managed recovery retained quarantined runtimes"));
        }
        if failure.is_none() {
            if let Some(source) = &self.0.worktree {
                WorktreeProvider::cleanup_run(source.provider.run_directory(), &self.0.owner)
                    .await
                    .map_err(internal)?;
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn reconcile_jobs(&self, blocked: &[String]) -> BackendResult<()> {
        let mut first = None;
        for (_, record) in self.0.store.list::<JobRecord>("job")? {
            if !blocked.contains(&record.branch)
                && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            {
                if let Err(reason) = self.reclaim_branch(&record.branch, true).await {
                    if !matches!(
                        reason,
                        BackendError::Rejected {
                            code: ErrorCode::BranchBusy,
                            ..
                        }
                    ) {
                        first.get_or_insert(reason);
                    }
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    async fn reclaim_branch(&self, branch: &str, only_unresolved: bool) -> BackendResult<()> {
        let guard = self
            .branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "execution has not stopped"))?;
        let jobs = self.unresolved_jobs(branch, &guard)?;
        self.settle_branch_jobs(branch, &guard, jobs, only_unresolved)
            .await
    }

    fn unresolved_jobs(
        &self,
        branch: &str,
        _guard: &BranchGuard,
    ) -> BackendResult<Vec<(String, JobRecord)>> {
        Ok(self
            .0
            .store
            .list::<JobRecord>("job")?
            .into_iter()
            .filter(|(_, record)| {
                record.branch == branch
                    && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            })
            .map(|(job, mut record)| {
                if record.pending.is_none() {
                    record.pending = self.0.settlements.lock().unwrap().get(&job).cloned();
                }
                (job, record)
            })
            .collect::<Vec<_>>())
    }

    async fn settle_branch_jobs(
        &self,
        branch: &str,
        _guard: &BranchGuard,
        jobs: Vec<(String, JobRecord)>,
        only_unresolved: bool,
    ) -> BackendResult<()> {
        if only_unresolved && jobs.is_empty() {
            return Ok(());
        }
        let attached = self.0.manager.backend_for(branch);
        let control = attached
            .as_ref()
            .ok()
            .and_then(|backend| backend.execution_control());
        let needs_reclaim = !only_unresolved
            || attached.is_err()
            || jobs.iter().any(|(_, record)| match &record.pending {
                None => true,
                Some(pending) => match &pending.state {
                    JobState::Failed(job) if pending.cleanup_pending => {
                        match job.failure.code.as_str() {
                            MODEL_IDLE_TIMEOUT | TOOL_IDLE_TIMEOUT => true,
                            OPERATION_RESULT_UNKNOWN => {
                                !record.agent
                                    || control
                                        .is_some_and(|c| c.requires_reclamation(&record.turn_id))
                            }
                            _ => false,
                        }
                    }
                    _ => false,
                },
            });
        if needs_reclaim {
            self.stop_branch(branch).await?;
        }
        for (job, record) in jobs {
            let terminal = match record.pending {
                Some(pending) => {
                    if let (false, true, Ok(backend)) =
                        (needs_reclaim, pending.cleanup_pending, &attached)
                    {
                        if backend.finish_turn(&record.turn_id).await.is_err() {
                            return Err(error(
                                ErrorCode::BranchBusy,
                                "execution cleanup is unconfirmed",
                            ));
                        }
                    }
                    pending.state
                }
                None => failed(
                    "interrupted",
                    "execution instance reclaimed",
                    BTreeMap::new(),
                ),
            };
            self.terminal(&job, terminal)?;
            self.0.settlements.lock().unwrap().remove(&job);
            if record.agent {
                self.0.turns.release(branch, &record.turn_id);
            }
        }
        Ok(())
    }
    async fn snapshot_guard(&self, branch: &str) -> BackendResult<BranchGuard> {
        loop {
            self.branch(branch)?;
            let guard = self.branch_lock(branch).lock_owned().await;
            self.branch(branch)?;
            let jobs = self.unresolved_jobs(branch, &guard)?;
            if jobs.iter().any(|(_, job)| {
                !matches!(&job.pending, Some(pending) if matches!(pending.state, JobState::Completed(_)))
            }) {
                return Err(error(ErrorCode::BranchBusy, "branch has an unresolved job"));
            }
            match self.settle_branch_jobs(branch, &guard, jobs, true).await {
                Ok(()) => return Ok(guard),
                Err(BackendError::Rejected {
                    code: ErrorCode::BranchBusy,
                    ..
                }) => {}
                Err(error) => return Err(error),
            }
            drop(guard);
            tokio::time::sleep(JOB_POLL_INTERVAL).await;
        }
    }
}

// Once the deadline wins, give only already queued events a chance to
// deliver a terminal. Later output cannot extend this snapshot.
async fn next_turn_event(
    events: &mut platform_contracts_agent::RuntimeEventReceiver,
    deadline: impl Future,
    queued: &mut Option<usize>,
) -> Result<Option<RuntimeEvent>, ()> {
    if queued.is_none() {
        tokio::select! {
            biased;
            _ = deadline => *queued = Some(events.len()),
            event = events.recv() => return Ok(event),
        }
    }
    let remaining = queued.as_mut().unwrap();
    if *remaining == 0 {
        return Err(());
    }
    *remaining -= 1;
    events.try_recv().map(Some).map_err(|_| ())
}

fn startup_deadline(call: &CallContext) -> Option<Instant> {
    call.timeout_ms
        .map(|ms| Instant::now() + Duration::from_millis(ms))
}

#[async_trait]
impl ExecutionBackend for OwnBackend {
    fn capabilities(&self) -> BackendCapabilities {
        let mut declaration = BackendCapabilities {
            capabilities: [
                Capability::PrepareRoot,
                Capability::RenewRunLease,
                Capability::ReclaimRun,
                Capability::ExportWorkspace,
                Capability::Snapshot,
                Capability::Fork,
                Capability::AgentTurn,
                Capability::CancelJob,
                Capability::Inspect,
                Capability::Exec,
                Capability::FileRead,
                Capability::FileWrite,
                Capability::Diff,
                Capability::Release,
            ]
            .into(),
            network_policies: match self.0.environment {
                Environment::E2b => [NetworkPolicy::Offline, NetworkPolicy::AllowInternet].into(),
                Environment::Docker | Environment::Worktree => [self.0.policy].into(),
            },
            isolation: match self.0.environment {
                Environment::E2b => Isolation::Sandbox,
                Environment::Docker => Isolation::Container,
                Environment::Worktree => Isolation::Workspace,
            },
            joint_snapshots: true,
            independent_branches: true,
            can_reset_history: true,
        };
        if self.supports_workspace_packages() {
            declaration
                .capabilities
                .insert(Capability::PrepareWorkspacePackage);
        }
        declaration
    }
    async fn prepare_root(&self, r: PrepareRootRequest) -> BackendResult<Snapshot> {
        self.prepare_root_impl(r).await
    }
    async fn renew_run_lease(&self, r: RenewRunLeaseRequest) -> BackendResult<RunLease> {
        self.renew_run_lease_impl(r).await
    }
    async fn reclaim_run(&self, r: ReclaimRunRequest) -> BackendResult<RunReclaimed> {
        self.reclaim_run_impl(r).await
    }
    async fn export_workspace(
        &self,
        r: ExportWorkspaceRequest,
    ) -> BackendResult<WorkspaceExported> {
        self.export_workspace_impl(r).await
    }
    async fn snapshot(&self, r: SnapshotRequest) -> BackendResult<Snapshot> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::Snapshot))?;
        let method = "host.snapshot";
        let op = OperationIdentity {
            run_id: r.context.call.run_id.clone(),
            method: method.into(),
            idempotency_key: r.context.idempotency_key.clone(),
        };
        let result = if let Some(result) = self.0.store.lookup(
            method,
            &op.idempotency_key,
            serde_json::to_value(&r).map_err(internal)?,
        )? {
            self.replay_mutation(&op, result)?
        } else {
            // Leave the key available until the predecessor has settled.
            let (run_guard, branch_guard) = execution::with_deadline(deadline, async {
                let run_guard = self.0.run_gate.clone().read_owned().await;
                let branch_guard = self.snapshot_guard(&r.branch_id).await?;
                Ok::<_, BackendError>((run_guard, branch_guard))
            })
            .await
            .map_err(|_| {
                error(
                    ErrorCode::DeadlineExceeded,
                    "snapshot readiness deadline expired",
                )
            })??;
            let backend = self.clone();
            let branch = r.branch_id.clone();
            let capture = async move {
                let _guard = branch_guard;
                backend
                    .save_snapshot(&branch)
                    .await
                    .map(MutationResult::Snapshot)
                    .map_err(Into::into)
            };
            self.dispatch_mutation(&r.context, method, &r, deadline, Some(run_guard), capture)
                .await?
        };
        match result {
            MutationResult::Snapshot(v) => self.snapshot_receipt(v),
            _ => Err(internal("invalid snapshot result")),
        }
    }
    async fn fork(&self, r: ForkRequest) -> BackendResult<Branch> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::Fork))?;
        if r.network_policy != self.0.policy {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "fork policy differs from admitted run policy",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.fork", &r, async move {
                let branch = id();
                b.load(
                    &request.parent_state_id,
                    &branch,
                    request.inherit_history,
                    request.environment_restore,
                    deadline,
                )
                .await?;
                Ok(MutationResult::Fork(Branch { branch_id: branch }))
            })
            .await?;
        match result {
            MutationResult::Fork(v) => Ok(v),
            _ => Err(internal("invalid fork result")),
        }
    }
    async fn inspect(&self, r: InspectRequest) -> BackendResult<Content> {
        self.check(&r.context, Some(Capability::Inspect))?;
        let branch = self.branch(&r.branch_id)?;
        self.read(&r.context, async {
            Ok(Content {
                content: match r.view {
                    InspectView::Output => branch.output,
                    InspectView::ProductFiles => {
                        self.check(&r.context, Some(Capability::FileRead))?;
                        let _guard = self.lock(&r.branch_id)?;
                        let backend = self.0.manager.backend_for(&r.branch_id).map_err(internal)?;
                        self.product_files(&r.branch_id, &backend, startup_deadline(&r.context))
                            .await?
                    }
                    InspectView::Summary => {
                        serde_json::json!({"branch_id":r.branch_id,"network_policy":self.0.policy})
                            .to_string()
                    }
                },
            })
        })
        .await
    }
    async fn file_read(&self, r: FileReadRequest) -> BackendResult<FileContent> {
        self.check(&r.context, Some(Capability::FileRead))?;
        self.branch(&r.branch_id)?;
        self.read(&r.context, async {
            let _guard = self.lock(&r.branch_id)?;
            let backend = self
                .0
                .manager
                .backend_for(&r.branch_id)
                .map_err(|err| match err {
                    platform_contracts_sandbox::ProviderControlError::Transport { .. } => {
                        error(ErrorCode::FileTransportError, "file backend unreachable")
                    }
                    _ => error(ErrorCode::FileReadFailed, "file backend unavailable"),
                })?;
            let path = runtime::resolve_path(backend.as_ref(), r.path)
                .await
                .map_err(file_read_error)?;
            let bytes = backend
                .files()
                .read_bytes(ReadBytesRequest { path })
                .await
                .map_err(|err| match err {
                    OperationError::NotFound { .. } => {
                        error(ErrorCode::FileNotFound, "file missing")
                    }
                    _ => file_read_error(err),
                })?;
            Ok(FileContent {
                content_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            })
        })
        .await
    }
    async fn file_write(&self, r: FileWriteRequest) -> BackendResult<FileWritten> {
        self.check(&r.context.call, Some(Capability::FileWrite))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.file_write", &r, async move {
                b.branch(&request.branch_id)?;
                let _guard = b.lock(&request.branch_id)?;
                let content = base64::engine::general_purpose::STANDARD
                    .decode(request.content_base64)
                    .map_err(|_| {
                        error(
                            ErrorCode::InvalidParams,
                            "content_base64 is not valid base64",
                        )
                    })?;
                let written_bytes = content.len() as u64;
                let backend =
                    b.0.manager
                        .backend_for(&request.branch_id)
                        .map_err(internal)?;
                let path = runtime::resolve_path(backend.as_ref(), request.path)
                    .await
                    .map_err(internal)?;
                if let Some((parent, _)) = path.0.rsplit_once('/') {
                    if !parent.is_empty() {
                        backend
                            .files()
                            .create_dir_all(&platform_contracts_operation::BackendPath(
                                parent.into(),
                            ))
                            .await
                            .map_err(internal)?;
                    }
                }
                backend
                    .files()
                    .write_bytes(WriteBytesRequest {
                        path,
                        content,
                        mode: WriteMode::Overwrite,
                    })
                    .await
                    .map_err(internal)?;
                Ok(MutationResult::FileWrite(FileWritten { written_bytes }))
            })
            .await?;
        match result {
            MutationResult::FileWrite(v) => Ok(v),
            _ => Err(internal("invalid file result")),
        }
    }
    async fn release(&self, r: ReleaseRequest) -> BackendResult<Released> {
        self.check(&r.context.call, Some(Capability::Release))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.release", &r, async move {
                let branch =
                    b.0.store
                        .get::<BranchRecord>("branch", &request.branch_id)?
                        .ok_or_else(|| error(ErrorCode::BranchNotFound, "branch not found"))?;
                let _guard = b.lock(&request.branch_id)?;
                if !branch.released {
                    b.stop_branch(&request.branch_id).await?;
                }
                Ok(MutationResult::Release(Released { released: true }))
            })
            .await?;
        match result {
            MutationResult::Release(v) => Ok(v),
            _ => Err(internal("invalid release result")),
        }
    }
    async fn cancel_job(&self, r: CancelJobRequest) -> BackendResult<CancelJobResponse> {
        self.check(&r.context.call, Some(Capability::CancelJob))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.cancel_job", &r, async move {
                b.cancel_inner(&request.job_id)
                    .await
                    .map(MutationResult::CancelJob)
                    .map_err(Into::into)
            })
            .await?;
        match result {
            MutationResult::CancelJob(v) => Ok(v),
            _ => Err(internal("invalid cancel result")),
        }
    }
    fn take_turn_progress(&self, job_id: &str) -> Vec<RuntimeProgress> {
        self.0
            .progress
            .lock()
            .unwrap()
            .remove(job_id)
            .unwrap_or_default()
    }

    fn take_turn_activity(&self, job_id: &str) -> Option<TurnActivity> {
        self.0.turn_activity.lock().unwrap().remove(job_id)
    }
    async fn wait_job(&self, c: CallContext, job: &str) -> BackendResult<JobState> {
        self.check(&c, None)?;
        let deadline = c
            .timeout_ms
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        loop {
            let state = self.execution_result(job)?;
            if matches!(state, JobState::Completed(_) | JobState::Failed(_)) {
                return Ok(self.with_turn_trace(job, state));
            }
            if deadline.is_some_and(|end| tokio::time::Instant::now() >= end) {
                return Ok(state);
            }
            tokio::time::sleep(JOB_POLL_INTERVAL).await;
        }
    }
    async fn reconcile(
        &self,
        c: CallContext,
        op: OperationIdentity,
    ) -> BackendResult<OperationResolution> {
        self.check(&c, None)?;
        if op.run_id != c.run_id {
            return Err(error(
                ErrorCode::RunNotFound,
                "operation belongs to another run",
            ));
        }
        let resolution = self.0.store.resolution(&op)?;
        if matches!(
            resolution,
            OperationResolution::Unknown | OperationResolution::Pending
        ) {
            tokio::time::sleep(Duration::from_millis(c.timeout_ms.unwrap_or(20).min(20))).await;
        }
        Ok(resolution)
    }
    async fn exec(&self, r: ExecRequest) -> BackendResult<JobReceipt> {
        self.check(&r.context.call, Some(Capability::Exec))?;
        if r.argv.first().is_none_or(|v| v.is_empty()) {
            return Err(error(
                ErrorCode::InvalidParams,
                "command executable is required",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.exec", &r, async move {
                b.branch(&request.branch_id)?;
                let guard = b.lock(&request.branch_id)?;
                let backend =
                    b.0.manager
                        .backend_for(&request.branch_id)
                        .map_err(internal)?;
                if backend.execution_control().is_none() {
                    return Err(error(
                        ErrorCode::Unsupported,
                        "execution cancellation unavailable",
                    )
                    .into());
                }
                let job = id();
                backend.begin_turn(&job).await.map_err(internal)?;
                b.0.store.put(
                    "job",
                    &job,
                    &JobRecord {
                        branch: request.branch_id.clone(),
                        agent: false,
                        turn_id: job.clone(),
                        state: JobState::Accepted,
                        cancelling: false,
                        pending: None,
                    },
                )?;
                let worker = b.clone();
                let job_id = job.clone();
                tokio::spawn(async move {
                    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let receipt = finished.clone();
                    let result = execution::with_operation_context(
                        platform_contracts_operation::OperationContext {
                            turn_id: job_id.clone(),
                            operation_id: job_id.clone(),
                        },
                        async {
                            let path = runtime::resolve_path(backend.as_ref(), request.cwd).await?;
                            let mut argv = request.argv.into_iter();
                            let command = backend.exec().exec(
                                platform_contracts_operation::capability::exec::ExecRequest {
                                    command: argv.next().expect("command validated before dispatch"),
                                    args: argv.collect(),
                                    cwd: Some(path),
                                    env: Some(Default::default()),
                                    timeout_ms: request.context.call.timeout_ms,
                                    ..Default::default()
                                },
                            );
                            let observe = Arc::new(move |event| {
                                if let execution::CommandEvent::Exited { stopped: false } = event {
                                    receipt.store(true, std::sync::atomic::Ordering::Release);
                                }
                            });
                            execution::COMMAND_PROGRESS.scope(observe, command).await
                        },
                    )
                    .await;
                    let cancelling = result.is_err()
                        && !finished.load(std::sync::atomic::Ordering::Acquire)
                        && worker.job(&job_id).is_ok_and(|job| job.cancelling);
                    let cleanup = backend.finish_turn(&job_id).await;
                    if let (Err(cleanup_error), Err(command_error)) = (&cleanup, &result) {
                        let failure = failure_with_output(
                            failed(
                                OPERATION_RESULT_UNKNOWN,
                                &format!("{command_error}; {cleanup_error}"),
                                BTreeMap::new(),
                            ),
                            command_partial(&result),
                        );
                        worker.settle_job(&guard, job_id, failure, true);
                        return;
                    }
                    // The supervisor may observe foreground exit before a late stop request.
                    let state = match result {
                        Ok(result) if !result.timed_out && result.exit_code.is_some() => {
                            JobState::Completed(JobCompleted {
                                trace: None,
                                output: format!(
                                    "{}{}",
                                    String::from_utf8_lossy(&result.stdout),
                                    String::from_utf8_lossy(&result.stderr)
                                ),
                                usage: BTreeMap::new(),
                                exit_code: result.exit_code.map(i64::from),
                                truncated: false,
                                outcome: None,
                            })
                        }
                        result => {
                            let failure = match &result {
                                Ok(ExecResult { timed_out: true, exit_code, .. })
                                | Err(OperationError::ExecutionInterrupted {
                                    timed_out: Some(true), exit_code, ..
                                }) => {
                                    let limit = request.context.call.timeout_ms
                                        .map(|ms| format!(" after {ms} ms"))
                                        .unwrap_or_default();
                                    failed(
                                        "deadline_exceeded",
                                        &format!("command timed out{limit} (exit_code={exit_code:?})"),
                                        BTreeMap::new(),
                                    )
                                }
                                Err(error @ OperationError::ExecutionInterrupted {
                                    state: ExecutionState::StopConfirmed | ExecutionState::NotStarted,
                                    ..
                                }) if cancelling => {
                                    failed("cancelled", &error.to_string(), BTreeMap::new())
                                }
                                Ok(_) => failed(
                                    "execution_failed",
                                    "command exited without a reported exit code",
                                    BTreeMap::new(),
                                ),
                                Err(error) => failed(
                                    "execution_failed",
                                    &error.to_string(),
                                    BTreeMap::new(),
                                ),
                            };
                            failure_with_output(failure, command_partial(&result))
                        }
                    };
                    worker.settle_job(&guard, job_id, state, cleanup.is_err());
                });
                Ok(MutationResult::Exec(JobReceipt {
                    job_id: job,
                    status: Accepted::Accepted,
                }))
            })
            .await?;
        match result {
            MutationResult::Exec(v) => Ok(v),
            _ => Err(internal("invalid exec result")),
        }
    }
    async fn agent_turn(&self, r: AgentTurnRequest) -> BackendResult<JobReceipt> {
        self.check(&r.context.call, Some(Capability::AgentTurn))?;
        if r.tool_policy
            .is_some_and(|policy| policy != Default::default())
            && !self.0.runtime.supports_tool_policy()
        {
            return Err(error(
                ErrorCode::Unsupported,
                "runtime does not support categorized tool policy",
            ));
        }
        let b = self.clone();
        let role_options = ROLE_OPTIONS.try_with(Clone::clone).ok().flatten();
        let broker = execution::PERMISSION_BROKER
            .try_with(Clone::clone)
            .ok()
            .flatten();
        let request = r.clone();
        let result = self.mutation(&r.context, "host.agent_turn", &r, async move {
            b.branch(&request.branch_id)?;
            let guard = b.lock(&request.branch_id)?;
            let job = id();
            let mut record = JobRecord {
                branch: request.branch_id.clone(),
                agent: true,
                turn_id: job.clone(),
                state: JobState::Accepted,
                cancelling: false,
                pending: None,
            };
            b.0.store.put("job", &job, &record)?;
            let mut ext = RuntimeExtensions::new();
            if let Some(options) = role_options {
                ext.insert("role_options".into(), options);
            }
            if let Some(policy) = request.tool_policy {
                ext.insert("tool_policy".into(), serde_json::json!({"policy":policy,"run_id":request.context.call.run_id}));
            }
            let input = RuntimeTurnRequest {
                runtime_id: request.branch_id.clone(), turn_id: job.clone(),
                text: request.input, entry: Default::default(), model: None,
                binding: b.agent_binding(b.0.llm.as_ref()),
                reasoning_effort: None, ext,
            };
            let mut events = match execution::PERMISSION_BROKER.scope(
                broker, execution::submit_turn(&b.0.turns, b.0.runtime.as_ref(), input),
            ).await {
                Ok(events) => events,
                Err(execution::SubmitTurnError::Runtime(
                    platform_contracts_agent::RuntimeError::InvalidRequest { code, message },
                )) if matches!(code.as_str(), OPERATION_RESULT_UNKNOWN | EXECUTION_ENVIRONMENT_UNUSABLE) => {
                    b.terminal(&job, failed(&code, &message, BTreeMap::new()))?;
                    return Ok(MutationResult::AgentTurn(JobReceipt { job_id: job, status: Accepted::Accepted }));
                }
                Err(reason) => {
                    b.0.store.remove("job", &job)?;
                    return Err(match reason {
                        execution::SubmitTurnError::Busy(active) => error(ErrorCode::BranchBusy, active),
                        execution::SubmitTurnError::Runtime(e) => internal(format!("{e:?}")),
                    }.into());
                }
            };
            let deadline = execution::with_timeout(
                request.context.call.timeout_ms.map(Duration::from_millis),
                std::future::pending::<()>(),
            );
            record.state = JobState::Running;
            b.0.store.put("job", &job, &record)?;
            let worker = b.clone();
            let job_id = job.clone();
            tokio::spawn(async move {
                let mut output = String::new();
                let mut tools = BTreeMap::new();
                let publish = |tools: &BTreeMap<String, String>| {
                    worker.0.turn_activity.lock().unwrap().insert(job_id.clone(), TurnActivity {
                        model: worker.0.llm.as_ref().map(|model| model.model.clone()),
                        tools: tools.values().cloned().collect(),
                    });
                };
                publish(&tools);
                let mut usage_incomplete = false;
                let mut expired = false;
                tokio::pin!(deadline);
                let mut queued = None;
                let (state, cleanup_pending, trace) = loop {
                    let next = if expired {
                        Ok(events.recv().await)
                    } else {
                        next_turn_event(&mut events, &mut deadline, &mut queued).await
                    };
                    match next {
                        Ok(event) => match event {
                            Some(RuntimeEvent::Progress { progress }) => {
                                let mut samples = worker.0.progress.lock().unwrap();
                                let queue = samples.entry(job_id.clone()).or_default();
                                if queue.last().is_some_and(|p| p.idle_timeout_s.is_none()) {
                                    queue.pop();
                                }
                                queue.push(progress);
                            }
                            Some(RuntimeEvent::OutputDelta { delta, .. }) => output.push_str(&delta),
                            Some(RuntimeEvent::ToolActivity { activity_id, phase, name, .. }) => {
                                match phase {
                                    platform_contracts_agent::RuntimeToolActivityPhase::Begin => { tools.insert(activity_id, name); }
                                    platform_contracts_agent::RuntimeToolActivityPhase::End => { tools.remove(&activity_id); }
                                }
                                publish(&tools);
                            }

                            Some(RuntimeEvent::Extension { namespace, payload })
                                if namespace == "acp" && payload["kind"] == "usage_observation"
                                    && payload["status"] == "incomplete" =>
                            {
                                usage_incomplete = true;
                            }
                            Some(RuntimeEvent::Completed { outcome, usage, trace }) => {
                                let usage = if usage_incomplete {
                                    usage_counts(usage).into_iter()
                                        .map(|(key, count)| (format!("observed_{key}"), count)).collect()
                                } else {
                                    usage_counts(usage)
                                };
                                let state = if expired {
                                    failure_with_output(failed("deadline_exceeded", "Agent deadline expired", usage), Some(output))
                                } else if outcome == RuntimeTurnOutcome::Cancelled {
                                    failure_with_output(failed("cancelled", "Agent turn cancelled", usage), Some(output))
                                } else {
                                    completed_turn(outcome, usage, output)
                                };
                                break (state, false, trace);
                            }
                            Some(RuntimeEvent::Failed { error, usage, trace }) => {
                                let cleanup_pending = matches!(
                                    error.code.as_str(),
                                    OPERATION_RESULT_UNKNOWN | MODEL_IDLE_TIMEOUT | TOOL_IDLE_TIMEOUT
                                );
                                let state = failed_runtime_turn(error, usage, expired);
                                break (failure_with_output(state, Some(output)), cleanup_pending, trace);
                            }
                            None => {
                                let state = failure_with_output(
                                    failed(OPERATION_RESULT_UNKNOWN, "Agent event stream ended before a terminal", BTreeMap::new()),
                                    Some(output),
                                );
                                break (state, true, None);
                            }
                            _ => {}
                        },
                        Err(()) => {
                            expired = true;
                            let _ = worker.cancel_inner(&job_id).await;
                        }
                    }
                };
                worker.0.turn_activity.lock().unwrap().remove(&job_id);
                if let Some(mut trace) = trace {
                    if matches!(&state, JobState::Failed(_)) {
                        trace.coverage = RuntimeTraceCoverage::Partial;
                    }
                    worker.0.turn_traces.lock().unwrap().insert(job_id.clone(), trace);
                }
                if !cleanup_pending {
                    worker.0.turns.release(&request.branch_id, &job_id);
                }
                worker.settle_job(&guard, job_id, state, cleanup_pending);
            });
            Ok(MutationResult::AgentTurn(JobReceipt { job_id: job, status: Accepted::Accepted }))
        }).await?;
        match result {
            MutationResult::AgentTurn(v) => Ok(v),
            _ => Err(internal("invalid turn result")),
        }
    }
    async fn diff(&self, r: DiffRequest) -> BackendResult<Content> {
        self.diff_impl(r, false).await
    }
}

fn completed_turn(
    outcome: RuntimeTurnOutcome,
    usage: BTreeMap<String, u64>,
    output: String,
) -> JobState {
    let outcome = match outcome {
        RuntimeTurnOutcome::PolicyRejected => Some(AgentTurnOutcome::PolicyRejected),
        RuntimeTurnOutcome::MaxTurns => Some(AgentTurnOutcome::MaxTurns),
        RuntimeTurnOutcome::ModelOutputLimit => Some(AgentTurnOutcome::ModelOutputLimit),
        _ => None,
    };
    JobState::Completed(JobCompleted {
        trace: None,
        output,
        usage,
        exit_code: None,
        truncated: outcome == Some(AgentTurnOutcome::ModelOutputLimit),
        outcome,
    })
}

fn failed(code: &str, message: &str, usage: BTreeMap<String, u64>) -> JobState {
    JobState::Failed(JobFailed {
        model_diagnostic: None,
        trace: None,
        failure: Failure {
            code: code.into(),
            message: message.into(),
        },
        usage,
        partial_output: None,
    })
}
fn failure_with_output(mut state: JobState, output: Option<String>) -> JobState {
    if let JobState::Failed(ref mut failed) = state {
        failed.partial_output = output.filter(|output| !output.is_empty());
    }
    state
}

fn command_partial(result: &Result<ExecResult, OperationError>) -> Option<String> {
    let (stdout, stderr) = match result {
        Ok(result) => (&result.stdout, &result.stderr),
        Err(OperationError::ExecutionInterrupted { stdout, stderr, .. }) => (stdout, stderr),
        Err(_) => return None,
    };
    let mut output = String::new();
    for (label, bytes) in [("stdout", stdout), ("stderr", stderr)] {
        if !bytes.is_empty() {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&format!("{label}:\n{}", String::from_utf8_lossy(bytes)));
        }
    }
    Some(output)
}

fn failed_runtime_turn(
    error: platform_contracts_agent::RuntimeFailure,
    usage: RuntimeUsage,
    expired: bool,
) -> JobState {
    let observed = &error.details["observed_usage"];
    let counts = if error.details["usage_complete"] != false {
        usage_counts(usage)
    } else if observed.is_object() {
        observed_usage_counts(observed)
    } else {
        [("observed_total_tokens".into(), usage.total_tokens)].into()
    };
    let environment_failure = matches!(
        error.code.as_str(),
        OPERATION_RESULT_UNKNOWN
            | EXECUTION_ENVIRONMENT_UNUSABLE
            | MODEL_IDLE_TIMEOUT
            | TOOL_IDLE_TIMEOUT
    );
    if expired && !environment_failure {
        return failed("deadline_exceeded", "Agent deadline expired", counts);
    }
    let primary = &error.details["primary_failure"];
    let (message, diagnostic) = match (
        environment_failure,
        primary["operation"].as_str(),
        primary["code"].as_str(),
    ) {
        (true, Some(operation), Some(code)) => {
            let reason = primary["message"].as_str().unwrap_or_default();
            let message = if reason.is_empty() {
                format!("{operation} {code}; {}", error.message)
            } else {
                format!("{operation} {code}: {reason}; {}", error.message)
            };
            (message, model_diagnostic(code, reason, &primary["details"]))
        }
        _ => {
            let diagnostic = model_diagnostic(&error.code, &error.message, &error.details);
            (error.message, diagnostic)
        }
    };
    let mut state = failed(&error.code, &message, counts);
    if let JobState::Failed(job) = &mut state {
        job.model_diagnostic = diagnostic;
    }
    state
}

fn model_diagnostic(code: &str, message: &str, details: &Value) -> Option<ModelDiagnostic> {
    if !matches!(
        code,
        "llm_auth"
            | "llm_model"
            | "llm_timeout"
            | "llm_gateway"
            | "llm_server"
            | "acp_prompt_failed"
    ) {
        return None;
    }
    serde_json::from_value::<ModelDiagnostic>(serde_json::json!({
        "code":code, "message":message, "category":details["category"],
        "rpc_code":details["rpc_code"], "http_status":details["http_status"],
        "timed_out":details["timed_out"], "request_id":details["request_id"],
        "request_retryable":details["request_retryable"]
    }))
    .ok()
    .filter(|d| d.http_status.is_none_or(|s| (100..=599).contains(&s)))
}

fn observed_usage_counts(observed: &Value) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for key in ["input_tokens", "output_tokens"] {
        if let Some(count) = observed[key].as_u64() {
            counts.insert(format!("observed_{key}"), count);
        }
    }
    if !counts.is_empty() {
        let total = counts.values().copied().fold(0u64, u64::saturating_add);
        counts.insert("observed_total_tokens".into(), total);
    }
    counts
}

fn usage_counts(usage: RuntimeUsage) -> BTreeMap<String, u64> {
    [
        ("input_tokens".into(), usage.input_tokens),
        ("output_tokens".into(), usage.output_tokens),
        ("total_tokens".into(), usage.total_tokens),
    ]
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn turn_deadline_checks_only_the_original_queue() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let progress = RuntimeEvent::OutputDelta {
            stream_id: "reply".into(),
            sequence: 1,
            delta: "more".into(),
        };
        let complete = RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: Default::default(),
            trace: None,
        };
        for last in [progress.clone(), complete.clone()] {
            tx.try_send(progress.clone()).unwrap();
            tx.try_send(last.clone()).unwrap();
            let mut queued = None;
            for expected in [progress.clone(), last] {
                let next = next_turn_event(&mut rx, std::future::ready(()), &mut queued).await;
                assert_eq!(next, Ok(Some(expected)));
                tx.try_send(progress.clone()).unwrap();
            }
            assert!(
                next_turn_event(&mut rx, std::future::ready(()), &mut queued)
                    .await
                    .is_err()
            );
            assert_eq!(rx.len(), 2);
            rx.try_recv().unwrap();
            rx.try_recv().unwrap();
        }
    }

    #[test]
    fn read_errors_expose_only_the_failure_category() {
        for (err, category) in [
            (
                OperationError::PermissionDenied {
                    path: "private".into(),
                },
                "file_permission_denied",
            ),
            (
                OperationError::Transport {
                    message: "private".into(),
                },
                "file_transport_error",
            ),
        ] {
            let rpc =
                orchestration_contract::rpc::RpcError::try_from(file_read_error(err)).unwrap();
            assert_eq!(rpc.data["code"], category);
            assert!(!serde_json::to_string(&rpc).unwrap().contains("private"));
        }
    }

    #[test]
    fn environment_failure_preserves_the_primary_failure_across_a_deadline() {
        for code in [OPERATION_RESULT_UNKNOWN, EXECUTION_ENVIRONMENT_UNUSABLE] {
            let error = platform_contracts_agent::RuntimeFailure {
                code: code.into(),
                message: "terminal/release".into(),
                retryable: false,
                details: serde_json::json!({"primary_failure": {
                    "operation": "session/prompt", "code": "llm_gateway", "message": "unavailable",
                    "details": {"category":"gateway", "rpc_code":-32000, "http_status":503,
                                "timed_out":false, "request_retryable":true}
                }}),
            };
            let JobState::Failed(job) = failed_runtime_turn(error, RuntimeUsage::default(), true)
            else {
                panic!("expected failed job");
            };
            assert_eq!(job.failure.code, code);
            assert!(job.failure.message.contains("llm_gateway"));
            assert!(job.failure.message.contains("terminal/release"));
            assert_eq!(job.model_diagnostic.unwrap().http_status, Some(503));
        }
    }

    #[test]
    fn cleanup_failure_keeps_a_tool_rejection_without_a_message() {
        let error = platform_contracts_agent::RuntimeFailure {
            code: OPERATION_RESULT_UNKNOWN.into(),
            message: "terminal/release".into(),
            retryable: false,
            details: serde_json::json!({"primary_failure": {
                "operation": "terminal/wait_for_exit", "code": "permission_denied"
            }}),
        };
        let state = failed_runtime_turn(error, RuntimeUsage::default(), false);
        assert!(matches!(state, JobState::Failed(job)
            if job.failure.message.contains("permission_denied") && job.model_diagnostic.is_none()));
    }

    #[test]
    fn uncertain_and_expired_turns_do_not_attribute_a_model_failure() {
        for (code, expired) in [
            (OPERATION_RESULT_UNKNOWN, false),
            ("llm_timeout", true),
            ("deadline_exceeded", false),
        ] {
            let error = platform_contracts_agent::RuntimeFailure {
                code: code.into(),
                message: "timeout".into(),
                retryable: false,
                details: serde_json::json!({"category":"timeout","rpc_code":-32000,
                    "http_status":408,"timed_out":true,"request_id":"req","request_retryable":true}),
            };
            let state = failed_runtime_turn(error, RuntimeUsage::default(), expired);
            assert!(matches!(state, JobState::Failed(job) if job.model_diagnostic.is_none()));
        }
    }

    #[tokio::test]
    async fn recovery_publishes_the_original_settlement_after_restart() {
        let path = std::env::temp_dir().join(format!("own-{}.sqlite", id()));
        let context = CallContext {
            run_id: "run".into(),
            plugin_id: "plugin".into(),
            timeout_ms: Some(1000),
        };
        let open = || {
            let provider = Arc::new(platform_sandbox::e2b::E2bProvider::new());
            let manager = Arc::new(InstanceManager::new(
                provider.clone(),
                provider,
                Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
                platform_contracts_sandbox::ProviderKind("e2b".into()),
                platform_sandbox::quota::InstanceManagerConfig::new(1),
            ));
            OwnBackend::open(
                &path,
                crate::runtime::tests::provider_fixture_runtime(true),
                manager,
                serde_json::json!({}),
                "owner".into(),
                context.clone(),
                [Capability::CancelJob, Capability::RenewRunLease].into(),
                NetworkPolicy::Offline,
                None,
                Default::default(),
            )
            .unwrap()
        };
        let backend = open();
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: MutationContext {
                    call: context.clone(),
                    idempotency_key: "lease".into(),
                },
                ttl_ms: 60_000,
            })
            .await
            .unwrap();
        let database = rusqlite::Connection::open(&path).unwrap();
        database
            .execute_batch(
                "CREATE TRIGGER reject_terminal BEFORE UPDATE ON own_objects
             WHEN NEW.kind = 'job' AND json_extract(NEW.body, '$.state.status') = 'completed'
             BEGIN SELECT RAISE(FAIL, 'terminal write failed'); END;
             CREATE TRIGGER reject_pending BEFORE UPDATE ON own_objects
             WHEN NEW.kind = 'job' AND NEW.id = 'memory' AND json_extract(NEW.body, '$.pending') IS NOT NULL
             BEGIN SELECT RAISE(FAIL, 'pending write failed'); END;",
            )
            .unwrap();
        let failure = failure_with_output(
            failed(
                OPERATION_RESULT_UNKNOWN,
                "waiting for exit receipt",
                BTreeMap::new(),
            ),
            Some("captured command output".into()),
        );
        let complete = completed_turn(
            RuntimeTurnOutcome::ModelOutputLimit,
            BTreeMap::new(),
            "final answer".into(),
        );
        assert!(
            matches!(&complete, JobState::Completed(job) if job.truncated
            && job.outcome == Some(AgentTurnOutcome::ModelOutputLimit))
        );
        for (job, state, cleanup_pending) in [
            (
                "memory",
                failed(TOOL_IDLE_TIMEOUT, "tool idle", BTreeMap::new()),
                true,
            ),
            ("exec", failure, true),
            ("agent", complete, false),
            (
                "idle",
                failed(MODEL_IDLE_TIMEOUT, "model idle", BTreeMap::new()),
                true,
            ),
        ] {
            let record = JobRecord {
                branch: job.into(),
                turn_id: job.into(),
                agent: job != "exec",
                state: JobState::Running,
                cancelling: false,
                pending: None,
            };
            backend.0.store.put("job", job, &record).unwrap();
            let guard = backend.branch_lock(job).lock_owned().await;
            backend.settle_job(&guard, job.into(), state.clone(), cleanup_pending);
            drop(guard);
            assert_eq!(backend.wait_job(context.clone(), job).await.unwrap(), state);
            // Reclamation holds the branch lock while waiting for instance shutdown.
            let reclaim = backend.branch_lock(job).lock_owned().await;
            let receipt = backend
                .cancel_job(CancelJobRequest {
                    context: MutationContext {
                        call: context.clone(),
                        idempotency_key: format!("cancel-{job}"),
                    },
                    job_id: job.into(),
                    reason: "late cancellation".into(),
                })
                .await
                .unwrap();
            let expected = match state {
                JobState::Completed(_) => CancelJobStatus::Completed,
                JobState::Failed(_) => CancelJobStatus::Failed,
                _ => unreachable!(),
            };
            assert_eq!(receipt.status, expected);
            assert_eq!(backend.wait_job(context.clone(), job).await.unwrap(), state);
            assert!(matches!(backend.job(job).unwrap().state, JobState::Running));
            assert!(backend.check_idle(job).is_err());
            drop(reclaim);
            if job == "memory" {
                backend.reclaim_branch(job, true).await.unwrap();
                backend.check_idle(job).unwrap();
                assert_eq!(backend.wait_job(context.clone(), job).await.unwrap(), state);
            }
        }
        drop(backend);
        database
            .execute_batch("DROP TRIGGER reject_terminal")
            .unwrap();
        drop(database);
        let backend = open();
        for job in ["exec", "agent", "idle"] {
            let pending = backend.job(job).unwrap().pending.unwrap();
            backend.reclaim_branch(job, true).await.unwrap();
            let record = backend.job(job).unwrap();
            assert_eq!(record.state, pending.state);
            assert!(record.pending.is_none());
            let expected = if job == "agent" {
                CancelJobStatus::Completed
            } else {
                CancelJobStatus::Failed
            };
            assert_eq!(backend.cancel_inner(job).await.unwrap().status, expected);
        }
        drop(backend);
        std::fs::remove_file(path).unwrap();
    }
}
