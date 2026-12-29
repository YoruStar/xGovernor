//! Execution contract coverage with real Git worktrees and a deterministic Agent.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use orchestration_backend_own::OwnBackend;
use orchestration_compat as compat;
use orchestration_contract::execution::*;
use orchestration_contract::rpc::{WireCancelJobResponse, WireCancelJobStatus};
use platform_contracts_agent::*;
use platform_contracts_sandbox::{ProviderKind, ProviderLifecycle};
use platform_sandbox::{
    quota::{InstanceManager, InstanceManagerConfig},
    worktree::{WorktreeConfig, WorktreeIsolation, WorktreeProvider},
    SqliteProviderInstanceLedger,
};

#[derive(Default)]
struct TestAgent {
    start_gate: Mutex<Option<Arc<StartGate>>>,
}

#[derive(Default)]
struct StartGate {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait]
impl AgentRuntime for TestAgent {
    fn runtime_kind(&self) -> &str {
        "fixture"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        _: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let gate = self.start_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.started.notify_one();
            gate.resume.notified().await;
        }
        if let Some(state) = request.state {
            state.validate(self.runtime_kind(), 1)?;
        }
        Ok(())
    }

    async fn attach(&self, _: &str, _: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn check_alive(&self, _: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.try_send(RuntimeEvent::OutputDelta {
            stream_id: "fixture".into(),
            sequence: 0,
            delta: "ready".into(),
        })
        .unwrap();
        tx.try_send(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: Default::default(),
            trace: None,
        })
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(&self, _: RuntimeInteractionRequest) -> Result<(), RuntimeError> {
        unreachable!("fixture never requests an interaction")
    }

    async fn cancel(&self, _: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn export_state(&self, _: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        RuntimeStateSnapshot::try_new(self.runtime_kind(), 1, &())
    }
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("worktree-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn git(at: &Path, args: &[&str]) -> String {
    let result = Command::new("git")
        .current_dir(at)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap().trim().into()
}

#[tokio::test]
async fn worktree_fork_keeps_writes_out_of_the_source() {
    let root = TestDirectory::new();
    let (backend, source, context, state) = worktree_fixture(&root.0).await;
    let branch = backend
        .fork(ForkRequest {
            context: diff_mutation(&context, "fork"),
            parent_state_id: state.state_id,
            network_policy: NetworkPolicy::AllowInternet,
            inherit_history: false,
            environment_restore: Default::default(),
        })
        .await
        .unwrap();
    backend
        .file_write(FileWriteRequest {
            context: diff_mutation(&context, "write"),
            branch_id: branch.branch_id.clone(),
            path: "compat.txt".into(),
            content_base64: "b25l".into(),
        })
        .await
        .unwrap();
    let file = backend
        .file_read(FileReadRequest {
            context,
            branch_id: branch.branch_id,
            path: "compat.txt".into(),
        })
        .await
        .unwrap();
    assert_eq!(file.content_base64, "b25l");
    assert!(!source.join("compat.txt").exists());
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn product_only_snapshot_is_a_settled_rejection_and_the_run_continues() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let fixture = worktree_compat(&backend, context, state);
    let mut fork = fixture.fork_request("product", &fixture.root_state_id);
    fork.environment_restore = EnvironmentRestore::None;
    let product = backend.fork(fork).await.unwrap();
    let request = SnapshotRequest {
        context: fixture.mutation("product-snapshot"),
        branch_id: product.branch_id,
    };
    let operation = OperationIdentity {
        run_id: fixture.context.run_id.clone(),
        method: "host.snapshot".into(),
        idempotency_key: request.context.idempotency_key.clone(),
    };
    assert!(matches!(
        backend.snapshot(request).await,
        Err(BackendError::Rejected {
            code: ErrorCode::Unsupported,
            ..
        })
    ));
    assert!(matches!(
        backend
            .reconcile(fixture.context.clone(), operation)
            .await
            .unwrap(),
        OperationResolution::Rejected {
            code: ErrorCode::Unsupported,
            ..
        }
    ));
    compat::snapshot(&fixture).await;
    let reclaimed = backend
        .reclaim_run(ReclaimRunRequest {
            context: fixture.mutation("reclaim"),
        })
        .await
        .unwrap();
    assert_eq!(reclaimed.status, ReclaimStatus::Complete);
    assert!(reclaimed.remaining.is_empty());
}

#[tokio::test]
async fn worktree_exec_returns_the_exit_code_and_output() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let fixture = worktree_compat(&backend, context, state);
    compat::exec(&fixture).await;
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn cancellation_during_descendant_cleanup_preserves_foreground_exit() {
    // Only the descendant receives TERM when the supervisor reaps the foreground command.
    let command = r#"import os, signal, socket, sys
def cleanup(*_):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    with socket.socket(socket.AF_UNIX) as s:
        s.connect(sys.argv[1])
        s.recv(1)
signal.signal(signal.SIGTERM, cleanup)
if os.fork():
    print("done", flush=True)
    os._exit(7)
signal.pause()
"#;
    let JobState::Completed(result) = cancel_at_signal(command).await else {
        panic!("foreground exit was lost during cleanup");
    };
    assert_eq!(result.exit_code, Some(7));
    assert_eq!(result.output, "done\n");
}

#[tokio::test]
async fn supervised_stop_is_not_a_natural_exit_even_if_the_command_handles_term() {
    let command = r#"import signal, socket, sys
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
with socket.socket(socket.AF_UNIX) as s:
    s.connect(sys.argv[1])
    s.recv(1)
"#;
    let JobState::Failed(result) = cancel_at_signal(command).await else {
        panic!("stopped command reported completion");
    };
    assert_eq!(result.failure.code, "cancelled");
}

async fn cancel_at_signal(command: &str) -> JobState {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let fixture = worktree_compat(&backend, context, state);
    let branch = backend
        .fork(fixture.fork_request("fork", &fixture.root_state_id))
        .await
        .unwrap();
    let socket = root.0.join("cleanup");
    let ready = tokio::net::UnixListener::bind(&socket).unwrap();
    let job = backend
        .exec(ExecRequest {
            context: fixture.mutation("exec"),
            branch_id: branch.branch_id,
            argv: vec![
                "python3".into(),
                "-c".into(),
                command.into(),
                socket.display().to_string(),
            ],
            cwd: ".".into(),
        })
        .await
        .unwrap();
    let (_connection, _) = tokio::time::timeout(
        std::time::Duration::from_millis(fixture.context.timeout_ms.unwrap()),
        ready.accept(),
    )
    .await
    .unwrap()
    .unwrap();
    let cancel = backend
        .cancel_job(CancelJobRequest {
            context: fixture.mutation("cancel"),
            job_id: job.job_id.clone(),
            reason: "stop".into(),
        })
        .await
        .unwrap();
    assert_eq!(cancel.status, CancelJobStatus::Cancelling);
    let result = backend
        .wait_job(fixture.context, &job.job_id)
        .await
        .unwrap();
    backend.cleanup().await.unwrap();
    result
}

#[tokio::test]
async fn worktree_command_deadline_preserves_partial_output_as_a_failed_job() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let fixture = worktree_compat(&backend, context, state);
    let branch = backend
        .fork(fixture.fork_request("fork", &fixture.root_state_id))
        .await
        .unwrap();
    let mut context = fixture.mutation("exec");
    context.call.timeout_ms = Some(1000);
    let job = backend
        .exec(ExecRequest {
            context,
            branch_id: branch.branch_id,
            argv: vec!["sh".into(), "-c".into(), "echo PASS; sleep 30".into()],
            cwd: fixture.cwd,
        })
        .await
        .unwrap();
    let JobState::Failed(result) = backend
        .wait_job(fixture.context, &job.job_id)
        .await
        .unwrap()
    else {
        panic!("expected command deadline failure");
    };
    assert_eq!(result.failure.code, "deadline_exceeded");
    assert!(result.partial_output.unwrap().contains("PASS"));
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn worktree_agent_turn_returns_a_terminal_result() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let fixture = worktree_compat(&backend, context, state);
    compat::agent_turn(&fixture).await;
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn repeated_admission_and_late_cancellation_keep_the_completed_job() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let f = worktree_compat(&backend, context, state);
    let branch = backend
        .fork(f.fork_request("fork", &f.root_state_id))
        .await
        .unwrap();
    let request = AgentTurnRequest {
        context: f.mutation("turn"),
        branch_id: branch.branch_id,
        input: "work".into(),
        profile: None,
        tool_policy: None,
    };
    let job = backend.agent_turn(request.clone()).await.unwrap().job_id;
    let first = backend.wait_job(f.context.clone(), &job).await.unwrap();
    assert!(matches!(&first, JobState::Completed(result) if result.output == "ready"));
    let (cancel, replay) = tokio::join!(
        backend.cancel_job(CancelJobRequest {
            context: f.mutation("cancel"),
            job_id: job.clone(),
            reason: "stop".into(),
        }),
        backend.agent_turn(request)
    );
    let cancel = cancel.unwrap();
    assert_eq!(cancel.status, CancelJobStatus::Completed);
    assert_eq!(
        WireCancelJobResponse::from(cancel).status,
        WireCancelJobStatus::Completed
    );
    assert_eq!(replay.unwrap().job_id, job);
    assert_eq!(
        backend.wait_job(f.context.clone(), &job).await.unwrap(),
        first
    );
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn active_command_cancellation_is_repeatable() {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let mut f = worktree_compat(&backend, context, state);
    f.cancellable_argv = vec!["sleep".into(), "60".into()];
    compat::cancel_job(&f).await;
    backend.cleanup().await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn bare_supervisor_death_cannot_confirm_run_reclamation() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture(&root.0).await;
    let f = worktree_compat(&backend, context, state);
    let branch = backend
        .fork(f.fork_request("fork", &f.root_state_id))
        .await
        .unwrap();
    let live = root.0.join("child.lock");
    // The child holds a separate witness lock, then outlives its supervisor.
    let script = r#"import fcntl, os, signal, sys, time
with open(sys.argv[1], 'w') as witness:
    fcntl.flock(witness, fcntl.LOCK_EX)
    print(os.getpid(), file=witness, flush=True)
    supervisor = os.getppid()
    args = open(f"/proc/{supervisor}/cmdline", "rb").read().split(b"\0")
    assert os.fsencode(sys.argv[1]) in args and any(arg.endswith(b".receipt") for arg in args)
    os.kill(supervisor, signal.SIGKILL)
    for _ in range(1000):
        if not os.path.exists(sys.argv[1]):
            break
        time.sleep(.01)
"#;
    let job = backend
        .exec(ExecRequest {
            context: f.mutation("exec"),
            branch_id: branch.branch_id.clone(),
            argv: vec![
                "python3".into(),
                "-c".into(),
                script.into(),
                live.display().to_string(),
            ],
            cwd: ".".into(),
        })
        .await
        .unwrap()
        .job_id;
    assert!(
        matches!(backend.wait_job(f.context.clone(), &job).await.unwrap(),
        JobState::Failed(result) if result.failure.code == OPERATION_RESULT_UNKNOWN)
    );
    let witness = fs::File::open(&live).unwrap();
    let pid: libc::pid_t = fs::read_to_string(&live).unwrap().trim().parse().unwrap();
    // SAFETY: pidfd_open takes only scalar arguments and returns a fresh fd on success.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    assert!(fd >= 0, "pidfd_open: {}", std::io::Error::last_os_error());
    // SAFETY: the successful syscall transferred sole ownership to this test.
    let pidfd = unsafe { OwnedFd::from_raw_fd(fd as _) };
    assert!(witness.try_lock().is_err());
    assert!(matches!(
        backend
            .release(ReleaseRequest {
                context: f.mutation("release"),
                branch_id: branch.branch_id.clone(),
            })
            .await,
        Err(BackendError::Rejected {
            code: ErrorCode::BranchBusy,
            ..
        })
    ));
    assert!(matches!(
        backend
            .exec(ExecRequest {
                context: f.mutation("retry"),
                branch_id: branch.branch_id,
                argv: vec!["true".into()],
                cwd: ".".into(),
            })
            .await,
        Err(BackendError::Rejected {
            code: ErrorCode::BranchBusy,
            ..
        })
    ));
    let mut context = f.mutation("reclaim");
    context.call.timeout_ms = Some(750);
    let result = backend
        .reclaim_run(ReclaimRunRequest { context })
        .await
        .unwrap();
    assert!(witness.try_lock().is_err());
    assert_eq!(result.status, ReclaimStatus::Unknown);
    assert!(result
        .remaining
        .iter()
        .any(|resource| resource.kind == "job" && resource.id == job));
    let state = root.0.join("state");
    let scratch = fs::read_dir(state.join("worktree/scratch"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.join("execution.pending").is_file())
        .unwrap();
    let workspace = state
        .join("worktree/worktrees")
        .join(scratch.file_name().unwrap());
    let assert_unconfirmed = async || {
        let lock = fs::File::open(scratch.join("execution.lock")).unwrap();
        lock.try_lock().unwrap();
        lock.unlock().unwrap();
        assert!(matches!(
            WorktreeProvider::cleanup_run(&state, "fixture").await,
            Err(platform_contracts_sandbox::ProviderControlError::Conflict { .. })
        ));
        assert!(scratch.join("execution.pending").is_file());
        assert!(workspace.is_dir());
    };
    assert_unconfirmed().await;
    assert!(witness.try_lock().is_err());
    fs::remove_file(live).unwrap();
    // Python closes the witness before the interpreter exits.
    let mut exit = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: exit is one writable pollfd and pidfd remains open throughout the call.
    assert_eq!(unsafe { libc::poll(&mut exit, 1, 2_000) }, 1);
    assert_ne!(exit.revents & libc::POLLIN, 0);
    assert_unconfirmed().await;
}

async fn worktree_fixture(root: &Path) -> (OwnBackend, PathBuf, CallContext, Snapshot) {
    worktree_fixture_with_isolation(root, false).await
}

async fn worktree_fixture_with_isolation(
    root: &Path,
    bwrap: bool,
) -> (OwnBackend, PathBuf, CallContext, Snapshot) {
    let source = root.join("source");
    fs::create_dir(&source).unwrap();
    git(&source, &["init", "-q"]);
    git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
    fs::create_dir(source.join(".hypothesis")).unwrap();
    fs::write(source.join(".hypothesis/untracked"), "cached").unwrap();
    let repository = source.to_str().unwrap();
    let context = CallContext {
        plugin_id: "compat".into(),
        run_id: "run".into(),
        timeout_ms: Some(20_000),
    };
    let state = root.join("state");
    fs::create_dir(&state).unwrap();
    let (backend, _) = assemble(
        &state,
        source.clone(),
        repository,
        NetworkPolicy::AllowInternet,
        context.clone(),
        Arc::new(TestAgent::default()),
        bwrap,
    );
    backend
        .renew_run_lease(RenewRunLeaseRequest {
            context: diff_mutation(&context, "lease"),
            ttl_ms: 60_000,
        })
        .await
        .unwrap();
    let state = backend
        .prepare_root(PrepareRootRequest {
            context: diff_mutation(&context, "root"),
            root: RootDescription {
                environment: EnvironmentRef::Image("fixture".into()),
                workspace: WorkspaceSource::Git {
                    repository: repository.into(),
                    commit: git(&source, &["rev-parse", "HEAD"]),
                },
                working_directory: "/testbed".into(),
                network_policy: NetworkPolicy::AllowInternet,
            },
        })
        .await
        .unwrap();
    (backend, source, context, state)
}

fn worktree_compat(
    backend: &OwnBackend,
    context: CallContext,
    state: Snapshot,
) -> compat::Fixture<'_> {
    compat::Fixture {
        backend,
        context,
        root_state_id: state.state_id,
        network_policy: NetworkPolicy::AllowInternet,
        test_path: "compat.txt".into(),
        exec_argv: vec![
            "sh".into(),
            "-c".into(),
            "printf compat-exec; exit 7".into(),
        ],
        cancellable_argv: Vec::new(),
        cwd: ".".into(),
        turn_input: "ready".into(),
        lease_ttl_ms: 60_000,
        reclaim_wait_ms: 0,
    }
}

fn grants() -> BTreeSet<Capability> {
    [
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
    .into()
}

fn assemble(
    state_dir: &Path,
    source: PathBuf,
    repository: &str,
    network: NetworkPolicy,
    context: CallContext,
    agent: Arc<dyn AgentRuntime>,
    bwrap: bool,
) -> (OwnBackend, Arc<WorktreeProvider>) {
    let config = WorktreeConfig {
        state_dir: state_dir.into(),
        source_repository: source,
    };
    let isolation = if bwrap {
        WorktreeIsolation::Bwrap
    } else {
        WorktreeIsolation::None
    };
    let provider = Arc::new(WorktreeProvider::open(config, isolation, &[]).unwrap());
    let manager = Arc::new(InstanceManager::new(
        provider.clone(),
        provider.clone(),
        Arc::new(
            SqliteProviderInstanceLedger::open_with_deployment_quota(
                &state_dir.join("platform.sqlite"),
                &state_dir.parent().unwrap().join("xgovernor.db"),
                &context.run_id,
            )
            .unwrap(),
        ),
        ProviderKind("worktree".into()),
        InstanceManagerConfig::new(8),
    ));
    let backend = OwnBackend::open_worktree(
        &state_dir.join("backend.sqlite"),
        agent,
        manager,
        "fixture".into(),
        context,
        grants(),
        network,
        None,
        Default::default(),
        provider.clone(),
        repository.into(),
        Default::default(),
    )
    .unwrap();
    (backend, provider)
}

async fn diff_fixture(
    root: &Path,
    agent: Arc<TestAgent>,
    large_file: bool,
) -> (OwnBackend, Arc<WorktreeProvider>, DiffRequest) {
    diff_fixture_with(
        root,
        agent,
        large_file,
        DiffRoot::Prepared("sha1"),
        serde_json::json!({}),
        vec![],
        |_| {},
    )
    .await
}

enum DiffRoot {
    Prepared(&'static str),
    Registered(&'static str),
}

async fn diff_fixture_with(
    root: &Path,
    agent: Arc<TestAgent>,
    large_file: bool,
    entry: DiffRoot,
    options: serde_json::Value,
    environment: Vec<String>,
    setup: impl FnOnce(&Path),
) -> (OwnBackend, Arc<WorktreeProvider>, DiffRequest) {
    let source = root.join("source");
    fs::create_dir(&source).unwrap();
    let format = match entry {
        DiffRoot::Prepared(format) | DiffRoot::Registered(format) => format,
    };
    git(
        &source,
        &["init", "-q", &format!("--object-format={format}")],
    );
    setup(&source);
    fs::write(source.join("baseline.sh"), "#!/bin/sh\n").unwrap();
    git(&source, &["add", "."]);
    if large_file {
        let file = fs::File::create(source.join("unchanged.dat")).unwrap();
        file.set_len(17 * 1024 * 1024).unwrap();
        for index in 0..3 {
            fs::write(
                source.join(format!("unchanged-{index}.txt")),
                "unchanged\n".repeat(40_000),
            )
            .unwrap();
        }
        for module in ["tarfile.py", "hashlib.py"] {
            fs::write(
                source.join(module),
                "raise RuntimeError('workspace module loaded')\n",
            )
            .unwrap();
        }
        git(&source, &["add", "."]);
    }
    git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
    let commit = git(&source, &["rev-parse", "HEAD"]);
    let repository = "https://example.invalid/fixture.git";
    let state_dir = root.join("state");
    fs::create_dir(&state_dir).unwrap();
    let call = CallContext {
        plugin_id: "fixture".into(),
        run_id: "diff".into(),
        timeout_ms: Some(10_000),
    };
    let network_policy = NetworkPolicy::AllowInternet;
    let (backend, provider) = assemble(
        &state_dir,
        source,
        repository,
        network_policy,
        call.clone(),
        agent,
        false,
    );
    let commit = if environment.is_empty() {
        commit
    } else {
        provider
            .snapshot_checkout_with_environment(commit, environment, Default::default(), vec![])
            .await
            .unwrap()
            .0
    };
    backend.set_artifact_policy(options).unwrap();
    backend
        .renew_run_lease(RenewRunLeaseRequest {
            context: diff_mutation(&call, "lease"),
            ttl_ms: 60_000,
        })
        .await
        .unwrap();
    let root = match entry {
        DiffRoot::Registered(_) => {
            backend
                .provision_root(
                    "registered",
                    "/testbed",
                    serde_json::json!({"commit": commit}),
                )
                .await
                .unwrap();
            backend.register_root("registered").await.unwrap()
        }
        DiffRoot::Prepared(_) => backend
            .prepare_root(PrepareRootRequest {
                context: diff_mutation(&call, "root"),
                root: RootDescription {
                    environment: EnvironmentRef::Template("fixture".into()),
                    workspace: WorkspaceSource::Git {
                        repository: repository.into(),
                        commit,
                    },
                    working_directory: "/testbed".into(),
                    network_policy,
                },
            })
            .await
            .unwrap(),
    };
    let branch = backend
        .fork(ForkRequest {
            context: diff_mutation(&call, "fork"),
            parent_state_id: root.state_id.clone(),
            network_policy,
            inherit_history: false,
            environment_restore: Default::default(),
        })
        .await
        .unwrap();
    (
        backend,
        provider,
        DiffRequest {
            context: call,
            branch_id: branch.branch_id,
            base_state_id: root.state_id,
        },
    )
}

fn diff_mutation(call: &CallContext, key: &str) -> MutationContext {
    MutationContext {
        call: call.clone(),
        idempotency_key: key.into(),
    }
}

#[tokio::test]
async fn reap_settles_branch_and_snapshot_after_worker_interruption() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let directory = provider.run_directory().to_path_buf();
    drop(backend);

    fs::remove_dir_all(root.0.join("source")).unwrap();
    let environment = directory.join("worktree/environment");
    fs::create_dir_all(environment.join("baseline")).unwrap();
    let db = rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap();
    expire_worktree_lease(&db);
    let receipt = OwnBackend::reap_local_run(
        &directory,
        &root.0.join("xgovernor.db"),
        &request.context.run_id,
        "fixture",
        Arc::new(TestAgent::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(receipt.status, ReclaimStatus::Complete, "{receipt:?}");
    assert!(receipt.remaining.is_empty());
    assert!(provider.list_instances().await.unwrap().is_empty());
    assert!(!directory.join("worktree/repository").exists());
    assert!(!environment.exists());
}

#[tokio::test]
async fn reap_retries_when_only_environment_assets_remain() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let directory = provider.run_directory();
    drop(backend);
    expire_worktree_lease(&rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap());
    let reap = || async {
        OwnBackend::reap_local_run(
            directory,
            &root.0.join("xgovernor.db"),
            &request.context.run_id,
            "fixture",
            Arc::new(TestAgent::default()),
        )
        .await
        .unwrap()
    };
    assert_eq!(reap().await.unwrap().status, ReclaimStatus::Complete);
    assert!(!directory.join("worktree/repository").exists());
    fs::remove_dir_all(root.0.join("source")).unwrap();
    let environment = directory.join("worktree/environment");
    for part in ["baseline", "staging/unfinished", "deltas/unused"] {
        let path = environment.join(part);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("payload"), "asset").unwrap();
    }
    let receipt = reap().await.unwrap();
    assert_eq!(receipt.status, ReclaimStatus::Complete, "{receipt:?}");
    assert!(!environment.exists());
    assert!(reap().await.is_none());
}

fn expire_worktree_lease(db: &rusqlite::Connection) {
    db.execute(
        "UPDATE own_objects SET body = json_set(body, '$.expires_at', '2000-01-01T00:00:00Z') WHERE kind = 'lease' AND id = 'run'",
        [],
    ).unwrap();
}

#[tokio::test]
async fn reap_preserves_checkout_without_private_git_registration() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let directory = provider.run_directory();
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    let repository = directory.join("worktree/repository");
    let registration = repository
        .join("worktrees")
        .join(&instance.instance_id.0)
        .join("gitdir");
    let branch_ref = format!("refs/xgovernor/instances/{}", instance.instance_id.0);
    let commit = git(&repository, &["rev-parse", "--verify", &branch_ref]);
    fs::remove_file(registration).unwrap();
    drop(backend);

    expire_worktree_lease(&rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap());
    let receipt = OwnBackend::reap_local_run(
        directory,
        &root.0.join("xgovernor.db"),
        &request.context.run_id,
        "fixture",
        Arc::new(TestAgent::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(receipt.status, ReclaimStatus::Unknown);
    assert!(receipt
        .remaining
        .iter()
        .any(|item| item.kind == "branch" && item.id == request.branch_id));
    assert!(
        receipt
            .message
            .contains("no matching private Git registration"),
        "{receipt:?}"
    );
    assert!(workspace.join("baseline.sh").is_file());
    assert_eq!(
        git(&repository, &["rev-parse", "--verify", &branch_ref]),
        commit
    );
}

#[tokio::test]
async fn diff_rejects_a_cached_manifest_without_executable_modes() {
    use sha2::{Digest, Sha256};

    let root = TestDirectory::new();
    let (backend, _, request) = diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let state = request.base_state_id.clone();
    let db = rusqlite::Connection::open(root.0.join("state/backend.sqlite")).unwrap();
    let contents = b"#!/bin/sh\n";
    let legacy = serde_json::json!({
        "baseline.sh": {
            "sha256": format!("{:x}", Sha256::digest(contents)),
            "size": contents.len(),
        },
    });
    db.execute(
        "INSERT INTO own_objects VALUES ('diff_manifest', ?1, ?2)",
        rusqlite::params![state, legacy.to_string()],
    )
    .unwrap();

    let error = backend.diff(request).await.unwrap_err();
    assert!(error
        .to_string()
        .contains(&format!("Unsupported diff cache ({state})")));
    let body: String = db
        .query_row(
            "SELECT body FROM own_objects WHERE kind='diff_manifest' AND id=?1",
            [&state],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        legacy
    );
    backend.cleanup().await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires bubblewrap and Linux namespaces"]
async fn bwrap_workspace_archive_respects_size_limits() {
    check_archive(true).await;
}

#[tokio::test]
async fn worktree_workspace_archive_respects_size_limits() {
    check_archive(false).await;
}

async fn check_archive(bwrap: bool) {
    let root = TestDirectory::new();
    let (backend, _, context, state) = worktree_fixture_with_isolation(&root.0, bwrap).await;
    let fixture = worktree_compat(&backend, context, state);
    compat::export_workspace(&fixture, root.0.to_str().unwrap()).await;
    let output = Command::new("tar")
        .arg("-xOf")
        .arg(root.0.join("selected.tar"))
        .arg("compat.txt")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"one");
    backend.cleanup().await.unwrap();
}

#[test]
fn workspace_archive_omits_private_artifacts() {
    let fixture = TestDirectory::new();
    let workspace = fixture.0.join("repo");
    for (relative, content) in [
        ("verify.sh", "repository verifier\n"),
        (".xgovernor/verify.sh", "generated verifier\n"),
        (
            "__pycache__/greeting.cpython-311.pyc",
            "generated bytecode\n",
        ),
        (".pytest_cache/v/cache/nodeids", "test cache\n"),
        (".hypothesis/cache", "generated data\n"),
        ("fixtures/__pycache__", "ordinary cache-named file\n"),
        ("scratch/mcts-solver.Ab12cd/debug.log", "solver scratch\n"),
        ("scratch/mcts-verify.Ef34gh/output", "author scratch\n"),
        ("scratch/mcts-solver.Ij56kl", "ordinary file\n"),
    ] {
        let file = workspace.join(relative);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, content).unwrap();
    }
    let local_archive = fixture.0.join("local.tar");
    fs::File::create(&local_archive).unwrap();
    for destination in [Some(&local_archive), None] {
        let output = Command::new("python3")
            .current_dir(&workspace)
            .env("TMPDIR", workspace.join("scratch"))
            .args([
                "-I",
                "-B",
                "-c",
                concat!(
                    include_str!("../../../tasks/common/workspace_paths.py"),
                    "\n",
                    r#"
import sys
data = freeze_policy({}, []).encode()
with tempfile.NamedTemporaryFile(delete=False) as stage:
    stage.write(data)
sys.argv.extend([stage.name, hashlib.sha256(data).hexdigest()])
"#,
                    include_str!("../src/workspace_tar.py"),
                ),
                "",
            ])
            .arg(destination.map(|p| p.as_os_str()).unwrap_or_default())
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output.stderr);
        let manifest: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(manifest["files"], 3);
        let archive = manifest["path"].as_str().unwrap();
        let members = Command::new("tar").args(["-tf", archive]).output().unwrap();
        assert!(members.status.success(), "{:?}", members.stderr);
        let members = String::from_utf8(members.stdout).unwrap();
        assert_eq!(
            members
                .lines()
                .map(|name| name.trim_end_matches('/'))
                .collect::<Vec<_>>(),
            [
                "fixtures",
                "scratch",
                "fixtures/__pycache__",
                "scratch/mcts-solver.Ij56kl",
                "verify.sh",
            ]
        );
        let verifier = Command::new("tar")
            .args(["-xOf", archive, "verify.sh"])
            .output()
            .unwrap();
        assert!(verifier.status.success(), "{:?}", verifier.stderr);
        assert_eq!(verifier.stdout, b"repository verifier\n");
    }
}

#[tokio::test]
async fn workspace_patch_reproduces_chmod_and_new_executable() {
    use std::{io::Write, os::unix::fs::PermissionsExt, process::Stdio};

    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let branch_request = format!("load:{}", request.branch_id);
    let instances = provider.list_instances().await.unwrap();
    let instance = instances
        .iter()
        .find(|instance| instance.metadata["request_id"] == branch_request)
        .unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::set_permissions(
        workspace.join("baseline.sh"),
        fs::Permissions::from_mode(0o655),
    )
    .unwrap();
    fs::write(workspace.join("new.sh"), "#!/bin/sh\necho ready\n").unwrap();
    fs::set_permissions(workspace.join("new.sh"), fs::Permissions::from_mode(0o755)).unwrap();

    let patch = backend.diff(request).await.unwrap();
    let source = root.0.join("source");
    let mut apply = Command::new("git")
        .args(["apply", "-"])
        .current_dir(&source)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    apply
        .stdin
        .take()
        .unwrap()
        .write_all(patch.content.as_bytes())
        .unwrap();
    assert!(apply.wait().unwrap().success(), "{}", patch.content);
    for name in ["baseline.sh", "new.sh"] {
        let installed = source.join(name);
        let selected = workspace.join(name);
        assert_eq!(fs::read(&installed).unwrap(), fs::read(&selected).unwrap());
        let is_executable = |path| fs::metadata(path).unwrap().permissions().mode() & 0o111 != 0;
        assert_eq!(
            is_executable(&installed),
            is_executable(&selected),
            "{name}"
        );
        assert!(is_executable(&installed), "{name} must remain executable");
    }
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn frozen_product_paths_agree_before_limits_and_after_snapshot_restore() {
    let root = TestDirectory::new();
    // Exercise every consumer with a policy that exceeds Linux argv limits
    // even after compression. The effective exclusions come last.
    use sha2::{Digest, Sha256};
    let mut ignored: Vec<_> = (0u32..50_000)
        .map(|n| format!("{:x}", Sha256::digest(n.to_le_bytes())))
        .collect();
    ignored.extend(["temporary/".to_owned(), "dist/".to_owned()]);
    let options = serde_json::json!({
        "ignore_new_paths": ignored,
        "include_new_paths": ["dist/release/"]
    });
    let (mut backend, provider, mut request) = diff_fixture_with(
        &root.0,
        Arc::new(TestAgent::default()),
        false,
        DiffRoot::Prepared("sha1"),
        options,
        vec![],
        |source| {
            fs::create_dir(source.join("build")).unwrap();
            fs::create_dir(source.join("nested")).unwrap();
            fs::write(source.join("build/source.c"), "before").unwrap();
            fs::write(source.join("build/deleted.c"), "before").unwrap();
            git(source, &["add", "build"]);
            fs::write(source.join(".gitignore"), "build/\ndist/\n*.log\n").unwrap();
            fs::write(source.join("nested/.gitignore"), "!keep.log\n*.tmp\n").unwrap();
        },
    )
    .await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::remove_file(workspace.join("build/deleted.c")).unwrap();
    for name in [
        ".gitignore",
        "build/source.c",
        "build/other.c",
        "dist/release/output",
        "dist/release/.env",
        "nested/.git",
        "nested/keep.log",
        "nested/drop.tmp",
        "nested/drop.log",
        "temporary/drop",
        "fixtures/.hypothesis",
        "answer",
    ] {
        let file = workspace.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "answer\n").unwrap();
    }
    fs::create_dir(workspace.join(".hypothesis")).unwrap();
    fs::write(workspace.join(".hypothesis/cache.gz"), [255; 1024]).unwrap();
    fs::create_dir(workspace.join("venv")).unwrap();
    fs::write(workspace.join("venv/pyvenv.cfg"), "runtime").unwrap();
    let expected = [
        ".gitignore",
        "answer",
        "baseline.sh",
        "build/source.c",
        "dist/release/output",
        "fixtures/.hypothesis",
        "nested/.gitignore",
        "nested/keep.log",
    ];
    let diagnostic = backend
        .diagnostic_diff(request.clone())
        .await
        .unwrap()
        .content;
    assert!(diagnostic.contains(".hypothesis/cache.gz") && !diagnostic.contains("nested/.git\n"));
    backend.set_workspace_limits(orchestration_workspace_pack::limits::WorkspaceLimits {
        diff_max_files: Some(expected.len()),
        diff_max_bytes: Some(64),
        ..Default::default()
    });
    let patch = backend.diff(request.clone()).await.unwrap().content;
    for path in [
        "build/source.c",
        "build/deleted.c",
        ".gitignore",
        "answer",
        "nested/keep.log",
        "dist/release/output",
        "fixtures/.hypothesis",
    ] {
        assert!(
            patch.contains(&format!("diff --git a/{path} b/{path}\n")),
            "{patch}"
        );
    }
    let snapshot = backend
        .snapshot(SnapshotRequest {
            context: diff_mutation(&request.context, "save"),
            branch_id: request.branch_id.clone(),
        })
        .await
        .unwrap();
    request.branch_id = backend
        .fork(ForkRequest {
            context: diff_mutation(&request.context, "restore"),
            parent_state_id: snapshot.state_id,
            network_policy: NetworkPolicy::AllowInternet,
            inherit_history: false,
            environment_restore: Default::default(),
        })
        .await
        .unwrap()
        .branch_id;
    assert_eq!(backend.diff(request.clone()).await.unwrap().content, patch);
    let listing = backend
        .inspect(InspectRequest {
            context: request.context.clone(),
            branch_id: request.branch_id.clone(),
            view: InspectView::ProductFiles,
        })
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&listing.content).unwrap(),
        expected
    );
    backend
        .export_workspace(ExportWorkspaceRequest {
            context: diff_mutation(&request.context, "archive"),
            source: WorkspaceRef::Branch(request.branch_id),
            run_directory: root.0.to_str().unwrap().into(),
            path: "product.tar".into(),
            max_bytes: None,
        })
        .await
        .unwrap();
    let output = Command::new("tar")
        .arg("-tf")
        .arg(root.0.join("product.tar"))
        .output()
        .unwrap();
    assert!(output.status.success());
    let members = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        members
            .lines()
            .filter(|p| !p.ends_with('/'))
            .collect::<Vec<_>>(),
        expected
    );
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn binary_workspace_patch_round_trips_without_checkout_metadata() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::os::unix::{
        ffi::OsStrExt,
        fs::{symlink, PermissionsExt},
    };

    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC").unwrap();
    let gzip = STANDARD
        .decode("H4sIAAAAAAACA0ssSs7ILEvlAgChJbvLCAAAAA==")
        .unwrap();
    for entry in [
        DiffRoot::Prepared("sha1"),
        DiffRoot::Prepared("sha256"),
        DiffRoot::Registered("sha256"),
    ] {
        let root = TestDirectory::new();
        let (backend, provider, request) = diff_fixture_with(
            &root.0,
            Arc::new(TestAgent::default()),
            false,
            entry,
            serde_json::json!({}),
            vec![],
            |source| {
                fs::write(source.join("old.gz"), &gzip).unwrap();
                fs::write(source.join("data"), b"before\0").unwrap();
                fs::write(source.join("link"), b"\xff").unwrap();
            },
        )
        .await;
        let instance = provider
            .list_instances()
            .await
            .unwrap()
            .into_iter()
            .find(|i| i.metadata["request_id"] == format!("load:{}", request.branch_id))
            .unwrap();
        let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
        assert!(!workspace.join(".git").exists());
        fs::remove_file(workspace.join("old.gz")).unwrap();
        fs::write(workspace.join("image 1.png"), &png).unwrap();
        fs::write(workspace.join("data"), format!("{}\0", "a".repeat(9000))).unwrap();
        fs::set_permissions(workspace.join("data"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::remove_file(workspace.join("link")).unwrap();
        symlink(
            std::ffi::OsStr::from_bytes(b"target-\xfe"),
            workspace.join("link"),
        )
        .unwrap();
        fs::write(workspace.join("baseline.sh"), "#!/bin/sh\necho ready\n").unwrap();
        fs::write(workspace.join(".gitattributes"), "* diff filter=custom\n").unwrap();
        fs::create_dir(workspace.join(".hypothesis")).unwrap();
        fs::write(workspace.join(".hypothesis/cache.gz"), &gzip).unwrap();

        let patch = backend.diff(request).await.unwrap().content;
        assert_eq!(patch.matches("GIT binary patch\n").count(), 5);
        assert!(!patch.contains(".hypothesis") && !patch.contains("Binary files "));
        assert!(patch.contains("+echo ready\n"));
        let source = root.0.join("source");
        fs::write(root.0.join("patch"), patch).unwrap();
        git(&source, &["apply", "--", "../patch"]);
        for name in ["image 1.png", "data", "baseline.sh", ".gitattributes"] {
            assert_eq!(
                fs::read(source.join(name)).unwrap(),
                fs::read(workspace.join(name)).unwrap()
            );
        }
        assert!(!source.join("old.gz").exists());
        assert_ne!(
            fs::metadata(source.join("data"))
                .unwrap()
                .permissions()
                .mode()
                & 0o111,
            0
        );
        assert_eq!(
            fs::read_link(source.join("link")).unwrap(),
            fs::read_link(workspace.join("link")).unwrap()
        );
        git(&source, &["apply", "--reverse", "--", "../patch"]);
        assert_eq!(fs::read(source.join("old.gz")).unwrap(), gzip);
        assert_eq!(fs::read(source.join("data")).unwrap(), b"before\0");
        assert_eq!(fs::read(source.join("link")).unwrap(), b"\xff");
        backend.cleanup().await.unwrap();
    }
}

#[tokio::test]
async fn binary_diff_checks_both_images_before_disclosure() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    backend
        .set_binary_sensitive_check(|text| text.contains("private") || text.contains("#!/bin/sh"))
        .unwrap();
    for (path, bytes) in [("new", &b"\xffprivate"[..]), ("baseline.sh", b"new\0")] {
        fs::write(workspace.join(path), bytes).unwrap();
        let error = backend.diff(request.clone()).await.unwrap_err().to_string();
        assert!(error.contains("sensitive") && !error.contains("private"));
        fs::remove_file(workspace.join(path)).unwrap();
    }
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn binary_type_changes_reject_sensitive_text_on_either_side() {
    use std::os::unix::{ffi::OsStrExt, fs::symlink};

    let root = TestDirectory::new();
    let (backend, provider, request) = diff_fixture_with(
        &root.0,
        Arc::new(TestAgent::default()),
        false,
        DiffRoot::Prepared("sha1"),
        serde_json::json!({}),
        vec![],
        |source| {
            symlink(
                std::ffi::OsStr::from_bytes(b"old-\xff"),
                source.join("link"),
            )
            .unwrap()
        },
    )
    .await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    backend
        .set_binary_sensitive_check(|text| text.contains("#!/bin/sh"))
        .unwrap();
    let file = workspace.join("baseline.sh");
    let link = workspace.join("link");
    fs::remove_file(&file).unwrap();
    symlink(std::ffi::OsStr::from_bytes(b"new-\xfe"), &file).unwrap();
    let rejected = || async {
        let message = backend.diff(request.clone()).await.unwrap_err().to_string();
        assert!(message.contains("sensitive") && !message.contains("#!/bin/sh"));
    };
    rejected().await;
    fs::remove_file(&file).unwrap();
    fs::write(&file, "#!/bin/sh\n").unwrap();
    fs::remove_file(&link).unwrap();
    fs::write(link, "#!/bin/sh\n").unwrap();
    rejected().await;
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn workspace_patch_round_trips_symlinks_and_type_changes() {
    use std::os::unix::fs::symlink;

    let root = TestDirectory::new();
    let targets = ["baseline.sh", "dir", "missing"];
    let (backend, provider, request) = diff_fixture_with(
        &root.0,
        Arc::new(TestAgent::default()),
        false,
        DiffRoot::Prepared("sha1"),
        serde_json::json!({}),
        vec![],
        |source| {
            fs::create_dir(source.join("dir")).unwrap();
            fs::write(source.join("dir/file"), "inside").unwrap();
            for (i, target) in targets.iter().enumerate() {
                for action in ["keep", "delete", "modify"] {
                    symlink(target, source.join(format!("{action}-{i}"))).unwrap();
                }
            }
            fs::write(source.join("to link"), "baseline.sh").unwrap();
            symlink("dir", source.join("to-file")).unwrap();
        },
    )
    .await;
    assert!(backend
        .diff(request.clone())
        .await
        .unwrap()
        .content
        .is_empty());
    let instance = provider
        .list_instances()
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.metadata["request_id"] == format!("load:{}", request.branch_id))
        .unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    for (i, target) in targets.iter().enumerate() {
        fs::remove_file(workspace.join(format!("delete-{i}"))).unwrap();
        fs::remove_file(workspace.join(format!("modify-{i}"))).unwrap();
        symlink(targets[(i + 1) % 3], workspace.join(format!("modify-{i}"))).unwrap();
        symlink(target, workspace.join(format!("add-{i}"))).unwrap();
    }
    fs::remove_file(workspace.join("to link")).unwrap();
    symlink("baseline.sh", workspace.join("to link")).unwrap();
    fs::remove_file(workspace.join("to-file")).unwrap();
    fs::write(workspace.join("to-file"), "dir").unwrap();
    fs::write(root.0.join("outside"), "private contents").unwrap();
    symlink(root.0.join("outside"), workspace.join("external")).unwrap();

    let patch = backend.diff(request).await.unwrap().content;
    assert!(!patch.contains("private contents"));
    assert!(!patch.contains("keep-"));
    let source = root.0.join("source");
    fs::write(root.0.join("patch"), patch).unwrap();
    git(&source, &["apply", "--check", "--", "../patch"]);
    git(&source, &["apply", "--", "../patch"]);
    for (i, _) in targets.iter().enumerate() {
        assert!(source
            .join(format!("delete-{i}"))
            .symlink_metadata()
            .is_err());
        for name in [format!("modify-{i}"), format!("add-{i}")] {
            assert_eq!(
                fs::read_link(source.join(&name)).unwrap(),
                fs::read_link(workspace.join(name)).unwrap()
            );
        }
    }
    assert_eq!(
        fs::read_link(source.join("external")).unwrap(),
        root.0.join("outside")
    );
    assert_eq!(
        fs::read_link(source.join("to link")).unwrap(),
        Path::new("baseline.sh")
    );
    assert!(source.join("to-file").symlink_metadata().unwrap().is_file());
    assert_eq!(fs::read(source.join("to-file")).unwrap(), b"dir");
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn diff_reports_the_helper_error_without_private_data() {
    use std::os::unix::ffi::OsStrExt;

    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::write(
        workspace.join(std::ffi::OsStr::from_bytes(b"secret-\xff")),
        "",
    )
    .unwrap();
    let message = backend.diff(request).await.unwrap_err().to_string();
    assert!(message.contains("UnicodeEncodeError"), "{message}");
    assert!(!message.contains("secret") && !message.contains("Traceback"));
    backend.cleanup().await.unwrap();
}

#[test]
fn workspace_diff_reader_rejects_invalid_paths_and_symlink_parents() {
    use std::os::unix::fs::symlink;

    let root = TestDirectory::new();
    let workspace = root.0.join("workspace");
    fs::create_dir_all(workspace.join("nested")).unwrap();
    fs::write(root.0.join("outside"), "outside").unwrap();
    fs::write(workspace.join("nested/file"), "inside").unwrap();
    symlink("..", workspace.join("directory-link")).unwrap();

    for (path, lexical_error) in [
        ("../outside", true),
        ("nested//file", true),
        ("directory-link/outside", false),
    ] {
        let output = Command::new("python3")
            .current_dir(&workspace)
            .args([
                "-c",
                include_str!("../src/workspace_diff.py"),
                "read",
                "64",
                path,
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "read accepted {path:?}");
        assert!(output.stdout.is_empty());
        if lexical_error {
            assert!(String::from_utf8_lossy(&output.stderr)
                .contains("diff requires workspace-relative paths"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_rejects_open_host_for_container_task() {
    use orchestration_contract::run::{BackendKind, RunErrorCode, StartRequest};
    use orchestration_run_manager::{config::BackendRegistration, RunManager};
    use serde_json::json;

    let root = TestDirectory::new();
    let source = root.0.join("source");
    let state = root.0.join("state");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&state).unwrap();
    git(&source, &["init", "-q"]);
    let context = CallContext {
        plugin_id: "mcts".into(),
        run_id: "admission".into(),
        timeout_ms: Some(1000),
    };
    let (backend, provider) = assemble(
        &state,
        source,
        "https://example.invalid/fixture.git",
        NetworkPolicy::AllowInternet,
        context,
        Arc::new(TestAgent::default()),
        false,
    );
    let manager = RunManager::open(
        root.0.join("runs"),
        vec![BackendRegistration {
            kind: BackendKind::Worktree,
            capabilities: backend.capabilities(),
        }],
    )
    .unwrap();
    let request: StartRequest = serde_json::from_value(json!({
        "start_key":"admission", "goal":"work on task", "content":"",
        "code_source":{"kind":"task","task":"generic","reference":"fixture"},
        "config":{
            "network_policy":"allow_internet",
            "backend":{"selection":"explicit","backend":"worktree"},
            "requirements":{
                "capabilities":["prepare_root","fork"], "isolation":"container",
                "joint_snapshots":true,"independent_branches":true,"can_reset_history":true
            },
            "algorithm":{"namespace":"mcts","version":"1","schema":"urn:xgovernor:mcts:run-config:1","parameters":{}}
        },
        "approval":{}
    })).unwrap();
    assert_eq!(
        manager.start_run(request).unwrap_err().code(),
        RunErrorCode::CapabilityMismatch
    );
    assert!(provider.list_instances().await.unwrap().is_empty());
}

#[path = "workspace_package/transport.rs"]
mod workspace_package_transport;

async fn candidate_with_dependencies(root: &Path) -> (OwnBackend, DiffRequest, Snapshot) {
    let (backend, provider, request) = diff_fixture_with(
        root,
        Arc::new(TestAgent::default()),
        false,
        DiffRoot::Prepared("sha1"),
        serde_json::json!({}),
        vec!["node_modules".into()],
        |source| {
            fs::write(source.join(".gitignore"), "/node_modules/\n").unwrap();
            fs::create_dir(source.join("node_modules")).unwrap();
            fs::write(source.join("node_modules/check"), "original").unwrap();
            fs::write(source.join("node_modules/other"), "dependency").unwrap();
        },
    )
    .await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::write(workspace.join("node_modules/check"), "tampered").unwrap();
    fs::write(workspace.join("baseline.sh"), "solution\n").unwrap();
    let snapshot = backend
        .snapshot(SnapshotRequest {
            context: diff_mutation(&request.context, "save"),
            branch_id: request.branch_id.clone(),
        })
        .await
        .unwrap();
    (backend, request, snapshot)
}

#[tokio::test]
async fn scoring_forks_get_independent_clean_dependencies() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let root = TestDirectory::new();
    let (backend, request, snapshot) = candidate_with_dependencies(&root.0).await;
    for (key, mode, expected) in [
        ("score", EnvironmentRestore::Baseline, "original"),
        ("retest", EnvironmentRestore::Baseline, "original"),
        ("resume", EnvironmentRestore::Full, "tampered"),
    ] {
        let branch = backend
            .fork(ForkRequest {
                context: diff_mutation(&request.context, key),
                parent_state_id: snapshot.state_id.clone(),
                network_policy: NetworkPolicy::AllowInternet,
                inherit_history: false,
                environment_restore: mode,
            })
            .await
            .unwrap();
        for (path, text) in [
            ("node_modules/check", expected),
            ("baseline.sh", "solution\n"),
        ] {
            let file = backend
                .file_read(FileReadRequest {
                    context: request.context.clone(),
                    branch_id: branch.branch_id.clone(),
                    path: path.into(),
                })
                .await
                .unwrap();
            assert_eq!(file.content_base64, STANDARD.encode(text));
        }
        if key == "score" {
            backend
                .file_write(FileWriteRequest {
                    context: diff_mutation(&request.context, "write"),
                    branch_id: branch.branch_id,
                    path: "node_modules/check".into(),
                    content_base64: STANDARD.encode("scorer"),
                })
                .await
                .unwrap();
        }
    }
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn product_diff_and_snapshot_archive_do_not_require_dependency_payloads() {
    let root = TestDirectory::new();
    let (backend, request, snapshot) = candidate_with_dependencies(&root.0).await;
    // Either a full or baseline restore would have to copy this unchanged file.
    fs::remove_file(
        root.0
            .join("state/worktree/environment/baseline/node_modules/other"),
    )
    .unwrap();
    let patch = backend.diff(request.clone()).await.unwrap().content;
    assert!(
        patch.contains("+solution") && !patch.contains("node_modules"),
        "{patch}"
    );
    let listing = backend
        .inspect(InspectRequest {
            context: request.context.clone(),
            branch_id: request.branch_id,
            view: InspectView::ProductFiles,
        })
        .await
        .unwrap();
    assert!(listing.content.contains("baseline.sh") && !listing.content.contains("node_modules"));
    backend
        .export_workspace(ExportWorkspaceRequest {
            context: diff_mutation(&request.context, "archive"),
            source: WorkspaceRef::Snapshot(snapshot.state_id),
            run_directory: root.0.to_str().unwrap().into(),
            path: "workspace.tar".into(),
            max_bytes: None,
        })
        .await
        .unwrap();
    let output = Command::new("tar")
        .arg("-tf")
        .arg(root.0.join("workspace.tar"))
        .output()
        .unwrap();
    assert!(output.status.success());
    let members = String::from_utf8(output.stdout).unwrap();
    assert!(members.contains("baseline.sh") && !members.contains("node_modules"));
    backend.cleanup().await.unwrap();
}
