use super::*;
use platform_agent_support::process_group::process_group_exists;
use platform_contracts_operation::{
    capability::{exec::*, filesystem::*, path::ResolvePathRequest, *},
    *,
};
use platform_execution::{cancel_turn, verify_restore_request};
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use RuntimeToolActivityPhase::{Begin, End};

const WAIT: Duration = Duration::from_secs(5);
const GRACE: Duration = Duration::from_millis(500);

struct Agent(&'static str);

#[async_trait]
impl AcpAgent for Agent {
    fn kind(&self) -> &str {
        "fixture"
    }
    fn model_error(data: &Value) -> ModelError<'_> {
        ModelError {
            status: data["status"].as_u64(),
            request: data["requestId"].as_str(),
            ..Default::default()
        }
    }
    fn state_transfer(&self) -> Option<AcpStateTransfer> {
        (self.0 != "unsupported").then_some(AcpStateTransfer::Standalone)
    }
    async fn prepare(&self, _: &Path, _: &str, _: &str) -> Result<AcpCommand, RuntimeError> {
        let scenario = self.0;
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/agent.py");
        Ok(Box::new(move || {
            let mut command = Command::new("python3");
            command.arg(&script).arg(scenario);
            command
        }))
    }
}

struct Backend {
    root: BackendPath,
    reject_block: bool,
    started: CancellationToken,
    stopped: CancellationToken,
    exit: CancellationToken,
}

impl Backend {
    fn new(reject_block: bool) -> Self {
        Self {
            root: BackendPath("/".into()),
            reject_block,
            started: CancellationToken::new(),
            stopped: CancellationToken::new(),
            exit: CancellationToken::new(),
        }
    }
}

#[async_trait]
impl OperationBackend for Backend {
    fn backend_id(&self) -> &str {
        "test"
    }
    fn paths(&self) -> &dyn OperationPathResolver {
        self
    }
    fn files(&self) -> &dyn OperationFileSystem {
        self
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        unreachable!()
    }
    fn search(&self) -> &dyn OperationSearch {
        unreachable!()
    }
    fn exec(&self) -> &dyn OperationExec {
        self
    }
    fn export(&self) -> &dyn OperationExport {
        unreachable!()
    }
    async fn shutdown(&self) -> Result<(), OperationError> {
        Ok(())
    }
}

#[async_trait]
impl OperationExecutionControl for Backend {
    async fn begin_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    fn block_turn(&self, _: &str) -> Result<(), OperationError> {
        if self.reject_block {
            return Err(OperationError::Transport {
                message: "block failed".into(),
            });
        }
        Ok(())
    }
    async fn cancel_turn(&self, id: &str) -> Result<(), OperationError> {
        self.stopped.cancel();
        OperationExecutionControl::block_turn(self, id)
    }
    async fn finish_turn(&self, id: &str) -> Result<(), OperationError> {
        OperationExecutionControl::block_turn(self, id)
    }
}

#[async_trait]
impl OperationExec for Backend {
    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        if let Some(BackendPath(path)) = request.cwd {
            match path.as_str() {
                "/outside" => return Err(OperationError::PermissionDenied { path }),
                "/missing" => return Err(OperationError::NotFound { path }),
                "/file" => return Err(OperationError::NotDirectory { path }),
                _ => {}
            }
        }
        self.started.cancel();
        let _ = platform_execution::COMMAND_PROGRESS
            .try_with(|report| report(platform_execution::CommandEvent::Started));
        if request.command == "compile" {
            for _ in 0..5 {
                tokio::select! {
                    _ = request.cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(300)) => {
                        let _ = platform_execution::COMMAND_PROGRESS.try_with(|report| {
                            report(platform_execution::CommandEvent::Output(1));
                        });
                    }
                }
            }
            if !request.cancel.is_cancelled() {
                return Ok(ExecResult {
                    stdout: b"built".to_vec(),
                    stderr: vec![],
                    exit_code: Some(0),
                    timed_out: false,
                });
            }
        }
        if request.command == "disconnect" {
            return Err(OperationError::Transport {
                message: "lost command receipt".into(),
            });
        }
        if matches!(request.command.as_str(), "exit143" | "timeout0") {
            let timed_out = request.command == "timeout0";
            return Ok(ExecResult {
                stdout: b"output".to_vec(),
                stderr: vec![],
                exit_code: Some(if timed_out { 0 } else { 143 }),
                timed_out,
            });
        }
        if request.command == "cancel_before_start" {
            request.cancel.cancelled().await;
        }
        if matches!(
            request.command.as_str(),
            "rejected" | "cancel_before_start" | "no_receipt"
        ) {
            return Err(OperationError::ExecutionInterrupted {
                message: "private diagnostics".into(),
                stdout: vec![],
                stderr: vec![],
                state: if request.command == "no_receipt" {
                    ExecutionState::RunningOrCompleted
                } else {
                    ExecutionState::NotStarted
                },
                exit_code: None,
                timed_out: None,
            });
        }
        let timed_out = matches!(request.command.as_str(), "timeout" | "unconfirmed_exit");
        if !timed_out {
            request.cancel.cancelled().await;
            self.stopped.cancel();
        }
        if request.command == "completed_before_stop" {
            platform_execution::COMMAND_PROGRESS.with(|report| {
                report(platform_execution::CommandEvent::Exited { stopped: false });
            });
            return Ok(ExecResult {
                stdout: b"done".to_vec(),
                stderr: vec![],
                exit_code: Some(0),
                timed_out: false,
            });
        }
        if request.command == "held" {
            self.exit.cancelled().await;
            return Ok(ExecResult {
                stdout: vec![],
                stderr: vec![],
                exit_code: Some(143),
                timed_out: false,
            });
        }
        Err(OperationError::ExecutionInterrupted {
            message: "stopped".into(),
            stdout: b"partial".to_vec(),
            stderr: vec![],
            state: if request.command == "unconfirmed_exit" {
                ExecutionState::RunningOrCompleted
            } else {
                ExecutionState::StopConfirmed
            },
            exit_code: (request.command != "lost_exit").then_some(if timed_out {
                143
            } else {
                137
            }),
            timed_out: Some(timed_out),
        })
    }
}

#[async_trait]
impl OperationPathResolver for Backend {
    fn workspace_root(&self) -> &BackendPath {
        &self.root
    }
    fn home_dir(&self) -> Option<&BackendPath> {
        None
    }
    async fn resolve_path(&self, _: ResolvePathRequest) -> Result<BackendPath, OperationError> {
        unreachable!()
    }
}

#[async_trait]
impl OperationFileSystem for Backend {
    async fn read_bytes(&self, request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        let text = match request.path.0.as_str() {
            "/outside" => {
                return Err(OperationError::PermissionDenied {
                    path: request.path.0,
                })
            }
            "/invalid" => {
                return Err(OperationError::InvalidPath {
                    message: "invalid".into(),
                })
            }
            "/offline" => {
                return Err(OperationError::Transport {
                    message: "offline".into(),
                })
            }
            "/started" => {
                self.started.cancelled().await;
                ""
            }
            "/large" => return Ok(vec![b'a'; 4 * 1024 * 1024]),
            "/lines" => "a\nb\n",
            "/bytes" => "你好",
            "/exact" => "你\r\n",
            _ => "first\n你好hidden\n",
        };
        Ok(text.as_bytes().to_vec())
    }
    async fn stat(&self, _: &BackendPath) -> Result<PathStat, OperationError> {
        unreachable!()
    }
    async fn write_bytes(
        &self,
        request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        if request.path.0 == "/invalid" {
            return Err(OperationError::InvalidPath {
                message: "too long".into(),
            });
        }
        if matches!(
            request.path.0.as_str(),
            "/lost_replace" | "/not_started" | "/running" | "/exited"
        ) {
            return Err(OperationError::ExecutionInterrupted {
                state: match request.path.0.as_str() {
                    "/not_started" => ExecutionState::NotStarted,
                    "/running" => ExecutionState::RunningOrCompleted,
                    _ => ExecutionState::StopConfirmed,
                },
                exit_code: (request.path.0 == "/exited").then_some(1),
                timed_out: None,
                message: "private-diagnostic".into(),
                stdout: vec![],
                stderr: vec![],
            });
        }
        if request.path.0 == "/offline" {
            return Err(OperationError::Transport {
                message: "private-diagnostic".into(),
            });
        }
        if request.path.0 == "/outside" {
            return Err(OperationError::PermissionDenied {
                path: request.path.0,
            });
        }
        self.started.cancel();
        std::future::pending().await
    }
    async fn create_dir_all(&self, _: &BackendPath) -> Result<(), OperationError> {
        unreachable!()
    }
    async fn temp_path(&self, _: TempPathRequest) -> Result<BackendPath, OperationError> {
        unreachable!()
    }
}

async fn start(scenario: &'static str, reject_block: bool) -> Arc<AcpRuntime<Agent>> {
    start_with_idle_limits(scenario, reject_block, None, None).await
}

async fn start_with_idle_limits(
    scenario: &'static str,
    reject_block: bool,
    model_idle_timeout_s: Option<u32>,
    tool_idle_timeout_s: Option<u32>,
) -> Arc<AcpRuntime<Agent>> {
    let limits = ToolLimits {
        tool_idle_timeout_s,
        model_idle_timeout_s,
        read_lines: Some(1),
        tool_output_bytes: (scenario != "blocked_during_write").then_some(5),
        terminal: TerminalLimits {
            timeout_ms: Some(2500),
            ..Default::default()
        },
    };
    let runtime = Arc::new(AcpRuntime::for_solver(Agent(scenario), Ok(limits), |s| s));
    let request = serde_json::from_value(json!({
        "runtime_id":"r", "conversation_id":"c", "sender_id":"u",
        "workspace":{"workspace_id":"w","root":"/","access":"read_only"}
    }))
    .unwrap();
    let context = RuntimeExecutionContext {
        network_policy: AgentNetworkPolicy::Offline,
        operation_backend: Arc::new(Backend::new(reject_block)),
    };
    runtime.start(request, context).await.unwrap();
    runtime
}

fn turn() -> RuntimeTurnRequest {
    serde_json::from_value(json!({"runtime_id":"r","turn_id":"t","text":"hello"})).unwrap()
}

async fn activity(events: &mut RuntimeEventReceiver) -> (String, RuntimeToolActivityPhase) {
    match timeout(WAIT, events.recv()).await.unwrap() {
        Some(RuntimeEvent::ToolActivity {
            activity_id, phase, ..
        }) => (activity_id, phase),
        other => panic!("expected tool activity, got {other:?}"),
    }
}

async fn terminal(mut events: RuntimeEventReceiver) -> RuntimeEvent {
    loop {
        let event = timeout(WAIT, events.recv()).await.unwrap().unwrap();
        assert!(!matches!(event, RuntimeEvent::ToolActivity { .. }));
        if event.is_terminal() {
            assert!(events.recv().await.is_none());
            return event;
        }
    }
}

#[tokio::test]
async fn model_only_limit_excludes_terminal_execution_with_interleaved_thought() {
    let runtime = start_with_idle_limits("idle_model_terminal", false, Some(1), None).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            ..
        }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn idle_command_stops_locally_and_missing_receipts_retire_the_turn() {
    for (scenario, expected) in [
        ("idle_terminal", None),
        ("idle_race", None),
        ("idle_missing", Some(TOOL_IDLE_TIMEOUT)),
        ("idle_tool", Some(TOOL_IDLE_TIMEOUT)),
        ("idle_model", Some(MODEL_IDLE_TIMEOUT)),
    ] {
        let model = scenario == "idle_model";
        let runtime =
            start_with_idle_limits(scenario, false, model.then_some(1), (!model).then_some(1))
                .await;
        let mut events = runtime.submit_turn(turn()).await.unwrap();
        let mut receipt = None;
        loop {
            match timeout(WAIT, events.recv()).await.unwrap().unwrap() {
                RuntimeEvent::Progress { progress } => {
                    if progress.idle_timeout_s.is_some() {
                        assert_eq!(progress.idle_timeout_s, Some(1));
                        receipt = progress.stop_confirmed;
                    }
                }
                RuntimeEvent::Failed { error, .. } => {
                    assert_eq!(Some(error.code.as_str()), expected, "{scenario}: {error:?}");
                    assert!(runtime.submit_turn(turn()).await.is_err());
                    break;
                }
                RuntimeEvent::Completed { .. } => {
                    assert_eq!(expected, None);
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(
            receipt,
            match scenario {
                "idle_missing" => Some(false),
                "idle_terminal" => Some(true),
                _ => expected.map(|_| true),
            }
        );
        if scenario == "idle_terminal" {
            let mut next = turn();
            next.turn_id = "next".into();
            let events = runtime.submit_turn(next).await.unwrap();
            assert!(matches!(
                terminal(events).await,
                RuntimeEvent::Completed { .. }
            ));
        }
        runtime.stop("r").await.unwrap();
    }
}

#[tokio::test]
async fn path_errors_reach_the_agent_without_masking_backend_failures() {
    let runtime = start("path_errors", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed { .. }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn full_reads_preserve_bytes_or_fail_at_either_limit() {
    let runtime = start("full_reads", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed { .. }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn streamed_reply_completes_as_one_timed_step() {
    let runtime = start("streamed_reply", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    let trace = terminal(events).await.take_trace().unwrap();
    assert_eq!(trace.coverage, RuntimeTraceCoverage::Complete);
    assert_eq!(trace.steps.len(), 1);
    assert_eq!(trace.steps[0].text_excerpt.as_deref(), Some("hello world"));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn a_tool_result_without_a_start_keeps_the_trace_partial() {
    let runtime = start("orphan_result", false).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    let mut event = loop {
        let event = timeout(WAIT, events.recv()).await.unwrap().unwrap();
        if event.is_terminal() {
            break event;
        }
    };
    let trace = event.take_trace().unwrap();
    assert_eq!(trace.coverage, RuntimeTraceCoverage::Partial);
    assert_eq!(trace.steps[0].kind, RuntimeStepKind::Tool);
    assert_eq!(trace.steps[0].duration_ms, None);
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn losing_the_agent_with_an_outstanding_write_is_unknown() {
    let runtime = start("lost_write", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(
        matches!(terminal(events).await, RuntimeEvent::Failed { error, .. }
        if error.code == "operation_result_unknown")
    );
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn terminal_timeout_survives_acp_schema_decoding() {
    let output = TerminalLimits::default()
        .execute(
            &Backend::new(false),
            ExecRequest {
                command: "timeout0".into(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    let wait: WaitForTerminalExitResponse =
        serde_json::from_value(output["exitStatus"].clone()).unwrap();
    let output: TerminalOutputResponse = serde_json::from_value(output).unwrap();
    let status = output.exit_status.unwrap();
    assert_eq!(wait.exit_status.exit_code, Some(0));
    assert_eq!(wait.meta, status.meta);
    let meta = wait.meta.unwrap();
    let terminal = &meta["org.openeuler.xgovernor/terminal"];
    assert_eq!(terminal["timedOut"], true);
    assert!(terminal["timeoutMs"].is_null());
}

#[tokio::test]
async fn terminal_stops_and_timeouts_leave_other_tools_available() {
    let runtime = start("terminal_stops", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            ..
        }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn cancelled_turn_can_clean_up_only_its_registered_terminals() {
    let runtime = start("cleanup", false).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    cancel_turn(runtime.as_ref(), "r", Some("t")).await.unwrap();
    assert_eq!(activity(&mut events).await.1, End);
    assert!(matches!(
        terminal(events).await,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Cancelled,
            trace: Some(RuntimeTurnTrace {
                coverage: RuntimeTraceCoverage::Partial,
                ..
            }),
            ..
        }
    ));
    assert!(runtime.check_alive("r").await.unwrap());
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn unconfirmed_operations_interrupt_without_an_agent_reply() {
    for scenario in [
        "disconnect",
        "no_receipt",
        "unconfirmed_exit",
        "lost_write_transport",
        "lost_replace",
        "running",
    ] {
        let runtime = start(scenario, false).await;
        let events = runtime.submit_turn(turn()).await.unwrap();
        assert!(
            matches!(terminal(events).await, RuntimeEvent::Failed { error, .. }
            if error.code == OPERATION_RESULT_UNKNOWN && !error.message.contains("private-diagnostic"))
        );
        assert!(!runtime.check_alive("r").await.unwrap());
        assert!(runtime.submit_turn(turn()).await.is_err());
        runtime.stop("r").await.unwrap();
    }
}

#[tokio::test]
async fn disconnect_keeps_first_cause_but_cannot_confirm_a_missing_terminal_exit() {
    let runtime = start("disconnect_with_terminal", false).await;
    let events = runtime.submit_turn(turn()).await.unwrap();
    let RuntimeEvent::Failed { error, .. } = terminal(events).await else {
        panic!()
    };
    assert_eq!(error.details["operation"], "session/prompt");
    assert_eq!(error.details["cleanup_confirmed"], true);
    assert_eq!(error.details["turn_cleanup_confirmed"], true);
    assert_eq!(error.details["has_unknown_outcome"], true);
    assert_eq!(error.code, OPERATION_RESULT_UNKNOWN);
    assert!(matches!(runtime.submit_turn(turn()).await,
        Err(RuntimeError::InvalidRequest { code, .. }) if code == OPERATION_RESULT_UNKNOWN));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn cleanup_failure_retains_sanitized_model_or_terminal_rejection() {
    for scenario in [
        "model_failure",
        "buffered_model_failure",
        "rejected_then_lost_release",
    ] {
        let runtime = start(scenario, scenario == "model_failure").await;
        let events = runtime.submit_turn(turn()).await.unwrap();
        let RuntimeEvent::Failed { error, .. } = terminal(events).await else {
            panic!()
        };
        assert_eq!(error.code, OPERATION_RESULT_UNKNOWN);
        assert!(!error.details.to_string().contains("private-diagnostic"));
        let primary = &error.details["primary_failure"];
        if scenario.ends_with("model_failure") {
            assert_eq!(primary["operation"], "session/prompt");
            assert_eq!(primary["code"], "llm_gateway");
            assert_eq!(primary["details"]["http_status"], 503);
            assert!(primary["details"]["request_id"].is_null());
            if scenario == "model_failure" {
                assert_eq!(error.details["turn_cleanup_confirmed"], false);
            } else {
                assert_eq!(error.details["operation"], "terminal/release");
                assert_eq!(error.details["cleanup_confirmed"], false);
                assert_eq!(primary["details"]["request_retryable"], true);
            }
        } else {
            assert_eq!(primary["code"], "not_started");
            assert_eq!(error.details["operation"], "terminal/release");
            assert_eq!(error.details["cleanup_confirmed"], false);
        }
        assert!(!runtime.check_alive("r").await.unwrap());
        runtime.stop("r").await.unwrap();
    }
}

#[tokio::test]
async fn bridge_failure_ends_prompt_and_blocks_reuse_with_the_first_cause() {
    for (scenario, settled, reject_cleanup) in [
        ("blocked_write", false, false),
        ("blocked_during_write", false, false),
        ("blocked_late_reply", false, false),
        ("blocked_settled", true, false),
        ("blocked_settled", true, true),
    ] {
        let runtime = start(scenario, reject_cleanup).await;
        let events = runtime.submit_turn(turn()).await.unwrap();
        let RuntimeEvent::Failed { error, .. } = terminal(events).await else {
            panic!()
        };
        let operation = if settled {
            "terminal/kill"
        } else {
            "fs/write_text_file"
        };
        assert_eq!(
            error.code,
            if settled && !reject_cleanup {
                EXECUTION_ENVIRONMENT_UNUSABLE
            } else {
                OPERATION_RESULT_UNKNOWN
            }
        );
        assert_eq!(error.details["operation"], operation);
        assert_eq!(error.details["stop_confirmed"], settled);
        assert_eq!(error.details["cleanup_confirmed"], settled);
        assert!(error.message.contains(operation));
        assert!(!error.message.contains("private-diagnostic"));
        assert!(runtime.export_state("r").await.is_err());
        assert!(matches!(runtime.submit_turn(turn()).await,
            Err(RuntimeError::InvalidRequest { code, message }) if code == error.code && message == error.message));
        runtime.stop("r").await.unwrap();
    }
}

#[tokio::test]
async fn creation_waits_for_registration_and_release_waits_for_exit() {
    let backend = Arc::new(Backend::new(false));
    let active = Arc::new(ActiveTurn {
        progress: Arc::new(Progress::new(
            ToolLimits::default(),
            mpsc::unbounded_channel().0,
        )),
        grace: GRACE,
        session: SessionId::new("s"),
        id: "t".into(),
        policy: ToolPolicyContext::from_turn(&turn()).unwrap(),
        cancel: CancellationToken::new(),
        terminals: Mutex::default(),
    });
    let ops = AcpOperations {
        limits: ToolLimits::default(),
        backend: backend.clone(),
        permissions: Arc::default(),
    };
    *ops.permissions.turn.lock().unwrap() = Some(active.clone());
    let create = || {
        crate::operate(
            &ops,
            "terminal/create",
            json!({"sessionId":"s","command":"held"}),
        )
    };
    let guard = active.terminals.lock().await;
    tokio::select! {
        biased;
        _ = create() => panic!("created without registration"),
        _ = tokio::task::yield_now() => {}
    }
    tokio::task::yield_now().await;
    assert!(!backend.started.is_cancelled());
    drop(guard);

    let created = create().await.unwrap();
    timeout(WAIT, backend.started.cancelled()).await.unwrap();
    let params = json!({"sessionId":"s","terminalId":created["terminalId"]});
    ops.permissions
        .environment
        .fail(Cause::unknown("fs/write_text_file", "receipt"));
    assert!(create().await.is_err());
    assert!(crate::operate(
        &ops,
        "fs/write_text_file",
        json!({"sessionId":"s","path":"/out","content":"data"})
    )
    .await
    .is_err());
    let read = crate::operate(
        &ops,
        "fs/read_text_file",
        json!({"sessionId":"s","path":"/exact"}),
    )
    .await
    .unwrap();
    assert_eq!(read["content"], "你\r\n");
    let release = crate::operate(&ops, "terminal/release", params.clone());
    tokio::pin!(release);
    tokio::select! {
        biased;
        _ = &mut release => panic!("released before exit"),
        result = timeout(WAIT, backend.stopped.cancelled()) => result.unwrap(),
    }
    let output = || crate::operate(&ops, "terminal/output", params.clone());
    assert!(timeout(WAIT, output()).await.unwrap().is_ok());
    backend.exit.cancel();
    timeout(WAIT, release).await.unwrap().unwrap();
    assert!(output().await.is_err());
}

#[tokio::test]
async fn ignored_cancellation_kills_group_and_terminates_turn() {
    let runtime = start("ignore_cancel", false).await;
    let session = runtime.session("r").await.unwrap();
    session.idle().await.unwrap().cancel_grace = GRACE;
    let group = session.process.pgid;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    let started = Instant::now();
    cancel_turn(runtime.as_ref(), "r", Some("t")).await.unwrap();
    assert_eq!(activity(&mut events).await.1, End);
    assert!(
        matches!(terminal(events).await, RuntimeEvent::Failed { error, .. } if error.code == "operation_result_unknown")
    );
    assert!(started.elapsed() >= GRACE);
    assert!(!process_group_exists(group));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn stop_reaps_busy_group_even_when_block_fails() {
    let runtime = start("ignore_cancel", true).await;
    let group = runtime.session("r").await.unwrap().process.pgid;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert_eq!(activity(&mut events).await.1, Begin);
    let result = timeout(WAIT, runtime.stop("r")).await.unwrap();
    assert!(
        matches!(result, Err(RuntimeError::WorkerUnavailable { message, .. }) if message.contains("block failed"))
    );
    assert!(!process_group_exists(group));
    let stopped = runtime.check_alive("r").await;
    assert!(matches!(stopped, Err(RuntimeError::NotFound { .. })));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stop_retries_until_the_whole_group_is_gone() {
    let runtime = start("idle", false).await;
    let group = runtime.session("r").await.unwrap().process.pgid;
    // Hold a killed group member unreaped past the first cleanup deadline.
    let mut member = Command::new("sleep");
    member.arg("60").process_group(group).kill_on_drop(true);
    let mut child = member.spawn().unwrap();
    for _ in 0..2 {
        let result = timeout(WAIT, runtime.stop("r")).await.unwrap();
        assert!(matches!(
            result,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        assert!(process_group_exists(group));
        assert!(matches!(
            runtime.check_alive("r").await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
        assert!(matches!(
            runtime.submit_turn(turn()).await,
            Err(RuntimeError::WorkerUnavailable { .. })
        ));
    }
    timeout(WAIT, child.wait()).await.unwrap().unwrap();
    runtime.stop("r").await.unwrap();
    assert!(!process_group_exists(group));
    assert!(matches!(
        runtime.stop("r").await,
        Err(RuntimeError::NotFound { .. })
    ));
}

#[tokio::test]
async fn lost_prompt_reply_fails_once_after_partial_output() {
    let runtime = start("exit_during_prompt", false).await;
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    assert!(matches!(timeout(WAIT, events.recv()).await.unwrap(),
        Some(RuntimeEvent::OutputDelta { delta, .. }) if delta == "partial"));
    assert!(matches!(terminal(events).await,
        RuntimeEvent::Failed { error, .. } if error.code == EXECUTION_ENVIRONMENT_UNUSABLE
            && error.details["usage_complete"] == false));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn idle_exit_is_observed() {
    let runtime = start("exit", false).await;
    timeout(WAIT, async {
        while runtime.check_alive("r").await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn burst_preserves_activity_order_and_services_limited_reads() {
    let runtime = start("burst", false).await;
    let session = runtime.session("r").await.unwrap();
    let mut events = runtime.submit_turn(turn()).await.unwrap();
    // Withhold all consumption until the Agent has received both file responses.
    drop(timeout(WAIT, session.client.lock()).await.unwrap());
    for i in 0..128 {
        for expected in [Begin, End] {
            assert_eq!(activity(&mut events).await, (i.to_string(), expected));
        }
    }
    let last = terminal(events).await;
    assert!(matches!(
        last,
        RuntimeEvent::Completed {
            trace: Some(RuntimeTurnTrace {
                coverage: RuntimeTraceCoverage::Partial,
                ..
            }),
            ..
        }
    ));
    runtime.stop("r").await.unwrap();
}

#[tokio::test]
async fn restore_preflight_rejects_before_start() {
    let runtime = AcpRuntime::new(Agent("restore"));
    let binding = DeploymentBinding::default();
    let verify = async |agent: &AcpRuntime<Agent>, state: &RuntimeStateSnapshot| {
        verify_restore_request(agent, "r", Some(state), &binding).await
    };
    for (kind, version, data) in [
        ("other", 1, json!("x")),
        ("fixture", 2, json!("x")),
        ("fixture", 1, json!({})),
        ("fixture", 1, Value::Null),
    ] {
        let state = RuntimeStateSnapshot::try_new(kind, version, &data).unwrap();
        assert!(matches!(
            verify(&runtime, &state).await,
            Err(RuntimeError::StateCorrupt { .. })
        ));
    }
    let state = RuntimeStateSnapshot::try_new("fixture", 1, &"native").unwrap();
    verify(&runtime, &state).await.unwrap();
    let other = AcpRuntime::new(Agent("unsupported"));
    let result = verify(&other, &state).await;
    assert!(matches!(
        result,
        Err(RuntimeError::UnsupportedCapability { .. })
    ));
}

#[tokio::test]
async fn standalone_deadline_reaps_descendants_holding_pipes() {
    let pid = tempfile::NamedTempFile::new().unwrap();
    let mut command = Command::new("sh");
    command
        .args(["-c", r#"echo $$ > "$1"; sleep 60 & wait"#, "transfer"])
        .arg(pid.path());
    let result = run_standalone(&mut command, None, Instant::now() + Duration::from_secs(1)).await;
    assert!(matches!(result, Err(RuntimeError::DeadlineExceeded { .. })));
    let group = std::fs::read_to_string(pid.path()).unwrap();
    assert!(!process_group_exists(group.trim().parse().unwrap()));
}
