use super::*;
use crate::{Operation, Operations};
use platform_agent_support::{tool_output, with_operation_context};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    BackendPath, ExecutionState, OperationBackend, OperationContext, OperationError,
};
use serde_json::json;
use tokio::{sync::watch, task::JoinHandle};

#[derive(Clone, Copy, Default)]
pub struct ToolLimits {
    pub terminal: TerminalLimits,
    pub tool_idle_timeout_s: Option<u32>,
    pub model_idle_timeout_s: Option<u32>,
    pub read_lines: Option<usize>,
    pub tool_output_bytes: Option<usize>,
}

#[derive(Clone, Copy, Default)]
pub struct TerminalLimits {
    pub timeout_ms: Option<u64>,
    pub output: (&'static str, Option<usize>),
}

impl TerminalLimits {
    pub async fn execute(
        self,
        backend: &dyn OperationBackend,
        mut request: ExecRequest,
        requested_bytes: Option<u64>,
    ) -> Result<Value, platform_contracts_operation::OperationError> {
        request.timeout_ms = self.timeout_ms;
        let result = backend.exec().exec(request).await?;
        let exit_code = result
            .exit_code
            .ok_or_else(|| OperationError::ExecutionFailed {
                message: "Missing terminal exit code".into(),
            })?;
        Ok(self.output(
            result.stdout,
            result.stderr,
            requested_bytes,
            false,
            exit_code,
            result.timed_out,
        ))
    }

    fn output(
        &self,
        mut bytes: Vec<u8>,
        stderr: Vec<u8>,
        requested_bytes: Option<u64>,
        interrupted: bool,
        exit_code: i32,
        timed_out: bool,
    ) -> Value {
        bytes.extend(stderr);
        let (mut output, mut truncated) = tool_output::bytes(
            String::from_utf8_lossy(&bytes).into_owned(),
            self.output.1,
            self.output.0,
            true,
        );
        // The ACP byte budget also covers the deployment's truncation marker.
        if let Some(limit) = requested_bytes.and_then(|n| usize::try_from(n).ok()) {
            let mut start = output.len().saturating_sub(limit);
            while !output.is_char_boundary(start) {
                start += 1;
            }
            output.drain(..start);
            truncated |= start != 0;
        }
        json!({
            "output": output,
            "truncated": truncated || interrupted,
            "exitStatus": {
                "exitCode": exit_code,
                "_meta": {"org.openeuler.xgovernor/terminal": {
                    "timedOut": timed_out,
                    "timeoutSource": timed_out.then_some("sandbox"),
                    "timeoutMs": self.timeout_ms.filter(|ms| *ms > 0),
                    "stopConfirmed": true,
                }},
            },
        })
    }
}

pub(super) struct AcpOperations {
    pub limits: ToolLimits,
    pub backend: Arc<dyn OperationBackend>,
    pub permissions: Arc<AcpPermissions>,
}

enum TerminalOutcome {
    Exited(Value),
    Rejected(Error),
    Unconfirmed { stopped: bool },
}

impl TerminalOutcome {
    fn output(&self) -> Result<&Value, Error> {
        match self {
            Self::Exited(output) => Ok(output),
            Self::Rejected(error) => Err(error.clone()),
            Self::Unconfirmed { .. } => Err(unknown()),
        }
    }
}

type Receipt = watch::Receiver<Option<TerminalOutcome>>;

pub(super) struct Terminal {
    result: Receipt,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl ActiveTurn {
    pub(super) fn block(&self, backend: &dyn OperationBackend) -> Result<(), OperationError> {
        let blocked = backend.block_turn(&self.id);
        self.cancel.cancel();
        blocked
    }

    pub(super) async fn finish_terminals(&self) -> bool {
        // Backend reclamation alone cannot supply a missing command exit code.
        let mut terminals = std::mem::take(&mut *self.terminals.lock().await);
        for terminal in terminals.values() {
            terminal.stop.cancel();
        }
        let mut settled = true;
        for terminal in terminals.values_mut() {
            settled &= (&mut terminal.task).await.is_ok()
                && matches!(
                    *terminal.result.borrow(),
                    Some(
                        TerminalOutcome::Exited(_)
                            | TerminalOutcome::Rejected(_)
                            | TerminalOutcome::Unconfirmed { stopped: true }
                    )
                );
        }
        settled
    }

    async fn receipt(&self, id: &TerminalId) -> Result<Receipt, Error> {
        self.terminals
            .lock()
            .await
            .get(id)
            .map(|terminal| terminal.result.clone())
            .ok_or_else(Error::invalid_params)
    }

    async fn stop_terminal(&self, id: &TerminalId) -> Result<(), Error> {
        let mut receipt = {
            let terminals = self.terminals.lock().await;
            let terminal = terminals.get(id).ok_or_else(Error::invalid_params)?;
            terminal.stop.cancel();
            terminal.result.clone()
        };
        let result = receipt
            .wait_for(Option::is_some)
            .await
            .map_err(|_| unknown())?;
        if matches!(*result, Some(TerminalOutcome::Unconfirmed { .. })) {
            return Err(unknown());
        }
        Ok(())
    }
}

impl TerminalLimits {
    async fn run(
        self,
        command: Option<Arc<progress::Command>>,
        environment: &Environment,
        grace: std::time::Duration,
        backend: &dyn OperationBackend,
        exec: ExecRequest,
        output_limit: Option<u64>,
    ) -> TerminalOutcome {
        let cancel = exec.cancel.clone();
        let execute = self.execute(backend, exec, output_limit);
        let Some(command) = command else {
            return self.terminal_result(output_limit, execute.await);
        };
        let reporter = command.clone();
        let execute = platform_execution::COMMAND_PROGRESS
            .scope(Arc::new(move |event| reporter.advance(event)), execute);
        tokio::pin!(execute);
        let idle = tokio::select! {
            biased;
            result = &mut execute => return self.terminal_result(output_limit, result),
            _ = cancel.cancelled() => None,
            seconds = command.expired() => {
                cancel.cancel();
                Some(seconds)
            }
        };
        let mut outcome = match tokio::time::timeout(grace, execute).await {
            Ok(result) => self.terminal_result(output_limit, result),
            Err(_) => TerminalOutcome::Unconfirmed { stopped: false },
        };
        if let Some(seconds) = idle {
            match &mut outcome {
                TerminalOutcome::Exited(output) if !command.finished_first() => {
                    let meta =
                        &mut output["exitStatus"]["_meta"]["org.openeuler.xgovernor/terminal"];
                    if meta["timedOut"] != true {
                        meta["timedOut"] = true.into();
                        meta["timeoutSource"] = "tool_idle".into();
                        meta["timeoutMs"] = (u64::from(seconds) * 1000).into();
                        command.stopped_idle(seconds);
                    }
                }
                TerminalOutcome::Unconfirmed { .. } => {
                    environment.fail(Cause::idle(RuntimePhase::Terminal, seconds, false))
                }
                _ => {}
            }
        }
        outcome
    }

    fn terminal_result(
        self,
        requested_bytes: Option<u64>,
        result: Result<Value, OperationError>,
    ) -> TerminalOutcome {
        match result {
            Ok(output) => TerminalOutcome::Exited(output),
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::StopConfirmed,
                stdout,
                stderr,
                exit_code: Some(exit_code),
                timed_out: Some(timed_out),
                ..
            }) => TerminalOutcome::Exited(self.output(
                stdout,
                stderr,
                requested_bytes,
                true,
                exit_code,
                timed_out,
            )),
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            }) => TerminalOutcome::Rejected(
                Error::new(-32602, "Terminal command did not start")
                    .data(json!({"reason": "not_started"})),
            ),
            Err(OperationError::NotFound { .. } | OperationError::NotDirectory { .. }) => {
                TerminalOutcome::Rejected(
                    Error::new(-32602, "Working directory missing or not a directory")
                        .data(json!({"reason": "invalid_path"})),
                )
            }
            Err(
                error @ (OperationError::InvalidPath { .. }
                | OperationError::PermissionDenied { .. }
                | OperationError::SandboxPolicyDenied { .. }),
            ) => TerminalOutcome::Rejected(operation_error(error)),
            // Only an explicit pre-launch rejection permits release without an exit receipt.
            Err(error) => TerminalOutcome::Unconfirmed {
                stopped: matches!(
                    error,
                    OperationError::ExecutionInterrupted {
                        state: ExecutionState::StopConfirmed,
                        ..
                    }
                ),
            },
        }
    }
}

fn operation_error(error: OperationError) -> Error {
    // ACP v1 has no permission-denied code. Report the rejected path without
    // exposing resolved host paths or backend diagnostics.
    match error {
        OperationError::PermissionDenied { .. } | OperationError::SandboxPolicyDenied { .. } => {
            Error::new(-32602, "Permission denied for the requested path")
                .data(json!({"reason": "permission_denied"}))
        }
        OperationError::ExecutionInterrupted {
            state: ExecutionState::NotStarted,
            ..
        } => Error::new(-32602, "Operation did not start").data(json!({"reason":"not_started"})),
        OperationError::InvalidPath { .. } | OperationError::NotDirectory { .. } => {
            Error::new(-32602, "Invalid path").data(json!({"reason": "invalid_path"}))
        }
        _ => Error::internal_error(),
    }
}

fn unknown() -> Error {
    Error::new(-32603, "Terminal cleanup unconfirmed")
        .data(json!({"reason": OPERATION_RESULT_UNKNOWN}))
}

impl Drop for Terminal {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

impl AcpOperations {
    pub fn cwd(&self) -> &Path {
        Path::new(&self.backend.paths().workspace_root().0)
    }
}

#[async_trait]
impl Operations for AcpOperations {
    async fn operate(&self, operation: Operation) -> Result<Value, Error> {
        let session = match &operation {
            Operation::ReadFile(r) => &r.session_id,
            Operation::WriteFile(r) => &r.session_id,
            Operation::CreateTerminal(r) => &r.session_id,
            Operation::WaitForExit(r) => &r.session_id,
            Operation::TerminalOutput(r) => &r.session_id,
            Operation::KillTerminal(r) => &r.session_id,
            Operation::ReleaseTerminal(r) => &r.session_id,
        };
        let turn = self
            .permissions
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .filter(|turn| &turn.session == session)
            .cloned()
            .ok_or_else(Error::invalid_params)?;
        if matches!(
            operation,
            Operation::WriteFile(_) | Operation::CreateTerminal(_)
        ) && self.permissions.environment.blocked.is_cancelled()
        {
            return Err(Error::invalid_params());
        }
        if turn.cancel.is_cancelled()
            && matches!(
                operation,
                Operation::ReadFile(_) | Operation::WriteFile(_) | Operation::CreateTerminal(_)
            )
        {
            return Err(Error::invalid_params());
        }
        let context = OperationContext {
            turn_id: turn.id.clone(),
            operation_id: uuid::Uuid::new_v4().to_string(),
        };
        match operation {
            Operation::ReadFile(request) => {
                let _activity = turn
                    .progress
                    .enter(Activity::File(context.operation_id.clone()));
                let bytes = with_operation_context(
                    context,
                    self.backend.files().read_bytes(ReadBytesRequest {
                        path: BackendPath(request.path.to_string_lossy().into_owned()),
                    }),
                )
                .await
                .map_err(operation_error)?;
                let text = String::from_utf8(bytes).map_err(|_| Error::invalid_params())?;
                let offset = request.line.unwrap_or(1).saturating_sub(1) as usize;
                let requested = request.limit.map(|n| n as usize);
                let bytes = self.limits.tool_output_bytes;
                let content = if request.line.is_none() && requested.is_none() {
                    if bytes.is_some_and(|limit| text.len() > limit) {
                        return Err(Error::new(-32602, "Full file exceeds tool_output_bytes"));
                    }
                    if self
                        .limits
                        .read_lines
                        .is_some_and(|limit| text.lines().nth(limit).is_some())
                    {
                        return Err(Error::new(-32602, "Full file exceeds read_lines"));
                    }
                    text
                } else if let Some(lines) = self.limits.read_lines {
                    tool_output::text_lines(&text, offset, requested, Some(lines), bytes)
                } else {
                    let page = text.split_inclusive('\n').skip(offset);
                    let page = page.take(requested.unwrap_or(usize::MAX)).collect();
                    tool_output::bytes(page, bytes, "tool_output_bytes", false).0
                };
                Ok(json!({"content":content}))
            }
            Operation::WriteFile(request) => {
                let _activity = turn
                    .progress
                    .enter(Activity::File(context.operation_id.clone()));
                with_operation_context(
                    context,
                    self.backend.files().write_bytes(WriteBytesRequest {
                        path: BackendPath(request.path.to_string_lossy().into_owned()),
                        content: request.content.into_bytes(),
                        mode: WriteMode::AtomicOverwrite,
                    }),
                )
                .await
                .map_err(|error| {
                    let stopped = match &error {
                        OperationError::Transport { .. } => false,
                        OperationError::ExecutionInterrupted {
                            state: ExecutionState::RunningOrCompleted,
                            ..
                        } => false,
                        OperationError::ExecutionInterrupted {
                            state: ExecutionState::StopConfirmed,
                            exit_code: None,
                            ..
                        } => true,
                        _ => return operation_error(error),
                    };
                    let mut cause = Cause::unknown("fs/write_text_file", "receipt");
                    cause.stopped = stopped;
                    self.permissions.environment.fail(cause);
                    Error::new(-32603, "Write outcome unknown")
                        .data(json!({"reason": OPERATION_RESULT_UNKNOWN}))
                })?;
                Ok(json!({}))
            }
            Operation::CreateTerminal(request) => {
                let id = TerminalId::new(context.operation_id.clone());
                let backend = self.backend.clone();
                let (sender, result) = watch::channel(None);
                let limits = self.limits.terminal;
                let stop = turn.cancel.child_token();
                let exec = ExecRequest {
                    cancel: stop.clone(),
                    command: request.command,
                    args: request.args,
                    cwd: request
                        .cwd
                        .map(|path| BackendPath(path.to_string_lossy().into_owned())),
                    env: Some(request.env.into_iter().map(|v| (v.name, v.value)).collect()),
                    ..Default::default()
                };
                let mut terminals = turn.terminals.lock().await;
                let environment = self.permissions.environment.clone();
                if turn.cancel.is_cancelled() || environment.blocked.is_cancelled() {
                    return Err(Error::invalid_params());
                }
                let owner = request
                    .meta
                    .as_ref()
                    .and_then(|meta| meta.get(progress::TERMINAL_OWNER))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let activity = turn.progress.enter(Activity::Terminal(id.clone(), owner));
                let command = turn.progress.command(id.clone());
                let grace = turn.grace;
                let task = tokio::spawn(with_operation_context(context, async move {
                    let _activity = activity;
                    let outcome = limits
                        .run(
                            command,
                            &environment,
                            grace,
                            backend.as_ref(),
                            exec,
                            request.output_byte_limit,
                        )
                        .await;
                    if let TerminalOutcome::Unconfirmed { stopped } = outcome {
                        let mut cause = Cause::unknown("terminal", "execution");
                        cause.stopped = stopped;
                        environment.fail(cause);
                    }
                    sender.send_replace(Some(outcome));
                }));
                terminals.insert(id.clone(), Terminal { result, task, stop });
                Ok(json!({"terminalId":id}))
            }
            Operation::TerminalOutput(request) => {
                let result = turn.receipt(&request.terminal_id).await?;
                let output = result.borrow().as_ref().map(|v| v.output().cloned());
                output.unwrap_or_else(|| Ok(json!({"output":"","truncated":false})))
            }
            Operation::WaitForExit(request) => {
                let mut result = turn.receipt(&request.terminal_id).await?;
                let result = result
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| Error::internal_error())?;
                Ok(result.as_ref().unwrap().output()?["exitStatus"].clone())
            }
            Operation::KillTerminal(request) => {
                turn.stop_terminal(&request.terminal_id).await?;
                Ok(json!({}))
            }
            Operation::ReleaseTerminal(request) => {
                turn.stop_terminal(&request.terminal_id).await?;
                turn.terminals.lock().await.remove(&request.terminal_id);
                Ok(json!({}))
            }
        }
    }
}
