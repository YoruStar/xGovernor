use async_trait::async_trait;
use base64::Engine;
use futures::{Stream, StreamExt, TryStreamExt};
use platform_contracts_operation::{
    capability::{exec::ExecRequest, exec::ExecResult, OperationExec},
    ExecutionState, OperationError,
};
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use super::backend::{E2bBackendState, DEFAULT_SHELL};
use super::error::E2bFailure;
use crate::exec_control::{classify_before_dispatch, Flight};
use crate::execution::{CommandEvent, CommandProgress, COMMAND_PROGRESS, OPERATION_CONTEXT};

pub(super) const PROCESS_GUARD: &str = concat!(
    include_str!("../docker/image/command_tree.py"),
    "\n",
    include_str!("process_guard.py")
);

type ScriptResult = Result<E2bExecOutput, OperationError>;

pub(crate) struct E2bExec {
    state: Arc<E2bBackendState>,
}

impl E2bExec {
    pub(crate) fn new(state: Arc<E2bBackendState>) -> Self {
        Self { state }
    }

    pub(crate) fn state(&self) -> &Arc<E2bBackendState> {
        &self.state
    }

    pub(crate) async fn run_shell_script(
        &self,
        script: &str,
        cwd: Option<&str>,
    ) -> Result<E2bExecOutput, OperationError> {
        start_process(&self.state, self.shell_script(script, cwd))
            .await
            .map_err(E2bExecFailure::into_operation_error)
    }

    pub(super) async fn run_replacement(
        &self,
        script: &str,
        cleanup: &str,
    ) -> (ScriptResult, Option<ScriptResult>) {
        let (result, receipt) = tokio::sync::oneshot::channel();
        let purpose = Purpose::Replace {
            cleanup: self.shell_script(cleanup, None),
            result,
        };
        let outcome = launch(&self.state, self.shell_script(script, None), purpose).await;
        let cleanup = if outcome.as_ref().is_err_and(E2bExecFailure::missing_exit) {
            Some(
                receipt
                    .await
                    .map_err(|_| OperationError::Transport {
                        message: "E2B staging cleanup unavailable".into(),
                    })
                    .and_then(|result| result.map_err(E2bExecFailure::into_operation_error)),
            )
        } else {
            None
        };
        (
            outcome.map_err(E2bExecFailure::into_operation_error),
            cleanup,
        )
    }

    pub(super) async fn cleanup_staging(
        &self,
        script: &str,
        invalidate: bool,
    ) -> Result<E2bExecOutput, OperationError> {
        launch(
            &self.state,
            self.shell_script(script, None),
            Purpose::StagingCleanup { invalidate },
        )
        .await
        .map_err(E2bExecFailure::into_operation_error)
    }

    pub(crate) async fn run_shell_script_detailed(
        &self,
        script: &str,
        cwd: Option<&str>,
    ) -> Result<E2bExecOutput, E2bExecFailure> {
        start_process(&self.state, self.shell_script(script, cwd)).await
    }

    fn shell_script(&self, script: &str, cwd: Option<&str>) -> E2bStartProcess {
        let shell = self
            .state
            .default_shell
            .as_deref()
            .unwrap_or(DEFAULT_SHELL)
            .to_string();
        E2bStartProcess {
            cmd: shell,
            args: vec!["-c".to_string(), script.to_string()],
            env: HashMap::new(),
            cwd: cwd.map(str::to_string),
            execution_timeout_ms: None,
            cancel: Default::default(),
        }
    }

    fn build_start_process(&self, request: ExecRequest) -> Result<E2bStartProcess, OperationError> {
        if request.command.trim().is_empty() {
            return Err(OperationError::ExecutionFailed {
                message: "command cannot be empty".to_string(),
            });
        }

        let env: HashMap<String, String> = request
            .env
            .as_ref()
            .map(|pairs| pairs.iter().cloned().collect())
            .unwrap_or_default();

        let (cmd, args) = if let Some(shell) = request.shell {
            if !request.args.is_empty() {
                return Err(OperationError::Unsupported {
                    message: "shell execution does not support args".to_string(),
                });
            }
            (shell, vec!["-c".into(), request.command])
        } else {
            (request.command, request.args)
        };

        Ok(E2bStartProcess {
            cmd,
            args,
            env,
            cwd: request.cwd.map(|path| path.0),
            execution_timeout_ms: request.timeout_ms,
            cancel: request.cancel,
        })
    }
}

pub(crate) struct E2bStartProcess {
    pub(crate) cmd: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: HashMap<String, String>,
    pub(crate) cwd: Option<String>,
    pub(crate) execution_timeout_ms: Option<u64>,
    pub(crate) cancel: tokio_util::sync::CancellationToken,
}

pub(crate) type E2bExecOutput = ExecResult;

#[derive(Debug)]
pub(crate) struct E2bExecFailure {
    failure: E2bFailure,
    operation_error: Option<OperationError>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    execution_state: Option<ExecutionState>,
    exit_code: Option<i32>,
    timed_out: Option<bool>,
}

impl E2bExecFailure {
    fn transport(failure: E2bFailure) -> Self {
        Self {
            failure,
            operation_error: None,
            stdout: Vec::new(),
            stderr: Vec::new(),
            execution_state: None,
            exit_code: None,
            timed_out: None,
        }
    }

    fn operation(failure: E2bFailure, operation_error: OperationError) -> Self {
        Self {
            failure,
            operation_error: Some(operation_error),
            stdout: Vec::new(),
            stderr: Vec::new(),
            execution_state: None,
            exit_code: None,
            timed_out: None,
        }
    }

    fn interrupted(failure: E2bFailure, stdout: Vec<u8>, stderr: Vec<u8>) -> Self {
        Self {
            failure,
            operation_error: None,
            stdout,
            stderr,
            execution_state: Some(ExecutionState::RunningOrCompleted),
            exit_code: None,
            timed_out: None,
        }
    }

    fn missing_exit(&self) -> bool {
        self.execution_state == Some(ExecutionState::StopConfirmed) && self.exit_code.is_none()
    }

    fn definitely_not_started(&self) -> bool {
        self.execution_state == Some(ExecutionState::NotStarted)
            || matches!(
                self.operation_error,
                Some(OperationError::PermissionDenied { .. })
            )
    }

    pub(crate) fn retryable(&self) -> bool {
        self.failure.retryable
    }

    pub(crate) fn message(&self) -> &str {
        self.failure.message.as_str()
    }

    pub(crate) fn into_operation_error(self) -> OperationError {
        if let Some(error) = self.operation_error {
            return error;
        }
        if let Some(state) = self.execution_state {
            return OperationError::ExecutionInterrupted {
                message: self.failure.message,
                stdout: self.stdout,
                stderr: self.stderr,
                state,
                exit_code: self.exit_code,
                timed_out: self.timed_out,
            };
        }
        OperationError::Transport {
            message: self.failure.message,
        }
    }

    #[cfg(test)]
    pub(crate) fn retryable_for_test(message: &str) -> Self {
        Self::transport(E2bFailure::body_interrupted(message))
    }
}

#[async_trait]
impl OperationExec for E2bExec {
    fn default_shell(&self) -> Option<&str> {
        self.state.default_shell.as_deref()
    }

    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        if request.cancel.is_cancelled() {
            return Err(crate::exec_control::not_started(
                "command cancelled before launch",
            ));
        }
        let process = self.build_start_process(request)?;

        start_process(&self.state, process)
            .await
            .map_err(E2bExecFailure::into_operation_error)
    }
}

pub(crate) async fn start_process(
    state: &E2bBackendState,
    request: E2bStartProcess,
) -> Result<E2bExecOutput, E2bExecFailure> {
    launch(state, request, Purpose::Command).await
}

type ResultSender = tokio::sync::oneshot::Sender<Result<E2bExecOutput, E2bExecFailure>>;

enum Purpose {
    Command,
    Replace {
        cleanup: E2bStartProcess,
        result: ResultSender,
    },
    StagingCleanup {
        invalidate: bool,
    },
}

async fn launch(
    state: &E2bBackendState,
    request: E2bStartProcess,
    purpose: Purpose,
) -> Result<E2bExecOutput, E2bExecFailure> {
    state
        .ensure_active()
        .map_err(classify_before_dispatch)
        .map_err(|error| {
            E2bExecFailure::operation(E2bFailure::protocol(error.to_string()), error)
        })?;
    let context = OPERATION_CONTEXT.try_with(Clone::clone).ok();
    let flight = if matches!(purpose, Purpose::StagingCleanup { invalidate: true }) {
        state.execution.register_final_cleanup(context)
    } else {
        state.execution.register_operation(context)
    }
    .map_err(|error| E2bExecFailure::operation(E2bFailure::protocol(error.to_string()), error))?;
    let state = state.self_weak.upgrade().expect("live E2B backend");
    let (result, receipt) = tokio::sync::oneshot::channel();
    let progress = COMMAND_PROGRESS.try_with(Clone::clone).ok();
    tokio::spawn(async move {
        let reserved = supervise_flight(&state, request, &flight, result, &purpose, progress).await;
        if let (Some(next), Purpose::Replace { cleanup, result }) = (reserved, purpose) {
            // The supervisor owns the reservation even if the writer has
            // disappeared or has not yet polled the replacement receipt.
            supervise_flight(
                &state,
                cleanup,
                &next,
                result,
                &Purpose::StagingCleanup { invalidate: true },
                None,
            )
            .await;
        }
    });
    receipt.await.map_err(|_| {
        E2bExecFailure::interrupted(
            E2bFailure::protocol("E2B process supervisor task lost; cleanup unknown"),
            Vec::new(),
            Vec::new(),
        )
    })?
}

fn guard_prefix(flight: &Flight) -> Vec<u8> {
    format!("\0XGOVERNOR-GUARD:{}\0", flight.tag).into_bytes()
}

fn guarded_start(request: E2bStartProcess, flight: &Flight) -> E2bStartProcess {
    let mut args = vec![
        "-Iu".into(),
        "-c".into(),
        PROCESS_GUARD.into(),
        guard_prefix(flight)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
        request.execution_timeout_ms.unwrap_or(0).to_string(),
        crate::process_group::TERMINATION_GRACE
            .as_millis()
            .to_string(),
        request.cwd.unwrap_or_default(),
    ];
    // Pack overrides into inert slots. Each slot fits in the space already
    // required for the guard argument, independent of the number of variables.
    let mut env = HashMap::new();
    if !request.env.is_empty() {
        use std::fmt::Write;
        let mut packed = String::new();
        for (name, value) in request.env {
            for field in [name, value] {
                write!(packed, "{}:{field}", field.len()).expect("write to String");
            }
        }
        let mut rest = packed.as_str();
        while !rest.is_empty() {
            let slot = format!("{}-{}", flight.tag, env.len());
            let mut end = rest.len().min(PROCESS_GUARD.len() - slot.len() - 1);
            while !rest.is_char_boundary(end) {
                end -= 1;
            }
            env.insert(slot, rest[..end].to_owned());
            rest = &rest[end..];
        }
    }
    args.push(env.len().to_string());
    args.push(request.cmd);
    args.extend(request.args);
    E2bStartProcess {
        cmd: "python3".into(),
        args,
        env,
        cwd: None,
        execution_timeout_ms: None,
        cancel: request.cancel,
    }
}

async fn supervise_flight(
    state: &E2bBackendState,
    request: E2bStartProcess,
    flight: &Flight,
    result: ResultSender,
    purpose: &Purpose,
    progress: Option<CommandProgress>,
) -> Option<Arc<Flight>> {
    use tokio::time::{sleep_until, Instant};

    let budget = request
        .execution_timeout_ms
        .filter(|ms| *ms != 0)
        .map(std::time::Duration::from_millis);
    let mut result = Some(result);
    let mut decoder = ConnectStartStreamDecoder::default();
    let prefix = guard_prefix(flight);
    let cancel = request.cancel.clone();
    let mut start = Some(guarded_start(request, flight));
    // Ready precedes command launch. Until it arrives Start may have reached
    // the guard even when the observation stream has already been lost.
    let mut deadline = budget.map(|duration| Instant::now() + duration);
    let mut deadline_elapsed = false;
    // Staging removal is already cleanup. Its receipt wait includes Start and
    // all reattachments, even if no cancellation ever arrives.
    let cleanup = matches!(purpose, Purpose::StagingCleanup { .. });
    let cleanup_started = cleanup.then(Instant::now);
    let mut cancelled_at = None;
    let mut signal_sent = false;
    let mut wait_expired = false;
    let mut stop_error = None;
    // Reattaching a stream must not cancel an in-flight signal request.
    let signal = |at| async move {
        sleep_until(at).await;
        stop_tag(state, &flight.tag).await
    };
    let signal_request = signal(Instant::now());
    tokio::pin!(signal_request);
    let mut next_connect = Instant::now();
    let _lease = state.lease_use();
    let lease_failed = state.lease_failed();
    tokio::pin!(lease_failed);
    let mut failure = None;

    let (mut outcome, confirmed) = 'flight: loop {
        let request = start.take();
        let initial = request.is_some();
        let connect_at = next_connect;
        let attempt = async move {
            sleep_until(connect_at).await;
            process_stream(state, flight, request)
        };
        let stream = futures::stream::once(attempt).flatten();
        tokio::pin!(stream);
        loop {
            let wait_for_ready = initial && !decoder.ready && !decoder.collector.completed;
            tokio::select! {
                biased;
                _ = state.execution.retired(flight) => {
                    let error = decoder.interruption(&prefix, "E2B sandbox reclaimed".into());
                    break 'flight (Err(error), true);
                }
                observed = read_process(&mut stream, &mut decoder, &prefix, wait_for_ready, &progress) => {
                    match observed {
                        Ok(()) if decoder.collector.guard_exited_cleanly() => {
                            if let Some((exit_code, timed_out, complete, pos, stopped)) = decoder.receipt(&prefix) {
                                if let Some(report) = &progress {
                                    report(CommandEvent::Exited { stopped });
                                }
                                let mut output = std::mem::take(&mut decoder.collector).into_output();
                                output.stdout.truncate(pos);
                                output.exit_code = exit_code;
                                let timed_out = timed_out || (deadline_elapsed && stopped);
                                output.timed_out = timed_out;
                                if complete && pos == 0 && exit_code.is_none() && !timed_out {
                                    let mut error = E2bExecFailure::transport(E2bFailure::protocol(
                                        "E2B command rejected before launch",
                                    ));
                                    error.execution_state = Some(ExecutionState::NotStarted);
                                    error.stderr = output.stderr;
                                    break 'flight (Err(error), true);
                                }
                                // An accepted signal may have reached the guard during
                                // descendant cleanup. Only the receipt establishes interruption.
                                if complete && !stopped && exit_code.is_some() {
                                    break 'flight (Ok(output), true);
                                }
                                let message = if stopped {
                                    "E2B command stopped by its supervisor"
                                } else {
                                    "E2B command exited; output interrupted during process observation"
                                };
                                break 'flight (Err(interrupted_output(message.into(), output, Some(timed_out))), true);
                            }
                            // A successful guard exit also proves cleanup when envd
                            // retained only its End event and lost the data frames.
                            let error = decoder.interruption(&prefix,
                                "E2B guard exited; command output and receipt interrupted".into());
                            break 'flight (Err(error), true);
                        }
                        Ok(()) if decoder.collector.completed => {
                            let error = decoder.interruption(&prefix,
                                "E2B guard exited; command cleanup unconfirmed".into());
                            break 'flight (Err(error), false);
                        }
                        Ok(()) if wait_for_ready && decoder.ready => {
                            // A slow Start does not consume the command budget.
                            if deadline_elapsed {
                                cancelled_at = None;
                                deadline_elapsed = false;
                            }
                            deadline = budget.map(|duration| Instant::now() + duration);
                            continue;
                        }
                        Err(error) if initial && error.definitely_not_started() => {
                            break 'flight (Err(error), true);
                        }
                        Err(error) => failure = Some(error.failure.message),
                        Ok(()) => unreachable!("process observation returned without Ready or End"),
                    }
                    decoder.reset_transport(&prefix);
                    next_connect = Instant::now() + crate::process_group::TERMINATION_GRACE;
                    break;
                }
                _ = cancel.cancelled(), if cancelled_at.is_none() => {
                    cancelled_at = Some(Instant::now());
                }
                _ = flight.stopped(), if cancelled_at.is_none() => {
                    cancelled_at = Some(Instant::now());
                }
                _ = async { result.as_mut().expect("current waiter").closed().await },
                    if cancelled_at.is_none() && result.is_some() => {
                    flight.request_stop();
                    cancelled_at = Some(Instant::now());
                    result = None;
                }
                _ = async { sleep_until(deadline.expect("configured deadline")).await },
                    if cancelled_at.is_none() && deadline.is_some() => {
                    deadline_elapsed = true;
                    cancelled_at = deadline;
                }
                _ = async { sleep_until(cleanup_started.or(cancelled_at).expect("cleanup started") + crate::exec_control::CLEANUP_WAIT).await },
                    if (cleanup || cancelled_at.is_some()) && !wait_expired => {
                    wait_expired = true;
                    if cancelled_at.is_none() {
                        flight.request_stop();
                        cancelled_at = Some(Instant::now());
                    }
                    state.execution.complete(flight, false);
                    if let Some(result) = result.take() {
                        let reason = stop_error.as_deref().or(failure.as_deref()).unwrap_or("exit receipt wait timed out");
                        let timeout = if deadline_elapsed { "execution deadline exceeded; " } else { "" };
                        let error = decoder.interruption(&prefix, format!("{timeout}{reason}; E2B command cleanup unconfirmed ({})", flight.tag));
                        let _ = result.send(Err(error));
                    }
                    if wait_for_ready {
                        decoder.reset_transport(&prefix);
                        break;
                    }
                }
                stopped = &mut signal_request, if cancelled_at.is_some() && !wait_for_ready && !signal_sent => {
                    match stopped {
                        Ok(()) => signal_sent = true,
                        Err(error) => {
                            stop_error = Some(error.to_string());
                            signal_request.set(signal(Instant::now() + crate::process_group::TERMINATION_GRACE));
                        }
                    }
                }
                message = &mut lease_failed, if result.is_some() => {
                    let error = decoder.interruption(&prefix, message);
                    state.execution.complete(flight, false);
                    let _ = result.take().unwrap().send(Err(error));
                }
            }
        }
    };
    // A foreground exit receipt can precede the guard's final cleanup.
    if let Err(error) = &mut outcome {
        if confirmed && error.execution_state == Some(ExecutionState::RunningOrCompleted) {
            error.execution_state = Some(ExecutionState::StopConfirmed);
        }
    }
    let reserved = if confirmed
        && matches!(purpose, Purpose::Replace { .. })
        && (wait_expired || outcome.as_ref().is_err_and(E2bExecFailure::missing_exit))
    {
        state.execution.handoff_to_final_cleanup(flight)
    } else {
        state.execution.complete(flight, confirmed);
        None
    };
    drop(_lease);
    if let Some(result) = result {
        let _ = result.send(outcome);
    }
    reserved
}

fn interrupted_output(
    message: String,
    output: E2bExecOutput,
    timed_out: Option<bool>,
) -> E2bExecFailure {
    let mut message = message;
    if let Some(code) = output.exit_code {
        use std::fmt::Write;
        let _ = write!(
            message,
            "; exit_code={code}, timed_out={}",
            output.timed_out
        );
    }
    let mut error =
        E2bExecFailure::interrupted(E2bFailure::protocol(message), output.stdout, output.stderr);
    error.exit_code = output.exit_code;
    error.timed_out = timed_out;
    error
}

async fn read_process<Chunk: AsRef<[u8]>>(
    stream: impl Stream<Item = Result<Chunk, E2bExecFailure>>,
    decoder: &mut ConnectStartStreamDecoder,
    prefix: &[u8],
    until_ready: bool,
    progress: &Option<CommandProgress>,
) -> Result<(), E2bExecFailure> {
    tokio::pin!(stream);
    loop {
        let parsed = match stream.next().await {
            Some(chunk) => decoder.push(chunk?.as_ref()),
            None => decoder.finish_transport(),
        };
        decoder.strip_guard_prefix(prefix);
        if let Some(report) = progress {
            if decoder.ready || !until_ready {
                decoder.report_progress(prefix, report);
            }
        }
        parsed.map_err(E2bExecFailure::transport)?;
        if decoder.collector.completed || (until_ready && decoder.ready) {
            return Ok(());
        }
    }
}

fn process_stream<'a>(
    state: &'a E2bBackendState,
    flight: &'a Flight,
    request: Option<E2bStartProcess>,
) -> impl Stream<Item = Result<impl AsRef<[u8]>, E2bExecFailure>> + 'a {
    futures::stream::once(open_process_response(state, request, flight))
        .map_ok(|response| {
            response.bytes_stream().map_err(|error| {
                E2bExecFailure::transport(E2bFailure::from_reqwest(
                    "failed to read e2b process stream",
                    error,
                ))
            })
        })
        .try_flatten()
}

async fn stop_tag(state: &E2bBackendState, tag: &str) -> Result<(), OperationError> {
    let signal = super::backend::connect_json::<Value>(
        state,
        "/process.Process/SendSignal",
        json!({"process":{"tag":tag},"signal":"SIGNAL_SIGTERM"}),
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), signal)
        .await
        .map_err(|_| OperationError::Transport {
            message: "E2B stop signal request timed out".into(),
        })??;
    Ok(())
}

async fn open_process_response(
    state: &E2bBackendState,
    request: Option<E2bStartProcess>,
    flight: &Flight,
) -> Result<reqwest::Response, E2bExecFailure> {
    let cancel = request.as_ref().map(|request| request.cancel.clone());
    let start = request.is_some();
    let (path, body) = match request {
        Some(request) => (
            "/process.Process/Start",
            json!({
                "process": {
                    "cmd": request.cmd,
                    "args": request.args,
                    "envs": request.env,
                    "cwd": request.cwd,
                },
                "pty": null,
                "stdin": false,
                "tag": flight.tag,
            }),
        ),
        None => (
            "/process.Process/Connect",
            json!({"process":{"tag":flight.tag}}),
        ),
    };
    let builder = state
        .envd_request(Method::POST, path)
        .header("Connect-Protocol-Version", "1")
        .header(CONTENT_TYPE, "application/connect+json")
        .header(ACCEPT, "application/connect+json")
        .body(connect_envelope(body.to_string().as_bytes()));
    let started_at = Instant::now();
    let response = if let Some(cancel) = cancel {
        // Registration and dispatch run in different tasks. No remote identity
        // needs draining if the first Start never left this process.
        if cancel.is_cancelled() || flight.is_stopping() {
            let mut error = E2bExecFailure::transport(E2bFailure::protocol(
                "E2B command cancelled before dispatch",
            ));
            error.execution_state = Some(ExecutionState::NotStarted);
            return Err(error);
        }
        builder.send().await
    } else {
        tokio::time::timeout(crate::exec_control::CLEANUP_WAIT, builder.send())
            .await
            .map_err(|_| {
                E2bExecFailure::transport(E2bFailure::body_interrupted(
                    "E2B process reattachment did not return response headers",
                ))
            })?
    }
    .map_err(|error| {
        use super::error::E2bFailureKind::{Connect, Dns, Tls};
        let failure = E2bFailure::from_reqwest("failed to observe e2b process", error);
        failure.log(
            "start_process",
            Some(state.sandbox_id.as_str()),
            None,
            started_at.elapsed().as_millis(),
        );
        let mut error = E2bExecFailure::transport(failure);
        if start && matches!(error.failure.kind, Dns | Connect | Tls) {
            error.execution_state = Some(ExecutionState::NotStarted);
        }
        error
    })?;

    if !response.status().is_success() {
        let status = response.status();
        let failure = E2bFailure::from_response("observe e2b process", response).await;
        let message = failure.message.clone();
        failure.log(
            "start_process",
            Some(state.sandbox_id.as_str()),
            None,
            started_at.elapsed().as_millis(),
        );
        let operation_error = match status {
            // Start launches the guard without a cwd. Connect cannot establish
            // whether the original command ran.
            StatusCode::NOT_FOUND if start => {
                let mut error = E2bExecFailure::transport(failure);
                error.execution_state = Some(ExecutionState::NotStarted);
                return Err(error);
            }
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                OperationError::PermissionDenied { path: message }
            }
            _ => OperationError::Transport { message },
        };
        return Err(E2bExecFailure::operation(failure, operation_error));
    }

    Ok(response)
}

#[cfg(test)]
fn parse_start_stream(bytes: &[u8]) -> Result<E2bExecOutput, OperationError> {
    let mut decoder = ConnectStartStreamDecoder::default();
    decoder
        .push(bytes)
        .and_then(|()| decoder.finish())
        .map_err(|failure| OperationError::Transport {
            message: failure.message,
        })
}

fn connect_envelope(payload: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(payload.len() + 5);
    framed.push(0);
    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    framed.extend_from_slice(payload);
    framed
}

#[derive(Default)]
struct StartStreamCollector {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    exit_code: Option<i32>,
    signal: Option<&'static str>,
    process_error: bool,
    completed: bool,
}

impl StartStreamCollector {
    fn guard_exited_cleanly(&self) -> bool {
        self.completed && self.signal.is_none() && self.exit_code == Some(0)
    }

    fn apply(&mut self, response: StartResponse) -> Result<(), E2bFailure> {
        match response.event {
            Some(ProcessEvent {
                data: Some(data), ..
            }) => {
                if let Some(chunk) = data.stdout {
                    self.stdout.extend(decode_stream_chunk("stdout", &chunk)?);
                }
                if let Some(chunk) = data.stderr {
                    self.stderr
                        .extend(decode_stream_chunk("stderr", chunk.as_str())?);
                }
                if let Some(chunk) = data.pty {
                    self.stdout.extend(decode_stream_chunk("pty", &chunk)?);
                }
            }
            Some(ProcessEvent { end: Some(end), .. }) => {
                self.signal = end.status.as_deref().and_then(|status| {
                    status
                        .starts_with("signal:")
                        .then(|| supervisor_signal(status).unwrap_or("unknown"))
                });
                self.exit_code = end
                    .exit_code
                    .or_else(|| end.status.as_deref().and_then(parse_status_exit_code));
                if end.exited == Some(false) && self.exit_code.is_some_and(|code| code >= 0) {
                    self.exit_code = None;
                }
                self.process_error = end.error.is_some_and(|error| {
                    !error.trim().is_empty()
                        && parse_status_exit_code(&error)
                            .is_none_or(|code| Some(code) != self.exit_code)
                });
                self.completed = true;
            }
            _ => {}
        }
        Ok(())
    }

    fn into_output(self) -> E2bExecOutput {
        E2bExecOutput {
            stdout: self.stdout,
            stderr: self.stderr,
            exit_code: self.exit_code,
            timed_out: false,
        }
    }
}

#[derive(Default)]
struct ConnectStartStreamDecoder {
    mode: Option<StreamMode>,
    buffer: Vec<u8>,
    collector: StartStreamCollector,
    ready: bool,
    ready_fragment: usize,
    reported: Option<(usize, usize)>,
}

#[derive(Clone, Copy)]
enum StreamMode {
    Framed,
    PlainJson,
}

impl ConnectStartStreamDecoder {
    fn push(&mut self, bytes: &[u8]) -> Result<(), E2bFailure> {
        self.buffer.extend_from_slice(bytes);
        if self.mode.is_none() {
            let Some(first) = self
                .buffer
                .iter()
                .copied()
                .find(|byte| !byte.is_ascii_whitespace())
            else {
                return Ok(());
            };
            self.mode = Some(if first == b'{' {
                StreamMode::PlainJson
            } else {
                StreamMode::Framed
            });
        }
        if matches!(self.mode, Some(StreamMode::Framed)) {
            self.drain_frames()?;
        }
        Ok(())
    }

    fn drain_frames(&mut self) -> Result<(), E2bFailure> {
        loop {
            if self.buffer.len() < 5 {
                return Ok(());
            }
            let flags = self.buffer[0];
            let len = u32::from_be_bytes([
                self.buffer[1],
                self.buffer[2],
                self.buffer[3],
                self.buffer[4],
            ]) as usize;
            if self.buffer.len().saturating_sub(5) < len {
                return Ok(());
            }
            let payload = self.buffer[5..5 + len].to_vec();
            self.buffer.drain(..5 + len);
            if flags & 0x02 != 0 {
                parse_end_stream_payload(payload.as_slice())?;
                return Err(E2bFailure::body_interrupted(
                    "Connect stream ended without process exit receipt",
                ));
            }
            if flags & 0x01 != 0 {
                return Err(E2bFailure::protocol(
                    "compressed e2b process stream frames are not supported",
                ));
            }
            if payload.is_empty() {
                continue;
            }
            let response =
                serde_json::from_slice::<StartResponse>(payload.as_slice()).map_err(|error| {
                    E2bFailure::protocol(format!(
                        "failed to decode e2b process stream event: {error}"
                    ))
                })?;
            self.collector.apply(response)?;
            if self.collector.completed {
                // Data after End cannot change the command receipt.
                self.buffer.clear();
                return Ok(());
            }
        }
    }

    fn finish_transport(&mut self) -> Result<(), E2bFailure> {
        match self.mode {
            Some(StreamMode::PlainJson) => {
                let response =
                    serde_json::from_slice::<StartResponse>(&self.buffer).map_err(|error| {
                        E2bFailure::protocol(format!(
                            "failed to decode e2b process response: {error}"
                        ))
                    })?;
                self.collector.apply(response)?;
            }
            Some(StreamMode::Framed) if !self.buffer.is_empty() => {
                return Err(E2bFailure::body_interrupted(
                    "truncated e2b process stream frame",
                ));
            }
            _ => {}
        }
        if !self.collector.completed {
            return Err(E2bFailure::body_interrupted(
                "e2b process stream ended without process exit receipt",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn finish(&mut self) -> Result<E2bExecOutput, E2bFailure> {
        self.finish_transport()?;
        Ok(std::mem::take(&mut self.collector).into_output())
    }

    fn reset_transport(&mut self, prefix: &[u8]) {
        if !self.ready && prefix.starts_with(&self.collector.stdout) {
            self.ready_fragment = self.collector.stdout.len();
        }
        self.mode = None;
        self.buffer.clear();
        self.collector.completed = false;
    }

    fn strip_guard_prefix(&mut self, prefix: &[u8]) {
        if self.ready {
            return;
        }
        let stdout = &mut self.collector.stdout;
        // Connect can continue a split Ready, replay it, or skip straight
        // to command output. Discard only the fragment from the old stream.
        if self.ready_fragment > 0 && !prefix.starts_with(stdout) && !stdout.starts_with(prefix) {
            stdout.drain(..self.ready_fragment);
            self.ready_fragment = 0;
        }
        if stdout.starts_with(prefix) {
            stdout.drain(..prefix.len());
            self.ready = true;
        }
    }

    fn report_progress(&mut self, prefix: &[u8], report: &CommandProgress) {
        // Connect may resume after Ready. Keep transport readiness separate
        // from observing the first real output, including stderr alone.
        let (out, err) = self.reported.unwrap_or_default();
        let stdout = &self.collector.stdout;
        let mut visible = stdout.len();
        // A lone 0x01 is valid binary output. Count it immediately, but
        // still recognize a receipt if the marker continues in the next frame.
        let start = out.saturating_sub(1);
        if let Some(pos) = stdout[start..].iter().rposition(|&byte| byte == 1) {
            let marker = start + pos;
            let tail = &stdout[marker + 1..];
            if !tail.is_empty() && (tail.starts_with(&prefix[1..]) || prefix[1..].starts_with(tail))
            {
                visible = marker.max(out);
            }
        }
        if !self.ready && prefix.starts_with(&stdout[..visible]) {
            visible = 0;
        }
        let stderr = self.collector.stderr.len();
        let added = (visible - out) + (stderr - err);
        if self.reported.is_none() {
            if !self.ready && added == 0 {
                return;
            }
            report(CommandEvent::Started);
        }
        if added > 0 {
            report(CommandEvent::Output(added));
        }
        self.reported = Some((visible, stderr));
    }

    fn receipt(&self, prefix: &[u8]) -> Option<(Option<i32>, bool, bool, usize, bool)> {
        let stdout = &self.collector.stdout;
        let mut prefix = prefix.to_vec();
        prefix[0] = 1;
        let data = stdout.strip_suffix(b"\0")?;
        let pos = data
            .windows(prefix.len())
            .rposition(|window| window == prefix)?;
        let payload = &data[pos + prefix.len()..];
        let (raw_code, timed_out, out, err, stopped) =
            serde_json::from_slice::<(Option<i32>, bool, usize, usize, bool)>(payload).ok()?;
        let code = raw_code.map(crate::process_group::shell_exit_code);
        Some((
            code,
            timed_out,
            out == pos && err == self.collector.stderr.len(),
            pos,
            stopped,
        ))
    }

    fn interruption(&self, prefix: &[u8], mut message: String) -> E2bExecFailure {
        let receipt = self.receipt(prefix);
        if let Some(code) = self.collector.exit_code {
            use std::fmt::Write;
            let _ = write!(message, "; guard_exit_code={code}");
        }
        let (exit_code, timed_out, _, end, _) = receipt.unwrap_or_else(|| {
            let end = if !self.ready && prefix.starts_with(&self.collector.stdout) {
                0
            } else {
                self.collector.stdout.len()
            };
            (None, false, false, end, false)
        });
        if self.collector.process_error {
            message.push_str("; envd reported a process error");
        }
        if let Some(signal) = self.collector.signal {
            message.push_str("; envd process signal: ");
            message.push_str(signal);
        }
        interrupted_output(
            message,
            ExecResult {
                stdout: self.collector.stdout[..end].to_vec(),
                stderr: self.collector.stderr.clone(),
                exit_code,
                timed_out,
            },
            receipt.map(|receipt| receipt.1),
        )
    }

    #[cfg(test)]
    fn into_interrupted(self, failure: E2bFailure) -> E2bExecFailure {
        E2bExecFailure::interrupted(failure, self.collector.stdout, self.collector.stderr)
    }
}

fn decode_stream_chunk(label: &str, value: &str) -> Result<Vec<u8>, E2bFailure> {
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .map_err(|error| {
            E2bFailure::protocol(format!(
                "failed to decode e2b process {label} chunk: {error}"
            ))
        })
}

fn parse_status_exit_code(status: &str) -> Option<i32> {
    let status = status.trim();
    status
        .strip_prefix("exit status ")
        .and_then(|value| value.trim().parse::<i32>().ok())
}

fn supervisor_signal(status: &str) -> Option<&'static str> {
    let name = status.strip_prefix("signal: ")?;
    let name = name.strip_suffix(" (core dumped)").unwrap_or(name);
    // Only retain known signal labels from the process status, never raw envd text.
    [
        "hangup",
        "interrupt",
        "quit",
        "illegal instruction",
        "trace/breakpoint trap",
        "aborted",
        "bus error",
        "floating point exception",
        "killed",
        "segmentation fault",
        "broken pipe",
        "alarm clock",
        "terminated",
        "bad system call",
    ]
    .into_iter()
    .find(|known| *known == name)
}

fn parse_end_stream_payload(payload: &[u8]) -> Result<(), E2bFailure> {
    if payload.is_empty() {
        return Ok(());
    }
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        return Ok(());
    };
    if let Some(error) = value.get("error").filter(|value| !value.is_null()) {
        return Err(E2bFailure::from_connect_end(error));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct StartResponse {
    event: Option<ProcessEvent>,
}

#[derive(Debug, Deserialize)]
struct ProcessEvent {
    data: Option<DataEvent>,
    end: Option<EndEvent>,
}

#[derive(Debug, Deserialize)]
struct DataEvent {
    stdout: Option<String>,
    stderr: Option<String>,
    pty: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EndEvent {
    exited: Option<bool>,
    exit_code: Option<i32>,
    status: Option<String>,
    error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::e2b::backend::E2bLifecycle;
    use base64::Engine;
    use platform_contracts_operation::BackendPath;
    use std::sync::Mutex;

    fn exec_with_default_shell(default_shell: Option<&str>) -> E2bExec {
        E2bExec::new(Arc::new_cyclic(|self_weak| E2bBackendState {
            backend_id: "e2b:test".to_string(),
            api_base: "https://api.e2b.test".to_string(),
            api_key: "test-key".to_string(),
            sandbox_id: "sandbox-test".to_string(),
            sandbox_domain: "e2b.test".to_string(),
            envd_access_token: None,
            envd_port: 49_983,
            envd_scheme: "https".to_string(),
            workspace_root: BackendPath("/home/user/workspace".to_string()),
            home_dir: Some(BackendPath("/home/user".to_string())),
            temp_root: BackendPath("/tmp".to_string()),
            default_shell: default_shell.map(str::to_string),
            username: None,
            envd_file_upload_multipart: false,
            http: reqwest::Client::new(),
            lifecycle: Mutex::new(E2bLifecycle::default()),
            execution: Default::default(),
            timeout_secs: 3600,
            activity_refresh_throttle: std::time::Duration::from_secs(
                platform_deployment::limits::DEFAULT_E2B_REFRESH_SECS,
            ),
            last_refresh: tokio::sync::Mutex::new(Some(Instant::now())),
            lease_changed: Default::default(),
            lease_failure: Default::default(),
            self_weak: self_weak.clone(),
        }))
    }

    fn exec_request(command: &str) -> ExecRequest {
        ExecRequest {
            command: command.to_string(),
            args: Vec::new(),
            shell: None,
            cwd: Some(BackendPath("/home/user/workspace".to_string())),
            timeout_ms: None,
            env: None,
            ..Default::default()
        }
    }

    #[test]
    fn direct_process_preserves_args_despite_configured_default_shell() {
        let exec = exec_with_default_shell(Some("/bin/sh"));
        let mut request = exec_request("rg");
        request.args = vec!["W\\s*=".to_string(), ".".to_string()];
        request.timeout_ms = Some(2_500);
        request.env = Some(vec![("LC_ALL".to_string(), "C".to_string())]);

        let process = exec
            .build_start_process(request)
            .expect("direct request should be supported");

        assert_eq!(exec.default_shell(), Some("/bin/sh"));
        assert_eq!(process.execution_timeout_ms, Some(2_500));
        assert_eq!(process.cmd, "rg");
        assert_eq!(process.args, ["W\\s*=", "."]);
        assert_eq!(process.cwd.as_deref(), Some("/home/user/workspace"));
        assert_eq!(process.env.get("LC_ALL").map(String::as_str), Some("C"));
    }

    fn framed_payloads(payloads: &[&[u8]]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for payload in payloads {
            bytes.push(0);
            bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            bytes.extend_from_slice(payload);
        }
        bytes
    }

    fn data_frame(channel: &str, bytes: &[u8]) -> Result<Vec<u8>, E2bExecFailure> {
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        let data = json!({"event":{"data":{channel:encoded}}});
        Ok(framed_payloads(&[data.to_string().as_bytes()]))
    }

    #[tokio::test]
    async fn binary_output_advances_progress_before_the_next_frame() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let report: CommandProgress = Arc::new(move |event| tx.send(event).unwrap());
        let mut decoder = ConnectStartStreamDecoder::default();
        let prefix = b"\0GUARD\0";
        let progress = Some(report);
        let (input, mut stream) = futures::channel::mpsc::unbounded();
        input.unbounded_send(data_frame("stdout", prefix)).unwrap();
        read_process(&mut stream, &mut decoder, prefix, true, &progress)
            .await
            .unwrap();
        assert!(matches!(rx.try_recv(), Ok(CommandEvent::Started)));
        let read = read_process(stream, &mut decoder, prefix, false, &progress);
        tokio::pin!(read);
        for bytes in [b"\x01".as_slice(), b"done"] {
            input.unbounded_send(data_frame("stdout", bytes)).unwrap();
            assert!(futures::poll!(&mut read).is_pending());
            assert!(matches!(rx.try_recv(), Ok(CommandEvent::Output(n)) if n == bytes.len()));
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn reconnect_without_ready_counts_only_command_output() {
        let prefix = b"\0GUARD\0";
        for (channel, partial_ready) in [
            (Some("stdout"), false),
            (Some("stderr"), false),
            (None, false),
            (Some("stdout"), true),
        ] {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let report: CommandProgress = Arc::new(move |event| tx.send(event).unwrap());
            let progress = Some(report);
            let mut decoder = ConnectStartStreamDecoder::default();
            if partial_ready {
                let start = futures::stream::iter([data_frame("stdout", b"\0GU")]);
                assert!(read_process(start, &mut decoder, prefix, true, &progress)
                    .await
                    .is_err());
                decoder.reset_transport(prefix);
            }
            let mut frames = vec![];
            if let Some(stream) = channel {
                frames.push(data_frame(stream, b"ab"));
                frames.push(data_frame(stream, b"c"));
            }
            frames.push(data_frame("stdout", b"\x01GU"));
            frames.push(data_frame("stdout", b"ARD\0[0,false,0,0,false]\0"));
            frames.push(Ok(framed_payloads(&[
                br#"{"event":{"end":{"exitCode":0}}}"#,
            ])));
            read_process(
                futures::stream::iter(frames),
                &mut decoder,
                prefix,
                false,
                &progress,
            )
            .await
            .unwrap();
            if channel.is_some() {
                assert!(matches!(rx.try_recv(), Ok(CommandEvent::Started)));
                assert!(matches!(rx.try_recv(), Ok(CommandEvent::Output(2))));
                assert!(matches!(rx.try_recv(), Ok(CommandEvent::Output(1))));
            }
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn parses_frames_split_at_every_chunk_boundary() {
        let stdout = base64::engine::general_purpose::STANDARD.encode("split output");
        let event = format!(r#"{{"event":{{"data":{{"stdout":"{stdout}"}}}}}}"#);
        let end = r#"{"event":{"end":{"exitCode":0}}}"#;
        let bytes = framed_payloads(&[event.as_bytes(), end.as_bytes()]);

        let mut decoder = ConnectStartStreamDecoder::default();
        for byte in &bytes {
            decoder.push(std::slice::from_ref(byte)).unwrap();
        }
        let output = decoder.finish().unwrap();
        assert_eq!(output.stdout, b"split output");
        assert_eq!(output.exit_code, Some(0));
    }

    #[test]
    fn interrupted_operation_error_carries_partial_output_and_state() {
        let stdout = base64::engine::general_purpose::STANDARD.encode("partial");
        let event = format!(r#"{{"event":{{"data":{{"stdout":"{stdout}"}}}}}}"#);
        let bytes = framed_payloads(&[event.as_bytes()]);
        let mut decoder = ConnectStartStreamDecoder::default();
        decoder.push(bytes.as_slice()).expect("event parses");

        let error = decoder
            .into_interrupted(E2bFailure::body_interrupted("connection reset"))
            .into_operation_error();

        match error {
            OperationError::ExecutionInterrupted {
                stdout,
                stderr,
                state,
                ..
            } => {
                assert_eq!(stdout, b"partial");
                assert!(stderr.is_empty());
                assert_eq!(state, ExecutionState::RunningOrCompleted);
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn exit_metadata_does_not_change_stderr_bytes() {
        let bytes = b"diagnostic\x00\xff";
        let stderr = base64::engine::general_purpose::STANDARD.encode(bytes);
        let code = 7;
        let event = format!(r#"{{"event":{{"data":{{"stderr":"{stderr}"}}}}}}"#);
        let end =
            format!(r#"{{"event":{{"end":{{"exitCode":{code},"error":"exit status {code}"}}}}}}"#);
        let framed = framed_payloads(&[event.as_bytes(), end.as_bytes()]);
        let parsed = parse_start_stream(&framed).unwrap();
        assert_eq!(parsed.stderr, bytes);
        assert_eq!(parsed.exit_code, Some(code));
    }
}
