use crate::{schema, Error};
use platform_agent_support::{
    process::{ControlledChild, ProcessGroup},
    process_group::process_group_exists,
    redact::StreamingRedactor,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    future::{poll_fn, Future},
    process::Stdio,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStderr, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

pub(crate) struct Process {
    child: tokio::sync::Mutex<ControlledChild>,
    pub(crate) pgid: i32,
    confirmed: std::sync::OnceLock<()>,
}

impl Process {
    pub async fn terminate(&self) -> bool {
        let mut child = self.child.lock().await;
        if self.confirmed.get().is_some() {
            return true;
        }
        // reap_group clears its pgid on the first signal. After the leader
        // is reaped the number can be reused, so only probe the original group.
        #[cfg(unix)]
        if child.pgid() == 0 && child.id().is_some() {
            platform_agent_support::process_group::send_sigkill_to_group(self.pgid);
        }
        if !child.reap_group().await || process_group_exists(self.pgid) {
            return false;
        }
        self.confirmed.set(()).is_ok()
    }

    async fn wait(&self) {
        // Child::wait is cancel-safe. Never retain its guard across a pending
        // read, even if the caller stops polling the entire RPC.
        poll_fn(|cx| {
            let Ok(mut child) = self.child.try_lock() else {
                return Poll::Ready(()); // termination owns the child
            };
            let status = std::pin::pin!(child.wait()).poll(cx);
            status.map(drop)
        })
        .await
    }
}

/// A single ACP connection. Drive one request at a time through this transport.
pub struct Wire {
    pub(crate) process: Arc<Process>,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: Option<Stderr>,
    partial: Vec<u8>,
    incoming: VecDeque<Message>,
    disconnected: bool,
    pub(crate) notification: Option<crate::NotificationHandler>,
    pending: Option<u64>,
    next_id: u64,
    pub request_timeout: Option<Duration>,
}

pub enum Message {
    Result(Result<Value, schema::Error>),
    Update(Value),
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
}

impl Wire {
    /// Pass known credential values when capturing stderr. A missing capture
    /// configuration discards stderr at the subprocess boundary.
    pub fn spawn(
        command: &mut Command,
        stderr: Option<(&[&str], Option<usize>)>,
    ) -> std::io::Result<Self> {
        let stderr = stderr.filter(|(secrets, _)| secrets.iter().any(|secret| !secret.is_empty()));
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if stderr.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            });
        let mut child = ControlledChild::spawn(command, ProcessGroup::Own)?;
        let stdin = child.stdin.take().expect("piped ACP stdin");
        let stdout = child.stdout.take().expect("piped ACP stdout");
        let stderr = stderr.map(|(secrets, limit)| {
            Stderr::new(
                child.stderr.take().expect("piped ACP stderr"),
                secrets,
                limit,
            )
        });
        Ok(Self {
            process: Arc::new(Process {
                pgid: child.pgid(),
                child: tokio::sync::Mutex::new(child),
                confirmed: Default::default(),
            }),
            stdin,
            stdout: BufReader::new(stdout),
            stderr,
            partial: Vec::new(),
            incoming: VecDeque::new(),
            disconnected: false,
            notification: None,
            pending: None,
            next_id: 0,
            request_timeout: None,
        })
    }

    pub fn alive(&mut self) -> bool {
        self.process
            .child
            .try_lock()
            .is_ok_and(|mut child| matches!(child.try_wait(), Ok(None)))
    }

    pub fn pid(&self) -> Option<u32> {
        self.process.child.try_lock().ok()?.id()
    }

    pub fn process(&mut self) -> &mut ControlledChild {
        // Only Client shares the process with a session. Its Wire is private.
        Arc::get_mut(&mut self.process).unwrap().child.get_mut()
    }

    pub async fn terminate(&mut self) -> bool {
        let confirmed = self.process.terminate().await;
        if let Some(stderr) = &mut self.stderr {
            stderr.task.abort();
        }
        confirmed
    }

    fn stderr(&self) -> String {
        self.stderr
            .as_ref()
            .map_or_else(String::new, Stderr::snapshot)
    }

    pub fn rpc_error(&self, error: schema::Error) -> Error {
        Error::Rpc {
            error,
            stderr: self.stderr(),
        }
    }

    pub(crate) async fn failed(&mut self, reason: &'static str) -> Error {
        Error::Connection {
            cleanup_confirmed: self.terminate().await,
            reason,
            stderr: self.stderr(),
        }
    }

    pub(crate) async fn finish<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        match result {
            Err(Error::Protocol(reason)) => Err(self.failed(reason).await),
            Err(Error::Timeout { .. }) => Err(Error::Timeout {
                cleanup_confirmed: self.terminate().await,
                stderr: self.stderr(),
            }),
            other => other,
        }
    }

    async fn write(&mut self, message: &Value) -> Result<(), Error> {
        if self.disconnected {
            return Err(Error::Protocol("ACP write failed"));
        }
        let mut line = serde_json::to_vec(message)
            .map_err(|_| Error::Protocol("could not encode ACP message"))?;
        line.push(b'\n');
        let mut remaining = line.as_slice();
        loop {
            tokio::select! {
                biased;
                result = self.stdin.write_all_buf(&mut remaining) => {
                    if result.is_err() {
                        let _ = self.disconnect();
                        return Err(Error::Protocol("ACP write failed"));
                    }
                    return Ok(());
                }
                _ = self.process.wait() => {
                    let _ = self.disconnect();
                    return Err(Error::Protocol("ACP write failed"));
                }
                // A large callback response can fill stdin while the peer is
                // sending notifications. Observe each frame once, in input order.
                frame = Self::read_message(&mut self.stdout, &mut self.partial) => {
                    self.accept_read(frame)?;
                }
            }
        }
    }

    fn accept_read(&mut self, frame: Result<Value, Error>) -> Result<(), Error> {
        frame
            .and_then(|value| self.receive(value))
            .inspect_err(|_| {
                // A malformed frame can share a pipe read with a final notification.
                // Preserve the first error and observe only the already buffered tail.
                let _ = self.disconnect();
            })
    }

    fn receive(&mut self, frame: Value) -> Result<(), Error> {
        let message = Self::classify(frame, self.pending)?;
        if matches!(message, Message::Result(_))
            && self
                .incoming
                .iter()
                .any(|m| matches!(m, Message::Result(_)))
        {
            return Err(Error::Protocol("duplicate ACP response"));
        }
        let notice = match &message {
            Message::Update(params) => Some((schema::CLIENT_METHOD_NAMES.session_update, params)),
            Message::Notification { method, params } => Some((method.as_str(), params)),
            _ => None,
        };
        if let (Some((method, params)), Some(handler)) = (notice, &mut self.notification) {
            if let Some(session) = params["sessionId"].as_str() {
                handler(session, method, params);
            }
        }
        self.incoming.push_back(message);
        Ok(())
    }

    // The reactor may not have observed the last pipe write yet. Consume bytes
    // already in the nonblocking pipe, without waiting for inherited writers.
    fn disconnect(&mut self) -> Result<(), Error> {
        use std::{io::Read, os::fd::AsFd};

        self.disconnected = true;
        let mut bytes = std::mem::take(&mut self.partial);
        bytes.extend_from_slice(self.stdout.buffer());
        if let Ok(fd) = self.stdout.get_ref().as_fd().try_clone_to_owned() {
            let _ = std::fs::File::from(fd).read_to_end(&mut bytes);
        }
        let mut first_error = None;
        for line in bytes.split_inclusive(|b| *b == b'\n') {
            if line.ends_with(b"\n") {
                // Keep looking for complete notices even after a malformed frame.
                if let Err(error) = Self::decode_frame(line).and_then(|frame| self.receive(frame)) {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn read_message(
        stdout: &mut BufReader<ChildStdout>,
        partial: &mut Vec<u8>,
    ) -> Result<Value, Error> {
        loop {
            let available = stdout
                .fill_buf()
                .await
                .map_err(|_| Error::Protocol("ACP read failed"))?;
            if available.is_empty() {
                return Err(Error::Protocol("ACP process closed stdout"));
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let length = newline.map_or(available.len(), |index| index + 1);
            partial.extend_from_slice(&available[..length]);
            stdout.consume(length);
            if newline.is_some() {
                let frame = Self::decode_frame(partial);
                partial.clear();
                return frame;
            }
        }
    }

    fn decode_frame(line: &[u8]) -> Result<Value, Error> {
        let parsed: Value = serde_json::from_slice(line)
            .map_err(|_| Error::Protocol("invalid ACP JSON-RPC frame"))?;
        if parsed["jsonrpc"] != "2.0" {
            return Err(Error::Protocol("unsupported ACP JSON-RPC envelope"));
        }
        Ok(parsed)
    }

    pub async fn request(&mut self, method: &str, params: impl Serialize) -> Result<u64, Error> {
        if self.pending.is_some() {
            return Err(Error::Busy);
        }
        let params = encode_params(params)?;
        self.next_id += 1;
        self.pending = Some(self.next_id);
        self.write(&json!({"jsonrpc":"2.0","id":self.next_id,"method":method,"params":params}))
            .await?;
        Ok(self.next_id)
    }

    pub async fn cancel(&mut self, session: &str) -> Result<(), Error> {
        let notification = schema::CancelNotification::new(schema::SessionId::new(session));
        self.notify(schema::AGENT_METHOD_NAMES.session_cancel, &notification)
            .await
    }

    pub async fn notify(&mut self, method: &str, params: impl Serialize) -> Result<(), Error> {
        let params = encode_params(params)?;
        self.write(&json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await
    }

    pub async fn respond(&mut self, id: Value, reply: Result<Value, Value>) -> Result<(), Error> {
        let response = match reply {
            Ok(result) => json!({"result":result,"id":id,"jsonrpc":"2.0"}),
            Err(error) => json!({"error":error,"id":id,"jsonrpc":"2.0"}),
        };
        self.write(&response).await
    }

    pub async fn next(&mut self, request: u64) -> Result<Message, Error> {
        if !self.disconnected && self.incoming.is_empty() {
            tokio::select! {
                biased;
                frame = Self::read_message(&mut self.stdout, &mut self.partial) => self.accept_read(frame)?,
                _ = self.process.wait() => self.disconnect()?,
            }
        }
        let message = self
            .incoming
            .pop_front()
            .ok_or(Error::Protocol("ACP process exited"))?;
        if matches!(message, Message::Result(_)) {
            if self.pending != Some(request) {
                return Err(Error::Protocol("unexpected ACP response"));
            }
            self.pending = None;
        }
        Ok(message)
    }

    fn classify(mut frame: Value, pending: Option<u64>) -> Result<Message, Error> {
        if frame.get("method").is_none() {
            if pending.is_none()
                || frame["id"].as_u64() != pending
                || frame.get("result").is_some() == frame.get("error").is_some()
            {
                return Err(Error::Protocol("unexpected ACP response"));
            }
            let response = match frame.as_object_mut().unwrap().remove("result") {
                Some(value) => Ok(value),
                None => Err(crate::decode(frame["error"].take())?),
            };
            return Ok(Message::Result(response));
        }
        if frame.get("result").is_some()
            || frame.get("error").is_some()
            || frame
                .get("params")
                .is_some_and(|v| !v.is_object() && !v.is_array())
        {
            return Err(Error::Protocol("invalid ACP request envelope"));
        }
        let method = frame["method"]
            .as_str()
            .ok_or(Error::Protocol("invalid ACP method"))?
            .to_owned();
        let params = frame["params"].take();
        let id = frame.as_object_mut().unwrap().remove("id");
        match id {
            None if method == schema::CLIENT_METHOD_NAMES.session_update => {
                Ok(Message::Update(params))
            }
            None => Ok(Message::Notification { method, params }),
            Some(id) if id.is_string() || id.is_i64() || id.is_u64() => {
                Ok(Message::Request { id, method, params })
            }
            Some(_) => Err(Error::Protocol("invalid ACP callback ID")),
        }
    }

    pub async fn exchange(&mut self, method: &str, params: impl Serialize) -> Result<Value, Error> {
        let duration = self.request_timeout;
        let result = with_timeout(duration, async {
            let id = self.request(method, params).await?;
            loop {
                match self.next(id).await? {
                    Message::Result(result) => {
                        return result.map_err(|error| self.rpc_error(error))
                    }
                    Message::Update(_) | Message::Notification { .. } => {}
                    Message::Request { id, .. } => {
                        self.respond(id, Err(json!(schema::Error::method_not_found())))
                            .await?;
                    }
                }
            }
        })
        .await;
        if self.pending.is_some() {
            self.finish(result).await
        } else {
            result
        }
    }
}

fn encode_params(params: impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(params).map_err(|_| Error::Protocol("could not encode ACP parameters"))
}

pub(crate) async fn with_timeout<T>(
    duration: Option<Duration>,
    work: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match duration {
        Some(duration) => timeout(duration, work).await.map_err(|_| Error::Timeout {
            stderr: String::new(),
            cleanup_confirmed: false,
        })?,
        None => work.await,
    }
}

struct Stderr {
    output: Arc<Mutex<Vec<u8>>>,
    task: JoinHandle<()>,
}

impl Stderr {
    fn new(mut reader: ChildStderr, secrets: &[&str], limit: Option<usize>) -> Self {
        let output = Arc::new(Mutex::new(Vec::new()));
        let capture = Arc::clone(&output);
        let mut redactor = StreamingRedactor::new(secrets);
        let task = tokio::spawn(async move {
            let mut chunk = [0; 4096];
            loop {
                let Ok(count) = reader.read(&mut chunk).await else {
                    break;
                };
                let redacted = if count == 0 {
                    redactor.finish()
                } else {
                    redactor.push(&chunk[..count])
                };
                let mut output = capture.lock().unwrap();
                let available =
                    limit.map_or(redacted.len(), |limit| limit.saturating_sub(output.len()));
                output.extend(redacted.into_iter().take(available));
                if count == 0 {
                    break;
                }
            }
        });
        Self { output, task }
    }

    fn snapshot(&self) -> String {
        String::from_utf8_lossy(&self.output.lock().unwrap()).into_owned()
    }
}

impl Drop for Stderr {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn broken_reply_stops_on_stdout_eof_while_child_keeps_stdin_open() {
        let mut child = Command::new("sh");
        child.args([
            "-c",
            r#"
            read -r prompt
            echo '{"jsonrpc":"2.0","id":7,"method":"fs/read_text_file","params":{}}'
            echo '{"jsonrpc":"2.0","method":"_notice","params":{"sessionId":"s"}}'
            exec 1>&-
            exec sleep 30
        "#,
        ]);
        let mut wire = Wire::spawn(&mut child, None).unwrap();
        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        wire.notification = Some(Box::new(move |_, method, _| {
            send.send(method.to_owned()).unwrap()
        }));
        let id = wire.request("session/prompt", json!({})).await.unwrap();
        assert!(matches!(wire.next(id).await, Ok(Message::Request { .. })));
        let reply = wire.respond(json!(7), Ok(json!({"content":"x".repeat(4 * 1024 * 1024)})));
        assert!(matches!(
            timeout(Duration::from_secs(5), reply).await,
            Ok(Err(Error::Protocol(_)))
        ));
        assert_eq!(notices.try_recv().unwrap(), "_notice");
        assert!(wire.terminate().await);
    }

    #[tokio::test]
    async fn invalid_frame_preserves_error_and_buffered_notices_during_reads_and_writes() {
        for writing in [false, true] {
            for (bad, expected) in [
                ("{", "invalid ACP JSON-RPC frame"),
                (
                    r#"{"jsonrpc":"2.0","method":"_bad","result":{}}"#,
                    "invalid ACP request envelope",
                ),
            ] {
                let mut child = Command::new("python3");
                child.args(["-c", r#"
import os, sys, time
sys.stdin.readline()
if sys.argv[1] == "write":
    print('{"jsonrpc":"2.0","id":7,"method":"fs/read_text_file","params":{}}', flush=True)
    assert sys.stdin.read(1) == "{"
os.write(1, (sys.argv[2] + '\n{"jsonrpc":"2.0","method":"_notice","params":{"sessionId":"s"}}\n{').encode())
time.sleep(30)
"#, if writing {"write"} else {"read"}, bad]);
                let mut wire = Wire::spawn(&mut child, None).unwrap();
                let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
                wire.notification = Some(Box::new(move |_, method, _| {
                    send.send(method.to_owned()).unwrap()
                }));
                let id = wire.request("session/prompt", json!({})).await.unwrap();
                let result = timeout(Duration::from_secs(5), async {
                    if writing {
                        assert!(matches!(wire.next(id).await?, Message::Request { .. }));
                        wire.respond(json!(7), Ok(json!({"content":"x".repeat(4 * 1024 * 1024)})))
                            .await
                    } else {
                        wire.next(id).await.map(drop)
                    }
                })
                .await
                .unwrap();
                assert!(matches!(result, Err(Error::Protocol(reason)) if reason == expected));
                assert_eq!(notices.try_recv().unwrap(), "_notice");
                assert!(notices.try_recv().is_err());
                assert!(wire.terminate().await);
            }
        }
    }

    #[tokio::test]
    async fn malformed_notifications_cannot_update_or_cancel() {
        for method in ["session/update", "$/cancel_request"] {
            let mut child = Command::new("sh");
            child.args(["-c", "read -r prompt; echo \"$1\"", "fixture",
                &json!({"jsonrpc":"2.0","method":method,"params":{"sessionId":"s","requestId":7},"result":{}}).to_string()]);
            let mut wire = Wire::spawn(&mut child, None).unwrap();
            wire.notification = Some(Box::new(|_, _, _| panic!("invalid notification")));
            let id = wire.request("session/prompt", json!({})).await.unwrap();
            assert!(matches!(wire.next(id).await, Err(Error::Protocol(_))));
            assert!(wire.terminate().await);
        }
    }

    #[tokio::test]
    async fn broken_reply_delivers_buffered_session_notifications_in_order() {
        let mut child = Command::new("sh");
        child.args([
            "-c",
            r#"
            read -r prompt
            echo '{"jsonrpc":"2.0","id":7,"method":"fs/read_text_file","params":{}}'
            read -r sync
            echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s"}}'
            echo '{"jsonrpc":"2.0","id":3,"method":"_request","params":{"sessionId":"s"}}'
            echo '{"jsonrpc":"2.0","method":"_invalid","result":{},"params":{"sessionId":"s"}}'
            echo '{"jsonrpc":"2.0","method":"_notice","params":{"sessionId":"s"}}'
        "#,
        ]);
        let mut wire = Wire::spawn(&mut child, None).unwrap();
        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        wire.notification = Some(Box::new(move |session, method, _| {
            assert_eq!(session, "s");
            send.send(method.to_owned()).unwrap();
        }));
        let request = wire.request("session/prompt", json!({})).await.unwrap();
        let Message::Request { id, .. } = wire.next(request).await.unwrap() else {
            panic!("missing callback");
        };
        wire.notify("_sync", json!({})).await.unwrap();
        // Keep the current-thread reactor off the pipe until the first reply
        // hits EPIPE, as happens when the child exits during serialization.
        let start = std::time::Instant::now();
        while wire.process().try_wait().unwrap().is_none() {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(
            wire.respond(id, Ok(json!({}))).await,
            Err(Error::Protocol("ACP write failed"))
        ));
        assert_eq!(notices.try_recv().unwrap(), "session/update");
        assert_eq!(notices.try_recv().unwrap(), "_notice");
        assert!(notices.try_recv().is_err());
    }

    #[tokio::test]
    async fn broken_reply_does_not_wait_for_an_unfinished_frame() {
        let mut child = Command::new("sh");
        child.args([
            "-c",
            r#"
            read -r prompt
            exec 0<&-
            echo '{"jsonrpc":"2.0","id":7,"method":"fs/read_text_file","params":{}}'
            printf '{'
            exec sleep 30
        "#,
        ]);
        let mut wire = Wire::spawn(&mut child, None).unwrap();
        wire.notification = Some(Box::new(|_, _, _| panic!("incomplete notification")));
        let request = wire.request("session/prompt", json!({})).await.unwrap();
        let Message::Request { id, .. } = wire.next(request).await.unwrap() else {
            panic!("missing callback");
        };
        let result = timeout(Duration::from_secs(2), wire.respond(id, Ok(json!({})))).await;
        assert!(matches!(
            result,
            Ok(Err(Error::Protocol("ACP write failed")))
        ));
        assert!(wire.terminate().await);
    }
}
