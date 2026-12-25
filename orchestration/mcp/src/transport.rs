//! The reader never waits for dispatch or for capacity on the response stream.
use super::{rpc_error, McpServer, Progress, RunAction, RunClient, UniqueJson};
use futures::{stream::FuturesUnordered, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

type Call = (Value, Option<oneshot::Receiver<()>>);

pub struct Input {
    requests: mpsc::Sender<Call>,
    output: mpsc::Sender<Value>,
    follows: Vec<(Value, oneshot::Sender<()>)>,
}

pub struct Requests {
    calls: mpsc::Receiver<Call>,
    output: mpsc::Sender<Value>,
}

pub fn channel() -> (Input, Requests, mpsc::Receiver<Value>) {
    let (requests, calls) = mpsc::channel(16);
    let (output, messages) = mpsc::channel(16);
    let input = Input {
        requests,
        output: output.clone(),
        follows: Vec::new(),
    };
    (input, Requests { calls, output }, messages)
}

impl Input {
    pub fn receive(&mut self, bytes: &[u8]) {
        let Ok(UniqueJson(request)) = serde_json::from_slice(bytes) else {
            let _ = self
                .output
                .try_send(rpc_error(Value::Null, -32700, "Parse error"));
            return;
        };
        // Dropping the sender wakes a running follow, or cancels it before its first poll.
        self.follows.retain(|(_, tx)| !tx.is_closed());
        if request["method"] == "notifications/cancelled" {
            self.follows
                .retain(|(id, _)| id != &request["params"]["requestId"]);
            return;
        }
        let cancel = (request["method"] == "tools/call"
            && request["params"]["name"] == RunAction::Follow.name()
            && request.get("id").is_some())
        .then(|| {
            let (tx, rx) = oneshot::channel();
            self.follows.push((request["id"].clone(), tx));
            rx
        });
        if let Err(error) = self.requests.try_send((request, cancel)) {
            if let Some(id) = error.into_inner().0.get("id") {
                let _ = self
                    .output
                    .try_send(rpc_error(id.clone(), -32000, "Server busy"));
            }
        }
    }
}

impl<C: RunClient> McpServer<C> {
    /// Ordinary calls are serial. Follow observations continue during asynchronous calls.
    pub async fn dispatch_requests(&self, Requests { mut calls, output }: Requests) {
        let mut follows = FuturesUnordered::new();
        let mut text_progress = false;
        loop {
            let call = tokio::select! {
                biased;
                _ = follows.next(), if !follows.is_empty() => continue,
                call = calls.recv() => call,
            };
            let Some((request, cancel)) = call else {
                return;
            };
            if calls.is_closed() || output.is_closed() {
                return;
            }
            if let Some(cancel) = cancel {
                let output = output.clone();
                follows.push(async move {
                    tokio::select! {
                        biased;
                        _ = cancel => (),
                        _ = async {
                            if text_progress && Progress::requested(&request) {
                                self.stream(request, output).await;
                            } else if let Some(reply) = self.handle(request).await {
                                let _ = output.send(reply).await;
                            }
                        } => (),
                    }
                });
                continue;
            }
            let ordinary = async {
                let initialize = request["method"] == "initialize";
                let reply = self.handle(request).await;
                if initialize {
                    text_progress = reply
                        .as_ref()
                        .and_then(|r| r["result"]["protocolVersion"].as_str())
                        .is_some_and(|v| v != "2024-11-05");
                }
                if let Some(reply) = reply {
                    let _ = output.send(reply).await;
                }
            };
            tokio::pin!(ordinary);
            loop {
                tokio::select! {
                    _ = follows.next(), if !follows.is_empty() => (),
                    _ = &mut ordinary => break,
                }
            }
        }
    }

    pub async fn serve<R, W>(&self, mut input: R, mut output: W) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let (mut reader, requests, mut messages) = channel();
        let read = async {
            let mut bytes = Vec::new();
            while input.read_until(b'\n', &mut bytes).await? != 0 {
                if !bytes.ends_with(b"\n") {
                    break;
                }
                reader.receive(&bytes);
                bytes.clear();
            }
            Ok(())
        };
        let write = async {
            while let Some(message) = messages.recv().await {
                output.write_all(message.to_string().as_bytes()).await?;
                output.write_all(b"\n").await?;
                output.flush().await?;
            }
            Ok(())
        };
        tokio::select! {
            result = read => result,
            result = write => result,
            _ = self.dispatch_requests(requests) => Ok(()),
        }
    }
}
