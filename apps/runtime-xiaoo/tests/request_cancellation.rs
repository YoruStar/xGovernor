//! Cancellation while the provider is still producing a response.
use agent_runtime_protocol::{
    AgentRuntime, RuntimeEvent, RuntimeExecutionContext, RuntimeStartRequest, RuntimeTurnRequest,
};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xgovernor_runtime_xiaoo::XiaooRuntime;

#[tokio::test]
async fn cancellation_during_model_requests_preserves_response_accounting() {
    std::env::set_var("XGOVERNOR_XIAOO_WORKER", env!("CARGO_BIN_EXE_xiaoo-worker"));
    std::env::set_var("REQUEST_CANCEL_TEST_KEY", "synthetic-test-key");
    for non_stream in [false, true] {
        if non_stream {
            std::env::set_var("XIAOO_NON_STREAMING", "1");
        } else {
            std::env::remove_var("XIAOO_NON_STREAMING");
        }
        for api in ["openai-responses", "openai-completions"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/v1", listener.local_addr().unwrap());
            let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut data = vec![];
                let mut buf = [0; 4096];
                let end = loop {
                    let n = socket.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    data.extend_from_slice(&buf[..n]);
                    if let Some(pos) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let length: usize = String::from_utf8_lossy(&data[..end])
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse().unwrap())
                    })
                    .unwrap();
                while data.len() < end + length {
                    let n = socket.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    data.extend_from_slice(&buf[..n]);
                }
                let request: Value = serde_json::from_slice(&data[end..end + length]).unwrap();
                seen_tx.send(()).unwrap();
                release_rx.await.unwrap();
                let response = if api == "openai-responses" {
                    json!({"id":"resp_cancel","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"done"}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}})
                } else {
                    json!({"id":"chat_cancel","object":"chat.completion","created":1,"model":"mock","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})
                };
                let body = if non_stream {
                    response.to_string()
                } else if api == "openai-responses" {
                    format!(
                        "data: {}\n\n",
                        json!({"type":"response.completed","response":response})
                    )
                } else {
                    format!(
                        "data: {}\n\ndata: [DONE]\n\n",
                        json!({"id":"chat_cancel","object":"chat.completion.chunk","created":1,"model":"mock","choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}],"usage":response["usage"]})
                    )
                };
                let content_type = if non_stream {
                    "application/json"
                } else {
                    "text/event-stream"
                };
                let response = format!("HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
                socket.write_all(response.as_bytes()).await.unwrap();
                request
            });
            let root = tempfile::tempdir().unwrap();
            let backend =
                backend::local::local_backend(root.path().into(), None, None, None).unwrap();
            let runtime = XiaooRuntime::new();
            let id = uuid::Uuid::new_v4().to_string();
            let start: RuntimeStartRequest = serde_json::from_value(json!({"runtime_id":id,"conversation_id":"cancel-test","sender_id":"test","workspace":{"workspace_id":"test","root":root.path(),"access":"read_write"},"llm":{"provider":"gateway","model":"mock","api":api,"api_base":base,"api_key_env":"REQUEST_CANCEL_TEST_KEY"},"ext":{"xiaoo":{"backend_id":"local","max_turns":5,"discovery":{"extensions":false,"skills":false,"prompt_templates":false,"themes":false,"context_files":false}}}})).unwrap();
            runtime
                .start(
                    start,
                    RuntimeExecutionContext {
                        operation_backend: backend,
                    },
                )
                .await
                .unwrap();
            let turn_id = uuid::Uuid::new_v4().to_string();
            let turn: RuntimeTurnRequest = serde_json::from_value(
                json!({"runtime_id":id,"turn_id":turn_id,"text":"Reply done."}),
            )
            .unwrap();
            let mut receiver = runtime.submit_turn(turn).await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), seen_rx)
                .await
                .unwrap()
                .unwrap();
            let cancelled_at = Instant::now();
            runtime
                .cancel(serde_json::from_value(json!({"runtime_id":id,"turn_id":turn_id})).unwrap())
                .await
                .unwrap();
            let mut events = vec![];
            let early = tokio::time::timeout(Duration::from_millis(400), async {
                while let Some(event) = receiver.recv().await {
                    let terminal = event.is_terminal();
                    events.push(event);
                    if terminal {
                        return;
                    }
                }
                panic!("event channel closed before provider response");
            })
            .await;
            assert!(
                early.is_err(),
                "in-flight request ended before its response: {events:?}"
            );
            release_tx.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(event) = receiver.recv().await {
                    let terminal = event.is_terminal();
                    events.push(event);
                    if terminal {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            assert!(
                matches!(
                    events.last(),
                    Some(RuntimeEvent::Completed {
                        outcome: session_protocol::SessionTurnOutcome::Cancelled,
                        ..
                    })
                ),
                "{events:?}"
            );
            let terminal = serde_json::to_value(events.last().unwrap()).unwrap();
            assert_eq!(
                terminal["usage"],
                json!({"input_tokens":2,"output_tokens":1,"total_tokens":3})
            );
            let output: String = events
                .iter()
                .filter_map(|e| match e {
                    RuntimeEvent::OutputDelta { delta, .. } => Some(delta.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(output, "done");
            let request = server.await.unwrap();
            assert_eq!(request["stream"].as_bool().unwrap_or(false), !non_stream);
            if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(std::path::Path::new(&dir).join(format!("{api}-inflight-cancel-{non_stream}.json")),serde_json::to_string_pretty(&json!({"events":events,"request":request,"cancel_to_terminal_ms":cancelled_at.elapsed().as_millis(),"response_held_after_cancel_ms":400})).unwrap()).unwrap();
            }
            runtime.stop(&id).await.unwrap();
        }
    }
    std::env::remove_var("XIAOO_NON_STREAMING");
}
