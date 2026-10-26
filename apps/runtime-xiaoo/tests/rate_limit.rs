//! Real worker tests against scripted HTTP endpoints.
use agent_runtime_protocol::{
    AgentRuntime, RuntimeEvent, RuntimeExecutionContext, RuntimeStartRequest, RuntimeTurnRequest,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xgovernor_runtime_xiaoo::XiaooRuntime;

#[derive(Clone)]
struct Reply {
    status: u16,
    header: Option<String>,
    body: String,
    hang: bool,
    truncated: bool,
}
impl Reply {
    fn limited(status: u16, header: Option<&str>) -> Self {
        Self {
            status,
            header: header.map(str::to_owned),
            body: json!({"error":{"message":"SENTINEL-BODY"}}).to_string(),
            hang: false,
            truncated: false,
        }
    }
    fn success(api: &str, tool: bool, non_stream: bool, input: u64, output: u64) -> Self {
        let response = if api == "openai-responses" {
            json!({"id":"resp_mock", "status":"completed","output": if tool {json!([{"type":"function_call","id":"fn_mock","call_id":"call_mock","name":"file_read","arguments":"{\"file_path\":\"sample.txt\"}"}])} else {json!([{"type":"message","content":[{"type":"output_text","text":"done"}]}])},"usage":{"input_tokens":input,"output_tokens":output,"total_tokens":input+output}})
        } else {
            json!({"id":"chat_mock", "object":"chat.completion", "created":1,"model":"mock", "choices":[{"index":0,"message":if tool {json!({"role":"assistant","content":null,"tool_calls":[{"id":"call_mock","type":"function","function":{"name":"file_read","arguments":"{\"file_path\":\"sample.txt\"}"}}]})} else {json!({"role":"assistant","content":"done"})}, "finish_reason":if tool {"tool_calls"} else {"stop"}}],"usage":{"prompt_tokens":input,"completion_tokens":output,"total_tokens":input+output}})
        };
        let body = if !non_stream {
            if api == "openai-responses" {
                format!(
                    "data: {}\n\n",
                    json!({"type":"response.completed","response":response})
                )
            } else {
                let mut delta = response["choices"][0]["message"].clone();
                if tool {
                    delta["tool_calls"][0]["index"] = json!(0);
                }
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({"id":"chat_mock","object":"chat.completion.chunk","created":1,"model":"mock","choices":[{"index":0,"delta":delta,"finish_reason":if tool {"tool_calls"} else {"stop"}}],"usage":response["usage"]})
                )
            }
        } else {
            response.to_string()
        };
        Self {
            status: 200,
            header: None,
            body,
            hang: false,
            truncated: false,
        }
    }
}
#[derive(Clone)]
struct Endpoint {
    base: String,
    requests: Arc<Mutex<Vec<Value>>>,
    task: Arc<tokio::task::JoinHandle<()>>,
    started: Instant,
    terminal_at_ms: Arc<AtomicU64>,
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        if Arc::strong_count(&self.task) == 1 {
            self.task.abort();
        }
    }
}
impl Endpoint {
    async fn new(replies: Vec<Reply>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/SENTINEL-URL/v1", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let records = requests.clone();
        let start = Instant::now();
        let task = tokio::spawn(async move {
            let mut index = 0usize;
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut data = Vec::new();
                let mut buf = [0; 4096];
                let end = loop {
                    let n = socket.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break None;
                    }
                    data.extend_from_slice(&buf[..n]);
                    if let Some(pos) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break Some(pos + 4);
                    }
                };
                let Some(end) = end else { continue };
                let headers = String::from_utf8_lossy(&data[..end]);
                let length: usize = headers
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse().unwrap())
                    })
                    .unwrap();
                while data.len() < end + length {
                    let n = socket.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    data.extend_from_slice(&buf[..n]);
                }
                let body = String::from_utf8(data[end..end + length].to_vec()).unwrap();
                records
                    .lock()
                    .unwrap()
                    .push(json!({"at_ms": start.elapsed().as_millis() as u64,"body":body}));
                let reply = replies[index.min(replies.len() - 1)].clone();
                index += 1;
                if reply.hang {
                    std::future::pending::<()>().await;
                }
                let content_type = if reply.body.starts_with("data:") {
                    "text/event-stream"
                } else {
                    "application/json"
                };
                let header = reply
                    .header
                    .map(|v| format!("Retry-After: {v}\r\n"))
                    .unwrap_or_default();
                let length = reply.body.len() + if reply.truncated { 100 } else { 0 };
                let response = format!("HTTP/1.1 {} Test\r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\nConnection: close\r\n{header}\r\n{}",reply.status,reply.body);
                let _ = socket.write_all(response.as_bytes()).await;
                records.lock().unwrap()[index - 1]["response_at_ms"] =
                    json!(start.elapsed().as_millis() as u64);
            }
        });
        Self {
            base,
            requests,
            task: Arc::new(task),
            started: start,
            terminal_at_ms: Arc::new(AtomicU64::new(0)),
        }
    }
}
struct Session {
    runtime: XiaooRuntime,
    root: tempfile::TempDir,
    id: String,
}
impl Session {
    async fn new(api: &str, base: &str) -> Self {
        Self::try_new(api, base).await.unwrap()
    }
    async fn try_new(api: &str, base: &str) -> Result<Self, agent_runtime_protocol::RuntimeError> {
        std::env::set_var("XGOVERNOR_XIAOO_WORKER", env!("CARGO_BIN_EXE_xiaoo-worker"));
        std::env::set_var("MODEL_RETRY_TEST_KEY", "SENTINEL-KEY");
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("sample.txt"), "tool-result-marker").unwrap();
        let backend = backend::local::local_backend(root.path().into(), None, None, None).unwrap();
        let runtime = XiaooRuntime::new();
        let id = uuid::Uuid::new_v4().to_string();
        let start: RuntimeStartRequest = serde_json::from_value(json!({"runtime_id":id,"conversation_id":"test","sender_id":"test", "workspace":{"workspace_id":"test","root":root.path(),"access":"read_write"}, "llm":{"provider":"gateway","model":"mock","api":api,"api_base":base,"api_key_env":"MODEL_RETRY_TEST_KEY"}, "ext":{"xiaoo":{"backend_id":"local","max_turns":5,"tool_policy":{"allow":["file_read"]},"discovery":{"extensions":false,"skills":false,"prompt_templates":false,"themes":false,"context_files":false}}}})).unwrap();
        runtime
            .start(
                start,
                RuntimeExecutionContext {
                    operation_backend: backend,
                },
            )
            .await?;
        Ok(Self { runtime, root, id })
    }
    async fn collect(&self, endpoint: &Endpoint, label: &str, cancel: bool) -> Vec<RuntimeEvent> {
        let turn_id = uuid::Uuid::new_v4().to_string();
        let request: RuntimeTurnRequest = serde_json::from_value(
            json!({"runtime_id":self.id,"turn_id":turn_id,"text":"Use file_read with file_path sample.txt exactly. You must read this file before replying done."}),
        )
        .unwrap();
        let mut receiver = self.runtime.submit_turn(request).await.unwrap();
        let started = Instant::now();
        if cancel {
            tokio::time::timeout(Duration::from_secs(10), async {
                while endpoint.requests.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.runtime
                .cancel(
                    serde_json::from_value(json!({"runtime_id":self.id,"turn_id":turn_id}))
                        .unwrap(),
                )
                .await
                .unwrap();
        }
        let events = tokio::time::timeout(Duration::from_secs(360), async {
            let mut events = vec![];
            while let Some(event) = receiver.recv().await {
                let terminal = event.is_terminal();
                events.push(event);
                if terminal {
                    endpoint.terminal_at_ms.store(
                        endpoint.started.elapsed().as_millis() as u64,
                        Ordering::Relaxed,
                    );
                    break;
                }
            }
            events
        })
        .await
        .unwrap();
        assert!(events.last().is_some_and(RuntimeEvent::is_terminal));
        if cancel {
            assert!(started.elapsed() < Duration::from_secs(3));
        }
        let elapsed = started.elapsed().as_millis() as u64;
        evidence(
            label,
            json!({"api_base":"local-scripted-endpoint","runtime_id":self.id,"turn_id":turn_id,"events":events,"requests":*endpoint.requests.lock().unwrap(),"elapsed_ms":elapsed,"terminal_at_ms":endpoint.terminal_at_ms.load(Ordering::Relaxed)}),
        );
        let raw = serde_json::to_string(&events).unwrap();
        for marker in ["SENTINEL-KEY", "SENTINEL-URL", "SENTINEL-BODY"] {
            assert!(!raw.contains(marker), "leaked {marker}: {raw}");
        }
        events
    }
    async fn close(self) {
        self.runtime.stop(&self.id).await.unwrap();
        drop(self.root);
    }
}
fn evidence(label: &str, value: Value) {
    if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            std::path::Path::new(&dir).join(format!("{label}.json")),
            serde_json::to_string_pretty(&value).unwrap(),
        )
        .unwrap();
    }
}
fn config(retries: Option<&str>, wait: Option<&str>) {
    for (name, value) in [
        ("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", retries),
        ("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_WAIT_MS", wait),
    ] {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}
fn complete(events: &[RuntimeEvent], input: u64, output: u64) {
    match events.last().unwrap() {
        RuntimeEvent::Completed {
            outcome: session_protocol::SessionTurnOutcome::Complete,
            usage,
        } => {
            assert_eq!(usage.input_tokens, input);
            assert_eq!(usage.output_tokens, output);
            assert_eq!(usage.total_tokens, input + output);
        }
        event => panic!("expected complete: {event:?}"),
    }
}
fn failure(events: &[RuntimeEvent], retryable: bool) -> &agent_runtime_protocol::RuntimeFailure {
    match events.last().unwrap() {
        RuntimeEvent::Failed { error, .. } => {
            assert_eq!(error.retryable, retryable);
            assert_eq!(error.code, "xiaoo_runtime_error");
            let wire: session_protocol::SessionTurnFailure =
                serde_json::from_value(serde_json::to_value(error).unwrap()).unwrap();
            assert_eq!(wire.retryable, retryable);
            error
        }
        event => panic!("expected failure: {event:?}"),
    }
}
fn count(endpoint: &Endpoint, expected: usize) {
    assert_eq!(endpoint.requests.lock().unwrap().len(), expected);
}
fn prompt_failure(endpoint: &Endpoint, events: &[RuntimeEvent], input: u64, output: u64) {
    failure(events, true);
    let terminal = serde_json::to_value(events.last().unwrap()).unwrap();
    assert_eq!(
        terminal["usage"],
        json!({"input_tokens":input,"output_tokens":output,"total_tokens":input+output})
    );
    let requests = endpoint.requests.lock().unwrap();
    let response_at = requests.last().unwrap()["response_at_ms"].as_u64().unwrap();
    let terminal_at = endpoint.terminal_at_ms.load(Ordering::Relaxed);
    assert!(
        terminal_at.saturating_sub(response_at) < 500,
        "terminal at {terminal_at} ms, last response at {response_at} ms"
    );
}
fn intervals(endpoint: &Endpoint) -> Vec<u64> {
    endpoint
        .requests
        .lock()
        .unwrap()
        .windows(2)
        .map(|v| v[1]["at_ms"].as_u64().unwrap() - v[0]["at_ms"].as_u64().unwrap())
        .collect()
}
fn interval(endpoint: &Endpoint, expected: &[u64], header: bool) {
    let values = intervals(endpoint);
    assert_eq!(values.len(), expected.len());
    for (actual, base) in values.into_iter().zip(expected) {
        let jitter = if header { 1000 } else { base / 5 };
        assert!(
            actual + 500 >= *base && actual <= base + jitter + 500,
            "interval {actual}, base {base}"
        );
    }
}
fn identical(endpoint: &Endpoint, left: usize, right: usize) {
    let r = endpoint.requests.lock().unwrap();
    assert_eq!(r[left]["body"], r[right]["body"]);
}
fn diagnostics(events: &[RuntimeEvent], expected: usize, endpoint: &Endpoint) {
    diagnostics_attempts(events, &(1..=expected as u64).collect::<Vec<_>>(), endpoint);
}
fn diagnostics_attempts(events: &[RuntimeEvent], attempts: &[u64], endpoint: &Endpoint) -> u64 {
    let entries: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            RuntimeEvent::Extension { payload, .. }
                if payload["kind"] == "model_rate_limit_retry" =>
            {
                Some(payload)
            }
            _ => None,
        })
        .collect();
    assert_eq!(entries.len(), attempts.len());
    let mut total = 0;
    for (payload, attempt) in entries.into_iter().zip(attempts) {
        assert_eq!(payload["attempt"], *attempt);
        total += payload["wait_ms"].as_u64().unwrap();
        assert_eq!(payload["total_wait_ms"], total);
        assert_eq!(payload["reason"], "rate_limited");
    }
    let sum: u64 = intervals(endpoint).iter().sum();
    assert!(
        sum.abs_diff(total) <= attempts.len() as u64 * 500 + 500,
        "diagnostic {total}, observed {sum}"
    );
    total
}
async fn case(api: &str, label: &str, replies: Vec<Reply>) -> (Endpoint, Vec<RuntimeEvent>) {
    let endpoint = Endpoint::new(replies).await;
    let session = Session::new(api, &endpoint.base).await;
    let events = session
        .collect(&endpoint, &format!("{api}-{label}"), false)
        .await;
    session.close().await;
    (endpoint, events)
}

static TEST_LOCK: Mutex<()> = Mutex::new(());

#[tokio::test]
async fn cancelling_retry_wait_reports_cancelled_and_allows_next_turn() {
    let _guard = TEST_LOCK.lock().unwrap();
    for non_stream in [false, true] {
        if non_stream {
            std::env::set_var("XIAOO_NON_STREAMING", "1");
        } else {
            std::env::remove_var("XIAOO_NON_STREAMING");
        }
        for api in ["openai-responses", "openai-completions"] {
            let endpoint = Endpoint::new(vec![
                Reply::limited(429, Some("30")),
                Reply::success(api, false, non_stream, 2, 1),
            ])
            .await;
            let session = Session::new(api, &endpoint.base).await;
            let events = session
                .collect(&endpoint, &format!("{api}-wait-cancel-{non_stream}"), true)
                .await;
            assert_eq!(
                serde_json::to_value(&events).unwrap(),
                json!([{
                    "kind":"completed","outcome":"cancelled",
                    "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}
                }])
            );
            count(&endpoint, 1);
            tokio::time::sleep(Duration::from_millis(200)).await;
            count(&endpoint, 1);
            let events = session
                .collect(
                    &endpoint,
                    &format!("{api}-after-wait-cancel-{non_stream}"),
                    false,
                )
                .await;
            complete(&events, 2, 1);
            count(&endpoint, 2);
            session.close().await;
        }
    }
    std::env::remove_var("XIAOO_NON_STREAMING");
}

#[tokio::test]
async fn partial_stream_then_sdk_rate_limit_does_not_replay_output() {
    let _guard = TEST_LOCK.lock().unwrap();
    let api = "openai-completions";
    for content in ["text", "reasoning", "tool"] {
        let partial_text = "partial-fragment/".repeat(4);
        let partial_reasoning = "partial-reasoning/".repeat(4);
        let delta = match content {
            "text" => json!({"content":partial_text}),
            "reasoning" => json!({"reasoning_content":partial_reasoning}),
            _ => {
                json!({"tool_calls":[{"index":0,"id":"call_partial","type":"function","function":{"name":"file_read","arguments":"{\"file_path\":\"sample.txt\"}"}}]})
            }
        };
        let mut partial = Reply::success(api, false, false, 100, 50);
        partial.body = format!(
            "data: {}\n\n",
            json!({"id":"partial","object":"chat.completion.chunk","created":1,"model":"mock","choices":[{"index":0,"delta":delta,"finish_reason":null}]})
        );
        partial.truncated = true;
        let endpoint = Endpoint::new(vec![
            Reply::success(api, true, false, 2, 1),
            partial,
            Reply::limited(429, Some("1")),
            Reply::success(api, false, false, 100, 50),
        ])
        .await;
        let session = Session::new(api, &endpoint.base).await;
        let events = session
            .collect(&endpoint, &format!("partial-stream-{content}"), false)
            .await;
        count(&endpoint, 3);
        identical(&endpoint, 1, 2);
        assert!(endpoint.requests.lock().unwrap()[1]["body"]
            .as_str()
            .unwrap()
            .contains("tool-result-marker"));
        assert_eq!(failure(&events, true).details["retry_after_ms"], 1000);
        prompt_failure(&endpoint, &events, 2, 1);
        let tool_summary = format!(
            r#"{{"type":"text","filePath":{},"content":"tool-result-marker","numLines":1,"startLine":1,"totalLines":1}}"#,
            serde_json::to_string(&session.root.path().join("sample.txt")).unwrap()
        );
        let mut expected = vec![
            json!({"kind":"tool_activity","activity_id":"call_mock","phase":"end","name":"file_read","status":"succeeded","summary":tool_summary,"ext":{"xiaoo":{"args_preview":"{\n  \"file_path\": \"sample.txt\"\n}"}}}),
        ];
        if content == "text" {
            expected.push(json!({"kind":"output_delta","stream_id":"assistant","sequence":1,"delta":partial_text}));
        } else if content == "reasoning" {
            expected.push(json!({"kind":"extension","namespace":"xiaoo","payload":{"kind":"reasoning_delta","delta":partial_reasoning}}));
        }
        expected.push(json!({"kind":"failed","error":{"code":"xiaoo_runtime_error","message":"model rate limited","retryable":true,"details":{"retry_after_ms":1000}},"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}));
        // Compare every event, including complete text, reasoning and tool payloads.
        assert_eq!(serde_json::to_value(&events).unwrap(), json!(expected));
        session.close().await;
    }
}

#[tokio::test]
async fn retry_counts_and_backoff_restart_for_each_model_request() {
    let _guard = TEST_LOCK.lock().unwrap();
    config(Some("2"), None);
    for non_stream in [false, true] {
        if non_stream {
            std::env::set_var("XIAOO_NON_STREAMING", "1");
        } else {
            std::env::remove_var("XIAOO_NON_STREAMING");
        }
        for api in ["openai-responses", "openai-completions"] {
            let (endpoint, events) = case(
                api,
                &format!("request-retry-reset-{non_stream}"),
                vec![
                    Reply::limited(429, None),
                    Reply::limited(429, None),
                    Reply::success(api, true, non_stream, 2, 1),
                    Reply::limited(429, None),
                    Reply::limited(429, None),
                    Reply::success(api, false, non_stream, 100, 50),
                ],
            )
            .await;
            count(&endpoint, 6);
            complete(&events, 102, 51);
            interval(&endpoint, &[2000, 4000, 0, 2000, 4000], false);
            for (left, right) in [(0, 1), (1, 2), (3, 4), (4, 5)] {
                identical(&endpoint, left, right);
            }
            assert!(endpoint.requests.lock().unwrap()[3]["body"]
                .as_str()
                .unwrap()
                .contains("tool-result-marker"));
            let total = diagnostics_attempts(&events, &[1, 2, 1, 2], &endpoint);
            assert!((12000..=14400).contains(&total));
        }
    }
    std::env::remove_var("XIAOO_NON_STREAMING");
    config(None, None);
}

#[tokio::test]
async fn retry_wait_budget_spans_successful_model_requests() {
    let _guard = TEST_LOCK.lock().unwrap();
    config(Some("2"), Some("5000"));
    for api in ["openai-responses", "openai-completions"] {
        let (endpoint, events) = case(
            api,
            "turn-wait-budget",
            vec![
                Reply::limited(429, None),
                Reply::success(api, true, false, 2, 1),
                Reply::limited(429, None),
                Reply::limited(429, None),
                Reply::success(api, false, false, 100, 50),
            ],
        )
        .await;
        count(&endpoint, 4);
        let error = failure(&events, true);
        assert!((4000..=4800).contains(&error.details["retry_after_ms"].as_u64().unwrap()));
        interval(&endpoint, &[2000, 0, 2000], false);
        identical(&endpoint, 0, 1);
        identical(&endpoint, 2, 3);
        let total = diagnostics_attempts(&events, &[1, 1], &endpoint);
        assert!((4000..=4800).contains(&total));
        assert!(total < 5000);
        prompt_failure(&endpoint, &events, 2, 1);
    }
    config(None, None);
}

#[tokio::test]
async fn each_model_request_still_has_a_retry_limit() {
    let _guard = TEST_LOCK.lock().unwrap();
    config(Some("1"), None);
    for api in ["openai-responses", "openai-completions"] {
        let (endpoint, events) = case(
            api,
            "request-retry-limit",
            vec![
                Reply::limited(429, Some("1")),
                Reply::success(api, true, false, 2, 1),
                Reply::limited(429, Some("1")),
                Reply::limited(429, Some("1")),
                Reply::success(api, false, false, 100, 50),
            ],
        )
        .await;
        count(&endpoint, 4);
        assert_eq!(failure(&events, true).details["retry_after_ms"], 1000);
        interval(&endpoint, &[1000, 0, 1000], true);
        identical(&endpoint, 0, 1);
        identical(&endpoint, 2, 3);
        diagnostics_attempts(&events, &[1, 1], &endpoint);
    }
    config(None, None);
}

#[tokio::test]
async fn model_error_contract() {
    let _guard = TEST_LOCK.lock().unwrap();
    for api in ["openai-responses", "openai-completions"] {
        for status in [401, 403, 404] {
            let (endpoint, events) = case(
                api,
                &format!("status-{status}"),
                vec![Reply::limited(status, None)],
            )
            .await;
            count(&endpoint, 1);
            let error = failure(&events, false);
            assert_eq!(error.details, Value::Null);
            assert!(
                error.message.contains(if status == 404 {
                    "model not found"
                } else {
                    "model authentication failed"
                }),
                "{}",
                error.message
            );
        }
        for (name, body) in [
            ("parse", "{"),
            (
                "stream",
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
            ),
        ] {
            let (endpoint, events) = case(
                api,
                name,
                vec![Reply {
                    status: 200,
                    header: None,
                    body: body.into(),
                    hang: false,
                    truncated: false,
                }],
            )
            .await;
            count(&endpoint, 1);
            let error = failure(&events, false);
            assert_eq!(error.details, Value::Null);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        drop(listener);
        let session = Session::new(api, &base).await;
        let dummy = Endpoint::new(vec![Reply::limited(500, None)]).await;
        let events = session
            .collect(&dummy, &format!("{api}-connection-refused"), false)
            .await;
        let error = failure(&events, false);
        assert_eq!(error.details, Value::Null);
        session.close().await;
    }
}

#[tokio::test]
async fn throttling_preserves_tool_context_and_metering() {
    let _guard = TEST_LOCK.lock().unwrap();
    // Also exercise non-streaming calls without a separate provider stack.
    for non_stream in [false, true] {
        if non_stream {
            std::env::set_var("XIAOO_NON_STREAMING", "1");
        } else {
            std::env::remove_var("XIAOO_NON_STREAMING");
        }
        for api in ["openai-responses", "openai-completions"] {
            let (endpoint, events) = case(
                api,
                &format!("tool-{non_stream}"),
                vec![
                    Reply::success(api, true, non_stream, 2, 1),
                    Reply::limited(429, Some("1")),
                    Reply::success(api, false, non_stream, 100, 50),
                ],
            )
            .await;
            count(&endpoint, 3);
            identical(&endpoint, 1, 2);
            complete(&events, 102, 51);
            interval(&endpoint, &[0, 1000], true);
            assert!(endpoint.requests.lock().unwrap()[2]["body"]
                .as_str()
                .unwrap()
                .contains("tool-result-marker"));
            assert!(events
                .iter()
                .any(|e| matches!(e, RuntimeEvent::ToolActivity { .. })));
            diagnostics(&events, 1, &endpoint);
        }
    }
    std::env::remove_var("XIAOO_NON_STREAMING");
}

#[tokio::test]
#[ignore = "Full timing sweep; run explicitly against local scripted endpoints"]
async fn throttling_timing_and_bounds() {
    let _guard = TEST_LOCK.lock().unwrap();
    for api in ["openai-responses", "openai-completions"] {
        for (name, status, header, expected) in [
            ("429", 429, Some("1"), 1000),
            (
                "529",
                529,
                None,
                if api == "openai-responses" {
                    2000
                } else {
                    5000
                },
            ),
            ("seconds", 429, Some("3"), 3000),
            ("bad", 429, Some("abc"), 2000),
            ("negative", 429, Some("-1"), 2000),
        ] {
            let (endpoint, events) = case(
                api,
                name,
                vec![
                    Reply::limited(status, header),
                    Reply::success(api, false, false, 2, 1),
                ],
            )
            .await;
            complete(&events, 2, 1);
            count(&endpoint, 2);
            identical(&endpoint, 0, 1);
            interval(
                &endpoint,
                &[expected],
                header.is_some_and(|h| h.parse::<u64>().is_ok())
                    || status == 529 && api == "openai-completions",
            );
            diagnostics(&events, 1, &endpoint);
        }
        let date = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(5));
        let (endpoint, events) = case(
            api,
            "date",
            vec![
                Reply::limited(429, Some(&date)),
                Reply::success(api, false, false, 2, 1),
            ],
        )
        .await;
        complete(&events, 2, 1);
        interval(
            &endpoint,
            &[if api == "openai-responses" {
                4500
            } else {
                2000
            }],
            api == "openai-responses",
        );
        for header in [
            "999999999".to_string(),
            httpdate::fmt_http_date(
                std::time::SystemTime::now() + Duration::from_secs(10 * 365 * 24 * 3600),
            ),
        ] {
            let (endpoint, events) = case(
                api,
                if header == "999999999" {
                    "huge-seconds"
                } else {
                    "huge-date"
                },
                vec![
                    Reply::limited(429, Some(&header)),
                    Reply::success(api, false, false, 2, 1),
                ],
            )
            .await;
            if api == "openai-completions" && header != "999999999" {
                complete(&events, 2, 1);
                interval(&endpoint, &[2000], false);
            } else {
                count(&endpoint, 1);
                assert!(
                    failure(&events, true).details["retry_after_ms"]
                        .as_u64()
                        .unwrap()
                        > 900000
                );
            }
        }
        let (endpoint, events) = case(
            api,
            "backoff",
            vec![
                Reply::limited(429, None),
                Reply::limited(429, None),
                Reply::success(api, false, false, 100, 50),
            ],
        )
        .await;
        complete(&events, 100, 50);
        interval(&endpoint, &[2000, 4000], false);
        diagnostics(&events, 2, &endpoint);
        config(Some("3"), None);
        let (endpoint, events) = case(api, "count-limit", vec![Reply::limited(429, None)]).await;
        count(&endpoint, 4);
        failure(&events, true);
        interval(&endpoint, &[2000, 4000, 8000], false);
        diagnostics(&events, 3, &endpoint);
        config(Some("10"), Some("10000"));
        let (endpoint, events) = case(api, "wait-limit", vec![Reply::limited(429, None)]).await;
        count(&endpoint, 3);
        prompt_failure(&endpoint, &events, 0, 0);
        interval(&endpoint, &[2000, 4000], false);
        config(None, None);
        let (endpoint, events) = case(api, "defaults", vec![Reply::limited(429, Some("1"))]).await;
        count(&endpoint, 11);
        assert_eq!(failure(&events, true).details["retry_after_ms"], 1000);
        diagnostics(&events, 10, &endpoint);
        config(Some("0"), None);
        let (endpoint, events) = case(api, "disabled", vec![Reply::limited(429, Some("1"))]).await;
        count(&endpoint, 1);
        assert_eq!(failure(&events, true).details["retry_after_ms"], 1000);
        config(Some("2"), None);
        let (endpoint, events) = case(api, "exhausted", vec![Reply::limited(429, Some("7"))]).await;
        count(&endpoint, 3);
        assert_eq!(failure(&events, true).details["retry_after_ms"], 7000);
        diagnostics(&events, 2, &endpoint);
        config(None, None);
        for field in ["code", "type"] {
            let mut reply = Reply::limited(429, Some("1"));
            reply.body =
                json!({"error":{field:"insufficient_quota","message":"SENTINEL-BODY"}}).to_string();
            let (endpoint, events) = case(api, &format!("quota-{field}"), vec![reply]).await;
            count(&endpoint, 1);
            assert_eq!(failure(&events, false).details, Value::Null);
        }
        let endpoint = Endpoint::new(vec![
            Reply::limited(
                429,
                if api == "openai-responses" {
                    Some("30")
                } else {
                    None
                },
            ),
            Reply::success(api, false, false, 2, 1),
        ])
        .await;
        let session = Session::new(api, &endpoint.base).await;
        let events = session
            .collect(&endpoint, &format!("{api}-cancel"), true)
            .await;
        assert!(matches!(
            events.last(),
            Some(RuntimeEvent::Completed {
                outcome: session_protocol::SessionTurnOutcome::Cancelled,
                ..
            })
        ));
        count(&endpoint, 1);
        tokio::time::sleep(Duration::from_secs(5)).await;
        count(&endpoint, 1);
        let events = session
            .collect(&endpoint, &format!("{api}-after-cancel"), false)
            .await;
        complete(&events, 2, 1);
        assert!(!events.iter().any(|e|matches!(e,RuntimeEvent::Extension{payload,..}if payload["kind"]=="model_rate_limit_retry")));
        session.close().await;
    }
    config(None, None);
    let mut jobs = vec![];
    for api in ["openai-responses", "openai-completions"] {
        for repeat in 0..5 {
            jobs.push(tokio::spawn(async move {
                let mut replies = vec![Reply::limited(429, None); 6];
                replies.push(Reply::success(api, false, false, 2, 1));
                let (endpoint, events) = case(api, &format!("cap-{repeat}"), replies).await;
                complete(&events, 2, 1);
                count(&endpoint, 7);
                interval(&endpoint, &[2000, 4000, 8000, 16000, 32000, 60000], false);
                diagnostics(&events, 6, &endpoint);
                let waits: Vec<u64> = events.iter().filter_map(|event| match event {
                    RuntimeEvent::Extension { payload, .. } if payload["kind"] == "model_rate_limit_retry" => Some(payload["wait_ms"].as_u64().unwrap()),
                    _ => None,
                }).collect();
                json!({"api":api,"repeat":repeat,"wait_ms":waits,"interval_ms":intervals(&endpoint)})
            }));
        }
    }
    let mut samples = vec![];
    for job in jobs {
        samples.push(job.await.unwrap());
    }
    for api in ["openai-responses", "openai-completions"] {
        let path_samples: Vec<_> = samples
            .iter()
            .filter(|sample| sample["api"] == api)
            .collect();
        assert_eq!(path_samples.len(), 5);
        for tier in 0..5 {
            assert!(
                path_samples
                    .windows(2)
                    .any(|pair| pair[0]["wait_ms"][tier] != pair[1]["wait_ms"][tier]),
                "no wait jitter for {api} tier {tier}"
            );
        }
        assert!(path_samples
            .iter()
            .all(|sample| sample["wait_ms"][5] == 60000));
    }
    evidence("cap-samples", json!(samples));
}

#[tokio::test]
#[ignore = "Three 300 second request timeouts; run explicitly"]
async fn model_request_deadlines() {
    let _guard = TEST_LOCK.lock().unwrap();
    let mut jobs = vec![];
    for api in [
        "openai-responses",
        "openai-completions",
        "anthropic-messages",
    ] {
        jobs.push(tokio::spawn(async move {
            let start = Instant::now();
            let (endpoint, events) = case(
                api,
                "timeout",
                vec![Reply {
                    status: 200,
                    header: None,
                    body: String::new(),
                    hang: true,
                    truncated: false,
                }],
            )
            .await;
            count(&endpoint, 1);
            failure(&events, false);
            assert!(
                start.elapsed() >= Duration::from_secs(299)
                    && start.elapsed() < Duration::from_secs(310)
            );
        }));
    }
    for job in jobs {
        job.await.unwrap();
    }
}

#[tokio::test]
async fn deployment_retry_configuration_is_validated() {
    let _guard = TEST_LOCK.lock().unwrap();
    let endpoint = Endpoint::new(vec![Reply::limited(500, None)]).await;
    let mut records = vec![];
    for (retries, wait) in [
        (Some("-1"), None),
        (Some("1.5"), None),
        (Some("1000000000"), None),
        (None, Some("1000000000000")),
    ] {
        config(retries, wait);
        let error = match Session::try_new("openai-responses", &endpoint.base).await {
            Err(error) => error,
            Ok(session) => {
                session.close().await;
                panic!("invalid configuration accepted");
            }
        };
        assert!(matches!(
            error,
            agent_runtime_protocol::RuntimeError::InvalidRequest { .. }
        ));
        records.push(json!({"retries":retries,"wait_ms":wait,"error":error}));
    }
    for (retries, wait) in [
        (Some("0"), Some("0")),
        (Some("50"), Some("3600000")),
        (None, None),
    ] {
        config(retries, wait);
        Session::try_new("openai-responses", &endpoint.base)
            .await
            .unwrap()
            .close()
            .await;
        records.push(json!({"retries":retries,"wait_ms":wait,"accepted":true}));
    }
    count(&endpoint, 0);
    evidence("deployment-config", json!(records));
    config(None, None);
}

#[tokio::test]
#[ignore = "Opt-in live model test; requires a budgeted local model relay"]
async fn live_model_tool_turns() {
    let _guard = TEST_LOCK.lock().unwrap();
    let base = std::env::var("XGOVERNOR_TEST_MODEL_RELAY").expect("budgeted local model relay");
    let mut sessions = vec![];
    for _ in 0..7 {
        sessions.push(Session::new("openai-completions", &base).await);
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(sessions.len()));
    let mut jobs = vec![];
    for (index, session) in sessions.into_iter().enumerate() {
        let barrier = barrier.clone();
        jobs.push(tokio::spawn(async move {
            let placeholder=Endpoint::new(vec![Reply::limited(500,None)]).await;
            barrier.wait().await;
            let events=session.collect(&placeholder,&format!("live-{index}"),false).await;
            let usage=match events.last().unwrap() {RuntimeEvent::Completed{outcome:session_protocol::SessionTurnOutcome::Complete,usage}=>*usage,event=>panic!("live turn did not complete: {event:?}")};
            assert!(events.iter().any(|event|matches!(event,RuntimeEvent::ToolActivity{status:session_protocol::SessionToolActivityStatus::Succeeded,..})),"live tool did not succeed: {events:?}");
            let retries=events.iter().filter(|event|matches!(event,RuntimeEvent::Extension{payload,..}if payload["kind"]=="model_rate_limit_retry")).count();
            session.close().await;
            (usage.total_tokens,retries)
        }));
    }
    let mut tokens = 0;
    let mut retries = 0;
    for job in jobs {
        let (used, retried) = job.await.unwrap();
        tokens += used;
        retries += retried;
    }
    evidence(
        "live-summary",
        json!({"total_tokens":tokens,"retries":retries}),
    );
    assert!(tokens <= 200000);
    assert!(retries > 0, "live limit was not observed");
}

#[tokio::test]
async fn explicit_zero_response_hint_is_distinct_from_missing_sdk_hint() {
    let _guard = TEST_LOCK.lock().unwrap();
    for (api, header, expected, hint) in [
        ("openai-responses", "0", 0, true),
        ("openai-responses", "Thu, 01 Jan 1970 00:00:00 GMT", 0, true),
        ("openai-completions", "0", 2000, false),
    ] {
        let (endpoint, events) = case(
            api,
            if header == "0" {
                "zero-hint"
            } else {
                "past-date"
            },
            vec![
                Reply::limited(429, Some(header)),
                Reply::success(api, false, false, 2, 1),
            ],
        )
        .await;
        complete(&events, 2, 1);
        count(&endpoint, 2);
        identical(&endpoint, 0, 1);
        interval(&endpoint, &[expected], hint);
        diagnostics(&events, 1, &endpoint);
    }
    config(None, Some("0"));
    let (endpoint, events) = case(
        "openai-responses",
        "zero-wait-budget",
        vec![Reply::limited(429, Some("0"))],
    )
    .await;
    count(&endpoint, 1);
    assert_eq!(failure(&events, true).details["retry_after_ms"], 0);
    config(None, None);
}
