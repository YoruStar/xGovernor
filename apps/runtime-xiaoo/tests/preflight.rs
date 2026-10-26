//! Open-time model probes exercised through the application boundary.
use agent_runtime_protocol::AgentRuntime;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xgovernor_core::{
    project_session_error, SecurityContext, SessionApplication, SessionDomainError,
    SessionRepository, SqliteSessionRepository,
};
use xgovernor_manager::{InstanceManager, InstanceManagerConfig};
use xgovernor_runtime_xiaoo::{XiaooRuntime, XiaooSessionEnvironment};

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone)]
struct Reply {
    status: u16,
    header: Option<String>,
    body: String,
    hang: bool,
}
impl Reply {
    fn limited(status: u16, hint: Option<&str>) -> Self {
        Self {
            status,
            header: hint.map(str::to_owned),
            body: json!({"error":{"message":"SENTINEL-BODY"}}).to_string(),
            hang: false,
        }
    }
    fn success(api: &str, input: u64, output: u64, stream: bool) -> Self {
        let response = if api == "openai-responses" {
            json!({"id":"resp_mock","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"done"}]}],"usage":{"input_tokens":input,"output_tokens":output,"total_tokens":input+output}})
        } else {
            json!({"id":"chat_mock","object":"chat.completion","created":1,"model":"mock","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":input,"completion_tokens":output,"total_tokens":input+output}})
        };
        let body = if stream {
            format!(
                "data: {}\n\n",
                json!({"type":"response.completed","response":response})
            )
        } else {
            response.to_string()
        };
        Self {
            status: 200,
            header: None,
            body,
            hang: false,
        }
    }
}
struct Endpoint {
    base: String,
    replies: Arc<Mutex<Vec<Reply>>>,
    requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
    children: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.task.abort();
        for child in self.children.lock().unwrap().iter() {
            child.abort();
        }
    }
}
impl Endpoint {
    async fn new(replies: Vec<Reply>) -> Self {
        Self::build(replies, false).await
    }
    async fn build(replies: Vec<Reply>, concurrent: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/SENTINEL-URL/v1", listener.local_addr().unwrap());
        let replies = Arc::new(Mutex::new(replies));
        let responses = replies.clone();
        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let records = requests.clone();
        let children = Arc::new(Mutex::new(Vec::new()));
        let tasks = children.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let start = Instant::now();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let records = records.clone();
                let responses = responses.clone();
                let barrier = barrier.clone();
                let child = tokio::spawn(async move {
                    let mut data = Vec::new();
                    let mut buf = [0; 4096];
                    let end = loop {
                        let n = socket.read(&mut buf).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        data.extend_from_slice(&buf[..n]);
                        if let Some(p) = data.windows(4).position(|v| v == b"\r\n\r\n") {
                            break p + 4;
                        }
                    };
                    let header = String::from_utf8_lossy(&data[..end]);
                    let length: usize = header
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
                            return;
                        }
                        data.extend_from_slice(&buf[..n]);
                    }
                    let body = String::from_utf8(data[end..end + length].to_vec()).unwrap();
                    let index = {
                        let mut records = records.lock().unwrap();
                        let i = records.len();
                        records
                            .push(json!({"at_ms":start.elapsed().as_millis() as u64,"body":body}));
                        i
                    };
                    let reply = {
                        let responses = responses.lock().unwrap();
                        responses[index.min(responses.len() - 1)].clone()
                    };
                    if concurrent && index < 8 {
                        barrier.wait().await;
                        if index < 6 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                    if reply.hang {
                        let _ = socket.read(&mut buf).await;
                        return;
                    }
                    records.lock().unwrap()[index]["status"] = json!(reply.status);
                    records.lock().unwrap()[index]["retry_after"] = json!(reply.header);
                    let header = reply
                        .header
                        .map(|v| format!("Retry-After: {v}\r\n"))
                        .unwrap_or_default();
                    let content_type = if reply.body.starts_with("data:") {
                        "text/event-stream"
                    } else {
                        "application/json"
                    };
                    let response=format!("HTTP/1.1 {} Test\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n{header}\r\n{}",reply.status,reply.body.len(),reply.body);
                    socket.write_all(response.as_bytes()).await.unwrap();
                    records.lock().unwrap()[index]["response_at_ms"] =
                        json!(start.elapsed().as_millis() as u64);
                });
                tasks.lock().unwrap().push(child);
            }
        });
        Self {
            base,
            replies,
            requests,
            task,
            children,
        }
    }
    fn samples(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
    async fn wait_requests(&self, n: usize) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while self.samples().len() < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
struct Ids;
impl xgovernor_core::RuntimeIdGenerator for Ids {
    fn next_runtime_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl xgovernor_core::TurnIdGenerator for Ids {
    fn next_turn_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl xgovernor_core::Clock for Ids {
    fn now_ms(&self) -> u64 {
        1
    }
}
struct Fixture {
    app: SessionApplication,
    manager: Arc<InstanceManager>,
    records: Arc<SqliteSessionRepository>,
    runtime: Arc<XiaooRuntime>,
    _root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        Self::build(false)
    }
    fn build(tenant: bool) -> Self {
        std::env::set_var("XGOVERNOR_XIAOO_WORKER", env!("CARGO_BIN_EXE_xiaoo-worker"));
        std::env::set_var("MODEL_PREFLIGHT_TEST_KEY", "SENTINEL-KEY");
        let root = tempfile::tempdir().unwrap();
        let runtime = Arc::new(XiaooRuntime::new());
        let provider = Arc::new(backend::local::LocalProvider::new());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            provider_protocol::ProviderKind("local".into()),
            InstanceManagerConfig::new(20, 1024),
        ));
        let records = Arc::new(
            SqliteSessionRepository::open(&root.path().join("sessions.db"))
                .unwrap()
                .with_joint_transactions(),
        );
        let environment =
            XiaooSessionEnvironment::new(root.path().to_str().unwrap(), ["local".into()]);
        let environment: Arc<dyn xgovernor_core::SessionEnvironmentNormalizer> = if tenant {
            Arc::new(TenantEnvironment(environment))
        } else {
            Arc::new(environment)
        };
        let app = SessionApplication::new(
            runtime.clone(),
            [("local".into(), manager.clone())].into_iter().collect(),
            records.clone(),
            Arc::new(Ids),
            Arc::new(Ids),
            environment,
            Arc::new(Ids),
        );
        Self {
            app,
            manager,
            records,
            runtime,
            _root: root,
        }
    }
    fn request(&self, api: &str, base: &str, id: &str) -> session_protocol::SessionOpenRequest {
        serde_json::from_value(json!({"runtime_id":id,"runtime_kind":"xiaoo","conversation_id":"test","sender_id":"test","llm":{"provider":"gateway","model":"mock","api":api,"api_base":base,"api_key_env":"MODEL_PREFLIGHT_TEST_KEY"},"ext":{"xiaoo":{"backend_id":"local","tool_policy":{"allow":[]},"discovery":{"extensions":false,"skills":false,"prompt_templates":false,"themes":false,"context_files":false}}}})).unwrap()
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
fn config(retries: &str, wait: &str) {
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", retries);
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_WAIT_MS", wait);
}
fn safe(value: &Value) {
    let text = value.to_string();
    for marker in ["SENTINEL-KEY", "SENTINEL-URL", "SENTINEL-BODY"] {
        assert!(!text.contains(marker), "{text}");
    }
}
fn error_json(error: &SessionDomainError) -> Value {
    let wire = project_session_error(error.clone());
    let value = serde_json::to_value(&wire).unwrap();
    safe(&value);
    let decoded: session_protocol::SessionWireError =
        serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded.http_status(), wire.http_status());
    assert_eq!(value.as_object().unwrap().len(), 2);
    let diagnostic = json!({"app_debug":format!("{error:?}"),"wire":value,"http_status":wire.http_status(),"http_body":serde_json::to_string(&wire).unwrap()});
    safe(&diagnostic);
    diagnostic
}
async fn failure(
    f: &Fixture,
    api: &str,
    label: &str,
    reply: Reply,
    expected: &str,
    min_count: usize,
    max_count: usize,
) -> Value {
    let ep = Endpoint::new(vec![reply]).await;
    let start = Instant::now();
    let error = f
        .app
        .open(
            &SecurityContext::admin("test"),
            f.request(api, &ep.base, label),
        )
        .await
        .unwrap_err();
    let elapsed = start.elapsed().as_millis() as u64;
    let value = error_json(&error);
    assert_eq!(value["wire"]["code"], expected, "{value}");
    assert!(
        (min_count..=max_count).contains(&ep.samples().len()),
        "{:?}",
        ep.samples()
    );
    assert_eq!(f.manager.global_active_count(), 0);
    assert!(f.records.get(label).await.unwrap().is_none());
    let result = json!({"error":value,"requests":ep.samples(),"elapsed_ms":elapsed});
    evidence(&format!("{api}-{label}"), result.clone());
    result
}

async fn success_case(
    f: &Fixture,
    api: &str,
    label: &str,
    replies: Vec<Reply>,
    bounds: &[(u64, u64)],
    usage: bool,
    turn_retry: bool,
) {
    let runtime_id = format!("{api}-{label}");
    let ep = Endpoint::new(replies).await;
    let start = Instant::now();
    let response = f
        .app
        .open(
            &SecurityContext::admin("test"),
            f.request(api, &ep.base, &runtime_id),
        )
        .await
        .unwrap();
    let open_json = serde_json::to_value(&response).unwrap();
    for marker in ["SENTINEL-KEY", "SENTINEL-BODY"] {
        assert!(!open_json.to_string().contains(marker));
    }
    assert_eq!(f.manager.global_active_count(), 1);
    let open_requests = ep.samples();
    assert_eq!(open_requests.len(), bounds.len() + 1);
    for (i, (min, max)) in bounds.iter().enumerate() {
        assert_eq!(open_requests[i]["body"], open_requests[i + 1]["body"]);
        let gap = open_requests[i + 1]["at_ms"].as_u64().unwrap()
            - open_requests[i]["at_ms"].as_u64().unwrap();
        assert!(
            (*min..=*max).contains(&gap),
            "{label}: gap {gap}, samples {open_requests:?}"
        );
    }
    let mut events = Vec::new();
    if usage {
        let request = serde_json::from_value(
            json!({"runtime_id":runtime_id,"text":"hello","client_request_id":label}),
        )
        .unwrap();
        let mut receiver = f
            .app
            .submit_turn(&SecurityContext::admin("test"), request)
            .await
            .unwrap()
            .events
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(event) = receiver.recv().await {
                events.push(serde_json::to_value(event).unwrap());
            }
        })
        .await
        .unwrap();
        let terminal = events.last().unwrap();
        assert_eq!(terminal["kind"], "turn_completed", "{events:?}");
        assert_eq!(
            terminal["usage"],
            json!({"input_tokens":7,"output_tokens":3,"total_tokens":10})
        );
        for value in std::iter::once(&open_json).chain(events.iter()) {
            // Configuration descriptors retain the configured endpoint; usage and diagnostics do not.
            assert!(!value.to_string().contains("\"input_tokens\":100"));
            assert!(!value.to_string().contains("\"output_tokens\":50"));
            assert!(!value.to_string().contains("\"total_tokens\":150"));
        }
        let diagnostics: Vec<_> = events
            .iter()
            .filter(|v| v["payload"]["kind"] == "model_rate_limit_retry")
            .collect();
        assert_eq!(diagnostics.len(), usize::from(turn_retry), "{events:?}");
        if turn_retry {
            assert_eq!(diagnostics[0]["payload"]["attempt"], 1);
            let wait = diagnostics[0]["payload"]["wait_ms"].as_u64().unwrap();
            assert!((2000..=2400).contains(&wait));
            let samples = ep.samples();
            let n = samples.len();
            let gap = samples[n - 1]["at_ms"].as_u64().unwrap()
                - samples[n - 2]["at_ms"].as_u64().unwrap();
            assert!((2000..=2900).contains(&gap));
        }
        for event in &events {
            safe(event);
        }
    }
    evidence(
        &format!("{api}-{label}"),
        json!({"open":open_json,"requests":ep.samples(),"events":events,"elapsed_ms":start.elapsed().as_millis()}),
    );
    f.app
        .close(
            &SecurityContext::admin("test"),
            &runtime_id,
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(f.manager.global_active_count(), 0);
    assert!(!f.runtime.check_alive(&runtime_id).await.unwrap_or(false));
}

#[tokio::test]
async fn preflight_retry_classification_timing_and_usage() {
    let _serial = TEST_LOCK.lock().await;
    let f = Fixture::new();
    for api in ["openai-responses", "openai-completions"] {
        config("10", "900000");
        success_case(
            &f,
            api,
            "retry-hint",
            vec![
                Reply::limited(429, Some("1")),
                Reply::success(api, 100, 50, false),
            ],
            &[(1000, 2500)],
            false,
            false,
        )
        .await;
        let (min, max) = if api == "openai-responses" {
            (2000, 2900)
        } else {
            (5000, 6500)
        };
        success_case(
            &f,
            api,
            "overloaded",
            vec![
                Reply::limited(529, None),
                Reply::success(api, 100, 50, false),
            ],
            &[(min, max)],
            false,
            false,
        )
        .await;
        config("2", "900000");
        let result = failure(
            &f,
            api,
            "retry-count",
            Reply::limited(429, Some("7")),
            "unavailable",
            3,
            3,
        )
        .await;
        assert!(result["error"]["wire"]["message"]
            .as_str()
            .unwrap()
            .contains("7000 ms"));
        assert!((14000..=17500).contains(&result["elapsed_ms"].as_u64().unwrap()));
        config("0", "900000");
        let result = failure(
            &f,
            api,
            "retry-zero",
            Reply::limited(429, Some("1")),
            "unavailable",
            1,
            1,
        )
        .await;
        assert!(result["elapsed_ms"].as_u64().unwrap() <= 500);
        assert!(result["error"]["wire"]["message"]
            .as_str()
            .unwrap()
            .contains("1000 ms"));
        config("10", "900000");
        for status in [401, 403, 404] {
            let result = failure(
                &f,
                api,
                &format!("status-{status}"),
                Reply::limited(status, None),
                "invalid_request",
                1,
                1,
            )
            .await;
            assert!(result["elapsed_ms"].as_u64().unwrap() <= 500);
            assert!(result["error"]["wire"]["message"]
                .as_str()
                .unwrap()
                .contains(if status == 404 {
                    "model not found"
                } else {
                    "authentication"
                }));
        }
        for marker in ["code", "type"] {
            let result = failure(
                &f,
                api,
                &format!("quota-{marker}"),
                Reply {
                    body: json!({"error":{marker:"insufficient_quota","message":"SENTINEL-BODY"}})
                        .to_string(),
                    ..Reply::limited(429, None)
                },
                "invalid_request",
                1,
                1,
            )
            .await;
            assert!(result["elapsed_ms"].as_u64().unwrap() <= 500);
            assert!(!result["error"]["wire"]["message"]
                .as_str()
                .unwrap()
                .contains("retry after"));
        }
        let result = failure(
            &f,
            api,
            "timeout",
            Reply {
                hang: true,
                ..Reply::limited(200, None)
            },
            "unavailable",
            1,
            1,
        )
        .await;
        assert!((10000..=12000).contains(&result["elapsed_ms"].as_u64().unwrap()));
    }
    let api = "openai-responses";
    config("10", "900000");
    success_case(
        &f,
        api,
        "backoff",
        vec![
            Reply::limited(429, None),
            Reply::limited(429, None),
            Reply::success(api, 100, 50, false),
        ],
        &[(2000, 2900), (4000, 5300)],
        false,
        false,
    )
    .await;
    success_case(
        &f,
        api,
        "wait-beyond-request-timeout",
        vec![
            Reply::limited(429, Some("12")),
            Reply::success(api, 100, 50, false),
        ],
        &[(12000, 13500)],
        false,
        false,
    )
    .await;
    success_case(
        &f,
        api,
        "multiple-waits-beyond-timeout",
        vec![
            Reply::limited(429, None),
            Reply::limited(429, None),
            Reply::limited(429, None),
            Reply::limited(429, None),
            Reply::success(api, 100, 50, false),
        ],
        &[(2000, 2900), (4000, 5300), (8000, 10100), (16000, 19700)],
        false,
        false,
    )
    .await;
    let ep = Endpoint::new(vec![
        Reply::limited(429, Some("1")),
        Reply {
            hang: true,
            ..Reply::limited(200, None)
        },
    ])
    .await;
    let start = Instant::now();
    let error = f
        .app
        .open(
            &SecurityContext::admin("test"),
            f.request(api, &ep.base, "retry-timeout"),
        )
        .await
        .unwrap_err();
    let value = error_json(&error);
    assert_eq!(value["wire"]["code"], "unavailable");
    assert_eq!(ep.samples().len(), 2);
    assert!((11000..=13500).contains(&start.elapsed().as_millis()));
    evidence(
        "retry-timeout",
        json!({"error":value,"requests":ep.samples(),"elapsed_ms":start.elapsed().as_millis()}),
    );
    config("10", "5000");
    let result = failure(
        &f,
        api,
        "wait-budget",
        Reply::limited(429, None),
        "unavailable",
        2,
        2,
    )
    .await;
    let message = result["error"]["wire"]["message"].as_str().unwrap();
    let hint = message
        .split("after ")
        .nth(1)
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!((4000..=4800).contains(&hint));
    let samples = result["requests"].as_array().unwrap();
    assert!(
        result["elapsed_ms"].as_u64().unwrap() - samples[1]["response_at_ms"].as_u64().unwrap()
            <= 1500
    );
    config("10", "900000");
    let huge_date = httpdate::fmt_http_date(
        std::time::SystemTime::now() + Duration::from_secs(10 * 365 * 24 * 60 * 60),
    );
    for (label, header) in [
        ("huge-seconds", "999999999"),
        ("huge-date", huge_date.as_str()),
    ] {
        let result = failure(
            &f,
            api,
            label,
            Reply::limited(429, Some(header)),
            "unavailable",
            1,
            1,
        )
        .await;
        assert!(result["elapsed_ms"].as_u64().unwrap() <= 2000);
        let message = result["error"]["wire"]["message"].as_str().unwrap();
        let hint = message
            .split("after ")
            .nth(1)
            .unwrap()
            .split(' ')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(hint > 300_000_000_000);
    }
    config("51", "900000");
    let invalid_config = failure(
        &f,
        api,
        "invalid-config",
        Reply::success(api, 100, 50, false),
        "invalid_request",
        0,
        0,
    )
    .await;
    assert!(invalid_config["elapsed_ms"].as_u64().unwrap() <= 500);
    config("10", "900000");
    for api in ["openai-responses", "openai-completions"] {
        let fraction = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_millis();
        let pause = (1650 - fraction) % 1000;
        tokio::time::sleep(Duration::from_millis(u64::from(pause))).await;
        let date = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(4));
        let bounds = if api == "openai-responses" {
            (3000, 4500)
        } else {
            (2000, 2900)
        };
        success_case(
            &f,
            api,
            "http-date",
            vec![
                Reply::limited(429, Some(&date)),
                Reply::success(api, 100, 50, false),
            ],
            &[bounds],
            false,
            false,
        )
        .await;
    }
    for (label, count, turn_retry) in [
        ("usage-clean", 0, false),
        ("usage-after-retries", 2, false),
        ("usage-isolated-turn-retry", 1, true),
    ] {
        let mut replies = vec![Reply::limited(429, None); count];
        replies.push(Reply::success(api, 100, 50, false));
        if turn_retry {
            replies.push(Reply::limited(429, None));
        }
        replies.push(Reply::success(api, 7, 3, true));
        let bounds: Vec<_> = (0..count)
            .map(|i| {
                let base = 2000 * (1 << i);
                (base, base * 12 / 10 + 500)
            })
            .collect();
        success_case(&f, api, label, replies, &bounds, true, turn_retry).await;
    }
}

#[tokio::test]
async fn concurrent_open_retries_are_independent() {
    let _serial = TEST_LOCK.lock().await;
    config("10", "900000");
    let f = Fixture::new();
    let api = "openai-responses";
    let mut replies = vec![Reply::success(api, 100, 50, false); 6];
    replies.extend([
        Reply::limited(429, Some("1")),
        Reply::limited(429, Some("1")),
        Reply::success(api, 100, 50, false),
    ]);
    let ep = Endpoint::build(replies, true).await;
    let mut jobs = Vec::new();
    for n in 0..8 {
        let app = f.app.clone();
        let request = f.request(api, &ep.base, &format!("concurrent-{n}"));
        jobs.push(tokio::spawn(async move {
            app.open(&SecurityContext::admin("test"), request).await
        }));
    }
    for job in jobs {
        job.await.unwrap().unwrap();
    }
    assert_eq!(f.manager.global_active_count(), 8);
    let samples = ep.samples();
    assert_eq!(samples.len(), 10);
    for index in [6, 7] {
        let later = samples[8..]
            .iter()
            .find(|v| v["body"] == samples[index]["body"])
            .unwrap();
        let gap = later["at_ms"].as_u64().unwrap() - samples[index]["at_ms"].as_u64().unwrap();
        assert!((1000..=2500).contains(&gap));
    }
    evidence(
        "concurrent-open",
        json!({"requests":samples,"active_after_open":8}),
    );
    for n in 0..8 {
        f.app
            .close(
                &SecurityContext::admin("test"),
                &format!("concurrent-{n}"),
                Default::default(),
            )
            .await
            .unwrap();
    }
    assert_eq!(f.manager.global_active_count(), 0);
}

// A synthetic sandbox admission boundary exercises tenant accounting without
// requiring credentials for a remote sandbox. Model probes and workers are real.
struct TenantEnvironment(XiaooSessionEnvironment);
#[async_trait::async_trait]
impl xgovernor_core::SessionEnvironmentNormalizer for TenantEnvironment {
    async fn normalize(
        &self,
        _: &SecurityContext,
        request: &session_protocol::SessionOpenRequest,
    ) -> Result<xgovernor_core::NormalizedSessionEnvironment, SessionDomainError> {
        let mut request = request.clone();
        request.workspace = Default::default();
        let mut normalized = xgovernor_core::SessionEnvironmentNormalizer::normalize(
            &self.0,
            &SecurityContext::admin("fixture"),
            &request,
        )
        .await?;
        normalized.isolation.boundary = xgovernor_core::IsolationBoundary::Process;
        Ok(normalized)
    }
}
#[tokio::test]
async fn disconnected_preflight_releases_quota_and_stops_requests() {
    let _serial = TEST_LOCK.lock().await;
    config("10", "900000");
    let ctx =
        SecurityContext::tenant("probe-tenant", "test").with_quota(xgovernor_core::TenantQuota {
            max_sessions: Some(1),
            ..Default::default()
        });
    for (label, hint, hang) in [
        ("drop-hint", Some("30"), false),
        ("drop-backoff", None, false),
        ("drop-request", None, true),
    ] {
        let f = Fixture::build(true);
        let ep = Endpoint::new(vec![Reply {
            hang,
            ..Reply::limited(429, hint)
        }])
        .await;
        let mut request = f.request("openai-responses", &ep.base, label);
        request.workspace =
            serde_json::from_value(json!({"kind":"git","url":"https://example.invalid/test.git"}))
                .unwrap();
        let app = f.app.clone();
        let context = ctx.clone();
        let initial = request.clone();
        let job = tokio::spawn(async move { app.open(&context, initial).await });
        ep.wait_requests(1).await;
        tokio::time::sleep(Duration::from_millis(if hint.is_none() && !hang {
            1000
        } else {
            100
        }))
        .await;
        let drop_at = Instant::now();
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(ep.samples().len(), 1);
        assert_eq!(f.manager.global_active_count(), 0);
        assert!(f.records.get(label).await.unwrap().is_none());
        assert!(!f.runtime.check_alive(label).await.unwrap_or(false));
        *ep.replies.lock().unwrap() = vec![Reply::success("openai-responses", 100, 50, false)];
        let second = f.app.open(&ctx, request.clone()).await.unwrap();
        assert_eq!(second.runtime_id, label);
        assert_eq!(ep.samples().len(), 2);
        assert_eq!(f.manager.global_active_count(), 1);
        let mut other = request.clone();
        other.runtime_id = Some(format!("{label}-other"));
        assert!(matches!(
            f.app.open(&ctx, other.clone()).await,
            Err(SessionDomainError::QuotaExceeded { .. })
        ));
        assert_eq!(ep.samples().len(), 2);
        f.app.close(&ctx, label, Default::default()).await.unwrap();
        assert_eq!(f.manager.global_active_count(), 0);
        f.app.open(&ctx, other.clone()).await.unwrap();
        f.app
            .close(
                &ctx,
                other.runtime_id.as_deref().unwrap(),
                Default::default(),
            )
            .await
            .unwrap();
        evidence(
            label,
            json!({"requests":ep.samples(),"observe_after_drop_ms":drop_at.elapsed().as_millis(),"active_after_cleanup":f.manager.global_active_count(),"retry_same_runtime":true,"quota_limit":1,"successful_open_still_counts":true,"close_releases_slot":true}),
        );
    }
}

struct ProbeOnlyOwner;
#[async_trait::async_trait]
impl xgovernor_core::JointSessionLifecycle for ProbeOnlyOwner {
    fn owner_kind(&self) -> &str {
        "probe-test"
    }
    fn configuration_revision(&self) -> &str {
        "probe-v1"
    }
    async fn open(
        &self,
        _: xgovernor_core::JointOperationContext,
        _: xgovernor_core::JointOpenInput,
        _: Arc<dyn SessionRepository>,
    ) -> Result<xgovernor_core::SessionRecord, SessionDomainError> {
        panic!("joint owner must not allocate after a rejected preflight")
    }
}
#[tokio::test]
async fn joint_open_projects_preflight_exhaustion_before_allocation() {
    let _serial = TEST_LOCK.lock().await;
    config("2", "900000");
    let mut f = Fixture::new();
    let registration = xgovernor_core::RuntimeRegistration::new(
        f.runtime.clone(),
        [("local".into(), f.manager.clone())].into_iter().collect(),
        Arc::new(XiaooSessionEnvironment::new(
            f._root.path().to_str().unwrap(),
            ["local".into()],
        )),
    )
    .with_joint_lifecycle(Arc::new(ProbeOnlyOwner));
    f.app = SessionApplication::with_runtime_registry(
        "xiaoo",
        [registration],
        f.records.clone(),
        Arc::new(Ids),
        Arc::new(Ids),
        Arc::new(Ids),
    )
    .unwrap();
    let result = failure(
        &f,
        "openai-responses",
        "joint-retry-count",
        Reply::limited(429, Some("7")),
        "unavailable",
        3,
        3,
    )
    .await;
    assert!(result["error"]["wire"]["message"]
        .as_str()
        .unwrap()
        .contains("7000 ms"));
}

#[tokio::test]
#[ignore = "requires an exclusive real-model key window and explicit budget"]
async fn live_concurrent_preflight_once() {
    let _serial = TEST_LOCK.lock().await;
    config("10", "900000");
    let base = std::env::var("PREFLIGHT_LIVE_BASE").expect("live proxy endpoint required");
    let model = std::env::var("PREFLIGHT_LIVE_MODEL").expect("live model required");
    let f = Fixture::new();
    let mut jobs = Vec::new();
    for index in 0..8 {
        let mut request = f.request("openai-responses", &base, &format!("live-{index}"));
        let llm = request.llm.as_mut().unwrap();
        llm.model = Some(model.clone());
        llm.api_key_env = Some("PREFLIGHT_LIVE_KEY".into());
        let app = f.app.clone();
        jobs.push(tokio::spawn(async move {
            let started = Instant::now();
            let result = app.open(&SecurityContext::admin("test"), request).await;
            (started.elapsed().as_millis() as u64, result)
        }));
    }
    let mut results = Vec::new();
    for job in jobs {
        let (elapsed, result) = job.await.unwrap();
        results.push(match result {
            Ok(response) => {
                json!({"elapsed_ms":elapsed,"runtime_id":response.runtime_id,"success":true})
            }
            Err(error) => json!({"elapsed_ms":elapsed,"success":false,"error":error_json(&error)}),
        });
    }
    let active = f.manager.global_active_count();
    for index in 0..8 {
        let _ = f
            .app
            .close(
                &SecurityContext::admin("test"),
                &format!("live-{index}"),
                Default::default(),
            )
            .await;
    }
    evidence(
        "live-open-results",
        json!({"results":results,"active_after_open":active,"active_after_close":f.manager.global_active_count()}),
    );
    assert!(results.iter().all(|v| v["success"] == true));
    assert!(
        results
            .iter()
            .filter(|v| v["elapsed_ms"].as_u64().unwrap() >= 60_000)
            .count()
            >= 2,
        "real service did not exercise the required wait: {results:?}"
    );
    assert_eq!(f.manager.global_active_count(), 0);
}
