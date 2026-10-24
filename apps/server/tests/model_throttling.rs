//! Public SSE compatibility for model throttling and ordinary failures.
use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::post, Json, Router};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use xgovernor_core::{
    Clock, RuntimeIdGenerator, SecurityContext, SessionApplication, SqliteSessionRepository,
    TurnIdGenerator,
};
use xgovernor_manager::{InstanceManager, InstanceManagerConfig};
use xgovernor_runtime_xiaoo::{XiaooRuntime, XiaooSessionEnvironment};
use xgovernor_server::{create_router, SessionHttpState};

struct Ids;
impl RuntimeIdGenerator for Ids {
    fn next_runtime_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl TurnIdGenerator for Ids {
    fn next_turn_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl Clock for Ids {
    fn now_ms(&self) -> u64 {
        1
    }
}
#[derive(Clone)]
struct Model {
    api: &'static str,
    status: u16,
    succeed: bool,
    requests: Arc<Mutex<Vec<Value>>>,
    observed: Arc<AtomicUsize>,
}
async fn model(State(state): State<Model>, Json(body): Json<Value>) -> axum::response::Response {
    state.observed.fetch_add(1, Ordering::Relaxed);
    let probe = body
        .get("max_tokens")
        .or_else(|| body.get("max_output_tokens"))
        == Some(&json!(16));
    let number = if probe {
        0
    } else {
        let mut requests = state.requests.lock().unwrap();
        requests.push(body.clone());
        requests.len()
    };
    if !probe && (number == 1 || !state.succeed) {
        return (
            StatusCode::from_u16(state.status).unwrap(),
            [("retry-after", "1")],
            Json(json!({"error":{"message":"SENTINEL-BODY"}})),
        )
            .into_response();
    }
    let value = if state.api == "openai-responses" {
        json!({"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"done"}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}})
    } else {
        json!({"id":"chat_mock","object":"chat.completion","created":1,"model":"mock","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})
    };
    if probe {
        return Json(value).into_response();
    }
    let stream = if state.api == "openai-responses" {
        format!(
            "data: {}\n\n",
            json!({"type":"response.completed","response":value})
        )
    } else {
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"id":"chat_mock","object":"chat.completion.chunk","created":1,"model":"mock","choices":[{"index":0,"delta":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":value["usage"]})
        )
    };
    ([("content-type", "text/event-stream")], stream).into_response()
}
async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (base, task)
}
#[tokio::test]
async fn model_failures_use_existing_public_sse_fields() {
    std::env::set_var(
        "XGOVERNOR_XIAOO_WORKER",
        env!("CARGO_BIN_EXE_xgovernor-server"),
    );
    std::env::set_var("MODEL_WIRE_TEST_KEY", "SENTINEL-KEY");
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", "1");
    let client = reqwest::Client::new();
    for api in ["openai-responses", "openai-completions"] {
        for (status, succeed) in [(429, true), (429, false), (401, false)] {
            let root = tempfile::tempdir().unwrap();
            let provider = Arc::new(backend::local::LocalProvider::new());
            let manager = Arc::new(InstanceManager::new(
                provider.clone(),
                provider,
                Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
                provider_protocol::ProviderKind("local".into()),
                InstanceManagerConfig::new(20, 1024),
            ));
            let app = SessionApplication::new(
                Arc::new(XiaooRuntime::new()),
                [("local".into(), manager)].into_iter().collect(),
                Arc::new(SqliteSessionRepository::open_in_memory().unwrap()),
                Arc::new(Ids),
                Arc::new(Ids),
                Arc::new(XiaooSessionEnvironment::new(
                    root.path().to_str().unwrap(),
                    ["local".into()],
                )),
                Arc::new(Ids),
            );
            let requests = Arc::new(Mutex::new(vec![]));
            let observed = Arc::new(AtomicUsize::new(0));
            let (model_base, model_task) = serve(
                Router::new()
                    .route("/*path", post(model))
                    .with_state(Model {
                        api,
                        status,
                        succeed,
                        requests: requests.clone(),
                        observed: observed.clone(),
                    }),
            )
            .await;
            let (base, server_task) = serve(create_router(
                SessionHttpState::new(app.clone()),
                None,
                None,
                None,
            ))
            .await;
            let open_request = json!({"runtime_kind":"xiaoo","conversation_id":"test","sender_id":"test","llm":{"provider":"gateway","model":"mock","api":api,"api_base":format!("{model_base}/SENTINEL-URL/v1"),"api_key_env":"MODEL_WIRE_TEST_KEY"},"ext":{"xiaoo":{"backend_id":"local","tools_enabled":false}}});
            std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", "-1");
            let rejected = client
                .post(format!("{base}/api/v1/sessions/open"))
                .json(&open_request)
                .send()
                .await
                .unwrap();
            assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                observed.load(Ordering::Relaxed),
                0,
                "invalid deployment must not probe the model"
            );
            std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", "1");
            let response = client
                .post(format!("{base}/api/v1/sessions/open"))
                .json(&open_request)
                .send()
                .await
                .unwrap();
            let status_open = response.status();
            let opened: Value = response.json().await.unwrap();
            assert!(status_open.is_success(), "{opened}");
            let id = opened["runtime_id"].as_str().unwrap();
            let submitted: Value = client
                .post(format!("{base}/api/v1/sessions/turns"))
                .json(&json!({"runtime_id":id,"text":"say done"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let turn = submitted["turn_id"].as_str().unwrap();
            let raw = client
                .get(format!("{base}/api/v1/sessions/{id}/turns/{turn}/events"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let events: Vec<Value> = raw
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(|data| serde_json::from_str(data.trim()).unwrap())
                .collect();
            let terminal = events.last().unwrap();
            assert_eq!(terminal["runtime_id"], id);
            assert_eq!(terminal["turn_id"], turn);
            for marker in ["SENTINEL-KEY", "SENTINEL-URL", "SENTINEL-BODY"] {
                assert!(!raw.contains(marker));
            }
            if succeed {
                assert_eq!(terminal["kind"], "turn_completed");
                assert_eq!(terminal["usage"]["total_tokens"], 3);
            } else {
                assert_eq!(terminal["kind"], "turn_failed");
                let error: session_protocol::SessionTurnFailure =
                    serde_json::from_value(terminal["error"].clone()).unwrap();
                assert_eq!(terminal["error"].as_object().unwrap().len(), 4);
                assert_eq!(error.retryable, status == 429);
                assert_eq!(
                    error.details,
                    if status == 429 {
                        json!({"retry_after_ms":1000})
                    } else {
                        Value::Null
                    }
                );
            }
            let expected = if status == 401 { 1 } else { 2 };
            assert_eq!(requests.lock().unwrap().len(), expected);
            if status == 429 {
                let r = requests.lock().unwrap();
                assert_eq!(r[0], r[1]);
            }
            if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(
                    std::path::Path::new(&dir).join(format!("wire-{api}-{status}-{succeed}.sse")),
                    &raw,
                )
                .unwrap();
            }
            app.close(
                &SecurityContext::admin("single-user"),
                id,
                Default::default(),
            )
            .await
            .unwrap();
            model_task.abort();
            server_task.abort();
        }
    }
}
