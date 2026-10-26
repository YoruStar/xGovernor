//! Model preflight errors use the existing HTTP error representation.
use axum::{body::Body, http::Request};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;
use xgovernor_core::{
    Clock, RuntimeIdGenerator, SessionApplication, SqliteSessionRepository, TurnIdGenerator,
};
use xgovernor_manager::{InstanceManager, InstanceManagerConfig};
use xgovernor_runtime_xiaoo::{XiaooRuntime, XiaooSessionEnvironment};
use xgovernor_server::{create_router, SessionHttpState};
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
struct Ids;
impl Clock for Ids {
    fn now_ms(&self) -> u64 {
        1
    }
}
impl RuntimeIdGenerator for Ids {
    fn next_runtime_id(&self) -> String {
        "preflight-http".into()
    }
}
impl TurnIdGenerator for Ids {
    fn next_turn_id(&self) -> String {
        "turn".into()
    }
}
#[tokio::test]
async fn rate_limited_open_returns_existing_unavailable_json() {
    let _serial = TEST_LOCK.lock().await;
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", "2");
    std::env::set_var("PREFLIGHT_HTTP_KEY", "SENTINEL-KEY");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/SENTINEL-URL", listener.local_addr().unwrap());
    let endpoint = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut data = Vec::new();
            let mut buf = [0; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                data.extend_from_slice(&buf[..n]);
                if data.windows(4).any(|v| v == b"\r\n\r\n") {
                    break;
                }
            }
            let body = r#"{"error":{"message":"SENTINEL-BODY"}}"#;
            socket.write_all(format!("HTTP/1.1 429 Limited\r\nContent-Type: application/json\r\nRetry-After: 7\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
        3usize
    });
    let root = tempfile::tempdir().unwrap();
    let local = Arc::new(backend::local::LocalProvider::new());
    let manager = Arc::new(InstanceManager::new(
        local.clone(),
        local,
        Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        provider_protocol::ProviderKind("local".into()),
        InstanceManagerConfig::new(10, 10),
    ));
    let app = SessionApplication::new(
        Arc::new(XiaooRuntime::new()),
        [("local".into(), manager.clone())].into_iter().collect(),
        Arc::new(SqliteSessionRepository::open_in_memory().unwrap()),
        Arc::new(Ids),
        Arc::new(Ids),
        Arc::new(XiaooSessionEnvironment::new(
            root.path().to_str().unwrap(),
            ["local".into()],
        )),
        Arc::new(Ids),
    );
    let router = create_router(SessionHttpState::new(app), None, None, None);
    let request = json!({"runtime_kind":"xiaoo","conversation_id":"test","sender_id":"test","llm":{"provider":"gateway","model":"mock","api":"openai-responses","api_base":base,"api_key_env":"PREFLIGHT_HTTP_KEY"},"ext":{"xiaoo":{"backend_id":"local"}}});
    let response = router
        .oneshot(
            Request::post("/api/v1/sessions/open")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let body = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    let error: session_protocol::SessionWireError = serde_json::from_slice(&body).unwrap();
    assert!(matches!(
        error,
        session_protocol::SessionWireError::Unavailable { .. }
    ));
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 2);
    assert_eq!(value["code"], "unavailable");
    assert!(value["message"].as_str().unwrap().contains("7000 ms"));
    for marker in ["SENTINEL-KEY", "SENTINEL-URL", "SENTINEL-BODY"] {
        assert!(!String::from_utf8_lossy(&body).contains(marker));
    }
    let requests = endpoint.await.unwrap();
    assert_eq!(requests, 3);
    assert_eq!(manager.global_active_count(), 0);
    if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(std::path::Path::new(&dir).join("http-open-unavailable.json"),json!({"status":503,"body":value,"raw_body":String::from_utf8(body.to_vec()).unwrap(),"provider_active":0,"model_requests":requests}).to_string()).unwrap();
    }
}

#[tokio::test]
async fn tcp_disconnect_drops_open_preflight_wait() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use xgovernor_core::SessionRepository;
    let _serial = TEST_LOCK.lock().await;
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", "10");
    std::env::set_var("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_WAIT_MS", "900000");
    std::env::set_var("PREFLIGHT_HTTP_KEY", "SENTINEL-KEY");
    let model = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/SENTINEL-URL", model.local_addr().unwrap());
    let count = Arc::new(AtomicUsize::new(0));
    let received = count.clone();
    let endpoint = tokio::spawn(async move {
        loop {
            let (mut socket, _) = model.accept().await.unwrap();
            let mut data = Vec::new();
            let mut buf = [0; 4096];
            let end = loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    return;
                }
                data.extend_from_slice(&buf[..n]);
                if let Some(pos) = data.windows(4).position(|v| v == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let length: usize = String::from_utf8_lossy(&data[..end])
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse().unwrap())
                })
                .unwrap();
            while data.len() < end + length {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                data.extend_from_slice(&buf[..n]);
            }
            received.fetch_add(1, Ordering::SeqCst);
            let body = r#"{"error":{"message":"SENTINEL-BODY"}}"#;
            socket.write_all(format!("HTTP/1.1 429 Limited\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    });
    let root = tempfile::tempdir().unwrap();
    let local = Arc::new(backend::local::LocalProvider::new());
    let manager = Arc::new(InstanceManager::new(
        local.clone(),
        local,
        Arc::new(backend::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        provider_protocol::ProviderKind("local".into()),
        InstanceManagerConfig::new(10, 10),
    ));
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let runtime = Arc::new(XiaooRuntime::new());
    let app = SessionApplication::new(
        runtime,
        [("local".into(), manager.clone())].into_iter().collect(),
        records.clone(),
        Arc::new(Ids),
        Arc::new(Ids),
        Arc::new(XiaooSessionEnvironment::new(
            root.path().to_str().unwrap(),
            ["local".into()],
        )),
        Arc::new(Ids),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = create_router(SessionHttpState::new(app), None, None, None);
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = json!({"runtime_id":"tcp-abandoned","runtime_kind":"xiaoo","conversation_id":"test","sender_id":"test","llm":{"provider":"gateway","model":"mock","api":"openai-responses","api_base":base,"api_key_env":"PREFLIGHT_HTTP_KEY"},"ext":{"xiaoo":{"backend_id":"local"}}}).to_string();
    socket.write_all(format!("POST /api/v1/sessions/open HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{request}", request.len()).as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while count.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(socket);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let after = count.load(Ordering::SeqCst);
    let active = manager.global_active_count();
    let record_absent = records.get("tcp-abandoned").await.unwrap().is_none();
    server.abort();
    endpoint.abort();
    let _ = server.await;
    let _ = endpoint.await;
    if let Ok(dir) = std::env::var("XGOVERNOR_TEST_EVIDENCE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(std::path::Path::new(&dir).join("tcp-disconnect.json"), json!({"observation_ms":5000,"model_requests":after,"provider_active":active,"record_absent":record_absent}).to_string()).unwrap();
    }
    assert_eq!(
        after, 1,
        "client TCP disconnect must stop preflight retries"
    );
    assert_eq!(active, 0);
    assert!(record_absent);
}
