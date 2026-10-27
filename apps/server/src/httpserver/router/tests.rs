use super::*;
use crate::httpserver::session::SessionHttpState;
use agent_runtime_protocol::{
    AgentRuntime, RuntimeCancelRequest, RuntimeCapability, RuntimeError, RuntimeEventReceiver,
    RuntimeExecutionContext, RuntimeInteractionRequest as RuntimeInteractionInput,
    RuntimeStartRequest, RuntimeTurnRequest as RuntimeTurnInput,
};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use std::collections::BTreeSet;
use std::sync::Arc;
use tower::ServiceExt;
use xgovernor_core::application::{SessionRepository, TurnIdGenerator};
use xgovernor_core::{
    Clock, NormalizedSessionEnvironment, RuntimeIdGenerator, SecurityContext, SessionApplication,
    SessionDomainError, SessionEnvironmentNormalizer, SessionListPage, SessionRecord,
};

struct EmptyRepository;

#[async_trait]
impl SessionRepository for EmptyRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(None)
    }

    async fn save(&self, _record: SessionRecord) -> Result<(), SessionDomainError> {
        Ok(())
    }

    async fn list_active(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: Vec::new(),
            total_active: 0,
        })
    }
}

struct UnusedRuntime;

#[async_trait]
impl AgentRuntime for UnusedRuntime {
    fn runtime_kind(&self) -> &str {
        "unused"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }
}

struct UnusedIds;

impl TurnIdGenerator for UnusedIds {
    fn next_turn_id(&self) -> String {
        unreachable!("router tests never drive a real turn")
    }
}

impl RuntimeIdGenerator for UnusedIds {
    fn next_runtime_id(&self) -> String {
        unreachable!("router tests never drive a real turn")
    }
}

impl Clock for UnusedIds {
    fn now_ms(&self) -> u64 {
        0
    }
}

struct UnusedEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for UnusedEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &session_protocol::SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        unreachable!("router tests never drive a real turn")
    }
}

fn test_application() -> SessionApplication {
    SessionApplication::new(
        Arc::new(UnusedRuntime),
        std::collections::HashMap::new(),
        Arc::new(EmptyRepository),
        Arc::new(UnusedIds),
        Arc::new(UnusedIds),
        Arc::new(UnusedEnvironment),
        Arc::new(UnusedIds),
    )
}

fn test_state() -> SessionHttpState {
    SessionHttpState::new(test_application())
}

#[tokio::test(start_paused = true)]
async fn long_operations_outlive_control_timeout() {
    async fn long_work() -> &'static str {
        tokio::time::sleep(Duration::from_secs(31)).await;
        "done"
    }
    let router = apply_transport_defenses(
        Router::new()
            .route("/api/v1/sessions/exec", axum::routing::post(long_work))
            .route(
                "/api/v1/sessions/checkpoint",
                axum::routing::post(long_work),
            )
            .route("/api/v1/sessions/heartbeat", axum::routing::post(long_work)),
        Arc::new(test_state()),
    );
    for (path, body, status) in [
        ("exec", r#"{"timeout_ms":900000}"#, StatusCode::OK),
        ("checkpoint", "{}", StatusCode::OK),
        ("heartbeat", "{}", StatusCode::REQUEST_TIMEOUT),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::post(format!("/api/v1/sessions/{path}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
    }
}

#[tokio::test]
async fn health_is_reachable_without_a_token_table() {
    let router = create_router(test_state(), None, None, None);
    let response = router
        .oneshot(Request::get("/api/v1/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_token_table_gates_every_route_including_health() {
    // Auth is applied to the whole composed router, not just the session
    // routes — a configured token table must also cover /health, so a
    // caller without credentials can't even probe liveness.
    use super::super::auth::TokenTable;
    use std::collections::HashMap;

    let mut entries = HashMap::new();
    entries.insert("root-token".to_string(), SecurityContext::admin("root"));
    let router = create_router(test_state(), Some(TokenTable::new(entries)), None, None);

    let response = router
        .clone()
        .oneshot(Request::get("/api/v1/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = router
        .oneshot(
            Request::get("/api/v1/health")
                .header("authorization", "Bearer root-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn role_gate_none_preserves_the_legacy_no_restriction_behavior() {
    // A tenant token must still reach every route when role_gate is None
    // — this is the single-listener backward-compat path
    // (XGOVERNOR_TENANT_BIND_ADDR unset), unchanged by adding the
    // parameter.
    use super::super::auth::TokenTable;
    use std::collections::HashMap;

    let mut entries = HashMap::new();
    entries.insert(
        "tenant-token".to_string(),
        SecurityContext::tenant("tenant-a", "alice"),
    );
    let router = create_router(test_state(), Some(TokenTable::new(entries)), None, None);

    let response = router
        .oneshot(
            Request::get("/api/v1/health")
                .header("authorization", "Bearer tenant-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn role_gate_admin_rejects_a_tenant_token_with_403() {
    use super::super::auth::TokenTable;
    use std::collections::HashMap;
    use xgovernor_core::Role;

    let mut entries = HashMap::new();
    entries.insert(
        "tenant-token".to_string(),
        SecurityContext::tenant("tenant-a", "alice"),
    );
    entries.insert("admin-token".to_string(), SecurityContext::admin("root"));
    let router = create_router(
        test_state(),
        Some(TokenTable::new(entries)),
        Some(Role::Admin),
        None,
    );

    let response = router
        .clone()
        .oneshot(
            Request::get("/api/v1/health")
                .header("authorization", "Bearer tenant-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = router
        .oneshot(
            Request::get("/api/v1/health")
                .header("authorization", "Bearer admin-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn role_gate_tenant_rejects_the_implicit_admin_fallback_with_403() {
    // The most important case: with no token table at all, every request
    // resolves to implicit admin (today's dev-mode behavior). A tenant
    // listener must still reject it — "no auth configured" must never
    // silently become "admin reachable on the public listener".
    use xgovernor_core::Role;

    let router = create_router(test_state(), None, Some(Role::Tenant), None);
    let response = router
        .oneshot(Request::get("/api/v1/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn oversized_request_bodies_are_rejected_before_reaching_the_handler() {
    // A body over MAX_REQUEST_BODY_BYTES must be rejected by the
    // RequestBodyLimitLayer (413) before session::open_session's Json
    // extractor -- and therefore before SessionApplication::open -- ever
    // sees it. Deliberately targets a real session route (not a
    // throwaway one) so this exercises the actual production
    // composition in create_router, not an isolated body-limit layer.
    let big_body = "x".repeat(MAX_REQUEST_BODY_BYTES + 1);
    let router = create_router(test_state(), None, None, None);
    let response = router
        .oneshot(
            Request::post("/api/v1/sessions/open")
                .header("content-type", "application/json")
                .body(Body::from(big_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test(start_paused = true)]
async fn slow_requests_are_cut_off_by_the_timeout_layer() {
    // tokio's paused clock lets this assert the real REQUEST_TIMEOUT
    // constant (30s) without the test actually taking 30s of wall-clock
    // time: with nothing else runnable, tokio auto-advances virtual time
    // to the next pending timer, so both the handler's sleep and
    // operation_timeout's budget resolve near-instantly here.
    async fn slow_handler() {
        tokio::time::sleep(REQUEST_TIMEOUT + Duration::from_secs(1)).await;
    }

    let router = apply_transport_defenses(
        Router::new().route("/slow", get(slow_handler)),
        Arc::new(test_state()),
    );
    let response = router
        .oneshot(Request::get("/slow").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
}

#[tokio::test]
async fn concurrency_limit_serializes_requests_beyond_the_ceiling() {
    // Exercise the production shared-semaphore layer with a small,
    // fast-to-exhaust ceiling instead of spinning up 512+ requests.
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ENTERED: AtomicUsize = AtomicUsize::new(0);
    static MAX_CONCURRENT_SEEN: AtomicUsize = AtomicUsize::new(0);

    async fn handler() -> &'static str {
        let now = ENTERED.fetch_add(1, Ordering::SeqCst) + 1;
        MAX_CONCURRENT_SEEN.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        ENTERED.fetch_sub(1, Ordering::SeqCst);
        "ok"
    }

    let router = Router::new()
        .route("/probe", get(handler))
        .layer(SharedConcurrencyLimitLayer::new(2));

    let mut handles = Vec::new();
    for _ in 0..6 {
        let router = router.clone();
        handles.push(tokio::spawn(async move {
            router
                .oneshot(Request::get("/probe").body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status()
        }));
    }
    for handle in handles {
        assert_eq!(handle.await.unwrap(), StatusCode::OK);
    }
    assert!(
        MAX_CONCURRENT_SEEN.load(Ordering::SeqCst) <= 2,
        "concurrency ceiling of 2 must never be exceeded, saw {}",
        MAX_CONCURRENT_SEEN.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn sse_route_is_still_reachable_through_create_router_after_the_split() {
    // Structural regression test for route composition: the SSE route
    // must stay wired through create_router and share its
    // Arc<SessionHttpState>, preserving ownership/lookup checks. No
    // stream was registered, so this reaches the ordinary "session not
    // found" branch and proves the real handler is mounted.
    let router = create_router(test_state(), None, None, None);
    let response = router
        .oneshot(
            Request::get("/api/v1/sessions/runtime-x/turns/turn-y/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

struct TimedRepository {
    delays: Vec<Duration>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}
#[async_trait]
impl SessionRepository for TimedRepository {
    async fn get(&self, _: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        let index = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(
            *self
                .delays
                .get(index)
                .unwrap_or(self.delays.last().unwrap()),
        )
        .await;
        Ok(Some(SessionRecord {
            execution_backing: Default::default(),
            runtime_id: "existing".into(),
            conversation_id: "conversation".into(),
            sender_id: "sender".into(),
            status: xgovernor_core::SessionStatus::Idle,
            created_at_ms: 0,
            updated_at_ms: 0,
            workspace: xgovernor_core::WorkspaceFacts {
                workspace_id: "workspace".into(),
                root: ".".into(),
                access: xgovernor_core::WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: xgovernor_core::IsolationFacts {
                boundary: xgovernor_core::IsolationBoundary::Host,
                workspace_access: xgovernor_core::WorkspaceAccess::ReadWrite,
                network: xgovernor_core::NetworkIsolation::None,
                metadata: serde_json::Value::Null,
            },
            capabilities: xgovernor_core::EffectiveCapabilities {
                sandbox: Default::default(),
                runtime: Default::default(),
            },
            runtime: xgovernor_core::OpaqueRuntimeState {
                runtime_kind: "unused".into(),
                schema_version: 1,
                state: serde_json::Value::Null,
            },
            llm: None,
            lease: None,
            lineage: None,
            last_error: None,
            tenant_id: None,
            created_by: "operator".into(),
        }))
    }
    async fn save(&self, _: SessionRecord) -> Result<(), SessionDomainError> {
        Ok(())
    }
    async fn list_active(
        &self,
        _: Option<&str>,
        _: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: vec![],
            total_active: 0,
        })
    }
}
fn timed_state(delays: Vec<Duration>) -> (SessionHttpState, Arc<std::sync::atomic::AtomicUsize>) {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let application = SessionApplication::new(
        Arc::new(UnusedRuntime),
        Default::default(),
        Arc::new(TimedRepository {
            delays,
            calls: calls.clone(),
        }),
        Arc::new(UnusedIds),
        Arc::new(UnusedIds),
        Arc::new(UnusedEnvironment),
        Arc::new(UnusedIds),
    );
    (SessionHttpState::new(application), calls)
}
fn delayed_json(payload: &str, delay: Duration) -> Body {
    use futures_util::StreamExt;
    let cut = payload.len() / 2;
    let first = axum::body::Bytes::copy_from_slice(&payload.as_bytes()[..cut]);
    let last = axum::body::Bytes::copy_from_slice(&payload.as_bytes()[cut..]);
    Body::from_stream(
        futures_util::stream::once(async move { Ok::<_, std::io::Error>(first) }).chain(
            futures_util::stream::once(async move {
                tokio::time::sleep(delay).await;
                Ok::<_, std::io::Error>(last)
            }),
        ),
    )
}
fn file_payload(path: &str) -> String {
    if path.ends_with("write") {
        r#"{"runtime_id":"existing","path":"file","content_base64":""}"#.into()
    } else {
        r#"{"runtime_id":"existing","path":"file"}"#.into()
    }
}
#[tokio::test(start_paused = true)]
async fn file_body_deadline_applies_without_joint_configuration_for_every_role() {
    for role in [None, Some(Role::Admin), Some(Role::Tenant)] {
        for path in ["files/read", "files/write"] {
            let (state, calls) = timed_state(vec![Duration::ZERO]);
            let tokens = role.map(|role| {
                TokenTable::new(std::collections::HashMap::from([(
                    "synthetic-token".into(),
                    if role == Role::Admin {
                        SecurityContext::admin("operator")
                    } else {
                        SecurityContext::tenant("tenant", "operator")
                    },
                )]))
            });
            let router = create_router(state, tokens, role, None);
            let request = Request::post(format!("/api/v1/sessions/{path}"))
                .header("content-type", "application/json")
                .header("authorization", "Bearer synthetic-token")
                .body(delayed_json(&file_payload(path), Duration::from_secs(35)))
                .unwrap();
            let start = tokio::time::Instant::now();
            let response = tokio::time::timeout(Duration::from_secs(31), router.oneshot(request))
                .await
                .expect("file body must be bounded")
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::REQUEST_TIMEOUT,
                "{path} {role:?}"
            );
            assert_eq!(start.elapsed(), REQUEST_TIMEOUT);
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}
#[tokio::test(start_paused = true)]
async fn file_bodies_without_eof_remain_bounded() {
    for path in ["files/read", "files/write"] {
        let tokens = TokenTable::new(std::collections::HashMap::from([(
            "synthetic-token".into(),
            SecurityContext::tenant("tenant", "operator"),
        )]));
        let router = create_router(test_state(), Some(tokens), Some(Role::Tenant), None);
        let body = Body::from_stream(futures_util::stream::pending::<
            Result<axum::body::Bytes, std::io::Error>,
        >());
        let request = Request::post(format!("/api/v1/sessions/{path}"))
            .header("content-type", "application/json")
            .header("authorization", "Bearer synthetic-token")
            .body(body)
            .unwrap();
        let start = tokio::time::Instant::now();
        let response = tokio::time::timeout(Duration::from_secs(31), router.oneshot(request))
            .await
            .expect("file body must be bounded")
            .unwrap();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert_eq!(start.elapsed(), REQUEST_TIMEOUT);
    }
}
#[tokio::test(start_paused = true)]
async fn non_joint_file_lookup_and_handler_share_the_original_deadline() {
    for path in ["files/read", "files/write"] {
        for (body_delay, delays, expected_calls, times_out) in [
            (20, vec![20], 1, true),
            (10, vec![10, 15], 2, true),
            (10, vec![5, 5, 5], 3, false),
        ] {
            let (state, calls) = timed_state(delays.into_iter().map(Duration::from_secs).collect());
            let router = create_router(state, None, None, None);
            let request = Request::post(format!("/api/v1/sessions/{path}"))
                .header("content-type", "application/json")
                .body(delayed_json(
                    &file_payload(path),
                    Duration::from_secs(body_delay),
                ))
                .unwrap();
            let start = tokio::time::Instant::now();
            let response = tokio::time::timeout(Duration::from_secs(31), router.oneshot(request))
                .await
                .expect("all file phases must share a bounded deadline")
                .unwrap();
            if times_out {
                assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
                assert_eq!(start.elapsed(), REQUEST_TIMEOUT);
            } else {
                assert_ne!(response.status(), StatusCode::REQUEST_TIMEOUT);
                assert!(start.elapsed() < REQUEST_TIMEOUT);
            }
            assert_eq!(
                calls.load(std::sync::atomic::Ordering::SeqCst),
                expected_calls,
                "{path}"
            );
        }
    }
}
#[tokio::test(start_paused = true)]
async fn non_joint_exec_retains_its_body_derived_budget_origin() {
    let payload = r#"{"runtime_id":"missing","command":["true"],"timeout_ms":1000}"#;
    let start = tokio::time::Instant::now();
    let response = create_router(test_state(), None, None, None)
        .oneshot(
            Request::post("/api/v1/sessions/exec")
                .header("content-type", "application/json")
                .body(delayed_json(payload, Duration::from_secs(35)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(start.elapsed(), Duration::from_secs(35));
}

#[tokio::test(start_paused = true)]
async fn non_joint_exec_lookup_and_handler_share_the_body_derived_deadline() {
    let (state, calls) = timed_state(vec![Duration::from_secs(20), Duration::from_secs(20)]);
    let payload = r#"{"runtime_id":"existing","command":["true"],"timeout_ms":1000}"#;
    let start = tokio::time::Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(42),
        create_router(state, None, None, None).oneshot(
            Request::post("/api/v1/sessions/exec")
                .header("content-type", "application/json")
                .body(delayed_json(payload, Duration::from_secs(10)))
                .unwrap(),
        ),
    )
    .await
    .expect("exec lookup and handler must share the existing deadline")
    .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(start.elapsed(), Duration::from_secs(41));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn file_body_reads_remain_inside_the_shared_concurrency_limit() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let router = create_router(test_state(), None, None, None);
    let started = Arc::new(AtomicUsize::new(0));
    let polled = Arc::new(AtomicUsize::new(0));
    let mut jobs = Vec::new();
    for _ in 0..=MAX_CONCURRENT_REQUESTS {
        let router = router.clone();
        let started = started.clone();
        let polled = polled.clone();
        jobs.push(tokio::spawn(async move {
            started.fetch_add(1, Ordering::SeqCst);
            let body = Body::from_stream(futures_util::stream::once(async move {
                polled.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<Result<axum::body::Bytes, std::io::Error>>().await
            }));
            let request = Request::post("/api/v1/sessions/files/write")
                .header("content-type", "application/json")
                .body(body)
                .unwrap();
            tokio::time::timeout(Duration::from_secs(31), router.oneshot(request))
                .await
                .expect("queued file requests must remain bounded")
                .unwrap()
                .status()
        }));
    }
    for _ in 0..MAX_CONCURRENT_REQUESTS * 4 {
        if started.load(Ordering::SeqCst) == MAX_CONCURRENT_REQUESTS + 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(started.load(Ordering::SeqCst), MAX_CONCURRENT_REQUESTS + 1);
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(polled.load(Ordering::SeqCst), MAX_CONCURRENT_REQUESTS);
    for result in futures_util::future::join_all(jobs).await {
        assert_eq!(result.unwrap(), StatusCode::REQUEST_TIMEOUT);
    }
    assert_eq!(polled.load(Ordering::SeqCst), MAX_CONCURRENT_REQUESTS);
}
