use super::*;

fn fixture() -> Fixture {
    let f = Fixture::with_budget(host_budget());
    executable_fixture::write_executable(
        &f.configurations["A"].host_executable,
        include_bytes!("../../tests/support/paired_save_host.py"),
    )
    .unwrap();
    f
}
fn host_budget() -> JointBudgetPolicy {
    let mut policy = budget();
    policy.get_mut("operation").unwrap().total = 16;
    policy
}
fn router(f: &Fixture, observation: u64) -> Result<Arc<ProfileRouter>, SessionDomainError> {
    let p = f.profile("A");
    let management = f.configurations["A"].clone();
    let create = serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":management.fs_root,"allowSharedFs":false})).unwrap();
    let revision = ProfileRevision::root_with_host(
        p,
        &f.manifest("A"),
        management,
        create,
        2000,
        observation,
    )?;
    ProfileRouter::assemble(
        f.guard.clone(),
        host_budget(),
        vec![revision],
        "A".into(),
        true,
        f.clock.clone(),
    )
}
async fn open(f: &Fixture, r: &Arc<ProfileRouter>) -> SessionRecord {
    let request = f.request();
    let normalized = r
        .normalize(&SecurityContext::admin("operator"), &request)
        .await
        .unwrap();
    let capabilities = EffectiveCapabilities {
        runtime: Default::default(),
        sandbox: normalized.sandbox_capabilities.clone(),
    };
    r.open(
        f.ctx("A", "open", "source"),
        JointOpenInput {
            request,
            normalized,
            capabilities,
        },
        r.repository(),
    )
    .await
    .unwrap()
}
fn control(f: &Fixture, value: Value) {
    std::fs::write(
        f.configurations["A"].base_environment["XG_TEST_STATE"].clone() + ".control",
        value.to_string(),
    )
    .unwrap();
}
fn trace(f: &Fixture) -> Vec<Value> {
    std::fs::read_to_string(&f.configurations["A"].base_environment["XG_TEST_TRACE"])
        .unwrap_or_default()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}
fn exec(id: &str) -> session_protocol::SessionExecRequest {
    serde_json::from_value(json!({"runtime_id":id,"command":["true"],"timeout_ms":1000})).unwrap()
}
#[tokio::test]
async fn root_host_http_round_trip_and_candidate_refusal() {
    let f = fixture();
    let r = router(&f, 5000).unwrap();
    let transport = http(&f, &r);
    let token = Some("synthetic-admin-bearer");
    let (status, body) = call(
        &transport,
        "POST",
        "/api/v1/sessions/open",
        token,
        json!({"runtime_id":"source","conversation_id":"conversation","sender_id":"sender"}),
    )
    .await;
    assert!(status.is_success(), "{body}");
    let record = r.repository().get("source").await.unwrap().unwrap();
    assert_eq!(record.capabilities.sandbox.len(), 3);
    assert!(record.capabilities.runtime.is_empty());
    let (target, policy) = r
        .repository()
        .host_repository()
        .unwrap()
        .host_target("source".into())
        .await
        .unwrap();
    assert_eq!(target.native_child_id, target.root_id);
    assert!(target.branch_id.is_empty());
    assert_eq!(target.live_binding.binding_id, target.root_binding_id);
    assert_eq!(policy.paths.fs_relative_workspace, ".");
    for (path, request) in [
        (
            "files/write",
            json!({"runtime_id":"source","path":"dir/result","content_base64":"cm9vdCBieXRlcw==","create_parents":false}),
        ),
        (
            "exec",
            json!({"runtime_id":"source","command":["true"],"timeout_ms":1000}),
        ),
        (
            "files/read",
            json!({"runtime_id":"source","path":"dir/result"}),
        ),
    ] {
        let (status, body) = call(
            &transport,
            "POST",
            &format!("/api/v1/sessions/{path}"),
            token,
            request,
        )
        .await;
        assert!(status.is_success(), "{path}: {body}");
        if path == "files/read" {
            let v: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v["content_base64"], "cm9vdCBieXRlcw==");
            assert_eq!(v["evidence"]["byte_length"], 10);
            assert_eq!(v["evidence"]["relative_path"], "dir/result");
            assert!(!body.contains("native-A"));
        }
    }
    let (status, receipt) = call(
        &transport,
        "POST",
        "/api/v1/sessions/turns",
        token,
        json!({"runtime_id":"source","text":"fixture turn"}),
    )
    .await;
    assert!(status.is_success(), "{receipt}");
    let receipt: Value = serde_json::from_str(&receipt).unwrap();
    let (status, events) = call(
        &transport,
        "GET",
        &format!(
            "/api/v1/sessions/source/turns/{}/events",
            receipt["turn_id"].as_str().unwrap()
        ),
        token,
        Value::Null,
    )
    .await;
    assert!(status.is_success(), "{events}");
    assert_eq!(
        events.matches("event: turn_completed").count(),
        1,
        "{events}"
    );
    let before = trace(&f);
    for (path, request) in [
        ("checkpoint", json!({"runtime_id":"source"})),
        (
            "load",
            json!({"checkpoint_id":"unpublished","runtime_id":"new"}),
        ),
    ] {
        let (status, _) = call(
            &transport,
            "POST",
            &format!("/api/v1/sessions/{path}"),
            token,
            request,
        )
        .await;
        assert!(!status.is_success());
    }
    assert_eq!(trace(&f), before);
    // Replayed publication must retain its exact mapping, rather than re-registering it.
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    db.execute(
        "DELETE FROM joint_host_targets WHERE runtime_id='source'",
        [],
    )
    .unwrap();
    let request = f.request();
    let normalized = r
        .normalize(&SecurityContext::admin("operator"), &request)
        .await
        .unwrap();
    let capabilities = EffectiveCapabilities {
        runtime: Default::default(),
        sandbox: normalized.sandbox_capabilities.clone(),
    };
    assert!(r
        .open(
            f.ctx("A", "open", "source"),
            JointOpenInput {
                request,
                normalized,
                capabilities
            },
            r.repository()
        )
        .await
        .is_err());
}
#[tokio::test]
async fn root_host_publication_rollback_and_original_recovery() {
    let f = fixture();
    let r = router(&f, 5000).unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    db.execute_batch("CREATE TRIGGER reject_host BEFORE INSERT ON joint_host_targets BEGIN SELECT RAISE(ABORT,'fixture publication failure'); END;").unwrap();
    let app = application(&f, &r);
    let request = serde_json::from_value(
        json!({"runtime_id":"source","conversation_id":"conversation","sender_id":"sender"}),
    )
    .unwrap();
    assert!(app
        .open(&SecurityContext::admin("operator"), request)
        .await
        .is_err());
    assert!(r.repository().get("source").await.unwrap().is_none());
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_host_workspace", [], |row| row
            .get::<_, u64>(
            0
        ))
        .unwrap(),
        0
    );
    let pending = r.repository().pending_joint_operations().await.unwrap();
    assert_eq!(pending.len(), 1);
    let uuids: Vec<_> = pending[0]
        .native
        .iter()
        .map(|(n, _)| n.operation_id.clone())
        .collect();
    db.execute_batch("DROP TRIGGER reject_host").unwrap();
    r.reconcile(pending[0].clone(), r.repository())
        .await
        .unwrap();
    assert!(r.repository().get("source").await.unwrap().is_some());
    r.repository()
        .host_repository()
        .unwrap()
        .host_target("source".into())
        .await
        .unwrap();
    let mutations: Vec<_> = trace(&f)
        .into_iter()
        .filter(|v| {
            ["thinkthread.create", "thinkthread.start"].contains(&v["method"].as_str().unwrap())
        })
        .collect();
    assert_eq!(mutations.len(), 2);
    assert!(mutations
        .iter()
        .all(|v| uuids.contains(&v["params"]["operationId"].as_str().unwrap().to_string())));
}
#[tokio::test]
async fn root_host_observation_budget_and_unknown_recovery_preserve_uuid() {
    let f = fixture();
    let r = router(&f, 5000).unwrap();
    let record = open(&f, &r).await;
    control(
        &f,
        json!({"reply_delay_method":"thinkthread.exec","reply_delay_ms":1500}),
    );
    let app = application(&f, &r);
    assert!(app
        .exec(
            &SecurityContext::admin("operator"),
            exec(&record.runtime_id)
        )
        .await
        .is_ok());
    let original = trace(&f);
    assert_eq!(
        original
            .iter()
            .filter(|v| v["method"] == "thinkthread.exec")
            .count(),
        1
    );
    assert!(router(&f, 6000).is_err());
    // The same revision and original parameter are accepted, without a default being injected.
    let _same = router(&f, 5000).unwrap();
    control(
        &f,
        json!({"reply_delay_method":"thinkthread.exec","reply_delay_ms":6000}),
    );
    assert!(app
        .exec(
            &SecurityContext::admin("operator"),
            exec(&record.runtime_id)
        )
        .await
        .is_err());
    let pending: Vec<_> = r
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.stage == "unknown")
        .collect();
    assert_eq!(pending.len(), 1);
    let id = pending[0].native[0].0.operation_id.clone();
    assert_eq!(pending[0].stage, "unknown");
    let turn =
        serde_json::from_value(json!({"runtime_id":record.runtime_id,"text":"must remain fenced"}))
            .unwrap();
    assert!(app
        .submit_turn(&SecurityContext::admin("operator"), turn)
        .await
        .is_err());
    assert!(!trace(&f).iter().any(|v| v["method"] == "message.send"));
    control(
        &f,
        json!({"reply_delay_method":"operation.get","reply_delay_ms":1500}),
    );
    r.reconcile(pending[0].clone(), r.repository())
        .await
        .unwrap();
    assert_eq!(
        trace(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.exec" && v["params"]["operationId"] == id)
            .count(),
        1
    );
    assert!(trace(&f)
        .iter()
        .any(|v| v["method"] == "operation.get" && v["params"]["operationId"] == id));
    assert!(r
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .iter()
        .all(|p| p.stage != "unknown"));
}
#[tokio::test]
async fn root_host_rejects_unproven_holds_and_changed_target() {
    let f = fixture();
    let r = router(&f, 5000).unwrap();
    open(&f, &r).await;
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let (mut target, policy) = r
        .repository()
        .host_repository()
        .unwrap()
        .host_target("source".into())
        .await
        .unwrap();
    target.branch_id = "invented".into();
    assert!(r
        .repository()
        .host_repository()
        .unwrap()
        .register_host_target(target, policy)
        .await
        .is_err());
    db.execute(
        "INSERT INTO joint_refs VALUES('host_hold','unproven','root-binding-source')",
        [],
    )
    .unwrap();
    assert!(application(&f, &r)
        .exec(&SecurityContext::admin("operator"), exec("source"))
        .await
        .is_err());
    assert!(!trace(&f).iter().any(|v| v["method"] == "thinkthread.exec"));
}

#[tokio::test]
async fn legacy_root_digest_and_empty_capabilities_are_preserved() {
    let f = Fixture::new();
    let old = f.router(f.profile("A"), true).unwrap();
    let record = f.open(&old, "A", "legacy").await.unwrap();
    assert!(record.capabilities.sandbox.is_empty());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let stored: (String, String) = db
        .query_row(
            "SELECT digest,references_json FROM execution_configurations WHERE revision='A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let again = f.router(f.profile("A"), true).unwrap();
    let management = f.configurations["A"].clone();
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":management.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let changed = ProfileRevision::root_with_host(
        f.profile("A"),
        &f.manifest("A"),
        management,
        create,
        2000,
        5000,
    )
    .unwrap();
    assert!(ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![changed],
        "A".into(),
        true,
        f.clock.clone()
    )
    .is_err());
    let current: (String, String) = db
        .query_row(
            "SELECT digest,references_json FROM execution_configurations WHERE revision='A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(stored, current);
    assert!(again
        .repository()
        .get("legacy")
        .await
        .unwrap()
        .unwrap()
        .capabilities
        .sandbox
        .is_empty());
}

#[test]
fn explicit_endside_override_is_limited_to_new_root_host_revisions() {
    let f = fixture();
    let management = f.configurations["A"].clone();
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture","executableOverride":"/usr/bin/true"},"fs":management.fs_root,"allowSharedFs":false})).unwrap();
    assert!(ProfileRevision::root(
        f.profile("A"),
        &f.manifest("A"),
        management.clone(),
        create,
        2000
    )
    .is_err());
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture","executableOverride":"/usr/bin/true"},"fs":management.fs_root,"allowSharedFs":false})).unwrap();
    assert!(ProfileRevision::root_with_host(
        f.profile("A"),
        &f.manifest("A"),
        management,
        create,
        2000,
        5000
    )
    .is_ok());
}

#[tokio::test]
#[ignore = "requires an explicitly owned native Root and settled operation records"]
async fn native_owned_root_teardown() {
    use crate::sdk;
    use std::io::Write;
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("XG_ROOT_CLEANUP_CONFIG").unwrap()).unwrap(),
    )
    .unwrap();
    let context: sdk::ClientContext = serde_json::from_value(input["context"].clone()).unwrap();
    let config = ManagementConfig {
        host_executable: PathBuf::from(input["host_executable"].as_str().unwrap()),
        state_root: context.state_root,
        runtime_root: context.runtime_root,
        config_root: context.config_root,
        cache_root: context.cache_root,
        working_directory: context.working_directory,
        fs_root: context.fs_root,
        home_directory: context.home_directory.unwrap(),
        executable_search_path: context.executable_search_path,
        base_environment: context
            .environment_keys
            .iter()
            .map(|k| (k.clone(), std::env::var(k).unwrap()))
            .collect(),
        connect_timeout: Duration::from_secs(10),
    };
    let database = rusqlite::Connection::open_with_flags(
        input["database"].as_str().unwrap(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let unsettled:u64=database.query_row("SELECT count(*) FROM joint_operations WHERE stage NOT IN ('published','settled','released','compensated')",[],|r|r.get(0)).unwrap();
    assert_eq!(unsettled, 0, "unsettled operations prohibit teardown");
    let messages: u64 = database
        .query_row(
            "SELECT count(*) FROM joint_native_steps WHERE json_extract(intent_json,'$.method')='message.send'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        messages, 0,
        "Message resources require separate terminal evidence"
    );
    let roots: Vec<String> = database
        .prepare("SELECT native_id FROM joint_objects WHERE kind='root' AND absent=0")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(roots, vec![input["root_id"].as_str().unwrap().to_string()]);
    let root = roots[0].clone();
    let mut journal = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(input["journal"].as_str().unwrap())
        .unwrap();
    let mut record = |value: Value| {
        writeln!(journal, "{value}").unwrap();
        journal.sync_all().unwrap();
    };
    let client = config.connect().await.unwrap();
    let view = client
        .thinkthreads()
        .get(sdk::ThinkThreadTargetRequest {
            thinkthread_id: root.clone(),
        })
        .await
        .unwrap();
    assert_eq!(view.thinkthread_id, root);
    assert_eq!(view.root_id, root);
    assert_eq!(view.fs, config.fs_root);
    assert!(view.parent_id.is_none());
    record(json!({"kind":"before","view":view}));
    let checkpoints = client
        .checkpoints()
        .list(sdk::CheckpointListRequest {
            runtime_thinkthread_id: root.clone(),
            source_thinkthread_id: None,
            cursor: None,
            limit: 256,
        })
        .await
        .unwrap();
    assert!(checkpoints.checkpoints.is_empty() && checkpoints.next_cursor.is_none());
    for method in ["thinkthread.stop", "thinkthread.remove"] {
        let id = input[if method == "thinkthread.stop" {
            "stop_uuid"
        } else {
            "remove_uuid"
        }]
        .as_str()
        .unwrap()
        .to_string();
        record(json!({"kind":"prepared","method":method,"operation_id":id,"target":root}));
        let operation = if method == "thinkthread.stop" {
            let result = client
                .thinkthreads()
                .stop_with_operation(
                    id.clone(),
                    sdk::ThinkThreadStopRequest {
                        thinkthread_ids: vec![root.clone()],
                        force: false,
                    },
                )
                .await
                .unwrap();
            record(json!({"kind":"stop_receipt","result":result}));
            result.operation
        } else {
            let result = client
                .thinkthreads()
                .remove_with_operation(
                    id.clone(),
                    sdk::ThinkThreadRemoveRequest {
                        thinkthread_ids: vec![root.clone()],
                        force: false,
                    },
                )
                .await
                .unwrap();
            assert!(result
                .targets
                .iter()
                .all(|t| t.thinkthread_id == root && t.status == "removed"));
            record(json!({"kind":"remove_receipt","result":result}));
            result.operation
        };
        let mut settled = false;
        for _ in 0..100 {
            let view = client
                .get_operation(sdk::OperationGetRequest {
                    scope: operation.scope,
                    operation_id: id.clone(),
                })
                .await
                .unwrap();
            let value = serde_json::to_value(view).unwrap();
            assert_eq!(value["method"], method);
            record(json!({"kind":"original_operation","view":value}));
            if value["state"] == "succeeded" {
                settled = true;
                break;
            }
            assert_ne!(value["state"], "failed");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(settled, "original operation retained for reconciliation");
    }
    assert!(
        matches!(client.thinkthreads().get(sdk::ThinkThreadTargetRequest{thinkthread_id:root}).await,Err(sdk::ManagementError::Rejected(body)) if body.code=="ThinkThreadNotFound")
    );
    record(json!({"kind":"confirmed_absent","public_not_found":true}));
    client.close().await.unwrap();
}

#[tokio::test]
async fn http_router_preserves_original_host_observation_budget() {
    let mut f = fixture();
    f.configurations.get_mut("B").unwrap().connect_timeout = Duration::from_millis(100);
    let original = router(&f, 40000).unwrap();
    open(&f, &original).await;
    let revisions = [ ("A",40000), ("B",1) ].into_iter().map(|(name, observation)| {
        let management = f.configurations[name].clone();
        let create = serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":management.fs_root,"allowSharedFs":false})).unwrap();
        ProfileRevision::root_with_host(f.profile(name), &f.manifest(name), management, create, 2000, observation).unwrap()
    }).collect();
    let current = ProfileRouter::assemble(
        f.guard.clone(),
        host_budget(),
        revisions,
        "B".into(),
        true,
        f.clock.clone(),
    )
    .unwrap();
    let transport = xgovernor_server::create_router(
        xgovernor_server::SessionHttpState::new(application(&f, &current)),
        Some(xgovernor_server::TokenTable::new(
            std::collections::HashMap::from([(
                "synthetic-admin-bearer".into(),
                SecurityContext::admin("operator"),
            )]),
        )),
        Some(Role::Admin),
        None,
    );
    let token = Some("synthetic-admin-bearer");
    let (status, body) = call(
        &transport,
        "POST",
        "/api/v1/sessions/files/write",
        token,
        json!({"runtime_id":"source","path":"result","content_base64":"cm9vdCBieXRlcw=="}),
    )
    .await;
    assert!(status.is_success(), "{body}");
    for (method, path, request) in [
        (
            "thinkthread.exec",
            "exec",
            json!({"runtime_id":"source","command":["true"],"timeout_ms":1000}),
        ),
        (
            "thinkthread.read",
            "files/read",
            json!({"runtime_id":"source","path":"result"}),
        ),
        (
            "thinkthread.write",
            "files/write",
            json!({"runtime_id":"source","path":"result","content_base64":"cm9vdCBieXRlcw=="}),
        ),
    ] {
        control(
            &f,
            json!({"reply_delay_method":method,"reply_delay_ms":35000}),
        );
        let start = std::time::Instant::now();
        let (status, body) = call(
            &transport,
            "POST",
            &format!("/api/v1/sessions/{path}"),
            token,
            request,
        )
        .await;
        assert!(status.is_success(), "{path}: {body}");
        assert!(start.elapsed() >= Duration::from_secs(35));
        assert!(!current
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
            .iter()
            .any(|p| p.stage == "unknown"));
    }
    let app = application(&f, &current);
    for capability in [
        SandboxCapability::Exec,
        SandboxCapability::FileRead,
        SandboxCapability::FileWrite,
    ] {
        assert!(app
            .host_request_timeout(&SecurityContext::admin("other"), "source", &capability)
            .await
            .is_err());
        assert!(app
            .host_request_timeout(
                &SecurityContext::tenant("other", "operator"),
                "source",
                &capability
            )
            .await
            .is_err());
    }
    let before = trace(&f);
    tokio::time::pause();
    for (path, request) in [
        ("files/read", json!({"runtime_id":"source","path":"result"})),
        (
            "files/write",
            json!({"runtime_id":"source","path":"result","content_base64":"cm9vdCBieXRlcw=="}),
        ),
    ] {
        use tower::ServiceExt;
        let body = axum::body::Body::from_stream(futures_util::stream::once(async move {
            tokio::time::sleep(Duration::from_secs(35)).await;
            Ok::<_, std::io::Error>(axum::body::Bytes::from(request.to_string()))
        }));
        let request = axum::http::Request::post(format!("/api/v1/sessions/{path}"))
            .header("content-type", "application/json")
            .header("authorization", "Bearer synthetic-admin-bearer")
            .body(body)
            .unwrap();
        let start = tokio::time::Instant::now();
        let response =
            tokio::time::timeout(Duration::from_secs(31), transport.clone().oneshot(request))
                .await
                .expect("TT body deadline must remain bounded")
                .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::REQUEST_TIMEOUT);
        assert!(
            start.elapsed() >= Duration::from_secs(30)
                && start.elapsed() <= Duration::from_secs(30) + Duration::from_millis(2)
        );
        assert_eq!(trace(&f), before);
    }
    tokio::time::resume();
    let exec = trace(&f)
        .into_iter()
        .find(|v| v["method"] == "thinkthread.exec")
        .unwrap();
    assert_eq!(exec["params"]["timeoutMs"], "1000");
}
