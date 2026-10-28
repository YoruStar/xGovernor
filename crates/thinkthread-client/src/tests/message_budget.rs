use super::*;

fn fixture() -> Fixture {
    let f = Fixture::new();
    executable_fixture::write_executable(
        &f.configurations["A"].host_executable,
        include_bytes!("../../tests/support/paired_save_host.py"),
    )
    .unwrap();
    f
}

fn revision(
    f: &Fixture,
    name: &str,
    message: Option<u64>,
) -> Result<ProfileRevision, SessionDomainError> {
    let management = f.configurations[name].clone();
    let create = serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":management.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    ProfileRevision::root_with_observation_budgets(
        f.profile(name),
        &f.manifest(name),
        management,
        create,
        500,
        Some(5000),
        message,
    )
}

fn router(f: &Fixture, message: Option<u64>) -> Arc<ProfileRouter> {
    ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision(f, "A", message).unwrap()],
        "A".into(),
        true,
        f.clock.clone(),
    )
    .unwrap()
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

fn delay(f: &Fixture, name: &str) {
    std::fs::write(
        f.configurations[name].base_environment["XG_TEST_STATE"].clone() + ".control",
        json!({"reply_delay_method":"message.wait","reply_delay_ms":1200}).to_string(),
    )
    .unwrap();
}

#[test]
fn message_budget_bounds_and_legacy_identity() {
    let f = fixture();
    for ms in [0, 86_400_001, u64::MAX] {
        assert!(revision(&f, "A", Some(ms)).is_err());
    }
    for ms in [1, 3_630_000, 86_400_000] {
        assert!(revision(&f, "A", Some(ms)).is_ok());
    }
    let management = f.configurations["A"].clone();
    let create = serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":management.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let legacy = ProfileRevision::root_with_host(
        f.profile("A"),
        &f.manifest("A"),
        management,
        create,
        500,
        5000,
    )
    .unwrap();
    let old = ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![legacy],
        "A".into(),
        true,
        f.clock.clone(),
    )
    .unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let stored = || -> (String, String) {
        db.query_row(
            "SELECT digest,references_json FROM execution_configurations WHERE revision='A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let original = stored();
    drop(old);
    // The lifecycle timeout is not part of the existing revision digest.
    let _same = router(&f, None);
    assert_eq!(original, stored());
    assert!(serde_json::from_str::<Value>(&original.1)
        .unwrap()
        .get("root_message")
        .is_none());
    assert!(ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision(&f, "A", Some(4000)).unwrap()],
        "A".into(),
        true,
        f.clock.clone(),
    )
    .is_err());
    assert_eq!(original, stored());
}

#[tokio::test]
async fn message_budget_outlives_lifecycle_timeout_over_http() {
    let f = fixture();
    let r = router(&f, Some(4000));
    open(&f, &r).await;
    delay(&f, "A");
    let transport = http(&f, &r);
    let token = Some("synthetic-admin-bearer");
    let (status, receipt) = call(
        &transport,
        "POST",
        "/api/v1/sessions/turns",
        token,
        json!({"runtime_id":"source","text":"delayed reply","client_request_id":"key"}),
    )
    .await;
    assert!(status.is_success(), "{receipt}");
    let receipt: Value = serde_json::from_str(&receipt).unwrap();
    let start = tokio::time::Instant::now();
    let (_, events) = call(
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
    assert!(start.elapsed() >= Duration::from_millis(1000));
    assert!(events.contains("turn_completed"), "{events}");
    assert!(!events.contains("turn_failed"), "{events}");
    assert_eq!(events.matches("event: turn_completed").count(), 1);
    assert!(r
        .repository()
        .get_joint_turn("source".into(), "key".into())
        .await
        .unwrap()
        .unwrap()
        .terminal
        .unwrap()
        .failure
        .is_none());
}

#[tokio::test]
async fn message_budget_expiry_and_legacy_expiry_preserve_fence() {
    for message in [None, Some(300)] {
        let f = fixture();
        let r = router(&f, message);
        open(&f, &r).await;
        delay(&f, "A");
        let app = application(&f, &r);
        let submitted = app
            .submit_turn(
                &SecurityContext::admin("operator"),
                serde_json::from_value(
                    json!({"runtime_id":"source","text":"late","client_request_id":"key"}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let events = cancel_events(submitted).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["error"]["code"], "message_unresolved");
        let pending = r.repository().pending_joint_operations().await.unwrap();
        let pending = pending
            .iter()
            .find(|p| p.request.context.operation == "turn")
            .unwrap();
        assert!(r
            .repository()
            .joint_turn_result(pending.admission.clone())
            .await
            .unwrap()
            .is_none());
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let held: i64 = db
            .query_row("SELECT count(*) FROM joint_fences", [], |r| r.get(0))
            .unwrap();
        assert!(held > 0);
        assert_eq!(pending.native.len(), 1);
        assert!(pending.native[0].1.is_some());
        assert!(app
            .submit_turn(
                &SecurityContext::admin("operator"),
                serde_json::from_value(
                    json!({"runtime_id":"source","text":"new","client_request_id":"new"})
                )
                .unwrap()
            )
            .await
            .is_err());
    }
}

#[tokio::test]
async fn message_recovery_uses_original_revision_and_uuid_after_default_changes() {
    let f = fixture();
    let r = router(&f, Some(4000));
    let session = open(&f, &r).await;
    let submitted = r
        .submit_turn(
            f.ctx("A", "turn", "source"),
            session,
            serde_json::from_value(
                json!({"runtime_id":"source","text":"recover","client_request_id":"key"}),
            )
            .unwrap(),
            "turn-id".into(),
            r.repository(),
        )
        .await
        .unwrap();
    drop(submitted);
    let pending = r
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.request.context.operation == "turn")
        .unwrap();
    let original = pending.native[0].0.operation_id.clone();
    let admission = pending.admission.clone();
    drop(r);
    delay(&f, "A");
    let reopened = ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![
            revision(&f, "A", Some(4000)).unwrap(),
            revision(&f, "B", Some(100)).unwrap(),
        ],
        "B".into(),
        true,
        f.clock.clone(),
    )
    .unwrap();
    reopened
        .reconcile(pending, reopened.repository())
        .await
        .unwrap();
    assert!(reopened
        .repository()
        .joint_turn_result(admission)
        .await
        .unwrap()
        .unwrap()
        .failure
        .is_none());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let (uuid, count): (String, i64) = db
        .query_row(
            "SELECT operation_id,count(*) FROM joint_native_steps WHERE step='message'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(uuid, original);
    assert_eq!(count, 1);
    let references: String = db
        .query_row(
            "SELECT references_json FROM execution_configurations WHERE revision='A'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&references).unwrap()["root_message"]
            ["observation_timeout_ms"],
        4000
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "message.send")
            .count(),
        1
    );
    assert!(ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision(&f, "A", Some(100)).unwrap()],
        "A".into(),
        true,
        f.clock.clone()
    )
    .is_err());
}
