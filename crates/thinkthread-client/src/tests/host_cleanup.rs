use super::*;

fn host_router(f: &Fixture) -> Arc<ProfileRouter> {
    let config = f.configurations["A"].clone();
    let create = serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"allowSharedFs":false})).unwrap();
    let mut profile = load_profile(f);
    profile.research_limits.wall_timeout_ms = 30_000;
    let revision =
        ProfileRevision::root_with_host(profile, &f.manifest("A"), config, create, 3000, 5000)
            .unwrap();
    ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision],
        "A".into(),
        true,
        f.clock.clone(),
    )
    .unwrap()
}
fn assert_released(f: &Fixture) {
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    for sql in [
        "SELECT count(*) FROM joint_host_allocations WHERE state!='released'",
        "SELECT count(*) FROM joint_refs WHERE kind='host_hold'",
        "SELECT count(*) FROM joint_host_intents WHERE json_extract(body,'$.cleanup_state')!='done'",
    ] {
        assert_eq!(db.query_row(sql, [], |r| r.get::<_, u64>(0)).unwrap(), 0, "{sql}");
    }
}

#[tokio::test]
async fn root_and_loaded_http_operations_reuse_bounded_host_capacity() {
    for id in ["source", "loaded"] {
        let f = fixture();
        let router = host_router(&f);
        let app = app(&f, &router, true);
        let ctx = SecurityContext::admin("operator");
        let mut request = f.request();
        request.runtime_id = Some("source".into());
        app.open(&ctx, request).await.unwrap();
        let http = xgovernor_server::create_router(
            xgovernor_server::SessionHttpState::new(app.clone()),
            Some(xgovernor_server::TokenTable::new(
                std::collections::HashMap::from([("synthetic-admin-bearer".into(), ctx.clone())]),
            )),
            Some(Role::Admin),
            None,
        );
        if id == "loaded" {
            let saved = app.checkpoint(&ctx, checkpoint("source")).await.unwrap();
            app.load_checkpoint(&ctx, load_request(&saved.checkpoint_id, id))
                .await
                .unwrap();
        }
        let (_, policy) = router
            .repository()
            .host_repository()
            .unwrap()
            .host_target(id.into())
            .await
            .unwrap();
        assert_eq!(policy.max_inflight, 16);
        for i in 0..100 {
            let (route, request) = match i % 3 {
                0 => (
                    "files/write",
                    json!({"runtime_id":id,"path":"uploads/capacity","content_base64":"c2VlZA==","create_parents":i % 2 == 0}),
                ),
                1 => (
                    "files/read",
                    json!({"runtime_id":id,"path":"uploads/capacity"}),
                ),
                _ => (
                    "exec",
                    json!({"runtime_id":id,"command":["true"],"timeout_ms":1000}),
                ),
            };
            let (status, body) = call(
                &http,
                "POST",
                &format!("/api/v1/sessions/{route}"),
                Some("synthetic-admin-bearer"),
                request,
            )
            .await;
            assert!(status.is_success(), "{id}/{i}/{route}: {body}");
            if i % 3 == 1 {
                let response: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(response["content_base64"], "c2VlZA==");
                assert_eq!(response["evidence"]["byte_length"], 4);
            }
            assert_released(&f);
        }
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_host_intents", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            100
        );
        let native = mutations(&f);
        assert_eq!(
            native
                .iter()
                .filter(|v| v["method"] == "thinkthread.write")
                .count(),
            34
        );
        assert_eq!(
            native
                .iter()
                .filter(|v| v["method"] == "thinkthread.exec")
                .count(),
            50
        );
        let identities: BTreeSet<_> = native
            .iter()
            .map(|v| v["params"]["operationId"].as_str().unwrap())
            .collect();
        assert_eq!(identities.len(), native.len());
    }
}

#[tokio::test]
async fn committed_cleanup_failure_reopens_and_releases_without_native_calls() {
    for loaded in [false, true] {
        let f = fixture();
        let router = host_router(&f);
        let a = app(&f, &router, true);
        let ctx = SecurityContext::admin("operator");
        let mut request = f.request();
        request.runtime_id = Some("source".into());
        a.open(&ctx, request).await.unwrap();
        let id = if loaded {
            let cp = a.checkpoint(&ctx, checkpoint("source")).await.unwrap();
            a.load_checkpoint(&ctx, load_request(&cp.checkpoint_id, "loaded"))
                .await
                .unwrap();
            "loaded"
        } else {
            "source"
        };
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        db.execute_batch("CREATE TRIGGER fail_host_release BEFORE UPDATE ON joint_host_allocations WHEN NEW.state='released' BEGIN SELECT RAISE(ABORT,'cleanup failpoint'); END").unwrap();
        let request = serde_json::from_value(
            json!({"runtime_id":id,"path":"result","content_base64":"eA==","create_parents":false}),
        )
        .unwrap();
        assert!(a.write_file(&ctx, request).await.is_err());
        let pending = router
            .repository()
            .host_repository()
            .unwrap()
            .pending_hosts()
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        let original = pending[0].clone();
        assert!(original.result.is_some());
        assert_eq!(original.cleanup_state, "pending");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_host_allocations WHERE state!='released'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_refs WHERE kind='host_hold'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            1
        );
        db.execute_batch("DROP TRIGGER fail_host_release").unwrap();
        let calls = mutations(&f);
        drop(a);
        drop(router);
        let router = host_router(&f);
        let a = app(&f, &router, true);
        let (first, second) = tokio::join!(
            a.reconcile_snapshot_intents(),
            a.reconcile_snapshot_intents()
        );
        first.unwrap();
        second.unwrap();
        assert_released(&f);
        let mut expected = original.clone();
        expected.cleanup_state = "done".into();
        let actual = router
            .repository()
            .host_repository()
            .unwrap()
            .host_intent(original.access.admission.intent_id.clone())
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(expected).unwrap(),
            serde_json::to_value(actual).unwrap()
        );
        assert_eq!(calls, mutations(&f));
    }
}
