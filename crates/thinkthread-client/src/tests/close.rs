use super::*;
fn db(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open(f.root.path().join("db")).unwrap()
}
fn count(f: &Fixture, sql: &str) -> i64 {
    db(f).query_row(sql, [], |r| r.get(0)).unwrap()
}

#[tokio::test]
async fn retained_root_close_preserves_candidate_and_repeated_live_loads() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let cp = a
        .checkpoint(&ctx, checkpoint("source"))
        .await
        .unwrap()
        .checkpoint_id;
    let before = mutations(&f).len();
    let closed = a.close(&ctx, "source", Default::default()).await.unwrap();
    assert_eq!(
        closed.status,
        session_protocol::SessionLifecycleStatus::Closed
    );
    assert_eq!(mutations(&f).len(), before);
    assert_eq!(
        a.close(&ctx, "source", Default::default()).await.unwrap(),
        closed
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_bindings WHERE id='root-binding-source' AND state='active'"
        ),
        1
    );
    assert_eq!(count(&f,"SELECT count(*) FROM joint_operations WHERE binding_id='root-binding-source' AND json_extract(request_json,'$.context.operation')='open' AND stage='published'"),1);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_reservations WHERE kind='root' AND state!='released'"
        ),
        1
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_reservations WHERE kind='session' AND state!='released'"
        ),
        0
    );
    assert_eq!(count(&f,"SELECT count(*) FROM joint_sessions WHERE status='closed' AND json_extract(body,'$.last_error')='candidate_hold'"),1);
    for id in ["live-one", "live-two"] {
        a.load_checkpoint(&ctx, load_request(&cp, id))
            .await
            .unwrap();
        let proofs = count(
            &f,
            "SELECT count(*) FROM joint_cleanup_items_v1 WHERE state='pending'",
        );
        let first = a.close(&ctx, id, Default::default()).await.unwrap();
        let n = mutations(&f).len();
        assert_eq!(a.close(&ctx, id, Default::default()).await.unwrap(), first);
        assert_eq!(mutations(&f).len(), n);
        assert_eq!(
            count(
                &f,
                "SELECT count(*) FROM joint_refs WHERE kind='candidate_live'"
            ),
            0
        );
        assert_eq!(count(&f,"SELECT count(*) FROM joint_candidate_allocations_v1 WHERE kind='live_child' AND state!='released'"),0);
        assert_eq!(
            count(
                &f,
                "SELECT count(*) FROM joint_cleanup_items_v1 WHERE state='pending'"
            ),
            proofs
        );
        assert_eq!(count(&f,"SELECT count(*) FROM joint_candidate_allocations_v1 WHERE kind='proof_checkpoint' AND state!='released'"),proofs);
        assert_eq!(
            count(
                &f,
                "SELECT count(*) FROM joint_candidates_v1 WHERE state='available'"
            ),
            1
        );
    }
    assert!(a.checkpoint(&ctx, checkpoint("source")).await.is_err());
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL"
        ),
        0
    );
}

#[tokio::test]
async fn unreferenced_root_close_deletes_once_and_tombstones() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let first = a.close(&ctx, "source", Default::default()).await.unwrap();
    let before = mutations(&f).len();
    assert_eq!(
        a.close(&ctx, "source", Default::default()).await.unwrap(),
        first
    );
    assert_eq!(mutations(&f).len(), before);
    assert_eq!(
        count(&f, "SELECT count(*) FROM joint_objects WHERE absent=0"),
        0
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_reservations WHERE state!='released'"
        ),
        0
    );
}

#[tokio::test]
async fn close_recovers_original_remove_after_lost_response() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    control(&f, json!({"drop_method":"thinkthread.remove"}));
    assert!(a.close(&ctx, "source", Default::default()).await.is_err());
    a.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.remove")
            .count(),
        1
    );
    assert_eq!(
        router
            .repository()
            .get("source")
            .await
            .unwrap()
            .unwrap()
            .status,
        SessionStatus::Closed
    );
}

#[tokio::test]
async fn concurrent_close_has_one_native_owner() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let (one, two) = tokio::join!(
        a.close(&ctx, "source", Default::default()),
        a.close(&ctx, "source", Default::default())
    );
    assert_eq!(one.unwrap(), two.unwrap());
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.remove")
            .count(),
        1
    );
}
#[tokio::test]
async fn failed_close_is_bounded_and_retains_fence_after_restart() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    control(&f, json!({"fail_method":"thinkthread.remove"}));
    assert!(a.close(&ctx, "source", Default::default()).await.is_err());
    for _ in 0..20 {
        let _ = a.reconcile_snapshot_intents().await;
    }
    let before = mutations(&f).len();
    let recovered = app(&f, &router, true);
    let _ = recovered.reconcile_snapshot_intents().await;
    assert_eq!(before, mutations(&f).len());
    assert_eq!(count(&f,"SELECT count(*) FROM joint_native_steps WHERE json_extract(outcome_json,'$.payload.blocker')='close_observation_budget_exhausted'"),1);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder='close:source'"
        ),
        1
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_reservations WHERE state!='released'"
        ),
        2
    );
}
#[tokio::test]
async fn loaded_close_rejects_identity_drift_before_any_mutation() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let cp = a
        .checkpoint(&ctx, checkpoint("source"))
        .await
        .unwrap()
        .checkpoint_id;
    a.load_checkpoint(&ctx, load_request(&cp, "live"))
        .await
        .unwrap();
    let before = mutations(&f).len();
    control(
        &f,
        json!({"view_field":"parentId","view_value":"another-root"}),
    );
    assert!(a.close(&ctx, "live", Default::default()).await.is_err());
    assert_eq!(before, mutations(&f).len());
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_refs WHERE kind='candidate_live'"
        ),
        1
    );
}
#[tokio::test]
async fn recovered_lease_reaper_uses_close_and_excludes_closed_root_holds() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let leases = Arc::new(SessionLeaseTable::new());
    let a = app(&f, &router, true).with_lease_table(leases.clone());
    a.restore_tenant_session_counts().await.unwrap();
    assert_eq!(leases.snapshot().await.len(), 1);
    let reaper = spawn_orphan_reaper_with_config(
        a.clone(),
        leases.clone(),
        OrphanReaperConfig {
            threshold: Duration::from_millis(5),
            interval: Duration::from_millis(10),
        },
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if router
                .repository()
                .get("source")
                .await
                .unwrap()
                .unwrap()
                .status
                == SessionStatus::Closed
                && leases.snapshot().await.is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    reaper.abort();
    a.restore_tenant_session_counts().await.unwrap();
    assert!(leases.snapshot().await.is_empty());
}
#[tokio::test]
async fn recovered_unattached_watch_accepts_real_heartbeat() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let leases = Arc::new(SessionLeaseTable::new());
    let a = app(&f, &router, true).with_lease_table(leases.clone());
    a.restore_tenant_session_counts().await.unwrap();
    leases
        .heartbeat("source", "client", None, None)
        .await
        .unwrap();
    assert_eq!(leases.snapshot().await[0].1, "client");
    assert!(a
        .close(
            &SecurityContext::admin("operator"),
            "source",
            Default::default()
        )
        .await
        .is_err());
    a.close(
        &SecurityContext::admin("operator"),
        "source",
        session_protocol::SessionLeaseClaim {
            client_id: Some("client".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn close_process_crash_windows_keep_original_steps() {
    use std::os::unix::process::CommandExt;
    for loaded in [false, true] {
        for (phase, action) in [
            ("persisted", "close_stop"),
            ("claimed", "close_stop"),
            ("sent", "close_stop"),
            ("recorded", "close_stop"),
            ("persisted", "close_remove"),
            ("claimed", "close_remove"),
            ("sent", "close_remove"),
            ("recorded", "close_remove"),
            ("recorded", "close_absence"),
            ("before_commit", "close_release"),
            ("committed", "close_release"),
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut input = process_input(root.path());
            input["defer_save"] = json!(!loaded);
            input["profile"]["experimental_candidate_save"]["allow_load"] = json!(true);
            std::fs::write(
                root.path().join("input.json"),
                serde_json::to_vec(&input).unwrap(),
            )
            .unwrap();
            wait_process(
                root.path(),
                start_process(root.path(), "open-save", false),
                "open-save",
            );
            if loaded {
                let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
                let cp: String = db
                    .query_row("SELECT checkpoint_id FROM joint_checkpoints", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                input["load_checkpoint"] = json!(cp);
                input["load_runtime"] = json!("loaded");
                input["close_runtime"] = json!("loaded");
                std::fs::write(
                    root.path().join("input.json"),
                    serde_json::to_vec(&input).unwrap(),
                )
                .unwrap();
                wait_process(
                    root.path(),
                    start_process(root.path(), "load", false),
                    "load",
                );
            }
            let control = root.path().join("crash.json");
            std::fs::write(
                &control,
                serde_json::to_vec(&json!({"phase":phase,"action":action})).unwrap(),
            )
            .unwrap();
            let mut child = start_process(root.path(), "close", true);
            let marker = root.path().join("crash.json.reached");
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while !marker.exists() {
                assert!(child.try_wait().unwrap().is_none(), "{phase}/{action}");
                assert!(std::time::Instant::now() < deadline, "{phase}/{action}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let killed = std::process::Command::new("kill")
                .args(["-KILL", "--", &format!("-{}", child.id())])
                .process_group(0)
                .status()
                .unwrap();
            assert!(killed.success());
            child.wait().unwrap();
            std::fs::remove_file(&control).unwrap();
            if phase == "claimed" {
                // Claimed but never sent is indistinguishable from response loss: no resend is authorized.
                for _ in 0..16 {
                    let _ = std::process::Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--exact",
                            "profile_tests::candidate_save::native_experimental_candidate_worker",
                            "--ignored",
                        ])
                        .env("XG_NATIVE_SAVE_CONFIG", root.path().join("input.json"))
                        .env("XG_NATIVE_SAVE_MODE", "resume-blocked")
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .status()
                        .unwrap();
                }
            } else {
                wait_process(
                    root.path(),
                    start_process(root.path(), "resume", false),
                    "resume",
                );
            }
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            let status: String = db
                .query_row(
                    "SELECT status FROM joint_sessions WHERE runtime_id=?1",
                    [if loaded { "loaded" } else { "source" }],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                status,
                if phase == "claimed" { "idle" } else { "closed" },
                "{phase}/{action}"
            );
            let raw =
                std::fs::read_to_string(input["environment"]["XG_TEST_TRACE"].as_str().unwrap())
                    .unwrap();
            let mut ids = BTreeSet::new();
            for line in raw.lines() {
                let v: Value = serde_json::from_str(line).unwrap();
                if v["method"] != "operation.get" {
                    if let Some(id) = v["params"]["operationId"].as_str() {
                        assert!(
                            ids.insert(id.to_owned()),
                            "duplicate UUID at {phase}/{action}"
                        );
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn close_configuration_drift_is_a_durable_blocker_without_native_calls() {
    let f = fixture();
    let p = load_profile(&f);
    let native = p.candidate_startup.as_ref().unwrap().native_config.clone();
    let router = f.router(p, true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let before = mutations(&f).len();
    std::fs::write(native, "[lsp]\nenabled=true\n").unwrap();
    assert!(app(&f, &router, true)
        .close(
            &SecurityContext::admin("operator"),
            "source",
            Default::default()
        )
        .await
        .is_err());
    assert_eq!(mutations(&f).len(), before);
    assert_eq!(count(&f,"SELECT count(*) FROM joint_native_steps WHERE json_extract(outcome_json,'$.payload.blocker')='configuration_changed'"),1);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder='close:source'"
        ),
        1
    );
}

#[tokio::test]
async fn loaded_close_preserves_sibling_and_cleanup_only_root_hold() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let cp = a
        .checkpoint(&ctx, checkpoint("source"))
        .await
        .unwrap()
        .checkpoint_id;
    for id in ["one", "two"] {
        a.load_checkpoint(&ctx, load_request(&cp, id))
            .await
            .unwrap();
    }
    a.close(&ctx, "one", Default::default()).await.unwrap();
    assert!(a.check_alive(&ctx, "two").await.unwrap());
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_refs WHERE kind='candidate_live'"
        ),
        1
    );
    a.close(&ctx, "two", Default::default()).await.unwrap();
    // A typed fixture represents the future state after K disposal, leaving the independent proof hold.
    db(&f).execute("DELETE FROM joint_refs WHERE kind='binding' AND public_id IN (SELECT binding_id FROM joint_candidates_v1)",[]).unwrap();
    a.close(&ctx, "source", Default::default()).await.unwrap();
    assert_eq!(
        router
            .repository()
            .get("source")
            .await
            .unwrap()
            .unwrap()
            .last_error
            .as_deref(),
        Some("cleanup_hold")
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_bindings WHERE id='root-binding-source' AND state='active'"
        ),
        1
    );
}

#[tokio::test]
async fn close_retains_needs_recovery_then_queries_original_uuid() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    control(
        &f,
        json!({"drop_method":"thinkthread.stop","stop_domain":"needs_recovery"}),
    );
    assert!(a.close(&ctx, "source", Default::default()).await.is_err());
    assert!(a.reconcile_snapshot_intents().await.is_err());
    assert_eq!(count(&f,"SELECT count(*) FROM joint_native_steps WHERE json_extract(outcome_json,'$.state')='needs_recovery'"),1);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder='close:source'"
        ),
        1
    );
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.stop")
            .count(),
        1
    );
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.remove")
            .count(),
        0
    );
    control(&f, json!({}));
    a.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        router
            .repository()
            .get("source")
            .await
            .unwrap()
            .unwrap()
            .status,
        SessionStatus::Closed
    );
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "thinkthread.stop")
            .count(),
        1
    );
}

#[tokio::test]
async fn missing_root_reclaim_uses_the_persistent_close_path() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let a = app(&f, &router, true);
    let ctx = SecurityContext::admin("operator");
    let path = &f.configurations["A"].base_environment["XG_TEST_STATE"];
    let mut state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    state["objects"] = json!({});
    std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
    assert!(!a.check_alive(&ctx, "source").await.unwrap());
    let before = mutations(&f).len();
    let result = a.reclaim(&ctx, "source").await.unwrap();
    assert_eq!(
        result.status,
        session_protocol::SessionLifecycleStatus::Closed
    );
    assert_eq!(before, mutations(&f).len());
    assert!(router
        .repository()
        .get("source")
        .await
        .unwrap()
        .unwrap()
        .last_error
        .as_deref()
        .unwrap()
        .contains("provider sandbox no longer exists"));
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_operations WHERE id='close:source' AND stage='released'"
        ),
        1
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_reservations WHERE state!='released'"
        ),
        0
    );
}
