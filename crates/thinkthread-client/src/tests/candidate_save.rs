use super::*;
fn policy() -> JointCandidateCountPolicyV1 {
    JointCandidateCountPolicyV1 {
        policy_ref: "candidate-counts/v1".into(),
        limits: [
            ("root", 4),
            ("live_child", 4),
            ("backing_child", 8),
            ("proof_checkpoint", 8),
            ("retained_checkpoint", 8),
            ("pending_child", 4),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v))
        .collect(),
        retained_per_runtime: 16,
        retained_per_source: 8,
        active_per_runtime: 2,
        active_per_target: 1,
        max_primary_attempts: 8,
        max_observations: 16,
    }
}
fn fixture() -> Fixture {
    let mut f = Fixture::new();
    let config = f.configurations.get_mut("A").unwrap();
    std::fs::write(
        &config.host_executable,
        include_str!("../../tests/support/paired_save_host.py"),
    )
    .unwrap();
    f.owner_timeout_ms = 3000;
    f
}
fn permit() -> ExperimentalCandidateSavePermitV1 {
    let policy = policy();
    ExperimentalCandidateSavePermitV1 {
        approval_ref: "research/save".into(),
        principal: "operator".into(),
        tenant_key: ADMIN_OWNER_REF.into(),
        profile_revision: "A".into(),
        release_ref: "alpha12".into(),
        expires_at_ms: 1000,
        environment_scope: "workspace_files_and_agent_session".into(),
        policy_digest: policy.digest(),
        policy,
    }
}
fn profile(f: &Fixture) -> ExecutionProfile {
    let mut p = f.profile("A");
    p.experimental_candidate_save = Some(permit());
    p.research_limits.wall_timeout_ms = 3000;
    p
}
fn app(f: &Fixture, router: &Arc<ProfileRouter>, enabled: bool) -> SessionApplication {
    let ids = Arc::new(Ids(AtomicU64::new(1)));
    SessionApplication::with_runtime_registry(
        ROOT_RUNTIME_KIND,
        [RuntimeRegistration::new(
            Arc::new(BoundaryRuntime),
            Default::default(),
            router.clone(),
        )
        .with_joint_lifecycle(router.clone())
        .with_experimental_joint_checkpoint(enabled)],
        router.repository(),
        ids.clone(),
        ids,
        f.clock.clone(),
    )
    .unwrap()
}
fn checkpoint(id: &str) -> session_protocol::SessionCheckpointRequest {
    serde_json::from_value(json!({"runtime_id":id})).unwrap()
}
fn control(f: &Fixture, value: Value) {
    std::fs::write(
        f.configurations["A"].base_environment["XG_TEST_STATE"].clone() + ".control",
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}
fn mutations(f: &Fixture) -> Vec<Value> {
    let path = &f.configurations["A"].base_environment["XG_TEST_TRACE"];
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["params"]["operationId"].is_string() && v["method"] != "operation.get")
        .collect()
}
#[tokio::test]
async fn experimental_candidate_public_save_preserves_declarations_and_continues_source() {
    let f = fixture();
    let profile = profile(&f);
    let declaration = profile.declaration.clone();
    let router = f.router(profile, true).unwrap();
    let source = f.open(&router, "A", "source").await.unwrap();
    let caps = source.capabilities.clone();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    assert_eq!(
        saved.checkpoint_scope,
        session_protocol::SessionCheckpointScope::Full
    );
    let record = router
        .repository()
        .get_joint_checkpoint(&saved.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let k = router
        .repository()
        .get_joint_binding(record.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_eq!(k.state, "available");
    assert_ne!(k.logical_root_id, k.lifecycle_parent_id);
    assert_eq!(caps, source.capabilities);
    assert_eq!(declaration, f.profile("A").declaration);
    let request = serde_json::from_value(
        json!({"runtime_id":"source","text":"continue","client_request_id":"after-save"}),
    )
    .unwrap();
    let submitted = router
        .submit_turn(
            f.ctx("A", "turn", "source"),
            source.clone(),
            request,
            "after-save".into(),
            router.repository(),
        )
        .await
        .unwrap();
    submitted.terminal.unwrap().await.unwrap();
    let current = router
        .repository()
        .get_joint_binding(k.binding.clone())
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_eq!(
        serde_json::to_value(current).unwrap(),
        serde_json::to_value(k).unwrap()
    );
    let calls = mutations(&f);
    assert_eq!(
        calls
            .iter()
            .filter(|v| v["method"] == "thinkthread.fork")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|v| v["method"] == "checkpoint.create")
            .count(),
        2
    );
}
#[tokio::test]
async fn experimental_candidate_default_switch_refuses_without_persistent_changes() {
    let f = fixture();
    let router = f.router(profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, false);
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    assert!(application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(count, mutations(&f).len());
}
#[tokio::test]
async fn experimental_candidate_permit_fields_fail_before_any_mutation() {
    for fault in [
        "principal",
        "tenant",
        "revision",
        "release",
        "expiry",
        "scope",
        "digest",
        "missing",
    ] {
        let f = fixture();
        let mut p = profile(&f);
        let permit = p.experimental_candidate_save.as_mut().unwrap();
        match fault {
            "principal" => permit.principal = "other".into(),
            "tenant" => permit.tenant_key = "tenant/other".into(),
            "revision" => permit.profile_revision = "other".into(),
            "release" => permit.release_ref = "other".into(),
            "expiry" => permit.expires_at_ms = 100,
            "scope" => permit.environment_scope = "task_image".into(),
            "digest" => permit.policy_digest = "wrong".into(),
            _ => {}
        }
        if fault == "missing" {
            p.experimental_candidate_save = None;
        }
        let router = f.router(p, true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let count = mutations(&f).len();
        assert!(
            application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(
            before,
            owned_snapshot::database(&f.root.path().join("db")),
            "{fault}"
        );
        assert_eq!(count, mutations(&f).len(), "{fault}");
    }
}
#[tokio::test]
async fn experimental_candidate_dropped_response_reconciles_original_identity() {
    for method in [
        "checkpoint.create",
        "thinkthread.fork",
        "thinkthread.start",
        "thinkthread.stop",
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, json!({"drop_method":method}));
        let application = app(&f, &router, true);
        let _ = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await;
        for pending in router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
        {
            router
                .reconcile(pending, router.repository())
                .await
                .unwrap();
        }
        let calls = mutations(&f);
        let mut ids = BTreeSet::new();
        for call in calls {
            assert!(ids.insert(call["params"]["operationId"].as_str().unwrap().to_owned()));
        }
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidates_v1 WHERE state='available'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            1,
            "{method}"
        );
    }
}
#[tokio::test]
async fn experimental_candidate_domain_in_progress_holds_owner_and_source_fence() {
    let f = fixture();
    let router = f.router(profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    control(&f, json!({"domain_state":"needs_recovery"}));
    assert!(app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
    let before = mutations(&f).len();
    assert!(app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
    control(&f, json!({}));
    for pending in router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
    {
        router
            .reconcile(pending, router.repository())
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires an explicitly provisioned native deployment"]
async fn native_experimental_candidate_worker() {
    use std::io::Write;
    use xgovernor_thinkthread_client::{sdk, ManagementConfig};
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("XG_NATIVE_SAVE_CONFIG").unwrap()).unwrap(),
    )
    .unwrap();
    let mode = std::env::var("XG_NATIVE_SAVE_MODE").unwrap();
    let mut journal = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(input["journal"].as_str().unwrap())
        .unwrap();
    let mut emit = |kind: &str, data: Value| {
        writeln!(journal, "{}", json!({"kind":kind,"data":data})).unwrap();
        journal.sync_all().unwrap();
    };
    let c: sdk::ClientContext = serde_json::from_value(input["context"].clone()).unwrap();
    let config = ManagementConfig {
        host_executable: PathBuf::from(input["host_executable"].as_str().unwrap()),
        state_root: c.state_root,
        runtime_root: c.runtime_root,
        config_root: c.config_root,
        cache_root: c.cache_root,
        working_directory: c.working_directory,
        fs_root: c.fs_root,
        home_directory: c.home_directory.unwrap(),
        executable_search_path: c.executable_search_path,
        base_environment: c
            .environment_keys
            .iter()
            .map(|k| (k.clone(), std::env::var(k).unwrap()))
            .collect(),
        connect_timeout: Duration::from_secs(10),
    };
    let mut p: ExecutionProfile = serde_json::from_value(input["profile"].clone()).unwrap();
    p.context_digest = management_config_digest(&config);
    let permit = p.experimental_candidate_save.as_mut().unwrap();
    permit.policy_digest = permit.policy.digest();
    let budget: JointBudgetPolicy = [
        ("session", 8),
        ("root", 8),
        ("checkpoint", 32),
        ("operation", 64),
        ("record_bytes", 16_000_000),
    ]
    .into_iter()
    .map(|(k, total)| {
        (
            k.into(),
            JointResourceBudget {
                total,
                recovery_reserve: 0,
            },
        )
    })
    .collect();
    let database_path = std::path::Path::new(input["database"].as_str().unwrap());
    if !database_path.exists() {
        drop(SqliteSessionRepository::open(database_path).unwrap());
    }
    let guard = DeploymentGuard::acquire(
        std::path::Path::new(input["database"].as_str().unwrap()),
        &p.deployment_id,
        std::path::Path::new(input["locks"].as_str().unwrap()),
        &[PathBuf::from(input["resource_root"].as_str().unwrap())],
        &budget,
    )
    .unwrap();
    let manifest = DeploymentManifest {
        host_sha256: host_bytes_digest(&std::fs::read(&config.host_executable).unwrap()),
        owner_kind: p.owner_kind.clone(),
        runtime_kind: p.runtime_kind.clone(),
        backing_schema: p.backing_schema.clone(),
        deployment_id: p.deployment_id.clone(),
        context_ref: p.context_ref.clone(),
        context_digest: p.context_digest.clone(),
        tt_profile_ref: p.tt_profile_ref.clone(),
        model_refs: p.model_refs.clone(),
        secret_version_refs: p.secret_version_refs.clone(),
        release_ref: p.release_ref.clone(),
        release: p.release.clone(),
        declaration: p.declaration.clone(),
    };
    let create = serde_json::from_value(input["create"].clone()).unwrap();
    let revision =
        ProfileRevision::root(p.clone(), &manifest, config.clone(), create, 120_000).unwrap();
    let clock = Arc::new(TestClock(AtomicU64::new(input["now_ms"].as_u64().unwrap())));
    let router = ProfileRouter::assemble(
        guard,
        budget,
        vec![revision],
        p.revision.clone(),
        true,
        clock.clone(),
    )
    .unwrap();
    let ids = Arc::new(Ids(AtomicU64::new(100)));
    let application = SessionApplication::with_runtime_registry(
        ROOT_RUNTIME_KIND,
        [RuntimeRegistration::new(
            Arc::new(BoundaryRuntime),
            Default::default(),
            router.clone(),
        )
        .with_joint_lifecycle(router.clone())
        .with_experimental_joint_checkpoint(true)],
        router.repository(),
        ids.clone(),
        ids,
        clock,
    )
    .unwrap();
    let ctx = SecurityContext::admin("operator");
    let source_id = input["source_id"].as_str().unwrap();
    if mode == "open-save" {
        let request: session_protocol::SessionOpenRequest =
            serde_json::from_value(json!({"conversation_id":"native-save","sender_id":"operator"}))
                .unwrap();
        let normalized = router.normalize(&ctx, &request).await.unwrap();
        let context = JointOperationContext {
            intent_id: format!("open-{source_id}"),
            operation: "open".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "operator".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: ROOT_RUNTIME_KIND.into(),
            configuration_revision: p.revision.clone(),
            source_runtime_id: None,
            target_runtime_id: Some(source_id.into()),
            checkpoint_id: None,
        };
        router
            .open(
                context,
                JointOpenInput {
                    request,
                    normalized,
                    capabilities: EffectiveCapabilities {
                        runtime: BTreeSet::new(),
                        sandbox: BTreeSet::new(),
                    },
                },
                router.repository(),
            )
            .await
            .unwrap();
        emit("opened", json!({"source":source_id}));
        let record = router.repository().get(source_id).await.unwrap().unwrap();
        let context = JointOperationContext {
            intent_id: "native-initial-message".into(),
            operation: "turn".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "operator".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: ROOT_RUNTIME_KIND.into(),
            configuration_revision: p.revision.clone(),
            source_runtime_id: Some(source_id.into()),
            target_runtime_id: None,
            checkpoint_id: None,
        };
        let request=serde_json::from_value(json!({"runtime_id":source_id,"text":"Reply with a short acknowledgement.","client_request_id":"initial"})).unwrap();
        let submitted = router
            .submit_turn(
                context,
                record,
                request,
                "initial".into(),
                router.repository(),
            )
            .await
            .unwrap();
        let terminal = submitted.terminal.unwrap().await.unwrap();
        assert!(terminal.failure.is_none());
        emit("initial-message", json!({"completed":true}));
        let saved = application.checkpoint(&ctx, checkpoint(source_id)).await;
        emit(
            "save-result",
            match &saved {
                Ok(value) => serde_json::to_value(value).unwrap(),
                Err(error) => json!({"error":error.to_string()}),
            },
        );
        assert!(saved.is_ok(), "{saved:?}");
    } else if mode == "resume" {
        let pending = router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap();
        for operation in pending {
            let result = router.reconcile(operation, router.repository()).await;
            emit("reconcile", json!({"ok":result.is_ok()}));
            result.unwrap();
        }
    } else if mode == "continue" {
        let record = router.repository().get(source_id).await.unwrap().unwrap();
        let context = JointOperationContext {
            intent_id: "native-followup-message".into(),
            operation: "turn".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "operator".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: ROOT_RUNTIME_KIND.into(),
            configuration_revision: p.revision.clone(),
            source_runtime_id: Some(source_id.into()),
            target_runtime_id: None,
            checkpoint_id: None,
        };
        let request=serde_json::from_value(json!({"runtime_id":source_id,"text":"Reply with another short acknowledgement.","client_request_id":"followup"})).unwrap();
        let submitted = router
            .submit_turn(
                context,
                record,
                request,
                "followup".into(),
                router.repository(),
            )
            .await
            .unwrap();
        let terminal = submitted.terminal.unwrap().await.unwrap();
        assert!(terminal.failure.is_none());
        emit("followup-message", json!({"completed":true}));
    } else if mode == "cleanup" {
        let client = config.connect().await.unwrap();
        let source = router.repository().get(source_id).await.unwrap().unwrap();
        let binding = router
            .repository()
            .get_joint_binding(source.execution_backing.joint().unwrap().clone())
            .await
            .unwrap()
            .unwrap();
        let root_id = binding
            .objects
            .iter()
            .find(|o| o.kind == "root")
            .unwrap()
            .id
            .clone();
        let mut cursor = None;
        loop {
            let page = client
                .checkpoints()
                .list(sdk::CheckpointListRequest {
                    runtime_thinkthread_id: root_id.clone(),
                    source_thinkthread_id: None,
                    cursor,
                    limit: 256,
                })
                .await
                .unwrap();
            for checkpoint in page.checkpoints {
                let uuid = uuid::Uuid::new_v4().to_string();
                emit(
                    "cleanup-intent",
                    json!({"method":"checkpoint.remove","operation":uuid,"target":checkpoint.id}),
                );
                let result = client
                    .checkpoints()
                    .remove_with_operation(
                        uuid,
                        sdk::CheckpointTargetRequest {
                            runtime_thinkthread_id: root_id.clone(),
                            checkpoint_id: checkpoint.id,
                        },
                    )
                    .await
                    .unwrap();
                emit("cleanup-checkpoint", serde_json::to_value(&result).unwrap());
                assert_eq!(result.request.state, sdk::CheckpointRequestState::Succeeded);
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        let uuid = uuid::Uuid::new_v4().to_string();
        emit(
            "cleanup-intent",
            json!({"method":"thinkthread.stop","operation":uuid,"target":root_id}),
        );
        let stopped = client
            .thinkthreads()
            .stop_with_operation(
                uuid,
                sdk::ThinkThreadStopRequest {
                    thinkthread_ids: vec![root_id.clone()],
                    force: false,
                },
            )
            .await
            .unwrap();
        emit("cleanup-stop", serde_json::to_value(stopped).unwrap());
        let uuid = uuid::Uuid::new_v4().to_string();
        emit(
            "cleanup-intent",
            json!({"method":"thinkthread.remove","operation":uuid,"target":root_id}),
        );
        let removed = client
            .thinkthreads()
            .remove_with_operation(
                uuid,
                sdk::ThinkThreadRemoveRequest {
                    thinkthread_ids: vec![root_id.clone()],
                    force: false,
                },
            )
            .await
            .unwrap();
        assert!(removed.targets.iter().all(|t| t.status == "removed"));
        emit("cleanup-root", serde_json::to_value(removed).unwrap());
        assert!(
            matches!(client.thinkthreads().get(sdk::ThinkThreadTargetRequest{thinkthread_id:root_id}).await,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound")
        );
        client.close().await.unwrap();
    } else {
        panic!("unknown native worker mode");
    }
}

#[tokio::test]
async fn candidate_capture_metadata_mismatch_compensates_each_owned_object() {
    for (field, bad, backing_only) in [
        ("id", json!("wrong"), false),
        ("sourceThinkthreadId", json!("wrong"), false),
        ("sourcePresent", json!(false), false),
        ("sourceContentRevision", json!("9"), false),
        ("fsSnapshotId", json!(""), false),
        ("sourceFsKind", json!("private"), false),
        ("sessionFormat", json!({"id":"other","version":1}), true),
        ("sessionArtifactDigest", json!("different"), true),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(
            &f,
            json!({"capture_field":field,"capture_value":bad,"backing_only":backing_only}),
        );
        assert!(
            app(&f, &router, true)
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err(),
            "{field}"
        );
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
                .get::<_, u32>(0))
                .unwrap(),
            0,
            "{field}"
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0,
            "{field}"
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0,
            "{field}"
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_objects o JOIN joint_candidates_v1 k ON o.binding_id=k.binding_id WHERE o.absent=0",[],|r|r.get::<_,u32>(0)).unwrap(),0,"{field}");
    }
}
#[tokio::test]
async fn candidate_source_preconditions_refuse_without_admitting_an_intent() {
    for state in ["Stopped", "Ready"] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, json!({"source_state":state}));
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let calls = mutations(&f).len();
        assert!(app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert_eq!(calls, mutations(&f).len());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    }
}
#[tokio::test]
async fn candidate_modes_reject_even_with_valid_experimental_registration() {
    for mode in [AdmissionMode::Disabled, AdmissionMode::ProductionCandidate] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        let source = f.open(&router, "A", "source").await.unwrap();
        drop(router);
        // A frozen revision cannot be reinterpreted under a new admission mode.
        let mut p = profile(&f);
        p.revision = "A.blocked".into();
        p.admission_mode = mode;
        p.experimental_candidate_save
            .as_mut()
            .unwrap()
            .profile_revision = p.revision.clone();
        let candidate = f.router(p, true);
        if let Ok(router) = candidate {
            let before = owned_snapshot::database(&f.root.path().join("db"));
            let mut context = f.ctx("A.blocked", "checkpoint", "source");
            context.checkpoint_id = Some("refused".into());
            let calls = mutations(&f).len();
            assert!(router
                .checkpoint(context, source, router.repository())
                .await
                .is_err());
            assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
            assert_eq!(calls, mutations(&f).len());
        }
    }
}
