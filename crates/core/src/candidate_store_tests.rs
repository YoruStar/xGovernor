use super::*;
use crate::*;
use serde_json::json;

fn repo(path: &std::path::Path) -> SqliteSessionRepository {
    SqliteSessionRepository::open(path)
        .unwrap()
        .with_joint_budget_policy(
            ["session", "root", "replica", "checkpoint", "repair", "disk"]
                .into_iter()
                .map(|k| {
                    (
                        k.into(),
                        JointResourceBudget {
                            total: 100,
                            recovery_reserve: 2,
                        },
                    )
                })
                .collect(),
        )
        .unwrap()
}

fn binding(id: &str) -> JointBinding {
    JointBinding {
        owner_kind: CANDIDATE_OWNER_KIND.into(),
        binding_id: id.into(),
        configuration_revision: "revision".into(),
    }
}

fn record() -> SessionRecord {
    SessionRecord {
        execution_backing: SessionExecutionBacking::JointV1 {
            binding: binding("live"),
        },
        runtime_id: "public-session".into(),
        conversation_id: "conversation".into(),
        sender_id: "sender".into(),
        status: SessionStatus::Idle,
        created_at_ms: 1,
        updated_at_ms: 1,
        workspace: WorkspaceFacts {
            workspace_id: "workspace".into(),
            root: "/controlled/workspace".into(),
            access: WorkspaceAccess::ReadWrite,
            revision: None,
            metadata: json!({}),
        },
        isolation: IsolationFacts {
            boundary: IsolationBoundary::Host,
            workspace_access: WorkspaceAccess::ReadWrite,
            network: NetworkIsolation::Restricted,
            metadata: json!({}),
        },
        capabilities: EffectiveCapabilities {
            runtime: Default::default(),
            sandbox: Default::default(),
        },
        runtime: OpaqueRuntimeState {
            runtime_kind: "candidate-fixture".into(),
            schema_version: 1,
            state: json!({}),
        },
        llm: None,
        lease: None,
        lineage: None,
        last_error: None,
        tenant_id: None,
        created_by: "admin".into(),
    }
}

fn native(
    index: u32,
    name: &str,
    method: &str,
    params: serde_json::Value,
    effect: NativeEffect,
) -> JointNativeIntent {
    JointNativeIntent {
        step: name.into(),
        operation_id: format!("00000000-0000-4000-8000-{index:012x}"),
        digest: "a".repeat(64),
        method: method.into(),
        params,
        effect,
        compensation: false,
    }
}

fn request() -> CandidatePrepareRequest {
    CandidatePrepareRequest {
        context: JointOperationContext {
            intent_id: "opening".into(),
            operation: "open".into(),
            tenant_id: None,
            owner_ref: "admin".into(),
            principal: "admin".into(),
            actor_role: Role::Admin,
            quota: TenantQuota {
                max_sessions: None,
                max_requests_per_minute: None,
            },
            runtime_kind: "candidate-fixture".into(),
            configuration_revision: "revision".into(),
            source_runtime_id: None,
            target_runtime_id: Some("public-session".into()),
            checkpoint_id: None,
        },
        kind: CandidateOperationKind::Open,
        binding: binding("live"),
        root_binding: binding("root"),
        policy: CandidatePolicy {
            configuration_revision: "revision".into(),
            deployment_fingerprint: "deployment".into(),
            sdk_fingerprint: "sdk".into(),
            session_format: "session-v1".into(),
            asset_scope_digest: "b".repeat(64),
            target_replicas: 2,
            fault_limit: 3,
            max_primary_attempts: 3,
            max_prerequisite_repair_attempts: 3,
            resource_size_bounds: Some(crate::candidate_capacity::CandidateCapacityBounds {
                trusted: true,
                calibration_digest: format!("sha256:{}", "0".repeat(64)),
                deployment_fingerprint: "deployment".into(),
                volume_bytes: 64 * 1024 * 1024,
                volume_inodes: 1000,
                root_bytes: 1,
                child_bytes: 1,
                cow_peak_bytes: 1,
                capture_peak_bytes: 1,
                reports_peak_bytes: 1,
                margin_bytes: 1024 * 1024,
                peak_inodes: 10,
                margin_inodes: 10,
                max_entries: 100,
                max_file_bytes: 1024,
                max_total_content_bytes: 8192,
            }),
        },
        input_digest: "c".repeat(64),
        expected_binding_generation: 1,
        source_binding: None,
        manifest: None,
        allocations: [
            ("session", 1, "live"),
            ("root", 1, "root"),
            ("replica", 1, "live"),
            ("disk", 8, "live"),
            ("checkpoint", 1, "live"),
        ]
        .into_iter()
        .map(|(kind, units, owner)| CandidateAllocation {
            allocation_id: format!("opening:{kind}"),
            owner_binding_id: owner.into(),
            kind: kind.into(),
            units,
            object: None,
        })
        .collect(),
        native: native(
            1,
            "create",
            "thinkthread.create",
            json!({"agent":{"kind":"profile","name":"fixture"},"models":[],"allowSharedFs":false}),
            NativeEffect::Create,
        ),
        publication_input: Some(record()),
    }
}

async fn complete(
    repo: &SqliteSessionRepository,
    a: &CandidateAdmission,
    step: &JointNativeIntent,
    resources: Vec<JointNativeObject>,
    payload: serde_json::Value,
) {
    assert_eq!(
        repo.claim_joint_native_send(a.joint.clone(), step.step.clone())
            .await
            .unwrap(),
        Some(step.clone())
    );
    repo.record_joint_native_result(
        a.joint.clone(),
        step.step.clone(),
        step.operation_id.clone(),
        step.digest.clone(),
        JointNativeOutcome {
            state: NativeOperationState::Completed,
            resources,
            payload,
        },
    )
    .await
    .unwrap();
}

async fn append_step(
    repo: &SqliteSessionRepository,
    a: &CandidateAdmission,
    step: JointNativeIntent,
    owner: &str,
    source: Option<&str>,
    sequence: u32,
) {
    repo.append_candidate_native_step(
        a.joint.clone(),
        CandidateNativeStep {
            native: step,
            attempt_id: Some(a.active_attempt_id.clone()),
            sequence,
            target_binding: binding(owner),
            source_binding: source.map(binding),
        },
    )
    .await
    .unwrap();
}

fn object(kind: &str, id: &str) -> JointNativeObject {
    JointNativeObject {
        kind: kind.into(),
        id: id.into(),
    }
}

async fn get_observation(
    repo: &SqliteSessionRepository,
    a: &CandidateAdmission,
    observation_id: &str,
    owner: &str,
    id: &str,
    branch: Option<&str>,
    state: &str,
    needs_recovery: bool,
) -> CandidateObservation {
    static NEXT_GET: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(900_000);
    let number = NEXT_GET.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let step = native(
        number,
        &format!("get:{observation_id}"),
        "thinkthread.get",
        json!({"thinkthreadId":id}),
        NativeEffect::Mutate,
    );
    append_step(repo, a, step.clone(), owner, None, number).await;
    let view = json!({"thinkthreadId":id,"rootId":"native-root","parentId":branch.map(|_|"native-root"),"fsBranchId":branch,"state":state,"sessionState":if state=="running" {"Ready"} else {"Stopped"},"needsRecovery":needs_recovery});
    complete(repo, a, &step, vec![], json!({"view":view})).await;
    CandidateObservation {
        observation_id: observation_id.into(),
        target_binding_id: owner.into(),
        native_id: id.into(),
        branch_id: branch.map(str::to_owned),
        native_parent_id: branch.map(|_| "native-root".into()),
        root_runtime_generation: 1,
        state: state.into(),
        session_ready: state == "running",
        needs_recovery,
        original_step: step.step,
        result_digest: CandidateObservation::digest_for_view(&view).unwrap(),
    }
}

async fn observe(
    repo: &SqliteSessionRepository,
    a: &CandidateAdmission,
    owner: &str,
    id: &str,
    _step: &str,
    state: &str,
) {
    let o = get_observation(
        repo,
        a,
        &format!("{id}:{state}"),
        owner,
        id,
        (owner != "root").then_some("native-branch"),
        state,
        false,
    )
    .await;
    repo.record_candidate_observation(a.joint.clone(), o)
        .await
        .unwrap();
}

async fn bootstrap(repo: &SqliteSessionRepository) -> CandidateAdmission {
    bootstrap_request(repo, request()).await
}
async fn bootstrap_request(
    repo: &SqliteSessionRepository,
    r: CandidatePrepareRequest,
) -> CandidateAdmission {
    let a = repo.prepare_candidate_operation(r.clone()).await.unwrap();
    complete(
        repo,
        &a,
        &r.native,
        vec![object("root", "native-root")],
        json!({"result":{"thinkthreadId":"native-root"}}),
    )
    .await;
    let start_root = native(
        2,
        "start-root",
        "thinkthread.start",
        json!({"thinkthreadId":"native-root"}),
        NativeEffect::Mutate,
    );
    append_step(repo, &a, start_root.clone(), "root", None, 1).await;
    complete(
        repo,
        &a,
        &start_root,
        vec![],
        json!({"result":{"thinkthreadId":"native-root"}}),
    )
    .await;
    observe(repo, &a, "root", "native-root", "start-root", "running").await;
    let fork = native(
        3,
        "fork",
        "thinkthread.fork",
        json!({"sourceThinkthreadId":"native-root","parentThinkthreadId":"native-root","fs":"private"}),
        NativeEffect::Create,
    );
    append_step(repo, &a, fork.clone(), "live", Some("root"), 2).await;
    complete(repo,&a,&fork,vec![object("child","native-child"),object("branch","native-branch")],json!({"result":{"thinkthreadId":"native-child","sourceThinkthreadId":"native-root","parentThinkthreadId":"native-root","fs":"private","fsBranchId":"native-branch"}})).await;
    let start_child = native(
        4,
        "start-child",
        "thinkthread.start",
        json!({"thinkthreadId":"native-child"}),
        NativeEffect::Mutate,
    );
    append_step(repo, &a, start_child.clone(), "live", None, 3).await;
    complete(
        repo,
        &a,
        &start_child,
        vec![],
        json!({"result":{"thinkthreadId":"native-child"}}),
    )
    .await;
    observe(repo, &a, "live", "native-child", "start-child", "running").await;
    a
}

fn scalar(repo: &SqliteSessionRepository, sql: &str) -> u64 {
    repo.conn
        .lock()
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
async fn candidate_migration_reopens_and_keeps_default_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let a = repo(&path);
    assert!(!a.supports_joint_transactions());
    assert_eq!(
        scalar(&a, "SELECT count(*) FROM joint_schema_migrations"),
        5
    );
    assert_eq!(scalar(&a,"SELECT count(*) FROM joint_schema_migrations WHERE checksum LIKE 'sha256:%' AND length(checksum)=71"),5);
    assert_eq!(scalar(&a,"SELECT count(*) FROM pragma_table_info('joint_candidate_intents') WHERE name IN ('delegated_by','delegated_fence_token')"),2);
    a.prepare_candidate_operation(request()).await.unwrap();
    drop(a);
    let b = repo(&path);
    assert_eq!(scalar(&b, "SELECT count(*) FROM joint_bindings"), 2);
    assert!(!b.supports_joint_transactions());
    b.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_schema_migrations SET version=6 WHERE version=5",
            [],
        )
        .unwrap();
    drop(b);
    assert!(SqliteSessionRepository::open(&path).is_err());
}

#[tokio::test]
async fn candidate_bootstrap_prepare_rolls_back_both_bindings_and_quota() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    r.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_candidate_prepare BEFORE INSERT ON joint_candidate_intents BEGIN SELECT RAISE(ABORT,'injected prepare failure'); END;").unwrap();
    assert!(r.prepare_candidate_operation(request()).await.is_err());
    for table in [
        "joint_bindings",
        "joint_roots",
        "joint_public_claims",
        "joint_operations",
        "joint_reservations",
        "joint_fences",
    ] {
        assert_eq!(
            scalar(&r, &format!("SELECT count(*) FROM {table}")),
            0,
            "{table}"
        );
    }
}

#[tokio::test]
async fn candidate_publication_rollback_leaves_no_public_record_or_released_fence() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = bootstrap(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_candidate_publication BEFORE INSERT ON joint_refs BEGIN SELECT RAISE(ABORT,'injected publication failure'); END;").unwrap();
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_bindings WHERE state='active'"
        ),
        0
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='opening'"
        ),
        3
    );
    r.conn
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_candidate_publication")
        .unwrap();
    r.publish_joint_session(a.joint, record()).await.unwrap();
}

#[tokio::test]
async fn candidate_bootstrap_replay_checks_complete_input_across_connections() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let first = repo(&path);
    let second = repo(&path);
    let (a, b) = tokio::join!(
        first.prepare_candidate_operation(request()),
        second.prepare_candidate_operation(request())
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let mut changed = request();
    changed.input_digest = "e".repeat(64);
    assert!(second.prepare_candidate_operation(changed).await.is_err());
    assert_eq!(
        scalar(&first, "SELECT sum(units) FROM joint_reservations"),
        12
    );
    assert_eq!(
        scalar(&first, "SELECT count(*) FROM joint_candidate_attempts"),
        1
    );
}

#[tokio::test]
async fn candidate_publication_requires_selected_result_evidence_generation_and_reservations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    assert!(r
        .select_candidate_attempt(a.joint.clone(), "another-attempt".into())
        .await
        .is_err());
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.conn
        .lock()
        .unwrap()
        .execute("UPDATE joint_bindings SET generation=2 WHERE id='root'", [])
        .unwrap();
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    r.conn
        .lock()
        .unwrap()
        .execute("UPDATE joint_bindings SET generation=1 WHERE id='root'", [])
        .unwrap();
    let evidence:String=r.conn.lock().unwrap().query_row("SELECT body FROM joint_native_observations WHERE observation_id='native-child:running'",[],|row|row.get(0)).unwrap();
    r.conn
        .lock()
        .unwrap()
        .execute(
            "DELETE FROM joint_native_observations WHERE observation_id='native-child:running'",
            [],
        )
        .unwrap();
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    let observation: CandidateObservation = decode(&evidence).unwrap();
    r.record_candidate_observation(a.joint.clone(), observation)
        .await
        .unwrap();
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_resource_allocations SET state='released' WHERE kind='root'",
            [],
        )
        .unwrap();
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_resource_allocations SET state='reserved' WHERE kind='root'",
            [],
        )
        .unwrap();
    let actual = r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .unwrap();
    drop(r);
    let reopened = repo(&path);
    assert_eq!(
        reopened
            .publish_joint_session(a.joint.clone(), record())
            .await
            .unwrap(),
        actual
    );
    assert_eq!(scalar(&reopened, "SELECT count(*) FROM joint_sessions"), 1);
    assert_eq!(scalar(&reopened, "SELECT count(*) FROM joint_refs"), 1);
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_objects WHERE binding_id='root' AND kind='root'"
        ),
        1
    );
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_objects WHERE binding_id='live' AND kind='root'"
        ),
        0
    );
}

#[tokio::test]
async fn candidate_foreign_target_parent_and_branch_are_rejected_before_claim() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = bootstrap(&r).await;
    for (id, params, owner) in [
        (11, json!({"thinkthreadId":"foreign"}), "live"),
        (12, json!({"thinkthreadId":"native-child"}), "root"),
    ] {
        let step = CandidateNativeStep {
            native: native(
                id,
                "foreign",
                "thinkthread.start",
                params,
                NativeEffect::Mutate,
            ),
            attempt_id: Some(a.active_attempt_id.clone()),
            sequence: id,
            target_binding: binding(owner),
            source_binding: None,
        };
        assert!(r
            .append_candidate_native_step(a.joint.clone(), step)
            .await
            .is_err());
    }
    let foreign_parent = CandidateNativeStep {
        native: native(
            13,
            "foreign-parent",
            "thinkthread.fork",
            json!({"sourceThinkthreadId":"native-root","parentThinkthreadId":"another-root","fs":"private"}),
            NativeEffect::Create,
        ),
        attempt_id: Some(a.active_attempt_id.clone()),
        sequence: 13,
        target_binding: binding("live"),
        source_binding: Some(binding("root")),
    };
    assert!(r
        .append_candidate_native_step(a.joint.clone(), foreign_parent)
        .await
        .is_err());
    let bad = CandidateObservation {
        observation_id: "foreign-branch".into(),
        target_binding_id: "live".into(),
        native_id: "native-child".into(),
        branch_id: Some("another-branch".into()),
        native_parent_id: Some("native-root".into()),
        root_runtime_generation: 1,
        state: "running".into(),
        session_ready: true,
        needs_recovery: false,
        original_step: "start-child".into(),
        result_digest: "f".repeat(64),
    };
    assert!(r.record_candidate_observation(a.joint, bad).await.is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_native_steps WHERE json_extract(intent_json,'$.method')!='thinkthread.get'"), 4);
}

#[tokio::test]
async fn candidate_publication_to_cleanup_prepare_gap_retains_objects_and_single_charge() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    let capture = native(
        5,
        "capture",
        "checkpoint.create",
        json!({"runtimeThinkthreadId":"native-root","thinkthreadId":"native-child"}),
        NativeEffect::Create,
    );
    append_step(&r, &a, capture.clone(), "live", Some("live"), 4).await;
    complete(
        &r,
        &a,
        &capture,
        vec![object("checkpoint", "native-proof")],
        json!({"checkpoint":{"id":"native-proof"}}),
    )
    .await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(a.joint.clone(), record())
        .await
        .unwrap();
    let used = scalar(
        &r,
        "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
    );
    drop(r);
    let reopened = repo(&path);
    let plans = reopened.pending_candidate_cleanup().await.unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].state, CleanupState::Pending);
    reopened.conn.lock().unwrap().execute("UPDATE joint_fences SET holder='another-writer' WHERE kind='source' AND id='native:native-child'",[]).unwrap();
    assert!(reopened
        .prepare_candidate_cleanup(plans[0].plan_id.clone())
        .await
        .is_err());
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_candidate_intents WHERE kind='cleanup'"
        ),
        0
    );
    reopened
        .conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_fences SET holder=NULL WHERE holder='another-writer'",
            [],
        )
        .unwrap();
    let other = repo(&path);
    let (one, two) = tokio::join!(
        reopened.prepare_candidate_cleanup(plans[0].plan_id.clone()),
        other.prepare_candidate_cleanup(plans[0].plan_id.clone())
    );
    let one = one.unwrap();
    assert_eq!(one, two.unwrap());
    assert_eq!(
        scalar(
            &reopened,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        used
    );
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_candidate_intents WHERE kind='cleanup'"
        ),
        1
    );
    assert!(reopened
        .finish_candidate_cleanup(one.joint.clone())
        .await
        .is_err());
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_resource_allocations WHERE state='cleanup_pending'"
        ),
        1
    );
    // Cleanup execution uses the original allocation and preserves the published result.
    let proof_remove = native(
        25001,
        "proof-remove",
        "checkpoint.remove",
        json!({"runtimeThinkthreadId":"native-root","checkpointId":"native-proof"}),
        NativeEffect::Remove,
    );
    reopened
        .append_candidate_native_step(
            one.joint.clone(),
            CandidateNativeStep {
                native: proof_remove.clone(),
                attempt_id: None,
                sequence: 0,
                target_binding: binding("live"),
                source_binding: None,
            },
        )
        .await
        .unwrap();
    complete(
        &reopened,
        &one,
        &proof_remove,
        vec![],
        json!({"removed":true}),
    )
    .await;
    let proof_get = native(
        6,
        "proof-absence",
        "checkpoint.get",
        json!({"runtimeThinkthreadId":"native-root","checkpointId":"native-proof"}),
        NativeEffect::ObserveAbsence,
    );
    reopened
        .append_candidate_native_step(
            one.joint.clone(),
            CandidateNativeStep {
                native: proof_get.clone(),
                attempt_id: None,
                sequence: 1,
                target_binding: binding("live"),
                source_binding: None,
            },
        )
        .await
        .unwrap();
    let wrong = JointNativeOutcome {
        state: NativeOperationState::Completed,
        resources: vec![object("checkpoint", "another-proof")],
        payload: json!({"absent":true}),
    };
    assert!(reopened
        .record_joint_native_result(
            one.joint.clone(),
            proof_get.step.clone(),
            proof_get.operation_id.clone(),
            proof_get.digest.clone(),
            wrong
        )
        .await
        .is_err());
    complete(
        &reopened,
        &one,
        &proof_get,
        vec![object("checkpoint", "native-proof")],
        json!({"absent":true}),
    )
    .await;
    reopened
        .finish_candidate_cleanup(one.joint.clone())
        .await
        .unwrap();
    reopened
        .finish_candidate_cleanup(one.joint.clone())
        .await
        .unwrap();
    assert_eq!(
        scalar(
            &reopened,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        used - 1
    );
    assert!(reopened
        .pending_candidate_cleanup()
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_refs WHERE kind='session'"
        ),
        1
    );
}

#[tokio::test]
async fn candidate_provenance_does_not_create_live_binding_reference() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = bootstrap(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(a.joint, record()).await.unwrap();
    let save = save_request();
    let token = r.prepare_candidate_operation(save).await.unwrap();
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_provenance"),
        0
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_refs WHERE binding_id='live'"
        ),
        1
    );
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_refs WHERE kind='binding'"),
        0
    );
    let checkpoint = JointCheckpointRecord {
        checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public-session".into(),
        runtime_kind: "candidate-fixture".into(),
        binding: binding("candidate"),
        workspace: record().workspace,
        isolation: record().isolation,
        capabilities: record().capabilities,
        tenant_id: None,
        owner_ref: "admin".into(),
        created_by: None,
        created_at_ms: 1,
    };
    assert!(r
        .publish_joint_checkpoint(token.joint, checkpoint)
        .await
        .is_err());
}

fn save_request() -> CandidatePrepareRequest {
    let mut save = request();
    save.context.intent_id = "save".into();
    save.context.operation = "checkpoint".into();
    save.context.target_runtime_id = None;
    save.context.source_runtime_id = Some("public-session".into());
    save.context.checkpoint_id = Some("public-checkpoint".into());
    save.kind = CandidateOperationKind::Save;
    save.binding = binding("candidate");
    save.source_binding = Some(binding("live"));
    save.publication_input = None;
    save.manifest = Some(CandidateManifest {
        candidate_binding_id: "candidate".into(),
        public_checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public-session".into(),
        source_binding_id: "live".into(),
        source_binding_generation: 1,
        committed_boundary: serde_json::Value::Null,
        agent_digest: "a".repeat(64),
        host_manifest_digest: "b".repeat(64),
        host_rules_version: 1,
        asset_scope_digest: save.policy.asset_scope_digest.clone(),
    });
    save.allocations = [("checkpoint", 4), ("replica", 2), ("disk", 8)]
        .into_iter()
        .map(|(kind, units)| CandidateAllocation {
            allocation_id: format!("save:{kind}"),
            owner_binding_id: "candidate".into(),
            kind: kind.into(),
            units,
            object: None,
        })
        .collect();
    save.native = native(
        20,
        "source-view",
        "thinkthread.get",
        json!({"thinkthreadId":"native-child"}),
        NativeEffect::Mutate,
    );
    save
}

async fn save_observation(
    r: &SqliteSessionRepository,
    a: &CandidateAdmission,
    id: &str,
    owner: &str,
    child: &str,
    branch: &str,
    _step: &str,
    state: &str,
) {
    let o = get_observation(r, a, id, owner, child, Some(branch), state, false).await;
    r.record_candidate_observation(a.joint.clone(), o)
        .await
        .unwrap();
}

async fn save_pair(
    r: &SqliteSessionRepository,
    a: &CandidateAdmission,
    suffix: &str,
    owner: &str,
    child: &str,
    branch: &str,
    replica: Option<String>,
    capture: &str,
    checkpoint: &str,
) {
    r.record_candidate_host_report(
        a.joint.clone(),
        CandidateHostReport {
            report_id: format!("host-{suffix}"),
            attempt_id: a.active_attempt_id.clone(),
            expected_manifest_digest: "b".repeat(64),
            actual_manifest_digest: "b".repeat(64),
            rules_version: 1,
            equivalent: true,
            required_differences: vec![],
            hardlink_differences: vec![json!({"known_limitation":"hardlinks"})],
            mtime_differences: vec![],
            scope_digest: "b".repeat(64),
            evidence_digest: "e".repeat(64),
        },
    )
    .await
    .unwrap();
    r.record_candidate_pair_evidence(
        a.joint.clone(),
        CandidatePairEvidence {
            evidence_id: format!("pair-{suffix}"),
            attempt_id: a.active_attempt_id.clone(),
            target_binding_id: owner.into(),
            target_binding_generation: 1,
            replica_id: replica.clone(),
            replica_generation: replica.as_ref().map(|_| 1),
            native_child_id: child.into(),
            branch_id: branch.into(),
            capture_step: capture.into(),
            native_checkpoint_id: checkpoint.into(),
            content_revision: "41".into(),
            agent_digest: "a".repeat(64),
            host_manifest_digest: "b".repeat(64),
            host_report_id: format!("host-{suffix}"),
            asset_scope_digest: "b".repeat(64),
            ready_observation_id: format!("ready-{suffix}"),
            stop_observation_id: replica.map(|_| format!("stop-{suffix}")),
            root_runtime_generation: 1,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn candidate_checkpoint_publication_revalidates_all_pairs_and_commits_cleanup_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = paired_candidate(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    let cp = JointCheckpointRecord {
        checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public-session".into(),
        runtime_kind: "candidate-fixture".into(),
        binding: binding("candidate"),
        workspace: record().workspace,
        isolation: record().isolation,
        capabilities: record().capabilities,
        tenant_id: None,
        owner_ref: "admin".into(),
        created_by: None,
        created_at_ms: 1,
    };
    r.invalidate_candidate_evidence(
        a.joint.clone(),
        "pair-replica-0".into(),
        "injected invalidation".into(),
    )
    .await
    .unwrap();
    assert!(r
        .publish_joint_checkpoint(a.joint.clone(), cp.clone())
        .await
        .is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_pair_evidence SET validity='valid' WHERE evidence_id='pair-replica-0'",
            [],
        )
        .unwrap();
    r.publish_joint_checkpoint(a.joint, cp).await.unwrap();
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_candidate_slots"), 2);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_manifests WHERE json_extract(committed_boundary,'$.checkpointId')='source-proof' AND json_extract(committed_boundary,'$.sourceContentRevision')='41'"),1);
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_provenance"),
        1
    );
    assert!(r
        .conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_candidate_manifests SET agent_digest='changed'",
            []
        )
        .is_err());
    assert_eq!(r.pending_candidate_cleanup().await.unwrap().len(), 3);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_refs WHERE binding_id='live'"
        ),
        1
    );
}

async fn paired_candidate(r: &SqliteSessionRepository) -> CandidateAdmission {
    let initial = bootstrap(&r).await;
    r.select_candidate_attempt(initial.joint.clone(), initial.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(initial.joint, record())
        .await
        .unwrap();
    let a = r.prepare_candidate_operation(save_request()).await.unwrap();
    let first = r
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap()
        .steps[0]
        .0
        .native
        .clone();
    complete(
        &r,
        &a,
        &first,
        vec![],
        json!({"view":{"thinkthreadId":"native-child"}}),
    )
    .await;
    save_observation(
        &r,
        &a,
        "ready-source",
        "live",
        "native-child",
        "native-branch",
        "source-view",
        "running",
    )
    .await;
    let source_capture = native(
        30,
        "source-capture",
        "checkpoint.create",
        json!({"runtimeThinkthreadId":"native-root","thinkthreadId":"native-child"}),
        NativeEffect::Create,
    );
    append_step(&r, &a, source_capture.clone(), "candidate", Some("live"), 1).await;
    complete(&r,&a,&source_capture,vec![object("checkpoint","source-proof")],json!({"checkpoint":{"sourceThinkthreadId":"native-child","sessionArtifactDigest":"a".repeat(64),"sourceContentRevision":"41"}})).await;
    save_pair(
        &r,
        &a,
        "source",
        "live",
        "native-child",
        "native-branch",
        None,
        "source-capture",
        "source-proof",
    )
    .await;
    for n in 0..2 {
        let child = format!("replica-child-{n}");
        let branch = format!("replica-branch-{n}");
        let suffix = format!("replica-{n}");
        let proof = format!("proof-{n}");
        let fork = native(
            40 + n * 4,
            &format!("fork-{n}"),
            "thinkthread.fork",
            json!({"sourceThinkthreadId":"native-child","parentThinkthreadId":"native-root","fs":"private"}),
            NativeEffect::Create,
        );
        append_step(&r, &a, fork.clone(), "candidate", Some("live"), 2 + n * 4).await;
        complete(
            &r,
            &a,
            &fork,
            vec![object("child", &child), object("branch", &branch)],
            json!({"result":{"thinkthreadId":child,"fsBranchId":branch}}),
        )
        .await;
        let start = native(
            41 + n * 4,
            &format!("start-{n}"),
            "thinkthread.start",
            json!({"thinkthreadId":child}),
            NativeEffect::Mutate,
        );
        append_step(&r, &a, start.clone(), "candidate", None, 3 + n * 4).await;
        complete(
            &r,
            &a,
            &start,
            vec![],
            json!({"result":{"thinkthreadId":child}}),
        )
        .await;
        save_observation(
            &r,
            &a,
            &format!("ready-{suffix}"),
            "candidate",
            &child,
            &branch,
            &start.step,
            "running",
        )
        .await;
        let capture = native(
            42 + n * 4,
            &format!("capture-{n}"),
            "checkpoint.create",
            json!({"runtimeThinkthreadId":"native-root","thinkthreadId":child}),
            NativeEffect::Create,
        );
        append_step(&r, &a, capture.clone(), "candidate", None, 4 + n * 4).await;
        complete(&r,&a,&capture,vec![object("checkpoint",&proof)],json!({"checkpoint":{"sourceThinkthreadId":child,"sessionArtifactDigest":"a".repeat(64),"sourceContentRevision":"41"}})).await;
        let stop = native(
            43 + n * 4,
            &format!("stop-{n}"),
            "thinkthread.stop",
            json!({"thinkthreadIds":[child],"force":false}),
            NativeEffect::Mutate,
        );
        append_step(&r, &a, stop.clone(), "candidate", None, 5 + n * 4).await;
        complete(
            &r,
            &a,
            &stop,
            vec![],
            json!({"result":{"targets":[{"thinkthreadId":child,"status":"stopped"}]}}),
        )
        .await;
        save_observation(
            &r,
            &a,
            &format!("stop-{suffix}"),
            "candidate",
            &child,
            &branch,
            &stop.step,
            "stopped",
        )
        .await;
        save_pair(
            &r,
            &a,
            &suffix,
            "candidate",
            &child,
            &branch,
            Some(suffix.clone()),
            &capture.step,
            &proof,
        )
        .await;
        r.record_candidate_replica(
            a.joint.clone(),
            CandidateReplica {
                replica_id: suffix.clone(),
                candidate_binding_id: "candidate".into(),
                owner_binding_generation: 1,
                root_binding_id: "root".into(),
                native_child_id: child,
                branch_id: branch,
                replica_generation: 1,
                state: ReplicaState::StoppedVerified,
                verified_generation: Some(1),
                verification_id: Some(format!("pair-{suffix}")),
                active_attempt_id: None,
                recovery_blocker_id: None,
                row_version: 0,
            },
        )
        .await
        .unwrap();
    }
    a
}

#[tokio::test]
async fn candidate_attempt_counters_survive_restart_without_rewriting_failed_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let request = request();
    let first = r
        .prepare_candidate_operation(request.clone())
        .await
        .unwrap();
    r.claim_joint_native_send(first.joint.clone(), request.native.step.clone())
        .await
        .unwrap();
    assert!(r
        .settle_candidate_attempt(first.joint.clone(), "timeout is not settlement".into())
        .await
        .is_err());
    r.record_joint_native_result(
        first.joint.clone(),
        request.native.step.clone(),
        request.native.operation_id.clone(),
        request.native.digest.clone(),
        JointNativeOutcome {
            state: NativeOperationState::NotSent,
            resources: vec![],
            payload: json!({"delivery":"not_sent"}),
        },
    )
    .await
    .unwrap();
    r.settle_candidate_attempt(first.joint.clone(), "known non-delivery".into())
        .await
        .unwrap();
    let mut current = first;
    for n in 2..=3 {
        let start = CandidateAttemptStart {
            attempt_id: format!("attempt-{n}"),
            prerequisite_repair: false,
            result_scope: "final".into(),
            source_replica_id: None,
            source_replica_generation: None,
        };
        current = r
            .begin_candidate_attempt(current.joint.clone(), start.clone())
            .await
            .unwrap();
        assert_eq!(
            current,
            r.begin_candidate_attempt(current.joint.clone(), start)
                .await
                .unwrap()
        );
        r.settle_candidate_attempt(
            current.joint.clone(),
            "prepared attempt cancelled before dispatch".into(),
        )
        .await
        .unwrap();
    }
    let denied = CandidateAttemptStart {
        attempt_id: "attempt-4".into(),
        prerequisite_repair: false,
        result_scope: "final".into(),
        source_replica_id: None,
        source_replica_generation: None,
    };
    assert!(r
        .begin_candidate_attempt(current.joint.clone(), denied.clone())
        .await
        .is_err());
    let repair = CandidateAttemptStart {
        prerequisite_repair: true,
        result_scope: "repair-1".into(),
        ..denied.clone()
    };
    assert!(r
        .begin_candidate_attempt(current.joint.clone(), repair)
        .await
        .is_err());
    assert_eq!(
        scalar(
            &r,
            "SELECT primary_attempts_used FROM joint_candidate_intents WHERE intent_id='opening'"
        ),
        3
    );
    assert_eq!(scalar(&r,"SELECT prerequisite_repair_attempts_used FROM joint_candidate_intents WHERE intent_id='opening'"),0);
    drop(r);
    let reopened = repo(&path);
    assert!(reopened
        .begin_candidate_attempt(current.joint, denied)
        .await
        .is_err());
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_candidate_attempts WHERE state='failed'"
        ),
        3
    );
    let pending = reopened.prepare_candidate_operation(request).await.unwrap();
    assert_eq!(pending.active_attempt_id, "attempt-3");
    assert_eq!(scalar(&reopened,"SELECT count(*) FROM joint_native_steps WHERE json_extract(outcome_json,'$.state')='not_sent'"),1);
}

#[tokio::test]
async fn candidate_confirmed_failures_are_deduplicated_and_exhaustion_preserves_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = paired_candidate(&r).await;
    r.conn
        .lock()
        .unwrap()
        .execute("UPDATE joint_candidate_fault_budget SET \"limit\"=1", [])
        .unwrap();
    for n in 0..2 {
        let child = format!("replica-child-{n}");
        let branch = format!("replica-branch-{n}");
        let o = get_observation(
            &r,
            &a,
            &format!("damaged-{n}"),
            "candidate",
            &child,
            Some(&branch),
            "needs_recovery",
            true,
        )
        .await;
        r.record_candidate_observation(a.joint.clone(), o)
            .await
            .unwrap();
        let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
        let uuid = pending
            .steps
            .iter()
            .find(|(s, _)| s.native.step == format!("stop-{n}"))
            .unwrap()
            .0
            .native
            .operation_id
            .clone();
        let failure = CandidateFailureConfirmation {
            failure_id: format!("failure-{n}"),
            original_uuid: uuid,
            replica_id: format!("replica-{n}"),
            replica_generation: 1,
            evidence_id: format!("damaged-{n}"),
        };
        assert_eq!(
            r.confirm_candidate_failure(a.joint.clone(), failure.clone())
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            r.confirm_candidate_failure(a.joint.clone(), failure)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_failures"),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_failures WHERE charged=1"
        ),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_resource_allocations WHERE state='released'"
        ),
        0
    );
    drop(r);
    let reopened = repo(&path);
    assert_eq!(
        scalar(&reopened, "SELECT used FROM joint_candidate_fault_budget"),
        1
    );
    assert_eq!(
        scalar(
            &reopened,
            "SELECT count(*) FROM joint_candidate_replicas WHERE state='needs_recovery'"
        ),
        2
    );
    assert!(reopened
        .select_candidate_attempt(a.joint.clone(), a.active_attempt_id)
        .await
        .is_err());
}

#[tokio::test]
async fn candidate_compensation_preserves_the_borrowed_public_source() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let open = bootstrap(&r).await;
    r.select_candidate_attempt(open.joint.clone(), open.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(open.joint, record()).await.unwrap();
    let a = r.prepare_candidate_operation(save_request()).await.unwrap();
    let first = r
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap()
        .steps[0]
        .0
        .native
        .clone();
    complete(&r, &a, &first, vec![], json!({"view":{}})).await;
    r.begin_joint_compensation(a.joint.clone()).await.unwrap();
    let before = scalar(
        &r,
        "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
    );
    let mut remove = native(
        501,
        "remove-borrowed",
        "thinkthread.remove",
        json!({"thinkthreadIds":["native-child"],"force":false}),
        NativeEffect::Remove,
    );
    remove.compensation = true;
    assert!(r
        .append_candidate_native_step(
            a.joint.clone(),
            CandidateNativeStep {
                native: remove,
                attempt_id: Some(a.active_attempt_id),
                sequence: 90,
                target_binding: binding("live"),
                source_binding: None
            }
        )
        .await
        .is_err());
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_native_steps WHERE step='remove-borrowed'"
        ),
        0
    );
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_objects WHERE binding_id='live' AND kind='child' AND absent=0"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_refs WHERE kind='session' AND binding_id='live'"
        ),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        before
    );
    assert!(r.get("public-session").await.unwrap().is_some());
}

#[tokio::test]
async fn candidate_claims_cover_branch_only_partials_and_reject_over_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let mut req = request();
    req.allocations
        .iter_mut()
        .find(|v| v.kind == "replica")
        .unwrap()
        .units = 2;
    let a = bootstrap_request(&r, req).await;
    let fork = native(
        502,
        "partial-fork",
        "thinkthread.fork",
        json!({"sourceThinkthreadId":"native-root","parentThinkthreadId":"native-root","fs":"private"}),
        NativeEffect::Create,
    );
    append_step(&r, &a, fork.clone(), "live", Some("root"), 20).await;
    let before = scalar(
        &r,
        "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
    );
    assert!(r
        .claim_joint_native_send(a.joint.clone(), fork.step.clone())
        .await
        .unwrap()
        .is_some());
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='partial-fork' AND r.kind='replica' AND r.units=1 AND r.object_key IS NULL"),1);
    r.record_joint_native_result(
        a.joint.clone(),
        fork.step.clone(),
        fork.operation_id.clone(),
        fork.digest.clone(),
        JointNativeOutcome {
            state: NativeOperationState::Failed,
            resources: vec![object("branch", "only-partial-branch")],
            payload: json!({"partial":true}),
        },
    )
    .await
    .unwrap();
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_objects WHERE kind='branch' AND native_id='only-partial-branch' AND absent=0"),1);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='partial-fork' AND r.kind='replica' AND json_extract(r.object_key,'$[2]')='branch' AND json_extract(r.object_key,'$[3]')='only-partial-branch'"),1);
    let next = native(
        503,
        "over-capacity",
        "thinkthread.fork",
        fork.params,
        NativeEffect::Create,
    );
    assert!(r
        .append_candidate_native_step(
            a.joint.clone(),
            CandidateNativeStep {
                native: next.clone(),
                attempt_id: Some(a.active_attempt_id.clone()),
                sequence: 21,
                target_binding: binding("live"),
                source_binding: Some(binding("root"))
            }
        )
        .await
        .is_err());
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_steps WHERE step='over-capacity'"
        ),
        0
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_allocation_claims WHERE step='over-capacity'"
        ),
        0
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        before
    );
    assert!(r.begin_joint_compensation(a.joint.clone()).await.is_err());
    assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_objects WHERE kind='branch' AND native_id='only-partial-branch' AND absent=0"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        before
    );
    assert!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='opening'"
        ) > 0
    );
}

#[tokio::test]
async fn candidate_capture_capacity_is_bound_before_the_send_claim() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let mut req = request();
    req.allocations
        .iter_mut()
        .find(|v| v.kind == "checkpoint")
        .unwrap()
        .units = 2;
    let a = bootstrap_request(&r, req).await;
    for n in 0..2 {
        let capture = native(
            510 + n,
            &format!("proof-{n}"),
            "checkpoint.create",
            json!({"runtimeThinkthreadId":"native-root","thinkthreadId":"native-child"}),
            NativeEffect::Create,
        );
        append_step(&r, &a, capture.clone(), "live", Some("live"), 30 + n).await;
        complete(
            &r,
            &a,
            &capture,
            vec![object("checkpoint", &format!("proof-id-{n}"))],
            json!({}),
        )
        .await;
    }
    let next = native(
        513,
        "extra-proof",
        "checkpoint.create",
        json!({"runtimeThinkthreadId":"native-root","thinkthreadId":"native-child"}),
        NativeEffect::Create,
    );
    append_step(&r, &a, next.clone(), "live", Some("live"), 33).await;
    assert!(r
        .claim_joint_native_send(a.joint.clone(), next.step)
        .await
        .is_err());
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE r.kind='checkpoint'"),2);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_steps WHERE step='extra-proof' AND send_order IS NOT NULL"),0);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_objects WHERE kind='checkpoint'"
        ),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT units FROM joint_reservations WHERE kind='checkpoint'"
        ),
        2
    );
}

#[tokio::test]
async fn candidate_observations_require_get_content_and_latest_lifecycle_state() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = bootstrap(&r).await;
    let body:String=r.conn.lock().unwrap().query_row("SELECT body FROM joint_native_observations WHERE observation_id='native-child:running'",[],|row|row.get(0)).unwrap();
    let ready: CandidateObservation = decode(&body).unwrap();
    let before = scalar(&r, "SELECT count(*) FROM joint_native_observations");
    for mismatch in 0..4 {
        let mut false_observation = ready.clone();
        false_observation.observation_id = format!("invalid-{mismatch}");
        match mismatch {
            0 => {
                false_observation.original_step = "start-child".into();
                false_observation.state = "stopped".into();
            }
            1 => false_observation.state = "stopped".into(),
            2 => false_observation.session_ready = false,
            _ => false_observation.result_digest = "sha256:".to_owned() + &"0".repeat(64),
        };
        assert!(r
            .record_candidate_observation(a.joint.clone(), false_observation)
            .await
            .is_err());
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_native_observations"),
            before
        );
    }
    let stop = native(
        520,
        "stop-after-ready",
        "thinkthread.stop",
        json!({"thinkthreadIds":["native-child"],"force":false}),
        NativeEffect::Mutate,
    );
    append_step(&r, &a, stop.clone(), "live", None, 40).await;
    complete(&r, &a, &stop, vec![], json!({})).await;
    assert_eq!(scalar(&r,"SELECT valid FROM joint_native_observations WHERE observation_id='native-child:running'"),0);
    let stopped = get_observation(
        &r,
        &a,
        "latest-stopped",
        "live",
        "native-child",
        Some("native-branch"),
        "stopped",
        false,
    )
    .await;
    r.record_candidate_observation(a.joint.clone(), stopped.clone())
        .await
        .unwrap();
    let mut stale = ready;
    stale.observation_id = "late-old-ready".into();
    assert!(r
        .record_candidate_observation(a.joint.clone(), stale)
        .await
        .is_err());
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_observations WHERE valid=1 AND exact_target='native-child' AND observed_state='stopped'"),1);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_steps WHERE step=(SELECT get_step FROM joint_native_observations WHERE observation_id='latest-stopped') AND json_extract(intent_json,'$.method')='thinkthread.get' AND json_extract(outcome_json,'$.payload.view.state')='stopped'"),1);
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id)
        .await
        .unwrap();
    assert!(r.publish_joint_session(a.joint, record()).await.is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_refs"), 0);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_reservations WHERE state='released'"
        ),
        0
    );
    assert!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='opening'"
        ) > 0
    );
}

#[tokio::test]
async fn candidate_publication_checks_each_required_allocation_and_aggregate() {
    let cases=[
        "DELETE FROM joint_resource_allocations WHERE kind='session'",
        "PRAGMA foreign_keys=OFF; DELETE FROM joint_resource_allocations WHERE kind='root'; PRAGMA foreign_keys=ON;",
        "DELETE FROM joint_reservations WHERE kind='replica'",
        "UPDATE joint_reservations SET units=1 WHERE kind='disk'",
        "UPDATE joint_resource_allocations SET units=1 WHERE kind='disk'",
        "UPDATE joint_resource_allocations SET owner_binding_id='live' WHERE kind='root'",
        "UPDATE joint_resource_allocations SET kind='disk' WHERE kind='root'",
        "UPDATE joint_resource_allocations SET object_key='unrelated' WHERE kind='root'",
    ];
    for sql in cases {
        let dir = tempfile::tempdir().unwrap();
        let r = repo(&dir.path().join("db"));
        let a = bootstrap(&r).await;
        r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
            .await
            .unwrap();
        r.conn.lock().unwrap().execute_batch(sql).unwrap();
        let before = scalar(&r, "SELECT sum(units) FROM joint_reservations");
        assert!(
            r.publish_joint_session(a.joint.clone(), record())
                .await
                .is_err(),
            "{sql}"
        );
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_sessions"),
            0,
            "{sql}"
        );
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_refs"), 0);
        assert_eq!(
            scalar(&r, "SELECT sum(units) FROM joint_reservations"),
            before
        );
        assert_eq!(
            scalar(
                &r,
                "SELECT count(*) FROM joint_operations WHERE id='opening' AND stage='published'"
            ),
            0
        );
        assert!(
            scalar(
                &r,
                "SELECT count(*) FROM joint_fences WHERE holder='opening'"
            ) > 0
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = paired_candidate(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id)
        .await
        .unwrap();
    r.conn.lock().unwrap().execute("DELETE FROM joint_resource_allocations WHERE kind='checkpoint' AND json_extract(object_key,'$[2]')='public_checkpoint'",[]).unwrap();
    let cp = JointCheckpointRecord {
        checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public-session".into(),
        runtime_kind: "candidate-fixture".into(),
        binding: binding("candidate"),
        workspace: record().workspace,
        isolation: record().isolation,
        capabilities: record().capabilities,
        tenant_id: None,
        owner_ref: "admin".into(),
        created_by: None,
        created_at_ms: 1,
    };
    assert!(r.publish_joint_checkpoint(a.joint, cp).await.is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_candidate_slots"), 0);
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_cleanup_plans"),
        0
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT units FROM joint_reservations WHERE intent_id='save' AND kind='checkpoint'"
        ),
        4
    );
}

#[tokio::test]
async fn candidate_failure_attribution_separates_independent_confirmed_events() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = paired_candidate(&r).await;
    let unrelated = r
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap()
        .steps
        .into_iter()
        .find(|(s, _)| s.native.step == "source-view")
        .unwrap()
        .0
        .native
        .operation_id;
    for n in 0..2 {
        let o = get_observation(
            &r,
            &a,
            &format!("confirmed-{n}"),
            "candidate",
            &format!("replica-child-{n}"),
            Some(&format!("replica-branch-{n}")),
            "needs_recovery",
            true,
        )
        .await;
        let uuid = r
            .get_candidate_operation(a.joint.clone())
            .await
            .unwrap()
            .steps
            .into_iter()
            .find(|(s, _)| s.native.step == o.original_step)
            .unwrap()
            .0
            .native
            .operation_id;
        r.record_candidate_observation(a.joint.clone(), o.clone())
            .await
            .unwrap();
        let mut failure = CandidateFailureConfirmation {
            failure_id: format!("independent-{n}"),
            original_uuid: unrelated.clone(),
            replica_id: format!("replica-{n}"),
            replica_generation: 1,
            evidence_id: o.observation_id,
        };
        assert!(r
            .confirm_candidate_failure(a.joint.clone(), failure.clone())
            .await
            .is_err());
        assert_eq!(
            scalar(&r, "SELECT used FROM joint_candidate_fault_budget"),
            n
        );
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_candidate_failures"),
            n
        );
        failure.original_uuid = uuid;
        assert_eq!(
            r.confirm_candidate_failure(a.joint.clone(), failure.clone())
                .await
                .unwrap(),
            n as u32 + 1
        );
        assert_eq!(
            r.confirm_candidate_failure(a.joint.clone(), failure)
                .await
                .unwrap(),
            n as u32 + 1
        );
    }
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_failures WHERE charged=1"
        ),
        2
    );
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_failure_objects"),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_replicas WHERE state='needs_recovery'"
        ),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_resource_allocations WHERE state='released'"
        ),
        0
    );
}

#[tokio::test]
async fn candidate_one_confirmed_root_event_charges_multiple_affected_objects_once() {
    let dir = tempfile::tempdir().unwrap();
    let r = repo(&dir.path().join("db"));
    let a = paired_candidate(&r).await;
    let root = get_observation(
        &r,
        &a,
        "root-damage",
        "root",
        "native-root",
        None,
        "needs_recovery",
        true,
    )
    .await;
    let event = r
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap()
        .steps
        .into_iter()
        .find(|(s, _)| s.native.step == root.original_step)
        .unwrap()
        .0
        .native
        .operation_id;
    r.record_candidate_observation(a.joint.clone(), root)
        .await
        .unwrap();
    for n in 0..2 {
        let o = get_observation(
            &r,
            &a,
            &format!("root-affected-{n}"),
            "candidate",
            &format!("replica-child-{n}"),
            Some(&format!("replica-branch-{n}")),
            "needs_recovery",
            true,
        )
        .await;
        r.record_candidate_observation(a.joint.clone(), o.clone())
            .await
            .unwrap();
        let failure = CandidateFailureConfirmation {
            failure_id: format!("root-failure-{n}"),
            original_uuid: event.clone(),
            replica_id: format!("replica-{n}"),
            replica_generation: 1,
            evidence_id: o.observation_id,
        };
        assert_eq!(
            r.confirm_candidate_failure(a.joint.clone(), failure)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_root_failure_observations"),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_failures WHERE charged=1"
        ),
        1
    );
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_failure_objects"),
        2
    );
    assert_eq!(
        scalar(&r, "SELECT used FROM joint_candidate_fault_budget"),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_replicas WHERE state='needs_recovery'"
        ),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_resource_allocations WHERE state='released'"
        ),
        0
    );
}

#[tokio::test]
async fn candidate_migration_checksum_mismatch_preserves_existing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    r.prepare_candidate_operation(request()).await.unwrap();
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_schema_migrations SET checksum='sha256:incorrect' WHERE version=2",
            [],
        )
        .unwrap();
    drop(r);
    assert!(SqliteSessionRepository::open(&path).is_err());
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_bindings", [], |row| row
            .get::<_, u64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_schema_migrations WHERE checksum='sha256:incorrect'",
            [],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_schema_migrations", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        5
    );
}

#[test]
fn candidate_migration_ddl_failure_rolls_back_all_new_tables() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE joint_candidate_attempts(marker TEXT); INSERT INTO joint_candidate_attempts VALUES('preserved')").unwrap();
    assert!(init(&db).is_err());
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table'",
            [],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT marker FROM joint_candidate_attempts", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "preserved"
    );
    assert!(db.is_autocommit());
}

#[test]
fn candidate_migration_version_insert_failure_rolls_back_schema_and_history() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA.split_once(';').unwrap().0).unwrap();
    db.execute_batch("CREATE TRIGGER fail_version_write BEFORE INSERT ON joint_schema_migrations BEGIN SELECT RAISE(ABORT,'version write failed'); END;").unwrap();
    assert!(init(&db).is_err());
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table'",
            [],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_schema_migrations", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        0
    );
    assert!(db.is_autocommit());
}

#[tokio::test]
async fn candidate_integrity_upgrade_preserves_publication_and_rolls_back_partial_ddl() {
    for fail_version in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let a = bootstrap(&r).await;
        r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
            .await
            .unwrap();
        r.publish_joint_session(a.joint.clone(), record())
            .await
            .unwrap();
        drop(r);
        let db = Connection::open(&path).unwrap();
        // Preserve v1 records while removing only the empty/new integrity metadata.
        db.execute_batch("DROP TABLE joint_candidate_claim_recoveries; DROP TABLE joint_candidate_allocation_claims; ALTER TABLE joint_candidate_steps DROP COLUMN send_order; ALTER TABLE joint_candidate_steps DROP COLUMN result_order; ALTER TABLE joint_native_observations DROP COLUMN valid; ALTER TABLE joint_native_observations DROP COLUMN get_step; ALTER TABLE joint_native_observations DROP COLUMN get_order; DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=2;").unwrap();
        if fail_version {
            db.execute_batch("CREATE TRIGGER reject_integrity_version BEFORE INSERT ON joint_schema_migrations WHEN NEW.version=2 BEGIN SELECT RAISE(ABORT,'upgrade version write failed'); END;").unwrap();
        } else {
            db.execute_batch("CREATE TABLE joint_candidate_allocation_claims(marker TEXT); INSERT INTO joint_candidate_allocation_claims VALUES('preserved');").unwrap();
        }
        let before: String = db
            .query_row(
                "SELECT publication_json FROM joint_operations WHERE id='opening'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        drop(db);
        assert!(SqliteSessionRepository::open(&path).is_err());
        let db = Connection::open(&path).unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM pragma_table_info('joint_candidate_steps') WHERE name IN ('send_order','result_order')",[],|r|r.get::<_,u64>(0)).unwrap(),0);
        assert_eq!(db.query_row("SELECT count(*) FROM pragma_table_info('joint_native_observations') WHERE name IN ('valid','get_step','get_order')",[],|r|r.get::<_,u64>(0)).unwrap(),0);
        assert_eq!(
            db.query_row(
                "SELECT max(version) FROM joint_schema_migrations",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(
            db.query_row(
                "SELECT publication_json FROM joint_operations WHERE id='opening'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            before
        );
        if fail_version {
            assert_eq!(db.query_row("SELECT count(*) FROM sqlite_master WHERE name='joint_candidate_allocation_claims'",[],|r|r.get::<_,u64>(0)).unwrap(),0);
            db.execute_batch("DROP TRIGGER reject_integrity_version")
                .unwrap();
        } else {
            assert_eq!(
                db.query_row(
                    "SELECT marker FROM joint_candidate_allocation_claims",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "preserved"
            );
            db.execute_batch("DROP TABLE joint_candidate_allocation_claims")
                .unwrap();
        }
        drop(db);
        let reopened = repo(&path);
        assert_eq!(
            reopened.get("public-session").await.unwrap(),
            Some(record())
        );
        assert_eq!(
            reopened
                .publish_joint_session(a.joint, record())
                .await
                .unwrap(),
            record()
        );
        assert_eq!(
            scalar(&reopened, "SELECT count(*) FROM joint_schema_migrations"),
            5
        );
        assert_eq!(
            scalar(
                &reopened,
                "SELECT count(*) FROM joint_native_observations WHERE valid=1"
            ),
            0
        );
    }
}

#[tokio::test]
async fn candidate_overlapping_stop_get_cannot_publish_from_an_independent_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    let stop = native(
        800,
        "overlapping-stop",
        "thinkthread.stop",
        json!({"thinkthreadIds":["native-child"],"force":false}),
        NativeEffect::Mutate,
    );
    append_step(&r, &a, stop.clone(), "live", None, 40).await;
    assert_eq!(
        r.claim_joint_native_send(a.joint.clone(), stop.step.clone())
            .await
            .unwrap(),
        Some(stop.clone())
    );
    let overlapping = get_observation(
        &r,
        &a,
        "overlapping-ready",
        "live",
        "native-child",
        Some("native-branch"),
        "running",
        false,
    )
    .await;
    assert!(r
        .record_candidate_observation(a.joint.clone(), overlapping.clone())
        .await
        .is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_native_observations WHERE observation_id='overlapping-ready'"), 0);
    r.record_joint_native_result(
        a.joint.clone(),
        stop.step.clone(),
        stop.operation_id,
        stop.digest,
        JointNativeOutcome {
            state: NativeOperationState::Completed,
            resources: vec![],
            payload: json!({}),
        },
    )
    .await
    .unwrap();
    assert!(r
        .record_candidate_observation(a.joint.clone(), overlapping)
        .await
        .is_err());
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    let second = repo(&path);
    let charged = scalar(
        &r,
        "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
    );
    let fences = scalar(
        &r,
        "SELECT count(*) FROM joint_fences WHERE holder='opening'",
    );
    assert!(fences > 0);
    assert!(second
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    assert_eq!(scalar(&second, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(scalar(&second, "SELECT count(*) FROM joint_refs"), 0);
    assert_eq!(
        scalar(
            &second,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        charged
    );
    assert_eq!(
        scalar(
            &second,
            "SELECT count(*) FROM joint_fences WHERE holder='opening'"
        ),
        fences
    );
    let stopped = get_observation(
        &second,
        &a,
        "settled-stopped",
        "live",
        "native-child",
        Some("native-branch"),
        "stopped",
        false,
    )
    .await;
    second
        .record_candidate_observation(a.joint.clone(), stopped)
        .await
        .unwrap();
    assert_eq!(scalar(&second,"SELECT count(*) FROM joint_native_observations WHERE exact_target='native-child' AND valid=1 AND observed_state='stopped'"),1);
    assert!(second
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    assert_eq!(scalar(&second, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(scalar(&second, "SELECT count(*) FROM joint_refs"), 0);
    assert_eq!(
        scalar(
            &second,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        charged
    );
    assert_eq!(
        scalar(
            &second,
            "SELECT count(*) FROM joint_fences WHERE holder='opening'"
        ),
        fences
    );
}

#[test]
fn candidate_concurrent_claim_has_one_winner_and_one_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let r = repo(&path);
    let a = runtime
        .block_on(r.prepare_candidate_operation(request()))
        .unwrap();
    let before = scalar(
        &r,
        "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'",
    );
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let connection = repo(&path);
            let a = a.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                barrier.wait();
                runtime
                    .block_on(connection.claim_joint_native_send(a.joint, "create".into()))
                    .unwrap()
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_some()).count(), 1);
    assert_eq!(results.iter().filter(|r| r.is_none()).count(), 1);
    assert_eq!(
        results.into_iter().flatten().next().unwrap(),
        request().native
    );
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_candidate_allocation_claims WHERE intent_id='opening' AND step='create'"), 1);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='create' AND r.kind='root' AND r.units=1 AND r.owner_binding_id='root' AND r.state='reserved'"),1);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_steps WHERE step='create' AND json_extract(outcome_json,'$.state')='unknown'"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'"
        ),
        before
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_reservations WHERE state='reserved'"
        ),
        before
    );
}

#[tokio::test]
async fn candidate_legacy_verified_save_keeps_capacity_and_requires_new_ordered_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = paired_candidate(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    let charged = scalar(
        &r,
        "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
    );
    let objects = scalar(&r, "SELECT count(*) FROM joint_objects WHERE absent=0");
    let refs = scalar(&r, "SELECT count(*) FROM joint_refs");
    let fences = scalar(&r, "SELECT count(*) FROM joint_fences WHERE holder='save'");
    assert!(fences > 0);
    drop(r);
    let db = Connection::open(&path).unwrap();
    db.execute_batch("DROP TABLE joint_candidate_claim_recoveries; DROP TABLE joint_candidate_allocation_claims; ALTER TABLE joint_candidate_steps DROP COLUMN send_order; ALTER TABLE joint_candidate_steps DROP COLUMN result_order; ALTER TABLE joint_native_observations DROP COLUMN valid; ALTER TABLE joint_native_observations DROP COLUMN get_step; ALTER TABLE joint_native_observations DROP COLUMN get_order; DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=2;").unwrap();
    drop(db);
    let r = repo(&path);
    let cp = JointCheckpointRecord {
        checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public-session".into(),
        runtime_kind: "candidate-fixture".into(),
        binding: binding("candidate"),
        workspace: record().workspace,
        isolation: record().isolation,
        capabilities: record().capabilities,
        tenant_id: None,
        owner_ref: "admin".into(),
        created_by: None,
        created_at_ms: 1,
    };
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_native_observations WHERE valid=1"
        ),
        0
    );
    assert!(r
        .publish_joint_checkpoint(a.joint.clone(), cp.clone())
        .await
        .is_err());
    let fresh = get_observation(
        &r,
        &a,
        "legacy-source-fresh",
        "live",
        "native-child",
        Some("native-branch"),
        "running",
        false,
    )
    .await;
    r.record_candidate_observation(a.joint.clone(), fresh)
        .await
        .unwrap();
    let admission = a.joint.clone();
    let pair_error = r
        .joint_transaction(move |tx| validate_pairs(tx, &admission, &save_request()))
        .await
        .unwrap_err();
    assert!(pair_error
        .to_string()
        .contains("observation get has not completed"));
    // Fresh state alone supplies neither old backing claims nor capture chronology.
    assert!(r
        .publish_joint_checkpoint(a.joint.clone(), cp)
        .await
        .is_err());
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_observations WHERE observation_id='legacy-source-fresh' AND valid=1"),1);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_candidate_slots"), 0);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_refs"), refs);
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_objects WHERE absent=0"),
        objects
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        charged
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'"
        ),
        charged
    );
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_fences WHERE holder='save'"),
        fences
    );
}

#[tokio::test]
async fn candidate_reconciliation_upgrade_failures_preserve_the_admitted_journal() {
    for fail_version in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let a = r.prepare_candidate_operation(request()).await.unwrap();
        r.claim_joint_native_send(a.joint.clone(), "create".into())
            .await
            .unwrap();
        let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
        let charged = scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'",
        );
        drop(r);
        let db = Connection::open(&path).unwrap();
        db.execute_batch("DROP TABLE joint_candidate_claim_recoveries; DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=3;").unwrap();
        if fail_version {
            db.execute_batch("CREATE TRIGGER reject_reconciliation_version BEFORE INSERT ON joint_schema_migrations WHEN NEW.version=3 BEGIN SELECT RAISE(ABORT,'reconciliation version write failed'); END;").unwrap();
        } else {
            db.execute_batch("CREATE TABLE joint_candidate_claim_recoveries(marker TEXT); INSERT INTO joint_candidate_claim_recoveries VALUES('preserved');").unwrap();
        }
        drop(db);
        assert!(SqliteSessionRepository::open(&path).is_err());
        let db = Connection::open(&path).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT max(version) FROM joint_schema_migrations",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            2
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_allocation_claims",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(
            db.query_row(
                "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            charged
        );
        if fail_version {
            assert_eq!(db.query_row("SELECT count(*) FROM sqlite_master WHERE name='joint_candidate_claim_recoveries'",[],|r|r.get::<_,u64>(0)).unwrap(),0);
            db.execute_batch("DROP TRIGGER reject_reconciliation_version")
                .unwrap();
        } else {
            assert_eq!(
                db.query_row(
                    "SELECT marker FROM joint_candidate_claim_recoveries",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "preserved"
            );
            db.execute_batch("DROP TABLE joint_candidate_claim_recoveries")
                .unwrap();
        }
        drop(db);
        let r = repo(&path);
        assert_eq!(
            serde_json::to_value(r.get_candidate_operation(a.joint).await.unwrap()).unwrap(),
            serde_json::to_value(pending).unwrap()
        );
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_schema_migrations"),
            5
        );
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_candidate_claim_recoveries"),
            0
        );
    }
}

#[tokio::test]
async fn candidate_recovered_uncertain_steps_reject_unsent_after_reopening() {
    fn snapshot(r: &SqliteSessionRepository) -> Vec<Vec<Vec<String>>> {
        let db = r.conn.lock().unwrap();
        [
            "joint_native_steps",
            "joint_candidate_steps",
            "joint_candidate_claim_recoveries",
            "joint_candidate_allocation_claims",
            "joint_resource_allocations",
            "joint_reservations",
            "joint_fences",
            "joint_operations",
            "joint_candidate_intents",
            "joint_bindings",
            "joint_objects",
            "joint_public_claims",
            "joint_refs",
        ]
        .into_iter()
        .map(|table| {
            let mut statement = db
                .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                .unwrap();
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|i| {
                            row.get::<_, rusqlite::types::Value>(i)
                                .map(|v| format!("{v:?}"))
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            rows
        })
        .collect()
    }
    for state in [
        NativeOperationState::Unknown,
        NativeOperationState::Accepted,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let a = r.prepare_candidate_operation(request()).await.unwrap();
        let native = request().native;
        assert_eq!(
            r.claim_joint_native_send(a.joint.clone(), native.step.clone())
                .await
                .unwrap(),
            Some(native.clone())
        );
        drop(r);
        let db = Connection::open(&path).unwrap();
        db.execute_batch("DROP TABLE joint_candidate_claim_recoveries; DROP TABLE joint_candidate_allocation_claims; ALTER TABLE joint_candidate_steps DROP COLUMN send_order; ALTER TABLE joint_candidate_steps DROP COLUMN result_order; ALTER TABLE joint_native_observations DROP COLUMN valid; ALTER TABLE joint_native_observations DROP COLUMN get_step; ALTER TABLE joint_native_observations DROP COLUMN get_order; DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=2;").unwrap();
        drop(db);
        let mut r = repo(&path);
        let outcome = JointNativeOutcome {
            state: state.clone(),
            resources: vec![],
            payload: json!({"delivery":"sent_unknown"}),
        };
        r.record_joint_native_result(
            a.joint.clone(),
            native.step.clone(),
            native.operation_id.clone(),
            native.digest.clone(),
            outcome.clone(),
        )
        .await
        .unwrap();
        assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_claim_recoveries WHERE association_source='legacy_reservation'"),1);
        assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='create' AND r.kind='root' AND r.owner_binding_id='root' AND r.object_key IS NULL AND r.units=1 AND r.state='reserved'"),1);
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_objects"), 0);
        let before = snapshot(&r);
        for reopen in [false, true] {
            if reopen {
                drop(r);
                r = repo(&path);
            }
            assert!(r
                .record_joint_native_result(
                    a.joint.clone(),
                    native.step.clone(),
                    native.operation_id.clone(),
                    native.digest.clone(),
                    JointNativeOutcome {
                        state: NativeOperationState::NotSent,
                        resources: vec![],
                        payload: json!({"delivery":"not_sent"})
                    }
                )
                .await
                .is_err());
            assert_eq!(snapshot(&r), before);
            assert_eq!(
                r.claim_joint_native_send(a.joint.clone(), native.step.clone())
                    .await
                    .unwrap(),
                None
            );
            assert!(r.begin_joint_compensation(a.joint.clone()).await.is_err());
            assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
            assert_eq!(snapshot(&r), before);
            assert_eq!(
                scalar(
                    &r,
                    "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'"
                ),
                12
            );
            assert_eq!(
                scalar(
                    &r,
                    "SELECT sum(units) FROM joint_reservations WHERE state='reserved'"
                ),
                12
            );
            assert_eq!(
                scalar(
                    &r,
                    "SELECT count(*) FROM joint_fences WHERE holder='opening'"
                ),
                1
            );
            assert_eq!(
                scalar(
                    &r,
                    "SELECT count(*) FROM joint_public_claims WHERE intent_id='opening'"
                ),
                1
            );
            assert_eq!(scalar(&r, "SELECT count(*) FROM joint_sessions"), 0);
            let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
            assert_eq!(pending.steps[0].0.native, native);
            assert_eq!(pending.steps[0].1.as_ref(), Some(&outcome));
        }
        r.record_joint_native_result(
            a.joint.clone(),
            native.step.clone(),
            native.operation_id.clone(),
            native.digest.clone(),
            JointNativeOutcome {
                state: NativeOperationState::Completed,
                resources: vec![object("root", "reconciled-root")],
                payload: json!({"result":{"thinkthreadId":"reconciled-root"}}),
            },
        )
        .await
        .unwrap();
        assert_eq!(scalar(&r,"SELECT count(*) FROM joint_objects WHERE kind='root' AND native_id='reconciled-root' AND absent=0"),1);
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_candidate_allocation_claims"),
            1
        );
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_candidate_claim_recoveries"),
            1
        );
        assert_eq!(
            scalar(
                &r,
                "SELECT sum(units) FROM joint_reservations WHERE state='reserved'"
            ),
            12
        );
    }
}

#[path = "candidate_ownership_tests.rs"]
mod ownership_tests;

#[tokio::test]
async fn candidate_parameter_digest_migration_preserves_uncertain_steps_and_rolls_back() {
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let a = r.prepare_candidate_operation(request()).await.unwrap();
        r.claim_joint_native_send(a.joint.clone(), "create".into())
            .await
            .unwrap();
        let expected: String = r
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT request_digest FROM joint_candidate_steps",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let prior: String = r
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT outcome_json FROM joint_native_steps", [], |r| {
                r.get(0)
            })
            .unwrap();
        r.conn.lock().unwrap().execute_batch("DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=4; UPDATE joint_candidate_steps SET request_digest='old-operation-digest';").unwrap();
        if fail {
            r.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_parameter_migration BEFORE INSERT ON joint_schema_migrations WHEN NEW.version=4 BEGIN SELECT RAISE(ABORT,'parameter migration failure'); END;").unwrap();
        }
        drop(r);
        if fail {
            assert!(SqliteSessionRepository::open(&path).is_err());
            let db = Connection::open(&path).unwrap();
            assert_eq!(
                db.query_row(
                    "SELECT request_digest FROM joint_candidate_steps",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "old-operation-digest"
            );
            assert_eq!(
                db.query_row("SELECT count(*) FROM joint_schema_migrations", [], |r| r
                    .get::<_, u64>(0))
                    .unwrap(),
                3
            );
            db.execute_batch("DROP TRIGGER fail_parameter_migration")
                .unwrap();
        }
        let r = repo(&path);
        assert_eq!(
            r.conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT request_digest FROM joint_candidate_steps",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
            expected
        );
        assert_eq!(
            r.conn
                .lock()
                .unwrap()
                .query_row("SELECT outcome_json FROM joint_native_steps", [], |r| {
                    r.get::<_, String>(0)
                })
                .unwrap(),
            prior
        );
        assert_eq!(
            scalar(
                &r,
                "SELECT count(*) FROM joint_schema_migrations WHERE version=4"
            ),
            1
        );
        assert_eq!(
            scalar(
                &r,
                "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
            ),
            12
        );
        assert_eq!(
            r.claim_joint_native_send(a.joint.clone(), "create".into())
                .await
                .unwrap(),
            None
        );
        assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
        let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
        assert_eq!(
            pending.steps[0].1.as_ref().unwrap().state,
            NativeOperationState::Unknown
        );
        drop(r);
        let r = repo(&path);
        assert_eq!(
            r.conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT request_digest FROM joint_candidate_steps",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
            expected
        );
    }
}

fn candidate_rows(r: &SqliteSessionRepository) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let db = r.conn.lock().unwrap();
    let names = db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'joint_%' ORDER BY name").unwrap()
        .query_map([], |row| row.get::<_,String>(0)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut statement = db
                .prepare(&format!("SELECT * FROM {name} ORDER BY rowid"))
                .unwrap();
            let width = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    (0..width)
                        .map(|i| row.get::<_, rusqlite::types::Value>(i))
                        .collect()
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<Vec<rusqlite::types::Value>>>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

#[tokio::test]
async fn candidate_bootstrap_prepare_records_only_the_complete_atomic_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = r.prepare_candidate_operation(request()).await.unwrap();
    for (table, expected) in [
        ("joint_bindings", 2),
        ("joint_binding_roles", 2),
        ("joint_root_state", 1),
        ("joint_bootstrap_opens", 1),
        ("joint_candidate_attempts", 1),
        ("joint_public_claims", 1),
        ("joint_operations", 1),
    ] {
        assert_eq!(
            scalar(&r, &format!("SELECT count(*) FROM {table}")),
            expected,
            "{table}"
        );
    }
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_binding_roles WHERE root_binding_id='root' AND ((binding_id='root' AND role='root') OR (binding_id='live' AND role='live'))"),2);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_bootstrap_opens WHERE stage='prepared'"
        ),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE kind='root' AND holder='opening'"
        ),
        1
    );
    for (kind, units) in [("session", 1), ("root", 1), ("replica", 1), ("disk", 8)] {
        assert_eq!(scalar(&r,&format!("SELECT sum(units) FROM joint_resource_allocations WHERE kind='{kind}' AND class='ordinary' AND state='reserved'")),units);
    }
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_native_steps WHERE outcome_json IS NOT NULL"
        ),
        0
    );
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_objects"), 0);
    let snapshot = candidate_rows(&r);
    drop(r);
    let r = repo(&path);
    assert_eq!(r.prepare_candidate_operation(request()).await.unwrap(), a);
    assert_eq!(candidate_rows(&r), snapshot);
}

#[tokio::test]
async fn candidate_bootstrap_quota_and_generation_rejection_leave_no_partial_rows() {
    for kind in ["session", "root", "replica", "disk", "generation"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut r = repo(&path);
        if kind != "generation" {
            let mut policy = r.joint_budget_policy.clone();
            policy.insert(
                kind.into(),
                JointResourceBudget {
                    total: 1,
                    recovery_reserve: 1,
                },
            );
            r = r.with_joint_budget_policy(policy).unwrap();
        }
        let snapshot = candidate_rows(&r);
        let mut input = request();
        if kind == "generation" {
            input.expected_binding_generation = 2;
        }
        assert!(
            r.prepare_candidate_operation(input).await.is_err(),
            "{kind}"
        );
        assert_eq!(candidate_rows(&r), snapshot, "{kind}");
        drop(r);
        let r = repo(&path);
        assert_eq!(candidate_rows(&r), snapshot, "{kind} after reopen");
    }
}

#[tokio::test]
async fn candidate_bootstrap_direct_publication_rejects_each_missing_owned_proof() {
    for injection in [
        "ready",
        "root_owner",
        "child_owner",
        "epoch",
        "selection",
        "unfinished",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let a = bootstrap(&r).await;
        if injection != "selection" {
            r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
                .await
                .unwrap();
        }
        let sql = match injection {
            "ready" => {
                "UPDATE joint_native_observations SET valid=0 WHERE exact_target='native-child'"
            }
            "root_owner" => "UPDATE joint_objects SET binding_id='live' WHERE kind='root'",
            "child_owner" => "UPDATE joint_objects SET binding_id='root' WHERE kind='child'",
            "epoch" => "UPDATE joint_fences SET epoch=epoch+1 WHERE kind='root'",
            "unfinished" => {
                "UPDATE joint_native_steps SET outcome_json=NULL WHERE step='start-child'"
            }
            _ => "SELECT 1",
        };
        r.conn.lock().unwrap().execute_batch(sql).unwrap();
        let snapshot = candidate_rows(&r);
        assert!(
            r.publish_joint_session(a.joint.clone(), record())
                .await
                .is_err(),
            "{injection}"
        );
        assert_eq!(candidate_rows(&r), snapshot, "{injection}");
        drop(r);
        let r = repo(&path);
        assert!(
            r.publish_joint_session(a.joint.clone(), record())
                .await
                .is_err(),
            "{injection} after reopen"
        );
        assert_eq!(candidate_rows(&r), snapshot);
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_sessions"), 0);
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_public_claims"), 1);
        assert_eq!(
            scalar(
                &r,
                "SELECT sum(units) FROM joint_resource_allocations WHERE state='reserved'"
            ),
            12
        );
    }
}

fn live_turn(recipient: &str) -> JointPrepareRequest {
    let r = request();
    let mut context = r.context;
    context.intent_id = "live-turn".into();
    context.operation = "turn".into();
    context.source_runtime_id = Some("public-session".into());
    context.target_runtime_id = None;
    JointPrepareRequest {
        context,
        binding: binding("live"),
        root_id: "root-binding:root".into(),
        source_id: "public-session".into(),
        exclusive_root: true,
        parent_binding: None,
        reservations: vec![],
        publication_input: None,
        turn: Some(JointTurnIdentity {
            turn_id: "turn".into(),
            client_request_id: Some("request".into()),
            input_digest: "a".repeat(64),
        }),
        native: vec![native(
            500,
            "message",
            "message.send",
            json!({"recipientThinkthreadId":recipient,"text":"continue"}),
            NativeEffect::Mutate,
        )],
    }
}

#[tokio::test]
async fn candidate_live_turn_refuses_root_replica_and_foreign_recipients_before_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(a.joint, record()).await.unwrap();
    for recipient in ["native-root", "retained-replica", "foreign-child"] {
        let snapshot = candidate_rows(&r);
        assert!(
            r.prepare_joint_operation(live_turn(recipient))
                .await
                .is_err(),
            "{recipient}"
        );
        assert_eq!(candidate_rows(&r), snapshot);
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_turns"), 0);
    }
    drop(r);
    let r = repo(&path);
    let a = r
        .prepare_joint_operation(live_turn("native-child"))
        .await
        .unwrap();
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_turns"), 1);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_candidate_turn_targets WHERE native_child_id='native-child' AND branch_id='native-branch' AND root_runtime_generation=1"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='live-turn'"
        ),
        2
    );
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_observations WHERE exact_target='native-child' AND valid=1"),0);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_candidate_intents WHERE kind='turn'"
        ),
        0
    );
    assert!(r.prepare_candidate_operation(save_request()).await.is_err());
    let native = r
        .claim_joint_native_send(a.clone(), "message".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(native.params["recipientThinkthreadId"], "native-child");
    let snapshot = candidate_rows(&r);
    drop(r);
    let r = repo(&path);
    assert_eq!(
        r.claim_joint_native_send(a.clone(), "message".into())
            .await
            .unwrap(),
        None
    );
    assert_eq!(candidate_rows(&r), snapshot);
    assert!(r.prepare_candidate_operation(save_request()).await.is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        12
    );
}

#[tokio::test]
async fn candidate_terminal_message_without_ready_keeps_both_fences_and_refuses_save() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let boot = bootstrap(&r).await;
    r.select_candidate_attempt(boot.joint.clone(), boot.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(boot.joint, record()).await.unwrap();
    let turn = live_turn("native-child");
    let a = r.prepare_joint_operation(turn.clone()).await.unwrap();
    r.claim_joint_native_send(a.clone(), "message".into())
        .await
        .unwrap()
        .unwrap();
    r.record_joint_native_result(
        a.clone(),
        "message".into(),
        turn.native[0].operation_id.clone(),
        turn.native[0].digest.clone(),
        JointNativeOutcome {
            state: NativeOperationState::Completed,
            resources: vec![object("message", "message-id")],
            payload: json!({}),
        },
    )
    .await
    .unwrap();
    let message = json!({"messageId":"message-id","recipientThinkthreadId":"native-child","text":"continue","state":"completed","truncated":false,"replyTruncated":false,"replyText":"done"});
    let mut view = json!({"thinkthreadId":"native-child","rootId":"native-root","parentId":"native-root","fsBranchId":"native-branch","state":"running","sessionState":"busy","needsRecovery":false});
    let terminal = JointTurnTerminal {
        message_id: Some("message-id".into()),
        reply: Some("done".into()),
        failure: None,
        completed_at_ms: 1,
    };
    assert!(!r
        .record_candidate_turn_observation(a.clone(), message.clone(), view.clone())
        .await
        .unwrap());
    assert!(r
        .finish_joint_turn(a.clone(), terminal.clone())
        .await
        .is_err());
    assert!(r.prepare_candidate_operation(save_request()).await.is_err());
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='live-turn'"
        ),
        2
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_turns WHERE terminal_json IS NOT NULL"
        ),
        0
    );
    let snapshot = candidate_rows(&r);
    drop(r);
    let r = repo(&path);
    assert!(r
        .finish_joint_turn(a.clone(), terminal.clone())
        .await
        .is_err());
    assert!(r.prepare_candidate_operation(save_request()).await.is_err());
    assert_eq!(candidate_rows(&r), snapshot);
    view["sessionState"] = json!("ready");
    assert!(r
        .record_candidate_turn_observation(a.clone(), message, view)
        .await
        .unwrap());
    r.finish_joint_turn(a.clone(), terminal.clone())
        .await
        .unwrap();
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_fences WHERE holder='live-turn'"
        ),
        0
    );
    assert_eq!(
        r.joint_turn_result(a.clone()).await.unwrap(),
        Some(terminal.clone())
    );
    r.finish_joint_turn(a, terminal).await.unwrap();
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_turns WHERE terminal_json IS NOT NULL"
        ),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        12
    );
}

#[tokio::test]
async fn candidate_untrusted_or_missing_physical_bounds_reject_before_any_admission_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let boot = bootstrap(&r).await;
    r.select_candidate_attempt(boot.joint.clone(), boot.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(boot.joint, record()).await.unwrap();
    for kind in [
        "missing",
        "untrusted",
        "root",
        "cow",
        "capture",
        "report",
        "volume",
        "inodes",
        "disk",
    ] {
        let mut input = save_request();
        if kind == "missing" {
            input.policy.resource_size_bounds = None;
        } else {
            let b = input.policy.resource_size_bounds.as_mut().unwrap();
            match kind {
                "untrusted" => b.trusted = false,
                "root" => b.root_bytes = 0,
                "cow" => b.cow_peak_bytes = 0,
                "capture" => b.capture_peak_bytes = 0,
                "report" => b.reports_peak_bytes = 0,
                "volume" => b.volume_bytes = 1,
                "inodes" => b.volume_inodes = 1,
                "disk" => {
                    input
                        .allocations
                        .iter_mut()
                        .find(|a| a.kind == "disk")
                        .unwrap()
                        .units = 1;
                }
                _ => unreachable!(),
            }
        }
        let before = candidate_rows(&r);
        assert!(
            r.prepare_candidate_operation(input).await.is_err(),
            "{kind}"
        );
        assert_eq!(candidate_rows(&r), before, "{kind}");
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
        let independent = repo(&path);
        assert_eq!(candidate_rows(&independent), before);
    }
    let b = request().policy.resource_size_bounds.unwrap();
    assert!(b.admit_scope(101, 1, 1).is_err());
    assert!(b.admit_scope(1, 1025, 1025).is_err());
    assert!(b.admit_scope(1, 1024, 8193).is_err());
    b.admit_scope(100, 1024, 8192).unwrap();
}

#[tokio::test]
async fn candidate_old_unbounded_delivery_can_reconcile_without_acquiring_a_new_creation_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let mut input = request();
    let a = r.prepare_candidate_operation(input.clone()).await.unwrap();
    r.claim_joint_native_send(a.joint.clone(), "create".into())
        .await
        .unwrap()
        .unwrap();
    input.policy.resource_size_bounds = None;
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_candidate_intents SET request_json=?1 WHERE intent_id='opening'",
            [serde_json::to_string(&input).unwrap()],
        )
        .unwrap();
    let before = candidate_rows(&r);
    drop(r);
    let r = repo(&path);
    assert_eq!(
        r.prepare_candidate_operation(input.clone()).await.unwrap(),
        a
    );
    assert_eq!(
        r.claim_joint_native_send(a.joint.clone(), "create".into())
            .await
            .unwrap(),
        None
    );
    assert_eq!(candidate_rows(&r), before);
    r.record_joint_native_result(
        a.joint.clone(),
        "create".into(),
        input.native.operation_id.clone(),
        input.native.digest.clone(),
        JointNativeOutcome {
            state: NativeOperationState::Completed,
            resources: vec![object("root", "native-root")],
            payload: json!({"result":{"thinkthreadId":"native-root"}}),
        },
    )
    .await
    .unwrap();
    let start = native(
        501,
        "old-root-start",
        "thinkthread.start",
        json!({"thinkthreadId":"native-root"}),
        NativeEffect::Mutate,
    );
    append_step(&r, &a, start.clone(), "root", None, 1).await;
    complete(
        &r,
        &a,
        &start,
        vec![],
        json!({"result":{"thinkthreadId":"native-root"}}),
    )
    .await;
    observe(&r, &a, "root", "native-root", "old-root-start", "running").await;
    let fork = native(
        502,
        "new-fork",
        "thinkthread.fork",
        json!({"sourceThinkthreadId":"native-root","parentThinkthreadId":"native-root","fs":"private"}),
        NativeEffect::Create,
    );
    append_step(&r, &a, fork, "live", Some("root"), 2).await;
    let before = candidate_rows(&r);
    assert!(r
        .claim_joint_native_send(a.joint.clone(), "new-fork".into())
        .await
        .is_err());
    assert_eq!(candidate_rows(&r), before);
    assert_eq!(
        scalar(&r, "SELECT count(*) FROM joint_candidate_allocation_claims"),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        12
    );
}

#[tokio::test]
async fn candidate_failed_public_turn_status_alone_does_not_replace_native_save_readiness() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    r.select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    r.publish_joint_session(a.joint, record()).await.unwrap();
    let mut failed = record();
    failed.status = SessionStatus::Failed;
    failed.last_error = Some("previous terminal failure".into());
    r.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_sessions SET status='failed',body=?1 WHERE runtime_id='public-session'",
            [serde_json::to_string(&failed).unwrap()],
        )
        .unwrap();
    let save = r.prepare_candidate_operation(save_request()).await.unwrap();
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_native_steps WHERE intent_id='save' AND outcome_json IS NOT NULL"),0);
    let fork = native(
        503,
        "unverified-fork",
        "thinkthread.fork",
        json!({"sourceThinkthreadId":"native-child","parentThinkthreadId":"native-root","fs":"private"}),
        NativeEffect::Create,
    );
    let before = candidate_rows(&r);
    assert!(r
        .append_candidate_native_step(
            save.joint.clone(),
            CandidateNativeStep {
                native: fork,
                attempt_id: Some(save.active_attempt_id),
                sequence: 1,
                target_binding: binding("candidate"),
                source_binding: Some(binding("live"))
            }
        )
        .await
        .is_err());
    assert_eq!(candidate_rows(&r), before);
    drop(r);
    let r = repo(&path);
    assert_eq!(candidate_rows(&r), before);
    assert_eq!(scalar(&r, "SELECT count(*) FROM joint_checkpoints"), 0);
}

#[tokio::test]
async fn candidate_live_turn_freezes_its_only_message_step_across_reopen() {
    for corruption in ["append", "params", "uuid", "digest"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let opening = bootstrap(&r).await;
        r.select_candidate_attempt(opening.joint.clone(), opening.active_attempt_id.clone())
            .await
            .unwrap();
        r.publish_joint_session(opening.joint, record())
            .await
            .unwrap();
        let mut invalid = live_turn("native-child");
        invalid.turn.as_mut().unwrap().input_digest = "b".repeat(64);
        let before = candidate_rows(&r);
        assert!(r.prepare_joint_operation(invalid).await.is_err());
        assert_eq!(candidate_rows(&r), before);
        let a = r
            .prepare_joint_operation(live_turn("native-child"))
            .await
            .unwrap();
        let original = live_turn("native-child").native.remove(0);
        let before = candidate_rows(&r);
        let mut extra = original.clone();
        extra.step = "extra".into();
        extra.operation_id = "00000000-0000-4000-8000-000000000599".into();
        extra.params["recipientThinkthreadId"] = json!("native-root");
        assert!(r.append_joint_native_step(a.clone(), extra).await.is_err());
        assert_eq!(candidate_rows(&r), before);
        if corruption != "append" {
            let mut changed = original;
            match corruption {
                "params" => changed.params["recipientThinkthreadId"] = json!("native-root"),
                "uuid" => changed.operation_id = "00000000-0000-4000-8000-000000000598".into(),
                "digest" => changed.digest = "b".repeat(64),
                _ => unreachable!(),
            }
            r.conn
                .lock()
                .unwrap()
                .execute(
                    "UPDATE joint_native_steps SET intent_json=?1 WHERE intent_id='live-turn'",
                    [serde_json::to_string(&changed).unwrap()],
                )
                .unwrap();
        }
        let snapshot = candidate_rows(&r);
        drop(r);
        let r = repo(&path);
        if corruption == "append" {
            let sent = r
                .claim_joint_native_send(a.clone(), "message".into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sent.params["recipientThinkthreadId"], "native-child");
            assert_eq!(
                scalar(
                    &r,
                    "SELECT count(*) FROM joint_native_steps WHERE intent_id='live-turn'"
                ),
                1
            );
        } else {
            assert!(
                r.claim_joint_native_send(a.clone(), "message".into())
                    .await
                    .is_err(),
                "{corruption}"
            );
            assert_eq!(candidate_rows(&r), snapshot);
            drop(r);
            let reopened = repo(&path);
            assert!(reopened
                .claim_joint_native_send(a, "message".into())
                .await
                .is_err());
            assert_eq!(candidate_rows(&reopened), snapshot);
            assert_eq!(
                scalar(
                    &reopened,
                    "SELECT count(*) FROM joint_fences WHERE holder='live-turn'"
                ),
                2
            );
            assert_eq!(
                scalar(&reopened, "SELECT count(*) FROM joint_checkpoints"),
                0
            );
        }
    }
}
