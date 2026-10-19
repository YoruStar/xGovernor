#![cfg(unix)]
use serde_json::{json, Value};
use std::{
    collections::BTreeMap, os::unix::fs::PermissionsExt, path::PathBuf, sync::Arc, time::Duration,
};
use tempfile::TempDir;
use xgovernor_core::*;
use xgovernor_thinkthread_client::{
    candidate_operation::CandidateManagementOperation, sdk, ManagementConfig,
};

struct Fixture {
    root: TempDir,
    config: ManagementConfig,
    repo: Arc<SqliteSessionRepository>,
}
impl Fixture {
    fn new(scenario: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let host = root.path().join("host");
        std::fs::write(&host, include_bytes!("support/lifecycle_host.py")).unwrap();
        std::fs::set_permissions(&host, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = ManagementConfig {
            host_executable: host,
            state_root: root.path().join("state"),
            runtime_root: root.path().join("runtime"),
            config_root: root.path().join("config"),
            cache_root: root.path().join("cache"),
            working_directory: root.path().join("work"),
            fs_root: root.path().join("fs"),
            home_directory: root.path().join("home"),
            executable_search_path: vec![PathBuf::from("/usr/bin")],
            base_environment: BTreeMap::from([
                ("XG_TEST_SCENARIO".into(), scenario.into()),
                (
                    "XG_TEST_CANDIDATE_STATE".into(),
                    root.path()
                        .join("candidate-state.json")
                        .to_string_lossy()
                        .into_owned(),
                ),
                (
                    "XG_TEST_TRACE".into(),
                    root.path().join("trace").to_string_lossy().into_owned(),
                ),
            ]),
            connect_timeout: Duration::from_secs(3),
        };
        let repo = Arc::new(
            SqliteSessionRepository::open(&root.path().join("db"))
                .unwrap()
                .with_joint_budget_policy(
                    ["session", "root", "replica", "checkpoint", "disk"]
                        .into_iter()
                        .map(|s| {
                            (
                                s.into(),
                                JointResourceBudget {
                                    total: 20,
                                    recovery_reserve: 1,
                                },
                            )
                        })
                        .collect(),
                )
                .unwrap(),
        );
        Self { root, config, repo }
    }
    fn trace(&self) -> Vec<Value> {
        std::fs::read_to_string(self.root.path().join("trace"))
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
}
fn binding(id: &str) -> JointBinding {
    JointBinding {
        owner_kind: CANDIDATE_OWNER_KIND.into(),
        binding_id: id.into(),
        configuration_revision: "fixture-v1".into(),
    }
}
fn record() -> SessionRecord {
    SessionRecord {
        execution_backing: SessionExecutionBacking::JointV1 {
            binding: binding("live"),
        },
        runtime_id: "public".into(),
        conversation_id: "conversation".into(),
        sender_id: "sender".into(),
        status: SessionStatus::Idle,
        created_at_ms: 1,
        updated_at_ms: 1,
        workspace: WorkspaceFacts {
            workspace_id: "workspace".into(),
            root: "/fixture".into(),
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
    client: &sdk::ThinkThreadClient,
    name: &str,
    method: &str,
    params: Value,
    effect: NativeEffect,
) -> JointNativeIntent {
    JointNativeIntent {
        step: name.into(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        digest: sdk::operation_digest(client.context(), method, &params).unwrap(),
        method: method.into(),
        params,
        effect,
        compensation: false,
    }
}
fn open_request(f: &Fixture, client: &sdk::ThinkThreadClient) -> CandidatePrepareRequest {
    let create: sdk::ThinkThreadCreateRequest=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":f.config.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    CandidatePrepareRequest {
        context: JointOperationContext {
            intent_id: "open".into(),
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
            configuration_revision: "fixture-v1".into(),
            source_runtime_id: None,
            target_runtime_id: Some("public".into()),
            checkpoint_id: None,
        },
        kind: CandidateOperationKind::Open,
        binding: binding("live"),
        root_binding: binding("root"),
        policy: CandidatePolicy {
            configuration_revision: "fixture-v1".into(),
            deployment_fingerprint: "fixture".into(),
            sdk_fingerprint: "sdk".into(),
            session_format: "fixture".into(),
            asset_scope_digest: "b".repeat(64),
            target_replicas: 2,
            fault_limit: 3,
            max_primary_attempts: 3,
            max_prerequisite_repair_attempts: 3,
            resource_size_bounds: Some(
                xgovernor_core::candidate_capacity::CandidateCapacityBounds {
                    trusted: true,
                    calibration_digest: format!("sha256:{}", "0".repeat(64)),
                    deployment_fingerprint: "fixture".into(),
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
                },
            ),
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
            ("checkpoint", 2, "live"),
        ]
        .into_iter()
        .map(|(kind, units, owner)| CandidateAllocation {
            allocation_id: format!("open:{kind}"),
            owner_binding_id: owner.into(),
            kind: kind.into(),
            units,
            object: None,
        })
        .collect(),
        native: native(
            client,
            "create",
            "thinkthread.create",
            serde_json::to_value(create).unwrap(),
            NativeEffect::Create,
        ),
        publication_input: Some(record()),
    }
}
async fn opening(f: &Fixture, client: &sdk::ThinkThreadClient) -> CandidateAdmission {
    let request = open_request(f, client);
    let a = f.repo.prepare_candidate_operation(request).await.unwrap();
    let bridge = CandidateManagementOperation::new(client, f.repo.clone());
    assert_eq!(
        bridge
            .execute(a.joint.clone(), "create")
            .await
            .unwrap()
            .state,
        NativeOperationState::Completed
    );
    step(
        f,
        client,
        &a,
        "root-start",
        "thinkthread.start",
        json!({"thinkthreadId":"fixture-owned-root"}),
        NativeEffect::Mutate,
        "root",
        None,
        1,
    )
    .await;
    assert_eq!(
        bridge
            .execute(a.joint.clone(), "root-start")
            .await
            .unwrap()
            .state,
        NativeOperationState::Completed
    );
    observed(
        f,
        client,
        &a,
        "root",
        "fixture-owned-root",
        "root-start",
        None,
    )
    .await;
    step(f,client,&a,"fork","thinkthread.fork",json!({"sourceThinkthreadId":"fixture-owned-root","parentThinkthreadId":"fixture-owned-root","fs":"private"}),NativeEffect::Create,"live",Some("root"),2).await;
    a
}
async fn step(
    f: &Fixture,
    client: &sdk::ThinkThreadClient,
    a: &CandidateAdmission,
    name: &str,
    method: &str,
    params: Value,
    effect: NativeEffect,
    owner: &str,
    source: Option<&str>,
    sequence: u32,
) {
    f.repo
        .append_candidate_native_step(
            a.joint.clone(),
            CandidateNativeStep {
                native: native(client, name, method, params, effect),
                attempt_id: Some(a.active_attempt_id.clone()),
                sequence,
                target_binding: binding(owner),
                source_binding: source.map(binding),
            },
        )
        .await
        .unwrap();
}
async fn observed(
    f: &Fixture,
    client: &sdk::ThinkThreadClient,
    a: &CandidateAdmission,
    owner: &str,
    id: &str,
    _step: &str,
    branch: Option<&str>,
) {
    let name = format!("get:{id}");
    step(
        f,
        client,
        a,
        &name,
        "thinkthread.get",
        json!({"thinkthreadId":id}),
        NativeEffect::Mutate,
        owner,
        None,
        100,
    )
    .await;
    let outcome = CandidateManagementOperation::new(client, f.repo.clone())
        .execute(a.joint.clone(), &name)
        .await
        .unwrap();
    let view = &outcome.payload["view"];
    f.repo
        .record_candidate_observation(
            a.joint.clone(),
            CandidateObservation {
                observation_id: format!("{id}:ready"),
                target_binding_id: owner.into(),
                native_id: id.into(),
                branch_id: branch.map(str::to_owned),
                native_parent_id: branch.map(|_| "fixture-owned-root".into()),
                root_runtime_generation: 1,
                state: "running".into(),
                session_ready: true,
                needs_recovery: false,
                original_step: name,
                result_digest: CandidateObservation::digest_for_view(view).unwrap(),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn candidate_typed_fork_recovers_original_uuid_without_dispatching_twice() {
    for (scenario, expected) in [
        ("candidate-drop-fork", NativeOperationState::Completed),
        ("candidate-failed-fork", NativeOperationState::Failed),
        ("candidate-branch-only", NativeOperationState::Failed),
    ] {
        let f = Fixture::new(scenario);
        let first = f.config.connect().await.unwrap();
        let a = opening(&f, &first).await;
        let bridge = CandidateManagementOperation::new(&first, f.repo.clone());
        assert!(bridge.execute(a.joint.clone(), "fork").await.is_err());
        let _ = first.close().await;
        let second = f.config.connect().await.unwrap();
        let result = CandidateManagementOperation::new(&second, f.repo.clone())
            .execute(a.joint.clone(), "fork")
            .await
            .unwrap();
        assert_eq!(result.state, expected);
        if scenario == "candidate-branch-only" {
            assert_eq!(result.resources.len(), 1);
            let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
            assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='fork' AND r.kind='replica' AND r.owner_binding_id='live' AND r.units=1 AND r.state='reserved' AND json_extract(r.object_key,'$[2]')='branch' AND json_extract(r.object_key,'$[3]')='fixture-private-branch'",[],|r|r.get::<_,u64>(0)).unwrap(),1);
        }

        assert!(result
            .resources
            .iter()
            .any(|r| r.kind == "branch" && r.id == "fixture-private-branch"));
        assert_eq!(
            f.trace()
                .iter()
                .filter(|r| r["method"] == "thinkthread.fork")
                .count(),
            1
        );
        let original = f
            .repo
            .get_candidate_operation(a.joint.clone())
            .await
            .unwrap();
        let uuid = &original
            .steps
            .iter()
            .find(|(s, _)| s.native.step == "fork")
            .unwrap()
            .0
            .native
            .operation_id;
        assert!(f
            .trace()
            .iter()
            .any(|r| r["method"] == "operation.get" && r["params"]["operationId"] == *uuid));
        second.close().await.unwrap();
    }
}

#[tokio::test]
async fn candidate_capture_persists_domain_request_before_metadata_and_cleanup_handoff() {
    let f = Fixture::new("candidate-ok");
    let client = f.config.connect().await.unwrap();
    let a = opening(&f, &client).await;
    let bridge = CandidateManagementOperation::new(&client, f.repo.clone());
    assert_eq!(
        bridge.execute(a.joint.clone(), "fork").await.unwrap().state,
        NativeOperationState::Completed
    );
    step(
        &f,
        &client,
        &a,
        "child-start",
        "thinkthread.start",
        json!({"thinkthreadId":"fixture-private-child"}),
        NativeEffect::Mutate,
        "live",
        None,
        3,
    )
    .await;
    bridge
        .execute(a.joint.clone(), "child-start")
        .await
        .unwrap();
    observed(
        &f,
        &client,
        &a,
        "live",
        "fixture-private-child",
        "child-start",
        Some("fixture-private-branch"),
    )
    .await;
    step(&f,&client,&a,"capture","checkpoint.create",json!({"runtimeThinkthreadId":"fixture-owned-root","thinkthreadId":"fixture-private-child"}),NativeEffect::Create,"live",Some("live"),4).await;
    assert_eq!(
        bridge
            .execute(a.joint.clone(), "capture")
            .await
            .unwrap()
            .state,
        NativeOperationState::Accepted
    );
    let conn = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let id: String = conn
        .query_row(
            "SELECT capture_request_id FROM joint_candidate_steps WHERE step='capture'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(id, "fixture-request");
    let result = bridge.execute(a.joint.clone(), "capture").await.unwrap();
    assert_eq!(result.state, NativeOperationState::Completed);
    assert_eq!(
        result.payload["checkpoint"]["sessionArtifactDigest"],
        "a".repeat(64)
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "checkpoint.create")
            .count(),
        1
    );
    f.repo
        .select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    f.repo
        .publish_joint_session(a.joint.clone(), record())
        .await
        .unwrap();
    let plans = f.repo.pending_candidate_cleanup().await.unwrap();
    assert_eq!(plans.len(), 1);
    let clean = f
        .repo
        .prepare_candidate_cleanup(plans[0].plan_id.clone())
        .await
        .unwrap();
    for (name, method) in [
        ("proof-get", "checkpoint.get"),
        ("proof-remove", "checkpoint.remove"),
    ] {
        f.repo.append_candidate_native_step(clean.joint.clone(),CandidateNativeStep {native:native(&client,name,method,json!({"runtimeThinkthreadId":"fixture-owned-root","checkpointId":"fixture-checkpoint"}),if method.ends_with("get") {NativeEffect::Mutate} else {NativeEffect::Remove}),attempt_id:None,sequence:1,target_binding:binding("live"),source_binding:None}).await.unwrap();
        let outcome = bridge.execute(clean.joint.clone(), name).await.unwrap();
        if outcome.state == NativeOperationState::Accepted {
            assert_eq!(
                bridge
                    .execute(clean.joint.clone(), name)
                    .await
                    .unwrap()
                    .state,
                NativeOperationState::Completed
            );
        }
    }
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM joint_resource_allocations WHERE state='cleanup_pending'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn candidate_child_stop_remove_are_typed_and_scoped_to_its_binding() {
    let f = Fixture::new("candidate-ok");
    let client = f.config.connect().await.unwrap();
    let a = opening(&f, &client).await;
    let bridge = CandidateManagementOperation::new(&client, f.repo.clone());
    bridge.execute(a.joint.clone(), "fork").await.unwrap();
    step(
        &f,
        &client,
        &a,
        "child-start",
        "thinkthread.start",
        json!({"thinkthreadId":"fixture-private-child"}),
        NativeEffect::Mutate,
        "live",
        None,
        3,
    )
    .await;
    bridge
        .execute(a.joint.clone(), "child-start")
        .await
        .unwrap();
    f.repo
        .begin_joint_compensation(a.joint.clone())
        .await
        .unwrap();
    for (name, method) in [
        ("child-stop", "thinkthread.stop"),
        ("child-remove", "thinkthread.remove"),
    ] {
        let mut n = native(
            &client,
            name,
            method,
            json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
            if method.ends_with("stop") {
                NativeEffect::Mutate
            } else {
                NativeEffect::Remove
            },
        );
        n.compensation = true;
        let wrong = CandidateNativeStep {
            native: n.clone(),
            attempt_id: Some(a.active_attempt_id.clone()),
            sequence: 4,
            target_binding: binding("root"),
            source_binding: None,
        };
        assert!(f
            .repo
            .append_candidate_native_step(a.joint.clone(), wrong)
            .await
            .is_err());
        f.repo
            .append_candidate_native_step(
                a.joint.clone(),
                CandidateNativeStep {
                    native: n,
                    attempt_id: Some(a.active_attempt_id.clone()),
                    sequence: 4,
                    target_binding: binding("live"),
                    source_binding: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.execute(a.joint.clone(), name).await.unwrap().state,
            NativeOperationState::Completed
        );
        if method == "thinkthread.stop" {
            let mut get = native(
                &client,
                "stopped-get",
                "thinkthread.get",
                json!({"thinkthreadId":"fixture-private-child"}),
                NativeEffect::Mutate,
            );
            get.compensation = true;
            f.repo
                .append_candidate_native_step(
                    a.joint.clone(),
                    CandidateNativeStep {
                        native: get,
                        attempt_id: Some(a.active_attempt_id.clone()),
                        sequence: 5,
                        target_binding: binding("live"),
                        source_binding: None,
                    },
                )
                .await
                .unwrap();
            let result = bridge
                .execute(a.joint.clone(), "stopped-get")
                .await
                .unwrap();
            let view = &result.payload["view"];
            assert_eq!(view["state"], "Stopped");
            f.repo
                .record_candidate_observation(
                    a.joint.clone(),
                    CandidateObservation {
                        observation_id: "child-stopped".into(),
                        target_binding_id: "live".into(),
                        native_id: "fixture-private-child".into(),
                        branch_id: Some("fixture-private-branch".into()),
                        native_parent_id: Some("fixture-owned-root".into()),
                        root_runtime_generation: 1,
                        state: "stopped".into(),
                        session_ready: view["sessionState"] == "Ready",
                        needs_recovery: false,
                        original_step: "stopped-get".into(),
                        result_digest: CandidateObservation::digest_for_view(view).unwrap(),
                    },
                )
                .await
                .unwrap();
        }
    }
    // Remove acknowledgement alone cannot establish branch absence or release the slot.
    assert!(f
        .repo
        .finish_joint_compensation(a.joint.clone())
        .await
        .is_err());
    let conn = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM joint_objects WHERE kind IN ('child','branch') AND absent=0",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        2
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn candidate_failed_create_query_keeps_partial_root_and_all_capacity() {
    let f = Fixture::new("candidate-failed-create");
    let first = f.config.connect().await.unwrap();
    let a = f
        .repo
        .prepare_candidate_operation(open_request(&f, &first))
        .await
        .unwrap();
    assert!(CandidateManagementOperation::new(&first, f.repo.clone())
        .execute(a.joint.clone(), "create")
        .await
        .is_err());
    let _ = first.close().await;
    let second = f.config.connect().await.unwrap();
    let bridge = CandidateManagementOperation::new(&second, f.repo.clone());
    let result = bridge.execute(a.joint.clone(), "create").await.unwrap();
    assert_eq!(result.state, NativeOperationState::Failed);
    assert_eq!(
        result.resources,
        vec![JointNativeObject {
            kind: "root".into(),
            id: "fixture-owned-root".into()
        }]
    );
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let before: u64 = db
        .query_row(
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    f.repo
        .begin_joint_compensation(a.joint.clone())
        .await
        .unwrap();
    assert!(f
        .repo
        .finish_joint_compensation(a.joint.clone())
        .await
        .is_err());
    assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id='root' AND kind='root' AND native_id='fixture-owned-root' AND absent=0",[],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.step='create' AND r.owner_binding_id='root' AND r.kind='root' AND json_extract(r.object_key,'$[3]')='fixture-owned-root' AND r.state='reserved'",[],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert_eq!(
        db.query_row(
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        before
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_fences WHERE holder='open'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "thinkthread.create")
            .count(),
        1
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "operation.get")
            .count(),
        1
    );
    let pending = f
        .repo
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap();
    assert_eq!(
        pending.steps[0].1.as_ref().unwrap().resources,
        result.resources
    );
    second.close().await.unwrap();
}

#[tokio::test]
async fn candidate_exhausted_fork_capacity_has_no_send_claim_or_transport_mutation() {
    let f = Fixture::new("candidate-ok");
    let client = f.config.connect().await.unwrap();
    let a = opening(&f, &client).await;
    let bridge = CandidateManagementOperation::new(&client, f.repo.clone());
    bridge.execute(a.joint.clone(), "fork").await.unwrap();
    step(&f,&client,&a,"extra-fork","thinkthread.fork",json!({"sourceThinkthreadId":"fixture-owned-root","parentThinkthreadId":"fixture-owned-root","fs":"private"}),NativeEffect::Create,"live",Some("root"),20).await;
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let before: u64 = db
        .query_row(
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(bridge.execute(a.joint.clone(), "extra-fork").await.is_err());
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "thinkthread.fork")
            .count(),
        1
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_candidate_allocation_claims WHERE step='extra-fork'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(db.query_row("SELECT count(*) FROM joint_native_steps WHERE step='extra-fork' AND outcome_json IS NULL",[],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_steps WHERE step='extra-fork' AND send_order IS NOT NULL",[],|r|r.get::<_,u64>(0)).unwrap(),0);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_objects WHERE kind IN ('child','branch') AND absent=0",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(
        db.query_row(
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        before
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn candidate_save_compensation_cannot_send_remove_for_the_public_source() {
    let f = Fixture::new("candidate-ok");
    let client = f.config.connect().await.unwrap();
    let a = opening(&f, &client).await;
    let bridge = CandidateManagementOperation::new(&client, f.repo.clone());
    bridge.execute(a.joint.clone(), "fork").await.unwrap();
    step(
        &f,
        &client,
        &a,
        "child-start",
        "thinkthread.start",
        json!({"thinkthreadId":"fixture-private-child"}),
        NativeEffect::Mutate,
        "live",
        None,
        3,
    )
    .await;
    bridge
        .execute(a.joint.clone(), "child-start")
        .await
        .unwrap();
    observed(
        &f,
        &client,
        &a,
        "live",
        "fixture-private-child",
        "child-start",
        Some("fixture-private-branch"),
    )
    .await;
    f.repo
        .select_candidate_attempt(a.joint.clone(), a.active_attempt_id)
        .await
        .unwrap();
    f.repo
        .publish_joint_session(a.joint, record())
        .await
        .unwrap();
    let mut save = open_request(&f, &client);
    save.kind = CandidateOperationKind::Save;
    save.binding = binding("candidate");
    save.source_binding = Some(binding("live"));
    save.publication_input = None;
    save.context.intent_id = "save".into();
    save.context.operation = "checkpoint".into();
    save.context.source_runtime_id = Some("public".into());
    save.context.target_runtime_id = None;
    save.context.checkpoint_id = Some("public-checkpoint".into());
    save.manifest = Some(CandidateManifest {
        candidate_binding_id: "candidate".into(),
        public_checkpoint_id: "public-checkpoint".into(),
        source_runtime_id: "public".into(),
        source_binding_id: "live".into(),
        source_binding_generation: 1,
        committed_boundary: Value::Null,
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
        &client,
        "source-get",
        "thinkthread.get",
        json!({"thinkthreadId":"fixture-private-child"}),
        NativeEffect::Mutate,
    );
    let s = f.repo.prepare_candidate_operation(save).await.unwrap();
    bridge.execute(s.joint.clone(), "source-get").await.unwrap();
    f.repo
        .begin_joint_compensation(s.joint.clone())
        .await
        .unwrap();
    let mut remove = native(
        &client,
        "remove-borrowed",
        "thinkthread.remove",
        json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
        NativeEffect::Remove,
    );
    remove.compensation = true;
    assert!(f
        .repo
        .append_candidate_native_step(
            s.joint.clone(),
            CandidateNativeStep {
                native: remove,
                attempt_id: Some(s.active_attempt_id),
                sequence: 4,
                target_binding: binding("live"),
                source_binding: None
            }
        )
        .await
        .is_err());
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "thinkthread.remove")
            .count(),
        0
    );
    assert!(f.repo.get("public").await.unwrap().is_some());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_refs WHERE kind='session' AND binding_id='live'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id='live' AND kind IN ('child','branch') AND absent=0",[],|r|r.get::<_,u64>(0)).unwrap(),2);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_native_steps WHERE step='remove-borrowed'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_reservations WHERE state='released'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    client.close().await.unwrap();
}

fn reopen_legacy_candidate(f: &mut Fixture) {
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    db.execute_batch("DROP TABLE joint_candidate_claim_recoveries; DROP TABLE joint_candidate_allocation_claims; UPDATE joint_resource_allocations SET attempt_id=NULL; ALTER TABLE joint_candidate_steps DROP COLUMN send_order; ALTER TABLE joint_candidate_steps DROP COLUMN result_order; ALTER TABLE joint_native_observations DROP COLUMN valid; ALTER TABLE joint_native_observations DROP COLUMN get_step; ALTER TABLE joint_native_observations DROP COLUMN get_order; DROP TABLE joint_candidate_turn_targets; DELETE FROM joint_schema_migrations WHERE version>=2;").unwrap();
    drop(db);
    f.repo = Arc::new(SqliteSessionRepository::open(&f.root.path().join("db")).unwrap());
}

#[tokio::test]
async fn candidate_legacy_pending_creations_resume_queries_and_keep_partial_capacity() {
    for (method, scenario, accepted) in [
        ("thinkthread.create", "candidate-failed-create", false),
        ("thinkthread.fork", "candidate-drop-fork", false),
        ("checkpoint.create", "candidate-drop-capture", false),
        ("checkpoint.create", "candidate-ok", true),
    ] {
        let mut f = Fixture::new(scenario);
        let client = f.config.connect().await.unwrap();
        let (a, name) = if method == "thinkthread.create" {
            (
                f.repo
                    .prepare_candidate_operation(open_request(&f, &client))
                    .await
                    .unwrap(),
                "create",
            )
        } else {
            let a = opening(&f, &client).await;
            if method == "checkpoint.create" {
                CandidateManagementOperation::new(&client, f.repo.clone())
                    .execute(a.joint.clone(), "fork")
                    .await
                    .unwrap();
                step(
                    &f,
                    &client,
                    &a,
                    "child-start",
                    "thinkthread.start",
                    json!({"thinkthreadId":"fixture-private-child"}),
                    NativeEffect::Mutate,
                    "live",
                    None,
                    3,
                )
                .await;
                CandidateManagementOperation::new(&client, f.repo.clone())
                    .execute(a.joint.clone(), "child-start")
                    .await
                    .unwrap();
                observed(
                    &f,
                    &client,
                    &a,
                    "live",
                    "fixture-private-child",
                    "child-start",
                    Some("fixture-private-branch"),
                )
                .await;
                step(&f,&client,&a,"capture","checkpoint.create",json!({"runtimeThinkthreadId":"fixture-owned-root","thinkthreadId":"fixture-private-child"}),NativeEffect::Create,"live",Some("live"),4).await;
            }
            (
                a,
                if method == "checkpoint.create" {
                    "capture"
                } else {
                    "fork"
                },
            )
        };
        let sent = CandidateManagementOperation::new(&client, f.repo.clone())
            .execute(a.joint.clone(), name)
            .await;
        if accepted {
            assert_eq!(sent.unwrap().state, NativeOperationState::Accepted);
        } else {
            assert!(sent.is_err());
        }
        let pending = f
            .repo
            .get_candidate_operation(a.joint.clone())
            .await
            .unwrap();
        let n = pending
            .steps
            .iter()
            .find(|(s, _)| s.native.step == name)
            .unwrap()
            .0
            .native
            .clone();
        if method == "thinkthread.create" {
            // A previously observed partial Root already owns its original allocation.
            f.repo
                .record_joint_native_result(
                    a.joint.clone(),
                    n.step.clone(),
                    n.operation_id.clone(),
                    n.digest.clone(),
                    JointNativeOutcome {
                        state: NativeOperationState::Unknown,
                        resources: vec![JointNativeObject {
                            kind: "root".into(),
                            id: "fixture-owned-root".into(),
                        }],
                        payload: json!({"delivery":"sent_unknown"}),
                    },
                )
                .await
                .unwrap();
        }
        client.close().await.unwrap();
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let charged: u64 = db
            .query_row(
                "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let fences: u64 = db
            .query_row(
                "SELECT count(*) FROM joint_fences WHERE holder='open'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(fences > 0);
        drop(db);
        reopen_legacy_candidate(&mut f);
        assert_eq!(
            f.repo
                .claim_joint_native_send(a.joint.clone(), name.into())
                .await
                .unwrap(),
            None
        );
        let prior = serde_json::to_value(
            f.repo
                .get_candidate_operation(a.joint.clone())
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(f
            .repo
            .record_joint_native_result(
                a.joint.clone(),
                n.step.clone(),
                n.operation_id.clone(),
                n.digest.clone(),
                JointNativeOutcome {
                    state: NativeOperationState::NotSent,
                    resources: vec![],
                    payload: json!({})
                }
            )
            .await
            .is_err());
        assert_eq!(
            serde_json::to_value(
                f.repo
                    .get_candidate_operation(a.joint.clone())
                    .await
                    .unwrap()
            )
            .unwrap(),
            prior
        );
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_claim_recoveries",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_allocation_claims",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        drop(db);
        let second = f.config.connect().await.unwrap();
        let bridge = CandidateManagementOperation::new(&second, f.repo.clone());
        let mut result = bridge.execute(a.joint.clone(), name).await.unwrap();
        if method == "checkpoint.create" && !accepted {
            assert_eq!(result.state, NativeOperationState::Accepted);
            result = bridge.execute(a.joint.clone(), name).await.unwrap();
        }
        assert_eq!(
            result.state,
            if method == "thinkthread.create" {
                NativeOperationState::Failed
            } else {
                NativeOperationState::Completed
            }
        );
        let recovered = f
            .repo
            .get_candidate_operation(a.joint.clone())
            .await
            .unwrap();
        let (persisted, outcome) = recovered
            .steps
            .iter()
            .find(|(s, _)| s.native.step == name)
            .unwrap();
        assert_eq!(persisted.native, n);
        assert_eq!(outcome.as_ref(), Some(&result));
        assert_eq!(
            f.trace().iter().filter(|r| r["method"] == method).count(),
            1
        );
        let queries: Vec<_> = f
            .trace()
            .into_iter()
            .filter(|r| r["method"] == "operation.get")
            .collect();
        assert_eq!(queries.len(), if accepted { 0 } else { 1 });
        if !accepted {
            assert_eq!(queries[0]["params"]["operationId"], n.operation_id);
        }
        if method == "checkpoint.create" {
            let queries: Vec<_> = f
                .trace()
                .into_iter()
                .filter(|r| r["method"] == "checkpoint.request.get")
                .collect();
            assert_eq!(queries.len(), 1);
            assert_eq!(queries[0]["params"]["requestId"], "fixture-request");
            assert_eq!(result.payload["checkpoint"]["id"], "fixture-checkpoint");
        }
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let audit: (String,String,String,String) = db.query_row("SELECT operation_id,operation_digest,association_source,json_extract(prior_outcome_json,'$.state') FROM joint_candidate_claim_recoveries WHERE intent_id='open' AND step=?1",[name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(
            audit,
            (
                n.operation_id.clone(),
                n.digest.clone(),
                if method == "thinkthread.create" {
                    "legacy_object"
                } else {
                    "legacy_reservation"
                }
                .into(),
                if accepted { "accepted" } else { "unknown" }.into()
            )
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocation_claims WHERE intent_id='open' AND step=?1",[name],|r|r.get::<_,u64>(0)).unwrap(),1);
        assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_steps WHERE step=?1 AND send_order IS NULL AND result_order IS NOT NULL",[name],|r|r.get::<_,u64>(0)).unwrap(),1);
        if method == "thinkthread.create" {
            f.repo
                .begin_joint_compensation(a.joint.clone())
                .await
                .unwrap();
            assert!(f
                .repo
                .finish_joint_compensation(a.joint.clone())
                .await
                .is_err());
            assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id='root' AND native_id='fixture-owned-root' AND absent=0",[],|r|r.get::<_,u64>(0)).unwrap(),1);
        }
        assert_eq!(
            db.query_row(
                "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            charged
        );
        assert_eq!(
            db.query_row(
                "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            charged
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_fences WHERE holder='open'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            fences
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_sessions", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
        second.close().await.unwrap();
    }
}

#[tokio::test]
async fn candidate_failed_fork_query_rejects_foreign_partial_ownership_after_reopen() {
    for kind in ["child", "branch"] {
        let f = Fixture::new("candidate-failed-fork");
        let first = f.config.connect().await.unwrap();
        let a = opening(&f, &first).await;
        let id = if kind == "child" {
            "fixture-private-child"
        } else {
            "fixture-private-branch"
        };
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        db.execute("INSERT INTO joint_bindings SELECT 'foreign-owner',owner_kind,revision,runtime_kind,tenant_key,'root-binding:foreign-root',1,'active',creation_intent,NULL FROM joint_bindings WHERE id='live'",[]).unwrap();
        db.execute("INSERT INTO joint_objects VALUES('foreign-owner',1,'root-binding:foreign-root',?1,?2,0)",rusqlite::params![kind,id]).unwrap();
        db.execute("INSERT INTO joint_native_lineage VALUES('root-binding:foreign-root',?1,?2,'foreign-owner',1,'foreign-root',NULL,NULL,NULL)",rusqlite::params![kind,id]).unwrap();
        let scalar = |sql: &str| db.query_row(sql, [], |row| row.get::<_, u64>(0)).unwrap();
        let charged =
            scalar("SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'");
        let bridge = CandidateManagementOperation::new(&first, f.repo.clone());
        assert!(bridge.execute(a.joint.clone(), "fork").await.is_err());
        let _ = first.close().await;
        for _ in 0..2 {
            let second = f.config.connect().await.unwrap();
            let repo = Arc::new(SqliteSessionRepository::open(&f.root.path().join("db")).unwrap());
            let error = CandidateManagementOperation::new(&second, repo.clone())
                .execute(a.joint.clone(), "fork")
                .await
                .unwrap_err();
            assert!(
                format!("{error:?}").contains("NativeIdentityConflict"),
                "{error:?}"
            );
            let pending = repo.get_candidate_operation(a.joint.clone()).await.unwrap();
            let (step, outcome) = pending
                .steps
                .iter()
                .find(|(s, _)| s.native.step == "fork")
                .unwrap();
            assert_eq!(
                outcome.as_ref().unwrap().state,
                NativeOperationState::Unknown
            );
            assert!(outcome.as_ref().unwrap().resources.is_empty());
            assert_eq!(
                scalar("SELECT count(*) FROM joint_objects WHERE binding_id='live'"),
                0
            );
            assert_eq!(
                scalar("SELECT count(*) FROM joint_native_lineage WHERE owner_binding_id='live'"),
                0
            );
            assert_eq!(scalar("SELECT count(*) FROM joint_resource_allocations WHERE owner_binding_id='live' AND kind='replica' AND object_key IS NOT NULL"),0);
            assert_eq!(scalar("SELECT count(*) FROM joint_objects WHERE binding_id='foreign-owner' AND absent=0"),1);
            assert_eq!(
                scalar("SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"),
                charged
            );
            assert_eq!(
                scalar("SELECT count(*) FROM joint_fences WHERE holder='open' AND kind='root'"),
                1
            );
            assert!(scalar("SELECT count(*) FROM joint_recovery_blockers WHERE status='open'") > 0);
            assert!(repo
                .begin_joint_compensation(a.joint.clone())
                .await
                .is_err());
            assert!(repo
                .finish_joint_compensation(a.joint.clone())
                .await
                .is_err());
            assert!(repo
                .claim_joint_native_send(a.joint.clone(), "fork".into())
                .await
                .is_err());
            let trace = f.trace();
            assert_eq!(
                trace
                    .iter()
                    .filter(|r| r["method"] == "thinkthread.fork")
                    .count(),
                1
            );
            assert!(trace.iter().any(|r| r["method"] == "operation.get"
                && r["params"]["operationId"] == step.native.operation_id));
            assert!(!trace.iter().any(|r| r["method"] == "thinkthread.remove"));
            second.close().await.unwrap();
        }
    }
}

#[path = "support/candidate_recovery.rs"]
mod recovery_tests;
