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
async fn opening(f: &Fixture, client: &sdk::ThinkThreadClient) -> CandidateAdmission {
    let create: sdk::ThinkThreadCreateRequest=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":f.config.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let request = CandidatePrepareRequest {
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
    };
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
    observed(f, &a, "root", "fixture-owned-root", "root-start", None).await;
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
    a: &CandidateAdmission,
    owner: &str,
    id: &str,
    step: &str,
    branch: Option<&str>,
) {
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
                original_step: step.into(),
                result_digest: "d".repeat(64),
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
