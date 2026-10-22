use super::*;
use serde_json::json;
fn policy() -> JointCandidateCountPolicyV1 {
    JointCandidateCountPolicyV1 {
        policy_ref: "counts/v1".into(),
        limits: [
            ("root", 4),
            ("live_child", 8),
            ("backing_child", 4),
            ("proof_checkpoint", 4),
            ("retained_checkpoint", 4),
            ("pending_child", 4),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v))
        .collect(),
        retained_per_runtime: 8,
        retained_per_source: 4,
        active_per_runtime: 2,
        active_per_target: 1,
        max_primary_attempts: 8,
        max_observations: 32,
    }
}
async fn fixture() -> (
    tempfile::TempDir,
    SqliteSessionRepository,
    JointPrepareRequest,
    SessionRecord,
) {
    let temp = tempfile::tempdir().unwrap();
    let mut budgets = budgets(10, 0);
    budgets.get_mut("checkpoint").unwrap().total = 20;
    let mut repo = SqliteSessionRepository::open(&temp.path().join("records.db"))
        .unwrap()
        .with_joint_budget_policy(budgets)
        .unwrap()
        .with_joint_transactions();
    repo.candidate_policy = Some(policy());
    {
        let mut conn = repo.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        crate::sqlite_candidate::init(&tx).unwrap();
        tx.commit().unwrap();
    }
    let (source, record) = open(&repo, "source", "live", "logical-root-key").await;
    (temp, repo, source, record)
}
fn save_request(
    id: &str,
    source: &JointPrepareRequest,
    record: &SessionRecord,
) -> JointPrepareRequest {
    let mut req = request(
        id,
        "checkpoint",
        &record.runtime_id,
        "",
        &format!("public-{id}"),
        &source.root_id,
        Some(source.binding.clone()),
    );
    req.candidate = Some(JointCandidatePrepareV1 {
        schema_version: 1,
        source_snapshot: record.clone(),
        source_generation: 1,
        source_native_id: "root-binding-source".into(),
        native_root_id: "root-binding-source".into(),
        root_binding: source.binding.clone(),
        root_generation: 1,
        runtime_scope: "runtime".into(),
        policy: policy(),
    });
    req.native = vec![native_step(
        0,
        "source_capture",
        "checkpoint.create",
        "root-binding-source",
    )];
    req
}
fn native_step(seq: u32, action: &str, method: &str, target: &str) -> JointNativeIntent {
    let uuid = uuid::Uuid::new_v4().to_string();
    JointNativeIntent {
        journal: Some(JointStepIdentityV1 {
            schema_version: 1,
            seq,
            logical_action: action.into(),
            attempt_no: 1,
            domain: if method.starts_with("checkpoint.") {
                "checkpoint"
            } else {
                "management"
            }
            .into(),
            domain_request_id: if method.starts_with("checkpoint.") {
                format!("req-{uuid}")
            } else {
                uuid.clone()
            },
            target: JointNativeObject {
                kind: if target == "root-binding-source" {
                    "root"
                } else {
                    "child"
                }
                .into(),
                id: target.into(),
            },
        }),
        step: format!("{seq:04}-{action}"),
        operation_id: uuid,
        digest: "a".repeat(64),
        method: method.into(),
        params: json!({"runtimeThinkthreadId":"root-binding-source","thinkthreadId":target}),
        effect: if method == "checkpoint.create" || method == "thinkthread.fork" {
            NativeEffect::Create
        } else {
            NativeEffect::Mutate
        },
        compensation: false,
    }
}
fn capture(n: &JointNativeIntent, id: &str) -> JointCaptureEvidenceV1 {
    let j = n.journal.as_ref().unwrap();
    JointCaptureEvidenceV1 {
        request_id: j.domain_request_id.clone(),
        checkpoint_id: id.into(),
        source_id: j.target.id.clone(),
        source_state: "Running".into(),
        content_revision: "1".into(),
        fs_kind: if id == "proof" { "direct" } else { "private" }.into(),
        fs: "/fs".into(),
        branch_id: if id == "proof" {
            None
        } else {
            Some("private-branch".into())
        },
        snapshot_id: format!("snapshot-{id}"),
        session_format: json!({"id":"native","version":1}),
        session_artifact_digest: "b".repeat(64),
        record: json!({"id":id}),
    }
}
async fn record_step(
    repo: &SqliteSessionRepository,
    a: &JointAdmission,
    n: &JointNativeIntent,
    result: serde_json::Value,
    capture: Option<JointCaptureEvidenceV1>,
    fresh: Option<serde_json::Value>,
) {
    let o = JointStepObservationV1 {
        observation_id: host_digest(&result),
        origin: "query".into(),
        domain_request_id: n.journal.as_ref().unwrap().domain_request_id.clone(),
        domain_state: "succeeded".into(),
        result,
        partial: vec![],
        fresh_view: fresh,
        capture,
        blocker: None,
    };
    repo.record_joint_native_result(
        a.clone(),
        n.step.clone(),
        n.operation_id.clone(),
        n.digest.clone(),
        JointNativeOutcome {
            query_attempts: 0,
            observations: vec![o],
            state: NativeOperationState::Completed,
            resources: vec![],
            payload: json!({}),
        },
    )
    .await
    .unwrap();
}
async fn ready(repo: &SqliteSessionRepository, req: &JointPrepareRequest, a: &JointAdmission) {
    let source = &req.native[0];
    record_step(
        repo,
        a,
        source,
        json!({"kind":"created","checkpointId":"proof"}),
        Some(capture(source, "proof")),
        None,
    )
    .await;
    for (seq, action, method) in [
        (1, "fork", "thinkthread.fork"),
        (2, "start", "thinkthread.start"),
        (3, "backing_capture", "checkpoint.create"),
        (4, "stop", "thinkthread.stop"),
    ] {
        let n = native_step(
            seq,
            action,
            method,
            if seq == 1 {
                "root-binding-source"
            } else {
                "private-child"
            },
        );
        repo.append_joint_native_step(a.clone(), n.clone())
            .await
            .unwrap();
        let (result, capture, fresh) = match seq {
            1 => (
                json!({"thinkthreadId":"private-child","sourceThinkthreadId":"root-binding-source","parentThinkthreadId":"root-binding-source","fsBranchId":"private-branch"}),
                None,
                None,
            ),
            3 => (
                json!({"kind":"created","checkpointId":"retained"}),
                Some(capture(&n, "retained")),
                None,
            ),
            4 => (
                json!({"targets":[{"thinkthreadId":"private-child","status":"stopped"}]}),
                None,
                Some(json!({"thinkthreadId":"private-child","state":"Stopped"})),
            ),
            _ => (
                json!({"thinkthreadId":"private-child"}),
                None,
                Some(json!({"thinkthreadId":"private-child","state":"Running"})),
            ),
        };
        record_step(repo, a, &n, result, capture, fresh).await;
    }
}
fn public(req: &JointPrepareRequest, record: &SessionRecord) -> JointCheckpointRecord {
    JointCheckpointRecord {
        checkpoint_id: req.context.checkpoint_id.clone().unwrap(),
        source_runtime_id: record.runtime_id.clone(),
        runtime_kind: record.runtime.runtime_kind.clone(),
        binding: req.binding.clone(),
        workspace: record.workspace.clone(),
        isolation: record.isolation.clone(),
        capabilities: record.capabilities.clone(),
        tenant_id: record.tenant_id.clone(),
        owner_ref: req.context.owner_ref.clone(),
        created_by: Some(req.context.principal.clone()),
        created_at_ms: 10,
    }
}
#[tokio::test]
async fn candidate_pair_publication_and_proof_handoff_replay_after_reopen() {
    let (temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    assert_eq!(a.candidate_epoch, Some(1));
    assert_eq!(a.source_epoch, Some(2));
    ready(&repo, &req, &a).await;
    let receipt = public(&req, &record);
    repo.publish_joint_checkpoint(a.clone(), receipt.clone())
        .await
        .unwrap();
    let k = repo
        .get_joint_binding(req.binding.clone())
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_eq!(k.lifecycle_parent_id, "root-binding-source");
    assert_eq!(k.logical_root_id, "logical-root-key");
    assert_eq!(k.state, "available");
    assert_eq!(k.owner_intent_id, None);
    let conn = repo.conn.lock().unwrap();
    let body: String = conn
        .query_row("SELECT body FROM joint_cleanup_items_v1", [], |r| r.get(0))
        .unwrap();
    let cleanup: JointCleanupItemV1 = serde_json::from_str(&body).unwrap();
    assert_eq!(cleanup.native_id, "proof");
    assert_ne!(cleanup.native_id, k.paired_checkpoint_id.unwrap());
    assert_eq!(cleanup.root_binding, source.binding);
    drop(conn);
    drop(repo);
    let reopened = SqliteSessionRepository::open(&temp.path().join("records.db")).unwrap();
    assert_eq!(
        reopened
            .publish_joint_checkpoint(a.clone(), receipt.clone())
            .await
            .unwrap(),
        receipt
    );
    assert!(reopened
        .get_joint_operation(a)
        .await
        .unwrap()
        .publication
        .is_some());
}
#[tokio::test]
async fn candidate_unknown_send_has_one_claim_and_keeps_owner_and_partial_union() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    let n = &req.native[0];
    assert!(repo
        .claim_joint_native_send(a.clone(), n.step.clone())
        .await
        .unwrap()
        .is_some());
    assert!(repo
        .claim_joint_native_send(a.clone(), n.step.clone())
        .await
        .unwrap()
        .is_none());
    for id in ["first", "second"] {
        let o = JointStepObservationV1 {
            observation_id: id.into(),
            origin: "query".into(),
            domain_request_id: n.journal.as_ref().unwrap().domain_request_id.clone(),
            domain_state: "running".into(),
            result: json!({"id":id}),
            partial: vec![JointNativeObject {
                kind: "checkpoint".into(),
                id: id.into(),
            }],
            fresh_view: None,
            capture: None,
            blocker: Some("unconfirmed_request".into()),
        };
        repo.record_joint_native_result(
            a.clone(),
            n.step.clone(),
            n.operation_id.clone(),
            n.digest.clone(),
            JointNativeOutcome {
                query_attempts: 0,
                observations: vec![o],
                state: NativeOperationState::Accepted,
                resources: vec![],
                payload: json!({}),
            },
        )
        .await
        .unwrap();
    }
    let op = repo.get_joint_operation(a.clone()).await.unwrap();
    let outcome = op.operation.native[0].1.as_ref().unwrap();
    assert_eq!(outcome.resources.len(), 2);
    assert_eq!(outcome.observations.len(), 2);
    assert!(repo.finish_joint_compensation(a.clone()).await.is_err());
    assert!(repo
        .prepare_joint_operation(save_request("new", &source, &record))
        .await
        .is_err());
    let k = repo
        .get_joint_binding(a.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert!(k.owner_intent_id.is_some());
    assert!(k.blocker.is_some());
}
#[tokio::test]
async fn candidate_count_peak_and_native_root_mismatch_reject_atomically() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let mut bad = req.clone();
    bad.candidate.as_mut().unwrap().native_root_id = "logical-root-key".into();
    assert!(repo.prepare_joint_operation(bad).await.is_err());
    assert_eq!(
        repo.conn
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM joint_candidates_v1", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        0
    );
    repo.prepare_joint_operation(req).await.unwrap();
    assert!(repo
        .prepare_joint_operation(save_request("next", &source, &record))
        .await
        .is_err());
    assert_eq!(
        repo.conn
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM joint_candidates_v1", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        1
    );
}
#[tokio::test]
async fn candidate_holds_allow_turns_but_unknown_refs_and_close_remain_protected() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    ready(&repo, &req, &a).await;
    repo.publish_joint_checkpoint(a, public(&req, &record))
        .await
        .unwrap();
    let conn = repo.conn.lock().unwrap();
    assert_eq!(
        crate::sqlite_candidate::unprotected_refs(&conn, &source.binding.binding_id).unwrap(),
        1
    );
    conn.execute(
        "INSERT INTO joint_refs VALUES('unknown','extra',?1)",
        [&source.binding.binding_id],
    )
    .unwrap();
    assert_eq!(
        crate::sqlite_candidate::unprotected_refs(&conn, &source.binding.binding_id).unwrap(),
        2
    );
    drop(conn);
    let close = request(
        "close",
        "close",
        &record.runtime_id,
        "",
        "",
        &source.root_id,
        None,
    );
    assert!(repo.prepare_joint_operation(close).await.is_err());
}
#[test]
fn candidate_schema_rejects_partial_or_checksum_mismatch_without_repair() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE joint_bindings(id TEXT PRIMARY KEY); CREATE TABLE joint_operations(id TEXT PRIMARY KEY)").unwrap();
    {
        let tx = conn.transaction().unwrap();
        crate::sqlite_candidate::init(&tx).unwrap();
        tx.commit().unwrap();
    }
    assert!(crate::sqlite_candidate::validate_existing(&conn).unwrap());
    conn.execute("UPDATE joint_candidate_schema SET checksum='wrong'", [])
        .unwrap();
    assert!(crate::sqlite_candidate::validate_existing(&conn).is_err());
    conn.execute("DROP TABLE joint_cleanup_items_v1", [])
        .unwrap();
    assert!(crate::sqlite_candidate::validate_existing(&conn).is_err());
}

#[tokio::test]
async fn candidate_publication_rolls_back_each_boundary_before_receipt_replay() {
    for table in [
        "joint_cleanup_items_v1",
        "joint_checkpoints",
        "joint_refs",
        "joint_reservations",
        "joint_operations",
    ] {
        let (_temp, repo, source, record) = fixture().await;
        let req = save_request("save", &source, &record);
        let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
        ready(&repo, &req, &a).await;
        let event = if ["joint_reservations", "joint_operations"].contains(&table) {
            "UPDATE"
        } else {
            "INSERT"
        };
        repo.conn.lock().unwrap().execute_batch(&format!("CREATE TRIGGER publication_abort BEFORE {event} ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END;")).unwrap();
        assert!(
            repo.publish_joint_checkpoint(a.clone(), public(&req, &record))
                .await
                .is_err(),
            "{table}"
        );
        let conn = repo.conn.lock().unwrap();
        for table in ["joint_checkpoints", "joint_cleanup_items_v1"] {
            assert_eq!(
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, u32>(0))
                    .unwrap(),
                0
            );
        }
        assert_eq!(
            conn.query_row("SELECT state FROM joint_candidates_v1", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "preparing"
        );
        conn.execute_batch("DROP TRIGGER publication_abort")
            .unwrap();
        drop(conn);
        repo.publish_joint_checkpoint(a, public(&req, &record))
            .await
            .unwrap();
    }
}
#[tokio::test]
async fn candidate_conflicting_terminal_and_observation_budget_are_persistent_blockers() {
    for conflict_terminal in [false, true] {
        let (_temp, repo, source, record) = fixture().await;
        let req = save_request("save", &source, &record);
        let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
        let n = &req.native[0];
        repo.claim_joint_native_send(a.clone(), n.step.clone())
            .await
            .unwrap();
        let count = if conflict_terminal { 2 } else { 32 };
        for index in 0..count {
            let state = if conflict_terminal {
                if index == 0 {
                    "succeeded"
                } else {
                    "failed"
                }
            } else {
                "running"
            };
            let o = JointStepObservationV1 {
                observation_id: format!("{index}"),
                origin: "query".into(),
                domain_request_id: n.journal.as_ref().unwrap().domain_request_id.clone(),
                domain_state: state.into(),
                result: json!({}),
                partial: vec![],
                fresh_view: None,
                capture: None,
                blocker: None,
            };
            repo.record_joint_native_result(
                a.clone(),
                n.step.clone(),
                n.operation_id.clone(),
                n.digest.clone(),
                JointNativeOutcome {
                    query_attempts: 0,
                    observations: vec![o],
                    state: NativeOperationState::Accepted,
                    resources: vec![],
                    payload: json!({}),
                },
            )
            .await
            .unwrap();
        }
        let k = repo
            .get_joint_binding(a.binding.clone())
            .await
            .unwrap()
            .unwrap()
            .candidate
            .unwrap();
        assert!(k.blocker.is_some());
        assert_eq!(k.owner_intent_id.as_deref(), Some(a.intent_id.as_str()));
    }
}
#[tokio::test]
async fn candidate_remove_receipt_does_not_release_checkpoint_or_other_target() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    ready(&repo, &req, &a).await;
    repo.begin_joint_compensation(a.clone()).await.unwrap();
    let mut n = native_step(5, "remove", "thinkthread.remove", "private-child");
    n.compensation = true;
    n.effect = NativeEffect::Remove;
    repo.append_joint_native_step(a.clone(), n.clone())
        .await
        .unwrap();
    record_step(
        &repo,
        &a,
        &n,
        json!({"ok":true,"targets":[{"thinkthreadId":"other-child","status":"removed"}]}),
        None,
        None,
    )
    .await;
    let conn = repo.conn.lock().unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state='owned'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        3
    );
    drop(conn);
    record_step(
        &repo,
        &a,
        &n,
        json!({"targets":[{"thinkthreadId":"private-child","status":"removed"}]}),
        None,
        None,
    )
    .await;
    let conn = repo.conn.lock().unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state='owned'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM joint_objects WHERE kind='checkpoint' AND absent=0",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        2
    );
}
