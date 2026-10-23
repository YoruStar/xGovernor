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
        params: match method {
            "thinkthread.fork" => {
                json!({"sourceThinkthreadId":target,"parentThinkthreadId":"root-binding-source","fs":"private"})
            }
            "thinkthread.stop" | "thinkthread.remove" => {
                json!({"thinkthreadIds":[target],"force":false})
            }
            "checkpoint.remove" => {
                json!({"runtimeThinkthreadId":"root-binding-source","checkpointId":target})
            }
            _ => json!({"runtimeThinkthreadId":"root-binding-source","thinkthreadId":target}),
        },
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
    let c = req.candidate.as_ref().unwrap();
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
        let mut n = native_step(
            seq,
            action,
            method,
            if seq == 1 {
                &c.source_native_id
            } else {
                "private-child"
            },
        );
        if seq == 1 {
            n.params = json!({"sourceThinkthreadId":c.source_native_id,"parentThinkthreadId":c.native_root_id,"fs":"private"});
        }
        repo.append_joint_native_step(a.clone(), n.clone())
            .await
            .unwrap();
        let (result, capture, fresh) = match seq {
            1 => (
                json!({"thinkthreadId":"private-child","sourceThinkthreadId":c.source_native_id,"parentThinkthreadId":c.native_root_id,"fsBranchId":"private-branch"}),
                None,
                Some(
                    json!({"thinkthreadId":"private-child","rootId":c.native_root_id,"parentId":c.native_root_id,"fsBranchId":"private-branch","derivation":{"kind":"fork","sourceThinkthreadId":c.source_native_id}}),
                ),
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
                Some(
                    json!({"thinkthreadId":"private-child","state":"Running","sessionState":"Ready"}),
                ),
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
    let temp = tempfile::tempdir().unwrap();
    let mut conn = Connection::open(temp.path().join("schema.db")).unwrap();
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

fn rows(repo: &SqliteSessionRepository) -> Vec<(String, Vec<Vec<String>>)> {
    let conn = repo.conn.lock().unwrap();
    let names=conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap().query_map([],|r|r.get::<_,String>(0)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut query = conn
                .prepare(&format!("SELECT * FROM {name} ORDER BY rowid"))
                .unwrap();
            let count = query.column_count();
            let data = query
                .query_map([], |r| {
                    Ok((0..count)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            (name, data)
        })
        .collect()
}

#[tokio::test]
async fn candidate_count_limits_include_reserved_peaks_and_runtime_concurrency() {
    for kind in [
        "backing_child",
        "retained_checkpoint",
        "proof_checkpoint",
        "pending_child",
    ] {
        let (_temp, mut repo, source, record) = fixture().await;
        let mut configured = policy();
        configured.limits.insert(kind.into(), 1);
        repo.candidate_policy = Some(configured.clone());
        let mut seed = save_request("seed", &source, &record);
        seed.candidate.as_mut().unwrap().policy = configured.clone();
        let a = repo.prepare_joint_operation(seed.clone()).await.unwrap();
        ready(&repo, &seed, &a).await;
        repo.publish_joint_checkpoint(a, public(&seed, &record))
            .await
            .unwrap();
        if kind == "pending_child" {
            repo.conn.lock().unwrap().execute("INSERT INTO joint_candidate_allocations_v1 SELECT intent_id,'pending-one',binding_id,generation,'pending_child',runtime_scope,source_key,target_key,'reserved',NULL,NULL,NULL,NULL,NULL FROM joint_candidate_allocations_v1 WHERE allocation_key='backing'",[]).unwrap();
            repo.conn.lock().unwrap().execute("INSERT INTO joint_candidate_allocations_v1 SELECT intent_id,'pending-two',binding_id,generation,'pending_child',runtime_scope,source_key,target_key,'reserved',NULL,NULL,NULL,NULL,NULL FROM joint_candidate_allocations_v1 WHERE allocation_key='backing'",[]).unwrap();
        }
        let mut next = save_request("next", &source, &record);
        next.candidate.as_mut().unwrap().policy = configured;
        let before = rows(&repo);
        assert!(repo.prepare_joint_operation(next).await.is_err(), "{kind}");
        assert_eq!(before, rows(&repo), "{kind}");
    }
    let (_temp, repo, source, record) = fixture().await;
    let (second, second_record) =
        open_count_source(&repo, "second", "second-live", "second-root").await;
    let (third, third_record) = open_count_source(&repo, "third", "third-live", "third-root").await;
    repo.prepare_joint_operation(save_request("one", &source, &record))
        .await
        .unwrap();
    let independent =
        |id: &str, source: &JointPrepareRequest, record: &SessionRecord, native_id: &str| {
            let mut req = save_request(id, source, record);
            let c = req.candidate.as_mut().unwrap();
            c.source_native_id = native_id.into();
            c.native_root_id = native_id.into();
            req.native = vec![native_step(
                0,
                "source_capture",
                "checkpoint.create",
                native_id,
            )];
            req
        };
    repo.prepare_joint_operation(independent(
        "two",
        &second,
        &second_record,
        "root-binding-second",
    ))
    .await
    .unwrap();
    let before = rows(&repo);
    assert!(repo
        .prepare_joint_operation(independent(
            "three",
            &third,
            &third_record,
            "root-binding-third"
        ))
        .await
        .is_err());
    assert_eq!(before, rows(&repo));
    assert!(repo
        .prepare_joint_operation(save_request("same-target", &source, &record))
        .await
        .is_err());
    assert_eq!(before, rows(&repo));
}

#[tokio::test]
async fn candidate_retained_limits_and_primary_budget_survive_reopen() {
    for (scope, limit) in [("runtime", 256u32), ("source", 64u32)] {
        let (_temp, mut repo, source, record) = fixture().await;
        let mut configured = policy();
        configured.retained_per_runtime = 256;
        configured.retained_per_source = 64;
        configured.limits.insert("retained_checkpoint".into(), 256);
        configured.limits.insert("proof_checkpoint".into(), 256);
        repo.candidate_policy = Some(configured.clone());
        let mut req = save_request("seed", &source, &record);
        req.candidate.as_mut().unwrap().policy = configured.clone();
        let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
        ready(&repo, &req, &a).await;
        repo.publish_joint_checkpoint(a, public(&req, &record))
            .await
            .unwrap();
        let source_native = &req.candidate.as_ref().unwrap().source_native_id;
        let existing = if scope == "runtime" { 2 } else { 1 };
        for index in existing..limit {
            repo.conn.lock().unwrap().execute("INSERT INTO joint_candidate_allocations_v1 SELECT intent_id,?1,binding_id,generation,'proof_checkpoint',runtime_scope,?2,NULL,'owned','checkpoint',?1,NULL,NULL,NULL FROM joint_candidate_allocations_v1 WHERE allocation_key='backing'",params![format!("count-only-{index}"),if scope=="source" {source_native.clone()} else {format!("count-source-{index}")}]).unwrap();
        }
        let mut next = save_request("next", &source, &record);
        next.candidate.as_mut().unwrap().policy = configured;
        let before = rows(&repo);
        assert!(
            repo.prepare_joint_operation(next).await.is_err(),
            "{scope}={limit}"
        );
        assert_eq!(before, rows(&repo));
    }
    let (temp, mut repo, source, record) = fixture().await;
    let mut configured = policy();
    configured.max_primary_attempts = 5;
    repo.candidate_policy = Some(configured.clone());
    let mut req = save_request("budget", &source, &record);
    req.candidate.as_mut().unwrap().policy = configured;
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    ready(&repo, &req, &a).await;
    let sixth = native_step(5, "stop", "thinkthread.stop", "private-child");
    assert!(crate::sqlite_candidate::before_claim(&repo.conn.lock().unwrap(), &a, &sixth).is_err());
    drop(repo);
    let reopened = SqliteSessionRepository::open(&temp.path().join("records.db")).unwrap();
    assert!(
        crate::sqlite_candidate::before_claim(&reopened.conn.lock().unwrap(), &a, &sixth).is_err()
    );
    let operation = reopened.get_joint_operation(a).await.unwrap();
    assert_eq!(
        operation
            .operation
            .native
            .iter()
            .filter(|(_, o)| o.is_some())
            .count(),
        5
    );
}

#[test]
fn candidate_policy_rejects_missing_zero_and_out_of_contract_limits() {
    for fault in [
        "missing",
        "zero",
        "runtime",
        "source",
        "active",
        "target",
        "attempts",
        "observations",
    ] {
        let mut p = policy();
        match fault {
            "missing" => {
                p.limits.remove("root");
            }
            "zero" => {
                p.limits.insert("root".into(), 0);
            }
            "runtime" => p.retained_per_runtime = 257,
            "source" => p.retained_per_source = 65,
            "active" => p.active_per_runtime = 3,
            "target" => p.active_per_target = 2,
            "attempts" => p.max_primary_attempts = 4,
            _ => p.max_observations = 7,
        };
        assert!(p.validate().is_err(), "{fault}");
    }
    assert!(serde_json::from_value::<JointCandidateCountPolicyV1>(
        json!({"retained_per_runtime":4294967296u64})
    )
    .is_err());
}

#[tokio::test]
async fn candidate_missing_remove_receipt_never_releases_owned_resources() {
    for result in [
        json!({"ok":true}),
        json!({"targets":[{"thinkthreadId":"private-child","status":"already_stopped"}]}),
        json!({"code":"ThinkThreadNotFound"}),
        json!({"targets":[{"thinkthreadId":"private-child","status":"stopped"}]}),
    ] {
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
        record_step(&repo, &a, &n, result, None, None).await;
        assert_eq!(
            repo.get_joint_binding(a.binding.clone())
                .await
                .unwrap()
                .unwrap()
                .objects
                .iter()
                .filter(|o| o.kind == "child" || o.kind == "checkpoint")
                .count(),
            3
        );
        assert!(repo.finish_joint_compensation(a).await.is_err());
    }
}

#[tokio::test]
async fn candidate_receipt_replay_is_independent_of_current_source_and_cancel_epoch() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("save", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    ready(&repo, &req, &a).await;
    let receipt = public(&req, &record);
    repo.publish_joint_checkpoint(a.clone(), receipt.clone())
        .await
        .unwrap();
    repo.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_sessions SET body=json_set(body,'$.status','closed') WHERE runtime_id=?1",
            [&record.runtime_id],
        )
        .unwrap();
    repo.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE joint_fences SET epoch=epoch+9 WHERE kind='source'",
            [],
        )
        .unwrap();
    assert_eq!(
        repo.publish_joint_checkpoint(a, receipt.clone())
            .await
            .unwrap(),
        receipt
    );
}

async fn open_count_source(
    repo: &SqliteSessionRepository,
    id: &str,
    runtime: &str,
    root: &str,
) -> (JointPrepareRequest, SessionRecord) {
    let req = request(id, "open", "", runtime, "", root, None);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    result(
        repo,
        &a,
        &req.native[0],
        NativeOperationState::Completed,
        vec![
            object(&req.binding),
            JointNativeObject {
                kind: "root".into(),
                id: format!("root-{}", req.binding.binding_id),
            },
        ],
    )
    .await;
    let mut record = sample_record(runtime);
    record.execution_backing = SessionExecutionBacking::JointV1 {
        binding: req.binding.clone(),
    };
    repo.publish_joint_session(a, record.clone()).await.unwrap();
    (req, record)
}

#[tokio::test]
async fn candidate_source_fence_excludes_independent_host_steps_and_turns() {
    let temp = tempfile::tempdir().unwrap();
    let mut limits = budgets(10, 0);
    limits.get_mut("checkpoint").unwrap().total = 20;
    let mut repo = SqliteSessionRepository::open(&temp.path().join("db"))
        .unwrap()
        .with_joint_budget_policy(limits)
        .unwrap()
        .with_joint_transactions();
    repo.candidate_policy = Some(policy());
    {
        let mut conn = repo.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        crate::sqlite_candidate::init(&tx).unwrap();
        tx.commit().unwrap();
    }
    let (root, root_record) =
        open_count_source(&repo, "hostroot", "root-live", "root-binding-hostroot").await;
    let mut parent = save_request("host-parent", &root, &root_record);
    parent.context.checkpoint_id = Some("host-parent".into());
    let c = parent.candidate.as_mut().unwrap();
    c.source_native_id = root.root_id.clone();
    c.native_root_id = root.root_id.clone();
    parent.native = vec![native_step(
        0,
        "source_capture",
        "checkpoint.create",
        &root.root_id,
    )];
    let prepared = repo.prepare_joint_operation(parent.clone()).await.unwrap();
    ready(&repo, &parent, &prepared).await;
    repo.publish_joint_checkpoint(prepared, public(&parent, &root_record))
        .await
        .unwrap();
    let live = request(
        "host-live",
        "load",
        "",
        "private-live",
        "host-parent",
        &root.root_id,
        Some(parent.binding),
    );
    let admission = repo.prepare_joint_operation(live.clone()).await.unwrap();
    result(
        &repo,
        &admission,
        &live.native[0],
        NativeOperationState::Completed,
        vec![
            JointNativeObject {
                kind: "child".into(),
                id: "live-child".into(),
            },
            JointNativeObject {
                kind: "branch".into(),
                id: "live-branch".into(),
            },
        ],
    )
    .await;
    let mut record = sample_record("private-live");
    record.execution_backing = SessionExecutionBacking::JointV1 {
        binding: live.binding.clone(),
    };
    repo.publish_joint_session(admission, record.clone())
        .await
        .unwrap();
    let paths = HostPathPolicyV1 {
        workspace_backend_root: record.workspace.root.clone(),
        fs_relative_workspace: "work".into(),
        home_relative: None,
        mapping_version: 1,
    };
    let policy = HostCapabilityPolicyV1 {
        schema_version: 1,
        configuration_revision: live.binding.configuration_revision.clone(),
        deployment_id: "fixture".into(),
        backend_release_ref: "alpha13/0.1.0-27".into(),
        sdk_fingerprint: "typed-fixture".into(),
        frozen_host_config_digest: "d".repeat(64),
        evidence_refs: vec!["fixture".into()],
        paths,
        exec: true,
        read: true,
        overwrite: true,
        max_timeout_ms: 300000,
        max_output_bytes: 65536,
        max_argv_items: 256,
        max_argv_bytes: 32768,
        max_file_bytes: 1048576,
        max_inflight: 16,
        max_reserved_bytes: 16777216,
        mkdir_timeout_ms: 30000,
        exited_settlement_declared: true,
        timeout_settlement_declared: false,
    };
    let target = HostTargetV1 {
        logical_root_id: None,
        root_binding_generation: None,
        schema_version: 1,
        public_runtime_id: record.runtime_id.clone(),
        live_binding: live.binding.clone(),
        tenant_key: "tenant/tenant-1".into(),
        owner_ref: "tenant/tenant-1".into(),
        deployment_id: "fixture".into(),
        root_binding_id: root.binding.binding_id.clone(),
        root_id: root.root_id.clone(),
        native_child_id: "live-child".into(),
        branch_id: "live-branch".into(),
        binding_generation: 1,
        root_runtime_generation: 1,
        workspace_mapping_digest: host_digest(&policy.paths),
        source_checkpoint_id: None,
        source_pair_ref: None,
    };
    repo.register_host_target(target.clone(), policy.clone())
        .await
        .unwrap();
    let make_host = |id: &str, raw: JointHostRequest| {
        let canonical = policy.preflight(&raw).unwrap();
        let mut context = live.context.clone();
        context.intent_id = id.into();
        context.operation = canonical.operation().into();
        context.source_runtime_id = Some(record.runtime_id.clone());
        context.target_runtime_id = None;
        context.checkpoint_id = None;
        let mut parameters = Vec::new();
        match &canonical {
            HostCanonicalRequestV1::Read{..}=>{},
            HostCanonicalRequestV1::Exec{argv,cwd,timeout_ms,max_output_bytes}=>parameters.push(("thinkthread.exec",json!({"thinkthreadId":"live-child","argv":argv,"cwd":cwd,"timeoutMs":timeout_ms.to_string(),"maxOutputBytes":max_output_bytes}))),
            HostCanonicalRequestV1::Write{path,size,sha256,max_bytes,mkdir}=>{
                if let Some(m)=mkdir {parameters.push(("thinkthread.exec",json!({"thinkthreadId":"live-child","argv":m.argv,"cwd":m.cwd,"timeoutMs":m.timeout_ms.to_string(),"maxOutputBytes":m.max_output_bytes})));}
                parameters.push(("thinkthread.write",json!({"thinkthreadId":"live-child","path":path,"maxBytes":max_bytes,"byteLength":size,"sha256":sha256})));
            }
        }
        let native = parameters
            .into_iter()
            .enumerate()
            .map(|(i, (method, params))| JointNativeIntent {
                journal: None,
                step: format!("host-{i}"),
                operation_id: uuid::Uuid::new_v4().to_string(),
                digest: "e".repeat(64),
                method: method.into(),
                params,
                effect: NativeEffect::Mutate,
                compensation: false,
            })
            .collect();
        HostPreparedV1 {
            context,
            target: target.clone(),
            policy: policy.clone(),
            request: canonical,
            native,
        }
    };
    let read = make_host(
        "before",
        JointHostRequest::Read {
            path: "artifact".into(),
        },
    );
    let access = repo.prepare_host(read).await.unwrap();
    repo.finish_host(access, json!({"error":"not_sent"}))
        .await
        .unwrap();
    let mut save = save_request("candidate-host", &live, &record);
    let c = save.candidate.as_mut().unwrap();
    c.root_binding = root.binding.clone();
    c.source_native_id = "live-child".into();
    c.native_root_id = root.root_id.clone();
    save.native = vec![native_step(
        0,
        "source_capture",
        "checkpoint.create",
        "live-child",
    )];
    save.native[0].params =
        json!({"runtimeThinkthreadId":root.root_id,"thinkthreadId":"live-child"});
    let a = repo.prepare_joint_operation(save.clone()).await.unwrap();
    let other = SqliteSessionRepository::open(&temp.path().join("db"))
        .unwrap()
        .with_joint_transactions();
    let requests = [
        JointHostRequest::Read {
            path: "artifact".into(),
        },
        JointHostRequest::Write {
            path: "artifact".into(),
            content: vec![1],
            mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
            create_parents: false,
        },
        JointHostRequest::Write {
            path: "nested/artifact".into(),
            content: vec![1],
            mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
            create_parents: true,
        },
        JointHostRequest::Exec {
            request: operation_protocol::capability::exec::ExecRequest {
                command: "program".into(),
                ..Default::default()
            },
            required_output_bytes: None,
        },
    ];
    for (index, raw) in requests.into_iter().enumerate() {
        let prepared = make_host(&format!("blocked-{index}"), raw);
        let before = rows(&repo);
        let error = other.prepare_host(prepared).await.unwrap_err();
        assert!(error.to_string().contains("source is fenced"), "{error:?}");
        assert_eq!(before, rows(&repo));
    }
    let mut turn = request(
        "blocked-turn",
        "turn",
        &record.runtime_id,
        "",
        "",
        &root.root_id,
        None,
    );
    turn.binding = live.binding.clone();
    turn.native[0].method = "message.send".into();
    turn.native[0].effect = NativeEffect::Mutate;
    turn.turn = Some(JointTurnIdentity {
        turn_id: "blocked".into(),
        client_request_id: Some("blocked".into()),
        input_digest: "a".repeat(64),
    });
    let before = rows(&repo);
    assert!(other
        .prepare_joint_operation(turn)
        .await
        .unwrap_err()
        .to_string()
        .contains("source"));
    assert_eq!(before, rows(&repo));
    repo.record_joint_native_result(
        a.clone(),
        save.native[0].step.clone(),
        save.native[0].operation_id.clone(),
        save.native[0].digest.clone(),
        JointNativeOutcome {
            query_attempts: 0,
            observations: vec![],
            state: NativeOperationState::NotSent,
            resources: vec![],
            payload: json!({"delivery":"not_sent"}),
        },
    )
    .await
    .unwrap();
    repo.begin_joint_compensation(a.clone()).await.unwrap();
    repo.finish_joint_compensation(a).await.unwrap();
    let delayed = repo
        .prepare_host(make_host(
            "delayed-writer",
            JointHostRequest::Write {
                path: "artifact".into(),
                content: vec![1],
                mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
                create_parents: false,
            },
        ))
        .await
        .unwrap();
    let mut next = save.clone();
    next.context.intent_id = "after-host".into();
    next.context.checkpoint_id = Some("after-host".into());
    next.binding.binding_id = "after-host".into();
    next.native = vec![native_step(
        0,
        "source_capture",
        "checkpoint.create",
        "live-child",
    )];
    next.native[0].params = save.native[0].params.clone();
    let before = rows(&repo);
    assert!(repo
        .prepare_joint_operation(next)
        .await
        .unwrap_err()
        .to_string()
        .contains("source"));
    assert_eq!(before, rows(&repo));
    assert!(repo.claim_host_step(delayed, 0).await.unwrap());
}

#[tokio::test]
async fn candidate_step_identity_is_immutable_before_any_native_send() {
    let (_temp, repo, source, record) = fixture().await;
    let req = save_request("immutable", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    for field in ["parameters", "target", "request", "uuid", "digest"] {
        let mut changed = req.native[0].clone();
        match field {
            "parameters" => changed.params["thinkthreadId"] = json!("different"),
            "target" => changed.journal.as_mut().unwrap().target.id = "different".into(),
            "request" => {
                changed.journal.as_mut().unwrap().domain_request_id = "req-different".into()
            }
            "uuid" => changed.operation_id = uuid::Uuid::new_v4().to_string(),
            _ => changed.digest = "b".repeat(64),
        }
        let before = rows(&repo);
        assert!(
            repo.append_joint_native_step(a.clone(), changed)
                .await
                .is_err(),
            "{field}"
        );
        assert_eq!(before, rows(&repo));
    }
}

#[tokio::test]
async fn candidate_active_turn_and_existing_object_limits_refuse_atomically() {
    for case in ["turn", "root", "live_child"] {
        let (_temp, repo, source, record) = fixture().await;
        let req = save_request("refused", &source, &record);
        match case {
            "turn" => {
                let mut active = request(
                    "active-turn",
                    "turn",
                    &record.runtime_id,
                    "",
                    "",
                    &source.root_id,
                    None,
                );
                active.binding = source.binding.clone();
                active.native[0].method = "message.send".into();
                active.native[0].effect = NativeEffect::Mutate;
                active.turn = Some(JointTurnIdentity {
                    turn_id: "active".into(),
                    client_request_id: Some("active".into()),
                    input_digest: "a".repeat(64),
                });
                repo.prepare_joint_operation(active).await.unwrap();
            }
            _ => {
                let kind = if case == "root" { "root" } else { "child" };
                for index in 0..9 {
                    repo.conn
                        .lock()
                        .unwrap()
                        .execute(
                            "INSERT INTO joint_objects VALUES(?1,1,?2,?3,?4,0)",
                            params![
                                source.binding.binding_id,
                                source.root_id,
                                kind,
                                format!("count-only-{index}")
                            ],
                        )
                        .unwrap();
                }
            }
        }
        let before = rows(&repo);
        assert!(repo.prepare_joint_operation(req).await.is_err(), "{case}");
        assert_eq!(before, rows(&repo));
    }
}

#[tokio::test]
async fn candidate_unknown_record_versions_refuse_dispatch_without_repair() {
    for path in ["$.schema_version", "$.provenance.schema_version"] {
        let (temp, repo, source, record) = fixture().await;
        let req = save_request("versioned", &source, &record);
        let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
        repo.conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE joint_candidates_v1 SET verification_json=json_set(verification_json,?1,2)",
                [path],
            )
            .unwrap();
        let before = rows(&repo);
        assert!(repo
            .claim_joint_native_send(a, req.native[0].step.clone())
            .await
            .is_err());
        assert_eq!(before, rows(&repo));
        assert!(SqliteSessionRepository::open(&temp.path().join("records.db")).is_err());
        assert_eq!(before, rows(&repo));
    }
}

#[tokio::test]
async fn candidate_initial_and_persisted_journals_reject_unknown_or_missing_identity() {
    for fault in [
        "version", "domain", "request", "target", "action", "attempt",
    ] {
        let (_temp, repo, source, record) = fixture().await;
        let mut req = save_request("invalid-first", &source, &record);
        let j = req.native[0].journal.as_mut().unwrap();
        match fault {
            "version" => j.schema_version = 2,
            "domain" => j.domain.clear(),
            "request" => j.domain_request_id.clear(),
            "target" => j.target.id.clear(),
            "action" => j.logical_action.clear(),
            _ => j.attempt_no = 0,
        }
        let before = rows(&repo);
        assert!(repo.prepare_joint_operation(req).await.is_err(), "{fault}");
        assert_eq!(before, rows(&repo));
    }
    let (temp, repo, source, record) = fixture().await;
    let req = save_request("old-journal", &source, &record);
    let a = repo.prepare_joint_operation(req.clone()).await.unwrap();
    repo.conn.lock().unwrap().execute("UPDATE joint_native_steps SET intent_json=json_set(intent_json,'$.journal.schema_version',2)",[]).unwrap();
    let before = rows(&repo);
    assert!(repo
        .claim_joint_native_send(a.clone(), req.native[0].step.clone())
        .await
        .is_err());
    assert_eq!(before, rows(&repo));
    drop(repo);
    let repo = SqliteSessionRepository::open(&temp.path().join("records.db"))
        .unwrap()
        .with_joint_transactions();
    assert!(repo
        .claim_joint_native_send(a, req.native[0].step.clone())
        .await
        .is_err());
    assert_eq!(before, rows(&repo));
}

#[tokio::test]
async fn candidate_publication_refuses_legacy_completed_start_without_its_main_effect() {
    let (_temp, repo, source, record) = fixture().await;
    let request = save_request("legacy-start", &source, &record);
    let a = repo.prepare_joint_operation(request.clone()).await.unwrap();
    ready(&repo, &request, &a).await;
    let conn = repo.conn.lock().unwrap();
    let raw:String=conn.query_row("SELECT outcome_json FROM joint_native_steps WHERE json_extract(intent_json,'$.journal.logical_action')='start'",[],|r|r.get(0)).unwrap();
    let mut outcome: serde_json::Value = serde_json::from_str(&raw).unwrap();
    for o in outcome["observations"].as_array_mut().unwrap() {
        o["result"]["thinkthreadId"] = json!("foreign");
    }
    conn.execute("UPDATE joint_native_steps SET outcome_json=?1 WHERE json_extract(intent_json,'$.journal.logical_action')='start'",[outcome.to_string()]).unwrap();
    drop(conn);
    let before = rows(&repo);
    assert!(repo
        .publish_joint_checkpoint(a, public(&request, &record))
        .await
        .is_err());
    assert_eq!(before, rows(&repo));
}

#[tokio::test]
async fn candidate_counts_root_creation_reservations_until_objects_are_recorded() {
    for phase in ["prepared", "unknown", "recorded", "published", "removed"] {
        let (_temp, mut repo, source, record) = fixture().await;
        let second = request(
            "pending-root",
            "open",
            "",
            "second-live",
            "",
            "second-root",
            None,
        );
        let admission = repo.prepare_joint_operation(second.clone()).await.unwrap();
        if phase != "prepared" {
            assert!(repo
                .claim_joint_native_send(admission.clone(), second.native[0].step.clone())
                .await
                .unwrap()
                .is_some());
        }
        if ["recorded", "published", "removed"].contains(&phase) {
            result(
                &repo,
                &admission,
                &second.native[0],
                NativeOperationState::Completed,
                vec![JointNativeObject {
                    kind: "root".into(),
                    id: "second-native-root".into(),
                }],
            )
            .await;
        }
        if phase == "published" {
            let mut second_record = sample_record("second-live");
            second_record.execution_backing = SessionExecutionBacking::JointV1 {
                binding: second.binding.clone(),
            };
            repo.publish_joint_session(admission.clone(), second_record)
                .await
                .unwrap();
        }
        if phase == "removed" {
            repo.conn
                .lock()
                .unwrap()
                .execute(
                    "UPDATE joint_objects SET absent=1 WHERE binding_id=?1",
                    [&second.binding.binding_id],
                )
                .unwrap();
        }
        let mut counts = policy();
        counts.limits.insert("root".into(), 1);
        repo.candidate_policy = Some(counts.clone());
        let mut save = save_request("save", &source, &record);
        save.candidate.as_mut().unwrap().policy = counts.clone();
        let before = rows(&repo);
        let saved = repo.prepare_joint_operation(save.clone()).await;
        if phase == "removed" {
            saved.unwrap();
        } else {
            assert!(
                saved
                    .unwrap_err()
                    .to_string()
                    .contains("candidate resource count exceeded"),
                "{phase}"
            );
            assert_eq!(before, rows(&repo));
            counts.limits.insert("root".into(), 2);
            repo.candidate_policy = Some(counts.clone());
            save.candidate.as_mut().unwrap().policy = counts;
            repo.prepare_joint_operation(save).await.unwrap();
        }
        eprintln!("root creation phase={phase} unconsumed reservation counted; represented object not counted twice");
    }
}

#[tokio::test]
async fn candidate_legacy_reservations_count_units_and_refuse_unknown_usage() {
    for fault in [
        "partial-root",
        "pending-child",
        "unknown-kind",
        "unknown-checkpoint-source",
        "unknown-state",
        "foreign-creation",
        "missing-root",
        "unclassified-checkpoint",
    ] {
        let (_temp, mut repo, source, record) = fixture().await;
        let second = request(
            "pending-root",
            "open",
            "",
            "second-live",
            "",
            "second-root",
            None,
        );
        let admission = repo.prepare_joint_operation(second.clone()).await.unwrap();
        result(
            &repo,
            &admission,
            &second.native[0],
            NativeOperationState::Completed,
            vec![JointNativeObject {
                kind: "root".into(),
                id: "second-native-root".into(),
            }],
        )
        .await;
        {
            let conn = repo.conn.lock().unwrap();
            match fault {
                "partial-root" => {
                    conn.execute("INSERT INTO joint_objects VALUES(?1,1,'second-root','child','second-child',0)",[&second.binding.binding_id]).unwrap();
                    conn.execute(
                        "UPDATE joint_reservations SET units=2 WHERE intent_id=?1 AND kind='root'",
                        [&admission.intent_id],
                    )
                    .unwrap();
                }
                "pending-child" => {
                    conn.execute(
                        "INSERT INTO joint_reservations VALUES(?1,'pending_child',2,'reserved')",
                        [&admission.intent_id],
                    )
                    .unwrap();
                }
                "unknown-checkpoint-source" => {
                    conn.execute(
                        "INSERT INTO joint_reservations VALUES(?1,'proof_checkpoint',1,'reserved')",
                        [&admission.intent_id],
                    )
                    .unwrap();
                }
                "unknown-kind" => {
                    conn.execute("INSERT INTO joint_reservations VALUES(?1,'unknown_native_kind',1,'reserved')",[&admission.intent_id]).unwrap();
                }
                "unknown-state" => {
                    conn.execute("UPDATE joint_reservations SET state='unknown' WHERE intent_id=?1 AND kind='root'",[&admission.intent_id]).unwrap();
                }
                "foreign-creation" => {
                    conn.execute(
                        "UPDATE joint_bindings SET creation_intent='foreign' WHERE id=?1",
                        [&second.binding.binding_id],
                    )
                    .unwrap();
                }
                "missing-root" => {
                    conn.execute(
                        "UPDATE joint_bindings SET root_id='unknown-root' WHERE id=?1",
                        [&second.binding.binding_id],
                    )
                    .unwrap();
                }
                "unclassified-checkpoint" => {
                    conn.execute(
                        "INSERT INTO joint_reservations VALUES(?1,'checkpoint',1,'reserved')",
                        [&admission.intent_id],
                    )
                    .unwrap();
                }
                _ => {}
            }
        }
        let mut counts = policy();
        counts.limits.insert("root".into(), 2);
        counts.limits.insert("pending_child".into(), 1);
        repo.candidate_policy = Some(counts.clone());
        let mut save = save_request("save", &source, &record);
        save.candidate.as_mut().unwrap().policy = counts.clone();
        let before = rows(&repo);
        let error = repo
            .prepare_joint_operation(save.clone())
            .await
            .unwrap_err();
        assert_eq!(before, rows(&repo), "{fault}");
        if ["partial-root", "pending-child"].contains(&fault) {
            assert!(
                error
                    .to_string()
                    .contains("candidate resource count exceeded"),
                "{fault}: {error}"
            );
            counts.limits.insert(
                if fault == "partial-root" {
                    "root"
                } else {
                    "pending_child"
                }
                .into(),
                3,
            );
            repo.candidate_policy = Some(counts.clone());
            save.candidate.as_mut().unwrap().policy = counts;
            repo.prepare_joint_operation(save).await.unwrap();
        } else {
            assert!(error.to_string().contains("unknown"), "{fault}: {error}");
        }
    }
}

#[tokio::test]
async fn candidate_target_limit_refuses_with_runtime_capacity_and_free_source_fence() {
    let (_temp, repo, source, record) = fixture().await;
    let (second, second_record) =
        open_count_source(&repo, "second", "second-live", "second-root").await;
    let mut existing = save_request("active-other-source", &second, &second_record);
    let c = existing.candidate.as_mut().unwrap();
    c.source_native_id = "root-binding-second".into();
    c.native_root_id = "root-binding-second".into();
    existing.native = vec![native_step(
        0,
        "source_capture",
        "checkpoint.create",
        "root-binding-second",
    )];
    let admission = repo.prepare_joint_operation(existing).await.unwrap();
    {
        let conn = repo.conn.lock().unwrap();
        // Isolate authoritative target accounting from public source identity.
        conn.execute("UPDATE joint_candidate_allocations_v1 SET target_key='root-binding-source' WHERE intent_id=?1 AND allocation_key='source_transaction'",[&admission.intent_id]).unwrap();
        assert_eq!(conn.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE kind='active_checkpoint' AND state!='released'",[],|r|r.get::<_,u32>(0)).unwrap(),1);
        assert!(conn
            .query_row(
                "SELECT holder IS NULL FROM joint_fences WHERE kind='source' AND id=?1",
                [&record.runtime_id],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
    }
    let save = save_request("second-target-transaction", &source, &record);
    assert_eq!(
        save.candidate.as_ref().unwrap().policy.active_per_runtime,
        2
    );
    let before = rows(&repo);
    let error = repo
        .prepare_joint_operation(save.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("candidate target count exceeded"),
        "{error}"
    );
    assert_eq!(before, rows(&repo));
    repo.conn.lock().unwrap().execute("UPDATE joint_candidate_allocations_v1 SET target_key='independent-target' WHERE intent_id=?1 AND allocation_key='source_transaction'",[&admission.intent_id]).unwrap();
    repo.prepare_joint_operation(save).await.unwrap();
    eprintln!("target-only counterfactual: active Runtime=1/2, source fence free; same target refused; changing only existing target permits admission");
}

#[tokio::test]
async fn candidate_over_limit_preserves_sent_results_and_allows_compensation() {
    let (_temp, mut repo, source, record) = fixture().await;
    let mut counts = policy();
    counts.limits.insert("root".into(), 1);
    repo.candidate_policy = Some(counts.clone());
    let mut save = save_request("sent-before-root", &source, &record);
    save.candidate.as_mut().unwrap().policy = counts;
    let a = repo.prepare_joint_operation(save.clone()).await.unwrap();
    let capture_step = &save.native[0];
    assert_eq!(
        repo.claim_joint_native_send(a.clone(), capture_step.step.clone())
            .await
            .unwrap(),
        Some(capture_step.clone())
    );
    let other = request(
        "later-root",
        "open",
        "",
        "other-live",
        "",
        "other-root",
        None,
    );
    repo.prepare_joint_operation(other).await.unwrap();
    for attempt in 1..=3 {
        let partial = JointNativeObject {
            kind: "checkpoint".into(),
            id: "proof".into(),
        };
        repo.record_joint_native_result(
            a.clone(),
            capture_step.step.clone(),
            capture_step.operation_id.clone(),
            capture_step.digest.clone(),
            JointNativeOutcome {
                query_attempts: 0,
                state: NativeOperationState::Accepted,
                resources: vec![partial.clone()],
                payload: json!({"delivery":"accepted"}),
                observations: vec![JointStepObservationV1 {
                    observation_id: format!("query-{attempt}"),
                    origin: "query".into(),
                    domain_request_id: capture_step
                        .journal
                        .as_ref()
                        .unwrap()
                        .domain_request_id
                        .clone(),
                    domain_state: "running".into(),
                    result: json!({"kind":"created","checkpointId":"proof"}),
                    partial: vec![partial],
                    fresh_view: None,
                    capture: None,
                    blocker: Some("unconfirmed_request".into()),
                }],
            },
        )
        .await
        .unwrap();
        let operation = repo.get_joint_operation(a.clone()).await.unwrap();
        assert_eq!(operation.operation.native[0].0, *capture_step);
        let outcome = operation.operation.native[0].1.as_ref().unwrap();
        assert_eq!(outcome.query_attempts, attempt);
        assert_eq!(outcome.observations.len(), attempt as usize);
        assert_eq!(outcome.resources.len(), 1);
        let k = repo
            .get_joint_binding(a.binding.clone())
            .await
            .unwrap()
            .unwrap()
            .candidate
            .unwrap();
        assert_eq!(k.blocker.as_deref(), Some("unconfirmed_request"));
        assert_eq!(k.source_proof_checkpoint_id.as_deref(), Some("proof"));
        assert_eq!(k.owner_intent_id.as_deref(), Some(a.intent_id.as_str()));
        assert_eq!(
            repo.conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM joint_fences WHERE holder=?1",
                    [&a.intent_id],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
            2
        );
        assert!(repo
            .claim_joint_native_send(a.clone(), capture_step.step.clone())
            .await
            .unwrap()
            .is_none());
    }
    record_step(
        &repo,
        &a,
        capture_step,
        json!({"kind":"created","checkpointId":"proof"}),
        Some(capture(capture_step, "proof")),
        None,
    )
    .await;
    let fork = native_step(1, "fork", "thinkthread.fork", "root-binding-source");
    repo.append_joint_native_step(a.clone(), fork.clone())
        .await
        .unwrap();
    let before = rows(&repo);
    assert!(repo
        .claim_joint_native_send(a.clone(), fork.step.clone())
        .await
        .unwrap_err()
        .to_string()
        .contains("candidate resource count exceeded"));
    assert_eq!(before, rows(&repo));
    repo.record_joint_native_result(
        a.clone(),
        fork.step.clone(),
        fork.operation_id.clone(),
        fork.digest.clone(),
        JointNativeOutcome {
            query_attempts: 0,
            observations: vec![],
            state: NativeOperationState::NotSent,
            resources: vec![],
            payload: json!({"delivery":"not_sent"}),
        },
    )
    .await
    .unwrap();
    repo.begin_joint_compensation(a.clone()).await.unwrap();
    let mut remove = native_step(2, "compensate_remove", "checkpoint.remove", "proof");
    remove.compensation = true;
    remove.effect = NativeEffect::Remove;
    remove.journal.as_mut().unwrap().target.kind = "checkpoint".into();
    repo.append_joint_native_step(a.clone(), remove.clone())
        .await
        .unwrap();
    assert_eq!(
        repo.claim_joint_native_send(a.clone(), remove.step.clone())
            .await
            .unwrap(),
        Some(remove.clone())
    );
    assert_eq!(repo.conn.lock().unwrap().query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND state!='released'",[&a.intent_id],|r|r.get::<_,u32>(0)).unwrap(),6);
    record_step(
        &repo,
        &a,
        &remove,
        json!({"kind":"removed","checkpointId":"proof"}),
        None,
        None,
    )
    .await;
    assert_eq!(
        repo.conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM joint_fences WHERE holder=?1",
                [&a.intent_id],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        2
    );
    repo.finish_joint_compensation(a.clone()).await.unwrap();
    assert_eq!(repo.conn.lock().unwrap().query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND state!='released'",[&a.intent_id],|r|r.get::<_,u32>(0)).unwrap(),0);
    assert_eq!(
        repo.conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM joint_fences WHERE holder=?1",
                [&a.intent_id],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        0
    );
    eprintln!("over-limit recovery: query evidence and partial persisted, new primary refused, original claim not resent, compensation completed before owner/fence release");
}
