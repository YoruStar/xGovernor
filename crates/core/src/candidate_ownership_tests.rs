use super::*;

fn ownership_snapshot(r: &SqliteSessionRepository) -> Vec<Vec<Vec<String>>> {
    let db = r.conn.lock().unwrap();
    [
        "joint_objects",
        "joint_native_lineage",
        "joint_resource_allocations",
        "joint_candidate_allocation_claims",
        "joint_reservations",
        "joint_native_steps",
        "joint_candidate_steps",
        "joint_recovery_blockers",
        "joint_fences",
        "joint_refs",
        "joint_sessions",
        "joint_checkpoints",
    ]
    .into_iter()
    .map(|table| {
        let mut statement = db
            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
            .unwrap();
        let n = statement.column_count();
        statement
            .query_map([], |row| {
                (0..n)
                    .map(|i| {
                        row.get::<_, rusqlite::types::Value>(i)
                            .map(|v| format!("{v:?}"))
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    })
    .collect()
}

fn identity_conflict(error: SessionDomainError) {
    assert!(
        matches!(error, SessionDomainError::Conflict { ref message } if message.starts_with("NativeIdentityConflict:")),
        "{error:?}"
    );
}

async fn submit(
    r: &SqliteSessionRepository,
    a: &CandidateAdmission,
    step: &JointNativeIntent,
    result: &JointNativeOutcome,
) -> std::result::Result<(), SessionDomainError> {
    r.record_joint_native_result(
        a.joint.clone(),
        step.step.clone(),
        step.operation_id.clone(),
        step.digest.clone(),
        result.clone(),
    )
    .await
}

async fn fork_pending(
    r: &SqliteSessionRepository,
    index: u32,
) -> (CandidateAdmission, JointNativeIntent) {
    let mut req = request();
    req.allocations
        .iter_mut()
        .find(|a| a.kind == "replica")
        .unwrap()
        .units = 2;
    let a = bootstrap_request(r, req).await;
    let fork = native(
        index,
        "next-fork",
        "thinkthread.fork",
        json!({"sourceThinkthreadId":"native-root","parentThinkthreadId":"native-root","fs":"private"}),
        NativeEffect::Create,
    );
    append_step(r, &a, fork.clone(), "live", Some("root"), 50).await;
    assert_eq!(
        r.claim_joint_native_send(a.joint.clone(), fork.step.clone())
            .await
            .unwrap(),
        Some(fork.clone())
    );
    (a, fork)
}

fn seed_owner(r: &SqliteSessionRepository, kind: &str, cross_root: bool, absent: bool) {
    let db = r.conn.lock().unwrap();
    let root = if cross_root {
        "root-binding:foreign-root"
    } else {
        "root-binding:root"
    };
    db.execute("INSERT INTO joint_bindings SELECT 'old-owner',owner_kind,revision,runtime_kind,tenant_key,?1,1,'active',creation_intent,NULL FROM joint_bindings WHERE id='live'",[root]).unwrap();
    if cross_root {
        db.execute("INSERT INTO joint_bindings SELECT 'foreign-root',owner_kind,revision,runtime_kind,tenant_key,?1,1,'active',creation_intent,NULL FROM joint_bindings WHERE id='root'",[root]).unwrap();
        db.execute("INSERT INTO joint_root_state VALUES('foreign-root','deployment','foreign-native-root',1,'running',NULL)",[]).unwrap();
    }
    db.execute(
        "INSERT INTO joint_binding_roles VALUES('old-owner',1,'live',?1)",
        [if cross_root { "foreign-root" } else { "root" }],
    )
    .unwrap();
    db.execute(
        "INSERT INTO joint_objects VALUES('old-owner',1,?1,?2,'collision-id',?3)",
        params![root, kind, absent],
    )
    .unwrap();
    db.execute("INSERT INTO joint_native_lineage VALUES(?1,?2,'collision-id','old-owner',1,'old-native-parent',NULL,NULL,NULL)",params![root,kind]).unwrap();
    let key = encode(&(root, 1, kind, "collision-id")).unwrap();
    db.execute("INSERT INTO joint_resource_allocations VALUES('old-allocation','opening',NULL,'replica','ordinary',3,'old-owner',?1,?2,?3)",params![key,if absent {"released"}else{"committed"},absent.then_some("old-release-proof")]).unwrap();
    if !absent {
        db.execute("UPDATE joint_reservations SET units=units+3 WHERE intent_id='opening' AND kind='replica'",[]).unwrap();
    }
}

async fn assert_quarantined(
    r: &SqliteSessionRepository,
    a: &CandidateAdmission,
    step: &JointNativeIntent,
    result: &JointNativeOutcome,
    tombstone: bool,
    charged_before: u64,
) {
    identity_conflict(submit(r, a, step, result).await.unwrap_err());
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_objects WHERE binding_id='live' AND native_id IN ('collision-id','fresh-result')"),0);
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_native_lineage WHERE owner_binding_id='live' AND native_id IN ('collision-id','fresh-result')"),0);
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_resource_allocations WHERE owner_binding_id='live' AND object_key LIKE '%collision-id%'"),0);
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_resource_allocations WHERE owner_binding_id='live' AND object_key LIKE '%fresh-result%'"),0);
    assert_eq!(
        scalar(
            r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        charged_before + if tombstone { 3 } else { 0 }
    );
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_objects o JOIN joint_native_lineage l USING(root_id,kind,native_id) WHERE o.binding_id!=l.owner_binding_id OR o.generation!=l.owner_binding_generation"),0);
    assert_eq!(
        scalar(
            r,
            "SELECT absent FROM joint_objects WHERE binding_id='old-owner'"
        ),
        0
    );
    assert_eq!(scalar(r,"SELECT count(*) FROM joint_native_steps WHERE step='next-fork' AND json_extract(outcome_json,'$.state')='unknown'"),1);
    assert!(
        scalar(
            r,
            "SELECT count(*) FROM joint_recovery_blockers WHERE status='open'"
        ) > 0
    );
    if tombstone {
        assert_eq!(scalar(r,"SELECT count(*) FROM joint_resource_allocations WHERE allocation_id='old-allocation' AND state='cleanup_pending' AND release_evidence_id IS NULL"),1);
        assert_eq!(
            scalar(
                r,
                "SELECT units FROM joint_reservations WHERE intent_id='opening' AND kind='replica'"
            ),
            5
        );
        assert_eq!(scalar(r,"SELECT count(*) FROM joint_recovery_blockers WHERE reason LIKE '%old-release-proof%'"),2);
    }
    let before = ownership_snapshot(r);
    identity_conflict(
        r.claim_joint_native_send(a.joint.clone(), step.step.clone())
            .await
            .unwrap_err(),
    );
    identity_conflict(
        r.begin_joint_compensation(a.joint.clone())
            .await
            .unwrap_err(),
    );
    identity_conflict(
        r.finish_joint_compensation(a.joint.clone())
            .await
            .unwrap_err(),
    );
    identity_conflict(
        r.publish_joint_session(a.joint.clone(), record())
            .await
            .unwrap_err(),
    );
    let checkpoint = JointCheckpointRecord {
        checkpoint_id: "conflict-public-checkpoint".into(),
        binding: a.joint.binding.clone(),
        tenant_id: None,
        owner_ref: "admin".into(),
        runtime_kind: "candidate-fixture".into(),
        source_runtime_id: "public-session".into(),
        created_by: Some("admin".into()),
        created_at_ms: 1,
        workspace: record().workspace,
        isolation: record().isolation,
        capabilities: record().capabilities,
    };
    identity_conflict(
        r.publish_joint_checkpoint(a.joint.clone(), checkpoint)
            .await
            .unwrap_err(),
    );
    let remove = native(
        5000,
        "collision-remove",
        "thinkthread.remove",
        json!({"thinkthreadIds":["collision-id"]}),
        NativeEffect::Mutate,
    );
    let before_count = scalar(r, "SELECT count(*) FROM joint_native_steps");
    identity_conflict(
        r.append_candidate_native_step(
            a.joint.clone(),
            CandidateNativeStep {
                native: remove,
                attempt_id: Some(a.active_attempt_id.clone()),
                sequence: 80,
                target_binding: binding("live"),
                source_binding: None,
            },
        )
        .await
        .unwrap_err(),
    );
    assert_eq!(
        scalar(r, "SELECT count(*) FROM joint_native_steps"),
        before_count
    );
    assert_eq!(scalar(r, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(scalar(r, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(scalar(r, "SELECT count(*) FROM joint_refs"), 0);
    assert_eq!(
        scalar(
            r,
            "SELECT count(*) FROM joint_fences WHERE holder='opening' AND kind='root'"
        ),
        1
    );
    assert_eq!(ownership_snapshot(r), before);
}

#[tokio::test]
async fn candidate_identity_conflicts_preserve_owners_and_pending_capacity_after_reopen() {
    for kind in ["child", "branch"] {
        for cross_root in [false, true] {
            for partial in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("db");
                let r = repo(&path);
                let (a, step) = fork_pending(&r, 4500).await;
                seed_owner(&r, kind, cross_root, false);
                let original = ownership_snapshot(&r);
                let charged = scalar(
                    &r,
                    "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
                );
                let result = JointNativeOutcome {
                    state: if partial {
                        NativeOperationState::Failed
                    } else {
                        NativeOperationState::Completed
                    },
                    resources: vec![
                        object(
                            if kind == "child" { "branch" } else { "child" },
                            "fresh-result",
                        ),
                        object(kind, "collision-id"),
                    ],
                    payload: json!({"partial":partial}),
                };
                assert_quarantined(&r, &a, &step, &result, false, charged).await;
                let after = ownership_snapshot(&r);
                // The old owner, all allocations, reservations and the original claim are unchanged.
                for i in [0, 1, 2, 3, 4, 5, 6] {
                    assert_eq!(original[i], after[i]);
                }
                drop(r);
                let r = repo(&path);
                assert_eq!(ownership_snapshot(&r), after);
                assert_quarantined(&r, &a, &step, &result, false, charged).await;
                assert_eq!(ownership_snapshot(&r), after);
            }
        }
    }
}

#[tokio::test]
async fn candidate_tombstone_results_restore_charges_and_block_publication_after_reopen() {
    for kind in ["child", "branch"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let r = repo(&path);
        let (a, step) = fork_pending(&r, 4600).await;
        seed_owner(&r, kind, false, true);
        let charged = scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
        );
        let result = JointNativeOutcome {
            state: NativeOperationState::Completed,
            resources: vec![object(kind, "collision-id")],
            payload: json!({}),
        };
        assert_quarantined(&r, &a, &step, &result, true, charged).await;
        let after = ownership_snapshot(&r);
        drop(r);
        let r = repo(&path);
        assert_eq!(ownership_snapshot(&r), after);
        assert_quarantined(&r, &a, &step, &result, true, charged).await;
        assert_eq!(ownership_snapshot(&r), after);
    }
}

#[tokio::test]
async fn candidate_original_creation_results_replay_without_ownership_or_capacity_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    let capture = native(
        4700,
        "capture-replay",
        "checkpoint.create",
        json!({"runtimeThinkthreadId":"native-root","thinkthreadId":"native-child","label":null}),
        NativeEffect::Create,
    );
    append_step(&r, &a, capture.clone(), "live", Some("live"), 40).await;
    complete(
        &r,
        &a,
        &capture,
        vec![object("checkpoint", "replay-checkpoint")],
        json!({"request":{"requestId":"replay-request"}}),
    )
    .await;
    let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
    let creates: Vec<_> = pending
        .steps
        .into_iter()
        .filter(|(s, _)| s.native.effect == NativeEffect::Create)
        .collect();
    assert_eq!(creates.len(), 3);
    let before = ownership_snapshot(&r);
    for reopen in [false, true] {
        let r = repo(&path);
        for (step, outcome) in &creates {
            submit(&r, &a, &step.native, outcome.as_ref().unwrap())
                .await
                .unwrap();
            assert_eq!(
                r.claim_joint_native_send(a.joint.clone(), step.native.step.clone())
                    .await
                    .unwrap(),
                None
            );
        }
        assert_eq!(ownership_snapshot(&r), before, "reopen={reopen}");
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_objects"), 4);
        assert_eq!(scalar(&r, "SELECT count(*) FROM joint_native_lineage"), 4);
        assert_eq!(
            scalar(&r, "SELECT count(*) FROM joint_candidate_allocation_claims"),
            3
        );
    }
}

#[tokio::test]
async fn candidate_concurrent_identity_results_have_one_owner_and_one_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let x = request();
    let a = r.prepare_candidate_operation(x.clone()).await.unwrap();
    let mut y = x.clone();
    y.context.intent_id = "other-open".into();
    y.context.target_runtime_id = Some("other-session".into());
    y.binding = binding("other-live");
    y.root_binding = binding("other-root");
    let mut other_record = record();
    other_record.runtime_id = "other-session".into();
    other_record.execution_backing = SessionExecutionBacking::JointV1 {
        binding: binding("other-live"),
    };
    y.publication_input = Some(other_record);
    y.native = native(
        4800,
        "create",
        "thinkthread.create",
        x.native.params.clone(),
        NativeEffect::Create,
    );
    for allocation in &mut y.allocations {
        allocation.allocation_id = format!("other:{}", allocation.kind);
        allocation.owner_binding_id = if allocation.owner_binding_id == "root" {
            "other-root"
        } else {
            "other-live"
        }
        .into();
    }
    let b = r.prepare_candidate_operation(y.clone()).await.unwrap();
    for (admission, step) in [(&a, &x.native), (&b, &y.native)] {
        assert!(r
            .claim_joint_native_send(admission.joint.clone(), step.step.clone())
            .await
            .unwrap()
            .is_some());
    }
    let before = scalar(
        &r,
        "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
    );
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for (a, step) in [(a.clone(), x.native.clone()), (b.clone(), y.native.clone())] {
        let r = repo(&path);
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            submit(
                &r,
                &a,
                &step,
                &JointNativeOutcome {
                    state: NativeOperationState::Completed,
                    resources: vec![object("root", "contended-root")],
                    payload: json!({}),
                },
            )
            .await
        }));
    }
    let mut successes = 0;
    for handle in handles {
        match handle.await.unwrap() {
            Ok(()) => successes += 1,
            Err(error) => identity_conflict(error),
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_objects WHERE native_id='contended-root' AND absent=0"
        ),
        1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_native_lineage WHERE native_id='contended-root'"
        ),
        1
    );
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_resource_allocations WHERE object_key LIKE '%contended-root%'"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        before
    );
    let after = ownership_snapshot(&r);
    drop(r);
    let r = repo(&path);
    assert_eq!(ownership_snapshot(&r), after);
}

#[tokio::test]
async fn candidate_late_original_branch_result_invalidates_shared_backing_release() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let r = repo(&path);
    let a = bootstrap(&r).await;
    let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
    let (fork, outcome) = pending
        .steps
        .into_iter()
        .find(|(s, _)| s.native.method == "thinkthread.fork")
        .unwrap();
    {
        let db = r.conn.lock().unwrap();
        db.execute(
            "UPDATE joint_objects SET absent=1 WHERE binding_id='live' AND kind='branch'",
            [],
        )
        .unwrap();
        db.execute("UPDATE joint_resource_allocations SET state='released',release_evidence_id='shared-backing-release' WHERE kind='replica'",[]).unwrap();
        db.execute(
            "UPDATE joint_reservations SET state='released' WHERE kind='replica'",
            [],
        )
        .unwrap();
    }
    let result = outcome.unwrap();
    let charged = scalar(
        &r,
        "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
    );
    identity_conflict(submit(&r, &a, &fork.native, &result).await.unwrap_err());
    assert_eq!(
        scalar(
            &r,
            "SELECT count(*) FROM joint_objects WHERE binding_id='live' AND absent=0"
        ),
        2
    );
    assert_eq!(scalar(&r,"SELECT count(*) FROM joint_resource_allocations WHERE kind='replica' AND state='cleanup_pending' AND release_evidence_id IS NULL"),1);
    assert_eq!(
        scalar(
            &r,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"
        ),
        charged + 1
    );
    assert_eq!(
        scalar(
            &r,
            "SELECT units FROM joint_reservations WHERE kind='replica' AND state='reserved'"
        ),
        1
    );
    let before = ownership_snapshot(&r);
    drop(r);
    let r = repo(&path);
    assert_eq!(ownership_snapshot(&r), before);
    identity_conflict(
        r.publish_joint_session(a.joint.clone(), record())
            .await
            .unwrap_err(),
    );
    identity_conflict(submit(&r, &a, &fork.native, &result).await.unwrap_err());
    assert_eq!(ownership_snapshot(&r), before);
}
