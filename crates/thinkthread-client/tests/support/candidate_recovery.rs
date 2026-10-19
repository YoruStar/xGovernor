use super::*;

fn controlled() -> Fixture {
    let mut f = Fixture::new("candidate-ok");
    f.config.base_environment.insert(
        "XG_TEST_REPLY_OVERRIDES".into(),
        f.root
            .path()
            .join("faults.json")
            .to_string_lossy()
            .into_owned(),
    );
    f.config.base_environment.insert(
        "XG_TEST_CANDIDATE_STATE".into(),
        f.root
            .path()
            .join("candidate-state.json")
            .to_string_lossy()
            .into_owned(),
    );
    f.config.base_environment.insert(
        "XG_TEST_CANDIDATE_MESSAGES".into(),
        f.root
            .path()
            .join("messages.json")
            .to_string_lossy()
            .into_owned(),
    );
    f
}
fn fault(f: &Fixture, v: Value) {
    std::fs::write(
        f.root.path().join("faults.json"),
        serde_json::to_vec(&v).unwrap(),
    )
    .unwrap();
}
fn change(path: &[&str], value: Value) -> Value {
    json!({"path":path,"value":value})
}
fn query_fault(patches: Vec<Value>) -> Value {
    json!({"operation.get":{"patch":patches}})
}
fn db(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open(f.root.path().join("db")).unwrap()
}
fn count(f: &Fixture, sql: &str) -> u64 {
    db(f).query_row(sql, [], |r| r.get(0)).unwrap()
}
fn reopened(f: &Fixture) -> Arc<SqliteSessionRepository> {
    Arc::new(
        SqliteSessionRepository::open(&f.root.path().join("db"))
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
    )
}
fn mutation_trace(f: &Fixture) -> Vec<Value> {
    f.trace()
        .into_iter()
        .filter(|r| {
            matches!(
                r["method"].as_str(),
                Some(
                    "thinkthread.create"
                        | "thinkthread.start"
                        | "thinkthread.fork"
                        | "thinkthread.stop"
                        | "thinkthread.remove"
                        | "checkpoint.create"
                        | "checkpoint.remove"
                )
            )
        })
        .collect()
}
fn held(f: &Fixture) -> (u64, u64, u64, u64) {
    (
        count(
            f,
            "SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'",
        ),
        count(
            f,
            "SELECT sum(units) FROM joint_reservations WHERE state!='released'",
        ),
        count(
            f,
            "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL",
        ),
        count(f, "SELECT count(*) FROM joint_candidate_allocation_claims"),
    )
}
async fn denied(
    f: &Fixture,
    r: &Arc<SqliteSessionRepository>,
    a: &CandidateAdmission,
    name: &str,
    before: (u64, u64, u64, u64),
) {
    let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
    let (_, outcome) = pending
        .steps
        .iter()
        .find(|(s, _)| s.native.step == name)
        .unwrap();
    assert_ne!(
        outcome.as_ref().unwrap().state,
        NativeOperationState::NotSent
    );
    assert!(
        count(
            f,
            "SELECT count(*) FROM joint_recovery_blockers WHERE status='open'"
        ) > 0
    );
    assert_eq!(held(f), before);
    assert_eq!(count(f, "SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(count(f, "SELECT count(*) FROM joint_checkpoints"), 0);
    assert_eq!(count(f, "SELECT count(*) FROM joint_refs"), 0);
    assert!(r
        .publish_joint_session(a.joint.clone(), record())
        .await
        .is_err());
    assert!(r
        .select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .is_err());
    assert!(r.begin_joint_compensation(a.joint.clone()).await.is_err());
    assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
    assert!(r
        .begin_candidate_attempt(
            a.joint.clone(),
            CandidateAttemptStart {
                attempt_id: "replacement".into(),
                prerequisite_repair: false,
                result_scope: "final".into(),
                source_replica_id: None,
                source_replica_generation: None
            }
        )
        .await
        .is_err());
    assert_eq!(held(f), before);
    assert_eq!(count(f, "SELECT count(*) FROM joint_candidate_attempts"), 1);
    assert_eq!(
        r.claim_joint_native_send(a.joint.clone(), name.into())
            .await
            .unwrap(),
        None
    );
}
async fn live(f: &Fixture, c: &sdk::ThinkThreadClient) -> CandidateAdmission {
    let a = opening(f, c).await;
    CandidateManagementOperation::new(c, f.repo.clone())
        .execute(a.joint.clone(), "fork")
        .await
        .unwrap();
    step(
        f,
        c,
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
    CandidateManagementOperation::new(c, f.repo.clone())
        .execute(a.joint.clone(), "child-start")
        .await
        .unwrap();
    observed(
        f,
        c,
        &a,
        "live",
        "fixture-private-child",
        "child-start",
        Some("fixture-private-branch"),
    )
    .await;
    a
}
async fn capture(f: &Fixture, c: &sdk::ThinkThreadClient) -> CandidateAdmission {
    let a = live(f, c).await;
    step(f,c,&a,"capture","checkpoint.create",json!({"runtimeThinkthreadId":"fixture-owned-root","thinkthreadId":"fixture-private-child"}),NativeEffect::Create,"live",Some("live"),4).await;
    assert_eq!(
        CandidateManagementOperation::new(c, f.repo.clone())
            .execute(a.joint.clone(), "capture")
            .await
            .unwrap()
            .state,
        NativeOperationState::Accepted
    );
    a
}

#[tokio::test]
async fn candidate_parameter_fingerprint_and_original_uuid_survive_changed_parameter_replays() {
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = opening(&f, &c).await;
    let original = f
        .repo
        .get_candidate_operation(a.joint.clone())
        .await
        .unwrap();
    let step = original
        .steps
        .iter()
        .find(|(s, _)| s.native.step == "fork")
        .unwrap()
        .0
        .clone();
    let sql="SELECT body,request_digest,(SELECT intent_json FROM joint_native_steps n WHERE n.intent_id=c.intent_id AND n.step=c.step) FROM joint_candidate_steps c WHERE step='fork'";
    let before: (String, String, String) = db(&f)
        .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert!(before.1.starts_with("sha256:"));
    assert_eq!(before.1.len(), 71);
    assert_ne!(before.1, step.native.digest);
    let trace = mutation_trace(&f);
    c.close().await.unwrap();
    for (key, value) in [
        ("sourceThinkthreadId", json!("foreign-source")),
        ("parentThinkthreadId", json!("foreign-parent")),
        ("fs", json!("shared")),
    ] {
        let r = reopened(&f);
        let mut changed = step.clone();
        changed.native.params[key] = value;
        assert!(r
            .append_candidate_native_step(a.joint.clone(), changed)
            .await
            .is_err());
        assert_eq!(
            db(&f)
                .query_row(sql, [], |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?
                )))
                .unwrap(),
            before
        );
        assert_eq!(
            r.get_candidate_operation(a.joint.clone())
                .await
                .unwrap()
                .steps
                .iter()
                .find(|(s, _)| s.native.step == "fork")
                .unwrap()
                .0
                .native,
            step.native
        );
        assert_eq!(mutation_trace(&f), trace);
    }
}

#[tokio::test]
async fn candidate_handle_and_query_mismatches_preserve_partial_identity_after_reopen() {
    let cases = vec![
        change(
            &["operation", "operationId"],
            json!("00000000-0000-4000-8000-999999999999"),
        ),
        change(&["operation", "scope"], json!("configuration")),
        change(&["operation", "operationDigest"], json!("0".repeat(64))),
        change(&["method"], json!("thinkthread.remove")),
        change(&["result", "sourceThinkthreadId"], json!("foreign-source")),
        change(&["result", "parentThinkthreadId"], json!("foreign-root")),
    ];
    for patch in cases {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = opening(&f, &c).await;
        fault(&f, json!({"thinkthread.fork":{"drop":true}}));
        assert!(CandidateManagementOperation::new(&c, f.repo.clone())
            .execute(a.joint.clone(), "fork")
            .await
            .is_err());
        c.close().await.unwrap();
        let c = f.config.connect().await.unwrap();
        fault(
            &f,
            query_fault(vec![
                change(&["state"], json!("running")),
                change(&["result"], json!({"fsBranchId":"fixture-private-branch"})),
            ]),
        );
        let part = CandidateManagementOperation::new(&c, reopened(&f))
            .execute(a.joint.clone(), "fork")
            .await
            .unwrap();
        assert_eq!(part.resources.len(), 1);
        assert_eq!(part.resources[0].kind, "branch");
        let before = held(&f);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        for _ in 0..2 {
            fault(&f, query_fault(vec![patch.clone()]));
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            assert!(CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "fork")
                .await
                .is_err());
            let p = r.get_candidate_operation(a.joint.clone()).await.unwrap();
            let (s, o) = p
                .steps
                .iter()
                .find(|(s, _)| s.native.step == "fork")
                .unwrap();
            assert_eq!(o.as_ref().unwrap().resources, part.resources);
            assert_eq!(count(&f,"SELECT count(*) FROM joint_objects WHERE binding_id='live' AND kind='branch' AND absent=0"),1);
            assert!(f
                .trace()
                .iter()
                .filter(|v| v["method"] == "operation.get")
                .all(|v| v["params"]["operationId"] == s.native.operation_id));
            denied(&f, &r, &a, "fork", before).await;
            assert_eq!(mutation_trace(&f), trace);
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_mutation_handle_mismatches_never_turn_delivery_into_unsent() {
    for field in ["operationId", "operationDigest", "scope"] {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = opening(&f, &c).await;
        let value = match field {
            "scope" => json!("configuration"),
            "operationDigest" => json!("0".repeat(64)),
            _ => json!("00000000-0000-4000-8000-111111111111"),
        };
        let p = change(&["operation", field], value);
        fault(
            &f,
            json!({"thinkthread.fork":{"patch":[p.clone()]},"operation.get":{"patch":[p]}}),
        );
        let before = held(&f);
        assert!(CandidateManagementOperation::new(&c, f.repo.clone())
            .execute(a.joint.clone(), "fork")
            .await
            .is_err());
        let charged = held(&f);
        assert_eq!(charged.0, before.0);
        assert_eq!(charged.1, before.1);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        let c = f.config.connect().await.unwrap();
        let r = reopened(&f);
        assert!(CandidateManagementOperation::new(&c, r.clone())
            .execute(a.joint.clone(), "fork")
            .await
            .is_err());
        denied(&f, &r, &a, "fork", charged).await;
        assert_eq!(
            count(
                &f,
                "SELECT count(*) FROM joint_objects WHERE binding_id='live'"
            ),
            0
        );
        assert_eq!(mutation_trace(&f), trace);
        c.close().await.unwrap();
    }
}

#[tokio::test]
async fn candidate_checkpoint_request_fields_are_checked_without_replacing_the_request_link() {
    let cases = vec![
        change(&["request", "requestId"], json!("foreign-request")),
        change(&["request", "kind"], json!("remove")),
        change(&["request", "state"], json!("accepted")),
        change(&["request", "phase"], json!("prepared")),
        change(
            &["request", "result"],
            json!({"kind":"removed","checkpointId":"fixture-checkpoint"}),
        ),
        change(
            &["request", "result"],
            json!({"kind":"created","checkpointId":"foreign-checkpoint"}),
        ),
    ];
    for patch in cases {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = capture(&f, &c).await;
        let before = held(&f);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        for _ in 0..2 {
            fault(
                &f,
                json!({"checkpoint.request.get":{"patch":[patch.clone()]}}),
            );
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            assert!(CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "capture")
                .await
                .is_err());
            assert_eq!(
                db(&f)
                    .query_row(
                        "SELECT capture_request_id FROM joint_candidate_steps WHERE step='capture'",
                        [],
                        |r| r.get::<_, String>(0)
                    )
                    .unwrap(),
                "fixture-request"
            );
            assert_eq!(
                count(
                    &f,
                    "SELECT count(*) FROM joint_objects WHERE kind='checkpoint'"
                ),
                0
            );
            denied(&f, &r, &a, "capture", before).await;
            assert_eq!(mutation_trace(&f), trace);
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_capture_metadata_mismatches_remain_pending_instead_of_owning_an_unverified_checkpoint(
) {
    let cases = vec![
        change(&["id"], json!("foreign-checkpoint")),
        change(&["sourceThinkthreadId"], json!("foreign-child")),
        change(&["createdByRequestId"], json!("foreign-request")),
        change(&["sourceContentRevision"], json!("42")),
        change(&["sourceContentRevision"], json!("0")),
        change(&["boundary"], json!("unverified")),
        change(&["sourceFsKind"], json!("direct")),
        change(&["fsSnapshotId"], json!("")),
    ];
    for patch in cases {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = capture(&f, &c).await;
        let before = held(&f);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        for _ in 0..2 {
            fault(&f, json!({"checkpoint.get":{"patch":[patch.clone()]}}));
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            assert!(CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "capture")
                .await
                .is_err());
            assert_eq!(
                count(
                    &f,
                    "SELECT count(*) FROM joint_objects WHERE kind='checkpoint'"
                ),
                0
            );
            assert_eq!(
                count(
                    &f,
                    "SELECT count(*) FROM joint_native_lineage WHERE kind='checkpoint'"
                ),
                0
            );
            assert_eq!(count(&f,"SELECT count(*) FROM joint_resource_allocations WHERE kind='checkpoint' AND object_key IS NOT NULL"),0);
            assert_eq!(count(&f,"SELECT count(*) FROM joint_native_steps WHERE step='capture' AND json_extract(outcome_json,'$.payload.pending_checkpoint.owner_binding_id')='live' AND json_extract(outcome_json,'$.payload.pending_checkpoint.id')='fixture-checkpoint'"),1);
            denied(&f, &r, &a, "capture", before).await;
            assert_eq!(mutation_trace(&f), trace);
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_failed_capture_keeps_its_committed_effect_before_and_after_metadata_reopens() {
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = capture(&f, &c).await;
    let before = held(&f);
    let trace = mutation_trace(&f);
    c.close().await.unwrap();
    let failed = change(&["request", "state"], json!("failed"));
    fault(
        &f,
        json!({"checkpoint.request.get":{"patch":[failed.clone()]},"checkpoint.get":{"drop":true}}),
    );
    let c = f.config.connect().await.unwrap();
    let r = reopened(&f);
    assert!(CandidateManagementOperation::new(&c, r.clone())
        .execute(a.joint.clone(), "capture")
        .await
        .is_err());
    let p = r.get_candidate_operation(a.joint.clone()).await.unwrap();
    let (_, o) = p
        .steps
        .iter()
        .find(|(s, _)| s.native.step == "capture")
        .unwrap();
    assert_eq!(o.as_ref().unwrap().payload["request"]["state"], "failed");
    assert_eq!(
        o.as_ref().unwrap().payload["pending_checkpoint"],
        json!({"id":"fixture-checkpoint","owner_binding_id":"live"})
    );
    denied(&f, &r, &a, "capture", before).await;
    drop(r);
    c.close().await.unwrap();
    fault(&f, json!({"checkpoint.request.get":{"patch":[failed]}}));
    let c = f.config.connect().await.unwrap();
    let r = reopened(&f);
    let completed = CandidateManagementOperation::new(&c, r.clone())
        .execute(a.joint.clone(), "capture")
        .await
        .unwrap();
    assert_eq!(completed.state, NativeOperationState::Failed);
    assert_eq!(
        completed.resources,
        vec![JointNativeObject {
            kind: "checkpoint".into(),
            id: "fixture-checkpoint".into()
        }]
    );
    assert_eq!(count(&f,"SELECT count(*) FROM joint_objects WHERE binding_id='live' AND kind='checkpoint' AND native_id='fixture-checkpoint' AND absent=0"),1);
    assert_eq!(count(&f,"SELECT count(*) FROM joint_native_lineage WHERE owner_binding_id='live' AND kind='checkpoint'"),1);
    assert_eq!(count(&f,"SELECT count(*) FROM joint_resource_allocations WHERE owner_binding_id='live' AND kind='checkpoint' AND json_extract(object_key,'$[3]')='fixture-checkpoint' AND state='reserved'"),1);
    denied(&f, &r, &a, "capture", before).await;
    drop(r);
    c.close().await.unwrap();
    let c = f.config.connect().await.unwrap();
    let r = reopened(&f);
    assert_eq!(
        CandidateManagementOperation::new(&c, r.clone())
            .execute(a.joint.clone(), "capture")
            .await
            .unwrap(),
        completed
    );
    denied(&f, &r, &a, "capture", before).await;
    assert_eq!(mutation_trace(&f), trace);
    c.close().await.unwrap();
}

#[tokio::test]
async fn candidate_missing_creation_identities_never_become_free_completed_compensation() {
    for method in [
        "thinkthread.create",
        "thinkthread.fork",
        "checkpoint.create",
    ] {
        for terminal in [false, true] {
            let f = controlled();
            let c = f.config.connect().await.unwrap();
            let (a, name) = if method == "thinkthread.create" {
                (
                    f.repo
                        .prepare_candidate_operation(open_request(&f, &c))
                        .await
                        .unwrap(),
                    "create",
                )
            } else if method == "thinkthread.fork" {
                (opening(&f, &c).await, "fork")
            } else {
                let a = live(&f, &c).await;
                step(&f,&c,&a,"capture",method,json!({"runtimeThinkthreadId":"fixture-owned-root","thinkthreadId":"fixture-private-child"}),NativeEffect::Create,"live",Some("live"),4).await;
                (a, "capture")
            };
            let mut drops = serde_json::Map::new();
            drops.insert(method.into(), json!({"drop":true}));
            fault(&f, Value::Object(drops));
            assert!(CandidateManagementOperation::new(&c, f.repo.clone())
                .execute(a.joint.clone(), name)
                .await
                .is_err());
            let before = held(&f);
            let trace = mutation_trace(&f);
            c.close().await.unwrap();
            let payload = if method == "checkpoint.create" {
                json!({"request":{"requestId":"fixture-request","kind":"create","state":if terminal {"failed"}else{"running"},"phase":"capturing","result":null,"resolvedIfContentRevision":null,"continuation":"none","continuationMessageId":null,"executionResume":null,"executionStart":null,"targetStateAtFinish":null,"error":null,"acceptedAt":"1","finishedAt":null,"expiresAt":null}})
            } else {
                json!({})
            };
            let query_patches = vec![
                change(
                    &["state"],
                    json!(if terminal { "failed" } else { "running" }),
                ),
                change(&["result"], payload),
            ];
            fault(
                &f,
                json!({"operation.get":{"patch":query_patches},"checkpoint.request.get":{"patch":[change(&["request","state"],json!(if terminal {"failed"}else{"running"})),change(&["request","phase"],json!("capturing")),change(&["request","result"],Value::Null)]}}),
            );
            for _ in 0..2 {
                let c = f.config.connect().await.unwrap();
                let r = reopened(&f);
                let _ = CandidateManagementOperation::new(&c, r.clone())
                    .execute(a.joint.clone(), name)
                    .await;
                denied(&f, &r, &a, name, before).await;
                assert_eq!(mutation_trace(&f), trace);
                assert_eq!(
                    count(
                        &f,
                        "SELECT count(*) FROM joint_objects WHERE kind='checkpoint'"
                    ),
                    0
                );
                c.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn candidate_historical_checkpoint_ready_cannot_override_current_stopped_or_recovery_state() {
    for needs_recovery in [false, true] {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = capture(&f, &c).await;
        let before = held(&f);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        fault(
            &f,
            json!({"checkpoint.request.get":{"patch":[change(&["request","targetStateAtFinish"],json!("ready"))]},"thinkthread.get":{"patch":[change(&["state"],json!(if needs_recovery {"running"}else{"stopped"})),change(&["needsRecovery"],json!(needs_recovery))]}}),
        );
        for _ in 0..2 {
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            assert!(CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "capture")
                .await
                .is_err());
            denied(&f, &r, &a, "capture", before).await;
            assert_eq!(mutation_trace(&f), trace);
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_partial_batch_failures_keep_owners_and_never_authorize_remove() {
    let valid = json!({"thinkthreadId":"fixture-private-child","accepted":true,"changed":true,"status":"stopped"});
    let cases = vec![
        json!([{"thinkthreadId":"fixture-private-child","accepted":false,"changed":false,"status":"failed"}]),
        json!([]),
        json!([valid.clone(), valid]),
        json!([{"thinkthreadId":"foreign-child","accepted":true,"changed":true,"status":"stopped"}]),
    ];
    for targets in cases {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = live(&f, &c).await;
        step(
            &f,
            &c,
            &a,
            "stop",
            "thinkthread.stop",
            json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
            NativeEffect::Mutate,
            "live",
            None,
            5,
        )
        .await;
        let p = change(&["targets"], targets.clone());
        fault(
            &f,
            json!({"thinkthread.stop":{"patch":[p]},"operation.get":{"patch":[change(&["result"],json!({"targets":targets}))]}}),
        );
        let before = held(&f);
        let _ = CandidateManagementOperation::new(&c, f.repo.clone())
            .execute(a.joint.clone(), "stop")
            .await;
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        for _ in 0..2 {
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            let _ = CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "stop")
                .await;
            assert_eq!(held(&f), before);
            assert_eq!(
                count(
                    &f,
                    "SELECT count(*) FROM joint_objects WHERE binding_id='live' AND absent=0"
                ),
                2
            );
            assert!(r
                .publish_joint_session(a.joint.clone(), record())
                .await
                .is_err());
            let _ = r.begin_joint_compensation(a.joint.clone()).await;
            assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
            assert_eq!(count(&f, "SELECT count(*) FROM joint_sessions"), 0);
            assert_eq!(count(&f, "SELECT count(*) FROM joint_refs"), 0);
            let mut remove = native(
                &c,
                "illegal-remove",
                "thinkthread.remove",
                json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
                NativeEffect::Remove,
            );
            remove.compensation = true;
            assert!(r
                .append_candidate_native_step(
                    a.joint.clone(),
                    CandidateNativeStep {
                        native: remove,
                        attempt_id: Some(a.active_attempt_id.clone()),
                        sequence: 6,
                        target_binding: binding("live"),
                        source_binding: None
                    }
                )
                .await
                .is_err());
            assert_eq!(mutation_trace(&f), trace);
            assert!(!f
                .trace()
                .iter()
                .any(|v| v["method"] == "thinkthread.remove"));
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_expired_operation_and_request_queries_preserve_original_claims() {
    for method in ["operation.get", "checkpoint.request.get"] {
        for code in if method == "operation.get" {
            vec!["OperationNotFound"]
        } else {
            vec!["CheckpointRequestNotFound", "CheckpointRequestExpired"]
        } {
            let f = controlled();
            let mut c = f.config.connect().await.unwrap();
            let a = if method == "operation.get" {
                opening(&f, &c).await
            } else {
                capture(&f, &c).await
            };
            let name = if method == "operation.get" {
                "fork"
            } else {
                "capture"
            };
            if method == "operation.get" {
                fault(&f, json!({"thinkthread.fork":{"drop":true}}));
                assert!(CandidateManagementOperation::new(&c, f.repo.clone())
                    .execute(a.joint.clone(), name)
                    .await
                    .is_err());
                fault(
                    &f,
                    query_fault(vec![
                        change(&["state"], json!("running")),
                        change(&["result"], json!({"fsBranchId":"fixture-private-branch"})),
                    ]),
                );
                let _ = c.close().await;
                c = f.config.connect().await.unwrap();
                CandidateManagementOperation::new(&c, f.repo.clone())
                    .execute(a.joint.clone(), name)
                    .await
                    .unwrap();
            }
            let before = held(&f);
            let trace = mutation_trace(&f);
            let original = f
                .repo
                .get_candidate_operation(a.joint.clone())
                .await
                .unwrap()
                .steps
                .iter()
                .find(|(s, _)| s.native.step == name)
                .unwrap()
                .clone();
            let _ = c.close().await;
            let mut errors = serde_json::Map::new();
            errors.insert(method.into(),json!({"error":{"code":code,"message":"fixture query unavailable","retryable":false,"delivery":"not_sent"}}));
            fault(&f, Value::Object(errors));
            for _ in 0..2 {
                let c = f.config.connect().await.unwrap();
                let r = reopened(&f);
                assert!(CandidateManagementOperation::new(&c, r.clone())
                    .execute(a.joint.clone(), name)
                    .await
                    .is_err());
                let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
                let (step, result) = pending
                    .steps
                    .iter()
                    .find(|(s, _)| s.native.step == name)
                    .unwrap();
                assert_eq!(step.native.operation_id, original.0.native.operation_id);
                assert_eq!(
                    result.as_ref().unwrap().resources,
                    original.1.as_ref().unwrap().resources
                );
                denied(&f, &r, &a, name, before).await;
                assert_eq!(mutation_trace(&f), trace);
                let _ = c.close().await;
            }
        }
    }
}

#[tokio::test]
async fn candidate_one_not_found_observation_cannot_settle_unremoved_objects() {
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = live(&f, &c).await;
    let get = native(
        &c,
        "absence",
        "thinkthread.get",
        json!({"thinkthreadId":"fixture-private-child"}),
        NativeEffect::ObserveAbsence,
    );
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
    fault(
        &f,
        json!({"thinkthread.get":{"error":{"code":"ThinkThreadNotFound","message":"single absent view","retryable":false,"delivery":"accepted"}}}),
    );
    let before = held(&f);
    let trace = mutation_trace(&f);
    assert!(CandidateManagementOperation::new(&c, f.repo.clone())
        .execute(a.joint.clone(), "absence")
        .await
        .is_err());
    c.close().await.unwrap();
    for _ in 0..2 {
        let c = f.config.connect().await.unwrap();
        let r = reopened(&f);
        assert!(CandidateManagementOperation::new(&c, r.clone())
            .execute(a.joint.clone(), "absence")
            .await
            .is_err());
        denied(&f, &r, &a, "absence", before).await;
        assert_eq!(
            count(
                &f,
                "SELECT count(*) FROM joint_objects WHERE binding_id='live' AND absent=0"
            ),
            2
        );
        assert_eq!(mutation_trace(&f), trace);
        c.close().await.unwrap();
    }
}

#[tokio::test]
async fn candidate_checkpoint_domain_success_does_not_erase_a_failed_or_recovery_operation() {
    for outer in ["failed", "needs_recovery"] {
        let f = controlled();
        let c = f.config.connect().await.unwrap();
        let a = live(&f, &c).await;
        step(&f,&c,&a,"capture","checkpoint.create",json!({"runtimeThinkthreadId":"fixture-owned-root","thinkthreadId":"fixture-private-child"}),NativeEffect::Create,"live",Some("live"),4).await;
        fault(&f, json!({"checkpoint.create":{"drop":true}}));
        assert!(CandidateManagementOperation::new(&c, f.repo.clone())
            .execute(a.joint.clone(), "capture")
            .await
            .is_err());
        let before = held(&f);
        let trace = mutation_trace(&f);
        c.close().await.unwrap();
        fault(
            &f,
            query_fault(vec![
                change(&["state"], json!(outer)),
                change(&["result", "request", "state"], json!("succeeded")),
                change(&["result", "request", "phase"], json!("done")),
                change(
                    &["result", "request", "result"],
                    json!({"kind":"created","checkpointId":"fixture-checkpoint"}),
                ),
            ]),
        );
        for _ in 0..2 {
            let c = f.config.connect().await.unwrap();
            let r = reopened(&f);
            let outcome = CandidateManagementOperation::new(&c, r.clone())
                .execute(a.joint.clone(), "capture")
                .await
                .unwrap();
            assert_eq!(
                outcome.state,
                if outer == "failed" {
                    NativeOperationState::Failed
                } else {
                    NativeOperationState::NeedsRecovery
                }
            );
            assert_eq!(outcome.resources.len(), 1);
            denied(&f, &r, &a, "capture", before).await;
            assert_eq!(mutation_trace(&f), trace);
            c.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn candidate_recovery_write_failure_is_visible_and_preserves_unknown_delivery() {
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = opening(&f, &c).await;
    let before = held(&f);
    db(&f).execute_batch("CREATE TRIGGER reject_recovery_evidence BEFORE INSERT ON joint_recovery_blockers BEGIN SELECT RAISE(ABORT,'recovery evidence unavailable'); END;").unwrap();
    fault(&f, json!({"thinkthread.fork":{"drop":true}}));
    let error = CandidateManagementOperation::new(&c, f.repo.clone())
        .execute(a.joint.clone(), "fork")
        .await
        .unwrap_err();
    assert!(matches!(error, xgovernor_thinkthread_client::durable_operation::DurableOperationError::RecoveryPersistence { .. }));
    assert!(error
        .to_string()
        .contains("recovery evidence persistence failed"));
    let charged = held(&f);
    assert_eq!(
        (charged.0, charged.1, charged.2),
        (before.0, before.1, before.2)
    );
    assert_eq!(charged.3, before.3 + 1);
    let before = charged;
    c.close().await.unwrap();
    let r = reopened(&f);
    let pending = r.get_candidate_operation(a.joint.clone()).await.unwrap();
    let (step, outcome) = pending
        .steps
        .iter()
        .find(|(s, _)| s.native.step == "fork")
        .unwrap();
    assert_eq!(
        outcome.as_ref().unwrap().state,
        NativeOperationState::Unknown
    );
    assert_eq!(held(&f), before);
    assert_eq!(count(&f,"SELECT count(*) FROM joint_native_steps WHERE outcome_json IS NOT NULL AND step='fork'"),1);
    assert!(r.begin_joint_compensation(a.joint.clone()).await.is_err());
    assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
    assert_eq!(
        r.claim_joint_native_send(a.joint.clone(), "fork".into())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "thinkthread.fork")
            .count(),
        1
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "thinkthread.remove")
            .count(),
        0
    );
    assert!(!step.native.operation_id.is_empty());
    // Once storage is available again, only the original query may settle delivery.
    db(&f)
        .execute_batch("DROP TRIGGER reject_recovery_evidence")
        .unwrap();
    fault(&f, json!({}));
    let c = f.config.connect().await.unwrap();
    let resolved = CandidateManagementOperation::new(&c, r.clone())
        .execute(a.joint.clone(), "fork")
        .await
        .unwrap();
    assert_eq!(resolved.state, NativeOperationState::Completed);
    assert_eq!(resolved.resources.len(), 2);
    assert_eq!(held(&f), before);
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "thinkthread.fork")
            .count(),
        1
    );
    c.close().await.unwrap();
}

#[tokio::test]
async fn candidate_child_message_uses_shared_receipt_and_keeps_fences_until_fresh_ready() {
    use xgovernor_thinkthread_client::candidate_message::CandidateMessages;
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = live(&f, &c).await;
    f.repo
        .select_candidate_attempt(a.joint.clone(), a.active_attempt_id.clone())
        .await
        .unwrap();
    let session = f
        .repo
        .publish_joint_session(a.joint.clone(), record())
        .await
        .unwrap();
    let mut context = open_request(&f, &c).context;
    context.intent_id = "message-turn".into();
    context.operation = "turn".into();
    context.source_runtime_id = Some("public".into());
    context.target_runtime_id = None;
    c.close().await.unwrap();
    let owner = CandidateMessages::new(
        f.config.clone(),
        "fixture-v1".into(),
        "candidate-fixture".into(),
        350,
    )
    .unwrap();
    let request: session_protocol::SessionTurnRequest = serde_json::from_value(
        json!({"runtime_id":"public","text":"hello","client_request_id":"request"}),
    )
    .unwrap();
    let admitted = owner
        .admit(
            context.clone(),
            session.clone(),
            request.clone(),
            "turn".into(),
            f.repo.clone(),
        )
        .await
        .unwrap();
    let before = held(&f);
    let r = reopened(&f);
    let pending = r
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.admission == admitted.admission)
        .unwrap();
    fault(
        &f,
        json!({"thinkthread.get":{"after_message":true,"when":{"thinkthreadId":"fixture-private-child"},"patch":[change(&["sessionState"],json!("processing"))]}}),
    );
    assert!(owner.resume(pending, r.clone()).await.is_err());
    assert_eq!(held(&f), before);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_turns WHERE terminal_json IS NOT NULL"
        ),
        0
    );
    assert_eq!(count(&f,"SELECT count(*) FROM joint_candidate_turn_targets WHERE json_extract(observation_json,'$.ready')=0 AND json_extract(observation_json,'$.message.state')='completed'"),1);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder='message-turn'"
        ),
        2
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "message.send")
            .count(),
        1
    );
    drop(r);
    fault(&f, json!({}));
    let r = reopened(&f);
    let pending = r
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.admission == admitted.admission)
        .unwrap();
    let terminal = owner.resume(pending, r.clone()).await.unwrap();
    assert_eq!(terminal.reply, Some("complete reply".into()));
    assert!(terminal.failure.is_none());
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_fences WHERE holder='message-turn'"
        ),
        0
    );
    let mut replay = context;
    replay.intent_id = "replay-turn".into();
    let old = owner
        .admit(replay, session, request, "other-turn".into(), r.clone())
        .await
        .unwrap();
    assert_eq!(old.identity.turn_id, "turn");
    assert_eq!(old.terminal, Some(terminal));
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "message.send")
            .count(),
        1
    );
    assert!(f
        .trace()
        .iter()
        .filter(|v| v["method"] == "message.send")
        .all(|v| v["params"]["recipientThinkthreadId"] == "fixture-private-child"));
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_candidate_intents WHERE kind='turn'"
        ),
        0
    );
}

#[tokio::test]
async fn candidate_child_removal_and_absence_never_release_a_branch_or_checkpoint() {
    let f = controlled();
    let c = f.config.connect().await.unwrap();
    let a = capture(&f, &c).await;
    let bridge = CandidateManagementOperation::new(&c, f.repo.clone());
    assert_eq!(
        bridge
            .execute(a.joint.clone(), "capture")
            .await
            .unwrap()
            .state,
        NativeOperationState::Completed
    );
    let before = held(&f);
    f.repo
        .begin_joint_compensation(a.joint.clone())
        .await
        .unwrap();
    for (i, name, method, params, effect) in [
        (
            40,
            "stop-owned-child",
            "thinkthread.stop",
            json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
            NativeEffect::Mutate,
        ),
        (
            41,
            "get-stopped-owned-child",
            "thinkthread.get",
            json!({"thinkthreadId":"fixture-private-child"}),
            NativeEffect::Mutate,
        ),
        (
            42,
            "remove-owned-child",
            "thinkthread.remove",
            json!({"thinkthreadIds":["fixture-private-child"],"force":false}),
            NativeEffect::Remove,
        ),
        (
            43,
            "observe-owned-child-absence",
            "thinkthread.get",
            json!({"thinkthreadId":"fixture-private-child"}),
            NativeEffect::ObserveAbsence,
        ),
    ] {
        let mut n = native(&c, name, method, params, effect.clone());
        n.compensation = true;
        f.repo
            .append_candidate_native_step(
                a.joint.clone(),
                CandidateNativeStep {
                    native: n,
                    attempt_id: Some(a.active_attempt_id.clone()),
                    sequence: i,
                    target_binding: binding("live"),
                    source_binding: None,
                },
            )
            .await
            .unwrap();
        if effect == NativeEffect::ObserveAbsence {
            fault(
                &f,
                json!({"thinkthread.get":{"error":{"code":"ThinkThreadNotFound","message":"absent","retryable":false,"delivery":"accepted"}}}),
            );
        }
        let result = bridge.execute(a.joint.clone(), name).await.unwrap();
        assert_eq!(result.state, NativeOperationState::Completed);
        if method == "thinkthread.get" && effect != NativeEffect::ObserveAbsence {
            let view = &result.payload["view"];
            f.repo
                .record_candidate_observation(
                    a.joint.clone(),
                    CandidateObservation {
                        observation_id: "cleanup-stopped".into(),
                        target_binding_id: "live".into(),
                        native_id: "fixture-private-child".into(),
                        branch_id: Some("fixture-private-branch".into()),
                        native_parent_id: Some("fixture-owned-root".into()),
                        root_runtime_generation: 1,
                        state: "stopped".into(),
                        session_ready: false,
                        needs_recovery: false,
                        original_step: name.into(),
                        result_digest: CandidateObservation::digest_for_view(view).unwrap(),
                    },
                )
                .await
                .unwrap();
        }
    }
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_objects WHERE kind='child' AND absent=1"
        ),
        1
    );
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_objects WHERE kind IN ('branch','checkpoint') AND absent=0"
        ),
        2
    );
    assert_eq!(held(&f), before);
    assert!(f
        .repo
        .finish_joint_compensation(a.joint.clone())
        .await
        .is_err());
    c.close().await.unwrap();
    let r = reopened(&f);
    assert!(r.finish_joint_compensation(a.joint.clone()).await.is_err());
    assert_eq!(held(&f), before);
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM joint_resource_allocations WHERE state='released'"
        ),
        0
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "thinkthread.remove")
            .count(),
        1
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|v| v["method"] == "checkpoint.remove")
            .count(),
        0
    );
}
