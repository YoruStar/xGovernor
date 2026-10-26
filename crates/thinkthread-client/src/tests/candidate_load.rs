use super::*;

async fn setup_async() -> (
    Fixture,
    Arc<ProfileRouter>,
    SessionApplication,
    String,
    JointCandidateStateV1,
) {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let cp = router
        .repository()
        .get_joint_checkpoint(&saved.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let k = router
        .repository()
        .get_joint_binding(cp.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    (f, router, application, saved.checkpoint_id, k)
}
async fn candidate(
    router: &Arc<ProfileRouter>,
    k: &JointCandidateStateV1,
) -> JointCandidateStateV1 {
    router
        .repository()
        .get_joint_binding(k.binding.clone())
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap()
}
#[tokio::test]
async fn load_preconditions_preserve_candidate_or_mark_exact_unavailable() {
    for fault in [
        "root_stopped",
        "backing_missing",
        "checkpoint_missing",
        "backing_running",
        "backing_recovery",
        "restore_failed",
        "restore_rejected",
    ] {
        let (f, router, application, cp, k) = setup_async().await;
        let path = &f.configurations["A"].base_environment["XG_TEST_STATE"];
        let mut state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let b = k.backing_id.as_deref().unwrap();
        match fault {
            "root_stopped" => state["objects"][&k.lifecycle_parent_id]["state"] = json!("Stopped"),
            "backing_missing" => {
                state["objects"].as_object_mut().unwrap().remove(b);
            }
            "checkpoint_missing" => {
                state["checkpoints"]
                    .as_object_mut()
                    .unwrap()
                    .remove(k.paired_checkpoint_id.as_deref().unwrap());
            }
            "backing_running" => state["objects"][b]["state"] = json!("Running"),
            "backing_recovery" => state["objects"][b]["needsRecovery"] = json!(true),
            "restore_failed" => control(&f, json!({"fail_method":"thinkthread.restore"})),
            "restore_rejected" => control(&f, json!({"reject_method":"thinkthread.restore"})),
            _ => unreachable!(),
        }
        std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
        let before = mutations(&f).len();
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "blocked")
                )
                .await
                .is_err(),
            "{fault}"
        );
        let after = candidate(&router, &k).await;
        assert_eq!(
            after.state,
            if fault == "root_stopped" {
                "available"
            } else {
                "unavailable"
            },
            "{fault}"
        );
        assert!(after.owner_intent_id.is_none(), "{fault}");
        assert_eq!(
            mutations(&f).len() - before,
            usize::from(fault.starts_with("restore_")),
            "{fault}"
        );
        assert!(router.repository().get("blocked").await.unwrap().is_none());
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let raw:String=db.query_row("SELECT outcome_json FROM joint_native_steps WHERE intent_id='load:blocked' AND json_extract(intent_json,'$.journal.logical_action')='restore'",[],|r|r.get(0)).unwrap();
        let observed: JointNativeOutcome = serde_json::from_str(&raw).unwrap();
        if fault.starts_with("restore_") {
            assert!(
                observed
                    .observations
                    .iter()
                    .any(|o| o
                        .result
                        .to_string()
                        .contains(if fault == "restore_rejected" {
                            "RestoreRejected"
                        } else {
                            "ExecutionFailed"
                        })),
                "{fault}: {raw}"
            );
        } else {
            let evidence = &observed.observations[0].result;
            assert_eq!(
                evidence["root"]["thinkthreadId"], k.lifecycle_parent_id,
                "{raw}"
            );
            if fault != "root_stopped" {
                assert!(
                    evidence["backing"].is_object() && evidence["checkpoint"].is_object(),
                    "{raw}"
                );
            }
        }
        if fault != "root_stopped" {
            let count = mutations(&f).len();
            assert!(application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "blocked-again")
                )
                .await
                .is_err());
            assert_eq!(count, mutations(&f).len(), "{fault}");
        }
    }
}
#[tokio::test]
async fn load_primary_main_effect_mismatches_keep_fences_and_exact_request() {
    for action in [
        "restore",
        "backing_start",
        "live_fork",
        "backing_stop",
        "live_start",
        "live_capture",
    ] {
        let (f, router, application, cp, k) = setup_async().await;
        control(&f, json!({"fault_action":action,"fault_result":null}));
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "bad-result")
                )
                .await
                .is_err(),
            "{action}"
        );
        let after = candidate(&router, &k).await;
        assert!(after.owner_intent_id.is_some(), "{action}");
        assert!(after.blocker.is_some(), "{action}");
        assert!(router
            .repository()
            .get("bad-result")
            .await
            .unwrap()
            .is_none());
        let before = mutations(&f).len();
        for pending in router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
        {
            let _ = router.reconcile(pending, router.repository()).await;
        }
        assert_eq!(before, mutations(&f).len(), "{action}");
        assert_eq!(after.backing_id, k.backing_id);
        assert_eq!(after.paired_checkpoint_id, k.paired_checkpoint_id);
    }
}
#[tokio::test]
async fn load_compensation_owns_only_new_live_objects_and_keeps_original_pair() {
    for action in ["live_fork", "backing_stop", "live_start", "live_capture"] {
        let (f, router, application, cp, k) = setup_async().await;
        control(
            &f,
            json!({"fail_method":match action {"live_fork"=>"thinkthread.fork","backing_stop"=>"thinkthread.stop","live_start"=>"thinkthread.start",_=>"checkpoint.create"},"fail_action":action,"failure_code":if action=="live_fork" {"ChildDerivationFailed"}else{"ExecutionFailed"}}),
        );
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "failed")
                )
                .await
                .is_err(),
            "{action}"
        );
        let after = candidate(&router, &k).await;
        assert_eq!(after.state, "available", "{action}: {:?}", after.blocker);
        assert!(after.owner_intent_id.is_none(), "{action}");
        let state: Value = serde_json::from_slice(
            &std::fs::read(&f.configurations["A"].base_environment["XG_TEST_STATE"]).unwrap(),
        )
        .unwrap();
        assert!(
            state["objects"]
                .get(k.backing_id.as_deref().unwrap())
                .is_some(),
            "{action}"
        );
        assert!(
            state["checkpoints"]
                .get(k.paired_checkpoint_id.as_deref().unwrap())
                .is_some(),
            "{action}"
        );
        assert_eq!(state["objects"].as_object().unwrap().len(), 2, "{action}");
        assert_eq!(
            state["objects"][k.backing_id.as_deref().unwrap()]["state"],
            "Stopped"
        );
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id='load:failed' AND state!='released'",[],|r|r.get::<_,u32>(0)).unwrap(),0,"{action}");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_refs WHERE kind='candidate_pending'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0,
            "{action}"
        );
    }
}
fn process_load_input(root: &std::path::Path) -> Value {
    let mut input = process_input(root);
    input["profile"]["experimental_candidate_save"]["allow_load"] = json!(true);
    std::fs::write(root.join("input.json"), serde_json::to_vec(&input).unwrap()).unwrap();
    wait_process(root, start_process(root, "open-save", false), "open-save");
    let db = rusqlite::Connection::open(root.join("db")).unwrap();
    let cp: String = db
        .query_row("SELECT checkpoint_id FROM joint_checkpoints", [], |r| {
            r.get(0)
        })
        .unwrap();
    input["load_checkpoint"] = json!(cp);
    std::fs::write(root.join("input.json"), serde_json::to_vec(&input).unwrap()).unwrap();
    input
}
fn kill_at(root: &std::path::Path, action: &str, phase: &str) {
    let marker = if phase == "sent" {
        let method = match action {
            "restore" => "thinkthread.restore",
            "backing_start" | "live_start" => "thinkthread.start",
            "live_fork" => "thinkthread.fork",
            "backing_stop" => "thinkthread.stop",
            _ => "checkpoint.create",
        };
        std::fs::write(
            root.join("A/state.json.control"),
            serde_json::to_vec(&json!({"gate_method":method,"gate_action":action})).unwrap(),
        )
        .unwrap();
        std::fs::write(root.join("A/state.json.gate"), b"").unwrap();
        root.join("A/state.json.gate.reached")
    } else {
        std::fs::write(
            root.join("crash.json"),
            serde_json::to_vec(&json!({"action":action,"phase":phase})).unwrap(),
        )
        .unwrap();
        root.join("crash.json.reached")
    };
    let mut child = start_process(root, "load", phase != "sent");
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while !marker.exists() && std::time::Instant::now() < until {
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "{action}/{phase}: {status}: {}",
                std::fs::read_to_string(root.join("load.log")).unwrap()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(marker.exists(), "{action}/{phase}");
    assert!(std::process::Command::new("/bin/kill")
        .args(["-KILL", "--", &format!("-{}", child.id())])
        .status()
        .unwrap()
        .success());
    child.wait().unwrap();
    if phase == "sent" {
        std::fs::remove_file(root.join("A/state.json.gate")).unwrap();
        std::fs::write(root.join("A/state.json.control"), b"{}").unwrap();
    } else {
        std::fs::remove_file(root.join("crash.json")).unwrap();
    }
}
#[test]
fn load_crash_matrix_reopens_all_owners_without_repeating_any_mutation() {
    for action in [
        "restore",
        "backing_start",
        "live_fork",
        "backing_stop",
        "live_start",
        "live_capture",
        "publication",
    ] {
        let phases: &[&str] = if action == "publication" {
            &["published"]
        } else {
            &["persisted", "claimed", "sent", "response", "recorded"]
        };
        for phase in phases {
            let root = tempfile::tempdir().unwrap();
            process_load_input(root.path());
            kill_at(root.path(), action, phase);
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            let identities: Vec<(String, String)> = db
                .prepare(
                    "SELECT step,intent_json FROM joint_native_steps WHERE intent_id='load:loaded'",
                )
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            if *phase != "published" {
                assert_eq!(
                    db.query_row(
                        "SELECT count(*) FROM joint_fences WHERE holder='load:loaded'",
                        [],
                        |r| r.get::<_, u32>(0)
                    )
                    .unwrap(),
                    2
                );
            }
            drop(db);
            wait_process(
                root.path(),
                start_process(
                    root.path(),
                    if *phase == "claimed" {
                        "load-blocked"
                    } else {
                        "load"
                    },
                    false,
                ),
                if *phase == "claimed" {
                    "load-blocked"
                } else {
                    "load"
                },
            );
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            for (step, intent) in identities {
                assert_eq!(db.query_row("SELECT intent_json FROM joint_native_steps WHERE intent_id='load:loaded' AND step=?1",[step],|r|r.get::<_,String>(0)).unwrap(),intent,"{action}/{phase}");
            }
            let stage: String = db
                .query_row(
                    "SELECT stage FROM joint_operations WHERE id='load:loaded'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                stage == "published",
                *phase != "claimed",
                "{action}/{phase}"
            );
            let mut seen = BTreeSet::new();
            for line in std::fs::read_to_string(root.path().join("A/trace"))
                .unwrap()
                .lines()
            {
                let v: Value = serde_json::from_str(line).unwrap();
                if v["method"] != "operation.get" {
                    if let Some(id) = v["params"]["operationId"].as_str() {
                        assert!(
                            seen.insert(id.to_owned()),
                            "{action}/{phase} duplicate UUID {id}"
                        );
                    }
                }
            }
            if stage == "published" {
                assert_eq!(
                    db.query_row(
                        "SELECT count(*) FROM joint_host_targets WHERE runtime_id='loaded'",
                        [],
                        |r| r.get::<_, u32>(0)
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(
                    db.query_row(
                        "SELECT count(*) FROM joint_refs WHERE kind='candidate_live'",
                        [],
                        |r| r.get::<_, u32>(0)
                    )
                    .unwrap(),
                    1
                );
            } else {
                assert_eq!(
                    db.query_row(
                        "SELECT count(*) FROM joint_fences WHERE holder='load:loaded'",
                        [],
                        |r| r.get::<_, u32>(0)
                    )
                    .unwrap(),
                    2
                );
                assert_eq!(db.query_row("SELECT count(*) FROM joint_candidates_v1 WHERE json_extract(verification_json,'$.owner_intent_id')='load:loaded' AND blocker_json IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),1);
            }
            eprintln!(
                "load crash action={action} phase={phase} stage={stage} duplicate_mutations=0"
            );
        }
    }
}

#[tokio::test]
async fn load_publication_rolls_back_host_and_references_at_each_write_boundary() {
    for (table,event,condition) in [
        ("joint_sessions","INSERT","NEW.runtime_id='atomic-live'"),
        ("joint_operations","UPDATE","NEW.id='load:atomic-live' AND NEW.stage='published'"),
        ("joint_refs","UPDATE","NEW.kind='candidate_live'"),
        ("joint_cleanup_items_v1","INSERT","NEW.origin_intent_id='load:atomic-live'"),
        ("joint_candidate_allocations_v1","UPDATE","NEW.intent_id='load:atomic-live' AND NEW.kind='live_child' AND NEW.allocation_key='live'"),
        ("joint_host_targets","INSERT","NEW.runtime_id='atomic-live'"),
        ("joint_host_workspace","INSERT","NEW.binding_id='loaded-binding-atomic-live'"),
        ("joint_fences","UPDATE","OLD.holder='load:atomic-live' AND NEW.holder IS NULL"),
    ] {
        let (f,router,application,cp,k)=setup_async().await;
        let db=rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        db.execute_batch(&format!("CREATE TRIGGER reject_load_publication BEFORE {event} ON {table} WHEN {condition} BEGIN SELECT RAISE(ABORT,'injected publication failure'); END;")).unwrap();
        assert!(application.load_checkpoint(&SecurityContext::admin("operator"),load_request(&cp,"atomic-live")).await.is_err(),"{table}");
        assert!(router.repository().get("atomic-live").await.unwrap().is_none(),"{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_host_targets WHERE runtime_id='atomic-live'",[],|r|r.get::<_,u32>(0)).unwrap(),0,"{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_refs WHERE kind='candidate_live'",[],|r|r.get::<_,u32>(0)).unwrap(),0,"{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_cleanup_items_v1 WHERE origin_intent_id='load:atomic-live'",[],|r|r.get::<_,u32>(0)).unwrap(),0,"{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_refs WHERE kind='candidate_pending'",[],|r|r.get::<_,u32>(0)).unwrap(),1);
        assert_eq!(candidate(&router,&k).await.owner_intent_id.as_deref(),Some("load:atomic-live"));
        db.execute_batch("DROP TRIGGER reject_load_publication").unwrap();
        let before=mutations(&f).len();
        application.load_checkpoint(&SecurityContext::admin("operator"),load_request(&cp,"atomic-live")).await.unwrap();
        assert_eq!(before,mutations(&f).len(),"{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_host_targets WHERE runtime_id='atomic-live'",[],|r|r.get::<_,u32>(0)).unwrap(),1);
    }
}
#[tokio::test]
async fn loaded_host_mapping_uses_separate_root_keys_and_preserves_workspace_on_receipt_replay() {
    let (f, router, application, cp, k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "host-live"),
        )
        .await
        .unwrap();
    let repo = router.repository();
    let record = repo.get("host-live").await.unwrap().unwrap();
    let (target, policy) = repo
        .host_repository()
        .unwrap()
        .host_target("host-live".into())
        .await
        .unwrap();
    assert_ne!(target.root_id, target.logical_root().to_owned());
    assert_eq!(target.root_id, k.lifecycle_parent_id);
    assert_eq!(target.logical_root(), k.logical_root_id);
    let mut context = f.ctx("A", "host_write", "host-live");
    context.source_runtime_id = Some("host-live".into());
    context.target_runtime_id = None;
    context.intent_id = "write-live".into();
    let write = JointHostRequest::Write {
        path: "restored.txt".into(),
        content: b"live write".to_vec(),
        mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
        create_parents: false,
    };
    let access = router
        .prepare_host_operation(context, record.clone(), write.clone(), repo.clone())
        .await
        .unwrap();
    let _ = policy;
    access.backend.write_host(write).await.unwrap();
    let mut read_context = f.ctx("A", "host_read", "host-live");
    read_context.source_runtime_id = Some("host-live".into());
    read_context.target_runtime_id = None;
    read_context.intent_id = "read-live".into();
    let read = router
        .prepare_host_operation(
            read_context,
            record.clone(),
            JointHostRequest::Read {
                path: "restored.txt".into(),
            },
            repo.clone(),
        )
        .await
        .unwrap();
    let bytes = read
        .backend
        .files()
        .read_bytes(
            operation_protocol::capability::filesystem::ReadBytesRequest {
                path: operation_protocol::BackendPath("restored.txt".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(bytes, b"live write");
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let before:String=db.query_row("SELECT json_array(generation,epoch,dirty,active_intent,last_settled) FROM joint_host_workspace WHERE binding_id=?1",[&target.live_binding.binding_id],|r|r.get(0)).unwrap();
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "host-live"),
        )
        .await
        .unwrap();
    let after:String=db.query_row("SELECT json_array(generation,epoch,dirty,active_intent,last_settled) FROM joint_host_workspace WHERE binding_id=?1",[&target.live_binding.binding_id],|r|r.get(0)).unwrap();
    assert_eq!(before, after);
    let state: Value = serde_json::from_slice(
        &std::fs::read(&f.configurations["A"].base_environment["XG_TEST_STATE"]).unwrap(),
    )
    .unwrap();
    assert!(state["files"][&target.native_child_id]["restored.txt"].is_string());
    assert!(state["files"]
        .get(k.backing_id.as_deref().unwrap())
        .is_none());
}

#[tokio::test]
async fn joint_load_replay_rejects_unrelated_targets_and_changed_requests() {
    let (f, router, application, cp, _k) = setup_async().await;
    let ctx = SecurityContext::admin("operator");
    application
        .load_checkpoint(&ctx, load_request(&cp, "replay-live"))
        .await
        .unwrap();
    let repo = router.repository();
    let mut split = repo.get("replay-live").await.unwrap().unwrap();
    split.runtime_id = "split-pending".into();
    split.execution_backing = SessionExecutionBacking::SplitV1;
    split.status = SessionStatus::Opening;
    repo.save(split).await.unwrap();
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let sent = mutations(&f).len();
    let unchanged = || {
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(sent, mutations(&f).len());
    };
    let replayed = application
        .load_checkpoint(&ctx, load_request(&cp, "replay-live"))
        .await
        .unwrap();
    assert_eq!(replayed.runtime_id, "replay-live");
    unchanged();
    for target in ["source", "split-pending"] {
        assert!(application
            .load_checkpoint(&ctx, load_request(&cp, target))
            .await
            .is_err());
        unchanged();
    }
    for field in ["conversation", "sender"] {
        let mut request = load_request(&cp, "replay-live");
        if field == "conversation" {
            request.conversation_id = Some("different-conversation".into());
        } else {
            request.sender_id = Some("different-sender".into());
        }
        assert!(application.load_checkpoint(&ctx, request).await.is_err());
        unchanged();
    }
    assert!(matches!(
        application
            .load_checkpoint(
                &SecurityContext::tenant("foreign", "operator"),
                load_request(&cp, "replay-live"),
            )
            .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    unchanged();
}

#[tokio::test]
async fn load_owner_cas_rejects_parallel_and_forged_generation_sources() {
    let (f, router, application, cp, k) = setup_async().await;
    control(&f, json!({"domain_state":"needs_recovery"}));
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "owner-one")
        )
        .await
        .is_err());
    let pending = router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|o| o.request.candidate_load.is_some())
        .unwrap();
    assert_ne!(pending.admission.binding, k.binding);
    assert!(pending.admission.candidate_epoch.is_some());
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "owner-two")
        )
        .await
        .is_err());
    for change in ["holder", "generation", "candidate", "operation"] {
        let mut req = pending.request.clone();
        req.context.intent_id = format!("forged-{change}");
        req.context.target_runtime_id = Some(format!("forged-{change}"));
        req.binding.binding_id = format!("forged-{change}");
        if let Some(record) = req.publication_input.as_mut() {
            record.runtime_id = req.context.target_runtime_id.clone().unwrap();
            record.execution_backing = SessionExecutionBacking::JointV1 {
                binding: req.binding.clone(),
            };
            record.runtime.state = json!({"binding_id":req.binding.binding_id});
        }
        let load = req.candidate_load.as_mut().unwrap();
        match change {
            "holder" => {
                load.owner_intent_id = Some(req.context.intent_id.clone());
                load.owner_epoch += 1;
            }
            "generation" => load.generation += 1,
            "candidate" => req.candidate = Some(k.provenance.clone()),
            "operation" => req.context.operation = "checkpoint".into(),
            _ => unreachable!(),
        }
        let independent = f
            .guard
            .repository(budget())
            .unwrap()
            .with_joint_candidate_transactions(policy())
            .unwrap()
            .with_joint_transactions();
        assert!(
            independent.prepare_joint_operation(req).await.is_err(),
            "{change}"
        );
    }
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(count, mutations(&f).len());
    control(&f, json!({}));
    router
        .reconcile(pending, router.repository())
        .await
        .unwrap();
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "owner-two"),
        )
        .await
        .unwrap();
}
#[tokio::test]
async fn loaded_live_routes_refuse_foreign_binding_branch_parent_and_recipient() {
    let (f, router, application, cp, k) = setup_async().await;
    for id in ["a", "b"] {
        application
            .load_checkpoint(&SecurityContext::admin("operator"), load_request(&cp, id))
            .await
            .unwrap();
    }
    let repo = router.repository();
    let a = repo.get("a").await.unwrap().unwrap();
    let b = repo.get("b").await.unwrap().unwrap();
    let original = mutations(&f).len();
    for replacement in [
        k.binding.clone(),
        b.execution_backing.joint().unwrap().clone(),
    ] {
        let mut false_record = a.clone();
        false_record.execution_backing = SessionExecutionBacking::JointV1 {
            binding: replacement,
        };
        assert!(router
            .ensure_attached(&false_record, repo.clone())
            .await
            .is_err());
        assert!(router
            .check_alive(&false_record, repo.clone())
            .await
            .is_err());
        assert!(router
            .prepare_host_operation(
                f.ctx("A", "read", "a"),
                false_record.clone(),
                JointHostRequest::Read { path: "x".into() },
                repo.clone()
            )
            .await
            .is_err());
    }
    let (target, _) = repo
        .host_repository()
        .unwrap()
        .host_target("a".into())
        .await
        .unwrap();
    for (field, value) in [
        ("parentId", json!("foreign")),
        ("rootId", json!("foreign")),
        ("fsBranchId", json!("foreign")),
        ("fs", json!("/foreign")),
        ("needsRecovery", json!(true)),
        ("fsBranchState", json!("needs_recovery")),
        ("state", json!("Stopped")),
        (
            "derivation",
            json!({"kind":"fork","sourceThinkthreadId":"foreign"}),
        ),
    ] {
        control(&f, json!({"view_field":field,"view_value":value}));
        let before = owned_snapshot::database(&f.root.path().join("db"));
        assert!(router.check_alive(&a, repo.clone()).await.is_err());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert!(router
            .prepare_host_operation(
                f.ctx("A", "read", "a"),
                a.clone(),
                JointHostRequest::Read { path: "x".into() },
                repo.clone()
            )
            .await
            .is_err());
    }
    for fault in [
        json!({"reject_method":"thinkthread.get"}),
        json!({"drop_method":"thinkthread.get"}),
        json!({"view_field":"needsRecovery","view_value":"invalid-bool"}),
    ] {
        control(&f, fault);
        let before = owned_snapshot::database(&f.root.path().join("db"));
        assert!(router.check_alive(&a, repo.clone()).await.is_err());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    }
    control(&f, json!({}));
    for recipient in [&k.lifecycle_parent_id, k.backing_id.as_ref().unwrap()] {
        let mut context = f.ctx("A", "turn", "a");
        context.source_runtime_id = Some("a".into());
        context.target_runtime_id = None;
        let owner=RootSessionOwner::new(f.configurations["A"].clone(),serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":f.configurations["A"].fs_root,"models":[],"allowSharedFs":false})).unwrap(),"A".into(),0,0,3000).unwrap();
        let turn = owner
            .admit_message(
                context,
                a.clone(),
                serde_json::from_value(json!({"runtime_id":"a","text":"target check"})).unwrap(),
                "target-check".into(),
                repo.clone(),
            )
            .await
            .unwrap();
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let raw: String = db
            .query_row(
                "SELECT intent_json FROM joint_native_steps WHERE intent_id=?1",
                [&turn.admission.intent_id],
                |r| r.get(0),
            )
            .unwrap();
        let mut n: JointNativeIntent = serde_json::from_str(&raw).unwrap();
        n.params["recipientThinkthreadId"] = json!(recipient);
        let client = f.configurations["A"].connect().await.unwrap();
        n.digest = sdk::operation_digest(client.context(), "message.send", &n.params).unwrap();
        db.execute(
            "UPDATE joint_native_steps SET intent_json=?1,digest=?2 WHERE intent_id=?3",
            rusqlite::params![
                serde_json::to_string(&n).unwrap(),
                n.digest,
                turn.admission.intent_id
            ],
        )
        .unwrap();
        assert!(
            crate::durable_operation::DurableManagementOperation::new(&client, repo.clone())
                .execute(turn.admission.clone(), "message")
                .await
                .is_err()
        );
        client.close().await.unwrap();
        db.execute(
            "DELETE FROM joint_turns WHERE intent_id=?1",
            [&turn.admission.intent_id],
        )
        .unwrap();
        db.execute(
            "DELETE FROM joint_native_steps WHERE intent_id=?1",
            [&turn.admission.intent_id],
        )
        .unwrap();
        db.execute(
            "DELETE FROM execution_admissions WHERE intent_id=?1",
            [&turn.admission.intent_id],
        )
        .unwrap();
        db.execute(
            "DELETE FROM joint_operations WHERE id=?1",
            [&turn.admission.intent_id],
        )
        .unwrap();
        db.execute(
            "UPDATE joint_fences SET holder=NULL WHERE holder=?1",
            [&turn.admission.intent_id],
        )
        .unwrap();
        db.execute(
            "UPDATE joint_sessions SET status='idle',body=?1 WHERE runtime_id='a'",
            [serde_json::to_string(&a).unwrap()],
        )
        .unwrap();
    }
    assert_eq!(original, mutations(&f).len());
    let path = &f.configurations["A"].base_environment["XG_TEST_STATE"];
    let mut state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    state["objects"]
        .as_object_mut()
        .unwrap()
        .remove(&target.native_child_id);
    std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
    assert!(!router.check_alive(&a, repo.clone()).await.unwrap());
}

#[tokio::test]
async fn startup_declaration_checks_every_independent_deployment_input() {
    let f = fixture();
    let profile = load_profile(&f);
    let declaration = profile.candidate_startup.as_ref().unwrap();
    assert!(serde_json::to_value(declaration)
        .unwrap()
        .get("plugin_ids")
        .is_none());
    for field in [
        "schema_version",
        "agent",
        "native_config",
        "native_config_sha256",
        "tt_profile_toml",
        "tt_profile_sha256",
        "agent_executable",
        "agent_sha256",
        "bridge_policy_ref",
        "lsp_enabled",
        "hooker_default",
        "hooker_enabled",
        "hooker_plugins",
    ] {
        let mut encoded = serde_json::to_value(&profile).unwrap();
        let value = &mut encoded["candidate_startup"][field];
        *value = match value {
            Value::Bool(_) => json!(true),
            Value::Number(_) => json!(2),
            Value::Array(_) => json!(["unexpected"]),
            _ => json!("unexpected"),
        };
        let changed: ExecutionProfile = serde_json::from_value(encoded).unwrap();
        assert!(f.revision(changed).is_err(), "{field}");
    }
    let mut permit = serde_json::to_value(permit()).unwrap();
    permit["allow_load"] = Value::Null;
    let normalized: ExperimentalCandidateSavePermitV1 = serde_json::from_value(permit).unwrap();
    assert_eq!(
        serde_json::to_value(normalized).unwrap(),
        serde_json::to_value(super::permit()).unwrap()
    );
    let manifest = f.manifest("A");
    let mut without_manifest = manifest.clone();
    without_manifest.candidate_startup = None;
    assert!(profile
        .validate(&without_manifest, &f.configurations["A"])
        .is_err());
    let plain = f.profile("A");
    let router = f.router(plain, true).unwrap();
    f.open(&router, "A", "ordinary").await.unwrap();
    let before = mutations(&f).len();
    assert!(app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("ordinary"))
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
}
#[tokio::test]
async fn loaded_host_rejects_exchanged_root_and_generation_fields_and_unknown_references() {
    let (f, router, application, cp, k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "exact-live"),
        )
        .await
        .unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let (raw, root_epoch): (String, u64) = (
        db.query_row(
            "SELECT target_json FROM joint_host_targets WHERE runtime_id='exact-live'",
            [],
            |r| r.get(0),
        )
        .unwrap(),
        db.query_row(
            "SELECT generation FROM joint_host_roots WHERE binding_id=?1",
            [&k.root_binding.binding_id],
            |r| r.get(0),
        )
        .unwrap(),
    );
    let original: Value = serde_json::from_str(&raw).unwrap();
    for field in [
        "root_id",
        "logical_root_id",
        "root_binding_generation",
        "root_runtime_generation",
        "native_child_id",
        "branch_id",
        "binding_generation",
    ] {
        let mut changed = original.clone();
        changed[field] = if field.contains("generation") {
            json!(999)
        } else {
            json!("foreign")
        };
        db.execute(
            "UPDATE joint_host_targets SET target_json=?1 WHERE runtime_id='exact-live'",
            [serde_json::to_string(&changed).unwrap()],
        )
        .unwrap();
        assert!(
            router
                .repository()
                .host_repository()
                .unwrap()
                .host_target("exact-live".into())
                .await
                .is_err(),
            "{field}"
        );
        db.execute(
            "UPDATE joint_host_targets SET target_json=?1 WHERE runtime_id='exact-live'",
            [&raw],
        )
        .unwrap();
    }
    db.execute(
        "UPDATE joint_host_roots SET generation=generation+1 WHERE binding_id=?1",
        [&k.root_binding.binding_id],
    )
    .unwrap();
    assert!(router
        .repository()
        .host_repository()
        .unwrap()
        .host_target("exact-live".into())
        .await
        .is_err());
    db.execute(
        "UPDATE joint_host_roots SET generation=?1 WHERE binding_id=?2",
        rusqlite::params![root_epoch, k.root_binding.binding_id],
    )
    .unwrap();
    let record = router
        .repository()
        .get("exact-live")
        .await
        .unwrap()
        .unwrap();
    let binding = record.execution_backing.joint().unwrap();
    for (kind, target) in [
        ("unknown", binding.binding_id.as_str()),
        ("candidate_live", k.binding.binding_id.as_str()),
        ("binding", k.root_binding.binding_id.as_str()),
    ] {
        db.execute(
            "INSERT INTO joint_refs VALUES(?1,'unrelated',?2)",
            rusqlite::params![kind, target],
        )
        .unwrap();
        if kind == "candidate_live" {
            assert!(application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "refuse-new")
                )
                .await
                .is_err());
        } else {
            assert!(router
                .ensure_attached(&record, router.repository())
                .await
                .is_err());
        }
        db.execute(
            "DELETE FROM joint_refs WHERE public_id='unrelated' AND kind=?1",
            [kind],
        )
        .unwrap();
    }
}

#[tokio::test]
async fn candidate_load_capacity_checks_reserved_live_and_proof_peaks_without_blocking_recovery() {
    for kind in ["pending_child", "live_child", "proof_checkpoint"] {
        let f = fixture();
        let mut p = load_profile(&f);
        let permit = p.experimental_candidate_save.as_mut().unwrap();
        permit
            .policy
            .limits
            .insert(kind.into(), if kind == "proof_checkpoint" { 3 } else { 1 });
        permit.policy_digest = permit.policy.digest();
        let router = f.router(p, true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        let cp = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap()
            .checkpoint_id;
        let other = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap()
            .checkpoint_id;
        if kind == "proof_checkpoint" {
            // Two retained source proofs and one live proof consume all three slots.
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "first"),
                )
                .await
                .unwrap();
        } else {
            control(&f, json!({"domain_state":"needs_recovery"}));
            assert!(application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "first")
                )
                .await
                .is_err());
        }
        let before = mutations(&f).len();
        let snapshot = owned_snapshot::database(&f.root.path().join("db"));
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&other, "over-limit")
                )
                .await
                .is_err(),
            "{kind}"
        );
        assert_eq!(before, mutations(&f).len());
        assert_eq!(
            snapshot,
            owned_snapshot::database(&f.root.path().join("db"))
        );
        if kind != "proof_checkpoint" {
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
            assert!(
                router.repository().get("first").await.unwrap().is_some(),
                "{kind}"
            );
        }
    }
}

#[tokio::test]
async fn load_permit_fields_refuse_preexisting_candidate_before_prepare() {
    for fault in [
        "principal",
        "tenant",
        "revision",
        "release",
        "expiry",
        "scope",
        "digest",
        "missing",
        "allow_load",
    ] {
        let f = fixture();
        let mut p = load_profile(&f);
        let permit = p.experimental_candidate_save.as_mut().unwrap();
        match fault {
            "principal" => permit.principal = "other".into(),
            "tenant" => permit.tenant_key = "tenant/other".into(),
            "revision" => permit.profile_revision = "other".into(),
            "release" => permit.release_ref = "other".into(),
            "expiry" => permit.expires_at_ms = 100,
            "scope" => permit.environment_scope = "outside_workspace".into(),
            "digest" => permit.policy_digest = "wrong".into(),
            "allow_load" => permit.allow_load = false,
            _ => {}
        }
        if fault == "missing" {
            p.experimental_candidate_save = None;
        }
        let router = f.router(p, true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let seed: Arc<dyn SessionRepository> = Arc::new(
            f.guard
                .repository(budget())
                .unwrap()
                .with_joint_candidate_transactions(policy())
                .unwrap()
                .with_joint_transactions(),
        );
        let mut context = f.ctx("A", "checkpoint", "source");
        context.intent_id = "seed".into();
        context.source_runtime_id = Some("source".into());
        context.target_runtime_id = None;
        context.checkpoint_id = Some("existing-candidate".into());
        crate::candidate_save::save(
            &f.configurations["A"],
            &f.startup("A").unwrap(),
            "fixture",
            context,
            seed.get("source").await.unwrap().unwrap(),
            seed,
            policy(),
            100,
            3000,
        )
        .await
        .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let count = mutations(&f).len();
        assert!(
            app(&f, &router, true)
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request("existing-candidate", "not-admitted")
                )
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(count, mutations(&f).len(), "{fault}");
    }
}

#[test]
fn loaded_message_and_host_reopen_their_original_child_requests_after_process_death() {
    for (mode, method) in [
        ("loaded-message", "message.send"),
        ("loaded-host-write", "thinkthread.write"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut input = process_load_input(root.path());
        input["load_runtime"] = json!("loaded");
        input["followup_message"] = json!("continue this live session");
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
        std::fs::write(
            root.path().join("A/state.json.control"),
            serde_json::to_vec(&json!({"gate_method":method})).unwrap(),
        )
        .unwrap();
        std::fs::write(root.path().join("A/state.json.gate"), b"").unwrap();
        let mut child = start_process(root.path(), mode, false);
        let until = std::time::Instant::now() + Duration::from_secs(20);
        while !root.path().join("A/state.json.gate.reached").exists()
            && std::time::Instant::now() < until
        {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{}",
                std::fs::read_to_string(root.path().join(format!("{mode}.log"))).unwrap()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(root.path().join("A/state.json.gate.reached").exists());
        assert!(std::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", child.id())])
            .status()
            .unwrap()
            .success());
        child.wait().unwrap();
        std::fs::remove_file(root.path().join("A/state.json.gate")).unwrap();
        std::fs::write(root.path().join("A/state.json.control"), b"{}").unwrap();
        wait_process(
            root.path(),
            start_process(root.path(), "resume", false),
            "resume",
        );
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        let target:String=db.query_row("SELECT json_extract(target_json,'$.native_child_id') FROM joint_host_targets WHERE runtime_id='loaded'",[],|r|r.get(0)).unwrap();
        let calls: Vec<Value> = std::fs::read_to_string(root.path().join("A/trace"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .filter(|v: &Value| v["method"] == method)
            .collect();
        let live: Vec<_> = calls
            .iter()
            .filter(|v| {
                v["params"][if method == "message.send" {
                    "recipientThinkthreadId"
                } else {
                    "thinkthreadId"
                }] == target
            })
            .collect();
        assert_eq!(live.len(), 1, "{mode}: {calls:?}");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn loaded_child_cancel_keeps_same_target_and_checkpoint_boundary_rules() {
    let (f, router, application, cp, k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "cancel-live"),
        )
        .await
        .unwrap();
    let repo = router.repository();
    let session = repo.get("cancel-live").await.unwrap().unwrap();
    control(&f, json!({"message_running":true}));
    let config = f.configurations["A"].clone();
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let owner = RootSessionOwner::new(config.clone(), create, "A".into(), 0, 0, 3000).unwrap();
    let turn = owner
        .admit_message(
            f.ctx("A", "turn", "cancel-live"),
            session.clone(),
            serde_json::from_value(
                json!({"runtime_id":"cancel-live","text":"pending loaded turn"}),
            )
            .unwrap(),
            "loaded-cancel-turn".into(),
            repo.clone(),
        )
        .await
        .unwrap();
    let client = config.connect().await.unwrap();
    crate::durable_operation::DurableManagementOperation::new(&client, repo.clone())
        .execute(turn.admission.clone(), "message")
        .await
        .unwrap();
    client.close().await.unwrap();
    router
        .cancel_turn(
            f.ctx("A", "cancel", "cancel-live"),
            session,
            Some("loaded-cancel-turn".into()),
            repo.clone(),
        )
        .await
        .unwrap();
    let pending = repo
        .get_joint_operation(turn.admission.clone())
        .await
        .unwrap()
        .operation;
    router.reconcile(pending, repo.clone()).await.unwrap();
    let terminal = repo
        .joint_turn_result(turn.admission)
        .await
        .unwrap()
        .unwrap();
    assert!(terminal.cancelled);
    let target = repo
        .host_repository()
        .unwrap()
        .host_target("cancel-live".into())
        .await
        .unwrap()
        .0;
    let cancels: Vec<_> = mutations(&f)
        .into_iter()
        .filter(|v| v["method"] == "message.cancel")
        .collect();
    assert_eq!(cancels.len(), 1);
    assert_eq!(
        cancels[0]["params"]["recipientThinkthreadId"],
        target.native_child_id
    );
    assert_eq!(candidate(&router, &k).await.state, "available");
}
#[tokio::test]
async fn distinct_candidate_versions_keep_restore_fork_and_capture_chains_separate() {
    let (f, router, application, first, k1) = setup_async().await;
    let second = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap()
        .checkpoint_id;
    let k2 = router
        .repository()
        .get_joint_checkpoint(&second)
        .await
        .unwrap()
        .unwrap();
    let k2 = router
        .repository()
        .get_joint_binding(k2.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_ne!(k1.backing_id, k2.backing_id);
    assert_ne!(k1.paired_checkpoint_id, k2.paired_checkpoint_id);
    for (cp, k, id) in [(&first, &k1, "version-a"), (&second, &k2, "version-b")] {
        application
            .load_checkpoint(&SecurityContext::admin("operator"), load_request(cp, id))
            .await
            .unwrap();
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let raw: String = db
            .query_row(
                "SELECT request_json FROM joint_operations WHERE id=?1",
                [format!("load:{id}")],
                |r| r.get(0),
            )
            .unwrap();
        let request: JointPrepareRequest = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            request.native[0].params["checkpointId"].as_str(),
            k.paired_checkpoint_id.as_deref()
        );
        assert_eq!(
            request.native[0].params["thinkthreadId"].as_str(),
            k.backing_id.as_deref()
        );
        let binding = router
            .repository()
            .get(id)
            .await
            .unwrap()
            .unwrap()
            .execution_backing
            .joint()
            .unwrap()
            .clone();
        let live = router
            .repository()
            .get_joint_binding(binding)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.creation.candidate_load.unwrap().binding, k.binding);
    }
}

#[test]
fn load_compensation_process_windows_preserve_borrowed_pair_and_exact_cleanup_requests() {
    for action in [
        "compensation:checkpoint.remove:proof",
        "compensation:live_stop",
        "compensation:thinkthread.remove",
        "compensation:backing_stop",
    ] {
        for phase in ["persisted", "sent", "response", "recorded"] {
            let root = tempfile::tempdir().unwrap();
            process_load_input(root.path());
            let control = if action == "compensation:backing_stop" {
                json!({"fail_method":"thinkthread.stop","fail_action":"backing_stop"})
            } else {
                json!({"capture_field":"sessionFormat","capture_value":{"id":"wrong","version":1},"backing_only":true})
            };
            std::fs::write(
                root.path().join("A/state.json.control"),
                serde_json::to_vec(&control).unwrap(),
            )
            .unwrap();
            let marker = if phase == "sent" {
                let mut configured = control.clone();
                configured["gate_method"] = json!(match action {
                    "compensation:checkpoint.remove:proof" => "checkpoint.remove",
                    "compensation:thinkthread.remove" => "thinkthread.remove",
                    _ => "thinkthread.stop",
                });
                configured["gate_action"] = json!(match action {
                    "compensation:checkpoint.remove:proof" | "compensation:thinkthread.remove" =>
                        "compensate_remove",
                    "compensation:backing_stop" => "compensate_backing_stop",
                    _ => "compensate_live_stop",
                });
                std::fs::write(
                    root.path().join("A/state.json.control"),
                    serde_json::to_vec(&configured).unwrap(),
                )
                .unwrap();
                std::fs::write(root.path().join("A/state.json.gate"), b"").unwrap();
                root.path().join("A/state.json.gate.reached")
            } else {
                std::fs::write(
                    root.path().join("crash.json"),
                    serde_json::to_vec(&json!({"action":action,"phase":phase})).unwrap(),
                )
                .unwrap();
                root.path().join("crash.json.reached")
            };
            let mut child = start_process(root.path(), "load-blocked", phase != "sent");
            let until = std::time::Instant::now() + Duration::from_secs(20);
            while !marker.exists() && std::time::Instant::now() < until {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "{action}/{phase}: {}",
                    std::fs::read_to_string(root.path().join("load-blocked.log")).unwrap()
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(marker.exists(), "{action}/{phase}");
            assert!(std::process::Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{}", child.id())])
                .status()
                .unwrap()
                .success());
            child.wait().unwrap();
            for path in [
                root.path().join("crash.json"),
                root.path().join("A/state.json.gate"),
            ] {
                let _ = std::fs::remove_file(path);
            }
            std::fs::write(root.path().join("A/state.json.control"), b"{}").unwrap();
            wait_process(
                root.path(),
                start_process(root.path(), "load-blocked", false),
                "load-blocked",
            );
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            assert_eq!(
                db.query_row(
                    "SELECT stage FROM joint_operations WHERE id='load:loaded'",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "compensated",
                "{action}/{phase}"
            );
            assert_eq!(
                db.query_row("SELECT state FROM joint_candidates_v1", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "available"
            );
            let mut ids = BTreeSet::new();
            for line in std::fs::read_to_string(root.path().join("A/trace"))
                .unwrap()
                .lines()
            {
                let v: Value = serde_json::from_str(line).unwrap();
                if v["method"] != "operation.get" {
                    if let Some(id) = v["params"]["operationId"].as_str() {
                        assert!(ids.insert(id.to_owned()), "{action}/{phase}");
                    }
                }
            }
            let state: Value =
                serde_json::from_slice(&std::fs::read(root.path().join("A/state.json")).unwrap())
                    .unwrap();
            assert_eq!(state["objects"].as_object().unwrap().len(), 2);
            assert_eq!(state["checkpoints"].as_object().unwrap().len(), 2);
            eprintln!("load cleanup action={action} phase={phase} stage=compensated borrowed_pair=preserved duplicate_mutations=0");
        }
    }
}

#[test]
fn load_publication_process_death_rolls_back_session_and_host_as_one_transaction() {
    for table in ["joint_host_targets", "joint_host_workspace"] {
        let root = tempfile::tempdir().unwrap();
        process_load_input(root.path());
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        db.execute_batch(&format!("CREATE TRIGGER pause_load_commit BEFORE INSERT ON {table} BEGIN SELECT sum(x) FROM (WITH RECURSIVE wait(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM wait WHERE x<100000000) SELECT x FROM wait); END;")).unwrap();
        let mut child = start_process(root.path(), "load", false);
        let until = std::time::Instant::now() + Duration::from_secs(20);
        let mut in_publication = false;
        let probe = rusqlite::Connection::open(root.path().join("db")).unwrap();
        probe.busy_timeout(Duration::from_millis(5)).unwrap();
        while std::time::Instant::now() < until {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{table}: {}",
                std::fs::read_to_string(root.path().join("load.log")).unwrap()
            );
            let done:u32=db.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id='load:loaded' AND json_extract(outcome_json,'$.state')='completed'",[],|r|r.get(0)).unwrap();
            if done == 6 {
                match probe.execute_batch("BEGIN IMMEDIATE; ROLLBACK;") {
                    Err(rusqlite::Error::SqliteFailure(error, _))
                        if error.code == rusqlite::ErrorCode::DatabaseBusy =>
                    {
                        in_publication = true;
                        break;
                    }
                    Ok(()) => {}
                    other => panic!("publication writer observation: {other:?}"),
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(in_publication, "{table}");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_sessions WHERE runtime_id='loaded'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_host_targets WHERE runtime_id='loaded'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0
        );
        assert!(std::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", child.id())])
            .status()
            .unwrap()
            .success());
        child.wait().unwrap();
        db.execute_batch("DROP TRIGGER pause_load_commit").unwrap();
        let before = std::fs::read_to_string(root.path().join("A/trace"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["method"] != "operation.get" && v["params"]["operationId"].is_string())
            .count();
        wait_process(
            root.path(),
            start_process(root.path(), "load", false),
            "load",
        );
        let after = std::fs::read_to_string(root.path().join("A/trace"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["method"] != "operation.get" && v["params"]["operationId"].is_string())
            .count();
        assert_eq!(before, after, "{table}");
        assert_eq!(db.query_row("SELECT count(*) FROM joint_sessions s JOIN joint_host_targets h ON h.runtime_id=s.runtime_id JOIN joint_host_workspace w ON w.binding_id=s.binding_id WHERE s.runtime_id='loaded'",[],|r|r.get::<_,u32>(0)).unwrap(),1);
        eprintln!("load publication writer killed before={table} session_and_host_visible=0 restart=atomic original_mutations=unchanged");
    }
}

#[tokio::test]
async fn load_nonempty_wrong_main_effects_never_publish_and_preserve_ownership() {
    for (action, field, value) in [
        ("restore", "checkpointId", json!("foreign-checkpoint")),
        ("restore", "thinkthreadId", json!("foreign-child")),
        ("restore", "contentRevision", json!("1")),
        ("backing_start", "thinkthreadId", json!("foreign-child")),
        ("live_fork", "sourceThinkthreadId", json!("foreign-source")),
        ("live_fork", "parentThinkthreadId", json!("foreign-root")),
        ("live_fork", "fsBranchId", json!("foreign-branch")),
        (
            "backing_stop",
            "targets",
            json!([{"thinkthreadId":"foreign-child","status":"stopped","accepted":true,"changed":true}]),
        ),
        ("live_start", "thinkthreadId", json!("foreign-child")),
        ("live_capture", "checkpointId", json!("foreign-checkpoint")),
    ] {
        let (f, router, application, cp, k) = setup_async().await;
        control(
            &f,
            json!({"fault_action":action,"fault_result_field":field,"fault_result_value":value}),
        );
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "wrong-effect")
                )
                .await
                .is_err(),
            "{action}/{field}"
        );
        let state = candidate(&router, &k).await;
        if action == "live_fork" {
            assert_eq!(state.state, "available", "{action}/{field}");
            assert!(state.owner_intent_id.is_none(), "{action}/{field}");
            let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
            assert_eq!(
                db.query_row(
                    "SELECT stage FROM joint_operations WHERE id='load:wrong-effect'",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "compensated"
            );
            assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id='load:wrong-effect' AND state!='released'",[],|r|r.get::<_,u32>(0)).unwrap(),0);
        } else {
            assert!(
                state.owner_intent_id.is_some() && state.blocker.is_some(),
                "{action}/{field}"
            );
        }
        let count = mutations(&f).len();
        for pending in router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
        {
            let _ = router.reconcile(pending, router.repository()).await;
        }
        assert_eq!(count, mutations(&f).len(), "{action}/{field}");
        assert!(router
            .repository()
            .get("wrong-effect")
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn load_derivation_failures_preserve_attempted_ownership_and_borrowed_pair() {
    for (code, published, blocked) in [
        ("ChildDerivationFailed", false, false),
        ("FsDerivationFailed", false, false),
        ("ChildDerivationCleanupRequired", true, false),
        ("ChildDerivationCleanupRequired", false, true),
    ] {
        let (f, router, application, cp, k) = setup_async().await;
        control(
            &f,
            json!({"fail_method":"thinkthread.fork","fail_action":"live_fork","failure_code":code,"published_partial":published}),
        );
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "partial-load")
                )
                .await
                .is_err(),
            "{code}/{published}"
        );
        let state = candidate(&router, &k).await;
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let (stage,owned):(String,u32)=db.query_row("SELECT stage,(SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id='load:partial-load' AND state!='released') FROM joint_operations WHERE id='load:partial-load'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        if blocked {
            assert!(state.owner_intent_id.is_some() && state.blocker.is_some());
            assert_ne!(stage, "compensated");
            assert!(owned > 0);
        } else {
            assert_eq!(stage, "compensated", "{code}/{published}");
            assert!(state.owner_intent_id.is_none());
            assert_eq!(owned, 0);
            assert_eq!(state.state, "available");
        }
        let native: Value = serde_json::from_slice(
            &std::fs::read(&f.configurations["A"].base_environment["XG_TEST_STATE"]).unwrap(),
        )
        .unwrap();
        assert!(native["objects"]
            .get(k.backing_id.as_deref().unwrap())
            .is_some());
        assert!(native["checkpoints"]
            .get(k.paired_checkpoint_id.as_deref().unwrap())
            .is_some());
        if !blocked {
            assert_eq!(native["objects"].as_object().unwrap().len(), 2);
        }
        for call in mutations(&f)
            .into_iter()
            .filter(|v| v["method"] == "thinkthread.remove")
        {
            assert!(!call["params"]["thinkthreadIds"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == k.backing_id.as_deref().unwrap()));
        }
    }
}

#[tokio::test]
async fn load_fences_survive_expiry_and_refuse_independent_backing_writers() {
    let (f, router, application, cp, k) = setup_async().await;
    control(
        &f,
        json!({"operation_state_method":"thinkthread.fork","operation_state":"running"}),
    );
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "held-load")
        )
        .await
        .is_err());
    let held = candidate(&router, &k).await;
    assert!(held.owner_intent_id.is_some());
    let repo = router.repository();
    let mut fake = repo.get("source").await.unwrap().unwrap();
    fake.execution_backing = SessionExecutionBacking::JointV1 {
        binding: k.binding.clone(),
    };
    let count = mutations(&f).len();
    assert!(router
        .submit_turn(
            f.ctx("A", "turn", "source"),
            fake.clone(),
            serde_json::from_value(json!({"runtime_id":"source","text":"forbidden backing write"}))
                .unwrap(),
            "backing-turn".into(),
            repo.clone()
        )
        .await
        .is_err());
    for request in [
        JointHostRequest::Write {
            path: "x".into(),
            content: b"bad".to_vec(),
            mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
            create_parents: false,
        },
        JointHostRequest::Exec {
            request: operation_protocol::capability::exec::ExecRequest {
                command: "true".into(),
                ..Default::default()
            },
            required_output_bytes: None,
        },
    ] {
        assert!(router
            .prepare_host_operation(
                f.ctx("A", "write", "source"),
                fake.clone(),
                request,
                repo.clone()
            )
            .await
            .is_err());
    }
    f.clock.0.store(10000, Ordering::SeqCst);
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "expired-load")
        )
        .await
        .is_err());
    assert_eq!(mutations(&f).len(), count);
    assert_eq!(
        candidate(&router, &k).await.owner_intent_id,
        held.owner_intent_id
    );
    control(&f, json!({}));
    for pending in repo.pending_joint_operations().await.unwrap() {
        let _ = router.reconcile(pending, repo.clone()).await;
    }
    assert!(repo.get("held-load").await.unwrap().is_none());
    let blocked = candidate(&router, &k).await;
    assert_eq!(blocked.owner_intent_id, held.owner_intent_id);
    assert!(blocked.blocker.is_some());
    assert_eq!(count, mutations(&f).len());
}

#[tokio::test]
async fn load_records_sent_restore_over_capacity_and_waits_before_next_primary() {
    let (f, router, application, cp, k) = setup_async().await;
    control(&f, json!({"domain_state":"needs_recovery"}));
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "capacity-load")
        )
        .await
        .is_err());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    for i in 0..10 {
        db.execute("INSERT INTO joint_candidate_allocations_v1(intent_id,allocation_key,binding_id,generation,kind,runtime_scope,state) SELECT intent_id,?1,binding_id,generation,kind,runtime_scope,'reserved' FROM joint_candidate_allocations_v1 WHERE intent_id='load:capacity-load' AND allocation_key='proof'",[format!("external-{i}")]).unwrap();
    }
    let count = mutations(&f).len();
    control(&f, json!({}));
    for pending in router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
    {
        let _ = router.reconcile(pending, router.repository()).await;
    }
    assert_eq!(count, mutations(&f).len());
    let restored:String=db.query_row("SELECT json_extract(outcome_json,'$.state') FROM joint_native_steps WHERE intent_id='load:capacity-load' AND json_extract(intent_json,'$.journal.logical_action')='restore'",[],|r|r.get(0)).unwrap();
    assert_eq!(restored, "completed");
    assert!(candidate(&router, &k).await.owner_intent_id.is_some());
    db.execute("DELETE FROM joint_candidate_allocations_v1 WHERE intent_id='load:capacity-load' AND allocation_key LIKE 'external-%'",[]).unwrap();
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
    assert!(router
        .repository()
        .get("capacity-load")
        .await
        .unwrap()
        .is_some());
}

#[test]
fn loaded_child_cancel_response_loss_reopens_original_control_and_recipient() {
    let root = tempfile::tempdir().unwrap();
    let mut input = process_load_input(root.path());
    input["load_runtime"] = json!("loaded");
    input["followup_message"] = json!("a cancellable loaded turn");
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
    std::fs::write(
        root.path().join("A/state.json.control"),
        serde_json::to_vec(&json!({"message_running":true})).unwrap(),
    )
    .unwrap();
    wait_process(
        root.path(),
        start_process(root.path(), "loaded-admit", false),
        "loaded-admit",
    );
    std::fs::write(
        root.path().join("A/state.json.control"),
        serde_json::to_vec(&json!({"gate_method":"message.cancel"})).unwrap(),
    )
    .unwrap();
    std::fs::write(root.path().join("A/state.json.gate"), b"").unwrap();
    let mut child = start_process(root.path(), "loaded-cancel", false);
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while !root.path().join("A/state.json.gate.reached").exists()
        && std::time::Instant::now() < until
    {
        assert!(
            child.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(root.path().join("loaded-cancel.log")).unwrap()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(root.path().join("A/state.json.gate.reached").exists());
    assert!(std::process::Command::new("/bin/kill")
        .args(["-KILL", "--", &format!("-{}", child.id())])
        .status()
        .unwrap()
        .success());
    child.wait().unwrap();
    std::fs::remove_file(root.path().join("A/state.json.gate")).unwrap();
    std::fs::write(root.path().join("A/state.json.control"), b"{}").unwrap();
    wait_process(
        root.path(),
        start_process(root.path(), "resume", false),
        "resume",
    );
    let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
    let target:String=db.query_row("SELECT json_extract(target_json,'$.native_child_id') FROM joint_host_targets WHERE runtime_id='loaded'",[],|r|r.get(0)).unwrap();
    let calls: Vec<Value> = std::fs::read_to_string(root.path().join("A/trace"))
        .unwrap()
        .lines()
        .map(|v| serde_json::from_str(v).unwrap())
        .filter(|v: &Value| v["method"] == "message.cancel")
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["params"]["recipientThinkthreadId"], target);
    let result: String = db
        .query_row(
            "SELECT terminal_json FROM joint_turns WHERE intent_id='native-turn-loaded'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let result: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["cancelled"], true);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn loaded_child_absence_does_not_route_to_its_running_root() {
    let (f, router, application, cp, k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "missing-live"),
        )
        .await
        .unwrap();
    let repo = router.repository();
    let session = repo.get("missing-live").await.unwrap().unwrap();
    let (target, _) = repo
        .host_repository()
        .unwrap()
        .host_target("missing-live".into())
        .await
        .unwrap();
    let path = &f.configurations["A"].base_environment["XG_TEST_STATE"];
    let mut state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(state["objects"][&k.lifecycle_parent_id]["state"], "Running");
    state["objects"]
        .as_object_mut()
        .unwrap()
        .remove(&target.native_child_id)
        .unwrap();
    std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
    let before = mutations(&f).len();
    assert!(!router.check_alive(&session, repo.clone()).await.unwrap());
    assert!(router
        .prepare_host_operation(
            f.ctx("A", "read", "missing-live"),
            session.clone(),
            JointHostRequest::Read { path: "x".into() },
            repo.clone()
        )
        .await
        .is_err());
    let submitted = router
        .submit_turn(
            f.ctx("A", "turn", "missing-live"),
            session.clone(),
            serde_json::from_value(
                json!({"runtime_id":"missing-live","text":"do not route to Root"}),
            )
            .unwrap(),
            "missing-turn".into(),
            repo.clone(),
        )
        .await;
    if let Ok(submitted) = submitted {
        assert!(submitted.terminal.unwrap().await.is_err());
    }
    assert!(router
        .prepare_host_operation(
            f.ctx("A", "read", "missing-live"),
            session,
            JointHostRequest::Read { path: "x".into() },
            repo.clone()
        )
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
}

#[tokio::test]
async fn load_restore_success_with_running_fresh_view_keeps_original_blocker() {
    let (f, router, application, cp, k) = setup_async().await;
    control(&f, json!({"restore_fresh_running":true}));
    let before = mutations(&f).len();
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "wrong-fresh")
        )
        .await
        .is_err());
    assert_eq!(mutations(&f).len(), before + 1);
    let held = candidate(&router, &k).await;
    assert!(held.owner_intent_id.is_some() && held.blocker.is_some());
    let pending = router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.request.context.intent_id == "load:wrong-fresh")
        .unwrap();
    assert_eq!(pending.native.len(), 1);
    assert!(pending.native[0]
        .1
        .as_ref()
        .unwrap()
        .observations
        .iter()
        .any(|o| o.domain_state == "succeeded"
            && o.fresh_view
                .as_ref()
                .and_then(|v| v["state"].as_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("running"))));
    control(&f, json!({}));
    let _ = router.reconcile(pending, router.repository()).await;
    assert_eq!(mutations(&f).len(), before + 1);
    assert_eq!(
        candidate(&router, &k).await.owner_intent_id,
        held.owner_intent_id
    );
    assert!(router
        .repository()
        .get("wrong-fresh")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn load_owner_compare_and_swap_serializes_two_independent_connections() {
    let (f, router, application, cp, k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "template-live"),
        )
        .await
        .unwrap();
    let live = router
        .repository()
        .get("template-live")
        .await
        .unwrap()
        .unwrap();
    let template = router
        .repository()
        .get_joint_binding(live.execution_backing.joint().unwrap().clone())
        .await
        .unwrap()
        .unwrap()
        .creation;
    let current = candidate(&router, &k).await;
    let before = mutations(&f).len();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut threads = Vec::new();
    for id in ["racing-a", "racing-b"] {
        let mut request = template.clone();
        request.context.intent_id = format!("race-{id}");
        request.context.target_runtime_id = Some(id.into());
        request.binding.binding_id = format!("loaded-binding-{id}");
        request.candidate_load = Some(current.clone());
        let record = request.publication_input.as_mut().unwrap();
        record.runtime_id = id.into();
        record.execution_backing = SessionExecutionBacking::JointV1 {
            binding: request.binding.clone(),
        };
        record.runtime.state = json!({"binding_id":request.binding.binding_id});
        record.workspace.root = format!("{}/.live/{id}", f.configurations["A"].fs_root.display());
        request
            .load_host_policy
            .as_mut()
            .unwrap()
            .paths
            .workspace_backend_root = record.workspace.root.clone();
        let native = &mut request.native[0];
        native.operation_id = uuid::Uuid::new_v4().to_string();
        native.journal.as_mut().unwrap().domain_request_id = format!("req-{}", native.operation_id);
        let repo = f
            .guard
            .repository(budget())
            .unwrap()
            .with_joint_candidate_transactions(policy())
            .unwrap()
            .with_joint_transactions();
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            barrier.wait();
            runtime.block_on(repo.prepare_joint_operation(request))
        }));
    }
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        1,
        "{results:?}"
    );
    let winner = results.iter().find_map(|r| r.as_ref().ok()).unwrap();
    assert_eq!(
        candidate(&router, &k).await.owner_intent_id.as_deref(),
        Some(winner.intent_id.as_str())
    );
    assert_eq!(before, mutations(&f).len());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_operations WHERE id IN ('race-racing-a','race-racing-b')",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(db.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id IN ('race-racing-a','race-racing-b')",[],|r|r.get::<_,u32>(0)).unwrap(),1);
}

#[tokio::test]
async fn load_policy_overrides_are_rejected_before_admission_or_transport() {
    let (f, _router, application, cp, _) = setup_async().await;
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    for field in ["llm", "deployment", "capabilities", "lease"] {
        let mut request = load_request(&cp, &format!("override-{field}"));
        match field {
            "llm" => {
                request.llm = Some(session_protocol::LlmOverrideRequest {
                    model: Some("another-model".into()),
                    ..Default::default()
                })
            }
            "deployment" => request.deployment.profile = Some("another-profile".into()),
            "capabilities" => {
                request
                    .requested_capabilities
                    .sandbox
                    .insert(session_protocol::SessionSandboxCapability::FileWrite);
            }
            "lease" => request.lease.client_id = Some("another-client".into()),
            _ => unreachable!(),
        }
        assert!(
            application
                .load_checkpoint(&SecurityContext::admin("operator"), request)
                .await
                .is_err(),
            "{field}"
        );
        assert_eq!(
            before,
            owned_snapshot::database(&f.root.path().join("db")),
            "{field}"
        );
        assert_eq!(count, mutations(&f).len());
    }
}

#[tokio::test]
async fn candidate_pair_cannot_borrow_another_candidates_owned_backing_or_checkpoint() {
    let (f, router, application, cp, k) = setup_async().await;
    let second = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let other_cp = router
        .repository()
        .get_joint_checkpoint(&second.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let other = router
        .repository()
        .get_joint_binding(other_cp.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let original = serde_json::to_string(&k).unwrap();
    for field in ["backing_pair", "checkpoint"] {
        let mut bad = k.clone();
        if field == "backing_pair" {
            bad.backing_id = other.backing_id.clone();
            bad.backing_branch_id = other.backing_branch_id.clone();
            bad.paired_checkpoint_id = other.paired_checkpoint_id.clone();
            bad.backing_capture = other.backing_capture.clone();
        } else {
            bad.paired_checkpoint_id = other.paired_checkpoint_id.clone();
            bad.backing_capture.as_mut().unwrap().checkpoint_id =
                other.paired_checkpoint_id.clone().unwrap();
        }
        db.execute(
            "UPDATE joint_candidates_v1 SET verification_json=?1 WHERE binding_id=?2",
            rusqlite::params![serde_json::to_string(&bad).unwrap(), k.binding.binding_id],
        )
        .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let count = mutations(&f).len();
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "wrong-pair")
                )
                .await
                .is_err(),
            "{field}"
        );
        assert_eq!(
            before,
            owned_snapshot::database(&f.root.path().join("db")),
            "{field}"
        );
        assert_eq!(count, mutations(&f).len());
        db.execute(
            "UPDATE joint_candidates_v1 SET verification_json=?1 WHERE binding_id=?2",
            rusqlite::params![original, k.binding.binding_id],
        )
        .unwrap();
    }
}

#[tokio::test]
async fn loaded_turn_and_cancel_entries_reject_mismatched_persistent_targets() {
    let (f, router, application, cp, _) = setup_async().await;
    for id in ["entry-a", "entry-b"] {
        application
            .load_checkpoint(&SecurityContext::admin("operator"), load_request(&cp, id))
            .await
            .unwrap();
    }
    let repo = router.repository();
    let a = repo.get("entry-a").await.unwrap().unwrap();
    let b = repo.get("entry-b").await.unwrap().unwrap();
    let mut wrong = a.clone();
    wrong.execution_backing = b.execution_backing.clone();
    let owner=RootSessionOwner::new(f.configurations["A"].clone(),serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":f.configurations["A"].fs_root,"models":[],"allowSharedFs":false})).unwrap(),"A".into(),0,0,3000).unwrap();
    let turn_context = || {
        let mut c = f.ctx("A", "turn", "entry-a");
        c.source_runtime_id = Some("entry-a".into());
        c.target_runtime_id = None;
        c
    };
    let cancel_context = || {
        let mut c = turn_context();
        c.operation = "cancel".into();
        c.intent_id = "mismatched-cancel".into();
        c
    };
    let request = || {
        serde_json::from_value(json!({"runtime_id":"entry-a","text":"entry identity","client_request_id":"entry-turn"})).unwrap()
    };
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    assert!(router
        .submit_turn(
            turn_context(),
            wrong.clone(),
            request(),
            "entry-turn".into(),
            repo.clone()
        )
        .await
        .is_err());
    assert!(owner
        .submit_turn(
            turn_context(),
            wrong.clone(),
            request(),
            "entry-turn".into(),
            repo.clone()
        )
        .await
        .is_err());
    assert!(owner
        .admit_message(
            turn_context(),
            wrong.clone(),
            request(),
            "entry-turn".into(),
            repo.clone()
        )
        .await
        .is_err());
    assert!(router
        .cancel_turn(
            cancel_context(),
            wrong.clone(),
            Some("entry-turn".into()),
            repo.clone()
        )
        .await
        .is_err());
    assert!(owner
        .cancel_turn(
            cancel_context(),
            wrong.clone(),
            Some("entry-turn".into()),
            repo.clone()
        )
        .await
        .is_err());
    assert!(owner
        .request_cancel(
            cancel_context(),
            wrong,
            Some("entry-turn".into()),
            repo.clone()
        )
        .await
        .is_err());
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(count, mutations(&f).len());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let mut forged = a.clone();
    forged.execution_backing = b.execution_backing.clone();
    db.execute(
        "UPDATE joint_sessions SET body=?1 WHERE runtime_id='entry-a'",
        [serde_json::to_string(&forged).unwrap()],
    )
    .unwrap();
    let public_before = owned_snapshot::database(&f.root.path().join("db"));
    assert!(application
        .submit_turn(&SecurityContext::admin("operator"), request())
        .await
        .is_err());
    assert!(application
        .cancel(
            &SecurityContext::admin("operator"),
            "entry-a",
            Some("entry-turn")
        )
        .await
        .is_err());
    assert_eq!(
        public_before,
        owned_snapshot::database(&f.root.path().join("db"))
    );
    assert_eq!(count, mutations(&f).len());
    db.execute(
        "UPDATE joint_sessions SET body=?1 WHERE runtime_id='entry-a'",
        [serde_json::to_string(&a).unwrap()],
    )
    .unwrap();
    let turn = owner
        .admit_message(
            turn_context(),
            a,
            request(),
            "entry-turn".into(),
            repo.clone(),
        )
        .await
        .unwrap();
    let mut pending = repo
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.admission == turn.admission)
        .unwrap();
    pending.native[0].0.params["recipientThinkthreadId"] = json!("foreign-child");
    pending.request.native[0].params["recipientThinkthreadId"] = json!("foreign-child");
    let frozen = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    assert!(owner
        .resume_message(pending.clone(), repo.clone())
        .await
        .is_err());
    assert!(router
        .reconcile(pending.clone(), repo.clone())
        .await
        .is_err());
    assert!(owner
        .reconcile(pending.clone(), repo.clone())
        .await
        .is_err());
    let client = f.configurations["A"].connect().await.unwrap();
    assert!(owner
        .resume_cancel(&client, &pending, "foreign-message", repo.clone())
        .await
        .is_err());
    client.close().await.unwrap();
    assert_eq!(frozen, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(count, mutations(&f).len());
}

#[tokio::test]
async fn missing_host_root_generation_refuses_every_retained_host_record() {
    for retained in [
        "target",
        "workspace",
        "intent",
        "allocation",
        "cleanup",
        "dependency",
        "control",
        "hold",
    ] {
        let (f, router, application, cp, k) = setup_async().await;
        application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "host-remnant"),
            )
            .await
            .unwrap();
        let repo = router.repository();
        let record = repo.get("host-remnant").await.unwrap().unwrap();
        let (target, policy) = repo
            .host_repository()
            .unwrap()
            .host_target("host-remnant".into())
            .await
            .unwrap();
        let mut context = f.ctx("A", "host_write", "host-remnant");
        context.source_runtime_id = Some("host-remnant".into());
        context.target_runtime_id = None;
        context.intent_id = "retained-host".into();
        let request = JointHostRequest::Write {
            path: "x".into(),
            content: b"retained".to_vec(),
            mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
            create_parents: false,
        };
        let _access = router
            .prepare_host_operation(context, record, request, repo.clone())
            .await
            .unwrap();
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        db.execute(
            "INSERT OR IGNORE INTO joint_host_cleanup VALUES('retained-host',NULL,'pending',0)",
            [],
        )
        .unwrap();
        db.execute("INSERT OR IGNORE INTO joint_host_dependencies VALUES('retained-host','retained-host',0)",[]).unwrap();
        for (kind, table) in [
            ("target", "joint_host_targets"),
            ("workspace", "joint_host_workspace"),
            ("intent", "joint_host_intents"),
            ("allocation", "joint_host_allocations"),
            ("cleanup", "joint_host_cleanup"),
            ("dependency", "joint_host_dependencies"),
        ] {
            if retained != kind {
                db.execute(&format!("DELETE FROM {table}"), []).unwrap();
            }
        }
        if retained != "hold" {
            db.execute("DELETE FROM joint_refs WHERE kind='host_hold'", [])
                .unwrap();
        }
        if retained != "control" {
            db.execute("UPDATE joint_operations SET request_json=json_set(request_json,'$.context.operation','retained_record') WHERE id='retained-host'",[]).unwrap();
        }
        db.execute(
            "DELETE FROM joint_host_roots WHERE binding_id=?1",
            [&k.root_binding.binding_id],
        )
        .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = mutations(&f).len();
        assert!(
            repo.host_repository()
                .unwrap()
                .register_host_target(target.clone(), policy.clone())
                .await
                .is_err(),
            "{retained}"
        );
        assert_eq!(
            before,
            owned_snapshot::database(&f.root.path().join("db")),
            "{retained}"
        );
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "new-after-remnant")
                )
                .await
                .is_err(),
            "{retained}"
        );
        assert_eq!(
            before,
            owned_snapshot::database(&f.root.path().join("db")),
            "{retained}"
        );
        assert_eq!(sent, mutations(&f).len(), "{retained}");
    }
}

#[tokio::test]
async fn published_load_replay_requires_complete_immutable_host_mapping() {
    let (f, router, application, cp, _k) = setup_async().await;
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "mapped-live"),
        )
        .await
        .unwrap();
    let repo = router.repository();
    let record = repo.get("mapped-live").await.unwrap().unwrap();
    let binding = repo
        .get_joint_binding(record.execution_backing.joint().unwrap().clone())
        .await
        .unwrap()
        .unwrap();
    let admission = repo
        .prepare_joint_operation(binding.creation.clone())
        .await
        .unwrap();
    let pending = repo
        .get_joint_operation(admission.clone())
        .await
        .unwrap()
        .operation;
    let original = binding.creation.publication_input.clone().unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    // Session lifecycle state and workspace write epochs may advance after publication.
    let mut advanced = record.clone();
    advanced.status = SessionStatus::Running;
    advanced.updated_at_ms += 1;
    db.execute(
        "UPDATE joint_sessions SET status='running',body=?1 WHERE runtime_id='mapped-live'",
        [serde_json::to_string(&advanced).unwrap()],
    )
    .unwrap();
    db.execute("UPDATE joint_host_workspace SET epoch=epoch+1,dirty=1,active_intent='later-writer',last_settled='previous-writer' WHERE binding_id=?1",[&admission.binding.binding_id]).unwrap();
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let sent = mutations(&f).len();
    let replayed = application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "mapped-live"),
        )
        .await
        .unwrap();
    assert_eq!(replayed.runtime_id, record.runtime_id);
    crate::candidate_load::reconcile(
        &f.configurations["A"],
        &f.startup("A").unwrap(),
        "fixture",
        pending.clone(),
        repo.clone(),
        3000,
    )
    .await
    .unwrap();
    repo.publish_joint_session(admission.clone(), original.clone())
        .await
        .unwrap();
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    for fault in [
        "DELETE FROM joint_host_targets WHERE runtime_id='mapped-live'",
        "UPDATE joint_host_targets SET target_json=json_set(target_json,'$.native_child_id','foreign') WHERE runtime_id='mapped-live'",
        "UPDATE joint_host_targets SET policy_json=json_set(policy_json,'$.max_file_bytes',1) WHERE runtime_id='mapped-live'",
        "DELETE FROM joint_host_workspace WHERE binding_id='loaded-binding-mapped-live'",
        "UPDATE joint_host_workspace SET generation=generation+1 WHERE binding_id='loaded-binding-mapped-live'",
        "DELETE FROM joint_host_roots",
    ] {
        let target: (String,String) = db.query_row("SELECT target_json,policy_json FROM joint_host_targets WHERE runtime_id='mapped-live'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        let workspace: (u64,u64,u32,Option<String>,Option<String>) = db.query_row("SELECT generation,epoch,dirty,active_intent,last_settled FROM joint_host_workspace WHERE binding_id='loaded-binding-mapped-live'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
        let roots: Vec<(String, u64)> = db
            .prepare("SELECT binding_id,generation FROM joint_host_roots")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        db.execute(fault, []).unwrap();
        let broken = owned_snapshot::database(&f.root.path().join("db"));
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "mapped-live")
                )
                .await
                .is_err(),
            "{fault}"
        );
        assert!(
            crate::candidate_load::reconcile(
                &f.configurations["A"],
                &f.startup("A").unwrap(),
                "fixture",
                pending.clone(),
                repo.clone(),
                3000
            )
            .await
            .is_err(),
            "{fault}"
        );
        assert!(
            repo.publish_joint_session(admission.clone(), original.clone())
                .await
                .is_err(),
            "{fault}"
        );
        assert_eq!(
            broken,
            owned_snapshot::database(&f.root.path().join("db")),
            "{fault}"
        );
        assert_eq!(sent, mutations(&f).len(), "{fault}");
        db.execute(
            "INSERT OR REPLACE INTO joint_host_targets VALUES('mapped-live',?1,?2)",
            rusqlite::params![target.0, target.1],
        )
        .unwrap();
        db.execute("INSERT OR REPLACE INTO joint_host_workspace VALUES('loaded-binding-mapped-live',?1,?2,?3,?4,?5)",rusqlite::params![workspace.0,workspace.1,workspace.2,workspace.3,workspace.4]).unwrap();
        for (binding, generation) in roots {
            db.execute(
                "INSERT OR REPLACE INTO joint_host_roots VALUES(?1,?2)",
                rusqlite::params![binding, generation],
            )
            .unwrap();
        }
    }
    let mut incomplete = pending;
    incomplete
        .request
        .candidate_load
        .as_mut()
        .unwrap()
        .backing_id = None;
    let before = owned_snapshot::database(&f.root.path().join("db"));
    assert!(crate::candidate_load::reconcile(
        &f.configurations["A"],
        &f.startup("A").unwrap(),
        "fixture",
        incomplete,
        repo.clone(),
        3000
    )
    .await
    .is_err());
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(sent, mutations(&f).len());
}
