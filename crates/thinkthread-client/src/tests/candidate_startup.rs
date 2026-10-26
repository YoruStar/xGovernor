use super::*;

async fn ready() -> (Fixture, Arc<ProfileRouter>, SessionApplication, String) {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let app = app(&f, &router, true);
    let saved = app
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    (f, router, app, saved.checkpoint_id)
}
fn trace(f: &Fixture) -> String {
    std::fs::read_to_string(&f.configurations["A"].base_environment["XG_TEST_TRACE"])
        .unwrap_or_default()
}
fn inputs(f: &Fixture) -> (PathBuf, PathBuf) {
    (
        f.configurations["A"].config_root.join("config.toml"),
        f.configurations["A"]
            .config_root
            .join("fixture-profile.toml"),
    )
}
fn recovery(f: &Fixture, p: ExecutionProfile) -> Result<Arc<ProfileRouter>, SessionDomainError> {
    let c = &f.configurations["A"];
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":c.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let revision = ProfileRevision::recover_root(p, &f.manifest("A"), c.clone(), create, 3000)?;
    ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision],
        "A".into(),
        true,
        f.clock.clone(),
    )
}

#[tokio::test]
async fn candidate_native_and_profile_constraints_refuse_before_connect() {
    let f = fixture();
    let config = f.configurations["A"].clone();
    let create: sdk::ThinkThreadCreateRequest = serde_json::from_value(json!({
        "agent":{"kind":"profile","name":"fixture"},
        "fs":config.fs_root,"agentArgs":["--config","/other/config.toml"]
    }))
    .unwrap();
    let before = trace(&f);
    assert!(
        ProfileRevision::root(load_profile(&f), &f.manifest("A"), config, create, 3000).is_err()
    );
    assert_eq!(before, trace(&f));
    let native_cases = [
        "[lsp]\nenabled=true\n[hooker]\ndefault=\"None\"\n",
        "[lsp]\nenabled=false\n",
        "[hooker]\nenabled=[]\n",
        "[hooker]\ndefault=\"All\"\n",
        "[hooker]\ndefault=\"None\"\nenabled=[\"x\"]\n",
        "[hooker]\ndefault=\"None\"\nplugins=[\"x\"]\n",
        "[hooker]\ndefault=\"None\"\ndisabled=[\"x\"]\n",
        "[hooker]\ndefault=\"None\"\ndisabled=[\"thinkthread_xiaoo_start\"]\n",
        "[hooker]\ndefault=\"None\"\n[[mcp.servers]]\nname=\"probe\"\ncommand=\"true\"\n",
        "[hooker]\ndefault=\"None\"\n[memory_automation]\nenabled=true\n",
    ];
    for (i, text) in native_cases.into_iter().enumerate() {
        let (f, router, application, cp) = ready().await;
        let (native, _) = inputs(&f);
        let original = std::fs::read(&native).unwrap();
        std::fs::write(&native, text).unwrap();
        let before = trace(&f);
        let rows = owned_snapshot::database(&f.root.path().join("db"));
        assert!(f.revision(load_profile(&f)).is_err(), "native {i}");
        assert!(application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert!(application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "bad")
            )
            .await
            .is_err());
        assert_eq!(before, trace(&f));
        assert_eq!(rows, owned_snapshot::database(&f.root.path().join("db")));
        std::fs::write(&native, original).unwrap();
        application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "restored"),
            )
            .await
            .unwrap();
        drop(router);
    }
    for case in [
        "agent",
        "extension",
        "--config",
        "--config=/x",
        "-c",
        "-c/x",
        "--mcp-config",
        "XIAOO_CONFIG_DIR",
        "XIAOO_CONFIG",
        "XIAOO_MCP_CONFIG",
    ] {
        let (f, router, application, cp) = ready().await;
        let (_, path) = inputs(&f);
        let original = std::fs::read_to_string(&path).unwrap();
        let text = match case {
            "agent" => original.replace("name=\"xiaoo\"", "name=\"other\""),
            "extension" => original.replace("thinkthread-extension-xiaoo", "other-extension"),
            key if key.starts_with("XIAOO_") => {
                format!("{original}\n[environment.child]\n{key}=\"/elsewhere\"\n")
            }
            arg => original.replace("args=[]", &format!("args=[{arg:?}]")),
        };
        std::fs::write(&path, text).unwrap();
        let before = trace(&f);
        let rows = owned_snapshot::database(&f.root.path().join("db"));
        assert!(f.revision(load_profile(&f)).is_err(), "{case}");
        assert!(application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert!(application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "bad")
            )
            .await
            .is_err());
        assert_eq!(before, trace(&f));
        assert_eq!(rows, owned_snapshot::database(&f.root.path().join("db")));
        std::fs::write(&path, original).unwrap();
        application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "restored"),
            )
            .await
            .unwrap();
        drop(router);
    }
}

#[tokio::test]
async fn effective_profile_must_match_declared_agent_and_extension() {
    let (f, _router, application, cp) = ready().await;
    control(
        &f,
        json!({"effective_profile":"schemaVersion=4\n[agent]\nname=\"other\"\n"}),
    );
    let before = mutations(&f).len();
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "mismatch")
        )
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
}

#[tokio::test]
async fn startup_input_changes_compensate_without_invalidating_candidate() {
    for action in ["restore", "backing_start", "live_fork", "live_start"] {
        for profile_file in [false, true] {
            let (f, router, application, cp) = ready().await;
            let (native, profile_path) = inputs(&f);
            let path = if profile_file { profile_path } else { native };
            let original = std::fs::read(&path).unwrap();
            let calls_before = mutations(&f).len();
            control(
                &f,
                json!({"rewrite_action":action,"rewrite_path":path,"rewrite_content":"invalid = ["}),
            );
            assert!(
                application
                    .load_checkpoint(
                        &SecurityContext::admin("operator"),
                        load_request(&cp, "interrupted")
                    )
                    .await
                    .is_err(),
                "{action}"
            );
            let starts = mutations(&f)
                .into_iter()
                .skip(calls_before)
                .filter(|v| v["method"] == "thinkthread.start")
                .count();
            assert_eq!(
                starts,
                match action {
                    "restore" => 0,
                    "live_start" => 2,
                    _ => 1,
                },
                "{action}"
            );
            assert!(router
                .repository()
                .get("interrupted")
                .await
                .unwrap()
                .is_none());
            let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
            let state: String = db
                .query_row("SELECT state FROM joint_candidates_v1", [], |r| r.get(0))
                .unwrap();
            assert_eq!(state, "available", "{action}");
            let rejected:u32=db.query_row("SELECT count(*) FROM joint_native_steps n,json_each(json_extract(n.outcome_json,'$.observations')) o WHERE json_extract(o.value,'$.result.startupInput.publish')=0",[],|r|r.get(0)).unwrap();
            assert!(rejected > 0);
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM joint_fences WHERE holder='load:interrupted'",
                    [],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
                0
            );
            std::fs::write(&path, original).unwrap();
            control(&f, json!({}));
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "retry"),
                )
                .await
                .unwrap();
        }
    }
    for action in ["fork", "start"] {
        for profile_file in [false, true] {
            let f = fixture();
            let router = f.router(profile(&f), true).unwrap();
            f.open(&router, "A", "source").await.unwrap();
            control(
                &f,
                json!({"rewrite_action":action,"rewrite_path":if profile_file {inputs(&f).1} else {inputs(&f).0},"rewrite_content":"changed = true"}),
            );
            assert!(app(&f, &router, true)
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err());
            let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
                    .get::<_, u32>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                    [],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
                0
            );
        }
    }
}

#[tokio::test]
async fn every_candidate_start_has_independent_input_evidence() {
    for native in [
        "[hooker]\ndefault=\"None\"\n",
        "[lsp]\nenabled=false\n[hooker]\ndefault=\"None\"\nenabled=[]\ndisabled=[]\nplugins=[]\n",
    ] {
        let f = fixture();
        std::fs::write(inputs(&f).0, native).unwrap();
        let router = f.router(load_profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        let cp = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap();
        application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp.checkpoint_id, "live"),
            )
            .await
            .unwrap();
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let mut stmt=db.prepare("SELECT outcome_json FROM joint_native_steps WHERE json_extract(intent_json,'$.method')='thinkthread.start' AND json_extract(intent_json,'$.journal') IS NOT NULL").unwrap();
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 3);
        for raw in rows {
            let o: JointNativeOutcome = serde_json::from_str(&raw).unwrap();
            for phase in ["before_start", "after_ready"] {
                assert!(
                    o.observations
                        .iter()
                        .any(|o| o.result["startupInput"]["phase"] == phase
                            && o.result["startupInput"]["publish"] == true),
                    "{raw}"
                );
            }
        }
    }
}

fn process_candidate(root: &std::path::Path) {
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
    input["load_runtime"] = json!("crashed-live");
    std::fs::write(root.join("input.json"), serde_json::to_vec(&input).unwrap()).unwrap();
}
fn kill_at(root: &std::path::Path, mode: &str, phase: &str, action: &str) {
    std::fs::write(
        root.join("crash.json"),
        serde_json::to_vec(&json!({"phase":phase,"action":action})).unwrap(),
    )
    .unwrap();
    let mut child = start_process(root, mode, true);
    let marker = root.join("crash.json.reached");
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(root.join(format!("{mode}.log"))).unwrap()
        );
        assert!(std::time::Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(std::process::Command::new("/bin/kill")
        .args(["-KILL", "--", &format!("-{}", child.id())])
        .status()
        .unwrap()
        .success());
    child.wait().unwrap();
    std::fs::remove_file(root.join("crash.json")).unwrap();
    std::fs::remove_file(marker).unwrap();
}
fn set_recovery(root: &std::path::Path, value: bool) {
    let path = root.join("input.json");
    let mut input: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    input["recovery_only"] = json!(value);
    std::fs::write(path, serde_json::to_vec(&input).unwrap()).unwrap();
}
#[test]
fn source_drift_recovery_survives_process_restarts_and_irrevocable_failure() {
    for (phase, action) in [
        ("response", "backing_start"),
        ("recorded", "live_start"),
        ("startup_publication", "live_capture"),
    ] {
        for changed in [
            "none",
            "native",
            "profile",
            "missing",
            "malformed",
            "policy",
        ] {
            let root = tempfile::tempdir().unwrap();
            process_candidate(root.path());
            kill_at(root.path(), "load", phase, action);
            let path = if changed == "profile" {
                root.path().join("A/config/fixture-profile.toml")
            } else {
                root.path().join("A/config/config.toml")
            };
            let original = std::fs::read(&path).unwrap();
            match changed {
                "none" => {}
                "missing" => std::fs::remove_file(&path).unwrap(),
                "malformed" => std::fs::write(&path, "x = [").unwrap(),
                "policy" => std::fs::write(&path, "[hooker]\ndefault=\"All\"\n").unwrap(),
                _ => std::fs::write(&path, "changed = true").unwrap(),
            }
            set_recovery(root.path(), true);
            if changed == "none" {
                wait_process(
                    root.path(),
                    start_process(root.path(), "resume", false),
                    "resume",
                );
            } else {
                // A second full-process failure happens after the durable decision,
                // before compensation. Restoring the source cannot undo that decision.
                kill_at(root.path(), "resume", "startup_rejected", action);
                std::fs::write(&path, &original).unwrap();
                wait_process(
                    root.path(),
                    start_process(root.path(), "resume", false),
                    "resume",
                );
            }
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            let published: u32 = db
                .query_row(
                    "SELECT count(*) FROM joint_sessions WHERE runtime_id='crashed-live'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(published, u32::from(changed == "none"), "{phase} {changed}");
            assert_eq!(
                db.query_row("SELECT state FROM joint_candidates_v1", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "available"
            );
            let mut stmt=db.prepare("SELECT operation_id FROM joint_native_steps WHERE intent_id='load:crashed-live'").unwrap();
            let ids = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let calls = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
            for id in ids {
                assert!(
                    calls
                        .lines()
                        .filter(|l| {
                            let v: Value = serde_json::from_str(l).unwrap();
                            v["params"]["operationId"] == id && v["method"] != "operation.get"
                        })
                        .count()
                        <= 1
                );
            }
            if changed != "none" {
                set_recovery(root.path(), false);
                let input_path = root.path().join("input.json");
                let mut input: Value =
                    serde_json::from_slice(&std::fs::read(&input_path).unwrap()).unwrap();
                input["load_runtime"] = json!("retry-live");
                std::fs::write(input_path, serde_json::to_vec(&input).unwrap()).unwrap();
                wait_process(
                    root.path(),
                    start_process(root.path(), "load", false),
                    "load",
                );
            }
        }
    }
}

#[tokio::test]
async fn recovery_state_refuses_each_ordinary_entry_without_affecting_normal_assembly() {
    let (f, normal, application, cp) = ready().await;
    let original = load_profile(&f);
    control(&f, json!({"drop_method":"thinkthread.start"}));
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "pending")
        )
        .await
        .is_err());
    let recovered = recovery(&f, original).unwrap();
    let repo = recovered.repository();
    let source = repo.get("source").await.unwrap().unwrap();
    let source_binding = repo
        .get_joint_binding(source.execution_backing.joint().unwrap().clone())
        .await
        .unwrap()
        .unwrap();
    let old_admission = repo
        .prepare_joint_operation(source_binding.creation)
        .await
        .unwrap();
    let noncandidate = repo
        .get_joint_operation(old_admission)
        .await
        .unwrap()
        .operation;
    let before = trace(&f);
    let snapshot = owned_snapshot::database(&f.root.path().join("db"));
    assert!(recovered
        .normalize(&SecurityContext::admin("operator"), &f.request())
        .await
        .is_err());
    let normalized = normal
        .normalize(&SecurityContext::admin("operator"), &f.request())
        .await
        .unwrap();
    assert!(recovered
        .open(
            f.ctx("A", "open", "new"),
            JointOpenInput {
                request: f.request(),
                normalized,
                capabilities: source.capabilities.clone()
            },
            repo.clone()
        )
        .await
        .is_err());
    let recover_app = app(&f, &recovered, true);
    assert!(recover_app
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert!(recover_app
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "forbidden")
        )
        .await
        .is_err());
    assert!(recovered
        .submit_turn(
            f.ctx("A", "turn", "source"),
            source.clone(),
            serde_json::from_value(json!({"runtime_id":"source","text":"new"})).unwrap(),
            "new".into(),
            repo.clone()
        )
        .await
        .is_err());
    assert!(recovered
        .cancel_turn(
            f.ctx("A", "cancel", "source"),
            source.clone(),
            None,
            repo.clone()
        )
        .await
        .is_err());
    for request in [
        JointHostRequest::Read { path: "x".into() },
        JointHostRequest::Write {
            path: "x".into(),
            content: b"x".to_vec(),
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
        assert!(recovered
            .prepare_host_operation(
                f.ctx("A", "host", "source"),
                source.clone(),
                request,
                repo.clone()
            )
            .await
            .is_err());
    }
    assert!(recovered
        .ensure_attached(&source, repo.clone())
        .await
        .is_err());
    assert!(recovered.check_alive(&source, repo.clone()).await.is_err());
    assert!(recovered
        .reconcile(noncandidate, repo.clone())
        .await
        .is_err());
    assert_eq!(before, trace(&f));
    assert_eq!(
        snapshot,
        owned_snapshot::database(&f.root.path().join("db"))
    );
    assert!(normal
        .check_alive(&source, normal.repository())
        .await
        .unwrap());
    assert!(normal
        .ensure_attached(&source, normal.repository())
        .await
        .is_ok());
    for pending in repo.pending_joint_operations().await.unwrap() {
        recovered.reconcile(pending, repo.clone()).await.unwrap();
    }
    assert!(repo.get("pending").await.unwrap().is_some());
}

#[tokio::test]
async fn recovery_assembly_requires_complete_existing_registration_and_intent_chain() {
    let f = fixture();
    let p = load_profile(&f);
    assert!(recovery(&f, p.clone()).is_err());
    let _registered = f.router(p.clone(), true).unwrap();
    assert!(recovery(&f, p).is_err()); // A configuration row alone grants no recovery authority.
    for sql in [
        "DELETE FROM execution_configurations WHERE revision='A'",
        "UPDATE execution_configurations SET digest='wrong' WHERE revision='A'",
        "UPDATE execution_configurations SET references_json='{}' WHERE revision='A'",
        "DELETE FROM joint_candidates_v1",
        "UPDATE joint_candidates_v1 SET verification_json=json_set(verification_json,'$.owner_intent_id','other')",
        "UPDATE joint_bindings SET creation_intent='other' WHERE creation_intent='load:pending'",
        "UPDATE joint_operations SET admission_json=json_set(admission_json,'$.binding.binding_id','other') WHERE id='load:pending'",
        "UPDATE joint_operations SET request_json=json_set(request_json,'$.context.configuration_revision','other') WHERE id='load:pending'",
    ] {
        let (f,normal,application,cp)=ready().await;let p=load_profile(&f);
        control(&f,json!({"drop_method":"thinkthread.start"}));
        assert!(application.load_checkpoint(&SecurityContext::admin("operator"),load_request(&cp,"pending")).await.is_err());
        let db=rusqlite::Connection::open(f.root.path().join("db")).unwrap();db.execute_batch("PRAGMA foreign_keys=OFF").unwrap();db.execute(sql,[]).unwrap();
        let before=trace(&f);let snapshot=owned_snapshot::database(&f.root.path().join("db"));
        assert!(recovery(&f,p).is_err(),"{sql}");
        assert_eq!(before,trace(&f));assert_eq!(snapshot,owned_snapshot::database(&f.root.path().join("db")));
        drop(normal);
    }
    for field in ["revision", "context", "manifest", "host", "agent"] {
        let (f, normal, application, cp) = ready().await;
        let mut p = load_profile(&f);
        control(&f, json!({"drop_method":"thinkthread.start"}));
        assert!(application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&cp, "pending")
            )
            .await
            .is_err());
        match field {
            "revision" => p.revision = "unregistered".into(),
            "context" => p.context_digest = "a".repeat(64),
            "manifest" => p.deployment_id = "other".into(),
            "host" => std::fs::write(&f.configurations["A"].host_executable, "changed").unwrap(),
            "agent" => p.candidate_startup.as_mut().unwrap().agent_sha256 = "a".repeat(64),
            _ => unreachable!(),
        }
        let before = trace(&f);
        let snapshot = owned_snapshot::database(&f.root.path().join("db"));
        assert!(recovery(&f, p).is_err(), "{field}");
        assert_eq!(before, trace(&f));
        assert_eq!(
            snapshot,
            owned_snapshot::database(&f.root.path().join("db"))
        );
        drop(normal);
    }
}

#[tokio::test]
async fn drift_with_unknown_effect_keeps_ownership_until_original_query_settles() {
    let (f, _normal, application, cp) = ready().await;
    let original = load_profile(&f);
    control(
        &f,
        json!({"drop_method":"thinkthread.start","gate_method":"operation.get"}),
    );
    let gate =
        PathBuf::from(f.configurations["A"].base_environment["XG_TEST_STATE"].clone() + ".gate");
    std::fs::write(&gate, b"hold query").unwrap();
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "unknown")
        )
        .await
        .is_err());
    let path = inputs(&f).0;
    let saved = std::fs::read(&path).unwrap();
    std::fs::write(&path, "broken = [").unwrap();
    let recovered =
        recovery_with_manifest(&f, original.clone(), original.candidate_startup.clone()).unwrap();
    let repo = recovered.repository();
    let before = mutations(&f).len();
    let pending = repo
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.admission.intent_id == "load:unknown")
        .unwrap();
    assert!(recovered.reconcile(pending, repo.clone()).await.is_err());
    assert_eq!(before, mutations(&f).len());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_fences WHERE holder='load:unknown'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        2
    );
    assert!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id='load:unknown' AND state!='released'",[],|r|r.get::<_,u32>(0)).unwrap()>0);
    std::fs::write(&path, saved).unwrap();
    control(&f, json!({}));
    std::fs::remove_file(&gate).unwrap();
    for pending in repo.pending_joint_operations().await.unwrap() {
        recovered.reconcile(pending, repo.clone()).await.unwrap();
    }
    assert!(repo.get("unknown").await.unwrap().is_none());
    assert_eq!(
        db.query_row("SELECT state FROM joint_candidates_v1", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "available"
    );
}

fn recovery_with_manifest(
    f: &Fixture,
    p: ExecutionProfile,
    startup: Option<CandidateStartupV1>,
) -> Result<Arc<ProfileRouter>, SessionDomainError> {
    let c = &f.configurations["A"];
    let mut manifest = f.manifest("A");
    manifest.candidate_startup = startup;
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":c.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let revision = ProfileRevision::recover_root(p, &manifest, c.clone(), create, 3000)?;
    ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision],
        "A".into(),
        true,
        f.clock.clone(),
    )
}

#[tokio::test]
async fn root_creation_seals_startup_evidence_and_refuses_later_requalification() {
    // The currently resolved Profile can become safe after an unsafe creation.
    // That change cannot grant candidate eligibility to the already sealed Root.
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    control(
        &f,
        json!({"effective_profile":"schemaVersion=4\n[agent]\nname=\"other\"\n"}),
    );
    f.open(&router, "A", "source").await.unwrap();
    control(&f, json!({}));
    let before = trace(&f);
    let rows = owned_snapshot::database(&f.root.path().join("db"));
    assert!(app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert_eq!(trace(&f), before);
    assert_eq!(rows, owned_snapshot::database(&f.root.path().join("db")));

    for field in [
        "missing",
        "verified",
        "declaration_digest",
        "binding",
        "generation",
        "create_operation_id",
        "create_digest",
        "profile",
    ] {
        let (f, router, application, cp) = ready().await;
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let raw: String = db
            .query_row(
                "SELECT outcome_json FROM joint_native_steps WHERE step='create'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut outcome: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(outcome["payload"]["rootStartup"]["verified"], true);
        if field == "missing" {
            outcome["payload"]
                .as_object_mut()
                .unwrap()
                .remove("rootStartup");
        } else {
            outcome["payload"]["rootStartup"][field] = json!("other");
        }
        db.execute(
            "UPDATE joint_native_steps SET outcome_json=?1 WHERE step='create'",
            [outcome.to_string()],
        )
        .unwrap();
        let before = trace(&f);
        let rows = owned_snapshot::database(&f.root.path().join("db"));
        assert!(
            application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err(),
            "{field}"
        );
        assert!(
            application
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request(&cp, "refused")
                )
                .await
                .is_err(),
            "{field}"
        );
        assert_eq!(trace(&f), before, "{field}");
        assert_eq!(
            rows,
            owned_snapshot::database(&f.root.path().join("db")),
            "{field}"
        );
        drop(router);
    }
}

#[tokio::test]
async fn root_creation_recovery_retains_only_the_original_profile_witness() {
    for recorded in [true, false] {
        let f = fixture();
        let router = f.router(load_profile(&f), true).unwrap();
        control(&f, json!({"drop_method":"thinkthread.create"}));
        assert!(f.open(&router, "A", "source").await.is_err());
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let raw: String = db
            .query_row(
                "SELECT outcome_json FROM joint_native_steps WHERE step='create'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut outcome: Value = serde_json::from_str(&raw).unwrap();
        let original = outcome["payload"]["rootStartup"].clone();
        assert_eq!(original["verified"], true);
        if recorded {
            let repo = router.repository();
            let pending = repo
                .pending_joint_operations()
                .await
                .unwrap()
                .into_iter()
                .find(|p| p.request.context.operation == "open")
                .unwrap();
            let (native, old) = pending
                .native
                .iter()
                .find(|(n, _)| n.step == "create")
                .unwrap();
            let mut stale = old.clone().unwrap();
            stale.payload.as_object_mut().unwrap().remove("rootStartup");
            repo.record_joint_native_result(
                pending.admission.clone(),
                native.step.clone(),
                native.operation_id.clone(),
                native.digest.clone(),
                stale,
            )
            .await
            .unwrap();
            let after = repo
                .get_joint_operation(pending.admission.clone())
                .await
                .unwrap();
            assert_eq!(
                after
                    .operation
                    .native
                    .iter()
                    .find(|(n, _)| n.step == "create")
                    .unwrap()
                    .1
                    .as_ref()
                    .unwrap()
                    .payload["rootStartup"],
                original
            );
            let mut changed = old.clone().unwrap();
            changed.payload["rootStartup"]["verified"] = json!(false);
            assert!(repo
                .record_joint_native_result(
                    pending.admission.clone(),
                    native.step.clone(),
                    native.operation_id.clone(),
                    native.digest.clone(),
                    changed
                )
                .await
                .is_err());
        }
        if !recorded {
            outcome["payload"]
                .as_object_mut()
                .unwrap()
                .remove("rootStartup");
            db.execute(
                "UPDATE joint_native_steps SET outcome_json=?1 WHERE step='create'",
                [outcome.to_string()],
            )
            .unwrap();
        }
        control(
            &f,
            json!({"effective_profile":"schemaVersion=4\n[agent]\nname=\"other\"\n"}),
        );
        let repo = router.repository();
        for pending in repo.pending_joint_operations().await.unwrap() {
            router.reconcile(pending, repo.clone()).await.unwrap();
        }
        let raw: String = db
            .query_row(
                "SELECT outcome_json FROM joint_native_steps WHERE step='create'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let saved: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            saved["payload"]["rootStartup"],
            if recorded { original } else { Value::Null }
        );
        assert_eq!(
            mutations(&f)
                .iter()
                .filter(|v| v["method"] == "thinkthread.create")
                .count(),
            1
        );
        control(&f, json!({}));
        let before = trace(&f);
        let result = app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await;
        assert_eq!(result.is_ok(), recorded);
        if !recorded {
            assert_eq!(trace(&f), before);
        }
    }
}

#[tokio::test]
async fn candidate_recovery_without_root_witness_compensates_original_work() {
    let (f, router, application, cp) = ready().await;
    control(&f, json!({"drop_method":"thinkthread.start"}));
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&cp, "old-root-load")
        )
        .await
        .is_err());
    let repo = router.repository();
    let pending = repo
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.request.candidate_load.is_some())
        .unwrap();
    let original_start = pending
        .native
        .iter()
        .find(|(n, _)| n.method == "thinkthread.start")
        .unwrap()
        .0
        .operation_id
        .clone();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    db.execute("UPDATE joint_native_steps SET outcome_json=json_remove(outcome_json,'$.payload.rootStartup') WHERE step='create'",[]).unwrap();
    control(&f, json!({}));
    let before = mutations(&f).len();
    router
        .reconcile(pending.clone(), repo.clone())
        .await
        .unwrap();
    assert_eq!(
        repo.get_joint_operation(pending.admission)
            .await
            .unwrap()
            .operation
            .stage,
        "compensated"
    );
    assert!(repo.get("old-root-load").await.unwrap().is_none());
    assert_eq!(
        db.query_row("SELECT state FROM joint_candidates_v1", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "available"
    );
    let calls = mutations(&f);
    assert!(calls.iter().skip(before).all(|v| !matches!(
        v["method"].as_str(),
        Some("thinkthread.start" | "thinkthread.fork" | "checkpoint.create")
    )));
    assert_eq!(
        calls
            .iter()
            .filter(|v| v["params"]["operationId"] == original_start)
            .count(),
        1
    );
    assert!(trace(&f).lines().any(|line| {
        let v: Value = serde_json::from_str(line).unwrap();
        v["method"] == "operation.get" && v["params"]["operationId"] == original_start
    }));
}
