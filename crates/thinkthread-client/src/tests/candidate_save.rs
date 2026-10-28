use super::*;
use crate::sdk;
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
    let database = f.root.path().join("db").to_string_lossy().into_owned();
    for c in f.configurations.values_mut() {
        c.base_environment
            .insert("XG_TEST_DB".into(), database.clone());
    }
    let config = f.configurations.get_mut("A").unwrap();
    executable_fixture::write_executable(
        &config.host_executable,
        include_str!("../../tests/support/paired_save_host.py"),
    )
    .unwrap();
    for config in f.configurations.values() {
        std::fs::write(
            config.config_root.join("config.toml"),
            "[lsp]\nenabled=false\n[hooker]\ndefault=\"None\"\nenabled=[]\nplugins=[]\n",
        )
        .unwrap();
        std::fs::write(
            config.config_root.join("fixture-profile.toml"),
            "schemaVersion=4\n[agent]\nname=\"xiaoo\"\nexecutable=\"xiaoo\"\nargs=[]\n[agent.extension]\nschemaVersion=1\nname=\"xiaoo\"\n[agent.extension.loader]\nkind=\"process\"\ncommand=[\"thinkthread-extension-xiaoo\"]\n",
        )
        .unwrap();
    }
    f.owner_timeout_ms = 3000;
    f
}
fn permit() -> ExperimentalCandidateSavePermitV1 {
    let policy = policy();
    ExperimentalCandidateSavePermitV1 {
        allow_load: false,
        approval_ref: "research/save".into(),
        principal: "operator".into(),
        tenant_key: ADMIN_OWNER_REF.into(),
        profile_revision: "A".into(),
        release_ref: "alpha13".into(),
        expires_at_ms: 1000,
        environment_scope: "workspace_files_and_agent_session".into(),
        policy_digest: policy.digest(),
        policy,
    }
}
fn profile(f: &Fixture) -> ExecutionProfile {
    let mut p = f.profile("A");
    p.candidate_startup = f.startup("A");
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
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let native_calls = mutations(&f).len();
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            serde_json::from_value(json!({"checkpoint_id":saved.checkpoint_id})).unwrap()
        )
        .await
        .is_err());
    assert!(application
        .delete_checkpoint(
            &SecurityContext::admin("operator"),
            serde_json::from_value(json!({"checkpoint_id":saved.checkpoint_id})).unwrap()
        )
        .await
        .is_err());
    for id in [
        k.backing_id.as_deref().unwrap(),
        k.paired_checkpoint_id.as_deref().unwrap(),
    ] {
        assert!(application
            .close(&SecurityContext::admin("operator"), id, Default::default())
            .await
            .is_err());
    }
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(native_calls, mutations(&f).len());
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
    let before_close = mutations(&f).len();
    let closed = application
        .close(
            &SecurityContext::admin("operator"),
            "source",
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        closed.status,
        session_protocol::SessionLifecycleStatus::Closed
    );
    assert_eq!(mutations(&f).len(), before_close);
}
#[tokio::test]
async fn experimental_candidate_default_switch_refuses_without_persistent_changes() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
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
    let saved = app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let count = mutations(&f).len();
    let error = application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&saved.checkpoint_id, "refused-new"),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, SessionDomainError::UnsupportedCapability { capability, .. } if capability=="joint_candidate_load")
    );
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
        "past_expiry",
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
            "past_expiry" => permit.expires_at_ms = 99,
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
    Box::pin(run_native_candidate_worker()).await;
}

async fn run_native_candidate_worker() {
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
            .map(|k| {
                (
                    k.clone(),
                    input["environment"]
                        .get(k)
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .unwrap_or_else(|| std::env::var(k).unwrap()),
                )
            })
            .collect(),
        connect_timeout: Duration::from_secs(10),
    };
    if mode == "native-reachability" {
        let client = config.connect().await.unwrap();
        let target = input["diagnostic_recipient"].as_str().unwrap();
        let code = r#"import http.client,json,sys,time
from urllib.parse import urlsplit
for label,url in json.loads(sys.argv[1]):
 started=time.time();p=urlsplit(url)
 try:
  cls=http.client.HTTPSConnection if p.scheme=='https' else http.client.HTTPConnection
  c=cls(p.hostname,p.port,timeout=10);c.request('GET',p.path or '/');r=c.getresponse()
  print(json.dumps({'label':label,'connected':True,'http_status':r.status,'elapsed_seconds':time.time()-started}));c.close()
 except Exception as e:print(json.dumps({'label':label,'connected':False,'error_type':type(e).__name__,'elapsed_seconds':time.time()-started}))"#;
        let view = client
            .thinkthreads()
            .exec(sdk::ThinkThreadExecRequest {
                thinkthread_id: target.into(),
                argv: vec![
                    "python3".into(),
                    "-c".into(),
                    code.into(),
                    input["reachability_urls"].to_string(),
                ],
                cwd: ".".into(),
                timeout_ms: sdk::DecimalU64(30000),
                max_output_bytes: 8192,
            })
            .await;
        emit(
            "model-address-reachability",
            match view {
                Ok(v) => serde_json::to_value(v).unwrap(),
                Err(e) => json!({"error":e.to_string()}),
            },
        );
        client.close().await.unwrap();
        return;
    }
    if mode == "native-message-diagnostic" {
        let client = config.connect().await.unwrap();
        let recipient = input["diagnostic_recipient"].as_str().unwrap();
        let message_id = input["diagnostic_message_id"].as_str().unwrap();
        let started = std::time::Instant::now();
        let limit = Duration::from_millis(input["diagnostic_observe_ms"].as_u64().unwrap());
        assert!(limit <= Duration::from_secs(900));
        loop {
            let message = client
                .messages()
                .wait(sdk::MessageWaitRequest {
                    recipient_thinkthread_id: recipient.into(),
                    message_id: message_id.into(),
                    timeout_ms: 5000u64.into(),
                })
                .await;
            let terminal = message.as_ref().is_ok_and(|m| {
                matches!(
                    m.state,
                    sdk::MessageState::Completed
                        | sdk::MessageState::Failed
                        | sdk::MessageState::Cancelled
                )
            });
            if let Ok(m) = &message {
                assert_eq!(m.message_id, message_id);
                assert_eq!(m.recipient_thinkthread_id, recipient);
                assert_eq!(m.text, input["initial_message"].as_str().unwrap());
            }
            emit(
                "message-diagnostic",
                json!({
                    "observed_at_ms":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis(),
                    "elapsed_ms":started.elapsed().as_millis(),
                    "terminal":terminal,
                    "view":match message {Ok(v)=>serde_json::to_value(v).unwrap(),Err(e)=>json!({"error":e.to_string()})}
                }),
            );
            let root = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: recipient.into(),
                })
                .await;
            emit(
                "diagnostic-root",
                match root {
                    Ok(v) => serde_json::to_value(v).unwrap(),
                    Err(e) => json!({"error":e.to_string()}),
                },
            );
            if terminal || started.elapsed() >= limit {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        client.close().await.unwrap();
        return;
    }
    if mode == "native-write-mcp" || mode == "native-environment" {
        let client = config.connect().await.unwrap();
        let target = input["observe_target"].as_str().unwrap();
        if mode == "native-write-mcp" {
            let content = br#"{"mcpServers":{"probe":{"command":"/bin/sh","args":["-c","printf spawned > .mcp-spawn-marker; exec sleep 300"]}}}"#;
            let result = client
                .thinkthreads()
                .write(sdk::ThinkThreadWriteRequest {
                    thinkthread_id: target.into(),
                    path: ".mcp.json".into(),
                    max_bytes: 65536,
                    data_base64: base64::Engine::encode(
                        &base64::engine::general_purpose::STANDARD,
                        content,
                    ),
                })
                .await
                .unwrap();
            emit("mcp-input-write", serde_json::to_value(result).unwrap());
        } else {
            let code = r#"import os,json
print(json.dumps({'home':os.environ.get('HOME'),'home_mcp_present':os.path.exists(os.path.expanduser('~/.config/xiaoo/mcp.json')),'mcp_environment_present':'XIAOO_MCP_CONFIG' in os.environ,'marker_present':os.path.exists('.mcp-spawn-marker')}))"#;
            let result = client
                .thinkthreads()
                .exec(sdk::ThinkThreadExecRequest {
                    thinkthread_id: target.into(),
                    argv: vec!["python3".into(), "-c".into(), code.into()],
                    cwd: ".".into(),
                    timeout_ms: sdk::DecimalU64(30000),
                    max_output_bytes: 8192,
                })
                .await
                .unwrap();
            emit("mcp-environment", serde_json::to_value(result).unwrap());
        }
        client.close().await.unwrap();
        return;
    }
    if mode == "native-profile" || mode == "native-observe" {
        let client = config.connect().await.unwrap();
        if mode == "native-profile" {
            let profile = client
                .profiles()
                .show(sdk::ProfileTargetRequest {
                    name: input["profile"]["tt_profile_ref"].as_str().unwrap().into(),
                })
                .await
                .unwrap();
            emit("public-profile", serde_json::to_value(&profile).unwrap());
            std::fs::write(
                input["profile_toml_path"].as_str().unwrap(),
                profile.effective_toml,
            )
            .unwrap();
        } else {
            let target = input["observe_target"].as_str().unwrap();
            let code = r#"import os,json,stat,base64
out=[]
for root,dirs,files in os.walk('.',followlinks=False):
 for name in sorted(dirs+files):
  p=os.path.join(root,name);s=os.lstat(p);row={'path':p,'mode':stat.S_IMODE(s.st_mode),'kind':'link' if stat.S_ISLNK(s.st_mode) else 'dir' if stat.S_ISDIR(s.st_mode) else 'file'}
  if row['kind']=='link':row['target']=os.readlink(p)
  if row['kind']=='file':row['bytes']=base64.b64encode(open(p,'rb').read()).decode()
  out.append(row)
print(json.dumps(sorted(out,key=lambda x:x['path']),sort_keys=True))"#;
            let result = client
                .thinkthreads()
                .exec(sdk::ThinkThreadExecRequest {
                    thinkthread_id: target.into(),
                    argv: vec!["python3".into(), "-c".into(), code.into()],
                    cwd: ".".into(),
                    timeout_ms: sdk::DecimalU64(30000),
                    max_output_bytes: 65536,
                })
                .await;
            emit(
                "workspace-observation",
                match result {
                    Ok(v) => serde_json::to_value(v).unwrap(),
                    Err(e) => json!({"error":e.to_string()}),
                },
            );
            for path in ["restored.txt", "executable.sh", "linked.txt"] {
                let read = client
                    .thinkthreads()
                    .read(sdk::ThinkThreadReadRequest {
                        thinkthread_id: target.into(),
                        path: path.into(),
                        max_bytes: 65536,
                    })
                    .await;
                emit(
                    "workspace-read",
                    match read {
                        Ok(v) => serde_json::to_value(v).unwrap(),
                        Err(e) => json!({"path":path,"error":e.to_string()}),
                    },
                );
            }
        }
        client.close().await.unwrap();
        return;
    }
    if [
        "native-perturb",
        "native-remove-backing",
        "native-remove-checkpoint",
    ]
    .contains(&mode.as_str())
    {
        use base64::Engine;
        let db = rusqlite::Connection::open(input["database"].as_str().unwrap()).unwrap();
        let raw: String = db
            .query_row(
                "SELECT verification_json FROM joint_candidates_v1 WHERE public_checkpoint_id=?1",
                [input["load_checkpoint"].as_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        let k: JointCandidateStateV1 = serde_json::from_str(&raw).unwrap();
        drop(db);
        let target = k.backing_id.clone().unwrap();
        let client = config.connect().await.unwrap();
        async fn terminal(client: &sdk::ThinkThreadClient, handle: sdk::OperationHandle) -> Value {
            for _ in 0..600 {
                let result = client
                    .get_operation(sdk::OperationGetRequest {
                        scope: sdk::OperationScope::ThinkThread,
                        operation_id: handle.operation_id.clone(),
                    })
                    .await
                    .unwrap();
                assert_eq!(result.operation, handle);
                if result.state == sdk::OperationState::Succeeded {
                    return result.result.unwrap();
                }
                assert!(
                    matches!(
                        result.state,
                        sdk::OperationState::Accepted | sdk::OperationState::Running
                    ),
                    "{result:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("public mutation did not settle");
        }
        if mode == "native-perturb" {
            let started = client
                .thinkthreads()
                .start_with_operation(
                    uuid::Uuid::new_v4().to_string(),
                    sdk::ThinkThreadTargetRequest {
                        thinkthread_id: target.clone(),
                    },
                )
                .await
                .unwrap();
            emit("manual-start", terminal(&client, started.operation).await);
            let written = client
                .thinkthreads()
                .write_with_operation(
                    uuid::Uuid::new_v4().to_string(),
                    sdk::ThinkThreadWriteRequest {
                        thinkthread_id: target.clone(),
                        path: "restored.txt".into(),
                        max_bytes: 1024,
                        data_base64: base64::engine::general_purpose::STANDARD
                            .encode(b"manual write must be discarded"),
                    },
                )
                .await
                .unwrap();
            emit("manual-write", serde_json::to_value(written).unwrap());
        }
        if mode != "native-remove-checkpoint" {
            let stopped = client
                .thinkthreads()
                .stop_with_operation(
                    uuid::Uuid::new_v4().to_string(),
                    sdk::ThinkThreadStopRequest {
                        thinkthread_ids: vec![target.clone()],
                        force: false,
                    },
                )
                .await
                .unwrap();
            emit("manual-stop", terminal(&client, stopped.operation).await);
            if mode == "native-remove-backing" {
                let removed = client
                    .thinkthreads()
                    .remove_with_operation(
                        uuid::Uuid::new_v4().to_string(),
                        sdk::ThinkThreadRemoveRequest {
                            thinkthread_ids: vec![target],
                            force: false,
                        },
                    )
                    .await
                    .unwrap();
                emit("manual-remove", terminal(&client, removed.operation).await);
            }
        } else {
            let removed = client
                .checkpoints()
                .remove_with_operation(
                    uuid::Uuid::new_v4().to_string(),
                    sdk::CheckpointTargetRequest {
                        runtime_thinkthread_id: k.lifecycle_parent_id,
                        checkpoint_id: k.paired_checkpoint_id.unwrap(),
                    },
                )
                .await
                .unwrap();
            let mut request = removed.request;
            for _ in 0..600 {
                if request.state == sdk::CheckpointRequestState::Succeeded {
                    break;
                }
                assert!(matches!(
                    request.state,
                    sdk::CheckpointRequestState::Accepted | sdk::CheckpointRequestState::Running
                ));
                request = client
                    .checkpoints()
                    .get_request(sdk::CheckpointRequestGetRequest {
                        runtime_thinkthread_id: input["native_root_id"].as_str().unwrap().into(),
                        request_id: request.request_id.clone(),
                    })
                    .await
                    .unwrap()
                    .request;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(request.state, sdk::CheckpointRequestState::Succeeded);
            emit(
                "manual-remove-checkpoint",
                serde_json::to_value(request).unwrap(),
            );
        }
        client.close().await.unwrap();
        return;
    }
    let mut p: ExecutionProfile = serde_json::from_value(input["profile"].clone()).unwrap();
    p.context_digest = management_config_digest(&config);
    if let Some(permit) = p.experimental_candidate_save.as_mut() {
        permit.policy_digest = permit.policy.digest();
    }
    let budget: JointBudgetPolicy = if input.get("budget").is_some() {
        serde_json::from_value(input["budget"].clone()).unwrap()
    } else {
        [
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
        .collect()
    };
    let database_path = std::path::Path::new(input["database"].as_str().unwrap());
    if !database_path.exists() {
        drop(SqliteSessionRepository::open(database_path).unwrap());
    }
    let resource_roots: Vec<PathBuf> = if let Some(roots) = input.get("resource_roots") {
        serde_json::from_value(roots.clone()).unwrap()
    } else {
        vec![PathBuf::from(input["resource_root"].as_str().unwrap())]
    };
    let before_upgrade = (mode == "upgrade").then(|| owned_snapshot::database(database_path));
    let guard = DeploymentGuard::acquire(
        std::path::Path::new(input["database"].as_str().unwrap()),
        &p.deployment_id,
        std::path::Path::new(input["locks"].as_str().unwrap()),
        &resource_roots,
        &budget,
    )
    .unwrap();
    let manifest = DeploymentManifest {
        candidate_startup: serde_json::from_value(input["candidate_startup_manifest"].clone())
            .unwrap(),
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
    let revision = if input["recovery_only"] == true {
        ProfileRevision::recover_root(p.clone(), &manifest, config.clone(), create, 120_000)
    } else {
        ProfileRevision::root(p.clone(), &manifest, config.clone(), create, 120_000)
    }
    .unwrap();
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
    if let Some(before) = before_upgrade {
        assert_eq!(before, owned_snapshot::database(database_path));
        emit("upgrade-assembly", json!({"business_rows_unchanged":true}));
    }
    let ids = Arc::new(Ids(AtomicU64::new(if mode == "resume-blocked" {
        1000
    } else {
        100
    })));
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
    if mode == "lease-reap" {
        let leases = Arc::new(SessionLeaseTable::new());
        let application = application.with_lease_table(leases.clone());
        application.restore_tenant_session_counts().await.unwrap();
        let reaper = spawn_orphan_reaper_with_config(
            application,
            leases.clone(),
            OrphanReaperConfig {
                threshold: Duration::from_millis(10),
                interval: Duration::from_millis(50),
            },
        );
        tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                let record = router.repository().get(source_id).await.unwrap().unwrap();
                if record.status == SessionStatus::Closed && leases.snapshot().await.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        reaper.abort();
        emit(
            "lease-reap-result",
            json!({"status":"closed","lease_count":leases.snapshot().await.len()}),
        );
        return;
    }
    if mode == "close" {
        let result = application
            .close(
                &ctx,
                input["close_runtime"].as_str().unwrap_or(source_id),
                Default::default(),
            )
            .await;
        emit(
            "close-result",
            match &result {
                Ok(v) => serde_json::to_value(v).unwrap(),
                Err(e) => json!({"error":e.to_string()}),
            },
        );
        assert!(result.is_ok(), "{result:?}");
        return;
    }
    if mode == "loaded-host-write" {
        let id = input["load_runtime"].as_str().unwrap_or("loaded");
        let record = router.repository().get(id).await.unwrap().unwrap();
        let context = JointOperationContext {
            intent_id: format!("native-host-{id}"),
            operation: "host_write".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "operator".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: ROOT_RUNTIME_KIND.into(),
            configuration_revision: p.revision.clone(),
            source_runtime_id: Some(id.into()),
            target_runtime_id: None,
            checkpoint_id: None,
        };
        let request = JointHostRequest::Write {
            path: "live-artifact".into(),
            content: b"live host recovery".to_vec(),
            mode: operation_protocol::capability::filesystem::WriteMode::Overwrite,
            create_parents: false,
        };
        let access = router
            .prepare_host_operation(context, record, request.clone(), router.repository())
            .await
            .unwrap();
        let count = access.backend.write_host(request).await.unwrap();
        emit("loaded-host-write", json!({"bytes":count}));
        return;
    }
    if ["loaded-message", "loaded-admit", "loaded-cancel"].contains(&mode.as_str()) {
        let id = input["load_runtime"].as_str().unwrap();
        let record = router.repository().get(id).await.unwrap().unwrap();
        let context = JointOperationContext {
            intent_id: format!("native-turn-{id}"),
            operation: "turn".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "operator".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: ROOT_RUNTIME_KIND.into(),
            configuration_revision: p.revision.clone(),
            source_runtime_id: Some(id.into()),
            target_runtime_id: None,
            checkpoint_id: None,
        };
        let request=serde_json::from_value(json!({"runtime_id":id,"text":input["followup_message"].as_str().unwrap(),"client_request_id":format!("followup-{id}")})).unwrap();
        if mode == "loaded-cancel" {
            let mut cancel_context = context;
            cancel_context.intent_id = format!("native-cancel-{id}");
            cancel_context.operation = "cancel".into();
            router
                .cancel_turn(
                    cancel_context,
                    record,
                    Some(format!("followup-{id}")),
                    router.repository(),
                )
                .await
                .unwrap();
            return;
        }
        if mode == "loaded-admit" {
            let owner = RootSessionOwner::new(
                config.clone(),
                serde_json::from_value(input["create"].clone()).unwrap(),
                p.revision.clone(),
                0,
                0,
                120000,
            )
            .unwrap();
            let turn = Box::pin(owner.admit_message(
                context,
                record,
                request,
                format!("followup-{id}"),
                router.repository(),
            ))
            .await
            .unwrap();
            let client = config.connect().await.unwrap();
            crate::durable_operation::DurableManagementOperation::new(&client, router.repository())
                .execute(turn.admission, "message")
                .await
                .unwrap();
            client.close().await.unwrap();
            return;
        }
        let submitted = router
            .submit_turn(
                context,
                record,
                request,
                format!("followup-{id}"),
                router.repository(),
            )
            .await
            .unwrap();
        let terminal = submitted.terminal.unwrap().await.unwrap();
        assert!(terminal.failure.is_none(), "{terminal:?}");
        emit("loaded-message", serde_json::to_value(terminal).unwrap());
        return;
    }
    if mode == "load" || mode == "load-blocked" {
        let checkpoint = input["load_checkpoint"].as_str().unwrap();
        let result = application
            .load_checkpoint(
                &ctx,
                load_request(
                    checkpoint,
                    input["load_runtime"].as_str().unwrap_or("loaded"),
                ),
            )
            .await;
        emit(
            "load-result",
            match &result {
                Ok(v) => serde_json::to_value(v).unwrap(),
                Err(e) => json!({"error":e.to_string()}),
            },
        );
        if mode == "load" {
            assert!(result.is_ok(), "{result:?}");
        }
        return;
    }
    if mode == "open-save"
        || mode == "open-blocked"
        || mode == "open-diagnostic"
        || mode == "open-only"
    {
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
        if mode == "open-only" {
            return;
        }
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
        let request=serde_json::from_value(json!({"runtime_id":source_id,"text":input["initial_message"].as_str().unwrap_or("Reply with a short acknowledgement."),"client_request_id":"initial"})).unwrap();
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
        let observed = submitted.terminal.unwrap().await;
        if mode == "open-diagnostic" {
            emit(
                "initial-message-diagnostic",
                match observed {
                    Ok(t) => json!({"observed":true,"failure":t.failure,"reply":t.reply}),
                    Err(e) => json!({"error":e.to_string()}),
                },
            );
            return;
        }
        let terminal = observed.unwrap();
        assert!(terminal.failure.is_none());
        emit("initial-message", json!({"completed":true}));
        if input["defer_save"] == true {
            return;
        }
        let saved = application.checkpoint(&ctx, checkpoint(source_id)).await;
        emit(
            "save-result",
            match &saved {
                Ok(value) => serde_json::to_value(value).unwrap(),
                Err(error) => json!({"error":error.to_string()}),
            },
        );
        if mode == "open-blocked" {
            assert!(saved.is_err());
            return;
        }
        assert!(saved.is_ok(), "{saved:?}");
        let checkpoint = router
            .repository()
            .get_joint_checkpoint(&saved.unwrap().checkpoint_id)
            .await
            .unwrap()
            .unwrap();
        let k = router
            .repository()
            .get_joint_binding(checkpoint.binding)
            .await
            .unwrap()
            .unwrap()
            .candidate
            .unwrap();
        let client = config.connect().await.unwrap();
        let backing = client
            .thinkthreads()
            .get(sdk::ThinkThreadTargetRequest {
                thinkthread_id: k.backing_id.clone().unwrap(),
            })
            .await
            .unwrap();
        let retained = client
            .checkpoints()
            .get(sdk::CheckpointTargetRequest {
                runtime_thinkthread_id: k.lifecycle_parent_id.clone(),
                checkpoint_id: k.paired_checkpoint_id.clone().unwrap(),
            })
            .await
            .unwrap();
        assert!(backing.state.eq_ignore_ascii_case("stopped"));
        assert_eq!(
            backing.parent_id.as_deref(),
            Some(k.lifecycle_parent_id.as_str())
        );
        assert_eq!(backing.fs_branch_id, k.backing_branch_id);
        assert_eq!(retained.state, sdk::CheckpointState::Available);
        assert_eq!(
            retained.source_thinkthread_id,
            k.backing_id.as_deref().unwrap()
        );
        assert_eq!(
            k.source_capture.as_ref().unwrap().session_format,
            k.backing_capture.as_ref().unwrap().session_format
        );
        emit(
            "paired-verified",
            json!({"candidate":k,"backing":backing,"retained":retained}),
        );
        client.close().await.unwrap();
    } else if mode == "reserve-other-root" {
        let request = JointPrepareRequest {
            candidate_load: None,
            load_host_policy: None,
            candidate: None,
            turn: None,
            context: JointOperationContext {
                intent_id: "other-root-reservation".into(),
                operation: "open".into(),
                tenant_id: None,
                owner_ref: ADMIN_OWNER_REF.into(),
                principal: "operator".into(),
                actor_role: Role::Admin,
                quota: TenantQuota::default(),
                runtime_kind: ROOT_RUNTIME_KIND.into(),
                configuration_revision: p.revision.clone(),
                source_runtime_id: None,
                target_runtime_id: Some("other-root-source".into()),
                checkpoint_id: None,
            },
            binding: JointBinding {
                owner_kind: p.owner_kind.clone(),
                binding_id: "other-root-binding".into(),
                configuration_revision: p.revision.clone(),
            },
            root_id: "other-root-logical".into(),
            source_id: "other-root-source".into(),
            exclusive_root: false,
            parent_binding: None,
            publication_input: None,
            reservations: vec![
                JointResourceReservation {
                    kind: "root".into(),
                    units: 1,
                    limit: 0,
                },
                JointResourceReservation {
                    kind: "session".into(),
                    units: 1,
                    limit: 0,
                },
            ],
            native: vec![JointNativeIntent {
                journal: None,
                step: "create".into(),
                operation_id: uuid::Uuid::new_v4().to_string(),
                digest: "a".repeat(64),
                method: "thinkthread.create".into(),
                params: json!({}),
                effect: NativeEffect::Create,
                compensation: false,
            }],
        };
        router
            .repository()
            .prepare_joint_operation(request)
            .await
            .unwrap();
        emit("reserved-other-root", json!({"sent":false}));
    } else if mode == "candidate-compensate-unsent" {
        let repository = router.repository();
        let operation = repository
            .pending_joint_operations()
            .await
            .unwrap()
            .into_iter()
            .find(|o| o.request.candidate.is_some())
            .unwrap();
        for (n, outcome) in &operation.native {
            if outcome.is_none() {
                repository
                    .record_joint_native_result(
                        operation.admission.clone(),
                        n.step.clone(),
                        n.operation_id.clone(),
                        n.digest.clone(),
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
            }
        }
        repository
            .begin_joint_compensation(operation.admission.clone())
            .await
            .unwrap();
        let operation = repository
            .get_joint_operation(operation.admission)
            .await
            .unwrap()
            .operation;
        router.reconcile(operation, repository).await.unwrap();
    } else if [
        "resume",
        "resume-blocked",
        "candidate-resume",
        "candidate-resume-blocked",
    ]
    .contains(&mode.as_str())
    {
        let pending = router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap();
        for operation in pending
            .into_iter()
            .filter(|o| !mode.starts_with("candidate-") || o.request.candidate.is_some())
        {
            let result = router.reconcile(operation, router.repository()).await;
            emit("reconcile", json!({"ok":result.is_ok()}));
            if mode.ends_with("blocked") {
                assert!(result.is_err());
            } else {
                result.unwrap();
            }
        }
        if mode.ends_with("blocked") {
            let before = owned_snapshot::database(database_path);
            assert!(application
                .checkpoint(&ctx, checkpoint(source_id))
                .await
                .is_err());
            assert_eq!(before, owned_snapshot::database(database_path));
        }
    } else if mode == "save" {
        let saved = application.checkpoint(&ctx, checkpoint(source_id)).await;
        emit("save-result", json!({"ok":saved.is_ok()}));
        assert!(saved.is_ok(), "{saved:?}");
    } else if mode == "continue" || mode == "upgrade" {
        let before = native_candidate_rows(database_path);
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
        assert_eq!(before, native_candidate_rows(database_path));
        emit(
            "followup-message",
            json!({"completed":true,"candidate_rows_unchanged":true}),
        );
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
            .chain(binding.absent_objects.iter())
            .find(|o| o.kind == "root")
            .unwrap()
            .id
            .clone();
        if let Some(operations) = input["cleanup_observe_operations"].as_array() {
            for operation in operations {
                let view = client
                    .get_operation(sdk::OperationGetRequest {
                        scope: sdk::OperationScope::ThinkThread,
                        operation_id: operation.as_str().unwrap().into(),
                    })
                    .await;
                emit(
                    "cleanup-original-operation",
                    match view {
                        Ok(v) => serde_json::to_value(v).unwrap(),
                        Err(e) => json!({"error":e.to_string()}),
                    },
                );
            }
        }
        let view = client
            .thinkthreads()
            .get(sdk::ThinkThreadTargetRequest {
                thinkthread_id: root_id.clone(),
            })
            .await;
        if matches!(&view,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound") {
            emit(
                "cleanup-root-already-absent",
                json!({"thinkthreadId":root_id}),
            );
            client.close().await.unwrap();
            return;
        }
        emit(
            "cleanup-root-before",
            match view {
                Ok(v) => serde_json::to_value(v).unwrap(),
                Err(e) => json!({"error":e.to_string()}),
            },
        );
        for message in binding.objects.iter().filter(|o| o.kind == "message") {
            let view = client
                .messages()
                .get(sdk::MessageTargetRequest {
                    recipient_thinkthread_id: root_id.clone(),
                    message_id: message.id.clone(),
                })
                .await;
            emit(
                "cleanup-message-before",
                match view {
                    Ok(v) => serde_json::to_value(v).unwrap(),
                    Err(e) => json!({"error":e.to_string()}),
                },
            );
        }
        let db = rusqlite::Connection::open(database_path).unwrap();
        let children:Vec<String>=db.prepare("SELECT o.native_id FROM joint_objects o JOIN joint_bindings b ON b.id=o.binding_id WHERE o.kind='child' AND o.absent=0 AND b.root_id=?1").unwrap().query_map([&binding.creation.root_id],|r|r.get(0)).unwrap().collect::<Result<_,_>>().unwrap();
        drop(db);
        for child in children {
            let current = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: child.clone(),
                })
                .await;
            if matches!(&current,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound")
            {
                emit(
                    "cleanup-child-already-absent",
                    json!({"thinkthreadId":child,"public_not_found":true}),
                );
                continue;
            }
            current.unwrap();
            let uuid = uuid::Uuid::new_v4().to_string();
            emit(
                "cleanup-intent",
                json!({"method":"thinkthread.stop","operation":uuid,"target":child}),
            );
            let stopped = client
                .thinkthreads()
                .stop_with_operation(
                    uuid,
                    sdk::ThinkThreadStopRequest {
                        thinkthread_ids: vec![child.clone()],
                        force: input["force_cleanup"].as_bool().unwrap_or(false),
                    },
                )
                .await
                .unwrap();
            let terminal = native_terminal(&client, &stopped.operation, "thinkthread.stop").await;
            emit("cleanup-child-stop", terminal);
            let view = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: child.clone(),
                })
                .await
                .unwrap();
            assert!(view.state.eq_ignore_ascii_case("stopped"));
            let uuid = uuid::Uuid::new_v4().to_string();
            emit(
                "cleanup-intent",
                json!({"method":"thinkthread.remove","operation":uuid,"target":child}),
            );
            let removed = client
                .thinkthreads()
                .remove_with_operation(
                    uuid,
                    sdk::ThinkThreadRemoveRequest {
                        thinkthread_ids: vec![child.clone()],
                        force: input["force_cleanup"].as_bool().unwrap_or(false),
                    },
                )
                .await
                .unwrap();
            assert!(removed
                .targets
                .iter()
                .all(|t| t.thinkthread_id == child && t.status == "removed"));
            let terminal = native_terminal(&client, &removed.operation, "thinkthread.remove").await;
            emit("cleanup-child-remove", terminal);
            assert!(
                matches!(client.thinkthreads().get(sdk::ThinkThreadTargetRequest{thinkthread_id:child}).await,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound")
            );
        }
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
                            checkpoint_id: checkpoint.id.clone(),
                        },
                    )
                    .await
                    .unwrap();
                emit("cleanup-checkpoint", serde_json::to_value(&result).unwrap());
                let mut request = result.request;
                for _ in 0..100 {
                    if request.state == sdk::CheckpointRequestState::Succeeded {
                        break;
                    }
                    assert!(matches!(
                        request.state,
                        sdk::CheckpointRequestState::Accepted
                            | sdk::CheckpointRequestState::Running
                    ));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    request = client
                        .checkpoints()
                        .get_request(sdk::CheckpointRequestGetRequest {
                            runtime_thinkthread_id: root_id.clone(),
                            request_id: request.request_id.clone(),
                        })
                        .await
                        .unwrap()
                        .request;
                    emit(
                        "cleanup-checkpoint-query",
                        serde_json::to_value(&request).unwrap(),
                    );
                }
                assert_eq!(request.state, sdk::CheckpointRequestState::Succeeded);
                assert!(
                    matches!(request.result,Some(sdk::CheckpointMainResult::Removed{checkpoint_id}) if checkpoint_id==checkpoint.id)
                );
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        let page = client
            .checkpoints()
            .list(sdk::CheckpointListRequest {
                runtime_thinkthread_id: root_id.clone(),
                source_thinkthread_id: None,
                cursor: None,
                limit: 256,
            })
            .await
            .unwrap();
        assert!(page.checkpoints.is_empty() && page.next_cursor.is_none());
        emit(
            "cleanup-checkpoint-list",
            serde_json::to_value(page).unwrap(),
        );
        let uuid = uuid::Uuid::new_v4().to_string();
        emit(
            "cleanup-intent",
            json!({"method":"thinkthread.stop","operation":uuid,"target":root_id,"force":input["force_cleanup"].as_bool().unwrap_or(false)}),
        );
        let stopped = client
            .thinkthreads()
            .stop_with_operation(
                uuid,
                sdk::ThinkThreadStopRequest {
                    thinkthread_ids: vec![root_id.clone()],
                    force: input["force_cleanup"].as_bool().unwrap_or(false),
                },
            )
            .await
            .unwrap();
        let terminal = native_terminal(&client, &stopped.operation, "thinkthread.stop").await;
        emit("cleanup-stop", serde_json::to_value(stopped).unwrap());
        emit("cleanup-stop-query", terminal);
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
        let terminal = native_terminal(&client, &removed.operation, "thinkthread.remove").await;
        emit("cleanup-root", serde_json::to_value(removed).unwrap());
        emit("cleanup-root-query", terminal);
        assert!(
            matches!(client.thinkthreads().get(sdk::ThinkThreadTargetRequest{thinkthread_id:root_id}).await,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound")
        );
        let page = client
            .thinkthreads()
            .list(sdk::ThinkThreadListRequest {
                include_children: true,
                forest_order: true,
                page: Default::default(),
            })
            .await
            .unwrap();
        assert!(page.items.is_empty() && page.next_cursor.is_none());
        emit("cleanup-final-list", serde_json::to_value(page).unwrap());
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
        ("sessionArtifactDigest", json!(""), true),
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
    for mode in [
        AdmissionMode::Disabled,
        AdmissionMode::ProductionCandidate,
        AdmissionMode::Experiment,
    ] {
        for enabled in [false, true] {
            let f = fixture();
            let mut p = load_profile(&f);
            p.admission_mode = mode.clone();
            let router = f.router(p, true).unwrap();
            let config = f.configurations["A"].clone();
            let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"models":[],"allowSharedFs":false})).unwrap();
            let mut owner =
                RootSessionOwner::new(config.clone(), create, "A".into(), 0, 0, 3000).unwrap();
            owner.candidate_startup = f.startup("A");
            let normalized = NormalizedSessionEnvironment {
                workspace: WorkspaceFacts {
                    workspace_id: "context/A".into(),
                    root: config.fs_root.to_string_lossy().into(),
                    access: WorkspaceAccess::ReadWrite,
                    revision: None,
                    metadata: json!({}),
                },
                isolation: IsolationFacts {
                    boundary: IsolationBoundary::Host,
                    workspace_access: WorkspaceAccess::ReadWrite,
                    network: NetworkIsolation::None,
                    metadata: json!({}),
                },
                sandbox_capabilities: BTreeSet::new(),
                llm: None,
                lease: None,
            };
            owner
                .open(
                    f.ctx("A", "open", "source"),
                    JointOpenInput {
                        request: f.request(),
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
            let mut setup = f.ctx("A", "checkpoint", "source");
            setup.intent_id = "setup-candidate".into();
            setup.source_runtime_id = Some("source".into());
            setup.target_runtime_id = None;
            setup.checkpoint_id = Some("setup-candidate".into());
            crate::candidate_save::save(
                &config,
                &f.startup("A").unwrap(),
                "fixture",
                setup,
                router.repository().get("source").await.unwrap().unwrap(),
                router.repository(),
                policy(),
                100,
                3000,
            )
            .await
            .unwrap();
            let before = owned_snapshot::database(&f.root.path().join("db"));
            let calls = mutations(&f).len();
            let result = app(&f, &router, enabled)
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await;
            let allowed = mode == AdmissionMode::Experiment && enabled;
            assert_eq!(
                result.is_ok(),
                allowed,
                "mode={mode:?} enabled={enabled} {result:?}"
            );
            if !allowed {
                assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
                assert_eq!(calls, mutations(&f).len());
            }
            let before_load = owned_snapshot::database(&f.root.path().join("db"));
            let calls_load = mutations(&f).len();
            let loaded = app(&f, &router, enabled)
                .load_checkpoint(
                    &SecurityContext::admin("operator"),
                    load_request("setup-candidate", "matrix-live"),
                )
                .await;
            assert_eq!(
                loaded.is_ok(),
                allowed,
                "load mode={mode:?} flag={enabled}: {loaded:?}"
            );
            if !allowed {
                assert_eq!(
                    before_load,
                    owned_snapshot::database(&f.root.path().join("db"))
                );
                assert_eq!(calls_load, mutations(&f).len());
            }
        }
    }
}

fn process_input(root: &std::path::Path) -> Value {
    let f = fixture();
    let p = profile(&f);
    let config = &f.configurations["A"];
    let raw = json!({"host_executable":config.host_executable,"resource_roots":[f.root.path().join("A"),f.root.path().join("B")],"database":f.root.path().join("db"),"locks":f.root.path().join("locks"),"source_id":"source","profile":p,"candidate_startup_manifest":f.startup("A"),"budget":budget(),"now_ms":100,"journal":root.join("journal.ndjson"),"environment":config.base_environment,"context":{"stateRoot":config.state_root,"runtimeRoot":config.runtime_root,"configRoot":config.config_root,"cacheRoot":config.cache_root,"workingDirectory":config.working_directory,"fsRoot":config.fs_root,"homeDirectory":config.home_directory,"executableSearchPath":config.executable_search_path,"environmentKeys":config.base_environment.keys().collect::<Vec<_>>()},"create":{"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"models":[],"allowSharedFs":false}});
    let input: Value = serde_json::from_str(
        &serde_json::to_string(&raw)
            .unwrap()
            .replace(f.root.path().to_str().unwrap(), root.to_str().unwrap()),
    )
    .unwrap();
    std::fs::create_dir_all(root.join("locks")).unwrap();
    std::fs::set_permissions(root.join("locks"), std::fs::Permissions::from_mode(0o700)).unwrap();
    for name in ["A", "B"] {
        for dir in ["state", "runtime", "config", "cache", "work", "fs", "home"] {
            std::fs::create_dir_all(root.join(name).join(dir)).unwrap();
        }
    }
    for name in ["A", "B"] {
        for file in ["config.toml", "fixture-profile.toml"] {
            std::fs::copy(
                f.configurations[name].config_root.join(file),
                root.join(name).join("config").join(file),
            )
            .unwrap();
        }
    }
    executable_fixture::write_executable(
        &root.join("host"),
        include_bytes!("../../tests/support/paired_save_host.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("input.json"),
        serde_json::to_vec_pretty(&input).unwrap(),
    )
    .unwrap();
    input
}
fn start_process(root: &std::path::Path, mode: &str, crash: bool) -> std::process::Child {
    use std::os::unix::process::CommandExt;
    let log = std::fs::File::create(root.join(format!("{mode}.log"))).unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "profile_tests::candidate_save::native_experimental_candidate_worker",
            "--ignored",
            "--nocapture",
        ])
        .env("XG_NATIVE_SAVE_CONFIG", root.join("input.json"))
        .env("XG_NATIVE_SAVE_MODE", mode)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .process_group(0);
    if crash {
        command.env("XG_SAVE_CRASH_CONTROL", root.join("crash.json"));
    }
    command.spawn().unwrap()
}
fn wait_process(root: &std::path::Path, mut child: std::process::Child, mode: &str) {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(
                status.success(),
                "{mode}: {}",
                std::fs::read_to_string(root.join(format!("{mode}.log"))).unwrap()
            );
            break;
        }
        if std::time::Instant::now() > until {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("worker deadline: {mode}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn candidate_crashes_reopen_all_connections_and_preserve_exact_operations() {
    let actions = [
        "source_capture",
        "fork",
        "start",
        "backing_capture",
        "stop",
        "compensation:checkpoint.remove:proof",
        "compensation:checkpoint.remove:retained",
        "compensation:thinkthread.stop",
        "compensation:thinkthread.remove",
    ];
    for action in actions {
        for phase in [
            "persisted",
            "sent",
            "response",
            "recorded",
            "capture_recorded",
        ] {
            if phase == "capture_recorded" && action != "source_capture" {
                continue;
            }
            let root = tempfile::tempdir().unwrap();
            process_input(root.path());
            let compensating = action.starts_with("compensation:");
            let mut config = if compensating {
                json!({"capture_field":"sessionFormat","capture_value":{"id":"different","version":1},"backing_only":true})
            } else {
                json!({})
            };
            let crash = phase != "sent";
            let marker = if crash {
                std::fs::write(
                    root.path().join("crash.json"),
                    serde_json::to_vec(&json!({"phase":phase,"action":action})).unwrap(),
                )
                .unwrap();
                root.path().join("crash.json.reached")
            } else {
                let (method, target) = match action {
                    "source_capture" => ("checkpoint.create", "root"),
                    "fork" => ("thinkthread.fork", ""),
                    "start" => ("thinkthread.start", "child"),
                    "backing_capture" => ("checkpoint.create", "child"),
                    "stop" => ("thinkthread.stop", "child"),
                    "compensation:checkpoint.remove:proof"
                    | "compensation:checkpoint.remove:retained" => ("checkpoint.remove", ""),
                    "compensation:thinkthread.stop" => ("thinkthread.stop", "child"),
                    _ => ("thinkthread.remove", "child"),
                };
                if action.starts_with("compensation:checkpoint.remove:") {
                    config["gate_checkpoint_role"] = json!(action.rsplit(':').next().unwrap());
                }
                config["gate_method"] = json!(method);
                config["gate_target"] = json!(target);
                std::fs::write(root.path().join("A/state.json.gate"), b"").unwrap();
                root.path().join("A/state.json.gate.reached")
            };
            std::fs::write(
                root.path().join("A/state.json.control"),
                serde_json::to_vec(&config).unwrap(),
            )
            .unwrap();
            let mut child = start_process(root.path(), "open-save", crash);
            let until = std::time::Instant::now() + Duration::from_secs(15);
            while !marker.exists() && std::time::Instant::now() < until {
                if let Some(status) = child.try_wait().unwrap() {
                    panic!(
                        "{action}/{phase}: {status} {}",
                        std::fs::read_to_string(root.path().join("open-save.log")).unwrap()
                    );
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(marker.exists(), "{action}/{phase} missing boundary");
            assert!(std::process::Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{}", child.id())])
                .status()
                .unwrap()
                .success());
            child.wait().unwrap();
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2,"{action}/{phase}");
            let identities:Vec<(String,String,String)>=db.prepare("SELECT step,operation_id,intent_json FROM joint_native_steps WHERE intent_id='joint-public-102' ORDER BY step").unwrap().query_map([],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap().collect::<Result<_,_>>().unwrap();
            drop(db);
            for name in ["crash.json", "A/state.json.gate"] {
                let _ = std::fs::remove_file(root.path().join(name));
            }
            config.as_object_mut().unwrap().remove("gate_method");
            config.as_object_mut().unwrap().remove("gate_target");
            config
                .as_object_mut()
                .unwrap()
                .remove("gate_checkpoint_role");
            std::fs::write(
                root.path().join("A/state.json.control"),
                serde_json::to_vec(&config).unwrap(),
            )
            .unwrap();
            wait_process(
                root.path(),
                start_process(root.path(), "resume", false),
                "resume",
            );
            let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
            for (step, id, intent) in identities {
                let now:(String,String)=db.query_row("SELECT operation_id,intent_json FROM joint_native_steps WHERE intent_id='joint-public-102' AND step=?1",[step],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
                assert_eq!(now, (id, intent), "{action}/{phase}");
            }
            let stage: String = db
                .query_row(
                    "SELECT stage FROM joint_operations WHERE id='joint-public-102'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                stage,
                if compensating {
                    "compensated"
                } else {
                    "published"
                },
                "{action}/{phase}"
            );
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL",
                    [],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
                0
            );
            let state: Value =
                serde_json::from_slice(&std::fs::read(root.path().join("A/state.json")).unwrap())
                    .unwrap();
            assert_eq!(
                state["objects"].as_object().unwrap().len(),
                if compensating { 1 } else { 2 }
            );
            assert_eq!(
                state["checkpoints"].as_object().unwrap().len(),
                if compensating { 0 } else { 2 }
            );
            let calls = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
            let mut ids = BTreeSet::new();
            for line in calls.lines() {
                let call: Value = serde_json::from_str(line).unwrap();
                if let Some(id) = call["params"]["operationId"]
                    .as_str()
                    .filter(|_| call["method"] != "operation.get")
                {
                    assert!(
                        ids.insert(id.to_owned()),
                        "mutation repeated {action}/{phase}"
                    );
                }
            }
            if !compensating {
                let before: String = db
                    .query_row(
                        "SELECT verification_json FROM joint_candidates_v1",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                drop(db);
                wait_process(
                    root.path(),
                    start_process(root.path(), "continue", false),
                    "continue",
                );
                let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
                let after: String = db
                    .query_row(
                        "SELECT verification_json FROM joint_candidates_v1",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(before, after);
            }
            eprintln!("candidate crash/action={action}/phase={phase}/fresh_process_recovery={stage}/original_uuid=single_send");
        }
    }
    let root = tempfile::tempdir().unwrap();
    process_input(root.path());
    std::fs::write(
        root.path().join("crash.json"),
        serde_json::to_vec(&json!({"phase":"published","action":"publication"})).unwrap(),
    )
    .unwrap();
    let mut child = start_process(root.path(), "open-save", true);
    let marker = root.path().join("crash.json.reached");
    let until = std::time::Instant::now() + Duration::from_secs(15);
    while !marker.exists() && std::time::Instant::now() < until {
        assert!(child.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(marker.exists());
    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_file(root.path().join("crash.json")).unwrap();
    let before = owned_snapshot::database(&root.path().join("db"));
    wait_process(
        root.path(),
        start_process(root.path(), "resume", false),
        "resume",
    );
    assert_eq!(before, owned_snapshot::database(&root.path().join("db")));
    eprintln!("candidate crash/phase=publication_committed_before_ack/fresh_process_recovery=published/no_additional_effects");
}

#[tokio::test]
async fn candidate_capture_chain_rejects_each_mismatch_and_keeps_distinct_digests() {
    for (field, settings, allowed) in [
        (
            "source capture request",
            json!({"capture_field":"createdByRequestId","capture_value":"req-other"}),
            false,
        ),
        (
            "source capture target",
            json!({"capture_field":"sourceThinkthreadId","capture_value":"foreign"}),
            false,
        ),
        (
            "fork source",
            json!({"fork_field":"sourceThinkthreadId","fork_value":"foreign"}),
            false,
        ),
        (
            "fork Parent",
            json!({"fork_field":"parentThinkthreadId","fork_value":"foreign"}),
            false,
        ),
        (
            "fresh derivation",
            json!({"view_field":"derivation","view_value":{"kind":"fork","sourceThinkthreadId":"foreign"}}),
            false,
        ),
        (
            "retained source",
            json!({"capture_field":"sourceThinkthreadId","capture_value":"foreign","backing_only":true}),
            false,
        ),
        (
            "different artifact",
            json!({"capture_field":"sessionArtifactDigest","capture_value":"different-nonempty-digest","backing_only":true}),
            true,
        ),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, settings);
        let result = app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await;
        assert_eq!(result.is_ok(), allowed, "{field}: {result:?}");
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
                .get::<_, u32>(0))
                .unwrap(),
            u32::from(allowed)
        );
        if !allowed {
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
        }
        if let Ok(public) = result {
            let encoded = serde_json::to_string(&public).unwrap();
            assert!(
                !encoded.contains("native-A")
                    && !encoded.contains("ckpt-")
                    && !encoded.contains("child-")
            );
        }
    }
}

#[tokio::test]
async fn candidate_derivation_and_primary_failures_have_precise_compensation_or_blockers() {
    for (method, code, published, backing_only, blocked) in [
        (
            "thinkthread.fork",
            "ChildDerivationFailed",
            false,
            false,
            false,
        ),
        (
            "thinkthread.fork",
            "FsDerivationFailed",
            false,
            false,
            false,
        ),
        (
            "thinkthread.fork",
            "ChildDerivationCleanupRequired",
            true,
            false,
            false,
        ),
        (
            "thinkthread.fork",
            "ChildDerivationCleanupRequired",
            false,
            false,
            true,
        ),
        ("thinkthread.start", "ExecutionFailed", false, false, false),
        ("checkpoint.create", "ExecutionFailed", false, true, false),
        ("thinkthread.stop", "ExecutionFailed", false, false, false),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(
            &f,
            json!({"fail_method":method,"failure_code":code,"published_partial":published,"fail_backing_only":backing_only}),
        );
        assert!(
            app(&f, &router, true)
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err(),
            "{method}/{code}"
        );
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let (stage,holder,blocker):(String,Option<String>,Option<String>)=db.query_row("SELECT o.stage,json_extract(k.verification_json,'$.owner_intent_id'),k.blocker_json FROM joint_candidates_v1 k JOIN joint_operations o ON o.id=k.save_intent_id",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        if blocked {
            assert!(holder.is_some() && blocker.is_some());
            assert_ne!(stage, "compensated");
            assert!(
                db.query_row(
                    "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                    [],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap()
                    > 0
            );
        } else {
            assert_eq!(stage, "compensated", "{method}/{code}");
            assert!(holder.is_none());
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                    [],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
                0,
                "{method}/{code}"
            );
        }
        let trace: Vec<Value> = std::fs::read_to_string(f.root.path().join("A/trace"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let steps:Vec<(String,String,u32)>=db.prepare("SELECT n.intent_json,n.operation_id,json_extract(n.outcome_json,'$.query_attempts') FROM joint_native_steps n JOIN joint_candidates_v1 k ON k.save_intent_id=n.intent_id").unwrap().query_map([],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap().collect::<Result<_,_>>().unwrap();
        assert!(!steps.is_empty());
        for (intent, uuid, recorded) in steps {
            let intent: Value = serde_json::from_str(&intent).unwrap();
            let request_id = intent["journal"]["domain_request_id"].as_str().unwrap();
            let actual = trace
                .iter()
                .filter(|call| {
                    (call["method"] == "operation.get" && call["params"]["operationId"] == uuid)
                        || (call["method"] == "checkpoint.request.get"
                            && call["params"]["requestId"] == request_id)
                })
                .count();
            assert_eq!(
                recorded as usize, actual,
                "{method}/{code} {uuid}: only domain queries consume the query budget"
            );
        }
        let calls = mutations(&f);
        assert!(calls.iter().all(|c| c["method"] != "thinkthread.stop"
            || c["params"]["thinkthreadIds"] != json!(["native-A"])));
    }
}

#[tokio::test]
async fn candidate_notfound_and_stop_observation_disagreement_hold_all_protection() {
    for settings in [
        json!({"request_not_found":true}),
        json!({"stop_domain":"accepted"}),
        json!({"stop_fresh_running":true}),
        json!({"view_field":"rootId","view_value":"foreign-root"}),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, settings.clone());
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
        assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
        if settings.get("stop_domain").is_none() {
            control(&f, json!({}));
            for pending in router
                .repository()
                .pending_joint_operations()
                .await
                .unwrap()
            {
                let recovered = router.reconcile(pending, router.repository()).await;
                assert!(
                    recovered.is_ok(),
                    "settings={settings} recovery={recovered:?}, state={:?}",
                    db.query_row(
                        "SELECT verification_json FROM joint_candidates_v1",
                        [],
                        |r| r.get::<_, String>(0)
                    )
                    .unwrap()
                );
            }
        }
    }
}

#[tokio::test]
async fn candidate_fork_alias_retains_blocker_without_owning_or_removing_source() {
    let f = fixture();
    let router = f.router(profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let state: Value =
        serde_json::from_slice(&std::fs::read(f.root.path().join("A/state.json")).unwrap())
            .unwrap();
    let source = state["objects"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    control(
        &f,
        json!({"fork_field":"thinkthreadId","fork_value":source}),
    );
    assert!(app(&f, &router, true)
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap(),
        "fork_identity_alias"
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        0
    );
    assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
    assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE allocation_key='backing' AND state='reserved'",[],|r|r.get::<_,u32>(0)).unwrap(),1);
    assert!(!mutations(&f)
        .iter()
        .any(|v| v["method"] == "thinkthread.stop" || v["method"] == "thinkthread.remove"));
    let candidate_binding: String = db
        .query_row("SELECT binding_id FROM joint_candidates_v1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_objects WHERE binding_id=?1 AND native_id=?2",
            rusqlite::params![candidate_binding, source],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn candidate_schema_and_repository_support_refuse_without_repair_or_mutation() {
    for fault in ["unsupported", "missing", "partial", "checksum", "empty"] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let router = if fault == "unsupported" {
            drop(router);
            f.router(profile(&f), false).unwrap()
        } else {
            router
        };
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        match fault {
            "missing"=>db.execute_batch("DROP TABLE joint_cleanup_items_v1;DROP TABLE joint_candidate_allocations_v1;DROP TABLE joint_candidates_v1;DROP TABLE joint_candidate_schema").unwrap(),
            "partial"=>db.execute_batch("DROP TABLE joint_cleanup_items_v1").unwrap(),
            "checksum"=>{db.execute("UPDATE joint_candidate_schema SET checksum='invalid'",[]).unwrap();},
            "empty"=>{db.execute("DELETE FROM joint_candidate_schema",[]).unwrap();},_=>{}
        }
        let schema: String = db
            .query_row("SELECT group_concat(sql) FROM sqlite_master", [], |r| {
                r.get(0)
            })
            .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let calls = mutations(&f).len();
        assert!(
            app(&f, &router, true)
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
        assert_eq!(calls, mutations(&f).len());
        assert_eq!(
            schema,
            db.query_row("SELECT group_concat(sql) FROM sqlite_master", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap()
        );
    }
}

#[tokio::test]
async fn candidate_concurrent_reconcilers_and_two_public_saves_keep_unique_resources() {
    let f = fixture();
    let router = f.router(profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    control(&f, json!({"domain_state":"needs_recovery"}));
    let application = app(&f, &router, true);
    assert!(application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    let pending = router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.request.candidate.is_some())
        .unwrap();
    control(&f, json!({}));
    let (one, two) = tokio::join!(
        router.reconcile(pending.clone(), router.repository()),
        router.reconcile(pending, router.repository())
    );
    assert!(one.is_ok() || two.is_ok());
    application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_candidates_v1 WHERE state='available'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        2
    );
    let mut identities = BTreeSet::new();
    for call in mutations(&f) {
        assert!(identities.insert(call["params"]["operationId"].as_str().unwrap().to_owned()));
    }
}

fn native_candidate_rows(path: &std::path::Path) -> Vec<String> {
    let db = rusqlite::Connection::open(path).unwrap();
    let exists: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='joint_candidates_v1')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    if !exists {
        return Vec::new();
    }
    let rows = db
        .prepare("SELECT verification_json FROM joint_candidates_v1 ORDER BY binding_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    rows
}
async fn native_terminal(
    client: &sdk::ThinkThreadClient,
    handle: &sdk::OperationHandle,
    method: &str,
) -> Value {
    for _ in 0..100 {
        let observed = client
            .get_operation(sdk::OperationGetRequest {
                scope: sdk::OperationScope::ThinkThread,
                operation_id: handle.operation_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(&observed.operation, handle);
        assert_eq!(observed.method, method);
        let state = serde_json::to_value(&observed.state).unwrap();
        if state == json!("succeeded") {
            return serde_json::to_value(observed).unwrap();
        }
        assert!(state == json!("accepted") || state == json!("running"));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("native cleanup original operation did not settle");
}

#[tokio::test]
async fn candidate_invalid_environment_and_source_session_preserve_all_rows() {
    for setting in [
        json!({"source_session":"Processing"}),
        json!({"source_recovery":true}),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, setting);
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let calls = mutations(&f).len();
        assert!(app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(calls, mutations(&f).len());
    }
    for scope in ["outside_workspace_dependencies", "system_environment"] {
        let f = fixture();
        let mut p = profile(&f);
        p.experimental_candidate_save
            .as_mut()
            .unwrap()
            .environment_scope = scope.into();
        let router = f.router(p, true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let calls = mutations(&f).len();
        assert!(app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(calls, mutations(&f).len());
    }
    let f = fixture();
    let router = f.router(f.profile("A"), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let calls = mutations(&f).len();
    if let Ok(request) = serde_json::from_value::<session_protocol::SessionCheckpointRequest>(
        json!({"runtime_id":"source","experimental_candidate_save":permit(),"experimental_joint_checkpoint":true}),
    ) {
        assert!(app(&f, &router, true)
            .checkpoint(&SecurityContext::admin("operator"), request)
            .await
            .is_err());
    }
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(calls, mutations(&f).len());
}

#[tokio::test]
async fn candidate_start_requires_its_original_main_effect_and_recovers_without_resending() {
    for result in [Value::Null, json!({}), json!({"thinkthreadId":"foreign"})] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(
            &f,
            json!({"operation_result_method":"thinkthread.start","operation_result":result,"operation_backing_only":true}),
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
            db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
            "main_effect_identity_mismatch"
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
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
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
                .get::<_, u32>(0))
                .unwrap(),
            1
        );
        let mut ids = BTreeSet::new();
        for call in mutations(&f) {
            assert!(ids.insert(call["params"]["operationId"].as_str().unwrap().to_owned()));
        }
    }
}
#[test]
fn candidate_blockers_survive_all_runners_and_prevent_new_mutations() {
    for (blocker, settings) in [
        ("unconfirmed_request", json!({"request_not_found":true})),
        (
            "verification_pending",
            json!({"view_field":"rootId","view_value":"foreign"}),
        ),
        (
            "main_effect_identity_mismatch",
            json!({"operation_result_method":"thinkthread.start","operation_result":{},"operation_backing_only":true}),
        ),
        (
            "observation_budget_exhausted",
            json!({"domain_state":"running"}),
        ),
        (
            "unlocated_derivation",
            json!({"fail_method":"thinkthread.fork","failure_code":"ChildDerivationCleanupRequired"}),
        ),
        (
            "fork_identity_alias",
            json!({"fork_field":"thinkthreadId","fork_value":"native-A"}),
        ),
        (
            "conflicting_domain_terminal",
            json!({"view_field":"rootId","view_value":"foreign"}),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        process_input(root.path());
        let control_path = root.path().join("A/state.json.control");
        std::fs::write(&control_path, serde_json::to_vec(&settings).unwrap()).unwrap();
        wait_process(
            root.path(),
            start_process(root.path(), "open-blocked", false),
            "open-blocked",
        );
        if blocker == "conflicting_domain_terminal" {
            std::fs::write(&control_path,serde_json::to_vec(&json!({"operation_state_method":"thinkthread.fork","operation_state":"failed"})).unwrap()).unwrap();
            wait_process(
                root.path(),
                start_process(root.path(), "resume-blocked", false),
                "resume-blocked",
            );
        }
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
            blocker
        );
        let identities: Vec<(String, String)> = db
            .prepare("SELECT step,intent_json FROM joint_native_steps ORDER BY step")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let before = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
        let mutations_before = before
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["params"]["operationId"].is_string() && v["method"] != "operation.get")
            .count();
        drop(db);
        for _ in 0..2 {
            wait_process(
                root.path(),
                start_process(root.path(), "resume-blocked", false),
                "resume-blocked",
            );
        }
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
            blocker
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
        assert!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap()
                > 0
        );
        assert!(db.query_row("SELECT coalesce(max(json_extract(outcome_json,'$.query_attempts')),0) FROM joint_native_steps",[],|r|r.get::<_,u32>(0)).unwrap()<=16);
        assert!(db.query_row("SELECT count(*) FROM joint_native_steps n JOIN joint_candidates_v1 k ON k.save_intent_id=n.intent_id WHERE outcome_json IS NOT NULL AND coalesce(json_extract(intent_json,'$.compensation'),0)=0",[],|r|r.get::<_,u32>(0)).unwrap()<=5);
        for (step, intent) in identities {
            assert_eq!(
                db.query_row(
                    "SELECT intent_json FROM joint_native_steps WHERE step=?1",
                    [step],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                intent
            );
        }
        let after = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
        let mutations_after = after
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["params"]["operationId"].is_string() && v["method"] != "operation.get")
            .count();
        assert_eq!(mutations_before, mutations_after, "{blocker}");
        eprintln!("persistent blocker={blocker} fresh_process_restarts=2 mutations=0 owner_fence_allocations=retained");
    }
}

fn count_profile(f: &Fixture, counts: JointCandidateCountPolicyV1) -> ExecutionProfile {
    let mut p = profile(f);
    let permit = p.experimental_candidate_save.as_mut().unwrap();
    permit.policy = counts;
    permit.policy_digest = permit.policy.digest();
    p
}
fn seed_count_object(f: &Fixture, kind: &str, index: u32) {
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let (binding, body): (String, String) = db
        .query_row(
            "SELECT binding_id,body FROM joint_sessions WHERE runtime_id='source'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let mut record: SessionRecord = serde_json::from_str(&body).unwrap();
    let (owner,revision,runtime,tenant,root,intent):(String,String,String,String,String,String)=db.query_row("SELECT owner_kind,revision,runtime_kind,tenant_key,root_id,creation_intent FROM joint_bindings WHERE id=?1",[&binding],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).unwrap();
    let id = format!("count-{kind}-{index}");
    let logical_root = if kind == "root" {
        format!("count-root-{index}")
    } else {
        root
    };
    db.execute(
        "INSERT INTO joint_bindings VALUES(?1,?2,?3,?4,?5,?6,1,'active',?7,?8)",
        rusqlite::params![
            id,
            owner,
            revision,
            runtime,
            tenant,
            logical_root,
            intent,
            if kind == "root" { None } else { Some(binding) }
        ],
    )
    .unwrap();
    db.execute(
        "INSERT INTO joint_objects VALUES(?1,1,?2,?3,?1,0)",
        rusqlite::params![
            id,
            logical_root,
            if kind == "root" { "root" } else { "child" }
        ],
    )
    .unwrap();
    if kind == "root" {
        db.execute(
            "INSERT INTO joint_roots VALUES(?1,?2,?3,?4,?5)",
            rusqlite::params![logical_root, owner, revision, tenant, id],
        )
        .unwrap();
    }
    if kind == "live_child" {
        record.runtime_id = id.clone();
        record.execution_backing = SessionExecutionBacking::JointV1 {
            binding: JointBinding {
                owner_kind: owner,
                binding_id: id.clone(),
                configuration_revision: revision,
            },
        };
        db.execute(
            "INSERT INTO joint_sessions VALUES(?1,?1,NULL,'idle',1,?2)",
            rusqlite::params![id, serde_json::to_string(&record).unwrap()],
        )
        .unwrap();
    }
}
#[tokio::test]
async fn candidate_owner_counts_each_kind_and_keeps_backing_out_of_live() {
    for kind in [
        "root",
        "live_child",
        "pending_child",
        "backing_child",
        "proof_checkpoint",
        "retained_checkpoint",
    ] {
        let f = fixture();
        let mut counts = policy();
        counts.limits.insert(kind.into(), 1);
        let router = f.router(count_profile(&f, counts), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        if ["root", "live_child", "pending_child"].contains(&kind) {
            let n = if kind == "root" { 1 } else { 2 };
            for i in 0..n {
                seed_count_object(&f, kind, i);
            }
        } else {
            application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .unwrap();
        }
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = mutations(&f).len();
        assert!(
            application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
                .await
                .is_err(),
            "{kind}"
        );
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(sent, mutations(&f).len());
    }
    let f = fixture();
    let mut counts = policy();
    counts.limits.insert("live_child".into(), 1);
    counts.limits.insert("backing_child".into(), 3);
    counts.max_primary_attempts = 5;
    let router = f.router(count_profile(&f, counts), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    for _ in 0..3 {
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap();
    }
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM joint_candidates_v1 WHERE state='available'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        3
    );
    assert_eq!(db.query_row("SELECT max(n) FROM (SELECT count(*) n FROM joint_native_steps WHERE outcome_json IS NOT NULL GROUP BY intent_id)",[],|r|r.get::<_,u32>(0)).unwrap(),5);
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let sent = mutations(&f).len();
    assert!(application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(sent, mutations(&f).len());
}
#[tokio::test]
async fn candidate_runtime_counts_merge_configuration_variants_and_separate_other_runtimes() {
    for shared in [true, false] {
        let mut f = fixture();
        if shared {
            let a = f.configurations["A"].clone();
            let b = f.configurations.get_mut("B").unwrap();
            b.state_root = a.state_root;
            b.runtime_root = a.runtime_root;
            b.base_environment.insert(
                "XG_TEST_STATE".into(),
                a.base_environment["XG_TEST_STATE"].clone(),
            );
            b.base_environment
                .insert("NON_RUNTIME_OPTION".into(), "variant".into());
        }
        let mut counts = policy();
        if !shared {
            counts.limits.insert("root".into(), 1);
        }
        counts.limits.insert("backing_child".into(), 1);
        let a = count_profile(&f, counts.clone());
        let mut b = f.profile("B");
        b.candidate_startup = f.startup("B");
        b.candidate_startup = f.startup("B");
        let mut p = permit();
        p.profile_revision = "B".into();
        p.policy = counts;
        p.policy_digest = p.policy.digest();
        b.experimental_candidate_save = Some(p);
        b.research_limits.wall_timeout_ms = 3000;
        let router_b = f.router(b.clone(), true).unwrap();
        f.open(&router_b, "B", "source-b").await.unwrap();
        drop(router_b);
        let router = ProfileRouter::assemble(
            f.guard.clone(),
            budget(),
            vec![f.revision(a).unwrap(), f.revision(b).unwrap()],
            "A".into(),
            true,
            f.clock.clone(),
        )
        .unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = f
            .trace()
            .iter()
            .filter(|v| v["params"]["operationId"].is_string() && v["method"] != "operation.get")
            .count();
        let saved = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source-b"))
            .await;
        assert_eq!(saved.is_err(), shared, "shared={shared}: {saved:?}");
        if shared {
            assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
            assert_eq!(
                sent,
                f.trace()
                    .iter()
                    .filter(|v| v["params"]["operationId"].is_string()
                        && v["method"] != "operation.get")
                    .count()
            );
        }
    }
}
#[test]
fn candidate_unknown_persisted_journal_has_zero_recovery_mutations() {
    let root = tempfile::tempdir().unwrap();
    process_input(root.path());
    std::fs::write(
        root.path().join("A/state.json.control"),
        serde_json::to_vec(&json!({"request_not_found":true})).unwrap(),
    )
    .unwrap();
    wait_process(
        root.path(),
        start_process(root.path(), "open-blocked", false),
        "open-blocked",
    );
    let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
    db.execute("UPDATE joint_native_steps SET intent_json=json_set(intent_json,'$.journal.schema_version',2)",[]).unwrap();
    let before = owned_snapshot::database(&root.path().join("db"));
    drop(db);
    let trace = std::fs::read(root.path().join("A/trace")).unwrap();
    wait_process(
        root.path(),
        start_process(root.path(), "resume-blocked", false),
        "resume-blocked",
    );
    assert_eq!(before, owned_snapshot::database(&root.path().join("db")));
    let after = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
    let old = String::from_utf8(trace).unwrap();
    assert_eq!(
        old.lines()
            .filter(|l| l.contains("operationDigest"))
            .count(),
        after
            .lines()
            .filter(|l| l.contains("operationDigest"))
            .count()
    );
}

#[tokio::test]
async fn candidate_owner_enforces_combined_retained_and_source_peaks() {
    for per_source in [false, true] {
        let f = fixture();
        let mut counts = policy();
        if per_source {
            counts.retained_per_source = 1;
        } else {
            counts.retained_per_runtime = 2;
        }
        let router = f.router(count_profile(&f, counts), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .unwrap();
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = mutations(&f).len();
        assert!(application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(sent, mutations(&f).len());
    }
}

#[tokio::test]
async fn candidate_receipt_replays_after_a_real_source_cancel() {
    let f = fixture();
    let router = f.router(profile(&f), true).unwrap();
    let source = f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let checkpoint = router
        .repository()
        .get_joint_checkpoint(&saved.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
    let admission:JointAdmission=serde_json::from_str(&db.query_row("SELECT o.admission_json FROM joint_operations o JOIN joint_candidates_v1 k ON k.save_intent_id=o.id",[],|r|r.get::<_,String>(0)).unwrap()).unwrap();
    let before = serde_json::to_value(
        router
            .repository()
            .get_joint_binding(checkpoint.binding.clone())
            .await
            .unwrap()
            .unwrap()
            .candidate,
    )
    .unwrap();
    control(&f, json!({"message_running":true}));
    let config = f.configurations["A"].clone();
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"models":[],"allowSharedFs":false})).unwrap();
    let owner = RootSessionOwner::new(config.clone(), create, "A".into(), 0, 0, 3000).unwrap();
    let repository = router.repository();
    let turn=owner.admit_message(f.ctx("A","turn","source"),source.clone(),serde_json::from_value(json!({"runtime_id":"source","text":"cancel this source turn","client_request_id":"after-save-cancel"})).unwrap(),"after-save-cancel".into(),repository.clone()).await.unwrap();
    let client = config.connect().await.unwrap();
    crate::durable_operation::DurableManagementOperation::new(&client, repository.clone())
        .execute(turn.admission.clone(), "message")
        .await
        .unwrap();
    client.close().await.unwrap();
    router
        .cancel_turn(
            f.ctx("A", "cancel", "source"),
            source,
            Some(turn.identity.turn_id.clone()),
            repository.clone(),
        )
        .await
        .unwrap();
    let pending = repository
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.admission.intent_id == turn.admission.intent_id)
        .unwrap();
    let terminal = owner
        .resume_message(pending, repository.clone())
        .await
        .unwrap();
    assert!(terminal.cancelled);
    assert!(repository
        .joint_workspace_boundary(turn.admission.binding)
        .await
        .unwrap()
        .unsettled());
    let calls = mutations(&f).len();
    assert_eq!(
        repository
            .publish_joint_checkpoint(admission.clone(), checkpoint.clone())
            .await
            .unwrap(),
        checkpoint
    );
    router
        .reconcile(
            repository
                .get_joint_operation(admission)
                .await
                .unwrap()
                .operation,
            repository.clone(),
        )
        .await
        .unwrap();
    assert_eq!(calls, mutations(&f).len());
    assert_eq!(
        before,
        serde_json::to_value(
            repository
                .get_joint_binding(checkpoint.binding)
                .await
                .unwrap()
                .unwrap()
                .candidate
        )
        .unwrap()
    );
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|v| v["method"] == "message.cancel")
            .count(),
        1
    );
}

#[tokio::test]
async fn candidate_main_effects_reject_missing_fork_capture_and_wrong_remove_targets() {
    for settings in [
        json!({"operation_result_method":"thinkthread.fork","operation_result":null}),
        json!({"operation_result_method":"thinkthread.fork","operation_result":{"thinkthreadId":"unlocated"}}),
        json!({"request_result":null}),
        json!({"request_result":{"kind":"removed","checkpointId":"unlocated"}}),
        json!({"capture_field":"sessionFormat","capture_value":{"id":"different","version":1},"backing_only":true,"operation_result_method":"thinkthread.remove","operation_result":{"targets":[{"thinkthreadId":"foreign","status":"removed"}]}}),
    ] {
        let f = fixture();
        let router = f.router(profile(&f), true).unwrap();
        f.open(&router, "A", "source").await.unwrap();
        control(&f, settings.clone());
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
        assert!(
            db.query_row(
                "SELECT blocker_json IS NOT NULL FROM joint_candidates_v1",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap(),
            "settings={settings}"
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u32>(0)).unwrap(),2);
        let calls = mutations(&f).len();
        for p in router
            .repository()
            .pending_joint_operations()
            .await
            .unwrap()
        {
            assert!(router.reconcile(p, router.repository()).await.is_err());
        }
        assert_eq!(calls, mutations(&f).len(), "{settings}");
    }
}

#[tokio::test]
async fn candidate_owner_limits_active_and_reserved_peaks_until_exact_compensation() {
    for limit in ["active_runtime", "reserved_backing", "combined_retained"] {
        let mut f = fixture();
        let a = f.configurations["A"].clone();
        let b = f.configurations.get_mut("B").unwrap();
        b.state_root = a.state_root;
        b.runtime_root = a.runtime_root;
        b.base_environment.insert(
            "XG_TEST_STATE".into(),
            a.base_environment["XG_TEST_STATE"].clone(),
        );
        let mut counts = policy();
        match limit {
            "active_runtime" => counts.active_per_runtime = 1,
            "reserved_backing" => {
                counts.limits.insert("backing_child".into(), 1);
            }
            _ => counts.retained_per_runtime = 3,
        }
        let a = count_profile(&f, counts.clone());
        let mut b = f.profile("B");
        b.candidate_startup = f.startup("B");
        b.candidate_startup = f.startup("B");
        let mut permit = permit();
        permit.profile_revision = "B".into();
        permit.policy = counts;
        permit.policy_digest = permit.policy.digest();
        b.experimental_candidate_save = Some(permit);
        b.research_limits.wall_timeout_ms = 3000;
        let router_b = f.router(b.clone(), true).unwrap();
        f.open(&router_b, "B", "source-b").await.unwrap();
        drop(router_b);
        let router = ProfileRouter::assemble(
            f.guard.clone(),
            budget(),
            vec![f.revision(a).unwrap(), f.revision(b).unwrap()],
            "A".into(),
            true,
            f.clock.clone(),
        )
        .unwrap();
        f.open(&router, "A", "source").await.unwrap();
        let application = app(&f, &router, true);
        control(&f, json!({"request_not_found":true}));
        assert!(application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await
            .is_err());
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = f
            .trace()
            .iter()
            .filter(|v| v["params"]["operationId"].is_string() && v["method"] != "operation.get")
            .count();
        assert!(
            application
                .checkpoint(&SecurityContext::admin("operator"), checkpoint("source-b"))
                .await
                .is_err(),
            "{limit}"
        );
        assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
        assert_eq!(sent,f.trace().iter().filter(|v|v["params"]["operationId"].is_string()&&v["method"]!="operation.get").count());
        control(
            &f,
            json!({"capture_field":"sessionFormat","capture_value":{"id":"different","version":1},"backing_only":true}),
        );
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
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_candidate_allocations_v1 WHERE state!='released'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0
        );
        control(&f, json!({}));
        application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source-b"))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn candidate_runtime_counts_reject_ambiguous_transport_state_partition() {
    let mut f = fixture();
    f.configurations.get_mut("B").unwrap().runtime_root =
        f.configurations["A"].runtime_root.clone();
    let a = profile(&f);
    let mut b = f.profile("B");
    b.candidate_startup = f.startup("B");
    let mut permit = permit();
    permit.profile_revision = "B".into();
    b.experimental_candidate_save = Some(permit);
    b.research_limits.wall_timeout_ms = 3000;
    let before = owned_snapshot::database(&f.root.path().join("db"));
    let calls = f.trace();
    assert!(ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![f.revision(a).unwrap(), f.revision(b).unwrap()],
        "A".into(),
        true,
        f.clock.clone()
    )
    .is_err());
    assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
    assert_eq!(calls, f.trace());
}

#[test]
fn candidate_recovery_rechecks_legacy_completed_start_evidence_before_advancing() {
    let root = tempfile::tempdir().unwrap();
    process_input(root.path());
    std::fs::write(
        root.path().join("crash.json"),
        serde_json::to_vec(&json!({"phase":"recorded","action":"start"})).unwrap(),
    )
    .unwrap();
    let mut child = start_process(root.path(), "open-save", true);
    let marker = root.path().join("crash.json.reached");
    let until = std::time::Instant::now() + Duration::from_secs(15);
    while !marker.exists() && std::time::Instant::now() < until {
        assert!(child.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(marker.exists());
    assert!(std::process::Command::new("/bin/kill")
        .args(["-KILL", "--", &format!("-{}", child.id())])
        .status()
        .unwrap()
        .success());
    child.wait().unwrap();
    std::fs::remove_file(root.path().join("crash.json")).unwrap();
    let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
    let raw:String=db.query_row("SELECT outcome_json FROM joint_native_steps WHERE json_extract(intent_json,'$.journal.logical_action')='start'",[],|r|r.get(0)).unwrap();
    let mut outcome: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(outcome["state"], "completed");
    for (index, o) in outcome["observations"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        if o["domain_state"] == "succeeded" {
            o["result"]["thinkthreadId"] = json!("foreign");
            o["observation_id"] = json!(format!("legacy-wrong-start-{index}"));
        }
    }
    db.execute("UPDATE joint_native_steps SET outcome_json=?1 WHERE json_extract(intent_json,'$.journal.logical_action')='start'",[outcome.to_string()]).unwrap();
    drop(db);
    wait_process(
        root.path(),
        start_process(root.path(), "resume-blocked", false),
        "resume-blocked",
    );
    let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap(),
        "main_effect_identity_mismatch"
    );
    drop(db);
    wait_process(
        root.path(),
        start_process(root.path(), "resume", false),
        "resume",
    );
    let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        1
    );
    let mut ids = BTreeSet::new();
    for line in std::fs::read_to_string(root.path().join("A/trace"))
        .unwrap()
        .lines()
    {
        let c: Value = serde_json::from_str(line).unwrap();
        if c["params"]["operationId"].is_string() && c["method"] != "operation.get" {
            assert!(ids.insert(c["params"]["operationId"].as_str().unwrap().to_owned()));
        }
    }
}

#[tokio::test]
async fn candidate_owner_counts_other_root_create_before_its_response() {
    for shared_runtime in [true, false] {
        let mut f = fixture();
        if shared_runtime {
            let a = f.configurations["A"].clone();
            let b = f.configurations.get_mut("B").unwrap();
            b.state_root = a.state_root;
            b.runtime_root = a.runtime_root;
        }
        let mut counts = policy();
        counts.limits.insert("root".into(), 1);
        let a = count_profile(&f, counts.clone());
        let mut b = f.profile("B");
        b.candidate_startup = f.startup("B");
        b.candidate_startup = f.startup("B");
        let mut permit = permit();
        permit.profile_revision = "B".into();
        permit.policy = counts;
        permit.policy_digest = permit.policy.digest();
        b.experimental_candidate_save = Some(permit);
        b.research_limits.wall_timeout_ms = 3000;
        let initial = f.router(a.clone(), true).unwrap();
        f.open(&initial, "A", "source").await.unwrap();
        drop(initial);
        let router = ProfileRouter::assemble(
            f.guard.clone(),
            budget(),
            vec![f.revision(a).unwrap(), f.revision(b).unwrap()],
            "B".into(),
            true,
            f.clock.clone(),
        )
        .unwrap();
        let state = &f.configurations["B"].base_environment["XG_TEST_STATE"];
        let gate = std::path::PathBuf::from(format!("{state}.gate"));
        std::fs::write(&gate, b"hold response").unwrap();
        std::fs::write(
            format!("{state}.control"),
            serde_json::to_vec(
                &json!({"gate_method":"thinkthread.create","release_gate_lock":true}),
            )
            .unwrap(),
        )
        .unwrap();
        let reached = std::path::PathBuf::from(format!("{state}.gate.reached"));
        let opened = f.open(&router, "B", "pending-source");
        tokio::pin!(opened);
        let until = tokio::time::sleep(Duration::from_secs(3));
        tokio::pin!(until);
        loop {
            tokio::select! {
                result=&mut opened=>panic!("create returned before response gate: {result:?}"),
                _=&mut until=>panic!("create response gate was not reached"),
                _=tokio::time::sleep(Duration::from_millis(10))=>{if reached.exists(){break;}}
            }
        }
        let db = rusqlite::Connection::open(f.root.path().join("db")).unwrap();
        let (binding,operation,state):(String,String,String)=db.query_row("SELECT o.binding_id,n.operation_id,json_extract(n.outcome_json,'$.state') FROM joint_operations o JOIN joint_native_steps n ON n.intent_id=o.id WHERE json_extract(o.request_json,'$.context.target_runtime_id')='pending-source' AND n.step='create'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(state, "unknown");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_objects WHERE binding_id=?1",
                [&binding],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(db.query_row("SELECT count(*) FROM joint_reservations r JOIN joint_operations o ON o.id=r.intent_id WHERE o.binding_id=?1 AND r.kind='root' AND r.state='reserved'",[&binding],|r|r.get::<_,u32>(0)).unwrap(),1);
        let before = owned_snapshot::database(&f.root.path().join("db"));
        let sent = mutations(&f).len();
        let application = app(&f, &router, true);
        let result = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
            .await;
        assert_eq!(result.is_err(), shared_runtime, "{result:?}");
        if shared_runtime {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("candidate resource count exceeded"));
            assert_eq!(before, owned_snapshot::database(&f.root.path().join("db")));
            assert_eq!(sent, mutations(&f).len());
        }
        std::fs::remove_file(&gate).unwrap();
        opened.await.unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id=?1 AND kind='root' AND absent=0",[&binding],|r|r.get::<_,u32>(0)).unwrap(),1);
        assert_eq!(
            std::fs::read_to_string(&f.configurations["B"].base_environment["XG_TEST_TRACE"])
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .filter(|v| v["method"] == "thinkthread.create"
                    && v["params"]["operationId"] == operation)
                .count(),
            1
        );
        eprintln!("concurrent Root create response held: shared_runtime={shared_runtime}, unknown persisted, reservation=1, objects=0; no replacement UUID");
    }
}

#[test]
fn candidate_over_limit_recovery_and_compensation_survive_full_process_restarts() {
    fn stop_at(root: &std::path::Path, mode: &str, action: &str) {
        std::fs::write(
            root.join("crash.json"),
            serde_json::to_vec(&json!({"phase":"response","action":action})).unwrap(),
        )
        .unwrap();
        let mut child = start_process(root, mode, true);
        let marker = root.join("crash.json.reached");
        let until = std::time::Instant::now() + Duration::from_secs(15);
        while !marker.exists() && std::time::Instant::now() < until {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{}",
                std::fs::read_to_string(root.join(format!("{mode}.log"))).unwrap()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(marker.exists());
        assert!(std::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", child.id())])
            .status()
            .unwrap()
            .success());
        child.wait().unwrap();
        std::fs::remove_file(root.join("crash.json")).unwrap();
        std::fs::remove_file(marker).unwrap();
    }
    fn protected(db: &rusqlite::Connection, intent: &str) {
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_fences WHERE holder=?1",
                [intent],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            2
        );
        assert!(db.query_row("SELECT json_extract(verification_json,'$.owner_intent_id') IS NOT NULL FROM joint_candidates_v1 WHERE save_intent_id=?1",[intent],|r|r.get::<_,bool>(0)).unwrap());
        assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND state!='released'",[intent],|r|r.get::<_,u32>(0)).unwrap(),6);
    }
    for exhaust_budget in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let mut input = process_input(root.path());
        let mut counts: JointCandidateCountPolicyV1 = serde_json::from_value(
            input["profile"]["experimental_candidate_save"]["policy"].clone(),
        )
        .unwrap();
        counts.limits.insert("root".into(), 1);
        input["profile"]["experimental_candidate_save"]["policy"] =
            serde_json::to_value(&counts).unwrap();
        input["profile"]["experimental_candidate_save"]["policy_digest"] = json!(counts.digest());
        std::fs::write(
            root.path().join("input.json"),
            serde_json::to_vec(&input).unwrap(),
        )
        .unwrap();
        stop_at(root.path(), "open-save", "source_capture");
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        let (intent,identity):(String,String)=db.query_row("SELECT n.intent_id,n.intent_json FROM joint_native_steps n JOIN joint_candidates_v1 k ON k.save_intent_id=n.intent_id WHERE json_extract(n.intent_json,'$.journal.logical_action')='source_capture'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(db.query_row("SELECT json_extract(outcome_json,'$.state') FROM joint_native_steps WHERE intent_id=?1",[&intent],|r|r.get::<_,String>(0)).unwrap(),"unknown");
        protected(&db, &intent);
        wait_process(
            root.path(),
            start_process(root.path(), "reserve-other-root", false),
            "reserve-other-root",
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM joint_reservations WHERE kind='root' AND state!='released'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            2
        );
        let control = root.path().join("A/state.json.control");
        std::fs::write(
            &control,
            serde_json::to_vec(&if exhaust_budget {
                json!({"domain_state":"running"})
            } else {
                json!({})
            })
            .unwrap(),
        )
        .unwrap();
        wait_process(
            root.path(),
            start_process(root.path(), "candidate-resume-blocked", false),
            "candidate-resume-blocked",
        );
        protected(&db, &intent);
        assert_eq!(db.query_row("SELECT intent_json FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.journal.logical_action')='source_capture'",[&intent],|r|r.get::<_,String>(0)).unwrap(),identity);
        assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id=(SELECT binding_id FROM joint_candidates_v1) AND kind='checkpoint' AND absent=0",[],|r|r.get::<_,u32>(0)).unwrap(),1);
        let (state,queries,observations):(String,u32,u32)=db.query_row("SELECT json_extract(outcome_json,'$.state'),json_extract(outcome_json,'$.query_attempts'),json_array_length(outcome_json,'$.observations') FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.journal.logical_action')='source_capture'",[&intent],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert!(queries > 0 && observations > 0);
        if exhaust_budget {
            assert_eq!(state, "needs_recovery");
            assert_eq!(queries, counts.max_observations);
            assert_eq!(
                db.query_row("SELECT blocker_json FROM joint_candidates_v1", [], |r| {
                    r.get::<_, String>(0)
                })
                .unwrap(),
                "observation_budget_exhausted"
            );
            let before = owned_snapshot::database(&root.path().join("db"));
            wait_process(
                root.path(),
                start_process(root.path(), "candidate-resume-blocked", false),
                "candidate-resume-blocked",
            );
            assert_eq!(before, owned_snapshot::database(&root.path().join("db")));
            protected(&db, &intent);
        } else {
            assert_eq!(state, "completed");
            assert_eq!(db.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.journal.logical_action')='fork' AND outcome_json IS NULL",[&intent],|r|r.get::<_,u32>(0)).unwrap(),1);
            stop_at(
                root.path(),
                "candidate-compensate-unsent",
                "compensation:checkpoint.remove:proof",
            );
            protected(&db, &intent);
            assert_eq!(db.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.compensation')=1 AND json_extract(outcome_json,'$.state')='unknown'",[&intent],|r|r.get::<_,u32>(0)).unwrap(),1);
            wait_process(
                root.path(),
                start_process(root.path(), "candidate-resume", false),
                "candidate-resume",
            );
            assert_eq!(
                db.query_row(
                    "SELECT stage FROM joint_operations WHERE id=?1",
                    [&intent],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "compensated"
            );
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM joint_fences WHERE holder=?1",
                    [&intent],
                    |r| r.get::<_, u32>(0)
                )
                .unwrap(),
                0
            );
            assert_eq!(db.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND state!='released'",[&intent],|r|r.get::<_,u32>(0)).unwrap(),0);
            assert_eq!(db.query_row("SELECT count(*) FROM joint_objects WHERE binding_id=(SELECT binding_id FROM joint_candidates_v1) AND absent=0",[],|r|r.get::<_,u32>(0)).unwrap(),0);
            assert_eq!(db.query_row("SELECT count(*) FROM joint_reservations WHERE kind='root' AND state!='released'",[],|r|r.get::<_,u32>(0)).unwrap(),2);
        }
        let mut identities = BTreeSet::new();
        for line in std::fs::read_to_string(root.path().join("A/trace"))
            .unwrap()
            .lines()
        {
            let v: Value = serde_json::from_str(line).unwrap();
            if v["params"]["operationId"].is_string() && v["method"] != "operation.get" {
                assert!(identities.insert(v["params"]["operationId"].as_str().unwrap().to_owned()));
                assert_ne!(v["method"], "thinkthread.fork");
            }
        }
        eprintln!("over-limit fresh-process recovery: exhaust_budget={exhaust_budget}, original UUID once, query/partial durable, owner/fence retained until verified compensation");
    }
}

fn load_profile(f: &Fixture) -> ExecutionProfile {
    let mut p = profile(f);
    p.experimental_candidate_save.as_mut().unwrap().allow_load = true;
    p
}
fn load_request(checkpoint: &str, id: &str) -> session_protocol::SessionLoadRequest {
    serde_json::from_value(json!({"checkpoint_id":checkpoint,"runtime_id":id})).unwrap()
}
#[tokio::test]
async fn candidate_load_restores_each_time_and_routes_live_turn_and_save() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let original = router
        .repository()
        .get_joint_checkpoint(&saved.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let k = router
        .repository()
        .get_joint_binding(original.binding.clone())
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    let mut ids = BTreeSet::new();
    for id in ["live-one", "live-two"] {
        let loaded = application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&saved.checkpoint_id, id),
            )
            .await
            .unwrap();
        assert_eq!(loaded.runtime_id, id);
        let record = router.repository().get(id).await.unwrap().unwrap();
        let target = crate::root_owner::loaded_target(&record, router.repository())
            .await
            .unwrap()
            .unwrap();
        assert!(ids.insert(target.id.clone()));
        assert_ne!(Some(&target.id), k.backing_id.as_ref());
        router
            .ensure_attached(&record, router.repository())
            .await
            .unwrap();
        assert!(router
            .check_alive(&record, router.repository())
            .await
            .unwrap());
        let mut context = f.ctx("A", "turn", id);
        context.intent_id = format!("turn-{id}");
        context.source_runtime_id = Some(id.into());
        context.target_runtime_id = None;
        let turn = router
            .submit_turn(
                context,
                record,
                serde_json::from_value(json!({"runtime_id":id,"text":"hello loaded"})).unwrap(),
                format!("turn-{id}"),
                router.repository(),
            )
            .await
            .unwrap();
        assert_eq!(
            turn.terminal.unwrap().await.unwrap().reply.as_deref(),
            Some("fixture reply")
        );
        let again = application
            .checkpoint(&SecurityContext::admin("operator"), checkpoint(id))
            .await
            .unwrap();
        let again = router
            .repository()
            .get_joint_checkpoint(&again.checkpoint_id)
            .await
            .unwrap()
            .unwrap();
        let derived = router
            .repository()
            .get_joint_binding(again.binding)
            .await
            .unwrap()
            .unwrap()
            .candidate
            .unwrap();
        assert_eq!(derived.provenance.source_native_id, target.id);
        assert_eq!(derived.root_binding, k.root_binding);
    }
    let current = router
        .repository()
        .get_joint_binding(original.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_eq!(current.state, "available");
    assert!(current.owner_intent_id.is_none());
    assert_eq!(current.backing_id, k.backing_id);
    assert_eq!(current.paired_checkpoint_id, k.paired_checkpoint_id);
    let calls = mutations(&f);
    assert_eq!(
        calls
            .iter()
            .filter(|c| c["method"] == "thinkthread.restore")
            .count(),
        2
    );
    assert!(calls
        .iter()
        .filter(|c| c["method"] == "thinkthread.restore")
        .all(|c| c["journal_checked"] == true));
    assert!(calls
        .iter()
        .filter(|c| c["method"] == "message.send")
        .all(|c| ids.contains(c["params"]["recipientThinkthreadId"].as_str().unwrap())));
}
#[tokio::test]
async fn candidate_load_missing_backing_is_durably_unavailable_without_mutations() {
    let f = fixture();
    let router = f.router(load_profile(&f), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let original = router
        .repository()
        .get_joint_checkpoint(&saved.checkpoint_id)
        .await
        .unwrap()
        .unwrap();
    let k = router
        .repository()
        .get_joint_binding(original.binding.clone())
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    let path = &f.configurations["A"].base_environment["XG_TEST_STATE"];
    let mut state: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    state["objects"]
        .as_object_mut()
        .unwrap()
        .remove(k.backing_id.as_deref().unwrap());
    std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
    let before = mutations(&f).len();
    for id in ["missing-one", "missing-two"] {
        assert!(application
            .load_checkpoint(
                &SecurityContext::admin("operator"),
                load_request(&saved.checkpoint_id, id)
            )
            .await
            .is_err());
    }
    assert_eq!(before, mutations(&f).len());
    let k = router
        .repository()
        .get_joint_binding(original.binding)
        .await
        .unwrap()
        .unwrap()
        .candidate
        .unwrap();
    assert_eq!(k.state, "unavailable");
    assert_eq!(k.blocker.as_deref(), Some("candidate_unavailable"));
    assert!(k.owner_intent_id.is_none());
}
#[tokio::test]
async fn candidate_startup_inputs_and_load_permission_fail_before_native_mutation() {
    let f = fixture();
    let mut p = profile(&f);
    let router = f.router(p.clone(), true).unwrap();
    f.open(&router, "A", "source").await.unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    let before = mutations(&f).len();
    let db_before = owned_snapshot::database(&f.root.path().join("db"));
    assert!(application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&saved.checkpoint_id, "denied")
        )
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
    assert_eq!(
        db_before,
        owned_snapshot::database(&f.root.path().join("db"))
    );
    let mut encoded =
        serde_json::to_value(p.experimental_candidate_save.as_ref().unwrap()).unwrap();
    assert!(encoded.get("allow_load").is_none());
    encoded["allow_load"] = json!(true);
    assert!(
        serde_json::from_value::<ExperimentalCandidateSavePermitV1>(encoded)
            .unwrap()
            .allow_load
    );
    std::fs::write(
        &p.candidate_startup.as_ref().unwrap().native_config,
        "[lsp]\nenabled=true\n[hooker]\ndefault=\"None\"\nenabled=[]\nplugins=[]\n",
    )
    .unwrap();
    assert!(application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .is_err());
    assert_eq!(before, mutations(&f).len());
    p.candidate_startup.as_mut().unwrap().lsp_enabled = true;
    assert!(f.revision(p).is_err());
}

#[path = "candidate_load.rs"]
mod load_tests;

#[path = "candidate_startup.rs"]
mod startup_tests;

#[path = "close.rs"]
mod close_tests;
#[tokio::test]
async fn loaded_host_uses_the_original_independent_observation_budget() {
    let f = fixture();
    let p = load_profile(&f);
    let config = f.configurations["A"].clone();
    let create=serde_json::from_value(json!({"agent":{"kind":"profile","name":"fixture"},"fs":config.fs_root,"allowSharedFs":false})).unwrap();
    let revision =
        ProfileRevision::root_with_host(p, &f.manifest("A"), config, create, 3000, 10000).unwrap();
    let router = ProfileRouter::assemble(
        f.guard.clone(),
        budget(),
        vec![revision],
        "A".into(),
        true,
        f.clock.clone(),
    )
    .unwrap();
    let request = f.request();
    let normalized = router
        .normalize(&SecurityContext::admin("operator"), &request)
        .await
        .unwrap();
    let caps = EffectiveCapabilities {
        runtime: Default::default(),
        sandbox: normalized.sandbox_capabilities.clone(),
    };
    router
        .open(
            f.ctx("A", "open", "source"),
            JointOpenInput {
                request,
                normalized,
                capabilities: caps,
            },
            router.repository(),
        )
        .await
        .unwrap();
    let application = app(&f, &router, true);
    let saved = application
        .checkpoint(&SecurityContext::admin("operator"), checkpoint("source"))
        .await
        .unwrap();
    application
        .load_checkpoint(
            &SecurityContext::admin("operator"),
            load_request(&saved.checkpoint_id, "loaded-observation"),
        )
        .await
        .unwrap();
    control(
        &f,
        json!({"reply_delay_method":"thinkthread.exec","reply_delay_ms":3500}),
    );
    let request = serde_json::from_value(
        json!({"runtime_id":"loaded-observation","command":["true"],"timeout_ms":3000}),
    )
    .unwrap();
    assert!(application
        .exec(&SecurityContext::admin("operator"), request)
        .await
        .is_ok());
    control(
        &f,
        json!({"reply_delay_method":"thinkthread.exec","reply_delay_ms":12000}),
    );
    let request = serde_json::from_value(
        json!({"runtime_id":"loaded-observation","command":["true"],"timeout_ms":3000}),
    )
    .unwrap();
    assert!(application
        .exec(&SecurityContext::admin("operator"), request)
        .await
        .is_err());
    let pending: Vec<_> = router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.stage == "unknown" && p.request.context.operation == "host_exec")
        .collect();
    assert_eq!(pending.len(), 1);
    let original = pending[0].native[0].0.operation_id.clone();
    control(
        &f,
        json!({"reply_delay_method":"operation.get","reply_delay_ms":3500}),
    );
    router
        .reconcile(pending[0].clone(), router.repository())
        .await
        .unwrap();
    assert_eq!(
        mutations(&f)
            .iter()
            .filter(|m| m["method"] == "thinkthread.exec" && m["params"]["operationId"] == original)
            .count(),
        1
    );
    assert!(!router
        .repository()
        .pending_joint_operations()
        .await
        .unwrap()
        .iter()
        .any(|p| p.admission.intent_id == pending[0].admission.intent_id && p.stage == "unknown"));
}

#[path = "host_cleanup.rs"]
mod host_cleanup_tests;

#[path = "candidate_append_interleaving.rs"]
pub(crate) mod append_interleaving;

#[test]
fn candidate_claim_crashes_keep_original_requests_unknown_without_resending() {
    for action in ["source_capture", "fork", "start", "backing_capture", "stop"] {
        let root = tempfile::tempdir().unwrap();
        process_input(root.path());
        std::fs::write(
            root.path().join("crash.json"),
            serde_json::to_vec(&json!({"phase":"claimed","action":action})).unwrap(),
        )
        .unwrap();
        let mut child = start_process(root.path(), "open-save", true);
        let marker = root.path().join("crash.json.reached");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !marker.exists() && std::time::Instant::now() < deadline {
            assert!(child.try_wait().unwrap().is_none());
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(marker.exists(), "{action}");
        let reached: Value = serde_json::from_slice(&std::fs::read(marker).unwrap()).unwrap();
        assert!(std::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", child.id())])
            .status()
            .unwrap()
            .success());
        child.wait().unwrap();
        std::fs::remove_file(root.path().join("crash.json")).unwrap();
        let identity = reached["operation_id"].as_str().unwrap();
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        let identities: Vec<(String, String, String)> = db
            .prepare(
                "SELECT intent_id,step,intent_json FROM joint_native_steps ORDER BY intent_id,step",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        drop(db);
        for _ in 0..2 {
            wait_process(
                root.path(),
                start_process(root.path(), "candidate-resume-blocked", false),
                "candidate-resume-blocked",
            );
        }
        let db = rusqlite::Connection::open(root.path().join("db")).unwrap();
        let (n, o): (String, String) = db
            .query_row(
                "SELECT intent_json,outcome_json FROM joint_native_steps WHERE operation_id=?1",
                [identity],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let native: JointNativeIntent = serde_json::from_str(&n).unwrap();
        let outcome: JointNativeOutcome = serde_json::from_str(&o).unwrap();
        assert_eq!(native.operation_id, identity);
        assert!(matches!(
            outcome.state,
            NativeOperationState::Unknown | NativeOperationState::NeedsRecovery
        ));
        assert_eq!(db.query_row("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder IS NOT NULL",[],|r|r.get::<_,u64>(0)).unwrap(),2);
        assert_eq!(
            db.query_row("SELECT count(*) FROM joint_checkpoints", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
        let calls = std::fs::read_to_string(root.path().join("A/trace")).unwrap();
        let mutation_count = calls
            .lines()
            .map(|v| serde_json::from_str::<Value>(v).unwrap())
            .filter(|v| v["method"] != "operation.get" && v["params"]["operationId"] == identity)
            .count();
        assert_eq!(mutation_count, 0, "{action}");
        let after: Vec<(String, String, String)> = db
            .prepare(
                "SELECT intent_id,step,intent_json FROM joint_native_steps ORDER BY intent_id,step",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(identities, after);
        assert_eq!(db.query_row("SELECT count(*) FROM joint_reservations WHERE kind='checkpoint' AND state='reserved'",[],|r|r.get::<_,u64>(0)).unwrap(),1);
        eprintln!("claimed crash action={action} original_uuid={identity} fresh_process_recovery=unknown held_fences=2 resends=0");
    }
}
