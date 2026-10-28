#![cfg(target_os = "linux")]
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use xgovernor_core::host_bytes_digest;
use xgovernor_thinkthread_client::{host::management_config_digest, ManagementConfig};

const ADMIN: &str = "synthetic-server-admin-credential";
const MODEL: &str = "synthetic-model-environment-credential";
struct Deployment {
    root: tempfile::TempDir,
    config: Value,
    environment: BTreeMap<String, String>,
    address: String,
}
struct Daemon {
    child: Child,
    log: PathBuf,
}

#[tokio::test]
async fn message_observation_budget_is_frozen_by_real_server_assembly() {
    let mut deployment = Deployment::new();
    deployment.config["revisions"][0]["message_observation_timeout_ms"] = json!(3_630_000);
    let daemon = deployment.ready().await;
    let read = || -> (String, String) {
        let db =
            rusqlite::Connection::open(deployment.root.path().join("data/xgovernor.db")).unwrap();
        db.query_row(
            "SELECT digest,references_json FROM execution_configurations WHERE revision='revision/A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let original = read();
    assert_eq!(
        serde_json::from_str::<Value>(&original.1).unwrap()["root_message"]
            ["observation_timeout_ms"],
        3_630_000
    );
    drop(daemon);
    let restarted = deployment.ready().await;
    assert_eq!(read(), original);
    drop(restarted);
    deployment.config["revisions"][0]["message_observation_timeout_ms"] = json!(3_630_001);
    deployment.refused("deployment_profiles");
    for invalid in [0, 86_400_001u64] {
        let mut invalid_deployment = Deployment::new();
        invalid_deployment.config["revisions"][0]["message_observation_timeout_ms"] =
            json!(invalid);
        invalid_deployment.refused("profile/manifest/revision");
    }
}
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Deployment {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let p = root.path();
        fs::set_permissions(p, fs::Permissions::from_mode(0o700)).unwrap();
        for name in [
            "state", "runtime", "config", "cache", "fs", "home", "locks", "data",
        ] {
            fs::create_dir(p.join(name)).unwrap();
            fs::set_permissions(p.join(name), fs::Permissions::from_mode(0o700)).unwrap();
        }
        fs::write(p.join("config/config.toml"), "[llm]\nprovider='openai'\n").unwrap();
        fs::write(
            p.join("data/tenants.toml"),
            format!("[admin]\ntokens=['{ADMIN}']\n"),
        )
        .unwrap();
        let environment = BTreeMap::from([
            ("HOME".into(), p.join("home").to_str().unwrap().into()),
            ("MODEL_API_KEY".into(), MODEL.into()),
        ]);
        let management = ManagementConfig {
            host_executable: "/usr/bin/true".into(),
            state_root: p.join("state"),
            runtime_root: p.join("runtime"),
            config_root: p.join("config"),
            cache_root: p.join("cache"),
            working_directory: p.join("fs"),
            fs_root: p.join("fs"),
            home_directory: p.join("home"),
            executable_search_path: vec!["/usr/bin".into()],
            base_environment: environment.clone(),
            connect_timeout: Duration::from_secs(1),
        };
        let release = json!({"public_sdk_commit":"6bef28e824b682cb7a2452855248a600af3c3491","release_version":"alpha13/0.1.0-27","architecture":"aarch64-unknown-linux-gnu","rpm_sha256":"7bdd0ec5f395cafbec4bef869f0468fb41ab8c0c4cedc26c0eefed7e91dcc939","management_fingerprint":"108b79fe36a3c321e292fdee278edcc5162f1e03eb443a5613f835b4f3b54737","builtin_extension_version_ref":"builtin-xiaoo/v7","endside_version_ref":"alpha13/fixture","session_format_ref":"alpha13/fixture","compatibility_evidence_ref":"alpha13/fixture"});
        let operations = json!(["message", "host_read", "host_write", "host_exec"]);
        let declaration = json!({"declaration_id":"alpha13/fixture","schema_version":1,"release_ref":"alpha13","public_contract_refs":["management/v2"],"operation_subset":operations,"usage_mode":"unknown","policy_subset":"empty","cancel_mode":"ordinary_checkpoint_required","observation_mode":"terminal_only","evidence_refs":{"message":"alpha13/fixture","host_read":"alpha13/fixture","host_write":"alpha13/fixture","host_exec":"alpha13/fixture"}});
        let profile = json!({"profile_id":"research","revision":"revision/A","owner_kind":"thinkthread_root_v1","runtime_kind":"thinkthread-root","backing_schema":"joint_v1","deployment_id":"deployment","context_ref":"context/A","context_digest":management_config_digest(&management),"tt_profile_ref":"xiaoo","model_refs":["model/fixed"],"secret_version_refs":{"MODEL_API_KEY":"secret/v1"},"release_ref":"alpha13","release":release,"declaration":declaration,"workload":"research","role":"research","policy":{},"required_capabilities":["message"],"research_limits":{"token_fuse_enabled":false,"wall_timeout_ms":1000,"expansion_bound":4},"enabled":true,"admission_mode":"experiment","experiment_allowlist":[{"approval_ref":"research/fixture","principal":"tenants.toml:admin","tenant_key":"admin","profile_revision":"revision/A","release_ref":"alpha13","workload":"research","capability_subset":operations,"expires_at_ms":4102444800000u64}]});
        let mut manifest =
            json!({"host_sha256":host_bytes_digest(&fs::read("/usr/bin/true").unwrap())});
        for key in [
            "owner_kind",
            "runtime_kind",
            "backing_schema",
            "deployment_id",
            "context_ref",
            "context_digest",
            "tt_profile_ref",
            "model_refs",
            "secret_version_refs",
            "release_ref",
            "release",
            "declaration",
        ] {
            manifest[key] = profile[key].clone();
        }
        let config = json!({"deployment_id":"deployment","lock_namespace":p.join("locks"),"provider_ledger_path":p.join("providers.db"),"budget":{"policy_ref":"research/budget","resources":{"session":{"total":4,"recovery_reserve":1},"root":{"total":4,"recovery_reserve":0},"checkpoint":{"total":8,"recovery_reserve":0},"operation":{"total":16,"recovery_reserve":2},"record_bytes":{"total":16000000,"recovery_reserve":1000000}}},"default_revision":"revision/A","revisions":[{"profile":profile,"manifest":manifest,"management":{"host_executable":management.host_executable,"state_root":management.state_root,"runtime_root":management.runtime_root,"config_root":management.config_root,"cache_root":management.cache_root,"working_directory":management.working_directory,"fs_root":management.fs_root,"home_directory":management.home_directory,"executable_search_path":management.executable_search_path,"environment_keys":["HOME","MODEL_API_KEY"],"connect_timeout_ms":1000},"create":{"agent":{"kind":"profile","name":"xiaoo","executableOverride":"/usr/bin/true"},"fs":p.join("fs"),"configDirOverride":p.join("config"),"allowSharedFs":false},"root_timeout_ms":2000,"host_observation_timeout_ms":40000,"endside_executable":"/usr/bin/true","endside_sha256":host_bytes_digest(&fs::read("/usr/bin/true").unwrap())}]});
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        Self {
            root,
            config,
            environment,
            address,
        }
    }
    fn refresh_context(&mut self) {
        let m = &self.config["revisions"][0]["management"];
        let environment: BTreeMap<String, String> = m["environment_keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| {
                let key = key.as_str().unwrap();
                (key.to_string(), self.environment[key].clone())
            })
            .collect();
        let digest = xgovernor_core::host_digest(
            &json!({"executable":m["host_executable"],"state":m["state_root"],"runtime":m["runtime_root"],"config":m["config_root"],"cache":m["cache_root"],"working":m["working_directory"],"fs":m["fs_root"],"home":m["home_directory"],"path":m["executable_search_path"],"environment":environment}),
        );
        self.config["revisions"][0]["profile"]["context_digest"] = json!(digest);
        self.config["revisions"][0]["manifest"]["context_digest"] = json!(digest);
    }
    fn spawn(&self) -> Daemon {
        let p = self.root.path();
        fs::write(p.join("deployment.json"), self.config.to_string()).unwrap();
        let log = p.join(format!("daemon-{}.log", uuid::Uuid::new_v4()));
        let output = fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_xgovernor-server"))
            .env_clear()
            .envs(&self.environment)
            .env("PATH", "/usr/bin:/bin")
            .env("XGOVERNOR_DATA_DIR", p.join("data"))
            .env("XGOVERNOR_BIND_ADDR", &self.address)
            .env("XGOVERNOR_TENANT_BIND_ADDR", "127.0.0.1:0")
            .env("XGOVERNOR_TT_DEPLOYMENT_CONFIG", p.join("deployment.json"))
            .env("RUST_LOG", "warn")
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .spawn()
            .unwrap();
        Daemon { child, log }
    }
    fn refused(&self, field: &str) {
        let mut daemon = self.spawn();
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = daemon.child.try_wait().unwrap() {
                assert!(!status.success());
                break;
            }
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(20));
        }
        let log = fs::read_to_string(&daemon.log).unwrap();
        assert!(log.contains(field), "{log}");
        assert!(!log.contains(ADMIN));
        assert!(!log.contains(MODEL));
    }
    async fn ready(&self) -> Daemon {
        let mut daemon = self.spawn();
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(
                daemon.child.try_wait().unwrap().is_none(),
                "{}",
                fs::read_to_string(&daemon.log).unwrap()
            );
            if reqwest::Client::new()
                .get(format!("http://{}/api/v1/health", self.address))
                .bearer_auth(ADMIN)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return daemon;
            }
            assert!(Instant::now() < until);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    fn assert_not_persisted(&self, values: &[&str]) {
        fn check(path: &std::path::Path, values: &[&str]) {
            for entry in fs::read_dir(path).unwrap() {
                let p = entry.unwrap().path();
                if p.is_dir() {
                    check(&p, values);
                } else if p.file_name().unwrap() != "tenants.toml" {
                    let raw = fs::read(&p).unwrap();
                    for value in values {
                        assert!(
                            !raw.windows(value.len()).any(|b| b == value.as_bytes()),
                            "protected content in {}",
                            p.display()
                        );
                    }
                }
            }
        }
        check(&self.root.path().join("data"), values);
        for entry in fs::read_dir(self.root.path()).unwrap() {
            let p = entry.unwrap().path();
            if p.extension().is_some_and(|e| e == "log") {
                let raw = fs::read(p).unwrap();
                for value in values {
                    assert!(!raw.windows(value.len()).any(|b| b == value.as_bytes()));
                }
            }
        }
    }
}
#[test]
fn main_refuses_server_credentials_and_agent_arguments_before_publication() {
    for secret in [ADMIN, "synthetic-provider-server-credential"] {
        let mut f = Deployment::new();
        f.environment.insert("MODEL_API_KEY".into(), secret.into());
        if secret != ADMIN {
            f.environment.insert("E2B_API_KEY".into(), secret.into());
        }
        f.refresh_context();
        f.refused("server_credentials");
        f.assert_not_persisted(&[secret]);
    }
    let mut f = Deployment::new();
    f.config["revisions"][0]["create"]["agentArgs"] = json!(["synthetic-argument-secret"]);
    f.refused("create.agentArgs");
    f.assert_not_persisted(&["synthetic-argument-secret"]);
}
#[tokio::test]
async fn main_protects_reloaded_and_generated_bearers() {
    let f = Deployment::new();
    let daemon = f.ready().await;
    let client = reqwest::Client::new();
    let next = "synthetic-reloaded-admin-credential";
    fs::write(
        f.root.path().join("data/tenants.toml"),
        format!("[admin]\ntokens=['{next}']\n"),
    )
    .unwrap();
    assert!(Command::new("/bin/kill")
        .args(["-HUP", &daemon.child.id().to_string()])
        .status()
        .unwrap()
        .success());
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let status = client
            .get(format!("http://{}/api/v1/health", f.address))
            .bearer_auth(next)
            .send()
            .await
            .unwrap()
            .status();
        if status.is_success() {
            break;
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let response = client
        .post(format!("http://{}/api/v1/admin/tenants", f.address))
        .bearer_auth(next)
        .json(&json!({"tenant_id":"new","principal":"synthetic"}))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "{}",
        response.text().await.unwrap()
    );
    let generated: Value = response.json().await.unwrap();
    let token = generated["token"].as_str().unwrap();
    for value in [ADMIN, next, token] {
        let response=client.post(format!("http://{}/api/v1/sessions/open",f.address)).bearer_auth(next).json(&json!({"runtime_kind":"thinkthread-root","conversation_id":value,"sender_id":"sender"})).send().await.unwrap();
        assert!(!response.status().is_success());
        let text = response.text().await.unwrap();
        assert!(!text.contains(value));
    }
    drop(daemon);
    f.assert_not_persisted(&[ADMIN, next, token]);
}
#[tokio::test]
async fn provider_owner_excludes_other_deployments_and_survives_restart() {
    let first = Deployment::new();
    let daemon = first.ready().await;
    let mut other = Deployment::new();
    other.config["provider_ledger_path"] = first.config["provider_ledger_path"].clone();
    other.refused("provider_ledger_path.ownership");
    drop(daemon);
    other.refused("provider_ledger_path.ownership");
    let daemon = first.ready().await;
    drop(daemon);
}
#[test]
fn main_refuses_unowned_provider_records() {
    let f = Deployment::new();
    let ledger = f.config["provider_ledger_path"].as_str().unwrap();
    let db = rusqlite::Connection::open(ledger).unwrap();
    db.execute_batch("CREATE TABLE provider_instances(id TEXT);INSERT INTO provider_instances VALUES('unowned');").unwrap();
    drop(db);
    f.refused("unowned_provider_data");
}
#[tokio::test]
async fn failed_first_assembly_can_retry_but_missing_original_ledger_is_refused() {
    let mut f = Deployment::new();
    f.config["default_revision"] = json!("missing");
    f.refused("deployment_profiles");
    f.config["default_revision"] = json!("revision/A");
    let daemon = f.ready().await;
    drop(daemon);
    let daemon = f.ready().await;
    drop(daemon);
    fs::remove_file(f.config["provider_ledger_path"].as_str().unwrap()).unwrap();
    f.refused("provider_ledger_path.original");
}
