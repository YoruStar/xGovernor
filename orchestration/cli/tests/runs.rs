#![cfg(feature = "test-support")]
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

struct Fixture {
    root: tempfile::TempDir,
    config: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("config.json");
        std::fs::write(&config, serde_json::to_vec(&json!({
            "runs_dir": "runs", "algorithms_dir": concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures"),
            "models": {}, "backends": [{"kind":"e2b","driver":"memory-test"}],
        })).unwrap()).unwrap();
        Self { root, config }
    }
    fn command(&self, args: &[&str]) -> std::process::Output {
        Command::new(env!("CARGO_BIN_EXE_mcts"))
            .arg("--config")
            .arg(&self.config)
            .args(args)
            .output()
            .unwrap()
    }
    fn call(&self, args: &[&str]) -> Value {
        let output = self.command(args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }
    fn start(&self, request: &Value) -> String {
        let path = self.root.path().join("request.json");
        std::fs::write(&path, serde_json::to_vec(request).unwrap()).unwrap();
        self.call(&["run", "--request", path.to_str().unwrap()])["run_id"]
            .as_str()
            .unwrap()
            .into()
    }
    fn directory(&self, id: &str) -> PathBuf {
        self.root.path().join("runs").join(id)
    }
    fn wait(&self, id: &str, status: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let value = self.call(&["result", id]);
            if value["run"]["status"] == status {
                return value;
            }
            assert!(Instant::now() < deadline, "expected {status}, got {value}");
            std::thread::sleep(Duration::from_millis(30));
        }
    }
}
fn request(delay: u64) -> Value {
    json!({
        "start_key":"unique-start", "goal":"repair", "content":json!({"delay_ms":delay}).to_string(),
        "code_source":{"kind":"snapshot","state_id":"root"},
        "config":{
            "budget":{"max_tokens":1000,"max_time_ms":10000}, "network_policy":"offline", "backend":{"selection":"auto"},
            "requirements":{"capabilities":["prepare_root","renew_run_lease","reclaim_run","export_workspace"],"isolation":"none","joint_snapshots":false,"independent_branches":true},
            "algorithm":{"namespace":"minimal","version":"1","schema":"v1","parameters":{"max_iters":1,"branching":1}}
        },
        "approval":{"budget":{"max_tokens":1000,"max_time_ms":10000}}
    })
}

#[test]
fn start_key_deduplicates_after_entry_exit_and_delivers_artifacts() {
    let f = Fixture::new();
    let request = request(800);
    let id = f.start(&request);
    assert_eq!(f.start(&request), id);
    let mut changed = request;
    changed["goal"] = json!("different");
    let path = f.root.path().join("changed.json");
    std::fs::write(&path, changed.to_string()).unwrap();
    assert!(!f
        .command(&["run", "--request", path.to_str().unwrap()])
        .status
        .success());
    let result = f.wait(&id, "completed");
    assert_eq!(result["run"]["cleanup"], "complete");
    assert_eq!(result["result"]["answer"], "one");
    assert!(f.directory(&id).join("workspace.tar").exists());
    assert!(
        std::fs::read_to_string(f.directory(&id).join("selected.patch"))
            .unwrap()
            .contains("+one")
    );
    assert_eq!(f.call(&["list"])["runs"].as_array().unwrap().len(), 1);
}

#[test]
fn budget_approval_and_execution_time_limit_are_enforced() {
    let f = Fixture::new();
    let mut request = request(5000);
    request["approval"]["budget"]["max_tokens"] = json!(999);
    let path = f.root.path().join("bad.json");
    std::fs::write(&path, request.to_string()).unwrap();
    assert!(!f
        .command(&["run", "--request", path.to_str().unwrap()])
        .status
        .success());
    request["approval"]["budget"]["max_tokens"] = json!(1000);
    request["config"]["budget"]["max_time_ms"] = json!(500);
    request["approval"]["budget"]["max_time_ms"] = json!(500);
    let id = f.start(&request);
    let result = f.wait(&id, "failed");
    assert_eq!(
        result["result"]["stop_reason"], "budget_exhausted",
        "{result}"
    );
    assert_eq!(result["run"]["cleanup"], "complete");
}

#[test]
fn cancellation_acceptance_precedes_confirmed_cleanup() {
    let f = Fixture::new();
    let id = f.start(&request(5000));
    f.wait(&id, "running");
    let accepted = f.call(&["cancel", &id]);
    assert_eq!(accepted["effective"], false);
    let result = f.wait(&id, "cancelled");
    assert_eq!(result["run"]["cleanup"], "complete");
    assert_eq!(f.call(&["cancel", &id])["effective"], true);
    assert!(result["result"].is_object());
}

#[test]
fn killed_worker_is_interrupted_instead_of_remaining_running() {
    let f = Fixture::new();
    let id = f.start(&request(5000));
    f.wait(&id, "running");
    let database = f.root.path().join("runs/runs.sqlite");
    let output = Command::new("python3").args(["-c", "import sqlite3,json,os,signal,sys; r=json.loads(sqlite3.connect(sys.argv[1]).execute('select record from runs where id=?',(sys.argv[2],)).fetchone()[0]); os.kill(r['owner']['pid'],signal.SIGKILL)"])
        .arg(database).arg(&id).output().unwrap();
    assert!(output.status.success());
    let result = f.wait(&id, "interrupted");
    assert_eq!(result["run"]["cleanup"], "unknown");
}

#[test]
fn events_use_durable_cursor_across_entry_processes() {
    let f = Fixture::new();
    let id = f.start(&request(100));
    f.wait(&id, "completed");
    let first = f.call(&["status", &id, "--limit", "2"]);
    assert_eq!(first["events"].as_array().unwrap().len(), 2);
    assert_eq!(first["has_more"], true);
    let cursor = first["next_sequence"].as_u64().unwrap();
    let next = f.call(&["status", &id, "--after-sequence", &cursor.to_string()]);
    assert!(next["events"]
        .as_array()
        .unwrap()
        .iter()
        .all(|event| event["sequence"].as_u64().unwrap() > cursor));
    let lines = std::fs::read_to_string(f.directory(&id).join("events.jsonl")).unwrap();
    assert_eq!(
        lines.lines().count(),
        2 + next["events"].as_array().unwrap().len()
    );
}

#[test]
fn selected_backend_rejection_never_falls_through() {
    use orchestration_compat::memory::MemoryBackend;
    use orchestration_contract::{
        execution::{Capability, ExecutionBackend},
        run::{BackendKind, StartRequest},
    };
    use orchestration_run_manager::{config::BackendRegistration, RunManager};
    let f = Fixture::new();
    let provider = MemoryBackend::new(false);
    let capable = provider.capabilities();
    let mut incompatible = capable.clone();
    incompatible.capabilities.remove(&Capability::RenewRunLease);
    let manager = RunManager::open(
        f.root.path().join("admission"),
        vec![
            BackendRegistration {
                kind: BackendKind::Thinkprocess,
                capabilities: incompatible,
            },
            BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: capable,
            },
        ],
    )
    .unwrap();
    let request: StartRequest = serde_json::from_value(request(100)).unwrap();
    assert!(manager.start_run(request).is_err());
}

#[test]
fn task_network_defaults_and_overrides_survive_real_fork_mapping() {
    use orchestration_contract::{execution::NetworkPolicy, run::CodeSource};
    use orchestration_run_manager::config::network_policy;
    let swe = CodeSource::Task {
        task: "swe_bench".into(),
        reference: "instance".into(),
    };
    let deep = CodeSource::Task {
        task: "deepswe".into(),
        reference: "instance".into(),
    };
    assert_eq!(network_policy(&swe, None).unwrap(), NetworkPolicy::Offline);
    assert_eq!(
        network_policy(&deep, None).unwrap(),
        NetworkPolicy::AllowInternet
    );
    let policy = network_policy(&deep, Some(NetworkPolicy::Offline)).unwrap();
    let f = Fixture::new();
    let mut request = request(100);
    request["config"]["network_policy"] = serde_json::to_value(policy).unwrap();
    let id = f.start(&request);
    f.wait(&id, "completed");
    let record: Value =
        serde_json::from_slice(&std::fs::read(f.directory(&id).join("config.json")).unwrap())
            .unwrap();
    assert_eq!(record["config"]["network_policy"], "offline");
}
