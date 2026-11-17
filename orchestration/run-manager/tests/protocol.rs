use std::process::Command;
use std::time::{Duration, Instant};

use orchestration_contract::event::{EventPayload, EventSource};
use orchestration_contract::execution::{BackendCapabilities, Isolation, NetworkPolicy};
use orchestration_contract::rpc::HostForkParams;
use orchestration_contract::run::*;
use orchestration_run_manager::config::{network_policy, BackendRegistration};
use orchestration_run_manager::{RunManager, Usage};
use serde_json::json;

fn backend(kind: BackendKind, offline: bool) -> BackendRegistration {
    BackendRegistration {
        kind,
        capabilities: BackendCapabilities {
            capabilities: Default::default(),
            network_policies: if offline {
                vec![NetworkPolicy::Offline]
            } else {
                vec![NetworkPolicy::AllowInternet]
            }
            .into_iter()
            .collect(),
            isolation: Isolation::Sandbox,
            joint_snapshots: true,
            independent_branches: true,
            can_reset_history: true,
        },
    }
}

fn request() -> StartRequest {
    serde_json::from_value(json!({
        "start_key": "caller-start", "goal": "repair", "content": "context",
        "code_source": {"kind": "task", "task": "swe_bench", "reference": "instance"},
        "config": {
            "budget": {"max_tokens": 1000, "max_time_ms": 60000},
            "network_policy": "offline", "backend": {"selection": "auto"},
            "requirements": {"capabilities": [], "isolation": "sandbox", "joint_snapshots": true, "independent_branches": true},
            "algorithm": {"namespace": "mcts", "version": "1", "schema": "v1", "parameters": {}}
        },
        "approval": {"budget": {"max_tokens": 1000, "max_time_ms": 60000}}
    })).unwrap()
}

fn open(root: &std::path::Path) -> RunManager {
    RunManager::open(root, vec![backend(BackendKind::E2b, true)]).unwrap()
}

#[test]
fn start_key_is_durable_and_conflicting_requests_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let manager = open(root.path());
    let run = manager.start_run(request()).unwrap();
    let next = open(root.path()).start_run(request()).unwrap();
    assert_eq!(run, next);
    let mut changed = request();
    changed.goal = "different".into();
    assert!(manager.start_run(changed).is_err());
    assert_eq!(
        manager
            .list_runs(ListRequest {
                source_session_id: None,
                cursor: None,
                limit: 10
            })
            .unwrap()
            .runs
            .len(),
        1
    );
}

#[test]
fn budget_approval_is_required_and_usage_stops_new_work() {
    let root = tempfile::tempdir().unwrap();
    let manager = open(root.path());
    let mut mismatched = request();
    mismatched.approval.budget.max_tokens += 1;
    assert!(manager.start_run(mismatched).is_err());
    let run = manager.start_run(request()).unwrap();
    manager.claim(&run.run_id).unwrap();
    assert!(manager
        .account_usage(
            &run.run_id,
            Usage {
                tokens: 900,
                cost_microunits: 0
            }
        )
        .unwrap());
    assert!(!manager
        .account_usage(
            &run.run_id,
            Usage {
                tokens: 1005,
                cost_microunits: 0
            }
        )
        .unwrap());
    let usage: Usage = serde_json::from_slice(
        &std::fs::read(root.path().join(run.run_id).join("usage.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(usage.tokens, 1005);
}

#[test]
fn cancellation_is_only_effective_after_worker_confirmation() {
    let root = tempfile::tempdir().unwrap();
    let manager = open(root.path());
    let run = manager.start_run(request()).unwrap();
    manager.claim(&run.run_id).unwrap();
    let cancel = CancelRequest {
        run_id: run.run_id.clone(),
        reason: "user requested".into(),
    };
    assert!(!manager.cancel_run(cancel.clone()).unwrap().effective);
    assert!(manager
        .finish(
            &run.run_id,
            RunStatus::Completed,
            CleanupStatus::Complete,
            None
        )
        .is_err());
    manager
        .finish(
            &run.run_id,
            RunStatus::Cancelled,
            CleanupStatus::Complete,
            None,
        )
        .unwrap();
    let response = manager.cancel_run(cancel).unwrap();
    assert!(response.effective);
    assert_eq!(response.status, RunStatus::Cancelled);
}

#[test]
fn disappeared_worker_becomes_interrupted_with_unknown_cleanup() {
    // Run this same case in a child to exercise actual worker identity and exit.
    if let Ok(root) = std::env::var("RUN_STORE_CHILD_ROOT") {
        let manager = open(std::path::Path::new(&root));
        let run = manager.start_run(request()).unwrap();
        manager.claim(&run.run_id).unwrap();
        std::fs::write(std::path::Path::new(&root).join("ready"), run.run_id).unwrap();
        std::thread::sleep(Duration::from_secs(20));
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "disappeared_worker_becomes_interrupted_with_unknown_cleanup",
        ])
        .env("RUN_STORE_CHILD_ROOT", root.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !root.path().join("ready").exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let id = std::fs::read_to_string(root.path().join("ready")).unwrap();
    let run = open(root.path())
        .result_run(ResultRequest { run_id: id })
        .unwrap()
        .run;
    assert_eq!(run.status, RunStatus::Interrupted);
    assert_eq!(run.cleanup, CleanupStatus::Unknown);
}

#[test]
fn events_are_durable_deduplicated_and_cursor_addressable() {
    let root = tempfile::tempdir().unwrap();
    let manager = open(root.path());
    let run = manager.start_run(request()).unwrap();
    manager.claim(&run.run_id).unwrap();
    let source = EventSource {
        source: "algorithm".into(),
        source_sequence: 1,
    };
    let payload = EventPayload::Selection {
        candidate_ids: vec![],
        reason: "no candidate".into(),
    };
    manager
        .record_event(&run.run_id, source.clone(), payload.clone())
        .unwrap();
    manager.record_event(&run.run_id, source, payload).unwrap();
    let first = manager
        .status_run(StatusRequest {
            run_id: run.run_id.clone(),
            after_sequence: 0,
            limit: 2,
        })
        .unwrap();
    assert_eq!(first.events.len(), 2);
    assert!(first.has_more);
    let next = open(root.path())
        .status_run(StatusRequest {
            run_id: run.run_id,
            after_sequence: first.next_sequence,
            limit: 10,
        })
        .unwrap();
    assert_eq!(next.events.len(), 1);
    assert_eq!(next.next_sequence, 3);
    assert!(!next.has_more);
    let lines =
        std::fs::read_to_string(root.path().join(&next.run.run_id).join("events.jsonl")).unwrap();
    assert_eq!(lines.lines().count(), 3);
}

#[test]
fn admission_never_falls_through_to_another_backend() {
    let root = tempfile::tempdir().unwrap();
    let manager = RunManager::open(
        root.path(),
        vec![
            backend(BackendKind::Thinkprocess, false),
            backend(BackendKind::E2b, true),
        ],
    )
    .unwrap();
    assert!(manager.start_run(request()).is_err());
    let mut explicit = request();
    explicit.config.backend = BackendSelection::Explicit(BackendKind::E2b);
    let run = manager.start_run(explicit).unwrap();
    assert_eq!(
        manager
            .result_run(ResultRequest { run_id: run.run_id })
            .unwrap()
            .run
            .backend,
        Some(BackendKind::E2b)
    );
}

#[test]
fn task_network_defaults_and_explicit_override_are_persisted() {
    let mut request = request();
    assert_eq!(
        network_policy(&request.code_source, None).unwrap(),
        NetworkPolicy::Offline
    );
    let deep = CodeSource::Task {
        task: "deepswe".into(),
        reference: "task".into(),
    };
    assert_eq!(
        network_policy(&deep, None).unwrap(),
        NetworkPolicy::AllowInternet
    );
    request.config.network_policy = network_policy(&deep, Some(NetworkPolicy::Offline)).unwrap();
    let root = tempfile::tempdir().unwrap();
    let manager = open(root.path());
    let run = manager.start_run(request).unwrap();
    let record: StartRequest = serde_json::from_slice(
        &std::fs::read(root.path().join(&run.run_id).join("config.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(record.config.network_policy, NetworkPolicy::Offline);
    manager.claim(&run.run_id).unwrap();
    let params: HostForkParams = serde_json::from_value(json!({
        "plugin_id": "mcts", "run_id": run.run_id, "timeout_ms": 1000,
        "idempotency_key": "fork", "parent_state_id": "root", "offline": false
    }))
    .unwrap();
    assert_eq!(
        manager.fork_request(params).unwrap().network_policy,
        NetworkPolicy::Offline
    );
}
