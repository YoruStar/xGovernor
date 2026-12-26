use serde_json::{json, Value};
use std::process::Command;

#[test]
fn only_managed_commands_write_errors_to_stdout() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config.json");
    std::fs::write(
        &config,
        r#"{"runs_dir":"private-value","secret":"private-value"}"#,
    )
    .unwrap();
    for (managed, commands) in [
        (
            true,
            "run|status r|result r|cancel r|list|export r --output out|reap|reconcile-usage r",
        ),
        (
            false,
            "mcp|setup|install --target xiaoo|check|view|algorithms|list --ids",
        ),
    ] {
        for args in commands.split('|') {
            let out = Command::new(env!("CARGO_BIN_EXE_xg-go"))
                .arg("--config")
                .arg(&config)
                .arg("--json")
                .args(args.split_whitespace())
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(1), "{args}");
            if managed {
                assert_eq!(
                    serde_json::from_slice::<Value>(&out.stdout).unwrap()["error"]["code"],
                    "internal"
                );
                assert!(!String::from_utf8_lossy(&out.stdout).contains("private-value"));
            } else {
                assert!(!out.stderr.is_empty(), "{args}");
                if args == "check" {
                    // Successful probes still print their individual reports.
                    assert!(!String::from_utf8_lossy(&out.stdout).contains("\"error\""));
                } else {
                    assert!(out.stdout.is_empty(), "{args}");
                }
            }
        }
    }
}

#[test]
fn queries_read_committed_records_during_worker_write_without_backend_assembly() {
    let root = tempfile::tempdir().unwrap();
    let runs = root.path().join("runs");
    orchestration_run_manager::RunManager::open(&runs, vec![]).unwrap();
    let db = rusqlite::Connection::open(runs.join("runs.sqlite")).unwrap();
    let record = json!({
        "request": {"start_key":"key","goal":"goal","content":"", "code_source":{"kind":"snapshot","state_id":"state"},
            "config":{"network_policy":"offline","backend":{"selection":"auto"},
                "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}},
            "approval":{}},
        "summary":{"run_id":"run","status":"completed","summary":"done","backend":"e2b","cleanup":"complete"},
        "auto_apply":false,
        "owner":null,"accepted_ms":0,"started_ms":null,"usage":{"tokens":0,"cost_microunits":0},"result":null
    });
    db.execute(
        "INSERT INTO runs VALUES('run','key',?1)",
        [record.to_string()],
    )
    .unwrap();
    let mut second = record;
    second["summary"]["run_id"] = json!("z-new");
    second["summary"]["source_session"] = json!({"session_id": "scope"});
    db.execute(
        "INSERT INTO runs VALUES('z-new','second',?1)",
        [second.to_string()],
    )
    .unwrap();
    let config = root.path().join("config.json");
    std::fs::write(
        &config,
        json!({"runs_dir":runs,"algorithms_dir":"missing",
        "backends":[{"kind":"e2b","driver":"unavailable"}]})
        .to_string(),
    )
    .unwrap();
    db.execute_batch("BEGIN IMMEDIATE; UPDATE runs SET start_key='uncommitted' WHERE id='run';")
        .unwrap();
    let query = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .arg("--json")
            .output()
            .unwrap()
    };
    for args in [vec!["status", "run"], vec!["result", "run"], vec!["list"]] {
        let output = query(&args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            value.get("run").unwrap_or(&value["runs"][0])["status"],
            "completed"
        );
    }
    let inline = query(&["status", "run", "--after=0", "--limit=10"]);
    let spaced = query(&["status", "run", "--after-sequence", "0", "--limit", "10"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&inline.stdout).unwrap(),
        serde_json::from_slice::<Value>(&spaced.stdout).unwrap()
    );
    let invalid = query(&["status", "run", "--after_sequence", "0"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&invalid.stdout).unwrap()["error"]["code"],
        "invalid_request"
    );
    let ids = |options: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .arg("list")
            .args(options)
            .output()
            .unwrap()
    };
    let recent = ids(&["--ids"]);
    assert!(recent.status.success(), "{:?}", recent.stderr);
    assert_eq!(recent.stdout, b"z-new\nrun\n");
    assert_eq!(ids(&["--limit", "1", "--ids"]).stdout, b"z-new\n");
    assert_eq!(
        ids(&["--ids", "--source-session-id", "scope"]).stdout,
        b"z-new\n"
    );
    let failed = ids(&["--ids", "--cursor", "run"]);
    assert_eq!(failed.status.code(), Some(1));
    assert!(failed.stdout.is_empty() && !failed.stderr.is_empty());
    assert!(
        !runs.join("run/state.json").exists(),
        "queries must not write projections"
    );
    db.execute_batch("ROLLBACK").unwrap();
}
