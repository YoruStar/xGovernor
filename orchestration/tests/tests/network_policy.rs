use orchestration_contract::execution::NetworkPolicy;
use orchestration_contract::rpc::HostCall;
use orchestration_contract::run::RunConfig;
use serde_json::json;

fn recorded_config(policy: NetworkPolicy) -> RunConfig {
    serde_json::from_value(json!({
        "network_policy": policy,
        "backend": {"selection": "explicit", "backend": "e2b"},
        "requirements": {
            "capabilities": [], "isolation": "sandbox",
            "joint_snapshots": true, "independent_branches": true
        },
        "algorithm": {
            "namespace": "mcts", "version": "1", "schema": "config-v1",
            "parameters": {}
        }
    }))
    .unwrap()
}

fn wire_fork() -> serde_json::Value {
    json!({
        "plugin_id": "mcts", "run_id": "run", "timeout_ms": 30000,
        "idempotency_key": "fork", "parent_state_id": "root"
    })
}

#[test]
fn algorithm_forks_inherit_policy_with_or_without_history() {
    let config = recorded_config(NetworkPolicy::Offline);
    let mut params = wire_fork();
    for inherit_history in [true, false] {
        params["inherit_history"] = json!(inherit_history);
        let call: HostCall =
            serde_json::from_value(json!({"method": "host.fork", "params": params})).unwrap();
        let HostCall::Fork(wire) = call else {
            panic!("expected fork mapping");
        };
        let request = wire.into_backend_request(&config);
        assert_eq!(request.network_policy, NetworkPolicy::Offline);
        assert_eq!(request.inherit_history, inherit_history);
    }
}

#[test]
fn fork_environment_is_a_closed_choice_independent_of_history() {
    use orchestration_contract::execution::EnvironmentRestore;
    let config = recorded_config(NetworkPolicy::AllowInternet);
    let parse =
        |params| serde_json::from_value::<HostCall>(json!({"method":"host.fork","params":params}));
    let HostCall::Fork(default) = parse(wire_fork()).unwrap() else {
        panic!()
    };
    assert_eq!(
        default.into_backend_request(&config).environment_restore,
        EnvironmentRestore::Full
    );
    for mode in [
        EnvironmentRestore::Full,
        EnvironmentRestore::Baseline,
        EnvironmentRestore::None,
    ] {
        let mut params = wire_fork();
        params["environment_restore"] = json!(mode);
        params["inherit_history"] = json!(false);
        let HostCall::Fork(wire) = parse(params).unwrap() else {
            panic!()
        };
        let request = wire.into_backend_request(&config);
        assert_eq!(request.environment_restore, mode);
        assert!(!request.inherit_history);
    }
    for invalid in [
        json!("unknown"),
        json!("/host/path"),
        json!(null),
        json!({"baseline":null}),
    ] {
        let mut params = wire_fork();
        params["environment_restore"] = invalid;
        assert!(parse(params).is_err());
    }
}
