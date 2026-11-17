use async_trait::async_trait;
use serde_json::{json, Value};
use std::sync::Mutex;
use tokio::io::BufReader;
use xgovernor_mcp::{McpServer, RunAction, RunClient};

struct LocalClient {
    calls: Mutex<Vec<(RunAction, Value)>>,
    response: Result<Value, String>,
}

#[async_trait]
impl RunClient for LocalClient {
    async fn invoke(&self, action: RunAction, arguments: Value) -> Result<Value, String> {
        self.calls.lock().unwrap().push((action, arguments));
        self.response.clone()
    }
}

async fn forward(action: RunAction, name: &str, arguments: Value, reply: Value) {
    let client = LocalClient {
        calls: Mutex::new(Vec::new()),
        response: Ok(reply.clone()),
    };
    let server = McpServer::new(&client);
    let mut messages = vec![json!({"jsonrpc":"2.0", "id":7, "method":"tools/call",
        "params":{"name":name, "arguments":arguments}})];
    if action == RunAction::Start {
        messages.insert(
            0,
            json!({"jsonrpc":"2.0", "id":1, "method":"initialize",
            "params":{"protocolVersion":"2025-11-25", "capabilities":{},
            "clientInfo":{"name":"entry", "version":"1"}}}),
        );
        messages.insert(
            1,
            json!({"jsonrpc":"2.0", "method":"notifications/initialized"}),
        );
        messages.insert(2, json!({"jsonrpc":"2.0", "id":2, "method":"tools/list"}));
    }
    let input = messages
        .iter()
        .map(|v| format!("{v}\n"))
        .collect::<String>();
    let mut output = Vec::new();
    server
        .serve(BufReader::new(input.as_bytes()), &mut output)
        .await
        .unwrap();
    let responses: Vec<Value> = String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    if action == RunAction::Start {
        assert_eq!(responses.len(), 3);
        assert_eq!(responses[0]["result"]["protocolVersion"], "2025-11-25");
        let names: Vec<_> = responses[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "mcts_start",
                "mcts_status",
                "mcts_cancel",
                "mcts_result",
                "mcts_list"
            ]
        );
    }
    let response = responses.last().unwrap();
    assert_eq!(response["id"], 7);
    assert_eq!(response["result"]["structuredContent"]["result"], reply);
    assert_eq!(response["result"]["isError"], false);
    assert_eq!(*client.calls.lock().unwrap(), vec![(action, arguments)]);
}

#[async_trait]
impl RunClient for &LocalClient {
    async fn invoke(&self, action: RunAction, arguments: Value) -> Result<Value, String> {
        (*self).invoke(action, arguments).await
    }
}

#[tokio::test]
async fn start_forwards_acceptance_without_running_the_task() {
    forward(
        RunAction::Start,
        "mcts_start",
        json!({"start_key":"stable-key", "config":{
            "task":{"type":"swe_bench", "instance_id":"example"},
            "budget":{"max_tokens":20000, "max_time_ms":60000}, "budget_confirmed":true
        }}),
        json!({"run_id":"run-1", "state":"accepted"}),
    )
    .await;
}

#[tokio::test]
async fn status_forwards_cursor_and_application_failure() {
    forward(
        RunAction::Status,
        "mcts_status",
        json!({"run_id":"run-1", "cursor":"opaque"}),
        json!({"state":"running", "cursor":"next"}),
    )
    .await;
    let server = McpServer::new(LocalClient {
        calls: Mutex::new(Vec::new()),
        response: Err("Run not found".into()),
    });
    let response = server
        .handle(json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
        "params":{"name":"mcts_status", "arguments":{"run_id":"missing"}}}))
        .await
        .unwrap();
    assert_eq!(response["result"]["isError"], true);
    assert_eq!(response["result"]["content"][0]["text"], "Run not found");
}

#[tokio::test]
async fn cancel_preserves_pending_confirmation() {
    forward(
        RunAction::Cancel,
        "mcts_cancel",
        json!({"run_id":"run-1"}),
        json!({"effective":false, "state":"cancelling"}),
    )
    .await;
}

#[tokio::test]
async fn result_preserves_summary_and_artifact_references() {
    forward(
        RunAction::Result,
        "mcts_result",
        json!({"run_id":"run-1"}),
        json!({"summary":"Selected candidate", "patch_ref":"artifact:patch"}),
    )
    .await;
}

#[tokio::test]
async fn list_preserves_filters_and_pagination() {
    forward(
        RunAction::List,
        "mcts_list",
        json!({"cursor":"page-2", "state":"running"}),
        json!({"runs":[{"run_id":"run-1"}], "cursor":"page-3"}),
    )
    .await;
}
