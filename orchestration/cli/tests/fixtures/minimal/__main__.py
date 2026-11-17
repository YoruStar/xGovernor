"""Minimal stdio algorithm for exercising run execution without a model."""
import json
import sys
import threading
import time

lock = threading.Lock()
run = None
branch = None

def send(value):
    with lock:
        print(json.dumps({"jsonrpc": "2.0", **value}), flush=True)

def call(name, **arguments):
    send({"id": name, "method": "host." + name, "params": {
        "plugin_id": run["plugin_id"], "run_id": run["run_id"],
        "timeout_ms": 1000, "idempotency_key": name, **arguments}})

def event(name, **fields):
    send({"method": "plugin." + name, "params": {
        "plugin_id": run["plugin_id"], "run_id": run["run_id"],
        "sequence": 2, **fields}})

def complete():
    time.sleep(json.loads(run["content"])["delay_ms"] / 1000)
    event("completed", result={"summary": "minimal algorithm completed", "answer": "one",
                              "selected_candidate_id": "selected", "branch_id": branch})

for line in sys.stdin:
    message = json.loads(line)
    method = message.get("method")
    if method == "plugin.initialize":
        send({"id": message["id"], "result": {"api_version": "mcts.rpc.v1", "plugin_version": "1",
              "required_host_capabilities": ["fork", "file_write", "exec"], "optional_host_capabilities": []}})
    elif method == "plugin.start":
        run = message["params"]
        send({"id": message["id"], "result": {"run_id": run["run_id"], "status": "accepted"}})
        call("fork", parent_state_id=run["root_state_id"], offline=False)
    elif method == "plugin.cancel":
        send({"id": message["id"], "result": {"run_id": run["run_id"], "status": "cancelling"}})
        event("cancelled", reason="user requested")
    elif method == "host.job.completed":
        threading.Thread(target=complete, daemon=True).start()
    elif method == "host.job.failed":
        event("failed", failure={"code": "job_failed", "message": "command failed"})
    elif message.get("id") == "fork":
        branch = message["result"]["branch_id"]
        call("file_write", branch_id=branch, path="new.txt", content_base64="b25l")
    elif message.get("id") == "file_write":
        call("exec", branch_id=branch, argv=["complete"], cwd="/testbed")
    elif message.get("error"):
        event("failed", failure=message["error"])
