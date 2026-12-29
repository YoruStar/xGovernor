"""Verify the actual OpenCode requests for two continuations of the winning solver."""
import json
import os
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from acp_model import Model, ThreadingHTTPServer


def launch(root, index, port):
    home = root / str(index)
    home.mkdir()
    repo = home / "repo"
    subprocess.run(["git", "init", "-q", repo], check=True)
    subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.org",
                    "commit", "--allow-empty", "-qm", "init"], cwd=repo, check=True)
    provider = {
        "name": "experiment", "package": "aisdk:@ai-sdk/openai-compatible",
        "settings": {"apiKey": "local-fixture", "baseURL": f"http://127.0.0.1:{port}/v1"},
        "models": {"fixture-model": {"name": "fixture", "limit": {"context": 100000, "output": 10000},
                                    "capabilities": {"tools": True, "input": ["text"], "output": ["text"]}}},
    }
    (home / "opencode.json").write_text(json.dumps({
        "update": "disable", "model": "fixture/fixture-model", "providers": {"fixture": provider},
    }))
    env = dict(os.environ, HOME=str(home), OPENCODE_CONFIG=str(home / "opencode.json"),
               XGOVERNOR_DATA_DIR=str(root / "data"), XDG_DATA_HOME=str(home / "data"),
               XDG_CONFIG_HOME=str(home / "config"), XDG_CACHE_HOME=str(home / "cache"),
               XDG_STATE_HOME=str(home / "state"))
    config = home / "config.json"
    config.write_text(json.dumps({
        "runs_dir": "runs", "agent": "opencode",
        "algorithms_dir": str(Path(__file__).resolve().parents[5] / "orchestration/algorithms"),
        "backends": [{"kind": "worktree", "driver": "own", "worktree": {
            "isolation": "none",
        }}],
        "python_executable": env["XGOVERNOR_TEST_PYTHON"],
    }))
    output = subprocess.check_output(["xg-go", "--config", config, "run", "-a", "crosssolve",
                                      "--param", "fork_policy=pre_write" if index else "fork_policy=fixed",
                                      "Change alpha.txt", "--repo", repo, "--json"], cwd=repo, env=env)
    return home / "runs" / json.loads(output)["run_id"]


def verify(index):
    repairs = []
    clean = []

    def command(prompt, history, results):
        if "Repair the requirement-backed failure" in prompt:
            assert '"leader_failed_ids": ["remaining"]' in prompt
            if results:
                clean.append("clean-repair" in json.dumps(results))
            else:
                repairs.append(history)
            return "test ! -e .xgovernor/verify.sh && grep -qx leader alpha.txt && echo clean-repair"
        if "Challenge the leader" in prompt:
            return "true"
        value = "leader" if "Start with public interfaces" in prompt else "other"
        return (f"mkdir -p .xgovernor && echo {value} > alpha.txt && "
                "echo 'if grep -qx leader alpha.txt; then echo PASS alpha; "
                "else echo FAIL alpha mismatch; fi; echo FAIL remaining missing; exit 1' > .xgovernor/verify.sh && "
                f"echo investigation-{value}")

    with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        root = Path(tmp).resolve()
        server.command = command
        threading.Thread(target=server.serve_forever, daemon=True).start()
        run = launch(root, index, server.server_port)
        for _ in range(300):
            if (run / "cleanup.json").exists():
                break
            time.sleep(0.5)
        server.shutdown()
        assert (run / "cleanup.json").exists()
        events = [json.loads(line)["payload"] for line in (run / "events.jsonl").read_text().splitlines()]
        patch = (run / "selected.patch").read_text()
        assert "+leader" in patch and "alpha.txt" in patch and ".xgovernor" not in patch, patch
        if index:
            assert any(e.get("name") == "read_prefix" and e["data"]["reason"] == "shared" for e in events)
        restored = [(e["data"]["node_id"], e["data"]["parent_id"]) for e in events
                    if e.get("name") == "history_restored"]
        assert sorted(restored) == [("R0", "B"), ("R1", "B")], [
            e for e in events if e.get("name") in {"history_fallback", "history_export_failed", "turn_failed"}
        ]
        parent = next(e["data"]["state_ref"] for e in events if e.get("name") == "evaluation"
                      and e["data"]["node_id"] == "B")
        continuations = [e["data"] for e in events if e.get("name") == "history_restored"]
        assert {e["product_state_ref"] for e in continuations} == {parent}
        history_refs = {e["state_ref"] for e in continuations}
        assert len(history_refs) == 1 and parent not in history_refs
        assert len(repairs) == 2 and clean == [True, True], (len(repairs), clean)
        for history in repairs:
            assert any(m["role"] == "user" and "Change alpha.txt" in str(m) for m in history)
            assert any(m["role"] == "assistant" and "operations completed" in str(m) for m in history)
            assert any(m["role"] == "assistant" and m.get("tool_calls") for m in history)
            assert any(m["role"] == "tool" and "investigation-leader" in str(m) for m in history)
            assert "investigation-other" not in str(history)
            assert "clean-repair" not in str(history)
        print("Inherited leader conversation, tool calls and results in both clean branches", index, flush=True)


if __name__ == "__main__":
    for mode in (0, 1):
        verify(mode)
