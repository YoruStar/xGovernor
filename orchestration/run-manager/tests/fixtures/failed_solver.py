#!/usr/bin/env python3
"""Fail the first ACP solver branch and let its sibling complete."""
import json
from pathlib import Path
import sys
import time


def callback(method, **params):
    print(json.dumps(dict(jsonrpc="2.0", id=method, method=method,
                          params=dict(sessionId="solver", **params))), flush=True)
    return json.loads(input())


def lose_receipt(product):
    # A symlink loop fails creation even under root, without filling the disk.
    command = r"""
import os, time
args = open(f"/proc/{os.getppid()}/cmdline", "rb").read().split(b"\0")
for suffix in (b".cancel", b".receipt"):
    path = next(arg for arg in args if arg.endswith(suffix))
    os.symlink(path, path)
open("answer.txt", "w").close()
time.sleep(60)
"""
    terminal = callback("terminal/create", command="python3", args=["-c", command],
                        cwd=str(product.parent))["result"]
    while not product.exists():
        time.sleep(.01)
    assert "error" in callback("terminal/kill", **terminal)


reject = False
for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if method == "initialize":
        reply["result"] = {"protocolVersion": 1}
    elif method in ("session/new", "_org.openeuler.xiaoo/session/import"):
        product = Path(request["params"]["cwd"]) / "answer.txt"
        reply["result"] = {"sessionId": "solver"}
    elif method == "session/prompt":
        first_turn = Path(__file__).with_name("first-turn")
        if Path(__file__).name == "idle" and not first_turn.exists():
            first_turn.touch()
            terminal = callback("terminal/create", command="sleep", args=["60"])["result"]
            status = callback("terminal/wait_for_exit", **terminal)["result"]
            meta = status["_meta"]["org.openeuler.xgovernor/terminal"]
            assert meta["timeoutSource"] == "tool_idle" and meta["stopConfirmed"]
            assert "result" in callback("terminal/release", **terminal)
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "solver", "update": {"sessionUpdate": "agent_thought_chunk",
                "content": {"type": "text", "text": "next attempt"}},
            }}), flush=True)
            assert json.loads(input())["method"] == "session/cancel"
            reply["result"] = {"stopReason": "cancelled"}
            print(json.dumps(reply), flush=True)
            continue
        if Path(__file__).name == "lost-receipt" and not first_turn.exists():
            # Losing the receipt can terminate this session before the callback returns.
            first_turn.write_text(str(product.parent))
            lose_receipt(product)
        else:
            if Path(__file__).name == "lost-receipt":
                assert not Path(first_turn.read_text()).exists()
            reject = not first_turn.exists()
            first_turn.touch()
            product.write_text("unverified\n" if product.exists() else "verified\n")
        reply["result"] = {"stopReason": "end_turn"}
    elif method == "_org.openeuler.xiaoo/session/export":
        if reject:
            reply["error"] = {"code": -32000, "message": "state export denied"}
        else:
            reply["result"] = {"state": {}}
    else:
        raise AssertionError(method)
    print(json.dumps(reply), flush=True)
