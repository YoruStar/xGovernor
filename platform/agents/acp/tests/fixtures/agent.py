import json
import subprocess
import sys


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def callback(method, **params):
    send(id="callback", method=method, params={"sessionId": session, **params})
    response = json.loads(sys.stdin.readline())
    assert response["id"] == "callback"
    return response


def update(session, text):
    send(method="session/update", params={"sessionId": session, "update": {
        "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text},
    }})


def tool(call, status, **fields):
    send(method="session/update", params={"sessionId": session, "update": {
        "sessionUpdate": "tool_call", "toolCallId": str(call), "title": "read", "status": status,
        **fields,
    }})


scenario = sys.argv[1]
session = "fixture"
pending = None
for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": 1}
    elif method == "session/new":
        result = {"sessionId": session}
    elif method == "_fixture":
        update("other-session", "interleaved")
        result = {}
    elif method == "session/prompt":
        assert request["params"]["sessionId"] == session
        if scenario == "exit_during_prompt":
            update(session, "partial")
            sys.exit(1)
        if scenario == "ignore_cancel":
            child = subprocess.Popen(["sleep", "60"])
            tool(0, "in_progress")
            continue
        if scenario == "full_reads":
            for path in ["/lines", "/bytes"]:
                assert "error" in callback("fs/read_text_file", path=path)
            assert callback("fs/read_text_file", path="/exact")["result"]["content"] == "你\r\n"
        if scenario == "path_errors":
            terminal = callback("terminal/create", command="pwd", cwd="/outside")["result"]
            for response in (
                callback("fs/read_text_file", path="/outside"),
                callback("fs/write_text_file", path="/outside", content="data"),
                callback("terminal/wait_for_exit", **terminal),
                callback("terminal/output", **terminal),
            ):
                assert response["error"]["code"] == -32602
                assert response["error"]["data"]["reason"] == "permission_denied"
            assert "result" in callback("terminal/release", **terminal)
            for command, cwd, reason in (
                ("pwd", "/missing", "invalid_path"),
                ("pwd", "/file", "invalid_path"),
                ("rejected", "/", "not_started"),
                ("cancel_before_start", "/", "not_started"),
            ):
                terminal = callback("terminal/create", command=command, cwd=cwd)["result"]
                if command == "cancel_before_start":
                    assert "result" in callback("terminal/kill", **terminal)
                for method in ("terminal/wait_for_exit", "terminal/output"):
                    error = callback(method, **terminal)["error"]
                    assert error["code"] == -32602 and error["data"]["reason"] == reason
                    assert "private diagnostics" not in json.dumps(error)
                assert "result" in callback("terminal/release", **terminal)
            assert callback("fs/read_text_file", path="/invalid")["error"]["code"] == -32602
            assert callback("fs/read_text_file", path="/offline")["error"]["code"] == -32603
        if scenario == "terminal_stops":
            sibling = callback("terminal/create", command="run")["result"]
            terminal = callback("terminal/create", command="run")["result"]
            assert "result" in callback("terminal/kill", **terminal)
            assert callback("terminal/wait_for_exit", **terminal)["result"]["exitCode"] == 137
            assert "result" in callback("terminal/release", **terminal)
            for command, code, timed_out in (("timeout", 143, True), ("timeout0", 0, True), ("exit143", 143, False)):
                terminal = callback("terminal/create", command=command)["result"]
                status = callback("terminal/wait_for_exit", **terminal)["result"]
                output = callback("terminal/output", **terminal)["result"]
                assert status == output["exitStatus"] and status["exitCode"] == code
                meta = status["_meta"]["org.openeuler.xgovernor/terminal"]
                assert meta["timedOut"] is timed_out and meta["stopConfirmed"] is True
                assert meta["timeoutMs"] == 2500
                if timed_out:
                    assert meta["timeoutSource"] == "sandbox"
                assert output["output"] == ("partial" if command == "timeout" else "output")
                assert output["truncated"] is (command == "timeout")
                assert "result" in callback("terminal/release", **terminal)
            assert "exitStatus" not in callback("terminal/output", **sibling)["result"]
            assert "result" in callback("terminal/release", **sibling)
            assert "result" in callback("fs/read_text_file", path="/exact")
        if scenario == "cleanup":
            terminal = callback("terminal/create", command="run")["result"]
            sibling = callback("terminal/create", command="run")["result"]
            tool(0, "in_progress")
            pending = request["id"]
            continue
        if scenario == "lost_terminal":
            for command in ("disconnect", "no_receipt", "unconfirmed_exit"):
                terminal = callback("terminal/create", command=command)["result"]
                for method in ("wait_for_exit", "output", "kill", "release", "output"):
                    response = callback("terminal/" + method, **terminal)
                    assert response["error"]["code"] == -32603 and "result" not in response
            assert "result" in callback("fs/read_text_file", path="/exact")
            tool(0, "completed")
        if scenario in ("withdraw_write", "lost_write"):
            send(id="write", method="fs/write_text_file",
                 params={"sessionId": session, "path": "/out", "content": "data"})
            assert "result" in callback("fs/read_text_file", path="/started")
            send(method="$/cancel_request", params={"requestId": "write"})
            if scenario == "lost_write":
                sys.exit(1)
            update(session, "finish")
            receipt = json.loads(sys.stdin.readline())
            assert receipt["id"] == "write" and "result" in receipt
        if scenario == "orphan_result":
            tool(0, "completed", sessionUpdate="tool_call_update", rawInput={}, rawOutput="ok")
        if scenario == "burst":
            for i in range(128):
                tool(i, "completed")
            for page, marker in [({"limit": 10}, "read_lines=1"), ({"line": 2}, "tool_output_bytes=5")]:
                content = callback("fs/read_text_file", path="/input", **page)["result"]["content"]
                assert marker in content and "hidden" not in content
                assert content.startswith("你\n" if "line" in page else "first\n")
        if scenario == "stream":
            for callback_id in ["first", 2]:
                send(id=callback_id, method="fs/read_text_file",
                     params={"sessionId": session if callback_id == "first" else "other-session",
                             "path": f"/{callback_id}"})
            second = json.loads(sys.stdin.readline())
            assert second["id"] == 2 and second["result"]["content"] == "/2"
        if scenario == "cancel":
            send(id="permission", method="session/request_permission", params={
                "sessionId": session, "toolCall": {"toolCallId": "tool"}, "options": [],
            })
            send(method="$/cancel_request", params={"requestId": "permission"})
            withdrawn = json.loads(sys.stdin.readline())
            assert withdrawn["id"] == "permission" and withdrawn["error"]["code"] == -32800
        update(session, "hello")
        if scenario == "stream":
            first = json.loads(sys.stdin.readline())
            assert first["id"] == "first" and first["result"]["content"] == "/first"
        update(session, " world")
        if scenario == "cancel":
            pending = request["id"]
            continue
        result = {"stopReason": "end_turn"}
    elif method == "session/cancel":
        if scenario == "cleanup":
            assert callback("terminal/wait_for_exit", **sibling)["result"]["exitCode"] == 137
            assert "error" in callback("fs/read_text_file", path="/exact")
            assert "error" in callback("fs/write_text_file", path="/out", content="data")
            assert "error" in callback("terminal/create", command="new")
            assert "error" in callback("terminal/kill", sessionId="other", **terminal)
            assert "error" in callback("terminal/release", terminalId="unknown")
            assert "result" in callback("terminal/kill", **terminal)
            assert callback("terminal/wait_for_exit", **terminal)["result"]["exitCode"] == 137
            output = callback("terminal/output", **terminal)["result"]
            assert output["output"] == "partial" and output["truncated"]
            assert "result" in callback("terminal/release", **terminal)
            assert "error" in callback("terminal/output", **terminal)
            tool(0, "completed", rawInput={}, rawOutput=output)
        if scenario == "ignore_cancel":
            tool(0, "completed")
            continue
        assert request["params"]["sessionId"] == "fixture" and pending is not None
        send(id=pending, result={"stopReason": "cancelled"})
        pending = None
        scenario = "resume"
        continue
    else:
        raise AssertionError(method)
    send(id=request["id"], result=result)
    if method == "session/new" and scenario == "exit":
        sys.exit(1)
