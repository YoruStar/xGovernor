"""Exercise stdio and terminal entry lifetimes against detached worktree workers."""

import json
import os
from pathlib import Path
import pty
import select
import subprocess
import sys
import tempfile
import time


ALGORITHM = """
import json
from pathlib import Path

def send(**message):
    print(json.dumps(dict(jsonrpc="2.0", **message)), flush=True)

init = json.loads(input())
send(id=init["id"], result=dict(api_version="mcts.rpc.v1", plugin_version="1",
    required_host_capabilities=[], optional_host_capabilities=[]))
start = json.loads(input())
params = start["params"]
run = params["run_id"]
send(id=start["id"], result=dict(run_id=run, status="accepted"))
Path("algorithm-ready").touch()
json.loads(input())
send(method="plugin.cancelled", params=dict(run_id=run, plugin_id=params["plugin_id"], sequence=1))
"""


def until(check, timeout=20):
    deadline = time.monotonic() + timeout
    while not (value := check()):
        assert time.monotonic() < deadline, f"timed out waiting for {check}"
        time.sleep(0.05)
    return value


def rpc(process, name, arguments):
    request = dict(jsonrpc="2.0", id=1, method="tools/call",
                   params=dict(name=name, arguments=arguments))
    process.stdin.write(json.dumps(request).encode() + b"\n")
    process.stdin.flush()
    assert select.select([process.stdout], [], [], 20)[0], "MCP response timed out"
    response = json.loads(process.stdout.readline())
    assert response["result"]["isError"] is False, response
    return response["result"]["structuredContent"]["result"]["run_id"]


def state(runs, run, status):
    path = runs / run / "state.json"
    value = json.loads(path.read_text()) if path.exists() else {}
    if value.get("status") in {"failed", "interrupted"} and value["status"] != status:
        stderr = path.with_name("algorithm.stderr")
        raise AssertionError((value, stderr.read_text() if stderr.exists() else ""))
    return value if value.get("status") == status else None


def exercise(root, cli, installer, native_fixture):
    runs, repository = root / "runs", root / "repository"
    config = root / ".config/xg-go/config.json"
    config.parent.mkdir(parents=True)
    python = root / "python"
    python.write_text(f"""#!{sys.executable}
import os, sys, time
from pathlib import Path
if "-m" in sys.argv:
    sys.stdout.write(" " * 262144)
    sys.stdout.flush()
    Path(__file__).with_name("validating").write_text(str(os.getpid()))
    time.sleep(60)
else:
    os.execv(sys.executable, [sys.executable, *sys.argv[1:]])
""")
    python.chmod(0o700)
    config.write_text(json.dumps(dict(runs_dir=str(runs), algorithms_dir=str(root / "algorithms"),
                                     python_executable=str(python),
                                     backends=[dict(kind="worktree", driver="own",
                                                    worktree=dict(isolation="none"))])))
    algorithm = root / "algorithms/fixture/__main__.py"
    algorithm.parent.mkdir(parents=True)
    algorithm.write_text(ALGORITHM)
    (root / "xg-go").symlink_to(cli)
    _, body = Path(native_fixture).read_bytes().split(b"\n", 1)
    for agent in ("opencode", "xiaoo"):
        directory = root / f"{agent}-bin"
        directory.mkdir()
        executable = directory / agent
        executable.write_bytes(b"#!" + os.fsencode(sys.executable) + b"\n" + body)
        executable.chmod(0o700)
    path = os.pathsep.join(map(str, (root, root / "opencode-bin", root / "xiaoo-bin", os.environ["PATH"])))
    env = dict(os.environ, HOME=str(root), XDG_CONFIG_HOME=str(root / ".config"),
               XGOVERNOR_DATA_DIR=str(root / ".xgovernor"), PATH=path)
    env.pop("XG_GO_MCP_URL", None)
    subprocess.run(["git", "init", "-q", repository], check=True, env=env)
    (repository / "fixture.txt").write_text("worktree fixture\n")
    subprocess.run(["git", "-C", repository, "add", "fixture.txt"], check=True, env=env)
    subprocess.run(["git", "-C", repository, "-c", "user.name=Fixture", "-c",
                    "user.email=fixture@example.invalid", "commit", "-qm", "fixture"],
                   check=True, env=env)
    xiaoo = root / "xiaoo-config"
    subprocess.run([sys.executable, "-B", installer, "--config", config, "--config-dir", xiaoo],
                   check=True, env=env)
    entry = json.loads((xiaoo / "mcp.json").read_text())["mcpServers"]["xg-go"]
    assert entry["transport"] == "stdio", entry
    goal = f"--repo {repository} -a fixture --param max_iters=1 --param branching=2"

    def start(process, text):
        return rpc(process, "xg_go_command", {"start_key": text, "command": f"{goal} -- {text}"})

    def mcp(command):
        return subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    master, terminal = pty.openpty()
    try:
        started = subprocess.run([cli, "run", "--detach", "--agent", "xiaoo",
                                  "--repo", repository, "-a", "fixture",
                                  "--param", "max_iters=1", "--param", "branching=2",
                                  "--", "wait"], env=env, stdout=terminal, stderr=subprocess.PIPE,
                                 timeout=20, check=True)
        assert b"worktree.isolation" in started.stderr and b"host files" in started.stderr
        assert select.select([master], [], [], 5)[0], "missing CLI receipt"
        line = os.read(master, 1024).decode().strip()
        assert line.startswith("Run ") and line.endswith(" accepted"), line
        run = line.split()[1]
        until((runs / run / "algorithm-ready").exists)
        independent = run
    finally:
        os.close(terminal)
        os.close(master)

    command = [entry["command"], *entry["args"]]
    with mcp(command) as connection, mcp(command) as other:
        run = start(connection, "wait")
        until((runs / run / "algorithm-ready").exists)
        foreign = start(other, "other")
        until((runs / foreign / "algorithm-ready").exists)
        assert start(connection, "other") == foreign

        def send(**message):
            connection.stdin.write(json.dumps(dict(jsonrpc="2.0", **message)).encode() + b"\n")
            connection.stdin.flush()

        send(id=2, method="tools/call", params=dict(name="run_follow", arguments=dict(run_id=run)))
        send(method="notifications/cancelled", params=dict(requestId=2))
        send(id=3, method="ping")
        assert json.loads(connection.stdout.readline())["id"] == 3
        assert state(runs, run, "running")
        send(id=4, method="tools/call", params=dict(name="xg_go_command", arguments=dict(
            command="-a mcts slow", algorithm_parameters=dict(padding="x" * 262144))))
        marker = root / "validating"
        until(lambda: marker.exists() and marker.stat().st_size)
        validator = int(marker.read_text())
        connection.stdin.close()
        until(lambda: state(runs, run, "cancelling") or state(runs, run, "cancelled"), timeout=1)
        assert connection.wait(timeout=2) == 0
        try:
            os.kill(validator, 0)
        except ProcessLookupError:
            pass
        else:
            raise AssertionError("validator survived disconnect")
        assert until(lambda: state(runs, run, "cancelled"))["cleanup"] == "complete"
        assert state(runs, foreign, "running") and state(runs, independent, "running")

        # A broken response pipe must wake a reader waiting on an incomplete frame.
        other.stdout.close()
        other.stdin.write(b'{"jsonrpc":"2.0","id":2,"method":"ping"}\n{')
        other.stdin.flush()
        assert other.wait(timeout=3) != 0
        assert until(lambda: state(runs, foreign, "cancelled"))["cleanup"] == "complete"
        assert state(runs, independent, "running")
    with mcp(command) as blocked:
        run = start(blocked, "backpressure")
        until((runs / run / "algorithm-ready").exists)
        ping = dict(jsonrpc="2.0", id="x" * 262144, method="ping")
        blocked.stdin.write(json.dumps(ping).encode() + b"\n")
        blocked.stdin.flush()
        assert select.select([blocked.stdout], [], [], 5)[0]
        blocked.stdin.write(b'{"jsonrpc":"2.0","id":5,"method":"ping"}\nbad\n' * 80)
        blocked.stdin.close()
        until(lambda: state(runs, run, "cancelling") or state(runs, run, "cancelled"), timeout=1)
        assert blocked.wait(timeout=2.5) == 0
        assert until(lambda: state(runs, run, "cancelled"))["cleanup"] == "complete"
    subprocess.run([cli, "cancel", independent], env=env, check=True)
    until(lambda: state(runs, independent, "cancelled"))


with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory), *sys.argv[1:])
