"""Local control and process endpoints for the cold-attachment diff test."""
import base64
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import select
import sys
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import parse_qs, urlsplit


KEY = os.environ.pop("XGOVERNOR_E2B_FIXTURE_KEY")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.headers.get("X-API-Key") != KEY or self.path != "/sandboxes/fixture":
            self.send_error(404)
            return
        self.server.attachments += 1
        self.reply(json.dumps({"state": "running", "envdAccessToken": KEY}).encode(), "application/json")

    def do_POST(self):
        if self.headers.get("X-Access-Token") != KEY and self.headers.get("X-API-Key") != KEY:
            self.send_error(403)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/sandboxes/fixture/timeout":
            self.reply(b"", "application/json", status=204)
            return

        url = urlsplit(self.path)
        assert url.hostname == "49983-fixture.fixture.invalid"
        if url.path == "/files":
            target = Path(parse_qs(url.query)["path"][0])
            assert target.parent == self.server.workspace
            target.write_bytes(body)
            self.reply(b"{}", "application/json")
            return
        assert url.path == "/process.Process/Start"
        assert body[0] == 0 and int.from_bytes(body[1:5], "big") == len(body) - 5
        start = json.loads(body[5:])
        process = start["process"]
        assert process["cwd"] is None
        guard_args = process["args"]
        assert process["cmd"] == "python3" and guard_args[:2] == ["-Iu", "-c"]
        prefix = bytes.fromhex(guard_args[3])
        assert prefix == f"\0XGOVERNOR-GUARD:{start['tag']}\0".encode()
        assert self.server.attachments in (1, 2)
        directory = self.server.workspace / str(self.server.attachments)
        # Map the sandbox temporary directory and workspace into this fixture.
        args = [arg.replace("/tmp/.xg-policy-", str(self.server.workspace / ".xg-policy-"))
                for arg in guard_args[8:]]
        if args[0] == "python3":
            assert guard_args[6] == "/custom/repo"
        result = subprocess.check_output(args, cwd=directory, timeout=3)
        receipt = b"\x01" + prefix[1:] + json.dumps([0, False, len(result), 0, False]).encode() + b"\0"
        data = {"event": {"data": {"stdout": base64.b64encode(prefix + result + receipt).decode("ascii")}}}
        end = {"event": {"end": {"exitCode": 0}}}
        self.reply(frame(data) + frame(end), "application/connect+json")

    def reply(self, body, content_type, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def frame(event):
    payload = json.dumps(event).encode("utf-8")
    return bytes(1) + len(payload).to_bytes(4, "big") + payload


with tempfile.TemporaryDirectory() as temporary, HTTPServer(("127.0.0.1", 0), Handler) as server:
    root = Path(temporary)
    server.workspace = root
    server.attachments = 0
    for index, text in (("1", "before\n"), ("2", "after\n")):
        folder = root / index
        folder.mkdir()
        (folder / "tracked.txt").write_text(text)
        (folder / "z-link").symlink_to("tracked.txt" if index == "1" else "missing")
    print(f"http://127.0.0.1:{server.server_port}", flush=True)
    print(root, flush=True)
    # Parent closes stdin when the client finishes, regardless of request count.
    while sys.stdin not in select.select([sys.stdin, server], [], [])[0]:
        server.handle_request()
    assert not list(root.glob(".xg-policy-*"))
    assert server.attachments == 2
