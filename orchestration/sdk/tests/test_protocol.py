"""Host rejections and completion cross-references."""
from concurrent.futures import ThreadPoolExecutor
import threading
import unittest

from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_sdk.protocol import (
    ProtocolError, RpcErrorCode, RunCancelled, error, file_not_found, host_rpc_rejected, request, result,
    validate_completion_result,
)
from xgovernor_sdk.rpc_transport import MockTransport


class ProtocolTests(unittest.TestCase):
    def test_external_cancel_matches_the_owner_and_acknowledges_once(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"file_write"},
                                   external_dispatch=True)
        with ThreadPoolExecutor() as pool:
            write = pool.submit(host.file_write, "branch", "file", b"x", timeout_ms=None, idempotency_key="k")
            sent = wire.take_sent(5)
            try:
                for plugin, run in [("other", "run"), ("test", "other"), ("test", "run")]:
                    host.peer.dispatch(request(f"{plugin}-{run}", "plugin.cancel", {
                        "plugin_id": plugin, "run_id": run, "reason": "stop",
                    }))
                with self.assertRaises(RunCancelled) as caught:
                    write.result(5)
            finally:
                host.peer.dispatch(error(sent["id"], -32603, "closed"))
        self.assertEqual(caught.exception.operation, {
            "run_id": "run", "method": "host.file_write", "idempotency_key": "k",
        })
        self.assertEqual([m["id"] for m in wire.sent[1:]], ["other-run", "test-other", "test-run"])
        self.assertTrue(all("error" in m for m in wire.sent[1:3]))
        self.assertEqual(wire.sent[-1]["result"]["status"], "cancelling")

    def test_inline_cancel_releases_both_callers_without_sending_the_queued_write(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"file_write"})
        ready = threading.Barrier(3)

        def write(key):
            ready.wait()
            host.file_write("branch", "file", b"x", timeout_ms=None, idempotency_key=key)

        with ThreadPoolExecutor() as pool:
            writes = [pool.submit(write, key) for key in ("one", "two")]
            ready.wait()
            sent = wire.take_sent(5)
            wire.inject(request("stop", "plugin.cancel", {"plugin_id": "test", "run_id": "run", "reason": "stop"}))
            try:
                errors = [future.exception(5) for future in writes]
            finally:
                wire.close()
        self.assertTrue(all(isinstance(exc, RunCancelled) for exc in errors))
        self.assertCountEqual([exc.operation for exc in errors], [None, {
            "run_id": "run", "method": "host.file_write", "idempotency_key": sent["params"]["idempotency_key"],
        }])
        self.assertEqual([m["id"] for m in wire.sent], [sent["id"], "stop"])

    def test_cancelled_admission_stops_new_mutations(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"fork"})
        wire.recv = lambda timeout: error(wire.sent[-1]["id"], RpcErrorCode.CANCELLED, "stop")
        for key in ("first", "second"):
            with self.assertRaises(RunCancelled) as caught:
                host.fork("root", timeout_ms=None, idempotency_key=key)
            self.assertIsNone(caught.exception.operation)
        self.assertEqual(len(wire.sent), 1)

    def test_reply_received_before_cancellation_survives_wakeup(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"exec"}, external_dispatch=True)
        receipt = {"job_id": "job", "status": "accepted"}

        def reply(request):
            host.peer.dispatch(result(request["id"], receipt, method="host.exec"))
            host.peer.cancel("stop")

        wire.send = reply
        self.assertEqual(host.exec("branch", ["ls"], cwd=".", timeout_ms=None, idempotency_key="exec"), receipt)

    def test_fork_environment_restore(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"fork"})
        wire.recv = lambda timeout: result(wire.sent[-1]["id"], {"branch_id": "branch"})
        for mode in ("full", "baseline", "none"):
            host.fork("root", timeout_ms=None, idempotency_key=mode, environment_restore=mode)
            self.assertEqual(wire.sent[-1]["params"].get("environment_restore", "full"), mode)
        for invalid in ("/host/path", None, {"baseline": "path"}):
            with self.subTest(mode=invalid), self.assertRaises(ProtocolError):
                host.fork("root", timeout_ms=None, idempotency_key="bad", environment_restore=invalid)
        self.assertEqual(len(wire.sent), 3)

    def test_host_rejection_preserves_method_code_and_data(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"release"})
        data = {"kind": "rejected", "code": "branch_busy", "message": "in use"}
        wire.recv = lambda timeout: error(wire.sent[-1]["id"], RpcErrorCode.BRANCH_BUSY, "busy", data)
        with self.assertRaises(ProtocolError) as caught:
            host.release("branch", timeout_ms=None, idempotency_key="release")
        rejection = caught.exception
        self.assertTrue(host_rpc_rejected(rejection, "host.release", code=RpcErrorCode.BRANCH_BUSY))
        self.assertEqual(rejection.data, data)
        self.assertFalse(host_rpc_rejected(rejection, "host.fork"))
        self.assertFalse(host_rpc_rejected(ProtocolError(str(rejection)), "host.release"))

    def test_file_absence_requires_a_consistent_read_rejection(self):
        missing = RpcErrorCode.FILE_NOT_FOUND
        data = {"kind": "rejected", "code": "file_not_found"}
        for method, code, detail in (
            ("host.file_write", missing, data),
            ("host.file_read", RpcErrorCode.CAPABILITY_DENIED, data),
            ("host.file_read", missing, dict(data, kind="outcome_unknown")),
            ("host.file_read", missing, dict(data, code="internal")),
            ("host.file_read", missing, None),
        ):
            with self.subTest(method=method, code=code, detail=detail):
                self.assertFalse(file_not_found(ProtocolError("missing", method=method, code=code, data=detail)))

    def test_selected_candidate_requires_matching_plan(self):
        candidate = {"candidate_id": "c", "state_id": "s", "score": 1,
                     "evaluation_version": "1", "summary": "", "evidence_refs": []}
        plan = {"kind": "continue_from_state", "state_id": "s", "base_state_id": "root"}
        result = {"status": "completed", "summary": "", "answer": "", "stop_reason": "completed",
                  "selected_candidate_id": "c", "candidates": [candidate], "evidence": [],
                  "limitations": [], "apply_plan": plan}
        validate_completion_result(result)
        for invalid in (None, dict(plan, state_id="wrong")):
            with self.subTest(plan=invalid), self.assertRaises(ProtocolError):
                validate_completion_result(dict(result, apply_plan=invalid))
