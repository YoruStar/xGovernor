"""Exercise the managed executor, snapshot restoration, and Bash checks in temporary trees."""
import difflib
import shlex
import subprocess
import tempfile
import threading
import time
import unittest
from collections import Counter
from pathlib import Path

import jsonschema

from xgovernor_algorithm_common.catalog import check_runtime
from xgovernor_algorithm_common.engine.candidate import Candidate
from xgovernor_algorithm_common.engine.strategy import BenchmarkStrategy
from xgovernor_crosssolve.managed import CrossSolve, normalize_parameters, runtime
from xgovernor_crosssolve.matrix import Verdict
from xgovernor_sdk.job_registry import JobState
from xgovernor_sdk.protocol import CAPABILITIES, ProtocolError
from xgovernor_tasks.common.mode import MODES


# Rows are the worked example in the design. Each script checks one bit.
PRODUCTS = dict(A="101110", B="111110", C="011111", R0="111101", R1="011111", X="111111")


def script(index):
    return f"""read -r bits name < answer
if [[ ${{bits:{index}:1}} == 1 ]]; then
    echo PASS bit{index}
else
    echo FAIL bit{index} expected 1
    exit 1
fi
""".encode()


class Host:
    def __init__(self, root):
        self.root = root
        self.states = {"input": {"answer": b"000000 original\n", ".xgovernor/old": b"old"}}
        self.branches = {}
        self.history = {"input": ()}
        self.inherited = {}
        self.reject_history = None
        self.reject_export = None
        self.reject_solution = None
        self.reject_product = None
        self.bindings = {}
        self.jobs = self
        self.results = {}
        self.turns = {}
        self.forks = {}
        self.policies = {}
        self.prefix_action = "reject"
        self.reject_resume = None
        self.checks = []
        self.updates = {k: f"{v} {k}\n".encode() for k, v in PRODUCTS.items() if k != "X"}
        self.scripts = {k: script(i) for i, k in enumerate(PRODUCTS)}
        self.bad_restore = set()
        self.barrier = None
        self.wait_for_cells = {}
        self.completed_cells = set()
        self.condition = threading.Condition()
        self.peak_branches = 0
        self.failed_turns = set()
        self.fail_once = False
        self.exec_errors = {}

    def fork(self, state, *, idempotency_key, inherit_history=True, timeout_ms):
        self.forks[idempotency_key] = state, inherit_history
        if self.reject_resume and idempotency_key == f"r:{self.reject_resume}:resume:fork":
            raise ProtocolError("unavailable", method="host.fork")
        if inherit_history and idempotency_key == f"r:{self.reject_history}:continue:fork":
            raise ProtocolError("import rejected", method="host.fork")
        self.history[idempotency_key] = self.history[state] if inherit_history else ()
        path = self.root / idempotency_key
        path.mkdir()
        self.branches[idempotency_key] = path
        self.peak_branches = max(self.peak_branches, len(self.branches))
        for name, data in self.states[state].items():
            self.file_write(idempotency_key, name, data)
        if ":restore:" in idempotency_key and idempotency_key.split(":")[1] in self.bad_restore:
            self.file_write(idempotency_key, "answer", b"corrupt snapshot")
        return {"branch_id": idempotency_key}

    def release(self, branch, **kwargs):
        self.branches.pop(branch)
        if ":matrix:" in branch:
            with self.condition:
                self.completed_cells.add(tuple(branch.split(":")[2:4]))
                self.condition.notify_all()

    def files(self, branch):
        root = self.branches[branch]
        return {str(f.relative_to(root)): f.read_bytes() for f in root.rglob("*") if f.is_file()}

    def snapshot(self, branch, *, idempotency_key, candidate_id=None, **kwargs):
        if candidate_id is not None:
            if idempotency_key != f"r:{candidate_id}:solution" or candidate_id in self.bindings:
                raise ProtocolError("invalid candidate binding", method="host.snapshot")
            if candidate_id == self.reject_solution:
                raise ProtocolError("solution rejected", method="host.snapshot")
            self.bindings[candidate_id] = idempotency_key
        if idempotency_key == f"r:{self.reject_product}:product":
            raise ProtocolError("product capture rejected", method="host.snapshot")
        if idempotency_key == f"r:{self.reject_export}:history":
            raise ProtocolError("export rejected", method="host.snapshot")
        self.history[idempotency_key] = self.history[branch]
        self.states[idempotency_key] = self.files(branch)
        return {"state_id": idempotency_key}

    def file_read(self, branch, path, **kwargs):
        return (self.branches[branch] / path).read_bytes()

    def file_write(self, branch, path, data, **kwargs):
        file = self.branches[branch] / path
        file.parent.mkdir(parents=True, exist_ok=True)
        return file.write_bytes(data)

    def diff(self, branch, base, **kwargs):
        old, new = self.states[base], self.files(branch)
        parts = []
        for name in sorted(old.keys() | new.keys()):
            if name.startswith(".xgovernor/"):
                continue
            lines = [d.get(name, b"").decode().splitlines(True) for d in (old, new)]
            if lines[0] != lines[1]:
                parts.append(f"diff --git a/{name} b/{name}\n")
                for line in difflib.unified_diff(*lines, f"a/{name}", f"b/{name}"):
                    parts.append(line if line.endswith("\n") else line + "\n\\ No newline at end of file\n")
        return "".join(parts)

    def job(self, key, *, status="completed", **kwargs):
        self.results[key] = JobState("r", key, status=status, **kwargs)
        return {"job_id": key}

    def get(self, run, job_id):
        return self.results[job_id]

    def agent_turn(self, branch, text, *, idempotency_key, profile, **kwargs):
        name = idempotency_key.split(":")[1]
        self.turns[name] = profile, text, self.files(branch)
        self.inherited[name] = self.history[branch]
        self.history[branch] += ((name, text, f"tool output {name}"),)
        self.policies[name] = kwargs.get("tool_policy")
        if name == "prefix" and self.prefix_action != "complete":
            if self.prefix_action == "fail":
                return self.job(idempotency_key, status="failed", partial_output="reader notes",
                                failure={"message": "reader failed"})
            if self.prefix_action == "private":
                self.file_write(branch, ".xgovernor/reader.log", b"private")
            if self.prefix_action == "dirty":
                self.file_write(branch, "answer", b"changed by command\n")
            request = dict(category="write", branch_id=branch,
                           job_id="different" if self.prefix_action == "mismatch" else idempotency_key)
            if self.peer.permission(request) != "reject":
                raise AssertionError("first write was allowed")
            return self.job(idempotency_key, outcome="policy_rejected", usage={"total_tokens": 4})
        if self.barrier and name in ("A", "B", "C"):
            self.barrier.wait(timeout=4)
        if name in self.wait_for_cells:
            with self.condition:
                if not self.condition.wait_for(
                    lambda: self.wait_for_cells[name] <= self.completed_cells, timeout=5
                ):
                    raise TimeoutError(f"{name}: verification did not overlap the solver turn")
        if name in self.updates:
            self.file_write(branch, "answer", self.updates[name])
        if name in self.scripts:
            self.file_write(branch, ".xgovernor/verify.sh", self.scripts[name])
            self.file_write(branch, ".xgovernor/debug.log", name.encode())
        if name in self.failed_turns:
            return self.job(idempotency_key, status="failed", partial_output="unfinished answer",
                            failure={"message": "solver failed"})
        return self.job(idempotency_key, output=f"solution {name}", usage={"total_tokens": 7})

    def exec(self, branch, argv, *, idempotency_key, cwd, **kwargs):
        if ":matrix:" in branch:
            self.checks.append(branch)
            if failure := self.exec_errors.get(tuple(branch.split(":")[2:5])):
                return self.job(idempotency_key, status="failed", failure=failure, partial_output="checker log")
            if self.fail_once and ":A:B:1:" in branch:
                return self.job(idempotency_key, status="failed", failure={"message": "timeout"})
        result = subprocess.run(argv, cwd=self.branches[branch] / cwd, timeout=5,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        return self.job(idempotency_key, output=result.stdout + result.stderr, exit_code=result.returncode)


class SearchTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.host = Host(Path(directory.name))
        self.events = []
        self.validator = runtime()["validator"]

    def emit(self, method, data):
        if "event" in data:
            self.validator.validate(data["event"])
        self.events.append((method, data))

    def extensions(self, name):
        return [p["data"] for _, data in self.events
                if (p := data.get("event", {}).get("payload", {})).get("name") == name]

    def executor(self, **options):
        spec = MODES.get("generic")
        task = spec.loader()(spec, task_id="bits", goal="fix all bits")
        run = CrossSolve(dict(plugin_id="crosssolve", run_id="r", root_state_id="input",
                              granted_capabilities=list(CAPABILITIES)), None, self.emit,
                         strategy=BenchmarkStrategy(task),
                         managed_parameters=normalize_parameters([options]))
        self.host.peer = run.host.peer
        run.host = self.host
        return run

    def execute(self, terminal="plugin.completed", **options):
        run = self.executor(**options)
        run.run()
        self.assertEqual(self.events[-1][0], terminal, self.events[-1])
        self.assertFalse(self.host.branches)
        return self.events[-1][1].get("result")

    def hold_solver(self, name):
        # Bound the wait even if the executor never requests cancellation.
        job_id = f"r:{name}:solve"
        running, cancelled = threading.Event(), threading.Event()
        get = self.host.get
        deadline = time.monotonic() + 3

        def poll(run, key):
            if key == job_id and time.monotonic() < deadline and not cancelled.is_set():
                running.set()
                return JobState(run, key, status="running")
            return get(run, key)

        def cancel(key, **kwargs):
            self.assertEqual(key, job_id)
            self.assertEqual(kwargs["idempotency_key"], f"r:{key}:search-failed:cancel")
            cancelled.set()

        self.host.get, self.host.cancel_job = poll, cancel
        return running, cancelled

    def test_fatal_solver_timeout_cancels_sibling_before_release_and_skips_queue(self):
        running, cancelled = self.hold_solver("B")
        turn, release = self.host.agent_turn, self.host.release
        cancelled_at_release = []

        def agent_turn(branch, *args, **kwargs):
            if branch == "r:A:fork":
                self.assertTrue(running.wait(2))
                raise TimeoutError("solver transport timed out")
            return turn(branch, *args, **kwargs)

        def cleanup(branch, **kwargs):
            release(branch, **kwargs)
            if branch == "r:A:fork":
                cancelled_at_release.append(cancelled.wait(1))
                raise RuntimeError("secondary release error")

        self.host.agent_turn, self.host.release = agent_turn, cleanup
        self.execute(terminal="plugin.failed", max_concurrent=2)
        self.assertEqual(cancelled_at_release, [True])
        self.assertNotIn("r:C:fork", self.host.forks)
        self.assertEqual(self.events[-1][1]["failure"],
                         {"code": "TimeoutError", "message": "solver transport timed out"})

    def test_fatal_matrix_error_interrupts_solver_before_round_finishes(self):
        running, cancelled = self.hold_solver("C")
        execute = self.host.exec

        def fail_matrix(branch, *args, **kwargs):
            if ":matrix:" in branch:
                self.assertTrue(running.wait(2))
                raise ConnectionError("checker disconnected")
            return execute(branch, *args, **kwargs)

        self.host.exec = fail_matrix
        self.execute(terminal="plugin.failed")
        self.assertTrue(cancelled.is_set())
        self.assertEqual(self.events[-1][1]["failure"]["code"], "ConnectionError")
        self.assertFalse(self.extensions("matrix_rank"))

    def test_job_failure_survives_release_failure_with_partial_output(self):
        self.host.failed_turns.add("A")
        release = self.host.release

        def cleanup(branch, **kwargs):
            release(branch, **kwargs)
            if branch == "r:A:fork":
                raise TimeoutError("cleanup timeout")

        self.host.release = cleanup
        self.execute(terminal="plugin.failed", max_concurrent=1)
        failure = self.events[-1][1]["failure"]
        self.assertEqual(failure["code"], "HostJobFailed")
        self.assertIn("r:A:solve", failure["message"])
        self.assertIn("solver failed", failure["message"])
        self.assertEqual(self.extensions("turn_failed")[0]["partial_output"], "unfinished answer")
        self.assertNotIn("r:B:fork", self.host.forks)

    def test_fatal_fork_timeout_skips_queued_solvers(self):
        fork = self.host.fork

        def fail_first(state, **kwargs):
            if kwargs["idempotency_key"] == "r:A:fork":
                raise TimeoutError("fork timed out")
            return fork(state, **kwargs)

        self.host.fork = fail_first
        self.execute(terminal="plugin.failed", max_concurrent=1)
        self.assertEqual(self.events[-1][1]["failure"]["code"], "TimeoutError")
        self.assertFalse(self.host.turns)

    def test_fatal_diff_protocol_error_is_not_a_rejected_patch(self):
        diff = self.host.diff

        def malformed(branch, *args, **kwargs):
            if branch == "r:A:fork":
                raise ProtocolError("invalid RPC response")
            return diff(branch, *args, **kwargs)

        self.host.diff = malformed
        self.execute(terminal="plugin.failed", max_concurrent=1)
        self.assertEqual(self.events[-1][1]["failure"]["code"], "ProtocolError")
        self.assertFalse(self.extensions("product_rejected"))
        self.assertNotIn("r:B:fork", self.host.forks)

    def test_fatal_release_stops_queued_matrix_cells(self):
        release = self.host.release

        def cleanup(branch, **kwargs):
            release(branch, **kwargs)
            if ":matrix:" in branch:
                raise RuntimeError("unconfirmed matrix release")

        self.host.release = cleanup
        self.execute(terminal="plugin.failed", max_concurrent=1)
        self.assertEqual(len(self.host.checks), 1)
        self.assertEqual(self.events[-1][1]["failure"],
                         {"code": "RuntimeError", "message": "unconfirmed matrix release"})
        self.assertFalse(self.extensions("matrix_rank"))

    def test_configuration(self):
        check_runtime("crosssolve", **runtime())
        runtime()["manifest"].to_dict()
        self.assertEqual(normalize_parameters([])["entropy_weight"], 0.5)
        self.assertEqual(normalize_parameters([])["early_stop"], "both")
        self.assertEqual(normalize_parameters([])["fork_policy"], "fixed")
        for bad in ({"n": 3}, {"max_concurrent": 0}, {"entropy_weight": -1},
                    {"fork_policy": "dynamic"},
                    {"relative_weight": 0.5},
                    {"early_stop": "any_pass"}, {"early_stop": True},
                    {"roles": {"author-init": {"model": "x"}}}, {"weighting": "bad"}):
            with self.assertRaises(jsonschema.ValidationError):
                normalize_parameters([bad])

    def test_pre_write_continues_winning_history_and_preserves_pipeline(self):
        self.host.wait_for_cells = {"A": {("B", "C"), ("C", "B")}}
        result = self.execute(fork_policy="pre_write", early_stop="off")
        self.assertEqual(result["selected_candidate_id"], "R0")
        self.assertEqual(len(self.host.checks), 30)
        self.assertEqual(self.host.policies["prefix"], {"write": "ask"})
        self.assertEqual(set(self.host.turns), {"prefix", "A", "B", "C", "R0", "R1", "X"})
        self.assertIsNone(self.host.peer.permission)
        self.assertIn("fix all bits", self.host.turns["prefix"][1])
        for name in "ABC":
            self.assertIsNone(self.host.policies[name])
            self.assertNotIn("fix all bits", self.host.turns[name][1])
            self.assertIn("Writes are now allowed", self.host.turns[name][1])
        self.assertEqual(len({self.host.turns[name][1] for name in "ABC"}), 3)
        inherited = {k: state for k, (state, inherit) in self.host.forks.items()
                     if inherit and k != "r:task-root:fork"}
        expected = {f"r:{name}:resume:fork": "r:prefix:pre-write" for name in "ABC"}
        for name in ("R0", "R1"):
            expected[f"r:{name}:continue:fork"] = "r:B:history"
            self.assertEqual([turn[0] for turn in self.host.inherited[name]], ["prefix", "B"])
        self.assertEqual(inherited, expected)
        info, = self.extensions("read_prefix")
        self.assertEqual((info["reason"], info["tokens"]), ("shared", 4))
        self.assertEqual(self.extensions("search_stopped")[0]["tokens"], 46)
        self.assertNotIn("prefix", self.extensions("matrix_rank")[0]["scores"])

    def test_history_is_separate_from_bound_products_and_verification_assets(self):
        self.host.prefix_action = "private"
        self.execute(fork_policy="pre_write", early_stop="off")
        self.assertEqual(set(self.host.bindings), {"A", "B", "C", "R0", "R1"})
        for name, state in self.host.bindings.items():
            self.assertEqual(state, f"r:{name}:solution")
            self.assertEqual(self.host.states[state], {"answer": self.host.updates[name]})
            self.assertFalse(self.host.history[state])
        for name in "ABC":
            history = f"r:{name}:history"
            self.assertEqual(self.host.states[history], {"answer": self.host.updates[name]})
            self.assertEqual([turn[0] for turn in self.host.history[history]], ["prefix", name])
            self.assertEqual(self.host.turns[name][2], {"answer": b"000000 original\n"})
        self.assertEqual(self.host.forks["r:B:restore:fork"], ("r:B:history", False))
        self.assertEqual(self.host.forks["r:matrix:B:A:1:fork"], ("r:B:solution", False))
        for name in ("R0", "R1"):
            self.assertEqual(self.host.forks[f"r:{name}:continue:fork"], ("r:B:history", True))
            self.assertEqual(self.host.turns[name][2], {"answer": self.host.updates["B"]})

    def test_pre_write_refuses_changed_workspace(self):
        self.host.prefix_action = "dirty"
        self.execute(fork_policy="pre_write")
        self.assertEqual(self.extensions("read_prefix")[0]["reason"], "workspace_changed")
        self.assertNotIn("r:prefix:pre-write", self.host.states)
        for name in "ABC":
            self.assertEqual(self.host.forks[f"r:{name}:fork"], ("r:task-root-clean", False))
            self.assertEqual(self.host.turns[name][2], {"answer": b"000000 original\n"})

    def test_pre_write_requires_matching_permission_and_job(self):
        self.host.prefix_action = "mismatch"
        self.execute(fork_policy="pre_write")
        self.assertEqual(self.extensions("read_prefix")[0]["reason"], "unconfirmed_write")
        self.assertNotIn("r:prefix:pre-write", self.host.states)

    def test_pre_write_fork_failure_is_local_and_early_stop_still_works(self):
        self.host.reject_resume = "B"
        self.host.updates["B"] = b"110110 B\n"
        result = self.execute(fork_policy="pre_write")
        self.assertEqual(result["stop_reason"], "all_equal")
        self.assertEqual(self.extensions("prefix_fallback")[0]["node_id"], "B")
        self.assertIn("fix all bits", self.host.turns["B"][1])
        self.assertIn("Writes are now allowed", self.host.turns["C"][1])
        self.assertEqual(self.host.forks["r:B:fork"], ("r:task-root-clean", False))
        self.assertEqual(len(self.host.turns), 4)
        self.assertEqual(len(self.host.checks), 9)

    def test_pre_write_completed_solution_becomes_first_candidate(self):
        self.host.prefix_action = "complete"
        self.host.updates["prefix"] = self.host.updates["A"]
        self.host.scripts["prefix"] = self.host.scripts["A"]
        result = self.execute(fork_policy="pre_write", max_concurrent=1, early_stop="off")
        self.assertEqual(self.extensions("read_prefix")[0]["reason"], "completed_as_A")
        self.assertEqual(len(self.host.turns), 6)
        self.assertNotIn("A", self.host.turns)
        self.assertEqual(self.host.states["r:A:solution"], {"answer": self.host.updates["A"]})
        self.assertEqual(result["selected_candidate_id"], "R0")

    def test_completed_reader_history_belongs_to_a_when_it_wins(self):
        self.host.prefix_action = "complete"
        self.host.updates["prefix"] = b"111111 prefix\n"
        self.host.scripts["prefix"] = self.host.scripts["A"]
        self.execute(fork_policy="pre_write", early_stop="off")
        for name in ("R0", "R1"):
            self.assertEqual([t[0] for t in self.host.inherited[name]], ["prefix"])
            self.assertEqual(self.host.turns[name][2], {"answer": self.host.updates["prefix"]})

    def test_failed_history_import_only_falls_back_for_affected_repair(self):
        self.host.reject_history = "R1"
        self.execute(early_stop="off")
        restored, = self.extensions("history_restored")
        fallback, = self.extensions("history_fallback")
        self.assertEqual((restored["node_id"], fallback["node_id"]), ("R0", "R1"))
        self.assertEqual(self.host.inherited["R0"][0][0], "B")
        self.assertFalse(self.host.inherited["R1"])
        self.assertIn("fix all bits", self.host.turns["R1"][1])
        self.assertEqual(self.host.turns["R1"][2], {"answer": self.host.updates["B"]})

    def test_failed_history_export_preserves_product_and_explicit_fallback(self):
        self.host.reject_export = "B"
        self.execute(early_stop="off")
        self.assertEqual(self.extensions("matrix_rank")[0]["winner"], "B")
        self.assertEqual(self.extensions("history_export_failed")[0]["node_id"], "B")
        self.assertEqual(self.host.bindings["B"], "r:B:solution")
        self.assertEqual({e["node_id"] for e in self.extensions("history_fallback")}, {"R0", "R1"})
        for name in ("R0", "R1"):
            self.assertFalse(self.host.inherited[name])
            self.assertIn("fix all bits", self.host.turns[name][1])
            self.assertEqual(self.host.turns[name][2], {"answer": self.host.updates["B"]})

    def test_failed_product_capture_preserves_only_the_script(self):
        self.host.reject_product = "R0"
        result = self.execute(early_stop="off")
        final = self.extensions("matrix_rank")[-1]
        self.assertNotIn("R0", self.host.bindings)
        self.assertNotIn("R0", final["scores"])
        self.assertIn("R0", final["columns"])
        self.assertTrue(any("product capture rejected" in note for note in result["limitations"]))

    def test_rejected_solution_is_reported_and_its_script_can_still_score(self):
        self.host.reject_solution = "R0"
        result = self.execute(early_stop="off")
        final = self.extensions("matrix_rank")[-1]
        self.assertNotIn("R0", final["scores"])
        self.assertIn("R0", final["columns"])
        self.assertTrue(any("R0" in note and "solution rejected" in note for note in result["limitations"]))

    def test_pre_write_failed_turn_releases_branch_and_restores_permission(self):
        self.host.prefix_action = "fail"
        self.execute(fork_policy="pre_write")
        self.assertIsNone(self.host.peer.permission)
        self.assertEqual(self.extensions("read_prefix")[0]["reason"], "prefix_failed")
        self.assertEqual(self.extensions("turn_failed")[0]["partial_output"], "reader notes")
        self.assertEqual(self.host.forks["r:A:fork"], ("r:task-root-clean", False))

    def test_pipeline_overlaps_slow_first_solver_in_both_rounds(self):
        self.host.wait_for_cells = {
            "A": {("B", "B"), ("B", "C"), ("C", "B"), ("C", "C")},
            "R0": {("R1", "A"), ("B", "R1"), ("R1", "R1")},
        }
        result = self.execute(max_concurrent=2, early_stop="off")
        self.assertEqual(self.host.peak_branches, 2)
        self.assertEqual(result["selected_candidate_id"], "R0")
        self.assertEqual(len(self.host.completed_cells), 30)
        self.assertEqual(len(self.host.checks), 30)
        self.assertEqual([r["winner"] for r in self.extensions("matrix_rank")], ["B", "B", "R0"])

    def assert_first_round_stop(self, result, condition, winner="A", tokens=21):
        self.assertEqual(set(self.host.turns), {"A", "B", "C"})
        self.assertEqual(result["stop_reason"], condition)
        self.assertEqual(result["selected_candidate_id"], winner)
        self.assertEqual(len(self.extensions("matrix_rank")), 1)
        stop, = self.extensions("search_stopped")
        self.assertEqual(stop["reason"], condition)
        self.assertEqual((stop["condition"], stop["saved_turns"], stop["tokens"]), (condition, 3, tokens))

    def test_live_evaluation_precedes_completion_and_selection(self):
        self.execute(early_stop="off")
        events = [data["event"] for _, data in self.events if "event" in data]
        selection = next(i for i, e in enumerate(events) if e["type"] == "selection")
        for name in ("A", "B", "C", "R0", "R1"):
            stages, scores, completed = [], [], []
            for i, event in enumerate(events[:selection]):
                payload = event["payload"]
                data = payload.get("data", payload)
                if data.get("node_id") != name:
                    continue
                if payload.get("name") == "node_stage":
                    stages.append((i, data["stage"]))
                if payload.get("name") == "evaluation":
                    scores.append(i)
                    self.assertTrue(data["valid"] and data["eligible"])
                if event["type"] == "node" and data["status"] == "completed":
                    completed.append(i)
            self.assertEqual(len(completed), 1)
            self.assertLess(scores[0], completed[0])
            self.assertEqual(stages[-1][1], "completed")
            self.assertLess(scores[-1], stages[-1][0])
            self.assertEqual(sum(stage == "pending_score" for _, stage in stages), 1)
        self.assertTrue(any(e["purpose"] == "retest" for e in self.extensions("evaluation")))

    def test_only_leader_passes_despite_nonperfect_relative_score(self):
        result = self.execute()
        self.assert_first_round_stop(result, "leader_pass", "B")
        self.assertLess(self.extensions("matrix_rank")[0]["scores"]["B"], 1)
        self.assertEqual(len(self.host.checks), 9)
        self.assertFalse(self.extensions("history_restored"))
        self.assertEqual(self.host.states[result["apply_plan"]["state_id"]], {"answer": self.host.updates["B"]})

    def assert_unscorable(self, code, reason, **options):
        self.assertIsNone(self.execute(terminal="plugin.failed", **options))
        self.assertEqual(self.events[-1][1]["failure"]["code"], code)
        self.assertEqual(self.extensions("search_stopped")[0]["reason"], reason)
        self.assertFalse(self.extensions("selection_review"))
        self.assertFalse(any(data.get("event", {}).get("type") == "selection" for _, data in self.events))
        last = self.extensions("matrix_rank")[-1]
        self.assertIsNone(last["winner"])
        self.assertEqual(last["scores"], {})
        self.assertFalse(any(e["revision"] == last["revision"] for e in self.extensions("evaluation")))
        failures = [e for e in self.extensions("evaluation_failed") if e["revision"] == last["revision"]]
        self.assertTrue(failures)
        self.assertTrue(all(not e["valid"] and not e["eligible"] for e in failures))
        stages = {e["node_id"]: e["stage"] for e in self.extensions("node_stage")}
        self.assertTrue(all(stages[e["node_id"]] == "failed" for e in failures))
        return last

    def test_all_excluded_after_retries_fails_without_selection(self):
        self.host.scripts = {"A": b"exit 124", "B": b"echo PASS", "C": b"exit 1"}
        last = self.assert_unscorable("ExpansionFailed", "execution_error")
        self.assertEqual(len(last["excluded"]), 3)
        self.assertEqual(sum(c["attempt"] == 2 for c in self.extensions("matrix_cell")), 6)

    def test_all_invalid_scripts_fail_before_scoring(self):
        self.host.scripts = {k: b"if then" for k in "ABC"}
        self.assert_unscorable("InvalidScoringBasis", "invalid_scoring_basis")
        self.assertEqual(len(self.extensions("test_rejected")), 3)
        self.assertFalse(self.host.checks)
        self.assertEqual(set(self.host.turns), set("ABC"))

    def test_all_quarantined_fails_without_scores(self):
        self.host.scripts = {"A": b"echo PASS"}
        self.assert_unscorable("InvalidScoringBasis", "invalid_scoring_basis", max_concurrent=1)
        self.assertEqual(len(self.host.checks), 2)
        self.assertEqual(len(self.extensions("test_quarantined")), 1)

    def test_all_timeouts_fail_even_when_only_all_pass_can_stop_early(self):
        self.host.scripts = {"A": b"exit 124"}
        self.assert_unscorable("ExpansionFailed", "execution_error", early_stop="all_pass")
        self.assertEqual(len(self.host.checks), 6)
        self.assertIn("timeout", self.events[-1][1]["failure"]["message"])

    def test_losing_last_valid_column_does_not_deliver_previous_leader(self):
        self.host.scripts = {"A": b"""read -r bits name < answer
if [[ $name == R0 ]]; then exit 2; fi
echo FAIL remaining missing
exit 1
"""}
        last = self.assert_unscorable("InvalidScoringBasis", "invalid_scoring_basis", early_stop="off")
        self.assertEqual(last["revision"], 2)
        self.assertIsNotNone(self.extensions("matrix_rank")[0]["winner"])
        self.assertNotIn("X", self.host.turns)

    def test_only_explicit_all_pass_still_requires_complete_matrix(self):
        self.host.scripts["A"] = b"echo PASS"
        self.assertEqual(self.execute(early_stop="all_pass")["stop_reason"], "node_budget")
        self.assertEqual(len(self.host.turns), 6)

    def test_pre_write_stops_before_repairs_when_leader_passes(self):
        self.execute(fork_policy="pre_write")
        self.assertEqual(set(self.host.turns), {"prefix", "A", "B", "C"})
        self.assertEqual(self.extensions("search_stopped")[0]["condition"], "leader_pass")

    def test_disabled_early_stop_still_requires_a_scoring_basis(self):
        for name in "ABC":
            del self.host.scripts[name]
        self.assert_unscorable("InvalidScoringBasis", "invalid_scoring_basis", early_stop="off")
        self.assertEqual(set(self.host.turns), set("ABC"))

    def test_all_pass_has_priority(self):
        for name in "ABC":
            self.host.updates[name] = f"111000 {name}\n".encode()
        self.assert_first_round_stop(self.execute(), "all_pass")
        self.assertEqual(len(self.host.checks), 9)

    def test_equal_scores_with_different_failures(self):
        self.host.updates["B"] = b"110110 B\n"
        result = self.execute()
        self.assert_first_round_stop(result, "all_equal")
        self.assertAlmostEqual(result["candidates"][0]["score"], 2 / 3)
        self.assertIn("Selected product failed checks: B", result["limitations"])

    def test_equal_zero_is_valid_when_every_script_reports_failure(self):
        for name in "ABC":
            self.host.updates[name] = f"000111 {name}\n".encode()
        result = self.execute(early_stop="all_equal")
        self.assert_first_round_stop(result, "all_equal")
        self.assertEqual(result["apply_plan"]["state_id"], "r:A:solution")
        self.assertEqual(len(self.extensions("evaluation")), 3)
        self.assertTrue(all(not e["passed"] and e["valid"] and e["eligible"] for e in self.extensions("evaluation")))

    def test_all_pass_only_continues_on_equal_nonperfect_scores(self):
        self.host.updates["B"] = b"110110 B\n"
        self.assertEqual(self.execute(early_stop="all_pass")["stop_reason"], "node_budget")
        self.assertEqual(len(self.host.turns), 6)

    def test_disabled_early_stop_preserves_six_turn_experiment(self):
        for name in "ABC":
            self.host.updates[name] = f"111111 {name}\n".encode()
        self.assertEqual(self.execute(early_stop="off")["stop_reason"], "node_budget")
        self.assertEqual(len(self.host.turns), 6)

    def test_pending_duplicate_content_is_reused_in_dispatch_order(self):
        for name in "ABC":
            self.host.updates[name] = b"111111 same\n"
            self.host.scripts[name] = self.host.scripts["A"]
        self.host.wait_for_cells = {"A": {("B", "B")}, "C": {("B", "B")}}
        self.assert_first_round_stop(self.execute(), "all_pass")
        self.assertEqual(len(self.host.checks), 1)
        cell, = self.extensions("matrix_cell")
        self.assertEqual((cell["node_id"], cell["test_id"]), ("A", "A"))

    def test_abstained_column_leaves_no_repair_target(self):
        for name in "ABC":
            self.host.updates[name] = f"111111 {name}\n".encode()
        self.host.scripts["A"] = b"echo no-verdict\n"
        self.assert_first_round_stop(self.execute(), "no_repair_target")
        self.assertIn("A", self.extensions("matrix_rank")[0]["excluded"])

    def test_missing_script_leaves_no_repair_target(self):
        for name in "ABC":
            self.host.updates[name] = f"111111 {name}\n".encode()
        del self.host.scripts["C"]
        self.assert_first_round_stop(self.execute(), "no_repair_target")

    def test_test_only_challenge_changes_winner_without_extra_turns(self):
        self.host.barrier = threading.Barrier(3)
        result = self.execute(early_stop="off")
        ranks = self.extensions("matrix_rank")
        self.assertEqual([r["winner"] for r in ranks], ["B", "B", "R0"])
        self.assertEqual([r["matrix_runs"] for r in ranks], [9, 25, 30])
        self.assertEqual(len(self.host.checks), 30)
        self.assertEqual(len({tuple(k.split(":")[2:4]) for k in self.host.checks}), 30)
        self.assertEqual(ranks[-1]["columns"]["A"]["winner_without"], "C")
        # Shared all-pass columns are neutral, including after a rerank.
        self.assertEqual(ranks[-1]["columns"]["C"]["relative"]["R0"], 0.5)
        self.assertAlmostEqual(result["candidates"][0]["score"], 0.6930974551)
        self.assertEqual(result["selected_candidate_id"], "R0")
        self.assertIn("R1", result["limitations"][0])
        self.assertEqual(self.extensions("search_stopped")[0]["tokens"], 42)
        self.assertEqual(Counter(p for p, _, _ in self.host.turns.values()),
                         {"solver-init": 3, "solver-step": 3})
        for name in ("R0", "R1", "X"):
            _, text, files = self.host.turns[name]
            self.assertEqual(files, {"answer": self.host.updates["B"]})
            if name == "X":
                self.assertIn("fix all bits", text)
                self.assertFalse(self.host.inherited[name])
            else:
                self.assertNotIn("fix all bits", text)
                self.assertIn("Continue from your previous solution", text)
                self.assertEqual(self.host.inherited[name], (("B", self.host.turns["B"][1], "tool output B"),))
            self.assertIn("leader_log", text)
        self.assertIn("Challenge", self.host.turns["X"][1])
        self.assertEqual(self.host.states[result["apply_plan"]["state_id"]],
                         {"answer": self.host.updates["R0"]})
        statuses = Counter(p["candidate"]["status"] for _, p in self.events if "candidate" in p)
        self.assertEqual(statuses, {"pending": 5, "scored": 5})

    def test_six_products_retry_only_unknown_cell(self):
        self.host.fail_once = True
        self.host.updates["X"] = b"111111 X\n"
        result = self.execute(early_stop="off")
        self.assertEqual(len(self.host.checks), 37)
        self.assertEqual(result["selected_candidate_id"], "X")
        # X passes every check, but two unanimous columns contribute 0.5.
        self.assertAlmostEqual(result["candidates"][0]["score"], 0.8678702499)
        self.assertTrue(all(c["verdict"] for c in self.extensions("matrix_cell")
                            if c["node_id"] == "X"))
        self.assertTrue(next(e["passed"] for e in self.extensions("evaluation")
                             if e["node_id"] == "X"))
        self.assertFalse(result["limitations"])

    def measure_output(self, output, code):
        # Exercise the same framing, public scorer and cell mapping as a real run.
        source = f"printf '%s' {shlex.quote(output)}; exit {code}".encode()
        node = Candidate("A", state_id="input")
        cell, _ = self.executor().measure(node, f"case{len(self.host.forks)}", source, 1)
        return cell

    def test_deterministic_test_errors_and_unknown_fingerprints(self):
        for output, code, status in [
            ("PASS x", 0, Verdict.PASS), ("FAIL x mismatch", 1, Verdict.FAIL),
            ("FAIL x", 1, Verdict.INVALID_TEST), ("PASS x extra", 0, Verdict.INVALID_TEST),
            ("PASS x\nPASS x", 0, Verdict.INVALID_TEST), ("PASS", 0, Verdict.INVALID_TEST),
            ("PASS x", 1, Verdict.INVALID_TEST), ("FAIL x", 0, Verdict.INVALID_TEST),
            ("harness broken", 2, Verdict.INVALID_TEST), ("", 0, Verdict.INVALID_TEST),
            ("", 124, Verdict.TIMEOUT), ("command not found", 127, Verdict.INFRA_ERROR),
            ("product crashed", 1, Verdict.UNKNOWN), ("", 42, Verdict.UNKNOWN),
        ]:
            with self.subTest(output=output, code=code):
                cell = self.measure_output(output, code)
                self.assertEqual(cell.status, status)
                self.assertEqual(bool(cell.error_fingerprint), not bool(cell.checks))
        tail = "a" * 2000
        self.assertNotEqual(self.measure_output("x" + tail, 1).error_fingerprint,
                            self.measure_output("y" + tail, 1).error_fingerprint)

    def test_quarantine_cancels_queued_cells_and_preserves_valid_failure(self):
        self.host.scripts["C"] = b"echo FAIL remaining missing; exit 1"
        self.host.scripts["A"] = b"echo harness-broken; exit 2"
        self.host.scripts["R0"] = self.host.scripts["A"]
        result = self.execute(max_concurrent=1)
        self.assertEqual(result["stop_reason"], "node_budget")
        self.assertEqual(len(self.host.turns), 6)
        self.assertIn('"leader_failed_ids": ["remaining"]', self.host.turns["R0"][1])
        bad = [c for c in self.extensions("matrix_cell") if c["test_id"] == "A"]
        self.assertEqual(len(bad), 2)
        self.assertEqual({(c["status"], c["attempt"]) for c in bad}, {("invalid_test", 1)})
        quarantine, = self.extensions("test_quarantined")
        self.assertEqual((quarantine["test_id"], quarantine["skipped"]), ("A", 1))
        self.assertEqual({c["error_fingerprint"] for c in bad}, {quarantine["error_fingerprint"]})
        for ranking in self.extensions("matrix_rank"):
            self.assertEqual(ranking["excluded"], {"A": "invalid_test"})
        self.assertEqual(self.extensions("matrix_rank")[-1]["matrix_runs"], len(self.host.checks))
        self.assertEqual(sum(":A:1:fork" in key for key in self.host.checks), 2)

    def test_quarantine_during_pipeline_survives_canonical_author_change(self):
        # B and C exercise B's script before A submits identical bytes.
        self.host.wait_for_cells = {"A": {("B", "B"), ("C", "B")}}
        self.host.scripts["A"] = self.host.scripts["B"] = b"echo PASS"
        self.execute(max_concurrent=2, early_stop="off")
        event, = self.extensions("test_quarantined")
        self.assertEqual((event["test_id"], event["revision"]), ("A", 1))
        cells = [c for c in self.extensions("matrix_cell") if c["test_id"] == "A"]
        self.assertEqual({c["node_id"] for c in cells}, {"B", "C"})
        self.assertIn("Skipped: invalid test", self.host.turns["R0"][1])
        self.assertEqual(len(self.host.checks), self.extensions("matrix_rank")[-1]["matrix_runs"])

    def test_different_harness_errors_do_not_confirm_a_column(self):
        self.host.scripts["A"] = b"read -r bits name < answer; echo broken-$name; exit 2"
        self.execute(max_concurrent=3, early_stop="off")
        cells = [c for c in self.extensions("matrix_cell") if c["test_id"] == "A"]
        self.assertEqual(len(cells), 5)
        self.assertEqual(len({c["error_fingerprint"] for c in cells}), 5)
        self.assertFalse(self.extensions("test_quarantined"))

    def test_one_bad_output_never_retries_or_cancels_other_rows(self):
        self.host.scripts["A"] = b"""read -r bits name < answer
if [[ $name == A ]]; then echo PASS same; fi
echo PASS same
"""
        self.execute(max_concurrent=1, early_stop="off")
        cells = [c for c in self.extensions("matrix_cell") if c["test_id"] == "A"]
        self.assertEqual(len(cells), 5)
        self.assertEqual({c["attempt"] for c in cells}, {1})
        self.assertEqual(Counter(c["status"] for c in cells), {"pass": 4, "invalid_test": 1})
        self.assertFalse(self.extensions("test_quarantined"))

    def test_upstream_checker_keeps_stderr_out_of_scores_and_rejects_noisy_stdout(self):
        self.host.scripts["A"] = b"echo PASS ok; echo FAIL diagnostic stderr >&2"
        self.host.scripts["B"] = b"echo debug; echo PASS ok"
        self.execute(max_concurrent=1)
        cells = self.extensions("matrix_cell")
        self.assertEqual({c["status"] for c in cells if c["test_id"] == "A"}, {"pass"})
        self.assertEqual({(c["status"], c["attempt"]) for c in cells if c["test_id"] == "B"},
                         {("invalid_test", 1)})

    def test_unknown_retries_once_without_quarantining_on_equal_fingerprints(self):
        self.host.scripts["A"] = b"echo ambiguous; exit 1"
        self.execute(early_stop="off")
        bad = [c for c in self.extensions("matrix_cell") if c["test_id"] == "A"]
        self.assertEqual(Counter(c["attempt"] for c in bad), {1: 5, 2: 5})
        self.assertEqual({c["status"] for c in bad}, {"unknown"})
        self.assertEqual(len({c["error_fingerprint"] for c in bad}), 1)
        self.assertFalse(self.extensions("test_quarantined"))
        self.assertIn("A", self.extensions("matrix_rank")[-1]["excluded"])

    def test_timeout_and_infra_recover_without_repeating_checks(self):
        self.host.exec_errors = {
            ("A", "B", "1"): {"code": "deadline_exceeded", "message": "expired"},
            ("B", "A", "1"): {"message": "timeout settings unavailable"},
        }
        self.execute(early_stop="off")
        cells = {(c["node_id"], c["test_id"], c["attempt"]): c["status"]
                 for c in self.extensions("matrix_cell")}
        errors = {(e["node_id"], e["test_id"], e["attempt"]): e for e in self.extensions("evaluation_failed")}
        self.assertEqual(errors["A", "B", 1]["error_code"], "deadline_exceeded")
        self.assertEqual(errors["A", "B", 1]["partial_output"], "checker log")
        self.assertEqual(cells["A", "B", 1], "timeout")
        self.assertEqual(cells["A", "B", 2], "fail")
        self.assertEqual(cells["B", "A", 1], "infra_error")
        self.assertEqual(cells["B", "A", 2], "pass")
        self.assertEqual(len(self.host.checks), 32)

    def test_cancelled_cell_frees_budget_for_retry(self):
        self.host.scripts["A"] = b"echo PASS"
        self.host.fail_once = True
        self.execute(max_concurrent=1, max_matrix_runs=9)
        ranking, = self.extensions("matrix_rank")
        self.assertEqual(ranking["matrix_runs"], 9)
        self.assertEqual(len(self.host.checks), 9)
        self.assertIn("B", ranking["columns"])
        self.assertEqual(ranking["excluded"], {"A": "invalid_test"})

    def test_product_and_test_admission_are_independent(self):
        self.host.bad_restore.add("A")
        self.host.scripts["B"] = b"if then"
        self.host.scripts["C"] = b"echo missing-verdict"
        self.host.updates["R1"] = self.host.updates["B"]
        self.host.scripts["R0"] = self.host.scripts["A"]
        self.execute(early_stop="off")
        ranking = self.extensions("matrix_rank")[-1]
        self.assertIn("A", ranking["columns"])
        self.assertIn("B", ranking["scores"])
        self.assertNotIn("A", ranking["scores"])
        self.assertNotIn("B", ranking["columns"])
        self.assertNotIn("R1", ranking["scores"])
        self.assertNotIn("R0", ranking["columns"])
        self.assertIn("R1", ranking["columns"])
        self.assertEqual(ranking["excluded"], {"C": "invalid_test"})

    def test_budget_keeps_last_complete_ranking(self):
        result = self.execute(max_matrix_runs=26, max_concurrent=1, early_stop="off")
        self.assertNotIn("X", self.host.turns)
        self.assertEqual(result["selected_candidate_id"], "B")
        self.assertEqual(len(self.host.checks), 25)
        self.assertEqual(result["stop_reason"], "matrix_budget")

    def test_budget_does_not_publish_partially_scored_products(self):
        result = self.execute(max_matrix_runs=15, early_stop="off")
        self.assertEqual(result["selected_candidate_id"], "B")
        self.assertEqual(len(self.host.checks), 9)
        pending = [p["candidate"]["candidate_id"] for _, p in self.events
                   if p.get("candidate", {}).get("status") == "pending"]
        self.assertEqual(pending, ["A", "B", "C"])
        stages = {e["node_id"]: e["stage"] for e in self.extensions("node_stage")}
        self.assertEqual((stages["B"], stages["R0"]), ("completed", "stopped"))

    def test_failed_turn_still_contributes_its_check(self):
        self.host.failed_turns.add("A")
        self.execute()
        first = self.extensions("matrix_rank")[0]
        self.assertNotIn("A", first["scores"])
        self.assertIn("A", first["columns"])
        self.assertEqual(first["winner"], "B")

    def test_no_challenge_evidence_reuses_all_cells(self):
        del self.host.scripts["X"]
        result = self.execute(max_concurrent=1, early_stop="off")
        self.assertEqual(result["selected_candidate_id"], "B")
        self.assertEqual(len(self.host.checks), 25)
        parts = [self.host.turns[name][1].rsplit("\n\n", 1) for name in "ABC"]
        self.assertEqual(len({common for common, _ in parts}), 1)
        self.assertEqual(len({direction for _, direction in parts}), 3)
        repair = self.host.turns["R0"][1]
        self.assertEqual(repair, self.host.turns["R1"][1])
        evidence, direction = repair.rsplit("\n\n", 1)
        self.assertIn("leader_log", evidence)
        self.assertEqual(direction, "Repair the requirement-backed failure of the leader.\n"
                                    "If all checks pass, look for compatibility regressions in callers.")

    def test_equal_weight_ablation_uses_dispatch_order(self):
        result = self.execute(entropy_weight=0, early_stop="off")
        self.assertEqual(result["selected_candidate_id"], "B")
        self.assertEqual(len(self.host.turns), 6)

    def test_no_evidence_and_failed_solver(self):
        self.host.failed_turns.add("A")
        self.host.scripts.clear()
        self.assert_unscorable("InvalidScoringBasis", "invalid_scoring_basis")

    def test_no_product(self):
        self.host.updates.clear()
        self.execute(terminal="plugin.failed")
        self.assertEqual(self.events[-1][1]["failure"]["code"], "NoCandidates")

    def test_generic_check_names_and_diagnostics_survive_scoring(self):
        cell = self.measure_output("PASS api/登录:ok\r\nFAIL pkg::test[3] mismatch\n", 1)
        self.assertEqual(cell.checks, {"api/登录:ok": True, "pkg::test[3]": False})
        self.assertEqual(cell.score, 0.5)
        self.assertEqual(self.measure_output("\ncommand crashed", 1).status, Verdict.UNKNOWN)
        self.assertEqual(self.measure_output("PASS ok\ncommand crashed", 1).status, Verdict.INVALID_TEST)

    def test_full_check_ids_survive_feedback_truncation(self):
        output = "FAIL first expected 1 actual 0\n" + "".join(
            f"PASS check/{i}:{'x' * 55}\n" for i in range(96))
        cell = self.measure_output(output, 1)
        self.assertNotIn("first", cell.feedback)
        self.assertFalse(cell.checks["first"])
        self.assertFalse(cell.verdict)
        self.assertAlmostEqual(cell.score, 96/97)
        for output, code in [("PASS x\nFAIL x", 1), ("PASS", 0), ("PASS x", 1),
                             ("FAIL x", 0), ("", 0), ("FAIL x", 2)]:
            with self.subTest(output=output, code=code):
                self.assertIsNone(self.measure_output(output, code).verdict)

    def test_check_ids_must_match_across_products(self):
        self.host.scripts["B"] = b"""read -r bits name < answer
if [[ $name == B ]]; then echo PASS public; else echo FAIL setup missing module; exit 1; fi
"""
        result = self.execute(max_matrix_runs=9)
        rank, = self.extensions("matrix_rank")
        self.assertEqual(rank["excluded"], {"B": "inconsistent check IDs"})
        self.assertNotIn("B", rank["columns"])
        self.assert_first_round_stop(result, "no_repair_target")

    def test_partial_scores_break_binary_tie_and_reach_followups(self):
        # Previously all three products failed this suite and tied at zero.
        suite = b"""read -r bits name < answer
echo PASS common
if [[ $name == B ]]; then echo PASS extra; else echo FAIL extra missing; fi
echo FAIL remaining missing
exit 1
"""
        for name in "ABC":
            self.host.scripts[name] = suite
        self.execute()
        first = self.extensions("matrix_rank")[0]
        self.assertEqual(first["winner"], "B")
        self.assertEqual(first["scores"], {"A": 0, "B": 1, "C": 0})
        self.assertNotIn("relative_weight", first)
        b = next(c for c in self.extensions("matrix_cell") if c["node_id"] == "B" and c["test_id"] == "A")
        self.assertEqual((b["passed"], b["total"], b["score"], b["verdict"]), (2, 3, 2/3, False))
        self.assertEqual(b["checks"], {"common": True, "extra": True, "remaining": False})
        for name in ("A", "B", "C", "R0", "R1", "X"):
            text = "".join(turn[1] for turn in self.host.inherited[name]) + self.host.turns[name][1]
            self.assertIn("pre-change public API", text)
            self.assertIn("each stable ID exactly once", text)
            self.assertIn("private files", text)
        self.assertIn('"leader_failed_ids": ["remaining"]', self.host.turns["R0"][1])
