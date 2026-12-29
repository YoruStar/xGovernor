"""Run the generic task and real sampling, scoring and selection against controlled host jobs."""
import base64
import os
import tempfile
import threading
import unittest
from collections import Counter
from unittest.mock import patch

import jsonschema
from xgovernor_bon.managed import Sampler, normalize_parameters, load_validator
from xgovernor_algorithm_common.engine.strategy import BenchmarkStrategy
from xgovernor_sdk.job_registry import JobState
from xgovernor_sdk.protocol import CAPABILITIES, ProtocolError, RpcErrorCode
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.generic.task import GenericTask


class Host:
    def __init__(self):
        self.jobs = self
        self.results = {}
        self.turns = []
        self.forks = {}
        self.scripts = {}
        self.environments = {}
        self.releases = []
        self.errors = {}
        self.scores = {}
        self.scoring_timeouts = []
        self.pending = threading.Event()
        self.published = threading.Event()
        self.release_gate = threading.Event()
        self.block_author = self.block_release = self.invalid_script = self.duplicate = False
        self.answer = "invalid"
        self.interrupted = False

    def fork(self, state, *, idempotency_key, **kwargs):
        if error := self.errors.pop(idempotency_key, None):
            raise error
        self.forks[idempotency_key] = state
        self.environments[idempotency_key] = kwargs.get("environment_restore", "full")
        return {"branch_id": idempotency_key}

    def release(self, branch, **kwargs):
        if branch == "r:root/c0:fork" and self.block_release:
            if not self.release_gate.wait(5):
                raise TimeoutError("release gate")
        self.releases.append(branch)
        if error := self.errors.pop(branch + ":release", None):
            raise error

    def job(self, key, **kwargs):
        self.results[key] = JobState("r", key, status="completed", **kwargs)
        return {"job_id": key}

    def checker(self, key, code, output):
        frame = "[stdout]" + base64.b64encode(output.encode()).decode() + "![stderr]"
        return self.job(key, exit_code=code, output=frame)

    def get(self, run, key):
        return self.results[key]

    def agent_turn(self, branch, text, *, profile, idempotency_key, **kwargs):
        self.turns.append((branch, profile, text))
        if profile == "author-init" and self.block_author and not self.pending.wait(5):
            raise TimeoutError("waiting for solutions")
        if profile == "author-init" and (failure := self.errors.get(branch + ":job")):
            self.results["author-job"] = JobState("r", "author-job", status="failed", failure=failure)
            return {"job_id": "author-job"}
        if profile == "solver-init" and self.errors.get(branch + ":job"):
            self.results[branch] = JobState("r", branch, status="failed", failure={"message": "timeout"})
            return {"job_id": branch}
        output = self.answer if profile == "submission-selector" else "<query>change the oracle</query>"
        return self.job(idempotency_key, output=output,
                        outcome="max_turns" if self.interrupted and profile == "solver-init" else None)

    def file_read(self, *args, **kwargs):
        return b"" if self.invalid_script else b"echo PASS answer\n"

    def file_write(self, branch, path, data, **kwargs):
        self.scripts[branch] = data
        return len(data)

    def snapshot(self, branch, *, idempotency_key, **kwargs):
        if branch == "r:author:init:fork":
            self.published.set()
        return {"state_id": idempotency_key}

    def exec(self, branch, argv, *, idempotency_key, **kwargs):
        scoring = branch.endswith(":score-fork")
        if scoring:
            if not self.published.is_set():
                raise RuntimeError("premature scoring")
            self.scoring_timeouts.append(kwargs["timeout_ms"])
            if failure := self.errors.get(branch + ":job"):
                self.results[idempotency_key] = JobState("r", idempotency_key, status="failed",
                                                        failure=failure, partial_output="PASS x")
                return {"job_id": idempotency_key}
        passed = (not branch.startswith("baseline:") and
                  (not scoring or self.scores.get(branch.split(":")[1], False)))
        output = "PASS x" if passed else "FAIL x mismatch"
        if idempotency_key.startswith("generic-test:"):
            return self.checker(idempotency_key, int(not passed), output)
        return self.job(idempotency_key, exit_code=int(not passed), output=output)

    def diff(self, branch, base, **kwargs):
        value = "same" if self.duplicate else branch
        return f"--- a/file\n+++ b/file\n@@ -1 +1 @@\n-old\n+{value}\n"


class Sampling(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.dict(os.environ, TMPDIR=tmp.name))
        self.host = Host()
        self.events = []
        self.two_pending = threading.Event()
        self.last_dispatched = threading.Event()
        self.validator = load_validator()

    def emit(self, method, data):
        if event := data.get("event"):
            self.validator.validate(event)
        self.events.append((method, data))
        if data.get("event", {}).get("payload", {}).get("node_id") == "root/c3":
            self.last_dispatched.set()
        if data.get("candidate", {}).get("status") == "pending" and len(self.pending()) >= 2:
            self.two_pending.set()

    def pending(self):
        return [p["candidate"]["candidate_id"] for _, p in self.events
                if p.get("candidate", {}).get("status") == "pending"]

    def executor(self, n, width=1, **options):
        task = GenericTask(MODES.get("generic"), task_id="test", goal="fix")
        executor = Sampler(dict(plugin_id="bon", run_id="r", root_state_id="input",
                                granted_capabilities=list(CAPABILITIES)), None, self.emit,
                           strategy=BenchmarkStrategy(task, oracle=task.oracle_host_path),
                           managed_parameters=normalize_parameters([dict(n=n, max_concurrent=width, **options)]))
        executor.host = self.host
        return executor

    def terminal(self, method="plugin.completed"):
        self.assertEqual(self.events[-1][0], method, self.events[-1])
        return self.events[-1][1]

    def test_parameters(self):
        self.assertEqual(normalize_parameters([]), dict(n=6, max_concurrent=3, task={"mode": "generic"}))
        self.assertEqual(normalize_parameters([{"n": 9}, {"n": 1}])["n"], 1)
        self.assertEqual(normalize_parameters([{"n": 2**64 - 1}])["n"], 2**64 - 1)
        for options in ({"n": 0}, {"n": True}, {"n": 1 << 64}, {"max_concurrent": 0},
                        {"selection_max_candidates": 0},
                        {"roles": {"solver-step": {"model": "x"}}}, {"early_stop": False},
                        {"branching": 1}, {"max_iters": 1}, {"challenge": False}, {"preset": "Low"}):
            with self.subTest(options=options), self.assertRaises(jsonschema.ValidationError):
                normalize_parameters([options])

    def test_slots_cover_pending_and_release_and_order_survives_slow_first(self):
        self.host.block_author = self.host.block_release = True
        run = self.executor(4, 2)
        run.thread.start()
        try:
            self.assertTrue(self.two_pending.wait(3), self.events[-1:])
            self.assertFalse(self.host.published.is_set())
            self.assertCountEqual(self.pending(), ["root/c0", "root/c1"])
            self.host.pending.set()
            self.assertTrue(self.last_dispatched.wait(3))
            self.assertNotIn("r:root/c0:fork", self.host.releases)
        finally:
            self.host.pending.set()
            self.host.release_gate.set()
            run.thread.join(5)
        result = self.terminal()["result"]
        self.assertEqual(result["selected_candidate_id"], "root/c0")
        self.assertEqual(result["candidates"][0]["score"], 0)
        self.assertEqual(result["stop_reason"], "node_budget")
        roles = Counter(role for _, role, _ in self.host.turns)
        self.assertEqual(roles, {"author-init": 1, "solver-init": 4, "submission-selector": 2})
        self.assertEqual(len({text for _, role, text in self.host.turns if role == "solver-init"}), 1)
        for i in range(4):
            key = f"r:root/c{i}"
            self.assertEqual(self.host.forks[key + ":fork"], "r:task-root-clean")
            self.assertEqual(self.host.forks[key + ":score-fork"], key + ":solution")
            self.assertEqual(self.host.environments[key + ":fork"], "full")
            self.assertEqual(self.host.environments[key + ":score-fork"], "baseline")
        self.assertCountEqual(self.host.releases, self.host.forks.keys())

    def test_rejection_terminal_timeout_and_recovered_busy_consume_slots(self):
        self.host.errors = {
            "r:root/c0:fork": ProtocolError("denied", method="host.fork"),
            "r:root/c1:fork:job": True,
            "r:root/c2:fork:release": ProtocolError("busy", method="host.release", code=RpcErrorCode.BRANCH_BUSY),
        }
        self.executor(4).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c3")
        self.assertEqual(self.host.releases.count("r:root/c2:fork"), 2)
        self.assertNotIn("r:root/c4:fork", self.host.forks)

    def test_scoring_deadline_excludes_only_the_timed_out_candidate(self):
        self.host.errors["r:root/c0:score-fork:job"] = {"code": "deadline_exceeded", "message": "timeout"}
        with patch.dict(os.environ, XGOVERNOR_EVALUATION_TIMEOUT_SECS="7"):
            self.executor(2).run()
        self.assertEqual(self.host.scoring_timeouts, [7000, 7000])
        result = self.terminal()["result"]
        self.assertEqual([(c["candidate_id"], c["score"]) for c in result["candidates"]], [("root/c1", 0)])
        failed, = [payload["data"] for _, data in self.events
                   if (payload := data.get("event", {}).get("payload", {})).get("name") == "evaluation_failed"]
        self.assertEqual((failed["node_id"], failed["error_code"]), ("root/c0", "deadline_exceeded"))
        self.assertEqual(failed["error_kind"], "execution_error")
        self.assertEqual(failed["partial_output"], "PASS x")

    def test_concurrent_defects_follow_one_repair_and_replace_earlier_scores(self):
        run = self.executor(3, 2)
        original = self.host.exec
        entered = threading.Barrier(2)
        repaired = threading.Event()
        self.host.scores["root/c0"] = True
        self.host.scores["root/c1"] = True

        def execute(branch, argv, *, idempotency_key, **kwargs):
            state = self.host.forks[branch]
            if state in ("r:root/c1:solution", "r:root/c2:solution"):
                if b"PASS fixed" in self.host.scripts[branch]:
                    repaired.set()
                else:
                    entered.wait(5)
                    if state == "r:root/c2:solution":
                        self.assertTrue(repaired.wait(5))
                    return self.host.checker(idempotency_key, 1, "PASS x")
            if state == "r:root/c0:solution" and b"PASS fixed" in self.host.scripts[branch]:
                return self.host.checker(idempotency_key, 1, "FAIL x mismatch")
            return original(branch, argv, idempotency_key=idempotency_key, **kwargs)

        self.host.exec = execute
        with patch.object(self.host, "file_read", side_effect=[b"echo PASS x", b"echo PASS fixed"]):
            run.run()
        result = self.terminal()["result"]
        self.assertEqual(result["selected_candidate_id"], "root/c1")
        self.assertEqual([(n.oracle_version, n.score) for n in run.candidates], [(1, 0), (1, 1), (1, 0)])
        _, repair = [text for _, role, text in self.host.turns if role == "author-init"]
        self.assertIn("exit=1", repair)
        self.assertEqual(Counter(role for _, role, _ in self.host.turns)["solver-init"], 3)
        self.assertCountEqual(self.host.releases, self.host.forks.keys())

    def test_concurrent_repair_waiter_preserves_the_author_read_failure(self):
        run = self.executor(2, 2)
        entered = threading.Barrier(2)
        original = self.host.exec
        record = run.record_error
        errors = []
        recorded = threading.Event()

        def execute(branch, argv, *, idempotency_key, **kwargs):
            if self.host.forks[branch].endswith(":solution"):
                entered.wait(5)
                return self.host.checker(idempotency_key, 1, "PASS x")
            return original(branch, argv, idempotency_key=idempotency_key, **kwargs)

        def waiter_first(error):
            errors.append(error)
            if len(errors) == 1:
                self.assertTrue(recorded.wait(5))
            record(error)
            recorded.set()

        self.host.exec = execute
        run.record_error = waiter_first
        with patch.object(self.host, "file_read", side_effect=[b"echo PASS x", PermissionError()]):
            run.run()
        failure = self.terminal("plugin.failed")["failure"]
        self.assertEqual(failure["code"], "AuthorRevisionFailed")
        self.assertIn("PermissionError", failure["message"])
        self.assertEqual(sum(role == "author-init" for _, role, _ in self.host.turns), 2)

    def test_unchanged_defective_checker_stops_before_selection(self):
        run = self.executor(2)
        self.host.scores["root/c0"] = True
        original = self.host.exec

        def execute(branch, argv, *, idempotency_key, **kwargs):
            if self.host.forks[branch] == "r:root/c1:solution":
                return self.host.checker(idempotency_key, 1, "PASS x")
            return original(branch, argv, idempotency_key=idempotency_key, **kwargs)

        self.host.exec = execute
        run.run()
        self.assertEqual(self.terminal("plugin.failed")["failure"]["code"], "InvalidScoringBasis")
        stopped, = [p["data"] for _, data in self.events
                    if (p := data.get("event", {}).get("payload", {})).get("name") == "search_stopped"]
        self.assertEqual(stopped["reason"], "invalid_scoring_basis")
        self.assertNotIn("submission-selector", [role for _, role, _ in self.host.turns])

    def test_final_selection_revisits_samples_when_publication_changes_during_alignment(self):
        run = self.executor(2)
        strategy = run.strategy
        self.host.scores["root/c0"] = True
        sample = run.sample
        measured = []

        def publish(revision):
            strategy._published_oracle = (revision, b"updated", strategy.author_state_id)

        def sample_then_publish():
            sample()
            publish(1)

        def rescore(executor, node, revision, *, purpose):
            measured.append((node.node_id, revision))
            if revision == 1:
                publish(2)
                return 1.0, "superseded", True, revision
            score = 0.75 if node.node_id == "root/c1" else 0.25
            return score, "current", False, revision

        with patch.object(run, "sample", sample_then_publish), patch.object(strategy, "rescore_node", rescore):
            run.run()
        winner, = self.terminal()["result"]["candidates"]
        self.assertEqual(measured, [("root/c0", 1), ("root/c0", 2), ("root/c1", 2)])
        self.assertEqual((winner["candidate_id"], winner["score"]), ("root/c1", 0.75))

    def test_no_evaluation(self):
        self.host.errors["r:root/c0:fork:job"] = True
        self.executor(1).run()
        error = self.terminal("plugin.failed")["failure"]
        self.assertEqual(error["code"], "NoCandidates")
        self.assertIn("root/c0", error["message"])
        self.assertTrue(any(p.get("event", {}).get("payload", {}).get("data", {}).get("reason")
                            == "no_candidates" for _, p in self.events))

    def test_author_failure_preserves_snapshot(self):
        self.host.invalid_script = self.host.block_author = True
        run = self.executor(4, 2)
        run.thread.start()
        self.two_pending.wait(3)
        self.host.pending.set()
        run.thread.join(5)
        self.assertEqual(self.terminal("plugin.failed")["failure"]["code"], "InitialAuthorFailed")
        self.assertEqual(len(self.pending()), 2)

    def test_read_rejection_keeps_author_job_and_category_in_run_failure(self):
        category = "file_transport_error"
        error = ProtocolError("private-detail", method="host.file_read", code=RpcErrorCode.INTERNAL_ERROR,
                              data={"kind": "rejected", "code": category, "message": "private-detail"})
        with patch.object(self.host, "file_read", side_effect=error):
            self.executor(1).run()
        failure = self.terminal("plugin.failed")["failure"]
        self.assertEqual(failure["code"], "InitialAuthorFailed")
        self.assertIn("r:author:init", failure["message"])
        self.assertIn(category, failure["message"])
        self.assertNotIn("private-detail", failure["message"])

    def test_initial_author_job_failure_survives_release_failure(self):
        failure = {"code": "execution_environment_unusable", "message": "terminal/kill"}
        self.host.errors["r:author:init:fork:job"] = failure
        self.host.errors["r:author:init:fork:release"] = TimeoutError()
        self.executor(2).run()
        terminal = self.terminal("plugin.failed")["failure"]
        self.assertEqual(terminal["code"], "InitialAuthorFailed")
        for field in (failure["code"], failure["message"], "author-job"):
            self.assertIn(field, terminal["message"])
        self.assertEqual(sum(profile == "author-init" for _, profile, _ in self.host.turns), 1)
        self.assertFalse(self.host.published.is_set())

    def test_fatal_errors_stop_dispatch(self):
        for key, error in (("fork", TimeoutError()), ("fork:release", RuntimeError()), ("fork", ProtocolError("bad"))):
            self.host.errors["r:root/c0:" + key] = error
            self.executor(2).run()
            self.assertEqual(self.terminal("plugin.failed")["failure"]["code"], type(error).__name__)
            self.assertNotIn("r:root/c1:fork", self.host.forks)

    def test_cancel_pending(self):
        self.host.block_author = True
        run = self.executor(3, 2)
        run.thread.start()
        self.assertTrue(self.two_pending.wait(3))
        run.cancel("stop")
        self.host.pending.set()
        run.thread.join(5)
        self.terminal("plugin.cancelled")
        self.assertNotIn("plugin.completed", dict(self.events))

    def test_interrupted_requires_passing_score(self):
        self.host.interrupted = True
        self.host.scores["root/c1"] = True
        self.executor(2).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c1")
        decision, = [p["data"] for _, data in self.events
                     if (p := data.get("event", {}).get("payload", {})).get("name") == "selection_decision"
                     and p["data"]["node_id"] == "root/c0"]
        self.assertEqual((decision["valid"], decision["eligible"], decision["score"], decision["reason"]),
                         (True, False, 0, "stopped_without_pass"))

    def test_duplicate_material_keeps_first(self):
        self.host.duplicate = True
        self.executor(2, 5).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c0")
        self.assertFalse(any(role == "submission-selector" for _, role, _ in self.host.turns))

    def test_selection_limit_does_not_reduce_sampling(self):
        self.host.answer = "SELECTED: candidate_02"
        self.executor(2, selection_max_candidates=1).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c0")
        roles = Counter(role for _, role, _ in self.host.turns)
        self.assertEqual(roles["solver-init"], 2)
        self.assertEqual(roles["submission-selector"], 0)

    def test_author_selects_once(self):
        self.host.answer = "SELECTED: candidate_02"
        self.executor(2).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c1")
        self.assertEqual([b for b, role, _ in self.host.turns if role == "submission-selector"],
                         ["r:author:init:fork"])
