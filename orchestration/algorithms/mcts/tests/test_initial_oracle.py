"""Initial verification scripts produced by incomplete Author turns."""

import base64
import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from test_benchmark_strategy import ExecutorStub, ScriptedHost
from xgovernor_mcts.bridge.event_validator import load_validator
from xgovernor_mcts.engine.executor import BenchmarkStrategy, ExpansionStopped, RunExecutor
from xgovernor_algorithm_common.engine.strategy import (
    AuthorRevisionFailed, HostJobFailed, InvalidChecker, InvalidScoringBasis, RunCancelled, SearchAborted,
)
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_algorithm_common.roles.task_prompts import prompts_for
from xgovernor_sdk.protocol import ProtocolError, RpcErrorCode
from xgovernor_tasks.common.benchmark_util import Evaluation, VerificationError
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.paths import WORKTREE_PATHS
from xgovernor_tasks.generic.task import GenericTask, ORACLE_PATH


VALID = b"echo 'FAIL private-check expected 42'\nexit 1\n"
LIMIT = "model_output_limit"


def checker_output(stdout, stderr=""):
    return "[stdout]" + base64.b64encode(stdout.encode()).decode() + "![stderr]" + stderr


class InitialOracleTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.enterContext(patch.dict(os.environ, {
            "TMPDIR": directory.name,
        }))
        self.enterContext(patch("xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker"))
        self.task = GenericTask(MODES.get("generic"), task_id="repair", paths=WORKTREE_PATHS,
                                goal='1. Edit "answer".\n2. Run the build.\n"}\n3. Commit the result.')
        self.host = ScriptedHost()
        self.executor = ExecutorStub(self.host)
        self.strategy = BenchmarkStrategy(self.task)
        self.addCleanup(self.strategy.stop_author_worker, self.executor)

    def test_instructions_are_quoted_as_one_specification(self):
        prompts = prompts_for(self.task)
        request = prompts.init_author()
        record, = [json.loads(line) for line in request.splitlines() if line.startswith("{")]
        self.assertEqual(record, {"acceptance_requirements": self.task.issue_text()})
        self.assertNotIn(self.task.issue_text(), request)
        self.assertIn(self.task.issue_text(), prompts.init_solver())

    def author(self, *scripts, outcome=LIMIT, baseline=None):
        self.strategy.prepare(self.executor)
        turns = iter(scripts)

        def complete(receipt):
            kind, branch, _, _ = self.host.job_data[receipt["job_id"]]
            if kind == "exec":
                result = next(baseline) if baseline else {"exit_code": 1, "output": "FAIL baseline mismatch"}
                return {**result, "output": checker_output(result["output"], result.get("stderr", ""))}
            script = next(turns)
            if script is not None:
                self.host.files[branch, f"./{ORACLE_PATH}"] = script
            return {"outcome": outcome, "output": "private-reply"}

        with patch.object(self.executor, "wait_job", side_effect=complete):
            self.strategy._author_init(self.executor)

    def repair_prompts(self):
        return [p["input"] for op, p in self.host.calls
                if op == "agent_turn" and ":rescue:" in p["idempotency_key"]]

    def stages(self):
        validator = load_validator()
        stages = []
        for name, data in self.executor.events:
            if name != "node_stage":
                continue
            validator.validate({"type": "extension", "payload": {
                "namespace": "mcts", "version": "1", "schema": "urn:xgovernor:mcts:events:1",
                "name": name, "data": data,
            }})
            self.assertNotIn("private-", json.dumps(data))
            if data["stage"] != "baseline_checked":
                stages.append((data["attempt"], data["stage"]))
        return stages

    def test_killed_syntax_check_is_an_execution_failure_without_repair(self):
        with patch("xgovernor_tasks.common.interface.subprocess.run") as check:
            check.return_value.returncode = -9
            self.author(VALID, outcome=None)
        self.assertEqual(self.strategy.author_error.kind, "execution_error")
        self.assertFalse(self.repair_prompts())
        self.assertIsNone(self.strategy.author_state_id)

    def test_checker_contract_failure_reaches_author_before_publication(self):
        self.author(b"echo PASS wrong; exit 1", VALID, baseline=iter([
            {"exit_code": 1, "output": "PASS wrong"},
            {"exit_code": 1, "output": "FAIL example mismatch"},
        ]))
        self.assertIsNone(self.strategy.author_error)
        self.assertIn(VALID, self.strategy.oracle_bytes)
        self.assertEqual(len(self.repair_prompts()), 1)
        self.assertIn((0, "invalid_checker"), self.stages())
        evidence, = [d for _, d in self.executor.events if d.get("stage") == "baseline_checked"]
        self.assertFalse(evidence["baseline_passed"])
        self.assertEqual(evidence["state_ref"], self.strategy.search_root_state_id)

    def test_all_green_original_gets_a_coverage_review_without_forcing_a_failure(self):
        script = b"echo PASS existing"
        self.author(script, script, outcome=None, baseline=iter([
            {"exit_code": 0, "output": "PASS existing"},
            {"exit_code": 0, "output": "PASS existing"},
        ]))
        self.assertEqual(len(self.repair_prompts()), 1)
        self.assertIn(script, self.strategy.oracle_bytes)

    def test_green_after_missing_script_still_gets_coverage_review(self):
        self.author(None, b"echo PASS first", VALID, outcome=None, baseline=iter([
            {"exit_code": 0, "output": "PASS first"}, {"exit_code": 1, "output": "FAIL baseline mismatch"},
        ]))
        self.assertIn(VALID, self.strategy.oracle_bytes)
        self.assertEqual(len(self.repair_prompts()), 2)

    def test_repeated_invalid_script_stops_before_reexecution(self):
        first = b"echo PASS a; echo PASS a"
        second = b"echo PASS a extra"
        versions = tuple(f"# xiaoo-testcases-version: {v}\n".encode() + first for v in (1, 2))
        for scripts in ((first, first), (first, second, first), versions):
            with self.subTest(scripts=scripts):
                self.host = ScriptedHost()
                self.executor = ExecutorStub(self.host)
                self.strategy = BenchmarkStrategy(self.task)
                self.author(*scripts, outcome=None, baseline=iter([
                    {"exit_code": 0, "output": "PASS a\nPASS a"},
                    {"exit_code": 0, "output": "PASS a extra"},
                ]))
                self.assertIsInstance(self.strategy.author_error, InvalidChecker)
                self.assertEqual(len(self.repair_prompts()), len(scripts) - 1)
                runs = [args for op, args in self.host.calls if op == "exec" and ORACLE_PATH in args["argv"]]
                self.assertEqual(len(runs), len(scripts) - 1)
                self.assertIsNone(self.strategy.author_state_id)

    def scoring_jobs(self, scripts, outcomes):
        scripts, outcomes = iter(scripts), iter(outcomes)

        def complete(receipt):
            kind, branch, _, role = self.host.job_data[receipt["job_id"]]
            if role == "author-step":
                self.host.files[branch, f"./{ORACLE_PATH}"] = next(scripts)
            elif kind == "exec":
                code, output = next(outcomes)
                return {"exit_code": code, "output": checker_output(output)}
            return {"output": "done"}

        return patch.object(self.executor, "wait_job", side_effect=complete)

    def test_distinct_repairs_recheck_one_snapshot_and_only_current_feedback_reaches_solver(self):
        self.author(VALID, outcome=None)
        root = Node("root", state_id=self.strategy.search_root_state_id)
        branch = self.host.fork(root.state_id, timeout_ms=None, idempotency_key="solver")
        child = Node("first", parent=root, branch_id=branch["branch_id"])
        scripts = [VALID + f"# revision {i}\n".encode() for i in range(3)]
        outcomes = [(1, "PASS broken"), (1, "FAIL baseline mismatch")] * len(scripts)
        with self.scoring_jobs(scripts, outcomes + [(0, "PASS fixed")]):
            result = self.strategy.expand(self.executor, root, child, self.host)
        self.assertEqual((result.oracle_version, result.score), (3, 1))
        repairs = [d["input"] for op, d in self.host.calls if op == "agent_turn" and d["profile"] == "author-step"]
        self.assertEqual(len(repairs), 3)
        self.assertIn("exit=1", repairs[0])
        prompt = self.strategy.solver_prompt(child, initial=False)
        self.assertIn("PASS fixed", prompt)
        self.assertNotIn("exit=1", prompt)
        measurements = [(name, d["revision"], d["state_ref"]) for name, d in self.executor.events
                        if name in ("evaluation", "evaluation_failed")]
        self.assertEqual(measurements, [("evaluation_failed", v, result.state_id) for v in range(3)]
                         + [("evaluation", 3, result.state_id)])

    def test_default_search_rebuilds_tree_before_choosing_a_parent_after_repair(self):
        self.author(VALID, outcome=None)
        params = dict(plugin_id="mcts", run_id="run", root_state_id="state-root",
                      granted_capabilities=list(self.host.granted))
        run = RunExecutor(params, None, lambda *_: None, strategy=self.strategy,
                          managed_parameters={"max_iters": 1, "branching": 2, "max_concurrent": 1})
        run.host = self.host
        schedule = run.create_scheduler(self.strategy.search_root_state_id)
        outcomes = [(0, "PASS old"), (1, "PASS broken"), (1, "FAIL baseline mismatch"),
                    (1, "PASS a\nFAIL b mismatch"), (1, "FAIL old mismatch"),
                    (0, "PASS child"), (0, "PASS child")]
        with self.scoring_jobs([b"echo PASS revised"], outcomes):
            run.wait_job = self.executor.wait_job
            schedule()
        first, second = run.coordinator.root.children
        self.assertEqual((first.oracle_version, first.score, len(first.children)), (1, 0, 0))
        self.assertEqual((second.oracle_version, second.score, len(second.children)), (1, 0.5, 2))

    def test_alignment_restarts_and_records_execution_failure_only_at_repaired_revision(self):
        self.author(VALID, outcome=None)
        first, second = [Node(name, state_id="state-root") for name in ("first", "second")]
        first.record_evaluation(0, 1, "old", True)
        outcomes = [(1, "PASS broken"), (1, "FAIL baseline mismatch"),
                    (1, "FAIL first mismatch"), (126, "")]
        with self.scoring_jobs([b"echo PASS revised"], outcomes):
            self.assertEqual(self.strategy.align_scores(self.executor, [first, second]), 1)
        self.assertEqual((first.oracle_version, first.score), (1, 0))
        self.assertEqual(list(second.retest_failures), [1])
        self.assertIsNone(second.score)

    def test_defective_parent_retest_follows_repair_before_solver_dispatch(self):
        self.author(VALID, outcome=None)
        self.assertTrue(self.revise("PASS v1"))
        parent = Node("parent", parent=Node("root"), state_id="state-root")
        parent.record_evaluation(0, 1, "stale", True)
        outcomes = [(1, "PASS broken"), (1, "FAIL baseline mismatch"), (0, "PASS refreshed")]
        with self.scoring_jobs([b"echo PASS revised"], outcomes), \
             patch.object(self.strategy, "start_solver", side_effect=InterruptedError) as solver, \
             self.assertRaises(InterruptedError):
            self.strategy.expand(self.executor, parent, Node("child", parent=parent), self.host)
        self.assertEqual(parent.oracle_version, 2)
        self.assertIn("PASS refreshed", solver.call_args.args[3])

    def test_late_parent_score_reenters_retest_after_another_candidate_repairs_the_checker(self):
        self.author(VALID, outcome=None)
        self.assertTrue(self.revise("PASS v1"))
        parent = Node("parent", parent=Node("root"), state_id="state-root")
        parent.record_evaluation(0, 0, "old", False)
        other = Node("other", state_id="state-root")

        def score(executor, host, state, scope, oracle, **kwargs):
            if oracle == first:
                if "parent" in scope:
                    self.strategy.align_scores(executor, [other])
                    return Evaluation(1, "PASS stale", True)
                raise VerificationError("invalid_checker", "missing checks")
            return Evaluation(0, "FAIL refreshed mismatch", False)

        first = self.strategy.oracle_bytes
        with self.scoring_jobs([b"echo PASS revised"], []), \
             patch.object(self.strategy, "_score_candidate", side_effect=score), \
             patch.object(self.strategy, "start_solver", side_effect=InterruptedError) as solver, \
             self.assertRaises(InterruptedError):
            self.strategy.expand(self.executor, parent, Node("child", parent=parent), self.host)
        binding, = [data for name, data in self.executor.events if name == "solver_input"]
        self.assertEqual(binding["parent_revision"], 2)
        self.assertIn("FAIL refreshed", solver.call_args.args[3])

    def test_late_checker_defect_blocks_republication_of_its_content(self):
        self.author(VALID, outcome=None)
        original = self.strategy.oracle_bytes

        def score(executor, host, state, scope, oracle, **kwargs):
            if oracle == original:
                self.assertTrue(self.strategy._sync_author(executor, "review"))
                raise VerificationError("invalid_checker", "missing checks")
            return Evaluation(0, "FAIL refreshed mismatch", False)

        with self.scoring_jobs([b"echo PASS revised", VALID], []), \
             patch.object(self.strategy, "_score_candidate", side_effect=score):
            node = Node("solution", state_id="state-root")
            self.assertEqual(self.strategy.align_scores(self.executor, [node]), 1)
            self.assertFalse(self.strategy._sync_author(self.executor, "review again"))
        self.assertEqual(self.strategy.oracle_version, 1)

    def test_repeated_defective_content_cannot_be_republished_under_a_new_revision(self):
        self.author(VALID, outcome=None)
        node = Node("candidate", state_id="state-root")
        outcomes = [(1, "PASS broken"), (1, "FAIL baseline mismatch"), (1, "PASS broken")]
        with self.scoring_jobs([b"echo PASS revised", VALID], outcomes), self.assertRaises(InvalidScoringBasis):
            self.strategy.align_scores(self.executor, [node])
        self.assertEqual(self.strategy.oracle_version, 1)
        self.assertFalse(node.evaluations)

    def test_frozen_defective_checker_cannot_be_revised(self):
        self.author(VALID, outcome=None)
        self.strategy.initial_policy = object()
        with self.scoring_jobs([], [(1, "PASS broken")]), self.assertRaises(InvalidScoringBasis):
            self.strategy.align_scores(self.executor, [Node("candidate", state_id="state-root")])
        self.assertEqual(self.strategy.oracle_version, 0)
        self.assertEqual(len(self.host.snapshots), 2)
        self.assertEqual(sum(op == "agent_turn" for op, _ in self.host.calls), 1)

    def test_read_failure_during_repair_stops_as_an_execution_failure(self):
        self.author(VALID, outcome=None)
        with self.scoring_jobs([b"echo PASS revised"], [(1, "PASS broken")]), \
             patch.object(self.host, "file_read", side_effect=PermissionError()), \
             self.assertRaisesRegex(AuthorRevisionFailed, "PermissionError"):
            self.strategy.align_scores(self.executor, [Node("candidate", state_id="state-root")])
        self.assertEqual(self.strategy.oracle_version, 0)
        self.assertEqual(sum(op == "agent_turn" for op, _ in self.host.calls), 2)

    def test_baseline_records_counts_without_failure_text(self):
        output = "PASS a\nFAIL b private-" + "测" * 24000
        self.author(VALID, outcome=None, baseline=iter([{"exit_code": 1, "output": output}]))
        self.assertIsNone(self.strategy.author_error)
        self.stages()
        event, = [d for _, d in self.executor.events if d.get("stage") == "baseline_checked"]
        self.assertEqual((event["passed_checks"], event["failed_checks"]), (1, 1))
        self.assertNotIn("测", json.dumps(event, ensure_ascii=False))

    def test_invalid_checker_event_bounds_diagnostics_in_utf8_bytes(self):
        output = "PASS a\nPASS a\nFAIL b " + "测" * 24000
        self.author(b"echo PASS a", VALID, outcome=None, baseline=iter([
            {"exit_code": 1, "output": output, "stderr": "tool diagnostic"},
            {"exit_code": 1, "output": "FAIL b mismatch"},
        ]))
        self.assertIsNone(self.strategy.author_error)
        failure, = [d for _, d in self.executor.events if d.get("stage") == "invalid_checker"]
        self.assertTrue(failure["truncated"])
        self.assertIn("测", failure["partial_output"])
        self.assertIn("tool diagnostic", failure["partial_output"])
        self.assertLessEqual(len(failure["partial_output"].encode()), 4096)

    def revise(self, output, *, failure=None):
        def complete(receipt):
            kind, branch, _, _ = self.host.job_data[receipt["job_id"]]
            if kind == "exec":
                self.assertNotEqual(branch, self.strategy.author_branch_id)
                if failure:
                    raise failure
                return {"exit_code": 0, "output": checker_output(output)}
            self.host.files[branch, f"./{ORACLE_PATH}"] = f"echo {output}".encode()
            return {"output": "done"}

        with patch.object(self.executor, "wait_job", side_effect=complete):
            result = self.strategy._sync_author(self.executor, "revise")
        self.assertEqual(sum(op == "agent_turn" and args["profile"] == "author-step"
                             for op, args in self.host.calls), 1)
        return result

    def test_green_revision_is_checked_once_and_published(self):
        self.author(VALID, outcome=None)
        self.assertTrue(self.revise("PASS existing"))
        self.assertEqual(self.strategy.oracle_version, 1)
        checks = [d for _, d in self.executor.events if d.get("stage") == "baseline_checked"]
        self.assertEqual([(d["revision"], d["baseline_passed"]) for d in checks], [(0, False), (1, True)])

    def test_invalid_revision_keeps_previous_publication(self):
        self.author(VALID, outcome=None)
        self.assertFalse(self.revise("PASS a extra"))
        self.assertIn((0, "invalid_checker"), self.stages())
        self.assertEqual(self.strategy.oracle_version, 0)
        self.assertIn(VALID, self.task.oracle_host_path.read_bytes())

    def test_short_publication_keeps_the_last_complete_version(self):
        write = self.host.file_write

        def short_write(branch, path, data, **kwargs):
            if branch == self.strategy.author_branch_id:
                return len(data) - 1
            return write(branch, path, data, **kwargs)

        self.author(VALID, outcome=None)
        original = self.strategy.author_state_id
        with patch.object(self.host, "file_write", side_effect=short_write):
            self.assertFalse(self.revise("PASS existing"))
        self.assertEqual(self.strategy.author_state_id, original)
        self.assertEqual(self.strategy.oracle_version, 0)
        self.assertIn(VALID, self.task.oracle_host_path.read_bytes())

    def test_revision_baseline_propagates_transport_errors(self):
        self.author(VALID, outcome=None)
        for method in ("fork", "file_write", "exec"):
            for error in (ConnectionError(), TimeoutError()):
                with self.subTest(method=method, error=type(error)):
                    original = getattr(self.host, method)

                    def fail_baseline(*args, **kwargs):
                        if kwargs["idempotency_key"].startswith(("baseline:", "oracle:", "generic-test:")):
                            raise error
                        return original(*args, **kwargs)

                    with patch.object(self.host, method, side_effect=fail_baseline), \
                         self.assertRaises(type(error)) as caught:
                        self.revise("PASS changed")
                    self.assertIs(caught.exception, error)
                    self.assertEqual(self.strategy.oracle_version, 0)

    def test_baseline_host_failure_is_not_an_author_turn_failure(self):
        def fail(_):
            raise HostJobFailed({"failure": {"code": "deadline_exceeded", "message": "runner timeout"},
                                 "partial_output": "stderr:\nrunner starting"})

        self.author(VALID, outcome=None, baseline=map(fail, [None]))
        self.assertNotIsInstance(self.strategy.author_error, HostJobFailed)
        self.assertIn((0, "execution_error"), self.stages())
        failure, = [d for _, d in self.executor.events if d.get("stage") == "execution_error"]
        self.assertEqual(failure["error_code"], "deadline_exceeded")
        self.assertEqual(failure["partial_output"], "stderr:\nrunner starting")
        self.assertIsNone(self.strategy.author_state_id)

    def test_revision_preserves_baseline_job_diagnostics(self):
        self.author(VALID, outcome=None)
        error = HostJobFailed({"failure": {"code": "deadline_exceeded", "message": "timeout"},
                               "partial_output": "stdout:\nPASS a\nstderr:\ntool stalled" + "测" * 24000})
        self.assertFalse(self.revise("PASS changed", failure=error))
        failure, = [d for _, d in self.executor.events if d.get("stage") == "execution_error"]
        self.assertEqual(failure["error_code"], "deadline_exceeded")
        self.assertEqual(failure["partial_output"], error.partial_output)
        self.assertNotIn("truncated", failure)
        self.assertEqual(self.strategy.oracle_version, 0)

    def test_run_cancel_and_stop_share_one_request_and_wait_for_terminal(self):
        for phase in ("author", "baseline"):
            for stop_first in (False, True):
                with self.subTest(phase=phase, stop_first=stop_first):
                    self.check_cancel_order(phase, stop_first)

    def check_cancel_order(self, phase, stop_first):
        host = ScriptedHost()
        strategy = BenchmarkStrategy(self.task)
        strategy.prepare(ExecutorStub(host))
        params = dict(plugin_id="mcts", run_id="run", root_state_id="state-root",
                      granted_capabilities=list(host.granted))
        run = RunExecutor(params, None, lambda *_: None, strategy=strategy)
        run.host = host
        waiting, interrupted, requested = threading.Event(), threading.Event(), threading.Event()
        active = []
        wait_job = run.wait_job

        def wait(receipt):
            job_id = receipt["job_id"]
            kind, branch, _, _ = host.job_data[job_id]
            job = host.jobs[job_id]
            if phase == "baseline" and kind == "agent":
                host.files[branch, f"./{ORACLE_PATH}"] = VALID
                job.update(status="completed", usage={}, output="done")
            else:
                job.update(status="running", usage={})
                active.append(job_id)
                waiting.set()
            try:
                return wait_job(receipt)
            except RunCancelled:
                interrupted.set()
                raise

        def cancel(job_id, **kwargs):
            requested.set()
            return {"job_id": job_id, "status": "cancelling"}

        run.wait_job = wait
        host.calls.clear()
        worker = threading.Thread(target=strategy._author_init, args=(run,), daemon=True)
        stopper = threading.Thread(target=strategy.stop_author_worker, args=(run,), daemon=True)
        with patch.object(host, "cancel_job", side_effect=cancel) as send:
            worker.start()
            try:
                self.assertTrue(waiting.wait(3))
                if stop_first:
                    stopper.start()
                    self.assertTrue(requested.wait(3))
                run.cancel("stop")
                self.assertTrue(interrupted.wait(3))
                self.assertTrue(requested.wait(3))
                if not stop_first:
                    stopper.start()
                self.assertFalse(any(op == "release" for op, _ in host.calls))
            finally:
                for job_id in active:
                    host.jobs[job_id].update(status="failed", failure={"code": "cancelled"})
                worker.join(3)
                if stopper.ident is not None:
                    stopper.join(3)
            self.assertFalse(worker.is_alive() or stopper.is_alive())
            self.assertIsInstance(strategy.author_error, RunCancelled)
            self.assertEqual([call.args[0] for call in send.call_args_list], active)
            releases = [p["branch_id"] for op, p in host.calls if op == "release"]
            self.assertEqual(len(set(releases)), 2 if phase == "baseline" else 1)
            self.assertEqual(len(releases), len(set(releases)))
            self.assertEqual(host.branches, {"branch-root"})

    def test_stop_cancels_baseline_and_releases_each_branch_once(self):
        started = threading.Event()
        finish = threading.Event()

        def wait(_):
            started.set()
            if not finish.wait(5):
                raise TimeoutError()
            return {"exit_code": 1, "output": "FAIL a mismatch"}

        thread = threading.Thread(target=self.author, args=(VALID,), kwargs={"baseline": map(wait, [None])})
        thread.start()
        try:
            self.assertTrue(started.wait(3))
            job, = [key for key, (kind, _, argv, _) in self.host.job_data.items()
                    if kind == "exec" and ORACLE_PATH in argv]
            self.strategy.stop_author_worker(self.executor)
            self.strategy.stop_author_worker(self.executor)
            self.assertEqual([p["job_id"] for op, p in self.host.calls if op == "cancel_job"], [job])
        finally:
            finish.set()
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(self.strategy.author_error, SearchAborted)
        self.assertIsNone(self.strategy.author_state_id)
        branches = {branch for _, branch, _, _ in self.host.job_data.values()}
        self.assertCountEqual([p["branch_id"] for op, p in self.host.calls if op == "release"], branches)

    def test_limit_publishes_valid_script_once_without_repair(self):
        self.author(VALID)
        self.assertIsNone(self.strategy.author_error)
        published = self.host.snapshots[self.strategy.author_state_id]
        self.assertIn(VALID, published[f"./{ORACLE_PATH}"])
        self.assertEqual(len(self.host.snapshots), 2)  # Clean root and v0.
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_valid")])

    def test_missing_script_repaired_even_when_repair_hits_limit(self):
        self.author(None, VALID)
        self.assertIsNone(self.strategy.author_error)
        self.assertIn(VALID, self.task.oracle_host_path.read_bytes())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_missing"), (1, LIMIT), (1, "oracle_valid")])
        repair, = self.repair_prompts()
        self.assertIn(ORACLE_PATH, repair)
        self.assertNotIn(self.task.issue_text(), repair)

    def test_repeated_limits_guide_creation_then_incremental_repair(self):
        self.author(None, b"", b"if true; then\n", VALID)
        self.assertIsNone(self.strategy.author_error)
        create, empty, repair = self.repair_prompts()
        self.assertIn("create", create.lower())
        self.assertIn("empty", empty.lower())
        self.assertIn("in place", repair.lower())
        for prompt in (create, empty, repair):
            self.assertIn("output limit", prompt.lower())
            self.assertIn("shorten", prompt.lower())
            self.assertIn("minimal runnable", prompt.lower())
            self.assertIn("small edits", prompt.lower())

    def test_ordinary_repairs_do_not_suggest_an_output_limit(self):
        self.author(None, b"if true; then\n", VALID, outcome=None)
        self.assertIsNone(self.strategy.author_error)
        missing, invalid = self.repair_prompts()
        for prompt in (missing, invalid):
            self.assertNotIn("output limit", prompt.lower())
            self.assertNotIn("shorten", prompt.lower())
            self.assertNotIn("small edits", prompt.lower())

    def test_internal_read_failure_stops_without_repair_or_publication(self):
        failure = ProtocolError("read failed", method="host.file_read", code=RpcErrorCode.INTERNAL_ERROR,
                                data={"kind": "rejected", "code": "internal", "message": "not found: private-path"})
        with patch.object(self.host, "file_read", side_effect=failure):
            self.author(None, VALID)
        self.assertIs(self.strategy.author_error.__cause__, failure)
        self.assertIn((0, "oracle_unavailable"), self.stages())
        self.assertFalse(self.repair_prompts())
        self.assertIsNone(self.strategy.author_state_id)
        self.assertNotIn("private-path", str(self.executor.events))

    def test_rejected_author_turn_stops_before_reading_the_script(self):
        with patch.object(self.host, "file_read") as read:
            self.author(None, outcome="policy_rejected")
        read.assert_not_called()
        self.assertIsInstance(self.strategy.author_error, ExpansionStopped)
        self.assertFalse(self.repair_prompts())

    def test_failed_repair_stops_further_reads(self):
        self.strategy.prepare(self.executor)
        failure = {"code": "execution_environment_unusable", "message": "terminal/kill"}
        error = HostJobFailed({"job_id": "repair-job", "failure": failure})
        with patch.object(self.executor, "wait_job", side_effect=[{}, error]), \
             patch.object(self.host, "file_read", wraps=self.host.file_read) as read:
            self.strategy._author_init(self.executor)
        self.assertEqual(len(self.repair_prompts()), 1)
        read.assert_called_once()
        self.assertIs(self.strategy.author_error, error)
        self.assertIsNone(self.strategy.author_state_id)

    def test_invalid_script_exhausts_repairs_without_publication(self):
        self.strategy.rescue_attempts = 1
        self.author(b"if true; then\n", b"if private-check; then\n")
        self.assertIsInstance(self.strategy.author_error, RuntimeError)
        self.assertIn(LIMIT, str(self.strategy.author_error))
        self.assertIsNone(self.strategy.author_state_id)
        self.assertFalse(self.task.oracle_host_path.exists())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_incomplete"), (1, LIMIT), (1, "oracle_incomplete")])

    def test_short_baseline_write_prevents_execution_and_publication(self):
        with patch.object(self.host, "file_write", return_value=1):
            self.author(VALID, outcome=None)
        self.assertFalse(any(op == "exec" and ORACLE_PATH in args["argv"] for op, args in self.host.calls))
        self.assertIn((0, "execution_error"), self.stages())
        self.assertIsNone(self.strategy.author_state_id)

    def test_short_initial_publication_does_not_create_a_snapshot(self):
        write = self.host.file_write

        def short_write(branch, path, data, **kwargs):
            if kwargs["idempotency_key"].endswith(":oracle:v0"):
                return len(data) - 1
            return write(branch, path, data, **kwargs)

        with patch.object(self.host, "file_write", side_effect=short_write):
            self.author(VALID, outcome=None)
        self.assertIn((0, "oracle_publish_failed"), self.stages())
        self.assertIsNone(self.strategy.author_state_id)
        self.assertFalse(self.task.oracle_host_path.exists())
        self.assertEqual(list(self.host.snapshots), [self.strategy.search_root_state_id])

    def test_write_failure_is_distinct_from_validation_failure(self):
        write = self.host.file_write

        def fail_publish(*args, **kwargs):
            if kwargs["idempotency_key"].endswith(":oracle:v0"):
                raise OSError("private-credential")
            return write(*args, **kwargs)

        with patch.object(self.host, "file_write", side_effect=fail_publish):
            self.author(VALID)
        self.assertIsInstance(self.strategy.author_error, OSError)
        self.assertIsNone(self.strategy.author_state_id)
        self.assertFalse(self.task.oracle_host_path.exists())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_valid"), (0, "oracle_publish_failed")])

    def test_turn_budget_stop_still_aborts_before_publication(self):
        self.author(VALID, outcome="max_turns")
        self.assertIsInstance(self.strategy.author_error, ExpansionStopped)
        self.assertIsNone(self.strategy.author_state_id)
