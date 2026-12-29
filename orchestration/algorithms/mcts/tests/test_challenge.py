"""Full-score batch review against published scoring revisions."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from xgovernor_algorithm_common.engine.candidate import ExpansionFailed
from xgovernor_algorithm_common.engine.strategy import RunCancelled
from xgovernor_mcts.bridge.event_validator import load_validator
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node
from xgovernor_sdk.protocol import ProtocolError
from xgovernor_tasks.common.benchmark_util import Evaluation, VerificationError, versioned_testcases
from xgovernor_tasks.common.patch_export import task_patch


class RunChallengeTests(unittest.TestCase):
    def setUp(self):
        self.host = host = ScriptedHost()
        self.executor = executor = ExecutorStub(host)
        executor.challenge_mode = "any_pass"
        self.root = Node("root", state_id="state-root")
        executor.coordinator = self.coord = Coordinator(
            self.root, host=host, run_context=executor.context, step=None,
            max_expansions=2, branching=2, challenge=True,
        )
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "testcases.py"
        self.strategy = strategy = BenchmarkStrategy(Task(path))
        strategy.task.spec = SimpleNamespace(oracle_rel_path=path.name, exclude_oracle_from_patch=True)
        path.write_bytes(versioned_testcases(b"assert True\n", 0))
        strategy._published_oracle = (0, path.read_bytes(), "state-root")
        strategy.author_round = 2
        strategy.note_revision = self.coord.note_revision
        self.a, self.b = self.batch(7)
        self.host.diff = Mock(return_value="")
        self.strategy.rescore_node = Mock(side_effect=lambda executor, node, revision, **kw: (
            float(node is self.a), "checked", node is self.a, revision))

    def batch(self, number):
        children = []
        for suffix in ("a", "b"):
            name = f"{number}{suffix}"
            self.host.states[name] = "branch-root"
            child = Node(name, parent=self.root, batch_id=number, state_id=name)
            child.record_evaluation(0, 1, f"feedback-{name}", True)
            self.root.children.append(child)
            children.append(child)
        return children

    def events(self, name):
        return [data for event, data in self.executor.events if event == name]

    def challenge(self, batch=7):
        return self.strategy.run_challenge(self.executor, batch)

    def material(self):
        prompt = next(p["input"] for op, p in self.host.calls if op == "agent_turn")
        return json.loads(prompt[prompt.index("{"):])

    def test_only_complete_eligible_batches_with_current_full_scores_trigger(self):
        self.b.batch_id = 8
        self.challenge()
        self.b.batch_id = 7
        self.b.stop_reason = "max_turns"
        self.b.record_evaluation(0, 1, "stopped", False)
        self.challenge()
        self.b.stop_reason = None
        self.strategy._published_oracle = (1, b"assert False", "state-root")
        self.challenge()
        self.assertEqual(self.events("challenge_started"), [])
        self.assertEqual(self.b.evaluations[1][0], 0)

    def test_current_trigger_batch_is_reviewed_even_after_gaining_descendants(self):
        other, sibling = self.batch(8)
        self.root.children = [self.a, self.b]
        self.a.children = [other, sibling]
        other.parent = sibling.parent = self.a
        other.record_evaluation(0, 0.25, "other", False)
        self.assertEqual(self.challenge(), (True, ["7a"]))
        self.assertTrue(self.coord.challenge_satisfied)
        start, = self.events("challenge_started")
        result, = self.events("challenge_result")
        for event in (start, result):
            self.assertEqual((event["batch_id"], event["trigger_nodes"], event["revision"]), (7, ["7a", "7b"], 0))
        self.assertEqual((result["status"], result["author_round"], result["revised_revision"],
                          result["final_revision"]), ("passed", 2, 1, 1))
        self.assertEqual(self.events("author_round")[-1]["round"], result["author_round"])
        self.assertEqual({r["node_id"]: r["score"] for r in start["before"]},
                         {"7a": 1, "7b": 1, "8a": .25, "8b": 1})
        self.assertEqual({r["node_id"]: r["score"] for r in result["after"]},
                         {"7a": 1, "7b": 0, "8a": 0, "8b": 0})
        material = self.material()
        self.assertEqual(material["scores"], start["before"])
        self.assertEqual([r["feedback"] for r in material["triggers"]], ["feedback-7a", "feedback-7b"])
        self.assertEqual(self.host.diff.call_count, 2)
        self.assertCountEqual(
            [p["parent_state_id"] for op, p in self.host.calls
             if op == "fork" and p["environment_restore"] == "none"],
            [self.a.state_id, self.b.state_id],
        )

    def test_challenge_reads_product_only_then_retests_with_clean_dependencies(self):
        del self.strategy.rescore_node
        self.strategy.scorer = Mock(return_value=Evaluation(1, "checked", True))
        self.strategy.inherit_scoring_history = False
        self.challenge()
        for node in (self.a, self.b):
            forks = [p for op, p in self.host.calls if op == "fork" and p["parent_state_id"] == node.state_id]
            self.assertEqual([p["environment_restore"] for p in forks], ["none", "baseline"])
            self.assertTrue(all(p["inherit_history"] is False for p in forks))

    def test_repair_during_review_rechecks_the_batch_before_early_stop(self):
        self.batch(8)
        self.executor.challenge_mode = "all_pass"
        self.coord.set_challenge_fn(self.challenge)
        self.coord.note_revision(0)
        self.coord.expansion_count = self.coord.early_stop_patience = 1
        self.coord.early_stop_revision = lambda: self.strategy.oracle_version
        del self.strategy.rescore_node
        scripts = iter([b"broken", b"repaired", b"repaired"])

        def edit(receipt):
            branch = self.host.job_data[receipt["job_id"]][1]
            self.host.files[branch, "/home/user/workspace/repo/testcases.py"] = next(scripts)
            return {"output": "DONE"}

        def score(executor, host, state, *args, **kwargs):
            if self.strategy.oracle_version == 1:
                raise VerificationError("invalid_checker", "missing checks")
            full = state in ("7a", "7b")
            return Evaluation(float(full), "checked", full)

        self.executor.wait_job = edit
        with patch.object(self.strategy, "_score_candidate", side_effect=score):
            self.assertIsNone(self.coord._choose_parent())
        self.assertEqual([(e["batch_id"], e["revision"]) for e in self.events("challenge_started")],
                         [(7, 0), (7, 2)])
        self.assertEqual(self.coord.early_stop_at, 2)

    def test_repair_during_verification_excludes_invalid_scores_from_author_evidence(self):
        other, _ = self.batch(8)
        self.b.evaluations.clear()
        del self.strategy.rescore_node
        with patch.object(self.strategy, "_score_candidate", side_effect=[
            VerificationError("invalid_checker", "missing checks"),
            Evaluation(1, "checked", True), Evaluation(1, "checked", True),
        ]):
            self.challenge()
        start, = self.events("challenge_started")
        self.assertEqual(start["revision"], 1)
        prompt = [p["input"] for op, p in self.host.calls if op == "agent_turn"][-1]
        self.assertEqual(json.loads(prompt[prompt.index("{"):])["scores"], start["before"])
        row = next(row for row in start["before"] if row["node_id"] == other.node_id)
        self.assertFalse(row["eligible"])

    def test_product_diff_is_complete_by_default_and_excludes_checker_and_private_files(self):
        def addition(path, text):
            return f"--- /dev/null\n+++ b/{path}\n@@ -0,0 +1 @@\n+{text}\n"

        raw = addition("testcases.py", "checker") + addition(".xgovernor/verify.sh", "private")
        raw += addition("product", "x" * 70000 + "end  ")
        self.host.diff.return_value = raw
        self.challenge()
        expected = task_patch(self.strategy.task.spec, raw, prefiltered=True)
        self.assertNotIn("checker", expected)
        self.assertNotIn("private", expected)
        for row in self.material()["triggers"]:
            self.assertEqual(row["product_diff"], expected)
            self.assertFalse(row["truncated"])

    def test_explicit_material_budgets_mark_truncation_but_preserve_all_scores(self):
        self.host.diff.return_value = "--- /dev/null\n+++ b/file\n@@ -0,0 +1 @@\n+product\n"
        with patch.dict(os.environ, XGOVERNOR_CANDIDATE_MAX_CHARS="25", XGOVERNOR_SELECTION_MAX_CHARS="40"):
            self.challenge()
        material = self.material()
        self.assertEqual([r["node_id"] for r in material["scores"]], ["7a", "7b"])
        for row, size in zip(material["triggers"], [25, 15], strict=True):
            self.assertEqual(len(row["feedback"]) + len(row["product_diff"]), size)
            self.assertTrue(row["truncated"])
        result, = self.events("challenge_result")
        self.assertTrue(all(r["truncated"] for r in result["materials"]))
        self.assertEqual([r["submitted_chars"] for r in result["materials"]], [25, 15])

    def test_only_leading_version_metadata_is_ignored_when_publishing(self):
        def edit(receipt):
            branch = self.host.job_data[receipt["job_id"]][1]
            self.host.files[branch, "/home/user/workspace/repo/testcases.py"] = updated
            return {"output": "DONE"}

        self.executor.wait_job = edit
        updated = versioned_testcases(self.strategy.oracle_bytes, 99)
        self.challenge()
        unchanged, = self.events("challenge_result")
        self.assertEqual(unchanged["status"], "unchanged")
        self.assertEqual(unchanged["after"], [])
        self.strategy.rescore_node.assert_not_called()
        self.batch(8)
        updated += b"# coverage\n"
        self.executor.challenge_mode = "all_pass"
        self.challenge(8)
        result = self.events("challenge_result")[-1]
        self.assertEqual((result["status"], result["revised_revision"], result["passed_nodes"]),
                         ("not_passed", 1, ["7a"]))
        self.assertFalse(self.coord.challenge_satisfied)

    def test_unavailable_diff_is_distinct_from_empty_product_change(self):
        self.host.diff.side_effect = ["", ProtocolError("rejected", method="host.diff", code=-32603)]
        self.challenge()
        a, b = self.material()["triggers"]
        self.assertEqual(a["product_diff"], "")
        self.assertIsNone(b["product_diff"])
        self.assertFalse(b["diff_available"])

    def test_cancellation_and_transport_errors_close_the_open_challenge_and_propagate(self):
        for error in (RunCancelled(), TimeoutError(), ConnectionError(), ProtocolError("invalid result")):
            with self.subTest(error=error):
                self.executor.events.clear()
                self.host.diff.side_effect = error
                with self.assertRaises(type(error)) as caught:
                    self.challenge()
                self.assertIs(caught.exception, error)
                self.assertEqual(self.host.branches, {"branch-root"})
                start, = self.events("challenge_started")
                end, = self.events("challenge_result")
                self.assertEqual(start["batch_id"], end["batch_id"])
                self.assertIsNone(end["author_round"])
                self.assertEqual(end["status"], "cancelled" if isinstance(error, RunCancelled) else "execution_error")

    def test_prepared_material_is_not_submitted_before_the_author_accepts_it(self):
        self.host.diff.side_effect = ["", RunCancelled()]
        with self.assertRaises(RunCancelled):
            self.challenge()
        self.host.diff.side_effect = None
        fork = self.host.fork

        def reject_author(state, **kwargs):
            if state == self.strategy.author_state_id:
                raise ProtocolError("rejected", method="host.fork", code=-32603)
            return fork(state, **kwargs)

        self.host.fork = reject_author
        self.challenge()
        cancelled, rejected = self.events("challenge_result")
        self.assertEqual([row["submitted_chars"] for row in cancelled["materials"]], [0])
        self.assertEqual([row["submitted_chars"] for row in rejected["materials"]], [0, 0])

    def test_failed_retest_has_no_product_verdict_or_stale_score(self):
        self.strategy.rescore_node.side_effect = [(0, "checked", False, 1), ExpansionFailed("unavailable")]
        self.challenge()
        result, = self.events("challenge_result")
        self.assertEqual((result["status"], result["passed_nodes"]), ("execution_error", []))
        measured, missing = result["after"]
        self.assertEqual(measured["score"], 0)
        self.assertIsNone(missing["score"])
        self.assertEqual(missing["failure"], "unavailable")

    def test_rejected_author_snapshot_preserves_oracle_without_retesting(self):
        original = self.strategy._published_oracle
        self.host.snapshot = Mock(side_effect=ProtocolError("rejected", method="host.snapshot", code=-32603))
        self.assertEqual(self.challenge(), (False, []))
        self.assertEqual(self.strategy._published_oracle, original)
        self.assertEqual(self.strategy.task.oracle_host_path.read_bytes(), original[1])
        self.strategy.rescore_node.assert_not_called()
        result, = self.events("challenge_result")
        self.assertEqual((result["status"], result["author_round"]), ("author_revision_failed", 2))

    def tearDown(self):
        validator = load_validator()
        for name, data in self.executor.events:
            if name.startswith("challenge_"):
                validator.validate({"type": "extension", "payload": {
                    "namespace": "mcts", "version": "1", "schema": validator.schema["$id"],
                    "name": name, "data": data,
                }})
