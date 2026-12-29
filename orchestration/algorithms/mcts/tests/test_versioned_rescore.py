"""Selection and tree values across published scoring revisions."""
from __future__ import annotations

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from test_plugin_safety_gates import _params
from xgovernor_algorithm_common.engine.candidate import Expansion
from xgovernor_algorithm_common.engine.submission_selector import candidate_eligible, collect_candidates
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, ExpansionFailed, Node
from xgovernor_tasks.common.benchmark_util import Evaluation


def make_coord(**overrides):
    root = Node("root", state_id="s")
    kwargs = dict(
        host=object(),
        run_context=object(),
        step=lambda *a: None,
        max_expansions=1,
        branching=2,
        max_concurrent=1,
    )
    kwargs.update(overrides)
    return Coordinator(root, **kwargs), root


class DrainEpochTests(unittest.TestCase):
    def test_default_parent_ranking_drops_stale_rewards_without_changing_visits(self):
        coordinator, root = make_coord()
        stale, current = [Node(name, parent=root, state_id=name, visits=1) for name in ("a", "b")]
        root.children = [stale, current]
        root.visits = 2
        stale.record_evaluation(0, 1, "old", True)
        current.record_evaluation(1, 0.5, "current", False)
        stale.value, current.value = 1, 0.5
        coordinator.note_revision(1)
        self.assertIs(coordinator._choose_parent(), current)
        self.assertEqual((root.visits, root.value), (2, 0.5))

    def test_retest_failure_and_untested_nodes_are_excluded_at_target_version(self):
        events = []
        coordinator, root = make_coord(search_policy="versioned",
                                       observe=lambda name, **data: events.append((name, data)))
        stale = Node("stale", parent=root, state_id="stale-state")
        scored = Node("scored", parent=root, state_id="scored-state")
        stale.record_evaluation(0, 1.0, "old", True)
        cached = Node("cached", parent=root, state_id="cached-state")
        cached.record_evaluation(1, 0.0, "current", False)
        root.children = [stale, scored, cached]

        def rescore(node, revision):
            if node is stale:
                raise ExpansionFailed("scoring execution rejected")
            return 0.5, "current", False, revision

        coordinator.set_rescore_fn(rescore)
        coordinator.note_revision(1)
        coordinator._drain_epoch_if_ready([], {})
        untested = Node("untested", parent=root, state_id="untested-state")
        untested.record_evaluation(0, 1.0, "old", True)
        root.children.append(untested)
        target = coordinator.required_revision
        self.assertEqual(target, 1)
        stale.record_evaluation(0, 1.0, "late", True)
        self.assertIsNone(stale.score)
        self.assertFalse(candidate_eligible(stale))
        self.assertFalse(candidate_eligible(stale, target))
        self.assertEqual(root.value, 0.5)
        self.assertEqual(list(coordinator._eligible_leaves(root)), [scored, cached])
        self.assertFalse(candidate_eligible(untested, target))
        with patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact", return_value="patch") as read:
            candidates = collect_candidates(root.children, None, base_state_id=root.state_id, min_score=0.5, required_revision=target)
        self.assertEqual([candidate.node.node_id for candidate in candidates], [scored.node_id])
        read.assert_called_once()
        self.assertEqual(stale.retest_failures, {1: "scoring execution rejected"})
        self.assertEqual(events[0][0], "evaluation_failed")
        self.assertEqual(events[1][1]["node_count"], 1)

    def test_superseded_epoch_reuses_current_scores_and_attributes_failure_to_actual_revision(self):
        coordinator, root = make_coord(search_policy="versioned")
        current = Node("current", parent=root, state_id="current-state")
        current.record_evaluation(2, 0.75, "current", False)
        stale = Node("stale", parent=root, state_id="stale-state")
        stale.record_evaluation(0, 1, "old", True)
        root.children = [stale, current]
        strategy = BenchmarkStrategy(Task(Path("unused")))
        executor = ExecutorStub(ScriptedHost())

        def rescore(node, revision):
            if revision == 1:
                strategy._published_oracle = (2, b"new", "author")
                coordinator.note_revision(2)
            return strategy.rescore_node(executor, node, revision)

        coordinator.set_rescore_fn(rescore)
        coordinator.note_revision(1)
        with patch.object(strategy, "_score_candidate", side_effect=ExpansionFailed("unavailable")) as score:
            coordinator._drain_epoch_if_ready([], {})
        self.assertEqual(score.call_count, 1)
        self.assertEqual((coordinator.required_revision, root.value), (2, 0.75))
        self.assertEqual(list(stale.retest_failures), [2])

    def test_failed_parent_retest_cannot_feed_the_next_sibling(self):
        strategy = BenchmarkStrategy(Task(Path("unused")))
        strategy._published_oracle = (1, b"latest", "author")
        executor = ExecutorStub(ScriptedHost())
        parent = Node("parent", parent=Node("root"), state_id="state-root")
        parent.record_evaluation(0, 1, "old", True)
        with patch.object(strategy, "measure", side_effect=ExpansionFailed("unavailable")) as measure, \
             patch.object(strategy, "start_solver") as solver:
            for sibling in ("left", "right"):
                with self.assertRaises(ExpansionFailed):
                    strategy.expand(executor, parent, Node(sibling, parent=parent), executor.host)
        self.assertEqual(measure.call_count, 1)
        solver.assert_not_called()


class SelectionRevisionTests(unittest.TestCase):
    def _search(self, **options):
        events = []
        strategy = BenchmarkStrategy(Task(Path("unused")))
        strategy.prepare = lambda executor: None
        strategy._author_init = lambda executor: strategy.oracle_ready.set()
        strategy._published_oracle = (0, b"initial", "state-root")
        run = RunExecutor(_params(), None, lambda name, data: events.append((name, data)),
                          strategy=strategy, managed_parameters={"max_iters": 2, "branching": 2,
                                                                 "max_concurrent": 2, **options})
        run.host = ScriptedHost()
        self.enterContext(patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact",
                                return_value="patch"))
        return run, strategy, events

    def test_publication_after_challenge_alignment_prevents_stale_success(self):
        for policy in ("default", "versioned"):
            with self.subTest(policy=policy), ThreadPoolExecutor(max_workers=1) as author:
                run, strategy, events = self._search(challenge=True, search_policy=policy)
                align = strategy.align_scores

                def publish(revision):
                    with strategy._oracle_lock:
                        strategy.note_revision(revision)
                        strategy._published_oracle = (revision, f"v{revision}".encode(), "state-root")
                    return True

                def align_then_publish(*args, **kwargs):
                    revision = align(*args, **kwargs)
                    if revision == 1:
                        author.submit(publish, 2).result(timeout=5)
                    return revision

                strategy._challenge_evidence = lambda *args: "evidence"
                strategy._sync_author = lambda *args, **kwargs: publish(1)
                strategy.align_scores = align_then_publish
                strategy.expand = lambda *args: Expansion(1 if strategy.oracle_version == 0 else 0.5,
                                                          "checked", oracle_version=strategy.oracle_version)
                strategy.rescore_node = lambda executor, node, revision, **kw: (
                    1 if revision == 1 else 0.5, "checked", revision == 1, revision)
                run.run()
                self.assertEqual(events[-1][0], "plugin.completed", events[-1])
                results = [p["data"] for _, data in events
                           if (p := data.get("event", {}).get("payload", {})).get("name") == "challenge_result"]
                self.assertEqual([(r["success"], r["passed_nodes"]) for r in results], [(False, [])])
                self.assertEqual(events[-1][1]["result"]["stop_reason"], "node_budget")
                self.assertEqual(run.coordinator.expansion_count, 3)

    def test_early_stop_during_release_preserves_measurement_without_admitting_candidate(self):
        for outcome, score in (("max_turns", 0.0), (None, 1.0)):
            with self.subTest(outcome=outcome):
                run, strategy, events = self._search(early_stop=True, early_stop_patience=1)
                releasing = threading.Event()
                release = run.host.release

                def hold_release(branch, **kwargs):
                    if kwargs["idempotency_key"].endswith(":root/c0:release"):
                        releasing.set()
                        self.assertTrue(run.coordinator.solver_stop.wait(5))
                    return release(branch, **kwargs)

                def step(executor, parent, child, host):
                    if child.node_id == "root/c0":
                        return strategy.finish_solver(executor, child, host, {"outcome": outcome}, solver=child)
                    self.assertTrue(releasing.wait(5))
                    return Expansion(1, "winner", oracle_version=0)

                run.host.release = hold_release
                run.host.diff = lambda *a, **kw: "--- a/x\n+++ b/x\n@@ -1 +1 @@\n-old\n+new\n"
                strategy.expand = step
                evaluation = Evaluation(score, "checked", bool(score))
                with patch.object(strategy, "_score_candidate", return_value=evaluation) as measured:
                    run.run()
                self.assertEqual(events[-1][0], "plugin.completed", events[-1])
                result = events[-1][1]["result"]
                self.assertEqual((result["stop_reason"], result["selected_candidate_id"]),
                                 ("early_stop_satisfied", "root/c1"))
                self.assertEqual(measured.call_count, 1)
                decision, = [p["data"] for _, data in events
                             if (p := data.get("event", {}).get("payload", {})).get("name") == "selection_decision"
                             and p["data"]["node_id"] == "root/c0"]
                self.assertEqual((decision["revision"], decision["valid"], decision["score"], decision["eligible"]),
                                 (0, True, score, False))

    def test_early_stop_during_parent_retest_excludes_it_from_final_alignment(self):
        started = threading.Event()
        run, strategy, events = self._search(early_stop=True, early_stop_patience=1)
        expand = strategy.expand

        def step(executor, parent, child, host):
            if child.node_id == "root/c0":
                strategy._published_oracle = (1, b"new", "state-root")
                strategy.note_revision(1)
                return Expansion(0.5, "old", oracle_version=0)
            if child.node_id == "root/c1":
                self.assertTrue(started.wait(5))
                return Expansion(1, "current", oracle_version=1)
            return expand(executor, parent, child, host)

        def score(executor, host, state, scope, oracle, *, solver):
            if solver is not None:
                started.set()
                self.assertTrue(executor.coordinator.solver_stop.wait(5))
                executor.check_solver_stop()
            return Evaluation(1, "current", True)

        strategy.expand = step
        with patch.object(strategy, "_score_candidate", side_effect=score) as measured:
            run.run()
        self.assertEqual(events[-1][0], "plugin.completed", events[-1])
        result = events[-1][1]["result"]
        self.assertEqual((result["stop_reason"], result["selected_candidate_id"]), ("early_stop_satisfied", "root/c1"))
        self.assertEqual(measured.call_count, 1)
        payloads = (data["event"]["payload"] for _, data in events if "event" in data)
        rows = [p for p in payloads if p.get("data", {}).get("node_id") == "root/c0"]
        failure, = [p["data"] for p in rows if p.get("name") == "evaluation_failed"]
        decision, = [p["data"] for p in rows if p.get("name") == "selection_decision"]
        self.assertEqual((failure["revision"], failure["error_kind"]), (1, "interrupted"))
        self.assertEqual((decision["revision"], decision["eligible"], decision["reason"]), (1, False, "retest_failed"))

    def test_default_selection_excludes_failed_and_nonpassing_stopped_retests(self):
        run, strategy, events = self._search(max_iters=0, branching=3, max_concurrent=1)
        strategy._published_oracle = (2, b"latest", "state-root")

        def expand(executor, parent, child, host):
            if child.node_id == "root/c2":
                return Expansion(0.5, "current", oracle_version=2)
            if child.node_id == "root/c1":
                child.stop_reason = "max_turns"
            return Expansion(1, "old", oracle_version=0, passed=True)

        strategy.expand = expand
        results = [ExpansionFailed("unavailable"), Evaluation(0.9, "partial", False)]
        with patch.object(strategy, "_score_candidate", side_effect=results):
            run.run()
        self.assertEqual(events[-1][0], "plugin.completed", events[-1])
        self.assertEqual(events[-1][1]["result"]["selected_candidate_id"], "root/c2")
        decisions = [p["data"] for _, data in events
                     if (p := data.get("event", {}).get("payload", {})).get("name") == "selection_decision"]
        self.assertEqual([(d["revision"], d["valid"], d["eligible"], d["score"]) for d in decisions],
                         [(2, False, False, None), (2, True, False, 0.9), (2, True, True, 0.5)])


if __name__ == "__main__":
    unittest.main()
