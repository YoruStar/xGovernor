"""Finishing remains available after the managed exploration allowance is spent."""
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from xgovernor_mcts.bridge.mock_host import FakeHostCapabilities
from xgovernor_mcts.engine.executor import RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Expansion
from xgovernor_mcts.tests.test_plugin_safety_gates import _params


class ManagedBudgetTests(unittest.TestCase):
    def test_budget_stop_selects_exports_and_evaluates(self):
        for budget_kind in ("token", "time"):
            with self.subTest(budget=budget_kind):
                self._run_budget_case(budget_kind)

    def _run_budget_case(self, budget_kind):
        events, expanded, finished = [], [], []
        clock = [0.0]
        strategy = SimpleNamespace(
            task=object(), oracle_ready=threading.Event(), author_error=None,
            prepare=lambda executor: None,
            _author_init=lambda executor: strategy.oracle_ready.set(),
        )
        executor = RunExecutor(_params(100), None,
                               lambda method, data: events.append((method, data)),
                               strategy=strategy,
                               managed_parameters={"max_concurrent": 1})
        managed_peer = executor.host.peer
        executor.host = FakeHostCapabilities()

        def expand(run, parent, child, host):
            expanded.append(child.node_id)
            notification = {"jsonrpc": "2.0", "method": "host.job.completed", "params": {
                "run_id": "r1", "job_id": "solver", "sequence": 2,
                "output": "fixed", "usage": {"total_tokens": 100 if budget_kind == "token" else 0}, "truncated": False}}
            managed_peer.dispatch(notification)
            managed_peer.dispatch(notification)
            if budget_kind == "time":
                clock[0] = 0.95
            return Expansion(1.0, "checked", output="fixed")

        def export(node):
            self.assertGreater(executor.remaining_ms(), 0)
            executor.check()
            finished.append("export")
            return "patch"

        strategy.expand = expand
        with patch("xgovernor_mcts.engine.executor.time.monotonic", side_effect=lambda: clock[0]), \
             patch("xgovernor_mcts.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: finished.append("select") or fallback), \
             patch.object(executor, "_official_target", return_value=None), \
             patch.object(executor, "_export_final_artifact", side_effect=export), \
             patch.object(executor, "_export_final_files", return_value={}), \
             patch.object(executor, "_run_official", side_effect=lambda node: finished.append("official") or (True, "report")), \
             patch.object(executor, "_write_search_trace"):
            executor.run()
        self.assertEqual(expanded, ["root/c0"])
        self.assertEqual(finished, ["select", "export", "official"])
        method, data = events[-1]
        self.assertEqual(method, "plugin.completed")
        self.assertEqual(data["result"]["stop_reason"], budget_kind + "_budget")
        self.assertEqual(data["result"]["selected_candidate_id"], "root/c0")
        self.assertEqual(data["result"]["answer"], "patch")
