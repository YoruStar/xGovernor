"""Pipeline solver and verification jobs within each of three ranked rounds."""
from __future__ import annotations

import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from threading import Lock

from xgovernor_algorithm_common.bridge import launch_spec
from xgovernor_algorithm_common.catalog import ALGORITHMS
from xgovernor_algorithm_common.engine.branch_release import original_error
from xgovernor_algorithm_common.engine.candidate import Candidate, ExpansionFailed
from xgovernor_algorithm_common.engine.executor import RunExecutor, SearchOutcome
from xgovernor_algorithm_common.engine.strategy import (
    HostJobFailed, InvalidScoringBasis, _branch_message, _failure_output, digest,
)
from xgovernor_algorithm_common.engine.turn import job_field, turn_stop
from xgovernor_sdk.protocol import RpcErrorCode

from .matrix import Cell, Verdict, rank
from .prompts import profiles, prompt, read_prompt
from .workspace import Assets, bind_product, collect, evaluate, remove_checks, workspace

SPEC = ALGORITHMS["crosssolve"]
ROUNDS = (("A", "B", "C"), ("R0", "R1"), ("X",))


class TestColumn:
    """Tracked by script content, including before the canonical author is known."""

    def __init__(self):
        self.lock = Lock()
        self.invalid = {}
        self.has_result = False
        self.confirmed = None
        self.tasks = []

    def submit(self, pool, executor, node, test, script, attempt):
        with self.lock:
            if self.confirmed:
                return None
            task = executor.submit(pool, self.run, executor.measure, node, test, script, attempt)
            self.tasks.append(task)
            return task

    def run(self, measure, node, test, script, attempt):
        result = measure(node, test, script, attempt)
        cell, _ = result
        with self.lock:
            if cell.checks:
                self.has_result = True
            elif cell.status == Verdict.INVALID_TEST and cell.error_fingerprint:
                # One witness per distinct patch, independent of dispatch order.
                rows = self.invalid.setdefault(cell.error_fingerprint, set())
                rows.add(node.node_id)
                if len(rows) >= 2 and not self.has_result and not self.confirmed:
                    self.confirmed = cell.error_fingerprint
                    for task in self.tasks:
                        task.cancel()  # Running jobs finish and release their own branches.
        return result


class CrossSolve(RunExecutor):
    uses_author = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs, event_schema=SPEC["events"], version=SPEC["version"],
                         algorithm_name="CrossSolve")
        self._error_lock = Lock()
        self._error = None
        self.products = {}
        self.patches = {}
        self.histories = {}
        self.scripts = {}
        self.cells = {}
        self.guards = {}
        self.quarantined = set()
        self.ranking = None
        self.revision = 0
        self.matrix_runs = 0
        self.failures = {}
        self.prefix_state = None
        self.first_result = None
        self.stop_reason = "node_budget"
        self.stop_details = {}
        self.budget = self.managed_parameters.get("max_matrix_runs")
        self.options = {k: self.managed_parameters[k] for k in ("entropy_weight", "weighting")}

    def search_error(self):
        with self._error_lock:
            return self._error

    def record_error(self, error):
        with self._error_lock:
            if self._error is None:
                self._error = original_error(error)

    def submit(self, pool, function, *args):
        # A matrix task may fail while the coordinator is still awaiting solvers.
        # Signal from the worker itself, before its slot can start another job.
        def worker():
            self.check()
            try:
                return function(*args)
            except BaseException as exc:
                self.record_error(exc)
                raise

        self.check()
        return pool.submit(worker)

    def configure(self):
        launch_spec.configure_profiles(self.host, "generic", self.managed_parameters.get("roles", {}),
                                       manifest=profiles(), plugin_id="crosssolve")

    def create_scheduler(self, base_state_id):
        self.root = Candidate("root", state_id=base_state_id)
        return self.search

    def wait_turn(self, receipt, node):
        """Report failed solver and materialization jobs before branch cleanup."""
        try:
            return self.wait_job(receipt)
        except HostJobFailed as exc:
            self.extension("turn_failed", node_id=node.node_id, reason=str(exc), **_failure_output(exc))
            raise

    def prepare_prefix(self):
        """Stop at the first write, then share only a clean, idle snapshot."""
        reader = Candidate("prefix")
        key = f"{self.context.run_id}:prefix"
        rejected = set()

        def permission(request):
            if request["category"] == "write" and request["branch_id"] == reader.branch_id:
                rejected.add(request["job_id"])
            return "reject"

        self.event("node", node_id=reader.node_id, parents=["root"], role="reader", status="running")
        state = completed = None
        reason = "no_write"
        before = self.tokens
        started = time.monotonic_ns()
        try:
            with workspace(self, self.root.state_id, key) as branch:
                reader.branch_id = branch
                peer = self.host.peer
                previous = peer.permission
                peer.permission = permission
                try:
                    receipt = self.strategy.start_solver(
                        self, reader, self.host, read_prompt(self), "solver-init", tool_policy={"write": "ask"})
                    turn = self.wait_turn(receipt, reader)
                finally:
                    peer.permission = previous
                self.check()
                outcome = job_field(turn, "outcome")
                _branch_message(self, turn, reader.node_id, reason=outcome)
                if stop := turn_stop(turn):
                    reason = stop
                elif outcome == "policy_rejected" and reader.job_id in rejected:
                    timeout = self.operation_timeout_ms()
                    # Shell commands can write even when the editing tool is gated.
                    if self.host.diff(branch, self.root.state_id, timeout_ms=timeout):
                        reason = "workspace_changed"
                    else:
                        remove_checks(self, reader, key)
                        state = self.host.snapshot(
                            branch, timeout_ms=timeout, idempotency_key=f"{key}:pre-write"
                        )["state_id"]
                        reason = "shared"
                elif outcome == "policy_rejected" or rejected:
                    reason = "unconfirmed_write"
                else:
                    # A backend may finish without requesting a file edit.
                    # Retain a completed solution as A, never as shared history.
                    assets = collect(self, reader, history_owner="A")
                    if assets.patch:
                        completed = (job_field(turn, "output", "") or "", assets)
                        reason = "completed_as_A"
        except ExpansionFailed as exc:
            state = completed = None
            reason = "prefix_failed"
            self.extension("prefix_failed", node_id=reader.node_id, reason=str(exc))

        self.prefix_state, self.first_result = state, completed
        self.extension("read_prefix", node_id=reader.node_id, reason=reason, state_ref=state,
                       elapsed_ms=(time.monotonic_ns() - started) // 1_000_000,
                       tokens=self.tokens - before, job_id=reader.job_id)
        status = "stopped" if state else "completed"
        self.event("node", node_id=reader.node_id, parents=["root"], role="reader",
                   status="failed" if reason == "prefix_failed" else status)

    @contextmanager
    def solver_job(self, parent, node, key):
        resume = parent is self.root and self.prefix_state is not None
        repair = node.node_id in ROUNDS[1]
        history = self.histories.get(parent.node_id) if repair else None
        with ExitStack() as stack:
            if resume:
                try:
                    node.branch_id = stack.enter_context(
                        workspace(self, self.prefix_state, f"{key}:resume", inherit_history=True))
                except ExpansionFailed as exc:
                    self.extension("prefix_fallback", node_id=node.node_id, reason=str(exc))
                    resume = False
            elif history:
                try:
                    node.branch_id = stack.enter_context(workspace(
                        self, history, f"{key}:continue", inherit_history=True))
                except ExpansionFailed as exc:
                    self.extension("history_fallback", node_id=node.node_id,
                                   parent_id=parent.node_id, reason=str(exc))
                    history = None
                else:
                    self.extension("history_restored", node_id=node.node_id,
                                   parent_id=parent.node_id, state_ref=history, product_state_ref=parent.state_id)
            elif repair:
                self.extension("history_fallback", node_id=node.node_id,
                               parent_id=parent.node_id, reason="missing solver snapshot")
            if not resume and not history:
                node.branch_id = stack.enter_context(workspace(self, parent.state_id, key))
            role = "solver-init" if parent is self.root else "solver-step"
            text = prompt(self, node, resume=resume, continuing=bool(history))
            self.check()
            yield self.strategy.start_solver(self, node, self.host, text, role)

    def solve_turn(self, parent, node, key):
        if node.node_id == "A" and self.first_result is not None:
            node.solution, assets = self.first_result
            return assets
        checks = Assets()
        try:
            with self.solver_job(parent, node, key) as receipt:
                try:
                    turn = self.wait_turn(receipt, node)
                except HostJobFailed:
                    # Salvage the check while the branch exists. Let release_branch
                    # see the job error before treating it as a local failure.
                    checks = collect(self, node, tests_only=True)
                    raise
                self.check()
                node.stop_reason = turn_stop(turn)
                _branch_message(self, turn, node.node_id, reason=node.stop_reason)
                node.solution = job_field(turn, "output", "") or ""
                if node.stop_reason:
                    self.extension("product_rejected", node_id=node.node_id, reason=node.stop_reason)
                return collect(self, node, tests_only=bool(node.stop_reason),
                               history_owner=node.node_id if parent is self.root else None)
        except HostJobFailed as exc:
            node.failed, node.feedback = True, str(exc)
            return checks

    def solve(self, parent, node):
        self.check()
        key = f"{self.context.run_id}:{node.node_id}"
        edge = dict(node_id=node.node_id, parent_id=parent.node_id, depth=node.depth,
                    dispatch_index=node.dispatch_index, budget=6)
        self.extension("dispatch", action="submitted", **edge)
        self.event("node", node_id=node.node_id, parents=[parent.node_id], role="solver", status="running")
        try:
            assets = self.solve_turn(parent, node, key)
            # Release the agent branch before using its slot to restore the product.
            if assets.product_ref:
                try:
                    node.state_id = bind_product(self, node, assets)
                except ExpansionFailed as exc:
                    node.failed, node.feedback = True, str(exc)
                    self.extension("product_rejected", node_id=node.node_id, reason=node.feedback)
                    return Assets(script=assets.script)
            return assets
        except ExpansionFailed as exc:
            node.failed, node.feedback = True, str(exc)
            self.extension("turn_failed", node_id=node.node_id, reason=str(exc))
            return Assets()
        finally:
            self.extension("dispatch", action="finished", **edge)

    def admit(self, parent, node, assets):
        name = node.node_id
        test = product = None
        if assets.script:
            test = next((k for k, v in self.scripts.items() if v == assets.script), name)
            self.scripts[test] = assets.script
        if assets.patch:
            product = next((k for k, v in self.patches.items() if v == assets.patch), name)
            if product == name:
                self.products[name] = node
                self.patches[name] = assets.patch
                if assets.history_ref:
                    self.histories[name] = assets.history_ref
        if node.failed:
            self.failures[name] = ExpansionFailed(node.feedback)
        self.extension("assets", node_id=name, product=product, test_id=test,
                       patch_sha256=digest(assets.patch.encode()) if assets.patch else None,
                       script_sha256=digest(assets.script) if assets.script else None)
        if product != name:
            self.event("node", node_id=name, parents=[parent.node_id], role="solver",
                       status="failed" if node.failed else "completed")

    @staticmethod
    def binding(node, status):
        return dict(candidate_id=node.node_id, state_ref=node.state_id, status=status)

    def measure(self, node, test, script, attempt):
        key = f"{self.context.run_id}:matrix:{node.node_id}:{test}:{attempt}"
        start = time.monotonic_ns()
        try:
            cell = evaluate(self, node, script, key, test, attempt)
        except ExpansionFailed as exc:
            failure = getattr(exc, "failure", None) or {}
            code = failure.get("code", "")
            timeout = (code in {"deadline_exceeded", "timeout", "timed_out"} or
                       getattr(exc.__cause__, "code", None) == RpcErrorCode.DEADLINE_EXCEEDED)
            cell = Cell.error(Verdict.TIMEOUT if timeout else Verdict.INFRA_ERROR, str(exc))
        return cell, (time.monotonic_ns() - start) // 1_000_000

    def submit_cell(self, pool, node, test, script, attempt):
        if script not in self.guards:
            self.guards[script] = TestColumn()
        return self.guards[script].submit(pool, self, node, test, script, attempt)

    def pipeline(self, pool, parent, nodes):
        # Each prompt sees the same previous round. Solvers, restores and tests
        # share a single pool, and no worker waits for another worker.
        jobs = {self.submit(pool, self.solve, parent, node): node for node in nodes}
        rows = {patch: self.products[name] for name, patch in self.patches.items()}
        columns = {script: name for name, script in self.scripts.items()}
        # With a tight budget, wait for deduplication before committing any
        # checks. A partial round would spend budget without changing the winner.
        active = len(columns) - len(self.quarantined)
        upper = len(nodes) * (len(rows) + active + len(nodes))
        can_overlap = self.budget is None or self.matrix_runs + upper <= self.budget
        batch = {}
        pending = {}
        for future in as_completed(jobs):
            self.check()
            node = jobs[future]
            assets = batch[node.node_id] = future.result()
            if assets.patch:
                rows.setdefault(assets.patch, node)
            if assets.script:
                columns.setdefault(assets.script, node.node_id)
            if can_overlap:
                for patch, product in rows.items():
                    for script, test in columns.items():
                        if (test not in self.quarantined and (product.node_id, test) not in self.cells
                                and (patch, script) not in pending):
                            pending[patch, script] = self.submit_cell(pool, product, test, script, 1)

        # Canonical names (including duplicate products/tests) are determined
        # by dispatch order, never by which solver finished first.
        for node in nodes:
            self.admit(parent, node, batch[node.node_id])
        return batch, pending

    def complete_matrix(self, pool, pending, elapsed_ms):
        missing = [(row, col) for row in self.products for col in self.scripts
                   if col not in self.quarantined and (row, col) not in self.cells]
        if self.budget is not None and len(missing) + self.matrix_runs > self.budget:
            return False
        for node in self.products.values():
            if not node.evaluations:
                self.extension("node_stage", node_id=node.node_id, state_ref=node.state_id,
                               stage="pending_score", candidate=self.binding(node, "pending"))
            self.extension("node_stage", node_id=node.node_id, state_ref=node.state_id, stage="scoring")
        for attempt in (1, 2):
            if self.budget is not None:
                missing = missing[:self.budget - self.matrix_runs]
            tasks = {}
            for row, col in missing:
                script = self.scripts[col]
                task = pending.pop((self.patches[row], script), None)
                if task is None:
                    task = self.submit_cell(pool, self.products[row], col, script, attempt)
                if task is not None:
                    tasks[task] = (row, col)
            for task in as_completed(tasks):
                self.check()
                if task.cancelled():
                    continue
                self.matrix_runs += 1
                row, col = tasks[task]
                cell, elapsed = task.result()
                elapsed_ms[row] += elapsed
                self.cells[row, col] = cell
                self.extension("matrix_cell", node_id=row, test_id=col, revision=self.revision + 1,
                               elapsed_ms=elapsed, attempt=attempt, verdict=cell.verdict,
                               passed=sum(cell.checks.values()) if cell.checks else None,
                               total=len(cell.checks) if cell.checks else None,
                               score=cell.score, **asdict(cell))
            for col, script in self.scripts.items():
                guard = self.guards[script]
                guard.tasks.clear()
                if guard.confirmed and col not in self.quarantined:
                    self.quarantined.add(col)
                    self.extension("test_quarantined", test_id=col, revision=self.revision + 1,
                                   status=Verdict.INVALID_TEST, error_fingerprint=guard.confirmed,
                                   skipped=sum((row, col) not in self.cells for row in self.products))
            missing = [(row, col) for row, col in missing if col not in self.quarantined
                       and self.cells[row, col].status.retryable]
            if not missing:
                break
        return True

    def first_round_stop(self, batch):
        mode = self.managed_parameters["early_stop"]
        if mode == "off":
            return None
        ranking = self.ranking

        # Keep all_pass and all_equal strict, including in single-rule experiments.
        complete = not ranking.excluded and all(a.patch and a.script for a in batch.values())
        if complete and mode in ("both", "all_pass") and all(
                cell.status == Verdict.PASS for cell in self.cells.values()):
            return "all_pass"

        # Only a failed check on the selected product gives R0/R1 a repair
        # target. Relative scores and failures in excluded columns do not.
        if mode == "both" and all(self.cells[ranking.winner, key].status == Verdict.PASS
                                  for key in ranking.columns):
            return "leader_pass" if complete else "no_repair_target"
        scores = ranking.scores.values()
        if complete and mode in ("both", "all_equal") and max(scores) - min(scores) <= 1e-12:
            return "all_equal"
        return None

    def publish(self, elapsed_ms):
        self.revision += 1
        ranking = rank(list(self.products), self.scripts, self.cells, **self.options)
        self.extension("matrix_rank", revision=self.revision, matrix_runs=self.matrix_runs,
                       **self.options, **asdict(ranking))
        # This is a scoring precondition in every round, independent of early_stop.
        # Named FAIL checks are valid evidence, even if no candidate passed any.
        if ranking.winner is None:
            errors = sorted({cell.status.value for cell in self.cells.values() if cell.status.retryable})
            detail = ranking.excluded or "no verification scripts admitted"
            message = f"No usable verification columns at round {self.revision}: {detail}"
            if errors:
                message += f" ({', '.join(errors)})"
            for name, node in self.products.items():
                self.extension("evaluation_failed", node_id=name, state_ref=node.state_id,
                               revision=self.revision, purpose="retest" if node.evaluations else "solver",
                               reason=message, valid=False, eligible=False)
            raise (ExpansionFailed if errors else InvalidScoringBasis)(message)
        self.ranking = ranking
        for name, score in ranking.scores.items():
            node = self.products[name]
            failures = [key for key in ranking.columns if not self.cells[name, key].verdict]
            feedback = "\n".join(
                f"{key}: {sum(cell.checks.values())}/{len(cell.checks)} passed\n{cell.feedback}"
                for key in ranking.columns if (cell := self.cells[name, key]).checks
            )
            passed = not failures
            first = not node.evaluations
            node.record_evaluation(self.revision, score, feedback, passed)
            self.extension("evaluation", node_id=name, state_ref=node.state_id,
                           purpose="solver" if first else "retest", revision=self.revision,
                           score=score, passed=passed, feedback=feedback,
                           valid=True, eligible=node.accepts_score(passed), elapsed_ms=elapsed_ms[name],
                           scorer_version=self.strategy.evaluation_version, oracle_sha256=None,
                           candidate=self.binding(node, "scored") if first else None)
            self.event("score", node_id=name, metrics={"score": score},
                       evaluation_version=f"{self.strategy.evaluation_version}:oracle-v{self.revision}")

    def score_round(self, pool, pending, parent, nodes):
        # Only new products need a terminal node event. Retests close their
        # scoring stage without creating another solver turn.
        fresh = {node.node_id for node in nodes if node.node_id in self.products}
        elapsed_ms = Counter()
        try:
            complete = self.complete_matrix(pool, pending, elapsed_ms)
            if complete:
                self.publish(elapsed_ms)
            stage = "completed" if complete else "stopped"
        except BaseException as exc:
            self.record_error(exc)
            stage = "cancelled" if self.context.cancelled else "failed"
            raise
        finally:
            for name, node in self.products.items():
                if stage == "stopped" and name not in fresh:
                    continue  # Budget check failed before starting any retest.
                self.extension("node_stage", node_id=name, state_ref=node.state_id, stage=stage)
                if name in fresh:
                    self.event("node", node_id=name, parents=[parent.node_id], role="solver", status=stage)
        return complete

    def search(self):
        index = 0
        parent = self.root
        if self.managed_parameters.get("fork_policy") == "pre_write":
            self.prepare_prefix()
        pool = ThreadPoolExecutor(max_workers=self.managed_parameters["max_concurrent"])
        try:
            for names in ROUNDS:
                self.check()
                # Even a test-only turn needs one execution per existing row.
                # Avoid another agent call if neither a row nor a column fits.
                minimum = min(len(self.products), len(self.scripts) - len(self.quarantined))
                if self.budget is not None and self.matrix_runs + max(1, minimum) > self.budget:
                    self.stop_reason = "matrix_budget"
                    break
                nodes = []
                for name in names:
                    index += 1
                    node = Candidate(name, depth=parent.depth + 1, dispatch_index=index)
                    nodes.append(node)
                    self.extension("dispatch", action="reserved", node_id=name, parent_id=parent.node_id,
                                   depth=node.depth, dispatch_index=index, budget=6)
                batch, pending = self.pipeline(pool, parent, nodes)
                if not self.products:
                    break
                if not self.score_round(pool, pending, parent, nodes):
                    self.stop_reason = "matrix_budget"
                    break
                if self.revision == 1 and (condition := self.first_round_stop(batch)):
                    self.stop_reason = condition
                    self.stop_details = dict(condition=condition, revision=1, saved_turns=3)
                    break
                parent = self.products[self.ranking.winner]
        except BaseException as exc:
            self.record_error(exc)
            raise
        finally:
            pool.shutdown(wait=True, cancel_futures=True)

    def finish_search(self):
        first_failure = next(iter(self.failures.items()), None)
        if self.ranking is None:
            return SearchOutcome([], None, "no_candidates", first_failure)
        winner = self.ranking.winner
        limitations = []
        if self.ranking.excluded:
            limitations.append(f"Excluded tests: {self.ranking.excluded}")
        failures = [test for test in self.ranking.columns if not self.cells[winner, test].verdict]
        if failures:
            limitations.append("Selected product failed checks: " + ", ".join(failures))
        if self.stop_reason == "matrix_budget":
            limitations.append("Matrix budget exhausted. Using the last complete ranking.")
        limitations.extend(f"Failed node {name}: {error}" for name, error in self.failures.items())
        return SearchOutcome([self.products[k] for k in self.ranking.scores], self.revision,
                             self.stop_reason, first_failure, {"matrix_runs": self.matrix_runs, **self.stop_details},
                             selected_id=winner, limitations=tuple(limitations))
