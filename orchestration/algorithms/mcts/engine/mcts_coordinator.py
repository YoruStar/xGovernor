"""Portable MCTS tree policy; execution is supplied by HostCapabilities."""
from __future__ import annotations
import math
import threading
import time
from collections import deque
from queue import SimpleQueue, Empty
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Callable
from xgovernor_sdk.host_api import Clock, HostCapabilities, RunContext, SystemClock
from .fork_policy import ForkContext, ForkDecision
from xgovernor_algorithm_common.engine.candidate import (
    Candidate, Expansion, ExpansionFailed, ExpansionStopped, candidate_rpc, private_attempt,
)
from xgovernor_algorithm_common.engine.strategy import rescore_revision
from xgovernor_algorithm_common.engine.submission_selector import candidate_eligible


@dataclass(frozen=True)
class SolverInput:
    """The immutable head and request to replay for a dynamic sibling."""
    state_id: str
    text: str
    profile: str | None
    parent_revision: int | None = None
    feedback_sha256: str | None = None


@dataclass
class Node(Candidate):
    parent: 'Node | None' = None
    children: list['Node'] = field(default_factory=list)
    value: float = 0.0
    visits: int = 0
    batch_id: int | None = None
    pending_children: int = 0
    solver_input: SolverInput | None = None
    solver_running: bool = False
    turn_id: int = 0
    fork_source: str | None = None
    search_round: int | None = None
    visible_text: str = ''

    @property
    def is_leaf(self):
        return not self.children

    def uct(self, c: float = 1.0) -> float:
        if self.visits == 0: return float('inf')
        if not self.parent or self.parent.visits <= 0: return self.value / self.visits
        return self.value / self.visits + c * math.sqrt(math.log(self.parent.visits) / self.visits)
    def update(self, reward: float) -> None:
        self.visits += 1; self.value += reward

def backprop(node: Node, reward: float) -> None:
    while node: node.update(reward); node = node.parent


def recompute_values(root: Node, revision: int) -> None:
    """Recompute ``value`` from current scores, keeping ``visits`` untouched."""
    def walk(node: Node) -> float:
        if node.failed:
            return 0.0
        total = 0.0
        if node is not root and candidate_eligible(node, revision):
            total = node.evaluations[revision][0]
        for child in node.children:
            total += walk(child)
        node.value = total
        return node.value
    walk(root)


def iter_tree(node: Node):
    yield node
    for child in node.children: yield from iter_tree(child)

def count_tree(root: Node) -> int: return sum(1 for _ in iter_tree(root))
def best_node(root: Node) -> Node:
    return max(iter_tree(root), key=lambda n: (n.value / n.visits if n.visits else float('-inf'), n.visits))


@dataclass
class _Job:
    parent: Node
    child: Node


class Coordinator:
    def __init__(self, root: Node, *, host: HostCapabilities, run_context: RunContext | None = None,
                 step: Callable[[Node, Node, HostCapabilities], Expansion | SolverInput], max_expansions: int,
                 branching: int = 1, clock: Clock | None = None, timeout_ms: int | None = None,
                 max_concurrent: int = 1, run: RunContext | None = None,
                 should_fork: ForkDecision | None = None, search_policy: str = "default",
                 scheduling_policy: str = "auto",
                 fork_policy: str = "fixed", challenge: bool = False,
                 challenge_mode: str = "any_pass", observe=None,
                 early_stop_revision: Callable[[], int | None] | None = None,
                 early_stop_patience: int = 3,
                 abort_requested: Callable[[], bool] | None = None, emit=None, check=None,
                 on_completed=None, on_discarded=None):
        run_context = run_context or run
        if run_context is None: raise ValueError("run_context is required")
        self.root, self.host, self.run_context, self.step = root, host, run_context, step
        self.max_expansions, self.branching = max_expansions, branching
        self.clock, self.timeout_ms = clock or SystemClock(), timeout_ms
        if max_concurrent <= 0:
            raise ValueError("max_concurrent must be positive")
        self.max_concurrent = max_concurrent
        self.dispatch_count = 0
        self.expansion_count = 0
        self.first_node_failure: tuple[str, ExpansionFailed] | None = None
        self._node_failure_lock = threading.Lock()
        self.first_error: BaseException | None = None
        self._error_lock = threading.Lock()
        self.observe = observe
        self.abort_requested = abort_requested
        self.emit = emit
        self.check = check
        self.on_completed = on_completed
        self.on_discarded = on_discarded
        self.discarded: dict[str, Node] = {}
        self.should_fork = should_fork
        self.search_policy = search_policy
        self.fork_policy = fork_policy
        self.challenge = challenge
        if scheduling_policy not in ("auto", "async", "batch"):
            raise ValueError(f"unknown scheduling_policy: {scheduling_policy}")
        incompatible = (
            "challenge" if challenge else
            "dynamic" if should_fork is not None else
            fork_policy if fork_policy != "fixed" else
            "max_concurrent=1" if max_concurrent == 1 else None
        )
        self.pipelined = scheduling_policy != "batch" and incompatible is None
        if scheduling_policy == "async" and incompatible and emit:
            emit("plugin.progress", {"summary": f"Async scheduling disabled: {incompatible}"})
        self.solver_stop = threading.Event()
        self._expanded: set[str] = set()
        self._last_wait = None
        self._poll_author = False
        self.challenge_mode = challenge_mode
        self.dynamic_fork_count = 0
        self._progress = SimpleQueue()
        self._child_indices: dict[str, int] = {}
        self._path_counts: dict[str, int] = {}
        self._epoch_lock = threading.Lock()
        self.values_dirty = threading.Event()
        self.latest_revision: int | None = None
        self.required_revision: int | None = None
        self._pending_epoch_revision: int | None = None
        self.epoch_in_progress = False
        self.rescore_fn: Callable[[Node, int], tuple[float, str, bool | None, int] | None] | None = None
        self.on_challenge: Callable[[int], tuple[bool, list[str]] | None] | None = None
        self._next_batch_counter = 0
        self._checked_batches: dict[int, int] = {}
        self._reviewed_batches: set[int] = set()
        self._review_revision: int | None = None
        self.challenge_stop_at: int | None = None
        self.early_stop_revision = early_stop_revision
        self.early_stop_patience = early_stop_patience
        self.early_stop_nodes: list[str] = []
        self.early_stop_at: int | None = None
        self._pre_write_done: set[str] = set()

    @property
    def _event_driven(self) -> bool:
        return self.should_fork is not None

    def run(self) -> Node:
        self.root.state_id = self.root.state_id or self.run_context.root_state_id
        if (self.max_concurrent > 1
                or self.should_fork is not None
                or self.fork_policy == "pre_write"
                or self.search_policy == "versioned"
                or self.challenge):
            return self._run_concurrent()
        return self._run_serial()

    def _full_score_group(self, revision: int) -> list[str]:
        """Find one full-score Solver parent and enough full-score direct children."""
        def full_score(node: Node) -> bool:
            return (bool(node.state_id) and candidate_eligible(node, revision)
                    and node.evaluations[revision][0] == 1.0)

        needed = self.early_stop_patience - 1
        for parent in iter_tree(self.root):
            if parent is self.root or len(parent.children) < needed or not full_score(parent):
                continue
            children = [child.node_id for child in parent.children if full_score(child)]
            if len(children) >= needed:
                return [parent.node_id, *children[:needed]]
        return []

    def _early_stop_ready(self, checked_revision=None) -> bool:
        if self.early_stop_revision and self.expansion_count:
            revision = self.early_stop_revision()
            self._poll_author = revision is None and self.root.visits >= self.early_stop_patience
            if self.challenge and revision != checked_revision:
                return False
            if revision is not None and self._pending_epoch_revision is None:
                group = self._full_score_group(revision)
                if group:
                    with self._epoch_lock:
                        if (self._pending_epoch_revision is not None
                                or (self.latest_revision is not None and self.latest_revision > revision)):
                            return False
                        self.early_stop_at = revision
                        self.early_stop_nodes = group
                        self.required_revision = revision
                        return True
        return False

    @property
    def challenge_satisfied(self) -> bool:
        return self.challenge_stop_at is not None and self.challenge_stop_at == self.latest_revision

    def resume_after_alignment(self, revision: int) -> bool:
        """Revalidate a provisional stop after all publications and reviews settle."""
        if self.challenge_satisfied or (self.early_stop_at is None and self.challenge_stop_at is None):
            return False
        self.challenge_stop_at = self.early_stop_at = None
        self.early_stop_nodes = []
        if self._early_stop_ready(revision):
            return False
        self.solver_stop.clear()
        # Cancelled reservations consumed budget but produced no descendants.
        self._expanded.intersection_update(n.node_id for n in iter_tree(self.root) if n.children)
        return self.expansion_count < self.max_expansions

    def check_solver_stop(self):
        if self.solver_stop.is_set():
            raise ExpansionStopped("early_stop")

    def _rank_parents(self):
        with self._epoch_lock:
            revision = self.latest_revision
            refresh = self.values_dirty.is_set()
            if refresh:
                self.values_dirty.clear()
        if refresh and revision is not None:
            recompute_values(self.root, revision)
        if self.pipelined:
            return revision, self._frontier()
        leaves = self._eligible_leaves(self.root)
        if self.observe:
            return revision, list(leaves)
        parent = next(leaves, None)
        return revision, [parent] if parent is not None else []

    def _ranking_current(self, revision):
        return (revision == self.latest_revision and self._pending_epoch_revision is None
                and not self.values_dirty.is_set())

    def _choose_parent(self):
        while True:
            self._drain_epoch_if_ready((), ())
            checked = self.check_challenges()
            if self.challenge_satisfied or self._early_stop_ready(checked):
                return None
            revision, candidates = self._rank_parents()
            if self.challenge and revision != checked:
                continue
            with self._epoch_lock:
                if not self._ranking_current(revision):
                    continue
                parent = candidates[0] if candidates else None
            self._report_choice(parent, candidates)
            return parent

    def _report_choice(self, parent, candidates):
        if parent is not None and self.observe:
            self.observe("parent_choice", node_id=parent.node_id, round=self.expansion_count + 1,
                         visits=parent.visits, uct=parent.uct() if parent.visits else None,
                         candidates=[{"node_id": n.node_id, "visits": n.visits,
                                      "uct": n.uct() if n.visits else None}
                                     for n in candidates])

    def _frontier(self):
        # Traverse through partially expanded ancestors. The DFS order preserves
        # path UCT; the stable depth sort then gives shallower leaves priority.
        def walk(node):
            if node.failed:
                return
            if node.node_id not in self._expanded and not node.pending_children and not node.children:
                if node is self.root or (node.state_id and candidate_eligible(node, self.required_revision)):
                    yield node
            for child in sorted(node.children, key=lambda n: (-n.uct(), n.node_id)):
                yield from walk(child)
        return sorted(walk(self.root), key=lambda n: n.depth)

    def _schedule_event(self, action, queue, futures, **details):
        if not self.observe or not self.pipelined:
            return
        # A busy Author can be polled repeatedly without changing the queue.
        state = (details.get("reason"), len(queue), len(futures), self.expansion_count)
        if action == "waiting" and self._last_wait == state:
            return
        self._last_wait = state if action == "waiting" else None
        self.observe("scheduler", action=action, running=len(futures), queued=len(queue),
                     free_slots=self.max_concurrent - len(futures),
                     remaining_expansions=self.max_expansions - self.expansion_count, **details)

    def _dispatch(self, job, action):
        child = job.child
        if action == "reserved":
            self.dispatch_count += 1
            child.dispatch_index = self.dispatch_count
        if self.observe:
            self.observe("dispatch", action=action, node_id=child.node_id, parent_id=job.parent.node_id,
                         depth=child.depth, dispatch_index=child.dispatch_index,
                         batch_id=child.batch_id, round=child.search_round)
        return job

    def _discard(self, job):
        job.parent.pending_children -= 1
        self._dispatch(job, "discarded")

    def _discard_queue(self, queue):
        while queue:
            self._discard(queue.popleft())

    def _fill_pipeline(self, pool, queue, futures):
        while not self._stop_requested():
            if any(future.done() for future in futures):
                # Commit results before spending another reservation.
                return
            # A pending epoch blocks dispatch, not already-running workers. The
            # reserved FIFO survives the barrier, including the last expansion.
            if self._pending_epoch_revision is not None:
                self._schedule_event("waiting", queue, futures, reason="epoch")
                if futures:
                    return
                self._drain_epoch_if_ready((), ())
                continue
            if not (queue or futures or self.expansion_count < self.max_expansions):
                return
            if self._early_stop_ready():
                self.solver_stop.set()
                self._schedule_event("early_stop", queue, futures, cancel_requested=len(futures),
                                     discarded=len(queue), revision=self.required_revision)
                self._discard_queue(queue)
                return
            if len(futures) >= self.max_concurrent:
                return
            if not queue:
                remaining = self.max_expansions - self.expansion_count
                if not remaining:
                    self._schedule_event("waiting", queue, futures, reason="budget")
                    return
                revision, candidates = self._rank_parents()
                protected = sum(job.child.depth < candidates[0].depth for job in futures.values()) if candidates else 0
                # Commit only the choice under the publication lock. Event output
                # and branch reservations may block and must stay outside it.
                with self._epoch_lock:
                    if not self._ranking_current(revision):
                        continue
                    parent = candidates[0] if candidates and remaining > protected else None
                if parent is None:
                    reason = "shallower_pending" if candidates else "no_candidate"
                    self._schedule_event("waiting", queue, futures, reason=reason)
                    return
                self._report_choice(parent, candidates)
                if not self._reserve(queue, parent):
                    return
                self._expanded.add(parent.node_id)
                self._schedule_event("reserved", queue, futures, node_id=parent.node_id,
                                     batch_id=queue[0].child.batch_id, round=self.expansion_count)
            # Serialize admission with note_revision. Do not wait on RPCs while
            # holding the epoch lock.
            with self._epoch_lock:
                if self._pending_epoch_revision is not None:
                    continue
                job = queue[0]
                if job.parent is not self.root and not candidate_eligible(job.parent, self.required_revision):
                    self._discard(queue.popleft())
                    continue
                self._dispatch(job, "submitted")
                future = pool.submit(self._execute_job, job)
                futures[future] = queue.popleft()
            self._schedule_event("dispatched", queue, futures, node_id=job.child.node_id,
                                 batch_id=job.child.batch_id, round=job.child.search_round)

    def _run_serial(self) -> Node:
        while self.expansion_count < self.max_expansions:
            if self._stop_requested(): break
            parent = self._choose_parent()
            if parent is None or not parent.state_id: break
            for i in range(self.branching):
                if self._stop_requested(): break
                self._drain_epoch_if_ready((), ())
                if parent is not self.root and not candidate_eligible(parent, self.required_revision):
                    break
                child = Node(f'{parent.node_id}/c{len(parent.children)}', parent=parent, depth=parent.depth + 1, turn_id=parent.turn_id + 1)
                child.search_round = self.expansion_count + 1
                job = self._dispatch(_Job(parent, child), "reserved")
                try:
                    self._dispatch(job, "submitted")
                    self._attach_completed(job, self._execute_job(job))
                except ExpansionStopped:
                    pass
                except ExpansionFailed:
                    parent.children.append(child)
                finally:
                    self._dispatch(job, "finished")
            self.expansion_count += 1
        return best_node(self.root)

    def _run_concurrent(self) -> Node:
        queue: deque[_Job] = deque()
        futures: dict[Future, _Job] = {}
        pool = ThreadPoolExecutor(
            max_workers=self.max_concurrent,
            thread_name_prefix="mcts-expand",
        )
        try:
            while True:
                if self._stop_requested():
                    self._discard_queue(queue)
                elif self.pipelined:
                    if not self.solver_stop.is_set():
                        self._fill_pipeline(pool, queue, futures)
                else:
                    # The final epoch runs after background revisions settle.
                    if queue or self.expansion_count < self.max_expansions:
                        self._drain_epoch_if_ready((), futures)
                    if self._pending_epoch_revision is None:
                        self._append_requested_sibling(queue, futures)
                        self._pump(pool, queue, futures)
                if not futures and not queue:
                    if not self.pipelined and self._reserve(queue):
                        continue
                    break
                if not futures:
                    continue

                # Recheck a settled Author even while every solver is busy.
                poll = self.pipelined and self._poll_author and not self.solver_stop.is_set()
                timeout = .02 if self._event_driven else .05 if poll else None
                wait(tuple(futures), timeout=timeout, return_when=FIRST_COMPLETED)
                for future in [f for f in futures if f.done()]:
                    job = futures.pop(future)
                    discarded = self.solver_stop.is_set()
                    if discarded and job.child.evaluations:
                        # Branch release can finish after early stop, even on a failed attempt.
                        self.discarded[job.child.node_id] = job.child
                    self._dispatch(job, "discarded" if discarded else "finished")
                    job.parent.pending_children -= 1
                    try:
                        result = future.result()
                    except ExpansionStopped:
                        continue
                    except ExpansionFailed:
                        if not discarded:
                            job.parent.children.append(job.child)
                        continue
                    except BaseException as exc:
                        self.record_error(exc)
                        continue
                    if discarded:
                        # The turn may have finished just before the stop, while
                        # the worker was still releasing its private branch.
                        if self.on_discarded:
                            self.on_discarded(job.parent, job.child)
                        continue
                    if self.first_error is not None:
                        continue
                    continuation = result if isinstance(result, SolverInput) else None
                    if continuation is None:
                        self._attach_completed(job, result)
                    if (not self._stop_requested() and self.fork_policy == "pre_write"
                            and job.parent.parent is None
                            and job.parent.node_id not in self._pre_write_done):
                        self._pre_write_done.add(job.parent.node_id)
                        to_add = max(0, self.branching - len(job.parent.children))
                        for _ in range(to_add):
                            sibling = self._new_child(job.parent)
                            sibling.fork_source = job.child.node_id
                            sibling.solver_input = continuation
                            sibling.search_round = job.child.search_round
                            sibling.batch_id = job.child.batch_id
                            queue.append(self._dispatch(_Job(job.parent, sibling), "reserved"))
                            job.parent.pending_children += 1
            if self.solver_stop.is_set():
                self._schedule_event("drained", queue, futures)
        except BaseException as exc:
            self.record_error(exc)
        finally:
            self._discard_queue(queue)
            pool.shutdown(wait=True, cancel_futures=True)
            for job in futures.values():
                self._discard(job)
        if self.first_error is not None:
            raise self.first_error
        return best_node(self.root)

    def _reserve(self, queue: deque[_Job], parent: Node | None = None) -> bool:
        if self._stop_requested():
            return False
        if self.expansion_count >= self.max_expansions:
            self.check_challenges()
            return False
        if parent is None:
            parent = self._choose_parent()
        if parent is None or not parent.state_id:
            return False
        # Dynamic mode replaces pre-expansion: start one path, then append on events.
        if self.fork_policy == "pre_write" and parent.parent is None:
            count = 1
        elif self.should_fork is not None:
            count = 1
        else:
            count = self.branching
        batch_id = self._next_batch_id()
        parent.pending_children += count
        self._path_counts[parent.node_id] = self._path_counts.get(parent.node_id, 0) + count
        for _ in range(count):
            child = self._new_child(parent)
            child.batch_id = batch_id
            child.search_round = self.expansion_count + 1
            queue.append(self._dispatch(_Job(parent, child), "reserved"))
        self.expansion_count += 1
        return True

    def on_progress(self, child: Node, event: dict) -> None:
        if self._event_driven:
            self._progress.put((child, event))

    def set_rescore_fn(self, fn) -> None:
        self.rescore_fn = fn

    def invalidate_revision(self, revision: int) -> None:
        # The repairing attempt remains in flight until publication or failure.
        # Hold the dispatch barrier from diagnosis, including the Author turn.
        with self._epoch_lock:
            if self.latest_revision is None or revision >= self.latest_revision:
                self._pending_epoch_revision = revision

    def note_revision(self, revision: int | None, *, repair=False) -> None:
        if revision is None:
            return
        with self._epoch_lock:
            if self.latest_revision is not None and revision <= self.latest_revision:
                return
            self.latest_revision = revision
            # A confirmed defect invalidates the basis of every prior rank,
            # including lazy rankings and any epoch already queued.
            if (self.search_policy == "versioned" or repair or self.epoch_in_progress
                    or self._pending_epoch_revision is not None):
                self._pending_epoch_revision = revision
            else:
                self.required_revision = None
                self.values_dirty.set()

    def consume_revision(self, revision: int | None, *, challenge_satisfied: bool = False) -> bool:
        """Commit an aligned revision and its stop decision atomically with publication."""
        if revision is None:
            return False
        with self._epoch_lock:
            if self.latest_revision is not None and revision < self.latest_revision:
                return False
            self.latest_revision = self.required_revision = revision
            if self._pending_epoch_revision is not None and self._pending_epoch_revision <= revision:
                self._pending_epoch_revision = None
            if challenge_satisfied:
                self.challenge_stop_at = revision
            return True

    def _drain_epoch_if_ready(self, queue, futures) -> None:
        if futures or queue:
            return
        while True:
            with self._epoch_lock:
                revision = self._pending_epoch_revision
                if revision is None:
                    return
                self._pending_epoch_revision = None
                self.epoch_in_progress = True
            try:
                self._rebuild_epoch(revision)
            finally:
                self.epoch_in_progress = False

    def _rebuild_epoch(self, revision: int) -> None:
        if self.rescore_fn is None:
            return
        self.required_revision = revision
        nodes = [node for node in iter_tree(self.root) if node is not self.root]
        if not nodes:
            return
        started = time.monotonic()
        scored = rescore_revision(nodes, revision, self.rescore_fn, "epoch_retest", self.observe,
                                  check=self.check, superseded=lambda: self._pending_epoch_revision is not None)
        if self._pending_epoch_revision is None:
            recompute_values(self.root, revision)
        if self.observe:
            self.observe(
                "epoch",
                revision=revision,
                node_count=scored,
                rescore_ms=round((time.monotonic() - started) * 1000, 1),
            )

    def _new_child(self, parent: Node) -> Node:
        index = self._child_indices.get(parent.node_id, len(parent.children))
        self._child_indices[parent.node_id] = index + 1
        return Node(f'{parent.node_id}/c{index}', parent=parent, depth=parent.depth + 1, turn_id=parent.turn_id + 1)

    def _append_requested_sibling(self, queue, futures) -> None:
        while True:
            try:
                source, event = self._progress.get_nowait()
            except Empty:
                return
            sequence = event.get("sequence")
            if sequence is not None:
                if sequence <= source.progress_sequence:
                    continue
                source.progress_sequence = sequence
            source.visible_text += "\n" + event.get("new_text", "")
            if not event.get("tools"):
                continue
            parent = source.parent
            if parent is None:
                continue
            limit = 4 if source.turn_id == 1 else 2
            if (self.should_fork is None or self._path_counts.get(parent.node_id, 0) >= limit
                    or self._stop_requested()):
                continue
            if not source.solver_running or source.solver_input is None:
                continue
            if not any(job.child is source and not future.done() for future, job in futures.items()):
                continue
            request = source.solver_input
            context = ForkContext(source.node_id, request.state_id, request.text, request.profile,
                                  event.get("context_tokens"), event, source.visible_text)
            decision = self.should_fork(context, source.turn_id)
            if not isinstance(decision, bool):
                raise TypeError("fork decision must return bool")
            if not decision:
                continue
            if not source.solver_running or self._stop_requested():
                continue
            child = self._new_child(parent)
            child.fork_source = source.node_id
            child.search_round = source.search_round
            child.solver_input = source.solver_input
            parent.pending_children += 1
            queue.append(self._dispatch(_Job(parent, child), "reserved"))
            self.dynamic_fork_count += 1
            self._path_counts[parent.node_id] += 1

    def _pump(
        self,
        pool: ThreadPoolExecutor,
        queue: deque[_Job],
        futures: dict[Future, _Job],
    ) -> None:
        while len(futures) < self.max_concurrent and queue and not self._stop_requested():
            with self._epoch_lock:
                if self._pending_epoch_revision is not None:
                    return
                job = queue.popleft()
                if job.parent is not self.root and not candidate_eligible(job.parent, self.required_revision):
                    self._discard(job)
                    continue
                self._dispatch(job, "submitted")
                futures[pool.submit(self._execute_job, job)] = job

    def _execute_job(self, job: _Job):
        parent, child = job.parent, job.child
        state_id = child.solver_input.state_id if child.solver_input else parent.state_id
        if self._stop_requested() or self.solver_stop.is_set():
            raise ExpansionStopped("search stopped before forking")
        edge = {"node_id": child.node_id, "parent_id": child.parent.node_id, "state_ref": state_id}
        if child.search_round is not None:
            edge["round"] = child.search_round
        if self.pipelined and child.batch_id is not None:
            edge["batch_id"] = child.batch_id
        if child.fork_source:
            edge["fork_source"] = child.fork_source
        with private_attempt(
            self.host, self.run_context.run_id, child, edge, timeout_ms=self.timeout_ms,
            emit=self.emit, check=self.check, clock=self.clock, observe=self.observe,
            record_error=self.record_error, record_node_failure=self.record_node_failure,
        ):
            self.check_solver_stop()
            exp = self.step(parent, child, self.host)
            if self.solver_stop.is_set():
                return job, exp, None
            if isinstance(exp, SolverInput):
                return exp
            snap = {'state_id': exp.state_id} if exp.state_id else self._snapshot_child(child)
        return job, exp, snap

    def _snapshot_child(self, child: Node):
        try:
            with candidate_rpc("host.snapshot"):
                return self.host.snapshot(
                    child.branch_id, timeout_ms=self.timeout_ms,
                    idempotency_key=f'{self.run_context.run_id}:{child.node_id}:snapshot',
                )
        except Exception as exc:
            if isinstance(exc, ExpansionFailed):
                self.record_node_failure(child, exc)
            if self.observe:
                self.observe("node_stage", node_id=child.node_id, stage="failed", failed_stage="snapshotting",
                             error_class=type(exc).__name__, reason=str(exc))
            raise

    def record_error(self, error: BaseException) -> None:
        with self._error_lock:
            if self.first_error is None:
                self.first_error = error

    def record_node_failure(self, child: Node, error: ExpansionFailed) -> None:
        with self._node_failure_lock:
            if child.failed:
                return
            child.failed, child.feedback = True, str(error)
            if self.first_node_failure is None:
                self.first_node_failure = child.node_id, error

    def _attach_completed(self, job: _Job, result) -> None:
        parent, child = job.parent, job.child
        _, exp, snap = result
        child.state_id = snap['state_id']
        child.solution, child.query = exp.output, exp.query
        child.record_evaluation(exp.oracle_version, exp.score, exp.feedback, exp.passed)
        parent.children.append(child)
        reward = exp.score if candidate_eligible(child, self.latest_revision) else 0.0
        backprop(child, reward)
        if self.on_completed:
            self.on_completed(parent, child, exp)

    def _next_batch_id(self) -> int:
        self._next_batch_counter += 1
        return self._next_batch_counter

    def batch_needs_review(self, batch_id: int, revision: int, full_score: bool) -> bool:
        """Cache only the revision actually measured under the publication lock."""
        self._checked_batches[batch_id] = revision
        if self._review_revision != revision:
            self._reviewed_batches.clear()
        return full_score and batch_id not in self._reviewed_batches

    def record_review(self, batch_id: int, revision: int) -> None:
        # Only direct Author revisions continue this chain. A repair or
        # independent publication must allow a new review of the same batch.
        self._reviewed_batches.add(batch_id)
        self._review_revision = revision

    def check_challenges(self) -> int | None:
        """Check completed batches at a quiet boundary before choosing or stopping."""
        if not self.challenge or self.on_challenge is None:
            return self.latest_revision
        batches: dict[int, int] = {}
        for node in iter_tree(self.root):
            if node.batch_id is not None and node.state_id and not node.failed:
                batches[node.batch_id] = batches.get(node.batch_id, 0) + 1
        self._reviewed_batches.clear()
        while True:
            revision = self.latest_revision
            for batch_id, count in sorted(batches.items()):
                if self._stop_requested():
                    return revision
                if count != self.branching or self._checked_batches.get(batch_id, -1) == revision:
                    continue
                self.on_challenge(batch_id)
                if self.latest_revision != revision:
                    break
            if self.latest_revision == revision:
                return revision

    def set_challenge_fn(self, fn: Callable[[int], tuple[bool, list[str]] | None]) -> None:
        self.on_challenge = fn

    def _stop_requested(self) -> bool:
        return self.first_error is not None or self.run_context.cancelled or self.challenge_satisfied or (
            self.abort_requested is not None and self.abort_requested()
        )

    def batch_nodes(self, batch_id: int):
        parent: Node | None = None
        children: list[Node] = []
        for node in iter_tree(self.root):
            if node.batch_id == batch_id:
                children.append(node)
                if parent is None:
                    parent = node.parent
        return parent, children

    def _eligible_leaves(self, node: Node):
        if node.failed or node.pending_children:
            return
        children = [child for child in node.children if not child.failed]
        if children:
            for child in sorted(children, key=lambda item: item.uct(), reverse=True):
                yield from self._eligible_leaves(child)
        elif node is self.root or candidate_eligible(node, self.required_revision):
            yield node

HostCoordinator = Coordinator
