"""Candidate history and lifecycle of one private solver branch."""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from dataclasses import KW_ONLY, dataclass, field

from xgovernor_sdk.protocol import host_rpc_rejected
from .branch_release import RecoveredBranchBusy, release_branch


class ExpansionFailed(RuntimeError):
    """A failed evaluation path, excluded from candidates and future expansion."""
    evaluation_reported = False


class ExpansionStopped(RuntimeError):
    """A path that could not finish after an incomplete Agent turn."""
    evaluation_reported = False


@contextmanager
def candidate_rpc(*methods: str):
    """A rejected operation confined to a private candidate branch."""
    try:
        yield
    except Exception as exc:
        if isinstance(exc, RecoveredBranchBusy) or any(host_rpc_rejected(exc, method) for method in methods):
            raise ExpansionFailed(str(exc)) from exc
        raise


@dataclass(frozen=True)
class Expansion:
    score: float
    feedback: str
    output: str = ''
    query: str = ''
    state_id: str | None = None
    oracle_version: int | None = None
    passed: bool | None = None


@dataclass
class Candidate:
    node_id: str
    _: KW_ONLY
    depth: int = 0
    solution: str = ''
    feedback: str = ''
    reflection: str = ''
    pytest_output: str = ''
    query: str = ''
    state_id: str | None = None
    branch_id: str | None = None
    job_id: str | None = None
    oracle_version: int | None = None
    score: float | None = 0.0
    progress_sequence: int = 0
    dispatch_index: int = 0
    measurements: dict = field(default_factory=dict)
    failed: bool = False
    stop_reason: str | None = None
    stage: str = "preparing"
    evaluations: dict[int, tuple[float, str, bool | None]] = field(default_factory=dict)
    retest_failures: dict[int, str] = field(default_factory=dict)

    @property
    def is_leaf(self):
        return True

    def record_evaluation(self, version: int | None, score: float, feedback: str,
                          passed: bool | None) -> None:
        if version is not None:
            self.evaluations[version] = (score, feedback, passed)
        if self.oracle_version is not None and (version is None or version < self.oracle_version):
            return
        if version in self.retest_failures:
            return
        self.oracle_version, self.score = version, score
        self.feedback = self.pytest_output = feedback

    def valid_at(self, revision: int | None) -> bool:
        if self.score is None or self.oracle_version != revision:
            return False
        return revision is None or (revision in self.evaluations and revision not in self.retest_failures)

    def accepts_score(self, passed: bool | None) -> bool:
        return not self.failed and (not self.stop_reason or passed is True)

    def ensure_evaluation(self, revision, rescore, purpose, observe, *, lock=nullcontext()) -> bool:
        """Return True only for a newly completed measurement at this revision."""
        with lock:
            if (self.failed or not self.state_id
                    or revision in self.retest_failures or revision in self.evaluations
                    or (self.oracle_version is not None and self.oracle_version > revision)):
                return False
        try:
            result = rescore(self, revision)
        except (ExpansionFailed, ExpansionStopped) as exc:
            with lock:
                self.record_retest_failure(revision, exc, purpose, observe)
            if isinstance(exc, ExpansionStopped):
                raise
            return False
        if result is None:  # The publication was superseded before or during scoring.
            return False
        score, feedback, passed, actual = result
        with lock:
            self.record_evaluation(actual, score, feedback, passed)
            return self.valid_at(revision)

    def record_retest_failure(self, revision: int, error: ExpansionFailed | ExpansionStopped,
                              purpose: str, observe) -> None:
        if isinstance(error, ExpansionStopped) and not error.evaluation_reported:
            return
        lines = str(error).strip().splitlines()
        reason = lines[0] if lines else type(error).__name__
        self.retest_failures[revision] = reason
        if self.oracle_version is None or revision >= self.oracle_version:
            self.oracle_version, self.score = revision, None
            self.feedback = self.pytest_output = reason
        if error.evaluation_reported:
            return
        if observe:
            observe("evaluation_failed", node_id=self.node_id, revision=revision,
                    purpose=purpose, reason=reason, valid=False, eligible=False)


@contextmanager
def private_attempt(host, run_id, child, edge, *, timeout_ms, emit, check, clock,
                    observe, record_error, record_node_failure):
    """Publish local failures and latch fatal errors before releasing the branch."""
    try:
        if observe:
            observe("node_stage", stage="forking", depth=child.depth,
                    dispatch_index=child.dispatch_index, **edge)
        try:
            branch = host.fork(edge["state_ref"], timeout_ms=timeout_ms,
                               idempotency_key=f"{run_id}:{child.node_id}:fork")
        except Exception as exc:
            message = str(exc)
            failure = ExpansionFailed(message) if host_rpc_rejected(exc, "host.fork") else None
            if failure is not None:
                record_node_failure(child, failure)
            if observe:
                observe("node_stage", stage="fork_failed", error_class=type(exc).__name__,
                        reason=message, **edge)
            if failure is not None:
                raise failure from exc
            raise
        child.branch_id = branch['branch_id']
        with release_branch(
            host, child.branch_id, timeout_ms=timeout_ms,
            idempotency_key=f'{run_id}:{child.node_id}:release',
            emit=emit, check=check, clock=clock, discard_on_busy=True,
        ):
            try:
                yield
            except (ExpansionFailed, ExpansionStopped):
                raise
            except BaseException as exc:
                record_error(exc)
                raise
    except RecoveredBranchBusy as exc:
        failure = ExpansionFailed(str(exc))
        record_node_failure(child, failure)
        if observe:
            observe("node_stage", node_id=child.node_id, stage="failed",
                    failed_stage="releasing", reason=str(exc), error_class=type(exc).__name__)
        raise failure from exc
    except ExpansionFailed as exc:
        record_node_failure(child, exc)
        raise
    except ExpansionStopped:
        raise
    except BaseException as exc:
        record_error(exc)
        raise
