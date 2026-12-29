"""Task preparation, initial Author publication and solver evaluation."""
from __future__ import annotations

from concurrent.futures import Future
from contextlib import contextmanager, suppress
import difflib
import hashlib
import time
import re
import tempfile
import threading
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, Callable, TYPE_CHECKING

from xgovernor_sdk.host_client import RenderedPrompt
from xgovernor_sdk.protocol import (
    ProtocolError, RunCancelled, file_not_found, file_read_failure, host_rpc_rejected,
)
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.benchmark_util import (
    VerificationError, harvest_triplet, operation_key, oracle_identity, versioned_testcases,
)
from xgovernor_tasks.common.patch_export import excluded_oracle, filter_workspace_patch
from xgovernor_tasks.common.paths import paths_for

from ..roles.task_prompts import prompts_for
from .branch_release import BranchReleaseFailed, original_error, release_branch
from .candidate import Candidate, Expansion, ExpansionFailed, ExpansionStopped, candidate_rpc
from .turn import job_field, turn_stop

if TYPE_CHECKING:
    from xgovernor_sdk.host_api import EnvironmentRestore
    from .executor import RunExecutor


# Only local checker diagnostics in events are excerpted. Host failures keep
# their original partial output, and scoring always sees the complete checks.
_CHECKER_DIAGNOSTIC_BYTES = 4096


class HostJobFailed(ExpansionFailed):
    """A terminal failed host job."""
    def __init__(self, job, *, job_id=None):
        self.job_id = job_id or job_field(job, "job_id")
        self.partial_output = job_field(job, "partial_output")
        self.failure = job_field(job, "failure") or {}
        code = self.failure.get("code", "failed")
        message = self.failure.get("message")
        if self.job_id:
            source = f"{code} (job {self.job_id})"
            message = f"{source}: {message}" if message else source
        super().__init__(message or code)


class InvalidChecker(ExpansionFailed):
    """A checker contract violation, never a product verdict."""


class InvalidScoringBasis(RuntimeError):
    """A confirmed checker defect prevents ranking any candidate."""


class AuthorRevisionFailed(RuntimeError):
    """A required Author revision could not be executed."""


class InitialAuthorFailed(ExpansionStopped):
    """Search stopped because the initial oracle could not be published."""


class AuthorWorkerFailed(ExpansionStopped):
    """Search stopped because the background Author worker failed."""


class SearchAborted(ExpansionStopped):
    """A sibling or the coordinator failed at the run level."""


class NoCandidates(RuntimeError):
    """Search finished without an eligible candidate."""


def _failure_output(error):
    output = getattr(error, "partial_output", None)
    return {"partial_output": output} if output is not None else {}


def _scoring_failure(error):
    cause = original_error(error)
    if isinstance(cause, VerificationError):
        kind = cause.kind
    elif isinstance(cause, (RunCancelled, ExpansionStopped)):
        kind = "interrupted"
    else:
        kind = "execution_error"
    fields = _failure_output(cause)
    if kind == "invalid_checker" and "partial_output" in fields:
        data = fields["partial_output"].encode("utf-8")
        if len(data) > _CHECKER_DIAGNOSTIC_BYTES:
            # Keep the end as well, where the checker reports stderr.
            half = (_CHECKER_DIAGNOSTIC_BYTES - len(b"\n...\n")) // 2
            excerpt = data[:half] + b"\n...\n" + data[-half:]
            fields["partial_output"] = excerpt.decode("utf-8", errors="ignore")
            fields["truncated"] = True
    if isinstance(cause, HostJobFailed) and cause.failure:
        if code := cause.failure.get("code"):
            fields["error_code"] = code
    return kind, dict(fields, reason=_first_failure_line(cause))


def _first_failure_line(error: BaseException) -> str:
    error = original_error(error)
    lines = str(error).strip().splitlines()
    return lines[0] if lines else type(error).__name__


def _turn_binding(executor, receipt, node_id, *, attempt=0, author_round=None):
    executor.extension("turn_binding", job_id=receipt["job_id"],
                       node_id=node_id, attempt=attempt,
                       **({"round": author_round} if author_round is not None else {}))


def _branch_message(executor, job, node_id, *, reason, query="", attempt=0, author_round=None):
    visible = job_field(job, "output", "") or ""
    tools = [tool["name"] for batch in job_field(job, "progress", [])
             for tool in batch.get("tools", []) if isinstance(tool.get("name"), str)]
    executor.extension("branch_message", node_id=node_id,
                       summary=visible, tools=tools, attempt=attempt,
                       **({"query": query} if query else {}),
                       **({"round": author_round} if author_round is not None else {}),
                       **({"stop_reason": reason} if reason else {}))


def _author_turn_stop(job, receipt):
    if job_field(job, "outcome") == "policy_rejected":
        raise ExpansionStopped(f"Author policy_rejected (job {receipt['job_id']})")
    return turn_stop(job)


def _read_oracle(executor, branch_id, path, *, job_id=None) -> bytes | None:
    """Only confirmed absence permits creating a missing oracle."""
    try:
        return executor.host.file_read(branch_id, path, timeout_ms=executor.operation_timeout_ms())
    except (OSError, ProtocolError) as exc:
        if isinstance(exc, (ConnectionError, TimeoutError)):
            raise
        if file_not_found(exc):
            return None
        if isinstance(exc, ProtocolError) and not host_rpc_rejected(exc, "host.file_read"):
            raise
        reason = file_read_failure(exc) if isinstance(exc, ProtocolError) else type(exc).__name__
        source = f" (job {job_id})" if job_id else ""
        raise ExpansionFailed(f"Could not read oracle{source}: {reason}") from exc


def digest(data):
    return hashlib.sha256(data).hexdigest() if isinstance(data, bytes) else None


def _extract_python_source(text: str) -> str | None:
    """Extract a Python file body from an Author response that chose prose
    instead of using the file-write tool.

    Prefer markdown fences; fall back to a raw source candidate. The detector is
    intentionally conservative because later byte-for-byte writes become the
    benchmark oracle.
    """
    if not text:
        return None
    fence = re.search(r"```(?:python|py)?[ \t]*\n(.*?)```", text, re.S)
    if fence:
        body = fence.group(1).strip("\n")
        if body:
            return body + "\n"

    marker = re.search(r"<<<VERIFY_PY_BEGIN>>>\s*\n(.*?)\n<<<VERIFY_PY_END>>>", text, re.S)
    if marker:
        body = marker.group(1).strip("\n")
        if body:
            return body + "\n"
    return None


def rescore_revision(nodes, revision, rescore, purpose, observe, *, check, superseded):
    """Complete one publication until a newer one takes over."""
    scored = 0
    for node in nodes:
        if superseded():
            break
        if check:
            check()
        scored += node.ensure_evaluation(revision, rescore, purpose, observe)
    return scored


@dataclass
class BenchmarkStrategy:
    """Task-specific expansion and scoring."""

    task: Any
    scorer: Callable[..., tuple[float, str]] | None = None
    oracle: Any = None
    evaluation_version: str = "benchmark-v1"
    solver_init_profile: str = "solver-init"
    solver_profile: str = "solver-step"
    author_round: int = 0
    _published_oracle: tuple[int, bytes, str | None] = (0, b"", None)
    author_branch_id: str | None = field(default=None, init=False)
    search_root_state_id: str | None = None
    inherit_scoring_history: bool = True
    _invalid_oracles: set[str] = field(default_factory=set, init=False, repr=False)
    _repairs: dict[int, Future] = field(default_factory=dict, init=False, repr=False)
    _basis_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _oracle_lock: threading.RLock = field(default_factory=threading.RLock, init=False, repr=False)
    oracle_ready: threading.Event = field(default_factory=threading.Event, init=False, repr=False)
    author_error: BaseException | None = field(default=None, init=False, repr=False)
    _initial_author: tuple[str, dict | None] | None = field(default=None, init=False, repr=False)
    _initial_author_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _initial_stopped: bool = field(default=False, init=False, repr=False)

    rescue_attempts: int | None = field(default=None, kw_only=True)
    initial_policy: Any = field(default=None, repr=False, kw_only=True)
    renderer: Any = field(default=None, repr=False, kw_only=True)
    _prompts: Any = field(init=False, repr=False)

    def __post_init__(self):
        self._prompts = self.renderer or prompts_for(self.task)

    def prepare(self, executor: "RunExecutor") -> None:
        """Materialize the task root and snapshot a clean search root (no oracle)."""
        self.search_root_state_id = task_ops.prepare(
            self.task, executor.host, executor.context.root_state_id, executor.context.run_id,
            remaining_ms=executor.operation_timeout_ms, wait_job=executor.wait_job,
        )

    @property
    def oracle_version(self) -> int:
        return self._published_oracle[0]

    @property
    def oracle_bytes(self) -> bytes:
        return self._published_oracle[1]

    @property
    def author_state_id(self) -> str | None:
        return self._published_oracle[2]

    def _author_init(self, executor: "RunExecutor") -> None:
        """Background entry point for the author oracle.

        Success and failure are both published through ``oracle_ready``; a
        failure is retained in ``author_error`` so the scoring path can fail
        fast instead of hanging.
        """
        try:
            with self._round(executor, (), initial=True) as number:
                self._author_init_once(executor, number)
        except BaseException as exc:
            self.author_error = exc
        finally:
            self.oracle_ready.set()

    def _author_init_once(self, executor: "RunExecutor", number: int) -> None:
        """Create the author oracle on an isolated fork of the clean search root."""
        host = executor.host
        branch = host.fork(self.search_root_state_id, timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{executor.context.run_id}:author:init:fork")
        branch_id = branch["branch_id"]
        with self._initial_author_lock:
            self._initial_author = (branch_id, None)
        with release_branch(
            host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{executor.context.run_id}:author:init:release",
            emit=executor.emit, check=executor.check,
            claim=lambda: self._take_initial_author() is not None,
        ):
            if self.initial_policy is not None:
                self.initial_policy(self, executor, host, branch_id, number)
            else:
                self._prepare_initial_oracle(executor, host, branch_id, number)
            # Transfer ownership only after v0 is published. A concurrent stop
            # may already have claimed the initial job for cancellation.
            with self._initial_author_lock:
                if self._initial_stopped:
                    return
                self._initial_author = None
                self.author_branch_id = branch_id
                if self.initial_policy is None:
                    self.start_author_worker(executor)

    def _check_baseline(self, executor, data, revision, number, attempt):
        if not getattr(self.task.spec, "verify_on_root", False) or self.scorer is not None:
            return
        state = self.search_root_state_id
        script = versioned_testcases(data, revision)
        checksum = digest(script)
        scope = operation_key(state, "baseline", number, attempt, checksum)
        fields = dict(node_id="author", round=number, attempt=attempt, revision=revision,
                      state_ref=state, oracle_sha256=checksum)
        try:
            result = self._score_candidate(executor, executor.host, state, scope, script, initial=revision == 0)
        except (ConnectionError, TimeoutError):
            raise
        except (ExpansionFailed, OSError, VerificationError, BranchReleaseFailed) as exc:
            kind, diagnostics = _scoring_failure(exc)
            executor.extension("node_stage", stage=kind, **diagnostics, **fields)
            if isinstance(exc, BranchReleaseFailed):
                raise
            failure = InvalidChecker if kind == "invalid_checker" else ExpansionFailed
            raise failure(diagnostics["reason"]) from exc
        checks = self.task.spec.evaluation_checks(result.evidence)
        passed = sum(check["result"] == "pass" for check in checks)
        executor.extension("node_stage", stage="baseline_checked", **fields,
                           passed_checks=passed, failed_checks=len(checks) - passed,
                           baseline_passed=result.passed)
        return result.passed

    def _take_repair(self) -> bool:
        if self.rescue_attempts is None:
            return True
        if self.rescue_attempts <= 0:
            return False
        self.rescue_attempts -= 1
        return True

    def _prepare_initial_oracle(self, executor, host, branch_id, number):
        script = task_ops.oracle_kind(self.task) == "script"

        def observe(stage, **fields):
            if script:
                executor.extension("node_stage", node_id="author", round=number,
                                   attempt=attempt, stage=stage, **fields)

        try:
            executor.check()
            oracle_rel_path = self.task.spec.oracle_rel_path
            paths = paths_for(self.task)
            repo_path = paths.repo_file(oracle_rel_path)
            prompt_path = f"{getattr(self.task, 'prompt_repo', paths.repository)}/{oracle_rel_path}"
            prompt = self._prompts.init_author()
            author_output = ""
            reviewed = False
            missing = False
            attempt = 0
            while True:
                if attempt:
                    executor.extension("retry", node_id="author", round=number, attempt=attempt, reason=problem)
                key = f"{executor.context.run_id}:author:init"
                if attempt:
                    key += f":rescue:{attempt}"
                with self._initial_author_lock:
                    if self._initial_stopped:
                        raise SearchAborted("Initial Author branch released")
                executor.check()
                receipt = host.agent_turn(
                    branch_id, prompt, timeout_ms=executor.operation_timeout_ms(),
                    idempotency_key=key, profile="author-init",
                )
                job = self._wait_initial_job(executor, receipt, author_round=number, attempt=attempt)
                reason = _author_turn_stop(job, receipt)
                _branch_message(executor, job, "author", reason=reason, attempt=attempt, author_round=number)
                if reason:
                    if not script or reason != "model_output_limit":
                        phase = "repair" if attempt else "initialization"
                        raise ExpansionStopped(f"Author {phase} stopped: {reason}")
                    observe("model_output_limit")
                if not script:
                    author_output = job_field(job, "output", "") or author_output
                executor.check()
                try:
                    data = _read_oracle(executor, branch_id, repo_path, job_id=receipt["job_id"])
                except ExpansionFailed:
                    observe("oracle_unavailable", reason="read_failed")
                    raise
                checksum = oracle_identity(data) if data is not None else None
                repeated = checksum in self._invalid_oracles or (data is None and missing)
                if repeated:
                    problem = "repeated invalid or missing verification script"
                elif data is None:
                    missing = True
                    observe("oracle_missing", exists=False)
                    problem = "does not exist"
                    action = "Create the file"
                elif task_ops.oracle_is_valid(self.task, data):
                    try:
                        already_passes = self._check_baseline(executor, data, 0, number, attempt)
                    except InvalidChecker as exc:
                        self._invalid_oracles.add(checksum)
                        problem = str(exc)
                        action = "Repair the output and exit status"
                    else:
                        if already_passes and not reviewed:
                            reviewed = True
                            problem = "baseline_passed"
                            prompt = (
                                "All checks passed on the clean original repository. Review coverage of "
                                "the acceptance requirements. Add independent checks for any gaps. "
                                "Keep the checker if it already covers the requirements."
                            )
                            attempt += 1
                            continue
                        observe("oracle_valid", exists=True, bytes=len(data))
                        break
                else:
                    observe("oracle_incomplete", exists=True, bytes=len(data))
                    self._invalid_oracles.add(checksum)
                    if data.strip():
                        language = "Bash" if script else "Python"
                        problem = f"is not valid {language}"
                        action = "Inspect and repair the existing script in place"
                    else:
                        problem = "is empty"
                        action = "Fill the empty file"
                if repeated or not self._take_repair():
                    generated = None if script else _extract_python_source(author_output)
                    if generated and task_ops.oracle_is_valid(self.task, generated.encode()):
                        data = generated.encode()
                        executor.emit("plugin.progress", {"summary": "Using Author-generated oracle from response text"})
                        break
                    executor.emit("plugin.progress", {"summary": "Author produced no valid oracle."})
                    stop = f" ({reason})" if reason else ""
                    failure = InvalidChecker if data and data.strip() else RuntimeError
                    raise failure(f"author did not create valid oracle: {repo_path} {problem}{stop}")
                check = "bash -n" if script else "python3 -m py_compile"
                if reason == "model_output_limit":
                    instruction = (
                        f"Your response hit the output limit. {action}. Use a file-writing tool only on this file. "
                        "Skip repeated analysis. Shorten the script to core executable PASS/FAIL checks. "
                        "Trim comments and redundant logic. Avoid a single large write. "
                        "Save a minimal runnable checker with real checks first, then add any remaining "
                        "required checks in small edits."
                    )
                else:
                    instruction = "Check the path and write or repair only this file using a file-writing tool."
                prompt = (
                    f"{prompt_path} {problem}. {instruction} "
                    f"Run `{check} {prompt_path}` if shell access is available. "
                    "Keep the original verification requirements. Do not return code only in chat."
                )
                if script:
                    prompt += " Do not fix the product. Finish once the checker reports meaningful PASS/FAIL results."
                attempt += 1
            with self._initial_author_lock:
                if self._initial_stopped:
                    raise SearchAborted("Initial Author stopped before publication")
            executor.check()
            try:
                self.publish_initial(executor, host, branch_id, data)
            except Exception:
                observe("oracle_publish_failed")
                raise
        except Exception as exc:
            note_failure = getattr(executor, "_note_initial_author_failure", None)
            if note_failure is not None:
                note_failure(exc)
            raise

    def publish_initial(self, executor, host, branch_id, data):
        if not task_ops.oracle_is_valid(self.task, data):
            raise ValueError("invalid initial oracle")
        run_id = executor.context.run_id
        self._publish(executor, host, branch_id, data, 0,
                      write_key=f"{run_id}:oracle:v0", snapshot_key=f"{run_id}:author:v0:snapshot")

    def _publish(self, executor, host, branch_id, data, revision, *, write_key, snapshot_key, repair=False):
        path = self.task.oracle_host_path
        repo_path = paths_for(self.task).repo_file(self.task.spec.oracle_rel_path)
        published = versioned_testcases(data, revision)
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as staging:
            staged = Path(staging) / path.name
            staged.write_bytes(published)
            written = host.file_write(branch_id, repo_path, published, timeout_ms=executor.operation_timeout_ms(),
                                      idempotency_key=write_key)
            if written != len(published):
                raise ExpansionFailed("Incomplete oracle publication")
            state = host.snapshot(branch_id, timeout_ms=executor.operation_timeout_ms(),
                                  idempotency_key=snapshot_key)["state_id"]
            executor.check()
            with self._basis_lock:
                # A late measurement can invalidate a draft during its root check.
                if oracle_identity(published) in self._invalid_oracles:
                    raise InvalidChecker("Cannot publish a known invalid verification script")
                staged.replace(path)
                if revision:
                    self.before_revision(revision, repair=repair)
                self._published_oracle = (revision, published, state)

    def invalidate_revision(self, revision):
        """Suspend scheduling based on a defective publication."""

    def before_revision(self, revision, *, repair):
        """Allow a scheduler to invalidate its ranking before publication."""

    def author_revision(self, findings):
        """Independent sampling uses the original Author role for repairs."""
        if self.renderer is not None:
            findings = RenderedPrompt(f"{self.renderer.role_prompt('author-init')}\n\n{findings}")
        return "author-init", findings

    @contextmanager
    def _revision_branch(self, executor: "RunExecutor", scope: str, repo_path: str):
        try:
            if self.author_branch_id is None:
                branch = executor.host.fork(self.author_state_id, timeout_ms=executor.operation_timeout_ms(),
                                            idempotency_key=f"{scope}:fork")
                self.author_branch_id = branch["branch_id"]
                # A snapshot can omit ignored files or retain an older tracked copy.
                if _read_oracle(executor, self.author_branch_id, repo_path) != self.oracle_bytes:
                    written = executor.host.file_write(
                        self.author_branch_id, repo_path, self.oracle_bytes,
                        timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{scope}:restore",
                    )
                    if written != len(self.oracle_bytes):
                        raise ExpansionFailed(f"Incomplete oracle restore: {repo_path}")
            yield self.author_branch_id
        except BaseException as exc:
            # Never let an invalid or interrupted revision leak into a later turn.
            self._release_author(executor, original=exc)
            raise

    def _revise_author(self, executor, findings, triggers, *, reason=None, repair=False, on_submitted=None):
        if self.initial_policy is not None or not findings.strip() or not self.author_state_id:
            return
        with self._oracle_lock, self._round(executor, triggers, reason=reason or findings) as number:
            version, original, state = self._published_oracle
            revision = version + 1
            host = executor.host
            scope = operation_key(state, "author-revision", [number, findings])
            repo_path = paths_for(self.task).repo_file(self.task.spec.oracle_rel_path)
            with self._revision_branch(executor, scope, repo_path) as branch_id:
                executor.check()
                profile, prompt = self.author_revision(findings)
                receipt = host.agent_turn(branch_id, prompt, timeout_ms=executor.operation_timeout_ms(),
                                          idempotency_key=f"{scope}:step", profile=profile)
                if on_submitted is not None:
                    on_submitted()
                _turn_binding(executor, receipt, "author", author_round=number)
                try:
                    job = executor.wait_job(receipt)
                except HostJobFailed as exc:
                    with suppress(Exception):
                        executor.extension("turn_failed", node_id="author", reason=str(exc), **_failure_output(exc))
                    raise
                stop = _author_turn_stop(job, receipt)
                _branch_message(executor, job, "author", reason=stop, author_round=number)
                if stop:
                    raise ExpansionStopped(f"Author revision stopped: {stop}")
                executor.check()
                updated = _read_oracle(executor, branch_id, repo_path, job_id=receipt["job_id"])
                if updated is None or not task_ops.oracle_is_valid(self.task, updated):
                    raise InvalidChecker(f"Author revision produced no valid oracle: {repo_path}")
                identity = oracle_identity(updated)
                if identity == oracle_identity(original):
                    return
                if identity in self._invalid_oracles:
                    raise InvalidChecker("Author repeated an invalid verification script")
                try:
                    self._check_baseline(executor, updated, revision, number, attempt=0)
                except InvalidChecker:
                    self._invalid_oracles.add(identity)
                    raise
                self._publish(executor, host, branch_id, updated, revision, repair=repair,
                              write_key=f"{scope}:oracle:v{revision}", snapshot_key=f"{scope}:snapshot")
                executor.emit("plugin.progress", {"summary": f"Author updated benchmark oracle to v{revision}"})
                executor.extension("oracle", node_id="author", revision=revision)

    def _confirm_defect(self, revision, content):
        """Invalidate the measured bytes before any blocking event or Author operation."""
        with self._basis_lock:
            if revision not in self._repairs:
                identity = oracle_identity(content)
                self._invalid_oracles.add(identity)
                # A later publication can restore the same bytes before the defect arrives.
                current, published, _ = self._published_oracle
                target = revision
                if current != revision and oracle_identity(published) == identity:
                    target = current
                if target not in self._repairs:
                    self.invalidate_revision(target)
                    self._repairs[target] = Future()
                self._repairs[revision] = self._repairs[target]
            return self._repairs[revision]

    def _repair_checker(self, executor, node, revision, content, error):
        result = self._confirm_defect(revision, content)
        with self._oracle_lock:
            if result.done():
                return result.result()
            try:
                executor.check()
                current = self.oracle_version
                if self._repairs.get(current) is result:
                    self._repair_current(executor, node, current, error)
            except BaseException as exc:
                result.set_exception(exc)
                raise
            result.set_result(self.oracle_version)

    def _repair_current(self, executor, node, revision, error):
        if self.initial_policy is not None:
            raise InvalidScoringBasis(f"Frozen checker v{revision} is invalid: {error}") from error
        if not self._take_repair():
            raise InvalidScoringBasis(f"Repair budget exhausted at checker v{revision}: {error}") from error
        findings = (f"Checker v{revision} violated the verification contract ({error}). "
                    f"Repair only {self.task.spec.oracle_rel_path}. Keep the original acceptance "
                    "requirements. The product verdict is unknown.")
        try:
            self._revise_author(executor, findings, [node.node_id], reason="Invalid checker", repair=True)
        except (InvalidChecker, ExpansionStopped) as exc:
            executor.check()
            raise InvalidScoringBasis(f"Cannot repair checker v{revision}: {exc}") from exc
        except ExpansionFailed as exc:
            # A required Author operation failed, not just this candidate.
            raise AuthorRevisionFailed(str(exc)) from exc
        if self.oracle_version == revision:
            raise InvalidScoringBasis(f"Unchanged invalid checker v{revision}: {error}") from error

    def _cancel_initial_job(self, executor, receipt, *, send_cancel=True):
        job_id = receipt["job_id"]
        host = executor.host

        def terminal():
            job = host.jobs.get(executor.context.run_id, job_id)
            return job_field(job, "status") in {"completed", "failed"}

        if send_cancel and "cancel_job" in executor.context.granted_capabilities and not terminal():
            try:
                host.cancel_job(
                    job_id, reason="run stopped before initial scoring",
                    timeout_ms=executor.operation_timeout_ms(),
                    idempotency_key=f"{executor.context.run_id}:author:init:cancel",
                )
            except ProtocolError as exc:
                if not host_rpc_rejected(exc, "host.cancel_job"):
                    raise
        # Even after a cancellation receipt or rejection, the job may still
        # own the branch. Wait for its terminal notification before release.
        while not terminal():
            time.sleep(.01)

    def _wait_initial_job(self, executor, receipt, *, author_round=None, attempt=0):
        # The initial Author owns its branch throughout. Baseline forks have
        # their own release scope and lend only their job receipt to the stop path.
        with self._initial_author_lock:
            stopped = self._initial_stopped
            if not stopped:
                branch_id, _ = self._initial_author
                self._initial_author = (branch_id, receipt)
        if stopped:
            self._cancel_initial_job(executor, receipt)
            raise SearchAborted("Initial Author stopped during job submission")
        try:
            if author_round is not None:
                _turn_binding(executor, receipt, "author", attempt=attempt, author_round=author_round)
            job = executor.wait_job(receipt)
        except RunCancelled:
            with self._initial_author_lock:
                # The stop thread may already own the receipt and Author branch.
                send_cancel = self._initial_author is not None
                if send_cancel:
                    self._initial_author = (branch_id, None)
            self._cancel_initial_job(executor, receipt, send_cancel=send_cancel)
            raise
        finally:
            with self._initial_author_lock:
                stopped = self._initial_stopped
                if not stopped:
                    self._initial_author = (branch_id, None)
        if stopped:
            raise SearchAborted("Initial Author stopped during job execution")
        return job

    def _take_initial_author(self, *, stopping=False):
        with self._initial_author_lock:
            if stopping:
                self._initial_stopped = True
            initial = self._initial_author
            if initial is None or (stopping and initial[1] is None):
                return None
            self._initial_author = None
            return initial

    def initialize(self, executor: "RunExecutor") -> None:
        """Prepare the clean search root, then create the author oracle."""
        self.prepare(executor)
        self._author_init(executor)
        if self.author_error is not None:
            raise self.author_error

    @contextmanager
    def _round(self, executor, triggers, *, initial=False, reason=""):
        number = self.author_round
        self.author_round += 1
        fields = {"node_id": "author", "round": number, "trigger_nodes": list(triggers)}
        base, previous, _ = self._published_oracle
        if not initial:
            fields["base_revision"] = base
        executor.extension("author_round", phase="started", **fields,
                           **({"reason": reason} if reason else {}))
        try:
            yield number
        except BaseException as exc:
            # Failure reporting can share the broken transport with branch release.
            with suppress(Exception):
                if initial:
                    executor.extension("author_round", phase="failed", reason=str(exc), **fields)
                else:
                    executor.extension("author_round", phase="failed", reason=_first_failure_line(exc),
                                       revision=self.oracle_version, **fields)
            raise
        else:
            revision, published, state = self._published_oracle
            if not initial and revision == base:
                executor.extension("author_round", phase="unchanged", revision=revision, **fields)
                return
            diff = "\n".join(difflib.unified_diff(
                previous.decode(errors="replace").splitlines(),
                published.decode(errors="replace").splitlines(),
                fromfile="/dev/null" if initial else f"v{base}", tofile=f"v{revision}", lineterm=""))
            executor.extension("author_round", phase="completed", revision=revision,
                               state_ref=state, revision_diff=diff, oracle_sha256=digest(published),
                               scorer_version=self.evaluation_version, **fields)

    def _release_author(self, executor: "RunExecutor", *, original: BaseException | None = None) -> None:
        branch_id = self.author_branch_id
        if branch_id is None:
            return
        self.author_branch_id = None
        with release_branch(
            executor.host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=operation_key(branch_id, "author:release"), original=original,
            emit=executor.emit, check=executor.check,
        ):
            pass

    def start_author_worker(self, executor):
        """Start optional background feedback processing after publication."""

    def stop_feedback(self):
        """Drain any feedback work before releasing the Author session."""

    def stop_author_worker(self, executor: "RunExecutor", *, keep_session: bool = False) -> None:
        # Take ownership before release so a concurrent Author exit cannot
        # dispatch a second release on the same branch.
        initial_author = self._take_initial_author(stopping=True)
        self.stop_feedback()
        if initial_author is not None:
            branch_id, receipt = initial_author
            with release_branch(
                executor.host, branch_id, timeout_ms=executor.operation_timeout_ms(),
                idempotency_key=f"{executor.context.run_id}:author:init:release",
                emit=executor.emit, check=executor.check,
            ):
                self._cancel_initial_job(executor, receipt)

        if not keep_session:
            with self._oracle_lock:
                self._release_author(executor)

    def solver_prompt(self, parent: Candidate, *, initial: bool) -> str:
        if initial:
            return self._prompts.init_solver()
        prior = {
            "feedback": str(parent.score),
            "pytest_output": parent.pytest_output or parent.feedback,
            "solution": parent.solution,
            "reflection": parent.reflection,
            "query": parent.query,
        }
        return self._prompts.step_solver(prior)

    def _fork_for_evaluation(
        self, executor: "RunExecutor", host: Any, state_id: str, key: str, *,
        environment_restore: EnvironmentRestore,
    ) -> dict[str, Any]:
        options = {} if self.inherit_scoring_history else {"inherit_history": False}
        return host.fork(
            state_id,
            timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=key,
            environment_restore=environment_restore,
            **options,
        )

    def _score_candidate(self, executor, host, state_id, scope, oracle, *, solver=None, initial=False):
        if solver is not None:
            executor.check_solver_stop()
        with candidate_rpc("host.fork"):
            branch_id = self._fork_for_evaluation(
                executor, host, state_id, f"{scope}-fork", environment_restore="baseline",
            )["branch_id"]
        with candidate_rpc("host.exec", "host.file_write"), release_branch(
            host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{scope}-release", emit=executor.emit, check=executor.check,
            discard_on_busy=True,
        ):
            wait_job = partial(self._wait_initial_job, executor) if initial else executor.wait_job
            if solver is not None:
                executor.check_solver_stop()
                wait_job = partial(wait_job, solver=solver)
            def timed_wait(receipt):
                started = time.monotonic_ns()
                try:
                    return wait_job(receipt)
                finally:
                    executor.extension("scoring_exec", state_ref=state_id, job_id=receipt["job_id"],
                                       elapsed_ms=(time.monotonic_ns() - started) // 1_000_000)

            return task_ops.evaluate(self.task, host, branch_id, oracle,
                                     wait_job=timed_wait, scorer=self.scorer)

    def measure(self, executor, host, node, state, scope, oracle, purpose, revision, *, solver=None, candidate=None):
        content = oracle if isinstance(oracle, bytes) else self.oracle_bytes
        key = dict(node_id=node.node_id, state_ref=state, purpose=purpose, revision=revision,
                   scorer_version=self.evaluation_version, oracle_sha256=digest(oracle))
        start = time.monotonic_ns()
        try:
            result = self._score_candidate(executor, host, state, scope, oracle, solver=solver)
            score, feedback = result[:2]
            if isinstance(score, bool) or not isinstance(score, (int, float)) or not 0 <= score <= 1:
                raise ValueError("benchmark scorer must return score in [0, 1]")
        except Exception as exc:
            kind, diagnostics = _scoring_failure(exc)
            repair = None
            if isinstance(exc, VerificationError) and kind == "invalid_checker":
                repair = self._confirm_defect(revision, content)
            try:
                executor.extension("evaluation_failed", **key, **diagnostics, error_kind=kind,
                                   valid=False, eligible=False,
                                   elapsed_ms=(time.monotonic_ns() - start) // 1_000_000)
            except BaseException as reporting_error:
                if repair is not None:
                    with self._oracle_lock:
                        if not repair.done():
                            repair.set_exception(reporting_error)
                raise
            if isinstance(exc, VerificationError):
                failure = InvalidChecker if kind == "invalid_checker" else ExpansionFailed
                error = failure(str(exc))
                error.evaluation_reported = True
                raise error from exc
            if isinstance(exc, (ExpansionFailed, ExpansionStopped)):
                exc.evaluation_reported = True
            raise
        checks = getattr(getattr(self.task, "spec", None), "evaluation_checks", None)
        node.measurements[revision] = key
        passed = getattr(result, "passed", None)
        executor.extension("evaluation", **key, score=float(score), feedback=str(feedback),
                           passed=passed, valid=True, eligible=node.accepts_score(passed),
                           elapsed_ms=(time.monotonic_ns() - start) // 1_000_000,
                           **({"candidate": {**candidate, "status": "scored"}} if candidate else {}),
                           **({"checks": checks(str(feedback))} if checks else {}))
        return result

    @contextmanager
    def scoring_oracle(self):
        """Capture the publication at scoring time. Only a mutable path needs a read lock."""
        if getattr(self.task.spec, "snapshot_scoring_oracle", False):
            revision, script, _ = self._published_oracle
            yield revision, script
        elif isinstance(self.oracle, (str, Path)):
            with self._oracle_lock:
                yield self.oracle_version, self.oracle
        else:
            yield self.oracle_version, self.oracle

    def _measure_revision(self, executor, host, node, state, scope, purpose, *, revision=None,
                          solver=None, candidate=None):
        """Measure exactly one publication. A superseded request returns no verdict."""
        try:
            with self.scoring_oracle() as (current, oracle):
                if revision is not None and current != revision:
                    return None
                with self._basis_lock:
                    repair = self._repairs.get(current)
                if repair is None:
                    content = oracle if isinstance(oracle, bytes) else self.oracle_bytes
                    result = self.measure(executor, host, node, state, scope, oracle, purpose, current,
                                          solver=solver, candidate=candidate)
                    return float(result[0]), str(result[1]), getattr(result, "passed", None), current
        except InvalidChecker as error:
            self._repair_checker(executor, node, current, content, error)
        else:
            # A mutable scoring path may share the Author lock. Wait outside it.
            repair.result()
        return None

    def rescore_node(self, executor, node: Candidate, revision: int, *, purpose="epoch_retest", solver=None):
        # A scheduler can receive a revision just before publication commits.
        if revision > self.oracle_version:
            with self._oracle_lock:
                if revision != self.oracle_version:
                    return None
        scope = f"{executor.context.run_id}:{node.node_id}:v{revision}:{purpose.replace('_', '-')}"
        return self._measure_revision(executor, executor.host, node, node.state_id, scope, purpose,
                                      revision=revision, solver=solver)

    def align_scores(self, executor, nodes, *, purpose="epoch_retest"):
        """Complete the latest publication, revisiting earlier nodes if it changes."""
        rescore = partial(self.rescore_node, executor, purpose=purpose)
        while True:
            revision = self.oracle_version
            rescore_revision(nodes, revision, rescore, purpose, executor.extension,
                             check=executor.check, superseded=lambda: revision != self.oracle_version)
            if revision == self.oracle_version:
                return revision

    def expand(self, executor, parent: Candidate, child: Candidate, host) -> Expansion:
        """Run an independent attempt from the prepared root."""
        prompt = self.solver_prompt(parent, initial=True)
        executor.extension("solver_input", node_id=child.node_id, parent_revision=None, feedback_sha256=None)
        receipt = self.start_solver(executor, child, host, prompt, self.solver_init_profile)
        job = executor.wait_job(receipt)
        return self.finish_solver(executor, child, host, job)

    def start_solver(self, executor, child, host, prompt, solver_profile, *, tool_policy=None):
        child.stage = "solving"
        executor.extension("node_stage", node_id=child.node_id, stage="solving")
        remaining = executor.operation_timeout_ms()
        with candidate_rpc("host.agent_turn"):
            receipt = host.agent_turn(
                child.branch_id, prompt, timeout_ms=remaining,
                idempotency_key=f"{executor.context.run_id}:{child.node_id}:solve",
                profile=solver_profile,
                **({"tool_policy": tool_policy} if tool_policy else {}),
            )
        child.job_id = receipt["job_id"]
        _turn_binding(executor, receipt, child.node_id)
        return receipt

    def finish_solver(self, executor, child, host, job, *, solver=None, feedback=None):
        child.stop_reason = turn_stop(job)
        harvested = {} if child.stop_reason else harvest_triplet(job)
        _branch_message(executor, job, child.node_id, reason=child.stop_reason, query=harvested.get("query", ""))
        executor.check()
        # Snapshot the product immediately after the solver turn.  Destructive
        # benchmark evaluation happens on a fork of this immutable snapshot.
        child.stage = "snapshotting"
        managed = getattr(executor, "managed_parameters", None) or {}
        binding = {"candidate_id": child.node_id} if managed.get("task", {}).get("mode") == "generic" else {}
        with candidate_rpc("host.snapshot"):
            solution_snapshot = host.snapshot(
                child.branch_id, timeout_ms=executor.operation_timeout_ms(),
                idempotency_key=f"{executor.context.run_id}:{child.node_id}:solution", **binding,
            )
        candidate = {**binding, "state_ref": solution_snapshot["state_id"]} if binding else None
        child.stage = "pending_score"
        executor.extension("node_stage", node_id=child.node_id, stage="pending_score",
                           state_ref=solution_snapshot["state_id"],
                           **({"candidate": {**candidate, "status": "pending"}} if candidate else {}))
        if child.stop_reason:
            with candidate_rpc("host.diff"):
                patch = host.diff(
                    child.branch_id, self.search_root_state_id, timeout_ms=executor.operation_timeout_ms(),
                )
            oracle = excluded_oracle(self.task.spec) or self.task.spec.oracle_rel_path
            if not filter_workspace_patch(patch, oracle=oracle, prefiltered=True):
                raise ExpansionFailed(f"Solver stopped with {child.stop_reason} without a product change")
        remaining = executor.operation_timeout_ms()
        if not self.oracle_ready.wait(timeout=None if remaining is None else remaining / 1000):
            raise TimeoutError("timed out waiting for author oracle")
        if self.author_error is not None:
            raise self.author_error
        child.stage = "scoring"
        executor.extension("node_stage", node_id=child.node_id, stage="scoring")
        scope = f"{executor.context.run_id}:{child.node_id}:score"
        while True:
            executor.check()
            evaluation = self._measure_revision(executor, host, child, solution_snapshot["state_id"],
                                                scope, "solver", solver=solver, candidate=candidate)
            if evaluation is not None:
                break
            scope = f"{executor.context.run_id}:{child.node_id}:v{self.oracle_version}:score"
        score, evidence, passed, current_version = evaluation
        executor.emit("plugin.progress", {"summary": f"Evaluated {child.node_id}: {score}"})
        # A measured snapshot can be ineligible even if the attempt never commits.
        child.record_evaluation(current_version, score, evidence, passed)
        if child.stop_reason and passed is not True:
            raise ExpansionFailed(f"Solver stopped with {child.stop_reason} and its deliverable did not pass evaluation")
        if not child.stop_reason and feedback is not None:
            child.stage = "author_revision"
            feedback(executor, harvested.get("query", ""), child.node_id)
        visible = job_field(job, "output", "") if not child.stop_reason else ""
        return Expansion(
            score, evidence, visible if getattr(executor, "managed_parameters", None) is not None else harvested.get("solution", ""),
            harvested.get("query", ""), state_id=solution_snapshot["state_id"],
            oracle_version=current_version, passed=passed,
        )
