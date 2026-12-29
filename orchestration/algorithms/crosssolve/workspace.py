"""Collect independent assets and verify products restored from host snapshots."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from hashlib import sha256

from xgovernor_algorithm_common.engine.branch_release import release_branch
from xgovernor_algorithm_common.engine.candidate import ExpansionFailed, candidate_rpc
from xgovernor_algorithm_common.engine.strategy import HostJobFailed, _read_oracle, _scoring_failure
from xgovernor_algorithm_common.engine.turn import turn_stop
from xgovernor_tasks import limits
from xgovernor_tasks.common import interface
from xgovernor_tasks.common.benchmark_util import VerificationError, completed_exit_code, completed_output
from xgovernor_tasks.common.patch_export import filter_workspace_patch
from xgovernor_tasks.common.paths import paths_for
from xgovernor_tasks.common.workspace_paths import ORACLE_DIRECTORY
from xgovernor_tasks.generic.scorer import NoChecks

from .matrix import Cell, Verdict


@dataclass(frozen=True)
class Assets:
    patch: str = ""
    script: bytes = b""
    product_ref: str | None = None
    history_ref: str | None = None


@contextmanager
def workspace(run, state_id, key, *, inherit_history=False):
    run.check()
    timeout = run.operation_timeout_ms()
    with candidate_rpc("host.fork"):
        branch = run.host.fork(state_id, timeout_ms=timeout, inherit_history=inherit_history,
                               idempotency_key=f"{key}:fork")["branch_id"]
    # The outer scope isolates a recovered busy release. Classify rejected
    # branch operations in the inner scope before deciding to abort the search.
    with candidate_rpc(), release_branch(
        run.host, branch, timeout_ms=timeout, idempotency_key=f"{key}:release",
        emit=run.emit, check=run.check, on_failure=run.record_error, discard_on_busy=True,
    ):
        try:
            with candidate_rpc("host.agent_turn", "host.diff", "host.file_write", "host.snapshot", "host.exec"):
                run.check()
                yield branch
        except ExpansionFailed:
            raise
        except BaseException as exc:
            # Stop siblings even if releasing this branch blocks or fails.
            run.record_error(exc)
            raise


def remove_checks(run, node, key):
    """The reserved directory is excluded from host.diff but included in snapshots."""
    run.check()
    receipt = run.host.exec(
        node.branch_id, ["rm", "-rf", "--", ORACLE_DIRECTORY],
        cwd=paths_for(run.strategy.task).repository, timeout_ms=limits.evaluation_ms(),
        idempotency_key=f"{key}:remove-checker")
    job = run.wait_turn(receipt, node)
    if completed_exit_code(job) != 0:
        raise ExpansionFailed("failed to remove private checks")


def collect(run, node, *, tests_only=False, history_owner=None):
    task = run.strategy.task
    script = b""
    try:
        data = _read_oracle(run, node.branch_id, paths_for(task).repo_file(task.spec.oracle_rel_path))
        if data and b"\0" not in data and interface.oracle_is_valid(task, data):
            script = data
        elif data is not None:
            run.extension("test_rejected", node_id=node.node_id, reason="invalid Bash script",
                          status=Verdict.INVALID_TEST)
    except (ExpansionFailed, VerificationError) as exc:
        run.extension("test_rejected", node_id=node.node_id, reason=str(exc))

    if tests_only:
        return Assets(script=script)
    try:
        with candidate_rpc("host.diff"):
            diff = run.host.diff(node.branch_id, run.strategy.search_root_state_id,
                                 timeout_ms=run.operation_timeout_ms())
    except ExpansionFailed as exc:
        run.extension("product_rejected", node_id=node.node_id, reason=str(exc))
        return Assets(script=script)
    try:
        patch = filter_workspace_patch(diff, oracle=ORACLE_DIRECTORY + "/", reject_binary=True, prefiltered=True)
    except (RuntimeError, ValueError) as exc:
        run.extension("product_rejected", node_id=node.node_id, reason=str(exc))
        return Assets(script=script)
    if not patch or patch in run.patches.values():
        return Assets(patch, script)

    # Only the host knows the source Git object format. Capture the files before
    # releasing the solver, then restore them without its conversation for scoring.
    owner = history_owner or node.node_id
    key = f"{run.context.run_id}:{owner}"

    def capture(suffix):
        run.check()
        with candidate_rpc("host.snapshot"):
            return run.host.snapshot(
                node.branch_id, timeout_ms=run.operation_timeout_ms(),
                idempotency_key=f"{key}:{suffix}")["state_id"]

    try:
        with candidate_rpc("host.exec"):
            remove_checks(run, node, key)
        if history_owner:
            try:
                history = capture("history")
            except ExpansionFailed as exc:
                run.extension("history_export_failed", node_id=owner, reason=str(exc))
            else:
                return Assets(patch, script, product_ref=history, history_ref=history)
        source = capture("product")
    except ExpansionFailed as exc:
        node.failed, node.feedback = True, str(exc)
        run.extension("product_rejected", node_id=owner, reason=str(exc))
        return Assets(script=script)
    return Assets(patch, script, product_ref=source)


def bind_product(run, node, assets):
    """Verify the restored product against the clean root before binding it."""
    key = f"{run.context.run_id}:{node.node_id}"
    base = run.strategy.search_root_state_id
    with workspace(run, assets.product_ref, f"{key}:restore", inherit_history=False) as branch:
        if run.host.diff(branch, base, timeout_ms=run.operation_timeout_ms()) != assets.patch:
            raise ExpansionFailed("restored product differs from filtered patch")
        snapshot = run.host.snapshot(branch, timeout_ms=run.operation_timeout_ms(),
                                     candidate_id=node.node_id, idempotency_key=f"{key}:solution")
    return snapshot["state_id"]


def evaluate(run, node, script, key, test, attempt):
    task = run.strategy.task
    with workspace(run, node.state_id, key) as branch:
        exit_code = output = None

        def wait(receipt):
            nonlocal exit_code, output
            try:
                job = run.wait_job(receipt)
            except HostJobFailed as exc:
                kind, diagnostics = _scoring_failure(exc)
                run.extension("evaluation_failed", node_id=node.node_id, job_id=exc.job_id,
                              test_id=test, attempt=attempt, revision=run.revision + 1,
                              purpose="matrix_cell", valid=False, eligible=False, error_kind=kind, **diagnostics)
                raise
            exit_code = completed_exit_code(job)
            output = completed_output(job)
            if turn_stop(job):
                raise ExpansionFailed("verification interrupted or truncated")
            return job

        try:
            checks = {}
            scorer = partial(task.spec.scorer_fn(), on_checks=checks.update)
            result = interface.evaluate(task, run.host, branch, script, wait_job=wait, scorer=scorer)
        except VerificationError as exc:
            # The generic checker validates framing, exit code and stdout. Keep
            # distinct diagnostics separate even when it only reports a line number.
            detail = str(exc)
            if output:
                detail += " output_sha256=" + sha256(output.encode()).hexdigest()
            if exc.partial_output:
                detail += "\n" + exc.partial_output
            if exit_code == 124:
                status = Verdict.TIMEOUT
            elif exc.kind == "execution_error":
                status = Verdict.INFRA_ERROR
            elif exit_code not in (0, 1, 2) or (exit_code == 1 and isinstance(exc, NoChecks)):
                status = Verdict.UNKNOWN
            else:
                status = Verdict.INVALID_TEST
            return Cell.error(status, detail, exit_code=exit_code)
        return Cell(checks, result.evidence[-1500:])
