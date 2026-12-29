"""Collect a turn's independent assets and replay them on disposable branches."""
from __future__ import annotations

import re
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256

from xgovernor_algorithm_common.engine.branch_release import release_branch
from xgovernor_algorithm_common.engine.candidate import ExpansionFailed, candidate_rpc
from xgovernor_algorithm_common.engine.strategy import _read_oracle
from xgovernor_algorithm_common.engine.turn import turn_stop
from xgovernor_tasks import limits
from xgovernor_tasks.common import interface
from xgovernor_tasks.common.benchmark_util import VerificationError, completed_exit_code, completed_output
from xgovernor_tasks.common.patch_export import filter_workspace_patch
from xgovernor_tasks.common.paths import paths_for
from xgovernor_tasks.common.workspace_paths import ORACLE_DIRECTORY

from .matrix import Cell, Verdict


@dataclass(frozen=True)
class Assets:
    patch: str = ""
    script: bytes = b""
    state_id: str | None = None


@contextmanager
def workspace(run, state_id, key, *, inherit_history=False):
    run.check()
    timeout = run.operation_timeout_ms()
    with candidate_rpc("host.fork"):
        branch = run.host.fork(state_id, timeout_ms=timeout, inherit_history=inherit_history,
                               idempotency_key=f"{key}:fork")["branch_id"]
    with candidate_rpc("host.agent_turn", "host.diff", "host.file_write", "host.snapshot", "host.exec"), \
            release_branch(run.host, branch, timeout_ms=timeout, idempotency_key=f"{key}:release",
                           emit=run.emit, check=run.check, discard_on_busy=True):
        yield branch


def remove_checks(run, branch, key):
    """The reserved directory is excluded from host.diff but included in snapshots."""
    job = run.wait_job(run.host.exec(
        branch, ["rm", "-rf", "--", ORACLE_DIRECTORY],
        cwd=paths_for(run.strategy.task).repository, timeout_ms=limits.evaluation_ms(),
        idempotency_key=f"{key}:remove-checker"))
    if completed_exit_code(job) != 0:
        raise ExpansionFailed("failed to remove private checks")


def collect(run, node, *, tests_only=False, candidate_id=None):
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
        patch = filter_workspace_patch(diff, oracle=ORACLE_DIRECTORY + "/", reject_binary=True, prefiltered=True)
    except (RuntimeError, ValueError) as exc:
        run.extension("product_rejected", node_id=node.node_id, reason=str(exc))
        patch = ""
    state_id = None
    if candidate_id and patch:
        # A joint snapshot must be taken here, while the solver's session is
        # still available. The checker was already captured independently.
        key = f"{run.context.run_id}:{candidate_id}"
        try:
            with candidate_rpc("host.exec", "host.snapshot"):
                remove_checks(run, node.branch_id, key)
                state_id = run.host.snapshot(
                    node.branch_id, timeout_ms=run.operation_timeout_ms(), candidate_id=candidate_id,
                    idempotency_key=f"{key}:solution")["state_id"]
        except ExpansionFailed as exc:
            # Clean replay below can still supply a product without a session.
            run.extension("history_export_failed", node_id=candidate_id, reason=str(exc))
    return Assets(patch, script, state_id)


def replay(run, node, assets):
    """Validate every product against the clean root. Keep at most one snapshot."""
    patch = assets.patch
    key = f"{run.context.run_id}:{node.node_id}"
    paths = paths_for(run.strategy.task)
    base = run.strategy.search_root_state_id
    with workspace(run, base, f"{key}:replay") as branch:
        path = paths.repo_file(".xgovernor/solution.patch")
        run.host.file_write(branch, path, patch.encode(), timeout_ms=run.operation_timeout_ms(),
                            idempotency_key=f"{key}:write")
        command = ["env", "-u", "BASH_ENV", "bash", "--noprofile", "--norc", "-c",
                   "git apply --whitespace=nowarn -- .xgovernor/solution.patch && "
                   "rm -- .xgovernor/solution.patch && rmdir .xgovernor"]
        job = run.wait_job(run.host.exec(branch, command, cwd=paths.repository,
                                         timeout_ms=limits.evaluation_ms(), idempotency_key=f"{key}:apply"))
        if completed_exit_code(job) != 0:
            raise ExpansionFailed("patch replay failed: " + completed_output(job)[-500:])
        if run.host.diff(branch, base, timeout_ms=run.operation_timeout_ms()) != patch:
            raise ExpansionFailed("replayed product differs from filtered patch")
        if assets.state_id:
            return assets.state_id
        snapshot = run.host.snapshot(branch, timeout_ms=run.operation_timeout_ms(),
                                     candidate_id=node.node_id, idempotency_key=f"{key}:replayed")
    return snapshot["state_id"]


def parse_cell(output, exit_code):
    """Collect stable IDs before truncating human-readable feedback."""
    if exit_code == 124:
        return Cell.error(Verdict.TIMEOUT, output or "verification timed out", exit_code=exit_code)
    if exit_code in (126, 127):
        return Cell.error(Verdict.INFRA_ERROR, output or "command unavailable", exit_code=exit_code)
    if exit_code == 2:
        # The CrossSolve script contract reserves 2 for a broken harness.
        return Cell.error(Verdict.INVALID_TEST, "Test harness exited 2: " + output, exit_code=exit_code)
    if exit_code not in (0, 1):
        return Cell.error(Verdict.UNKNOWN, f"Abnormal exit {exit_code}: " + output, exit_code=exit_code)
    checks = {}
    for line in output.splitlines():
        line = line.strip()
        if not re.match(r"^(?:PASS|FAIL)\b", line):
            continue
        match = re.fullmatch(r"(PASS|FAIL)\s+([A-Za-z0-9_.-]+)(?:\s+.*)?", line)
        if not match or match[2] in checks:
            return Cell.error(Verdict.INVALID_TEST, "Invalid or duplicate check ID: " + line,
                              exit_code=exit_code)
        checks[match[2]] = match[1] == "PASS"
    if not checks:
        # A failed command without markers may have aborted in the product.
        status = Verdict.INVALID_TEST if exit_code == 0 else Verdict.UNKNOWN
        return Cell.error(status, "Missing checks: " + output, exit_code=exit_code)
    if exit_code != (0 if all(checks.values()) else 1):
        return Cell.error(Verdict.INVALID_TEST, "Inconsistent exit code: " + output, exit_code=exit_code)
    return Cell(checks, output[-1500:])


def evaluate(run, node, script, key):
    task = run.strategy.task
    with workspace(run, node.state_id, key) as branch:
        exit_code = output = None

        def wait(receipt):
            nonlocal exit_code, output
            job = run.wait_job(receipt)
            exit_code = completed_exit_code(job)
            output = completed_output(job)
            if turn_stop(job):
                raise ExpansionFailed("verification interrupted or truncated")
            return job

        try:
            result = interface.evaluate(task, run.host, branch, script, wait_job=wait)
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
            elif exit_code not in (0, 1, 2) or (exit_code == 1 and (
                    str(exc).endswith("malformed check on line 1") or str(exc).endswith("no named checks"))):
                status = Verdict.UNKNOWN
            else:
                status = Verdict.INVALID_TEST
            return Cell.error(status, detail, exit_code=exit_code)
        return parse_cell(result.evidence, exit_code)
