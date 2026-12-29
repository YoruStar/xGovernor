"""Generic search reward: run the Author-generated verification entrypoint.

The generic checker is a language-neutral shell script in a reserved directory
of the branch repository. The Author decides which test framework or build/run
commands to invoke (pytest, npm test, mvn test, go test,
gcc + binary run, ...) and reports one ``PASS``/``FAIL`` line per check; the
script exits 0 only when every check passes.
"""

from __future__ import annotations

import base64
import re
from typing import Any, Callable

from xgovernor_tasks import limits
from xgovernor_tasks.common.benchmark_util import (
    Evaluation,
    VerificationError,
    completed_exit_code,
    completed_output,
    operation_key,
    push_testcases,
    wait_completed,
)
from xgovernor_tasks.common.mode import SCORERS, register
from xgovernor_tasks.common.paths import paths_for

_INVALID_SEPARATOR = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f\u2028\u2029]")

# Completed jobs concatenate stdout and stderr. The encoder drains every
# inherited stdout writer before the trailer. Neither base64 nor the start
# of stderr can complete a truncated stdout frame.
_RUN_CHECKER = r"""
printf '[stdout]' || exit 126
printf '[stderr]' >&2 || exit 126
bash --noprofile --norc -- "$1" | base64
status=("${PIPESTATUS[@]}")
(( status[1] == 0 )) || exit 126
printf '!' || exit 126
exit "${status[0]}"
"""


class NoChecks(VerificationError):
    """Empty output or a diagnostic before the first named check."""


def _named_checks(output: str) -> dict[str, dict]:
    results = {}
    for number, raw in enumerate(output.replace("\r\n", "\n").split("\n"), 1):
        if _INVALID_SEPARATOR.search(raw):
            raise VerificationError("invalid_checker", f"invalid separator on line {number}")
        line = raw.strip()
        if not line:
            continue
        fields = line.split(maxsplit=2)
        if not ((fields[0] == "PASS" and len(fields) == 2) or
                (fields[0] == "FAIL" and len(fields) == 3)):
            error = NoChecks if not results and fields[0] not in ("PASS", "FAIL") else VerificationError
            raise error("invalid_checker", f"malformed check on line {number}")
        if fields[1] in results:
            raise VerificationError("invalid_checker", f"duplicate check name on line {number}")
        results[fields[1]] = {"result": fields[0].lower(), "line": line}
    if not results:
        raise NoChecks("invalid_checker", "no named checks")
    return results


def checks(output: str) -> list[dict]:
    return list(_named_checks(output).values())


def verdict(output: str, exit_code: int | None, *,
            on_checks: Callable[[dict[str, bool]], None] | None = None) -> Evaluation:
    if exit_code is None or exit_code < 0 or exit_code >= 126:
        raise VerificationError("execution_error", f"exit={exit_code}")
    results = _named_checks(output)
    passes = sum(item["result"] == "pass" for item in results.values())
    fails = len(results) - passes
    if exit_code != int(bool(fails)):
        counts = f"exit={exit_code}, PASS={passes}, FAIL={fails}"
        raise VerificationError("invalid_checker", f"inconsistent check results ({counts})")
    if on_checks is not None:
        on_checks({name: item["result"] == "pass" for name, item in results.items()})
    return Evaluation(passes / len(results), output, not fails)


@register(SCORERS, "generic_test")
def generic_test(
    host: Any,
    branch_id: str,
    task: Any,
    oracle: Any = None,
    *,
    wait_job: Callable[[Any], Any],
    on_checks: Callable[[dict[str, bool]], None] | None = None,
) -> Evaluation:
    """Run the Author's verification script in the branch."""
    paths = paths_for(task)
    script = task.spec.oracle_rel_path
    push_testcases(host, branch_id, oracle, repo_path=paths.repo_file(script))
    receipt = host.exec(
        branch_id,
        ["env", "-u", "BASH_ENV", "bash", "--noprofile", "--norc", "-c", _RUN_CHECKER, "verify", script],
        cwd=paths.repository,
        timeout_ms=limits.evaluation_ms(),
        idempotency_key=operation_key(branch_id, "generic-test", script),
    )
    job = wait_completed(receipt, wait_job)
    output = completed_output(job)
    exit_code = completed_exit_code(job)
    encoded, boundary, stderr = output.partition("![stderr]")
    truncated = job.get("truncated") if isinstance(job, dict) else getattr(job, "truncated", False)
    if truncated or not encoded.startswith("[stdout]") or not boundary:
        raise VerificationError("execution_error", f"incomplete checker output (exit={exit_code})", partial_output=output)
    try:
        raw = base64.b64decode(encoded.removeprefix("[stdout]").replace("\n", ""), validate=True)
    except ValueError as exc:
        raise VerificationError("execution_error", f"invalid checker framing (exit={exit_code})",
                                partial_output=output) from exc
    stdout = raw.decode("utf-8", errors="replace")
    try:
        return verdict(stdout, exit_code, on_checks=on_checks)
    except VerificationError as exc:
        if stderr or exc.kind == "execution_error":
            exc.partial_output = "\n".join(
                f"{label}:\n{data}" for label, data in (("stdout", stdout), ("stderr", stderr)) if data
            )
        raise
