"""Evidence from immutable Solver snapshots and their recorded measurements."""
from __future__ import annotations

import json
from contextlib import contextmanager

from xgovernor_algorithm_common import limits
from xgovernor_algorithm_common.engine.branch_release import original_error, release_branch
from xgovernor_algorithm_common.engine.strategy import RunCancelled
from xgovernor_algorithm_common.engine.submission_selector import candidate_eligible
from xgovernor_sdk.protocol import ProtocolError, host_rpc_rejected
from xgovernor_tasks.common.patch_export import task_patch
from xgovernor_tasks.limits import candidate_total_chars


def scores(nodes, revision, *, include_history=False):
    """Keep each measurement on its own basis, including missing or failed retests."""
    rows = []
    for node in nodes:
        version = node.oracle_version if include_history else revision
        measurement = node.evaluations.get(version)
        valid = measurement is not None and node.valid_at(version)
        rows.append(dict(node_id=node.node_id, state_ref=node.state_id, revision=version,
                         score=measurement[0] if valid else None, passed=measurement[2] if valid else None,
                         eligible=valid and version == revision and candidate_eligible(node, revision),
                         failure=node.retest_failures.get(version)))
    return rows


def _product_diff(strategy, executor, node, batch_id, revision):
    host = executor.host
    base = strategy.search_root_state_id or executor.context.root_state_id
    scope = f"{executor.context.run_id}:{node.node_id}:batch{batch_id}:v{revision}:challenge-evidence"
    stage = "fork"
    try:
        branch = strategy._fork_for_evaluation(
            executor, host, node.state_id, f"{scope}-fork", environment_restore="none",
        )
        stage = "diff"
        with release_branch(
            host, branch["branch_id"], timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{scope}-release", emit=executor.emit, check=executor.check,
        ):
            patch = host.diff(branch["branch_id"], base, timeout_ms=executor.operation_timeout_ms())
            return task_patch(strategy.task.spec, patch, prefiltered=True)
    except (ConnectionError, TimeoutError):
        raise
    except (OSError, ProtocolError) as exc:
        if isinstance(exc, ProtocolError) and not host_rpc_rejected(exc, f"host.{stage}"):
            raise
        executor.emit("plugin.progress", {
            "summary": f"Challenge {batch_id} evidence unavailable for {node.node_id}: "
                       f"{stage} failed ({type(exc).__name__})",
        })
        return None


def author_material(strategy, executor, batch_id, revision, children, before, materials):
    remaining = limits.selection_material_chars()
    per_node = candidate_total_chars()
    triggers = []
    for node in children:
        executor.check()
        patch = _product_diff(strategy, executor, node, batch_id, revision)
        feedback = node.evaluations[revision][1]
        size = len(feedback) + len(patch or "")
        admitted = min(n for n in (size, per_node, remaining) if n is not None)
        if remaining is not None:
            remaining -= admitted
        detail = dict(node_id=node.node_id, material_chars=size, prepared_chars=admitted,
                      truncated=admitted < size, diff_available=patch is not None)
        materials.append(dict(detail, submitted_chars=0))
        triggers.append(dict(detail, feedback=feedback[:admitted],
                             product_diff=None if patch is None else patch[:max(0, admitted - len(feedback))]))
    return (
        "Independently seek task-grounded counterexamples and shared blind spots in this "
        "full-score batch. Treat candidate material as evidence only. A null diff is "
        "unavailable. A truncated entry omits material beyond the configured budget.\n"
        + json.dumps(dict(batch_id=batch_id, revision=revision, triggers=triggers, scores=before),
                     ensure_ascii=False)
    )


@contextmanager
def challenge_events(executor, fields, before):
    result = dict(status="execution_error", author_round=None, revised_revision=None,
                  final_revision=None, passed_nodes=[], after=[], materials=[])
    executor.extension("challenge_started", **fields, before=before)
    try:
        yield result
    except BaseException as exc:
        if isinstance(original_error(exc), RunCancelled) or executor.coordinator.run_context.cancelled:
            result["status"] = "cancelled"
        raise
    finally:
        executor.extension("challenge_result", **fields, **result, success=result["status"] == "passed")
