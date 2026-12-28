"""Summarize one sealed pair and optionally verify exported patches offline."""
import argparse
from collections import defaultdict
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

TERMINAL = {"completed", "failed", "interrupted", "cancelled"}
SHA = re.compile("[0-9a-f]{64}")
EXPORT_ERRORS = (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError)


def export(args, run_id, *selector):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "export.json"
        subprocess.run([args.xg_go, "--config", args.paired_dir / "config.json", "export",
                        run_id, *selector, "--output", path], check=True, stdin=subprocess.DEVNULL)
        return json.loads(path.read_bytes())


def aggregate(jobs):
    intervals = sorted(j["interval"] for j in jobs if "interval" in j)
    elapsed = wall = end = 0
    for start, stop in intervals:
        elapsed += stop - start
        wall += max(0, stop - max(start, end))
        end = max(stop, end)
    totals = dict(jobs=len(jobs), elapsed_ms=elapsed if intervals else None,
                  wall_ms=wall if intervals else None, timing_incomplete=len(intervals) != len(jobs),
                  total_tokens=sum(j["tokens"] for j in jobs), incomplete=any(j["partial"] for j in jobs))
    for key in ("input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens", "cost_microunits"):
        values = [j[key] for j in jobs if j.get(key) is not None]
        totals[key] = sum(values) if values else None
        if key in ("cached_tokens", "reasoning_tokens") and len(values) < len(jobs):
            totals[key] = None
    return totals


def costs(record):
    jobs = defaultdict(dict)
    begin = finish = None
    for event in record["events"]:
        p = event["payload"]
        if event["type"] == "lifecycle":
            if not begin and p["status"] not in TERMINAL:
                begin = event["timestamp"]
            if not finish and p["status"] in TERMINAL:
                finish = event["timestamp"]
        if p.get("namespace") == "agent" and p["name"] in ("job_started", "job_usage"):
            data = p["data"]
            jobs[data["job_id"]].setdefault(p["name"], (data, event["timestamp"]))

    def ms(stamp):
        return round(datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() * 1000)

    profiles, roles = defaultdict(list), defaultdict(list)
    for events in jobs.values():
        start, stamp = events.get("job_started", ({}, None))
        usage, stop = events.get("job_usage", ({}, None))
        profile = start.get("profile") or ("exec" if usage.get("kind") == "exec" else "unknown")
        role = {"submission-selector": "reviewer", "author-init": "author", "author-step": "author",
                "solver-init": "solver", "solver-step": "solver"}.get(profile, profile)
        lower = max(usage.get("observed_total_tokens") or 0,
                    (usage.get("input_tokens") or 0) + (usage.get("output_tokens") or 0))
        total = usage.get("total_tokens")
        partial = (usage.get("token_usage_incomplete") or usage.get("observed_total_tokens") is not None
                   or (total is None and profile != "exec") or lower > (total or 0))
        job = dict(usage, tokens=max(total or 0, lower), partial=partial)
        if stamp and stop:
            left = ms(stamp) if start.get("started_ms") is None else start["started_ms"]
            right = ms(stop)
            if right >= left:
                job["interval"] = left, right
        profiles[profile].append(job)
        roles[role].append(job)
    summary = {k: aggregate(v) for k, v in profiles.items()}
    usage = record["usage"]
    observed = sum(v["total_tokens"] for v in summary.values())
    wall_ms = ms(finish) - ms(begin) if begin and finish else None
    return dict(wall_ms=wall_ms if wall_ms is not None and wall_ms >= 0 else None,
                profiles=summary, roles={k: aggregate(v) for k, v in roles.items()},
                usage=usage, total_tokens=max(usage["tokens"], observed),
                incomplete=bool(usage.get("token_usage_incomplete") or observed != usage["tokens"]
                                or any(v["incomplete"] for v in summary.values())))


def catalog(record, name):
    nodes, depths, selected, paired = {}, {}, {}, {}
    for event in record["events"]:
        p = event["payload"]
        namespace, kind = p.get("namespace"), p.get("name")
        if namespace not in (name, "run-manager"):
            continue
        data = p["data"]
        node = data.get("node_id")
        if namespace == name:
            if kind == "paired":
                paired = data
            elif kind == "dispatch":
                depths[node] = data["depth"]
            elif kind == "node_stage" and data["stage"] == "pending_score":
                nodes.setdefault(node, dict(node_id=node, reason="missing_artifact"))
            elif kind == "evaluation" and node in nodes:
                nodes[node].setdefault("evaluation_sequences", []).append(event["sequence"])
        elif kind == "candidate_artifact":
            nodes[node] = dict(data)
        elif kind == "candidate_retention":
            nodes.setdefault(node, dict(node_id=node, reason="missing_artifact"))["retention"] = data["status"]
        elif kind == "selected_artifact":
            selected = data
    winner = (record.get("result") or {}).get("selected_candidate_id")
    groups = {}
    for node, row in nodes.items():
        row["depth"] = depths.get(node)
        row["is_final"] = node == winner
        row["complete"] = bool(row.get("complete") is True and (row.get("bytes") or 0) > 0
                               and row.get("base_state_id") and SHA.fullmatch(row.get("sha256") or ""))
        if row["complete"]:
            groups.setdefault((row["base_state_id"], row["sha256"]), []).append(row)
    products = []
    for (base, digest), rows in groups.items():
        first = min(rows, key=lambda r: r["pending_sequence"])
        products.append(dict(base_state_id=base, sha256=digest, first_node=first["node_id"],
                             first_depth=first["depth"], first_sequence=first["pending_sequence"],
                             shallowest_depth=min((r["depth"] for r in rows if r["depth"] is not None), default=None),
                             candidates=[r["node_id"] for r in rows], selected=any(r["is_final"] for r in rows)))
    count = sum(map(len, groups.values()))
    duplicates = count - len(groups)
    return dict(winner=winner, selected_artifact=selected, paired=paired, candidates=nodes,
                complete_candidates=count, unique_patches=len(groups), duplicate_patches=duplicates,
                duplicate_ratio=duplicates / count if count else None, products=products)


def error(reason):
    return dict(status="error", reason=reason)


def verify(args, run_id, node, final, digest, size, patch):
    if not patch or not isinstance(patch, str):
        return error("missing_patch")
    raw = patch.encode()
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != digest:
        return error("digest_mismatch")
    if re.search(r"^Binary files ", patch, re.MULTILINE):
        return error("binary_summary")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "candidate.patch"
        path.write_bytes(raw)
        request = dict(run_id=run_id, node_id=node, patch_path=str(path), patch_sha256=digest, is_final=final)
        try:
            result = subprocess.run(args.verify, input=json.dumps(request).encode(), stdout=subprocess.PIPE,
                                    check=True, timeout=args.verify_timeout)
            reply = json.loads(result.stdout)
            status, evidence = reply["status"], reply.get("evidence")
            if status in ("pass", "fail", "error") and (evidence is None or isinstance(evidence, str)):
                return dict(status=status, evidence=evidence)
        except subprocess.TimeoutExpired:
            return error("timeout")
        except (OSError, subprocess.CalledProcessError) as exc:
            return error(type(exc).__name__)
        except (ValueError, KeyError, TypeError):
            pass
        return error("invalid_reply")


def verify_candidate(args, run_id, row, winner):
    node, retention = row["node_id"], row.get("retention")
    if not row["complete"] or row.get("reason"):
        return error(row.get("reason") or "incomplete")
    if retention and retention != "retained":
        return error(retention)
    if retention and not winner:
        return error("no_winner")
    try:
        data = export(args, run_id, "--candidate" if retention else "--pending", node)
        if (data["run_id"] != run_id or data["node_id"] != node or data["selected"] is not False
                or data["status"] != ("scored" if retention else "unscored")
                or data["sha256"] != row["sha256"] or data["bytes"] != row["bytes"]):
            return error("candidate_mismatch")
        return verify(args, run_id, node, False, row["sha256"], row["bytes"], data["patch"])
    except EXPORT_ERRORS:
        return error("candidate_export")


def check_patches(args, record, arm):
    run_id, winner = arm["run_id"], arm["winner"]
    selected, view = arm["selected_artifact"], record.get("patch_view") or {}
    if not winner:
        final = error("no_winner")
    elif view.get("status") != "delivered":
        final = error(view.get("status", "missing_patch"))
    elif selected.get("node_id") != winner:
        final = error("selection_mismatch")
    else:
        final = verify(args, run_id, winner, True, selected.get("sha256"), view.get("bytes"), record.get("patch"))
    arm["final_verification"] = final
    arm["verification_incomplete"] = final["status"] == "error" or winner not in arm["candidates"]
    passed = []
    for node, row in arm["candidates"].items():
        if node == winner:
            same = (row["complete"] and selected.get("comparable") is True and view.get("bytes") == row["bytes"]
                    and selected.get("sha256") == row["sha256"] and selected.get("state_ref") == row.get("state_ref"))
            result = final if same else error("not_comparable")
        else:
            result = verify_candidate(args, run_id, row, winner)
        row["verification"] = result
        if result["status"] == "error":
            arm["verification_incomplete"] = True
        elif result["status"] == "pass":
            passed.append(row)
    arm["first_pass_depth"] = min(passed, key=lambda r: r["pending_sequence"])["depth"] if passed else None


def intersection(pair, records):
    identities, sets = [], []
    for name, arm in pair["arms"].items():
        if "products" not in arm or len({p["base_state_id"] for p in arm["products"]}) > 1:
            return None
        paired, request = arm["paired"], records[name].get("request") or {}
        if paired.get("pair_id") != pair["pair_id"] or not request.get("goal"):
            return None
        keys = ("input_sha256", "oracle_sha256")
        if any(not SHA.fullmatch(arm.get(k) or "") or paired.get(k) != arm[k] for k in keys):
            return None
        identities.append((request["goal"], request.get("content"), *(arm[k] for k in keys)))
        sets.append({p["sha256"] for p in arm["products"]})
    if identities[0] == identities[1]:
        common = sets[0] & sets[1]
        return dict(count=len(common), sha256=sorted(common), union_count=len(sets[0] | sets[1]))


def report(args):
    pair = json.loads((args.paired_dir / "pair.json").read_bytes())
    arms, records = pair["arms"], {}
    if set(arms) != {"bon", "mcts"}:
        raise ValueError("expected both assignments")
    for name, arm in arms.items():
        arm["verification_incomplete"] = True
        if not arm.get("run_id") and (arm.get("error") or pair.get("error")):
            continue
        if arm.get("status") not in TERMINAL and not arm.get("error"):
            raise ValueError("pair is not sealed")
        try:
            record = export(args, arm["run_id"])
            status = record["run"]["status"]
            if record["run"]["run_id"] != arm["run_id"]:
                raise ValueError("run mismatch")
            if any(event["run_id"] != arm["run_id"] for event in record["events"]):
                raise ValueError("event mismatch")
            if status not in TERMINAL or status != arm.get("status", status):
                raise RuntimeError("expected matching terminal status")
            arm.update(status=status, costs=costs(record), **catalog(record, name))
            records[name] = record
        except EXPORT_ERRORS as exc:
            if arm.get("status") not in TERMINAL:
                raise ValueError("cannot confirm terminal status") from exc
            arm["export_error"] = type(exc).__name__
    pair["intersection"] = intersection(pair, records)
    if args.verify:
        for name, record in records.items():
            check_patches(args, record, arms[name])
    pair.update(assignments=len(arms), verification_requested=bool(args.verify),
                verification_incomplete=any(a["verification_incomplete"] for a in arms.values()))
    return pair


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paired_dir", type=Path)
    parser.add_argument("--xg-go", default="xg-go")
    parser.add_argument("--verify", type=shlex.split)
    parser.add_argument("--verify-timeout", type=float, help="seconds per external verification (default: unlimited)")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    output = args.output or args.paired_dir / "report.json"
    pair = args.paired_dir / "pair.json"
    if not pair.exists():
        parser.error(f"missing {pair}")
    if output.exists() and output.samefile(pair):
        parser.error("cannot overwrite pair.json")
    if args.verify == [] or (args.verify_timeout is not None and
                             (not math.isfinite(args.verify_timeout) or args.verify_timeout <= 0)):
        parser.error("expected a command and a positive timeout")
    try:
        result = report(args)
    except (ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
