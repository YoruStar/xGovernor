"""Exercise the paired report with portable records and independent subprocesses."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

import report


def event(namespace, name, ms=0, **data):
    return dict(type="extension", timestamp=f"1970-01-01T00:00:00.{ms:03}Z",
                payload=dict(namespace=namespace, name=name, data=data))


def make_record(name):
    return dict(run=dict(run_id=name, status="completed"), usage=dict(tokens=0),
                request=dict(goal="fix"), result=dict(selected_candidate_id="win"),
                patch_view=dict(status="delivered", bytes=3), patch="win",
                events=[event(name, "paired", pair_id="pair", input_sha256="a"*64, oracle_sha256="b"*64)])


def candidate(record, node, depth, seq, patch="win", retention=None, reason=None):
    name = record["run"]["run_id"]
    digest = hashlib.sha256(patch.encode()).hexdigest() if patch else None
    identity = dict(node_id=node, state_ref=node, sha256=digest, base_state_id=name+"-clean")
    events = record["events"]
    events.append(event(name, "dispatch", node_id=node, depth=depth))
    events.append(event("run-manager", "candidate_artifact", **identity, pending_sequence=seq,
                        complete=bool(patch), bytes=len(patch.encode()), reason=reason))
    if retention:
        events.append(event(name, "evaluation", node_id=node, passed=True))
        events.append(event("run-manager", "candidate_retention", node_id=node, status=retention))
    if node == "win":
        events.append(event("run-manager", "selected_artifact", **identity, comparable=True))
    return dict(run_id=name, node_id=node, status="scored" if retention else "unscored",
                selected=False, bytes=len(patch.encode()), sha256=digest, patch=patch)


class Costs(unittest.TestCase):
    def test_costs(self):
        events = [dict(type="lifecycle", timestamp="1970-01-01T00:00:00Z", payload=dict(status="accepted"))]
        for job, profile, start, stop in [(1, "solver-init", 10, 40), (2, "solver-step", 20, 60),
                                          (3, "submission-selector", 60, 70), (4, "submission-selector", 80, 90),
                                          (5, "author-init", 1, 9)]:
            events.extend([event("agent", "job_started", job_id=job, profile=profile, started_ms=start),
                           event("agent", "job_usage", stop, job_id=job, input_tokens=2, output_tokens=3,
                                 total_tokens=9, cost_microunits=7, status="completed")] * 2)
        events.extend([event("agent", "job_started", 90, job_id=6, profile="solver-step", started_ms=None),
                       event("agent", "job_usage", 95, job_id=6, observed_total_tokens=7, cached_tokens=2,
                             token_usage_incomplete=True, status="failed"),
                       dict(type="lifecycle", timestamp="1970-01-01T00:00:01Z", payload=dict(status="failed"))])
        costs = report.costs(dict(events=events, usage=dict(tokens=52)))
        solver = costs["roles"]["solver"]
        self.assertEqual((solver["elapsed_ms"], solver["wall_ms"], costs["wall_ms"]), (75, 55, 1000))
        self.assertTrue(costs["incomplete"] and solver["incomplete"])
        self.assertEqual((solver["total_tokens"], costs["total_tokens"]), (25, 52))
        self.assertIsNone(solver["reasoning_tokens"])
        self.assertIsNone(solver["cached_tokens"])
        self.assertEqual(costs["roles"]["reviewer"]["cost_microunits"], 14)
        self.assertEqual(costs["profiles"]["author-init"]["total_tokens"], 9)

    def test_reversed_lifecycle_timestamps(self):
        events = [dict(type="lifecycle", timestamp="1970-01-01T00:00:01Z", payload=dict(status="accepted")),
                  dict(type="lifecycle", timestamp="1970-01-01T00:00:00Z", payload=dict(status="failed"))]
        self.assertIsNone(report.costs(dict(events=events, usage=dict(tokens=0)))["wall_ms"])


class Report(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.data = {name: make_record(name) for name in ("bon", "mcts")}
        for record in self.data.values():
            candidate(record, "win", 2, 7, retention="retained")
        self.arms = {n: dict(run_id=n, status="completed", input_sha256="a"*64, oracle_sha256="b"*64)
                     for n in self.data}
        cli = self.root / "xg-go"
        cli.write_text(f"""#!{sys.executable}
import json, sys
from pathlib import Path
_, config, path, command, run, *flags, output, dest = sys.argv
assert (config, command, output) == ("--config", "export", "--output")
key = " ".join([run, *flags])
data = json.loads(Path(path).read_text())
if key not in data:
    sys.exit(1)
with open(dest, "x") as stream:
    json.dump(data[key], stream)
""")
        cli.chmod(0o700)
        self.args = [str(self.root), "--xg-go", str(cli)]
        self.verifier = self.root / "verify.py"
        self.verifier.write_text("""import hashlib, json, sys
from pathlib import Path
data = json.load(sys.stdin)
patch = Path(data["patch_path"]).read_bytes()
assert hashlib.sha256(patch).hexdigest() == data["patch_sha256"]
assert data["is_final"] == (data["node_id"] == "win")
print(json.dumps(dict(status="fail" if patch == b"bad" else "pass",
                      evidence=data["run_id"] + "/" + data["node_id"])))
""")

    def generate(self, verify=True, *extra):
        for name in self.arms:
            for seq, e in enumerate(self.data[name]["events"]):
                e.update(run_id=name, sequence=seq)
        (self.root / "config.json").write_text(json.dumps(self.data))
        pair = self.root / "pair.json"
        original = json.dumps(dict(arms=self.arms, pair_id="pair", comparable=False))
        pair.write_text(original)
        command = ["--verify", f"{sys.executable} {self.verifier}"] if verify else []
        report.main([*self.args, *command, *extra])
        self.assertEqual(pair.read_text(), original)
        return json.loads((self.root / "report.json").read_text())

    def test_group_by_local_base_and_compare_verified_inputs(self):
        record = self.data["mcts"]
        candidate(record, "deep", 3, 1)
        candidate(record, "shallow", 1, 9)
        candidate(record, "peer", 1, 10)
        result = self.generate(False)
        arm = result["arms"]["mcts"]
        self.assertEqual((arm["complete_candidates"], arm["unique_patches"], arm["duplicate_patches"],
                          arm["duplicate_ratio"]), (4, 1, 3, .75))
        product, = arm["products"]
        self.assertEqual((product["first_node"], product["first_depth"], product["shallowest_depth"]),
                         ("deep", 3, 1))
        self.assertTrue(product["selected"])
        self.assertCountEqual(product["candidates"], ["deep", "shallow", "peer", "win"])
        self.assertEqual(result["intersection"]["count"], 1)
        self.assertTrue(result["verification_incomplete"])
        record["events"][-1]["payload"]["data"]["base_state_id"] = "other"
        isolated = self.generate(False)
        self.assertEqual(isolated["arms"]["mcts"]["unique_patches"], 2)
        self.assertIsNone(isolated["intersection"])
        record["events"].pop()
        self.arms["bon"]["input_sha256"] = "c"*64
        self.data["bon"]["events"][0]["payload"]["data"]["input_sha256"] = "c"*64
        self.assertIsNone(self.generate(False)["intersection"])

    def test_routes_and_independent_verdicts(self):
        record = self.data["bon"]
        self.data["bon --candidate lost"] = candidate(record, "lost", 1, 1, "bad", "retained")
        self.data["bon --pending new"] = candidate(record, "new", 3, 3, "新")
        result = self.generate()
        self.assertFalse(result["verification_incomplete"])
        arm = result["arms"]["bon"]
        self.assertEqual(arm["first_pass_depth"], 3)
        self.assertEqual(arm["final_verification"]["evidence"], "bon/win")
        self.assertEqual(arm["candidates"]["lost"]["verification"]["status"], "fail")
        self.assertEqual(arm["candidates"]["new"]["verification"]["evidence"], "bon/new")

    def test_missing_and_corrupt_patches(self):
        record = self.data["bon"]
        for reason in ("empty", "binary_summary"):
            candidate(record, reason, 1, 1, "", reason=reason)
        candidate(record, "big", 1, 2, reason="size_limit")
        candidate(record, "full", 1, 3, retention="capacity")
        candidate(record, "missing", 1, 4)
        self.data["bon --pending broken"] = candidate(record, "broken", 1, 5) | dict(patch="bad")
        record["patch"] = "bad"
        arm = self.generate()["arms"]["bon"]
        self.assertTrue(arm["verification_incomplete"])
        self.assertEqual(arm["complete_candidates"], 5)
        self.assertIsNone(arm["first_pass_depth"])
        self.assertEqual({k: v["verification"]["reason"] for k, v in arm["candidates"].items()},
                         dict(win="digest_mismatch", empty="empty", binary_summary="binary_summary",
                              big="size_limit", full="capacity", missing="candidate_export", broken="digest_mismatch"))

    def test_no_winner_keeps_pending_and_denominator(self):
        record = self.data["bon"]
        self.arms["bon"]["status"] = record["run"]["status"] = "failed"
        record.update(result=None, patch=None)
        self.data["bon --pending new"] = candidate(record, "new", 1, 9)
        result = self.generate()
        self.assertEqual(result["assignments"], 2)
        self.assertTrue(result["verification_incomplete"])
        rows = result["arms"]["bon"]["candidates"]
        self.assertEqual(rows["win"]["verification"]["reason"], "no_winner")
        self.assertEqual(rows["new"]["verification"]["status"], "pass")

    def test_different_delivery_does_not_certify_the_candidate(self):
        record = self.data["bon"]
        record["patch"] = "new"
        selected = record["events"][-1]["payload"]["data"]
        selected.update(comparable=False, sha256=hashlib.sha256(b"new").hexdigest())
        arm = self.generate()["arms"]["bon"]
        self.assertEqual(arm["final_verification"]["status"], "pass")
        self.assertTrue(arm["verification_incomplete"])
        self.assertIsNone(arm["first_pass_depth"])

    def test_unavailable_run_keeps_other_arm(self):
        self.arms["bon"]["run_id"] = "unavailable"
        result = self.generate()
        self.assertEqual(result["assignments"], 2)
        self.assertIn("export_error", result["arms"]["bon"])
        self.assertTrue(result["verification_incomplete"])
        self.assertFalse(result["arms"]["mcts"]["verification_incomplete"])
        self.assertIsNone(result["intersection"])

    def test_verifier_errors(self):
        for script, reason in [('print(123)', "invalid_reply"), ('print("bad")', "invalid_reply"),
                               ('print(\'{"status":"pass"}\'); exit(1)', "CalledProcessError"),
                               ("import time; time.sleep(5)", "timeout")]:
            self.verifier.write_text(script)
            result = self.generate(True, "--verify-timeout", "0.3")
            self.assertTrue(result["verification_incomplete"])
            self.assertEqual(result["arms"]["bon"]["final_verification"]["reason"], reason)

    def test_missing_pair_preserves_existing_report(self):
        output = self.root / "report.json"
        output.write_text("{}")
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            report.main(self.args)
        self.assertEqual(output.read_text(), "{}")

    def test_output_cannot_replace_assignments(self):
        result = self.generate(False)
        output = self.root / "custom.json"
        report.main([*self.args, "--output", str(output)])
        self.assertEqual(json.loads(output.read_bytes()), result)
        pair = self.root / "pair.json"
        original = pair.read_bytes()
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            report.main([*self.args, "--output", str(pair)])
        self.assertEqual(pair.read_bytes(), original)

    def test_both_terminal_before_any_callback(self):
        self.data["mcts"]["run"]["status"] = "running"
        marker = self.root / "called"
        self.verifier.write_text(f"open({str(marker)!r}, 'w').close()")
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.generate()
        self.assertFalse(marker.exists())
