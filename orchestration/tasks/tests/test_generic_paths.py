"""Generic operations behave the same in worktrees and sandbox path layouts."""

import os
from pathlib import Path
import subprocess
import tempfile
import json
import unittest

from xgovernor_tasks.common import interface
from xgovernor_tasks.common.benchmark_util import VerificationError
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.paths import SANDBOX_PATHS, WORKTREE_PATHS
from xgovernor_tasks.generic.artifact import generic_files, generic_repo
from xgovernor_tasks.generic.task import ORACLE_PATH, GenericTask


class CommandWorkspace:
    def __init__(self, repository, paths):
        self.repository = repository
        self.paths = paths
        self.results = []

    def exec(self, branch_id, argv, *, cwd, timeout_ms, idempotency_key):
        if cwd != self.paths.repository:
            raise ValueError(f"unexpected working directory {cwd}")
        env = os.environ.copy()
        if self.paths == WORKTREE_PATHS:
            env["BASH_ENV"] = str(self.repository / "shell-startup.sh")
        result = subprocess.run(
            argv, cwd=self.repository, env=env, capture_output=True, text=True, errors="replace",
            timeout=None if timeout_ms is None else timeout_ms / 1000,
        )
        self.results.append({"exit_code": result.returncode, "output": result.stdout + result.stderr})
        return {"job_id": str(len(self.results) - 1)}

    def inspect(self, _branch, *, view, timeout_ms):
        from contextlib import chdir
        from xgovernor_tasks.common.workspace_paths import ArtifactPolicy, iter_product_paths

        if view != "product_files":
            raise ValueError(view)
        with chdir(self.repository):
            return json.dumps(list(map(str, iter_product_paths(ArtifactPolicy()))))

    def file_read(self, _branch, path, **_kwargs):
        return (self.repository / path).read_bytes()

    def wait(self, receipt):
        return self.results[int(receipt["job_id"])]


class GenericPathsTest(unittest.TestCase):
    def test_same_verifier_scores_under_both_layouts(self):
        with tempfile.TemporaryDirectory() as work:
            repository = Path(work)
            (repository / "shell-startup.sh").write_text('printf "FAIL startup\\n"\n')
            (repository / "answer.txt").write_text("correct\n")
            verifier = repository / ORACLE_PATH
            verifier.parent.mkdir()
            verifier.write_text(
                '[ "$(cat answer.txt)" = correct ] || exit 2\n'
                'printf "PASS answer\\nFAIL extra mismatch\\n"\n'
                'exit 1\n'
            )
            spec = MODES.get("generic")
            results = []
            for paths in (SANDBOX_PATHS, WORKTREE_PATHS):
                host = CommandWorkspace(repository, paths)
                task = GenericTask(spec, task_id="score", paths=paths)
                results.append(interface.evaluate(task, host, "candidate", None, wait_job=host.wait))
        self.assertEqual(results, [(0.5, "PASS answer\nFAIL extra mismatch\n", False)] * 2)

    def run_checker(self, source, transform=None):
        with tempfile.TemporaryDirectory() as work:
            host = CommandWorkspace(Path(work), WORKTREE_PATHS)
            task = GenericTask(MODES.get("generic"), task_id="score", paths=WORKTREE_PATHS)
            script = Path(work) / ORACLE_PATH
            script.parent.mkdir()
            script.write_text(source)

            def wait(receipt):
                job = host.wait(receipt)
                return transform(job) if transform else job

            return interface.evaluate(task, host, "candidate", None, wait_job=wait)

    def test_tool_diagnostics_on_stderr_do_not_count_as_checks(self):
        with self.assertRaises(VerificationError) as error:
            self.run_checker("echo PASS tool >&2")
        self.assertEqual(error.exception.kind, "invalid_checker")
        result = self.run_checker("printf 'FAIL tool\\377\\0stderr\\0![stderr]\\0stderr\\0' >&2; echo PASS test")
        self.assertEqual(result, (1.0, "PASS test\n", True))

    def test_truncation_cannot_turn_forged_boundaries_into_a_pass(self):
        source = "printf 'PASS a\\n\\0stderr\\0FAIL b mismatch\\n![stderr]'; exit 0"
        with self.assertRaises(VerificationError) as error:
            self.run_checker(source, lambda job: {**job, "output": job["output"][:32]})
        self.assertEqual(error.exception.kind, "execution_error")
        with self.assertRaises(VerificationError) as error:
            self.run_checker(source)
        self.assertEqual(error.exception.kind, "invalid_checker")

    def test_incomplete_or_truncated_output_is_never_scored(self):
        for transform in (
            lambda job: {**job, "truncated": True},
            lambda job: {**job, "output": job["output"].removeprefix("[stdout]")},
            lambda job: {**job, "output": job["output"].replace("![stderr]", "[stderr]", 1)},
        ):
            with self.subTest(transform=transform):
                with self.assertRaises(VerificationError) as error:
                    self.run_checker("echo PASS a; printf '![stderr]' >&2", transform)
                self.assertEqual(error.exception.kind, "execution_error")

    def test_background_stdout_is_checked_before_accepting_exit_status(self):
        with self.assertRaises(VerificationError) as error:
            self.run_checker("echo PASS a\n(sleep 0.05; echo FAIL cleanup mismatch) &\nexit 0\n")
        self.assertEqual(error.exception.kind, "invalid_checker")

    def test_execution_error_retains_stderr_without_scoring_it(self):
        with self.assertRaises(VerificationError) as error:
            self.run_checker("echo 'runner unavailable' >&2; exit 126")
        self.assertEqual(error.exception.kind, "execution_error")
        self.assertIn("runner unavailable", error.exception.partial_output)

    def test_repository_artifact_preserves_whitespace_paths(self):
        with tempfile.TemporaryDirectory() as work:
            repository = Path(work)
            name = " answer\n" + "long-name-" * 6 + "file.py "
            (repository / name).write_text("answer = 42\n")
            (repository / "verify.sh").write_text("echo 'repository check'\n")
            verifier = repository / ORACLE_PATH
            verifier.parent.mkdir()
            verifier.write_text("echo 'generated check'\n")
            for relative in ("__pycache__/greeting.pyc", ".pytest_cache/nodeids",
                             "mcts-verify.Ab12cd/output", "fixtures/__pycache__"):
                path = repository / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("fixture\n")
            host = CommandWorkspace(repository, WORKTREE_PATHS)
            task = GenericTask(MODES.get("generic"), task_id="artifact", paths=WORKTREE_PATHS)

            kwargs = dict(host=host, branch_id="candidate")
            _, material, _ = generic_repo("candidate", task, with_identity=True, **kwargs)
            self.assertIn(f"### ./{name}\nanswer = 42", material)
            self.assertNotIn(ORACLE_PATH, material)
            self.assertEqual(generic_files("candidate", task, **kwargs), {
                name: "answer = 42\n", "verify.sh": "echo 'repository check'\n",
                "fixtures/__pycache__": "fixture\n",
            })
