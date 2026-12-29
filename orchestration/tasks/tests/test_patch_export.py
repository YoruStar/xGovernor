"""Verify patch delivery against the workspace diff formats."""

from contextlib import chdir
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import main, task_patch
from xgovernor_tasks.common.workspace_paths import ArtifactPolicy, freeze_policy, iter_product_paths


class PatchExportTest(unittest.TestCase):
    def test_missing_module_during_task_discovery(self):
        with patch.object(sys, "argv", ["patch_export", "generic"]), patch(
            "importlib.import_module", side_effect=ModuleNotFoundError(name="_ctypes")
        ), self.assertRaises(SystemExit) as failure:
            main()
        for detail in ("ctypes", sys.executable, "xg-go check"):
            self.assertIn(detail, str(failure.exception))

    def test_generic_patch_excludes_cache_and_private_directories(self):
        def added(path):
            return (
                f"diff --git a/{path} b/{path}\n"
                f"new file mode 100644\n--- /dev/null\n+++ b/{path}\n"
                "@@ -0,0 +1 @@\n+content\n"
            )

        product = "".join(added(path) for path in ("verify.sh", "fixtures/.hypothesis", "build/output"))
        excluded = "".join(added(path) for path in (
            ".xgovernor/verify.sh", "scratch/mcts-solver.Ab12cd/debug.log",
            "__pycache__/greeting.cpython-311.pyc", ".pytest_cache/v/cache/nodeids", ".hypothesis/cache.gz",
        ))
        tracked_cache = (
            "diff --git a/.pytest_cache/metadata b/.pytest_cache/metadata\n"
            "--- a/.pytest_cache/metadata\n+++ b/.pytest_cache/metadata\n"
            "@@ -1 +1 @@\n-old\n+new\n"
        )
        self.assertEqual(task_patch(MODES.get("generic"), excluded + product + tracked_cache), product + tracked_cache)

    def test_frozen_input_and_task_rules_survive_type_changes_and_ignore_edits(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            Path("build").mkdir()
            Path("build/source.c").touch()
            Path(".gitignore").write_text("build/\ndist/\n")
            options = {"ignore_new_paths": ["dist/", "temporary/"],
                       "include_new_paths": ["dist/release/", ".git/", ".xgovernor/"]}
            policy = ArtifactPolicy.unpack(freeze_policy(options))
            Path(".gitignore").write_text("answer\n")

            def section(path, mode="new file mode 100644"):
                return f"diff --git a/{path} b/{path}\n{mode}\n"

            retained = (
                section("build/source.c", "deleted file mode 100644")
                + section("build/source.c", "new file mode 120000")
                + section("answer") + section("dist/release/output")
            )
            excluded = "".join(section(path) for path in (
                "build/other.c", "dist/extra", "temporary/log", ".git/config",
                ".xgovernor/script", "dist/release/.env", "dist/release/.ssh/key",
            ))
            self.assertEqual(task_patch(MODES.get("generic"), excluded + retained, policy=policy), retained)

    def test_absent_index_entry_and_untracked_ignore_file_have_independent_roles(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            subprocess.run(["git", "init", "-q"], check=True)
            Path("dist").mkdir()
            source = Path("dist/keep.c")
            source.touch()
            subprocess.run(["git", "add", "-f", str(source)], check=True)
            source.unlink()
            Path("nested").mkdir()
            ignore = Path("nested/.gitignore")
            ignore.write_text("*.tmp\n")
            policy = ArtifactPolicy.unpack(freeze_policy({"ignore_new_paths": ["dist/"]}))
            ignore.unlink()
            source.touch()
            Path("dist/drop.c").touch()
            Path("nested/drop.tmp").touch()
            self.assertEqual(iter_product_paths(policy), [source])

    def test_nested_repositories_use_only_the_nearest_root(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            Path("modules/outer/inner").mkdir(parents=True)
            Path(".gitignore").write_text("*.log\n")
            Path("modules/outer/.gitignore").write_text("*.tmp\n")
            Path("modules/outer/inner/.gitignore").write_text("*.bin\n")
            policy = ArtifactPolicy.unpack(freeze_policy({}, repositories=[
                "modules/outer", "modules/outer/inner", "standalone",
            ]))
            kept = {"modules/outer/golden.log", "modules/outer/inner/golden.tmp", "standalone/data.log"}
            dropped = {"modules/drop.log", "modules/outer/drop.tmp", "modules/outer/inner/drop.bin"}
            self.assertEqual(policy.keep(map(PurePosixPath, kept | dropped)), set(map(PurePosixPath, kept)))

    def test_workspace_private_names_in_nested_repos_keep_their_own_ignore_rules(self):
        for name in (".xgovernor", ".mcts"):
            for tracked in (None, ["vendor/src.py"]):
                with self.subTest(name=name, tracked=tracked), tempfile.TemporaryDirectory() as root, chdir(root):
                    nested = Path("vendor", name)
                    nested.mkdir(parents=True)
                    Path("vendor/src.py").touch()
                    Path(name).mkdir()
                    (Path(name) / "private").touch()
                    ignore = nested / ".gitignore"
                    ignore.write_text("*.tmp\n")
                    policy = ArtifactPolicy.unpack(freeze_policy({}, tracked, ["vendor"]))
                    (nested / "drop.tmp").touch()
                    (nested / "keep.py").touch()
                    self.assertEqual(set(iter_product_paths(policy)), {
                        Path("vendor/src.py"), ignore, nested / "keep.py",
                    })

    def test_directory_rule_does_not_hide_a_replacement_file_or_link(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            Path(".gitignore").write_text("out/\n")
            Path("out").mkdir()
            ignore = Path("out/.gitignore")
            ignore.touch()
            policy = ArtifactPolicy.unpack(freeze_policy({}))
            ignore.unlink()
            Path("out").rmdir()
            Path("out").touch()
            self.assertIn(Path("out"), iter_product_paths(policy))
            Path("out").unlink()
            Path("out").symlink_to("missing")
            self.assertIn(Path("out"), iter_product_paths(policy))

    def test_venv_keeps_input_and_explicit_include_only(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            Path("venv").mkdir()
            Path("venv/source.py").touch()
            policy = ArtifactPolicy.unpack(freeze_policy({"include_new_paths": ["venv/export.py"]}))
            Path("venv/export.py").touch()
            Path("venv/pyvenv.cfg").touch()
            self.assertEqual(iter_product_paths(policy), [Path("venv/export.py"), Path("venv/source.py")])
