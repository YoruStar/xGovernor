"""Frozen delivery boundaries for worktree environments."""

from contextlib import chdir
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from xgovernor_tasks.common.patch_export import filter_workspace_patch
from xgovernor_tasks.common.workspace_paths import (
    ArtifactPolicy, freeze_policy, iter_product_paths, sensitive_path, workspace_files,
)

ROOT = Path(__file__).resolve().parents[3]


class EnvironmentPathsTest(unittest.TestCase):
    def test_sensitive_workspace_paths(self):
        for case in (ROOT / "tests/fixtures/sensitive-paths.tsv").read_text().splitlines():
            product, _, path = case.split("\t")
            with self.subTest(path=path):
                self.assertEqual(sensitive_path(PurePosixPath(path)), product == "deny")

    def test_default_delivery_keeps_package_settings_certificates_and_source(self):
        with tempfile.TemporaryDirectory() as root:
            workspace = Path(root, "repo")
            workspace.mkdir()
            with chdir(workspace):
                frozen = freeze_policy({}, []).encode()
                files = {".npmrc", "certs/public.crt", "tools/crt", "crt/source.c", "lib.crt/source.c"}
                for name in files:
                    path = Path(name)
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("product")
                manifest = self.helper(root, frozen, "workspace_diff.py", "manifest", "")
                self.assertEqual(set(manifest), files)
                archive = Path(root, "workspace.tar")
                archive.touch()
                self.helper(root, frozen, "workspace_tar.py", "", str(archive))
                with tarfile.open(archive) as output:
                    self.assertEqual({p.name for p in output if p.isfile()}, files)

    def test_freeze_rejects_overlapping_product_inputs(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            for path in ("pkg", "pkg/deps", "pkg/deps/library"):
                with self.subTest(path=path):
                    with self.assertRaisesRegex(ValueError, "include_new_paths"):
                        freeze_policy({"include_new_paths": [path]}, environment_roots=["pkg/deps"])
                    with self.assertRaisesRegex(ValueError, "tracked"):
                        freeze_policy({}, [path], environment_roots=["pkg/deps"])

    def test_environment_precedes_protected_and_included_paths(self):
        policy = ArtifactPolicy({"include_new_paths": ["pkg"]}, protected=["pkg/deps/pinned"],
                                environment_roots=["pkg/deps"])
        paths = list(map(PurePosixPath, ["pkg/deps", "pkg/deps/pinned", "pkg/deps/new", "pkg/deps2"]))
        self.assertTrue(policy.prune(paths[0]))
        self.assertEqual(policy.keep(paths), {paths[-1]})

    def test_freeze_and_product_walk_never_enter_environment(self):
        with tempfile.TemporaryDirectory() as root, chdir(root):
            Path("deps").mkdir()
            Path("deps/.gitignore").write_text("*.txt\n")
            Path("deps/.git").mkdir()
            Path("deps/library").touch()
            Path("answer").touch()
            forbidden = Path("deps").stat()
            scan = os.scandir

            def guarded_scan(fd):
                self.assertFalse(os.path.samestat(os.fstat(fd), forbidden))
                return scan(fd)

            with patch("os.scandir", guarded_scan), patch.object(Path, "read_bytes", side_effect=AssertionError):
                policy = ArtifactPolicy.unpack(freeze_policy({}, environment_roots=["deps"]))
                self.assertEqual(list(workspace_files(policy)), [Path("answer")])
                self.assertEqual(iter_product_paths(policy), [Path("answer")])

    def test_patch_removals_and_replacements_respect_frozen_roots(self):
        policy = ArtifactPolicy(environment_roots=["deps"])
        removed = "diff --git a/deps/old b/deps/old\ndeleted file mode 100644\n"
        changed = ("diff --git a/deps b/deps\ndeleted file mode 100644\n"
                   "diff --git a/deps b/deps\nnew file mode 120000\n")
        keep = "diff --git a/deps.txt b/deps.txt\nnew file mode 100644\n"
        for prefiltered in (True, False):
            self.assertEqual(filter_workspace_patch(removed + changed + keep, policy=policy,
                                                    prefiltered=prefiltered), keep)

    def test_product_manifest_and_tar_after_ignore_edits_and_root_replacement(self):
        with tempfile.TemporaryDirectory() as root:
            workspace = Path(root, "repo")
            workspace.mkdir()
            with chdir(workspace):
                deps = Path("deps")
                deps.mkdir()
                (deps / "library").touch()
                Path(".gitignore").write_text("deps/\n")
                frozen = freeze_policy({}, [], environment_roots=["deps"]).encode()
                Path(".gitignore").write_text("!deps/\n")
                Path("answer").touch()
                expected = {".gitignore", "answer"}
                for kind in ("directory", "removed", "file", "symlink"):
                    if kind == "removed":
                        shutil.rmtree(deps)
                    elif kind == "file":
                        deps.write_text("runtime only")
                    elif kind == "symlink":
                        deps.unlink()
                        deps.symlink_to("answer")
                    with self.subTest(kind=kind):
                        manifest = self.helper(root, frozen, "workspace_diff.py", "manifest", "")
                        self.assertEqual(set(manifest), expected)
                        archive = Path(root, "workspace.tar")
                        archive.write_bytes(b"")
                        self.helper(root, frozen, "workspace_tar.py", "", str(archive))
                        with tarfile.open(archive) as output:
                            self.assertEqual(set(output.getnames()), expected)

    @staticmethod
    def helper(root, frozen, script, *args):
        staged = Path(root, "policy")
        staged.write_bytes(frozen)
        common = ROOT / "orchestration/tasks/common/workspace_paths.py"
        helper = ROOT / "orchestration/backends/own/src" / script
        return json.loads(subprocess.check_output([
            sys.executable, "-I", "-B", "-c", common.read_text() + "\n" + helper.read_text(),
            *args, str(staged), hashlib.sha256(frozen).hexdigest(),
        ]))
