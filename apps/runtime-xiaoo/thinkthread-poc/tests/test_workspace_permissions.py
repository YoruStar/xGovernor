import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from fixture_bridge import prepare_workspace


class WorkspacePermissionsTests(unittest.TestCase):
    def test_symlink_copy_rejected_without_touching_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            outside = root / 'outside'
            outside.write_bytes(b'owner data')
            workspace = root / 'workspace'
            workspace.mkdir()
            (workspace / 'link').symlink_to(outside)
            before = outside.stat()
            with self.assertRaises(ValueError):
                prepare_workspace(workspace)
            self.assertEqual(outside.read_bytes(), b'owner data')
            self.assertEqual(outside.stat().st_uid, before.st_uid)

    def test_privileged_mode_rejected_before_ownership_mapping(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            path = workspace / 'file'
            path.write_bytes(b'data')
            path.chmod(0o4600)
            owner = path.stat().st_uid
            with self.assertRaises(ValueError):
                prepare_workspace(workspace)
            self.assertEqual(path.stat().st_mode & 0o7777, 0o4600)
            self.assertEqual(path.stat().st_uid, owner)

    @unittest.skipUnless(os.geteuid() == 0 and shutil.which('setpriv'),
                         'requires Linux privileged namespace deployment account')
    def test_unprivileged_tool_can_update_private_copy_without_changing_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source'
            source.write_bytes(b'\x00\xffSOURCE')
            source.chmod(0o600)
            workspace = root / 'workspace'
            workspace.mkdir()
            copy = workspace / 'candidate'
            shutil.copy2(source, copy)
            prepare_workspace(workspace)
            command = ['setpriv', '--reuid=65534', '--regid=65534', '--clear-groups',
                       '--bounding-set=-all', '--inh-caps=-all', '--ambient-caps=-all',
                       '--no-new-privs', '/usr/bin/python3', '-c',
                       "from pathlib import Path;import os;assert os.geteuid()==65534;"
                       "assert os.getgroups()==[];p=Path('candidate');"
                       "assert p.read_bytes()==b'\\x00\\xffSOURCE';p.write_bytes(b'CHANGED')"]
            result = subprocess.run(command, cwd=workspace, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(copy.read_bytes(), b'CHANGED')
            self.assertEqual(copy.stat().st_mode & 0o777, 0o600)
            self.assertEqual((copy.stat().st_uid, copy.stat().st_gid), (65534, 65534))
            self.assertEqual(source.read_bytes(), b'\x00\xffSOURCE')
            self.assertEqual(source.stat().st_uid, 0)


if __name__ == '__main__':
    unittest.main()
