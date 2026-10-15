import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fixture_bridge import FileFixtureBridge

def metadata(data, mode=0o640):
    return {'sha256': hashlib.sha256(data).hexdigest(), 'mode': mode, 'size': len(data)}

class FixtureImportTests(unittest.TestCase):
    def setUp(self):
        mapping=patch('fixture_bridge.prepare_workspace')
        mapping.start()
        self.addCleanup(mapping.stop)

    def fixture(self, scratch):
        bridge = FileFixtureBridge.__new__(FileFixtureBridge)
        bridge.scratch = Path(scratch)
        bridge.files = {'candidate.bin'}
        bridge.proofs = []
        bridge.writes = []
        bridge.manifest = lambda target: {'candidate.bin': metadata(b'OLD')}
        bridge.read = lambda target, name: b'OLD'
        bridge.write = lambda *args: bridge.writes.append(args)
        bridge.host = lambda *args: self.fail('unexpected Host mutation')
        return bridge

    def test_undeclared_output_rejected_before_any_import(self):
        with tempfile.TemporaryDirectory() as scratch:
            bridge = self.fixture(scratch)
            class Runner:
                def __init__(self, workspace, _): self.workspace = workspace
                def run(self, *_):
                    (self.workspace / 'candidate.bin').write_bytes(b'NEW')
                    (self.workspace / 'undeclared').write_bytes(b'untrusted')
                    return {'timed_out': False, 'exit_code': 0}
            with patch('fixture_bridge.Sandbox', Runner), self.assertRaises(ValueError):
                bridge.dispatch('owned', 'exec', {}, 'turn')
            self.assertEqual(bridge.writes, [])
            self.assertEqual(bridge.proofs, [])

    def test_special_mode_is_rejected_without_silent_permission_reduction(self):
        with tempfile.TemporaryDirectory() as scratch:
            bridge = self.fixture(scratch)
            class Runner:
                def __init__(self, workspace, _): self.workspace = workspace
                def run(self, *_):
                    p = self.workspace / 'candidate.bin'
                    p.write_bytes(b'NEW')
                    p.chmod(0o4640)
                    return {'timed_out': False, 'exit_code': 0}
            with patch('fixture_bridge.Sandbox', Runner), self.assertRaises(ValueError):
                bridge.dispatch('owned', 'exec', {}, 'turn')
            self.assertEqual(bridge.writes, [])

    def test_changed_native_source_rejected_before_import(self):
        with tempfile.TemporaryDirectory() as scratch:
            bridge = self.fixture(scratch)
            manifests = iter([{'candidate.bin': metadata(b'OLD')}, {'candidate.bin': metadata(b'OTHER')}])
            bridge.manifest = lambda _: next(manifests)
            class Runner:
                def __init__(self, workspace, _): self.workspace = workspace
                def run(self, *_):
                    (self.workspace / 'candidate.bin').write_bytes(b'NEW')
                    return {'timed_out': False, 'exit_code': 0}
            with patch('fixture_bridge.Sandbox', Runner), self.assertRaises(ValueError):
                bridge.dispatch('owned', 'exec', {}, 'turn')
            self.assertEqual(bridge.writes, [])

    def test_unchanged_copy_has_no_write_side_effect(self):
        with tempfile.TemporaryDirectory() as scratch:
            bridge = self.fixture(scratch)
            class Runner:
                def __init__(self, *_): pass
                def run(self, *_): return {'timed_out': False, 'exit_code': 0}
            with patch('fixture_bridge.Sandbox', Runner):
                bridge.dispatch('owned', 'exec', {}, 'turn')
            self.assertEqual(bridge.writes, [])
            self.assertEqual(bridge.proofs[0]['before'], bridge.proofs[0]['after'])

if __name__ == '__main__': unittest.main()
