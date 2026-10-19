"""Full reads and scope accounting without starting a native Runtime."""
import importlib.util
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location('collector', Path(__file__).resolve().parents[1] / 'collector.py')
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)


class CollectorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        # Model the metadata-absent F fixture on SELinux hosts. Production
        # enumeration is unchanged and rejects security.selinux as unreviewed.
        original = os.listxattr
        self.metadata = mock.patch.object(collector.os, 'listxattr',
            side_effect=lambda *a, **kw: [n for n in original(*a, **kw)
                                         if n != 'security.selinux'])
        self.metadata.start()
        self.limits = dict(max_entries=100, max_manifest_bytes=100000,
                           max_file_bytes=100, max_total_content_bytes=200, timeout_ms=5000)
        (self.root / '.hidden').write_bytes(b'content')
        (self.root / 'empty').mkdir()

    def tearDown(self):
        self.metadata.stop()
        self.tmp.cleanup()

    def collect(self):
        return collector.collect(str(self.root), {}, self.limits, time.time() * 1000 + 5000)

    def test_root_hidden_empty_link_and_complete_file(self):
        (self.root / 'link').symlink_to('.hidden')
        data, info = self.collect()
        import json
        entries = json.loads(data)['entries']
        names = [collector.base64.b64decode(e['path_bytes']) for e in entries]
        self.assertEqual(names, [b'', b'.hidden', b'empty', b'link'])
        self.assertEqual(entries[1]['content_sha256'], collector.digest(b'content'))
        self.assertEqual(entries[-1]['symlink_target_bytes'], collector.base64.b64encode(b'.hidden').decode())
        self.assertEqual(info['entries'], 4)
        self.assertEqual(info['bytes'], len(data))
        self.assertEqual(info['sha256'], collector.digest(data))

    def test_independent_entry_file_total_report_and_time_limits(self):
        for key, value in [('max_entries', 2), ('max_file_bytes', 6),
                           ('max_total_content_bytes', 6), ('max_manifest_bytes', 10), ('timeout_ms', 0)]:
            with self.subTest(key=key):
                old = self.limits[key]
                self.limits[key] = value
                reason = {'max_entries': 'entry budget', 'max_file_bytes': 'file size',
                          'max_total_content_bytes': 'content budget',
                          'max_manifest_bytes': 'manifest budget', 'timeout_ms': 'deadline'}[key]
                with self.assertRaisesRegex(ValueError, reason):
                    self.collect()
                self.limits[key] = old
        self.assertEqual((self.root / '.hidden').read_bytes(), b'content')

    def test_hardlink_content_is_charged_for_each_path(self):
        os.link(self.root / '.hidden', self.root / 'second')
        _, info = self.collect()
        self.assertEqual(info['content_bytes'], 14)
        self.limits['max_total_content_bytes'] = 13
        with self.assertRaises(ValueError):
            self.collect()

    def test_unknown_file_type_and_even_identical_xattrs_refuse(self):
        os.mkfifo(self.root / 'fifo')
        with self.assertRaises(ValueError):
            self.collect()
        (self.root / 'fifo').unlink()
        os.setxattr(self.root / '.hidden', 'user.unreviewed', b'same')
        for _ in range(2):
            with self.assertRaises(ValueError):
                self.collect()
