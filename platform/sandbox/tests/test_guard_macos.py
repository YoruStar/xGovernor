"""Exercise the launchd supervisor with simulated macOS process accounting."""
import array
import io
import json
import os
from pathlib import Path
import runpy
import socket
import tempfile
import unittest
from unittest.mock import patch

GUARD = Path(__file__).resolve().parents[1] / "src/worktree/guard_macos.py"


class GuardTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.pending = self.root / "execution.pending"
        self.receipt = self.root / "receipt"
        self.guard = os.getpid()
        self.parent = self.guard + 1
        self.descendant = self.guard + 2
        self.live = {self.guard}
        self.fork = False
        self.query_error = 0

    def proc_listallpids(self, pids, size):
        if pids is not None:
            pids[:len(self.live)] = list(self.live)
        return len(self.live)

    def proc_pidinfo(self, pid, flavor, arg, info, size):
        if pid == self.parent:
            # A forks B and exits after the PID snapshot but before inspection.
            self.live.remove(self.parent)
            self.live.add(self.descendant)
            return 0
        info[0] = 42 if pid in self.live else 43
        return size

    def coalition_info_resource_usage(self, identity, counts, size):
        self.assertEqual(identity.value, 42)
        counts[0], counts[1] = 4, 4 - len(self.live)
        return self.query_error

    def run_guard(self):
        lease = self.root / "execution.lock"
        lease.touch()
        args = [str(lease), str(self.root / "stop"), str(self.receipt), "0", "0", "true"]
        request = json.dumps([str(self.root), {}, args])
        with (patch("ctypes.CDLL", return_value=self),
              patch("socket.socket") as sock,
              patch("select.select", return_value=([], [], [])),
              patch("subprocess.Popen") as spawn,
              patch("subprocess.run"),
              patch("sys.argv", [str(GUARD), "socket", "job", str(self.guard + 3)])):
            connection = sock.return_value.__enter__.return_value
            fds = array.array("i", [1, 2]).tobytes()
            connection.recvmsg.return_value = (b"F", [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fds)])
            connection.makefile.return_value = io.StringIO(request)
            child = spawn.return_value
            child.poll.return_value = child.wait.return_value = 0

            def launch(*args, **kwargs):
                if self.fork:
                    self.live.add(self.parent)
                return child

            spawn.side_effect = launch
            runpy.run_path(str(GUARD), run_name="__main__")

    def test_fork_during_enumeration_keeps_pending(self):
        self.fork = True
        with self.assertRaises(ChildProcessError):
            self.run_guard()
        self.assertIn(self.descendant, self.live)
        self.assertTrue(self.pending.is_file())
        self.assertFalse(self.receipt.exists())

    def test_failed_coalition_query_keeps_pending(self):
        self.query_error = -1
        with self.assertRaises(ChildProcessError):
            self.run_guard()
        self.assertTrue(self.pending.is_file())
        self.assertFalse(self.receipt.exists())

    def test_only_supervisor_remains(self):
        self.run_guard()
        self.assertFalse(self.pending.exists())
        self.assertEqual(json.loads(self.receipt.read_text()), [0, False, False])


if __name__ == "__main__":
    unittest.main()
