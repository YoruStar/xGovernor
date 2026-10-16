import importlib.util
import json
import subprocess
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location('launcher', Path(__file__).parents[1] / 'launcher.py')
launcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(launcher)

class LauncherTests(unittest.TestCase):
    def test_launch_rejects_unsupported_policy_before_state_or_worker_side_effects(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            config=root/'config.json'
            config.write_text(json.dumps({'llm':{},'role_settings':{
                'system_prompt':'role','max_turns':1,'tools_enabled':False,
                'allow_interaction':True}}))
            args=SimpleNamespace(session=str(root/'session'), config=str(config), instruction=[])
            with patch.object(launcher.tty,'setraw'), patch.object(launcher.subprocess,'Popen') as spawn:
                with self.assertRaises(ValueError):launcher.launch(args)
                spawn.assert_not_called()
            self.assertFalse((root/'session').exists())

    def test_workspace_relative_path(self):
        self.assertEqual(launcher.resolve('a/../b'), '/workspace/b')
    def test_absolute_outside_path_rejected(self):
        with self.assertRaises(ValueError): launcher.resolve('/etc/passwd')
    def test_parent_escape_rejected(self):
        with self.assertRaises(ValueError): launcher.resolve('../../outside')
    def test_explicit_base_cannot_bypass_workspace(self):
        with self.assertRaises(ValueError): launcher.resolve('file', '/workspace/../../etc')
    def test_initial_record_has_no_model_configuration(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'session.json';state=launcher.read_state(p)
            self.assertEqual(state['state']['messages'],[])
            self.assertNotIn('llm',p.read_text())
            self.assertEqual(p.stat().st_mode&0o777,0o600)
    def test_nonempty_corrupt_record_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'session.json';p.write_bytes(b'invalid')
            with self.assertRaises(ValueError):launcher.read_state(p)
            self.assertEqual(p.read_bytes(),b'invalid')
    def test_symlink_record_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            q=Path(d)/'other';q.write_text('{}');p=Path(d)/'session.json';p.symlink_to(q)
            with self.assertRaises(ValueError):launcher.read_state(p)
    def test_unsupported_timeout_rejected_before_process_spawn(self):
        s=launcher.Sandbox('/workspace','/unused')
        with self.assertRaises(ValueError):s.run('exec',{'command':'true','args':[],'timeout_ms':300001})
    def test_explicit_zero_timeout_is_not_silently_replaced(self):
        s=launcher.Sandbox('/workspace','/unused')
        with self.assertRaises(ValueError):s.run('exec',{'command':'true','args':[],'timeout_ms':0})
    def test_unsupported_exec_extension_is_not_silently_ignored(self):
        s=launcher.Sandbox('/workspace','/unused')
        with self.assertRaises(ValueError):s.run('exec',{'command':'true','args':[],'extra':{'output_limit':70000}})
    def test_credentials_cannot_be_requested_in_tool_environment(self):
        s=launcher.Sandbox('/workspace','/unused')
        with self.assertRaises(ValueError):s.run('exec',{'command':'true','args':[],'env':{'MODEL_API_KEY':'value'}})

    def test_namespace_exit_wait_handles_spaces_and_parentheses_in_process_name(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            code="import ctypes,os,time,json;ctypes.CDLL(None).prctl(15,b'odd ) name',0,0,0);" + \
                 "s=open('/proc/self/stat').read().rpartition(')')[2].split()[19];" + \
                 "print(json.dumps({'pid':os.getpid(),'start_time':s}),flush=True);time.sleep(.3)"
            child=subprocess.Popen([sys.executable,'-c',code],stdout=subprocess.PIPE,text=True)
            try:
                owner=json.loads(child.stdout.readline())
                (root/'namespace-owner.json').write_text(json.dumps(owner))
                launcher.wait_namespace_exit(root)
                self.assertIsNotNone(child.poll(), 'wait returned before named process exited')
            finally:
                if child.poll() is None:child.kill()
                child.wait(timeout=5)
                child.stdout.close()

if __name__=='__main__':unittest.main()
