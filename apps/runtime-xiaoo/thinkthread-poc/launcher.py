#!/usr/bin/python3
"""Experimental trusted worker launcher; tool subprocesses receive no credentials."""
import argparse
import base64
import hashlib
import hmac
import http.server
import json
import os
from pathlib import Path
import posixpath
import secrets
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import termios
import threading
import time
import tty
import copy
from policy import bind_policy, for_turn, usage_evidence

MAX_RECORD = 8 * 1024 * 1024
MAX_OUTPUT = 65536
SANDBOX_UID = 65534
SANDBOX_GID = 65534

def save(path, value):
    data = json.dumps(value, separators=(",", ":")).encode()
    if len(data) > MAX_RECORD:
        raise ValueError("state size limit")
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".state-")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def blank():
    return {"runtime_kind": "xiaoo", "schema_version": 1, "state": {
        "session_id": secrets.token_hex(16), "messages": [], "turn_count": 0,
        "token_usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0},
        "compression_meta": {"last_snip_index": None, "last_collapse_index": None, "last_compact_turn": None, "compact_summary": None},
        "kv_cache_map": {}}}

def read_state(path):
    if not path.exists():
        save(path, {"version": 1, "worker_state": blank()})
    if path.is_symlink() or path.stat().st_size > MAX_RECORD:
        raise ValueError("invalid state")
    value = json.loads(path.read_bytes())
    if (set(value) - {"version", "worker_state", "policy_binding", "pending_turn"}
            or value["version"] != 1):
        raise ValueError("invalid state version")
    state = value["worker_state"]
    if state["runtime_kind"] != "xiaoo" or state["schema_version"] != 1:
        raise ValueError("invalid state version")
    return state

def resolve(raw, base="/workspace"):
    if not isinstance(raw, str) or "\0" in raw:
        raise ValueError("invalid path")
    p = posixpath.normpath(raw if raw.startswith("/") else posixpath.join(base, raw))
    if p != "/workspace" and not p.startswith("/workspace/"):
        raise ValueError("workspace path required")
    return p

# This code executes only after mount/PID/network isolation and privilege reduction.
INNER = r'''
import os,json,sys,base64,glob,pathlib,tempfile,subprocess
r=json.loads(sys.stdin.buffer.readline())
host=r.pop('_host_namespaces')
status=pathlib.Path('/proc/self/status').read_text()
assert os.getcwd()=='/workspace', 'sandbox cwd proof failed'
assert all(os.readlink('/proc/self/ns/'+key)!=value for key,value in host.items()), 'sandbox namespace proof failed'
fields=dict(line.split(':',1) for line in status.splitlines() if ':' in line)
assert os.getresuid()==(65534,)*3 and os.getresgid()==(65534,)*3 and os.getgroups()==[], 'sandbox identity proof failed'
assert all(fields[name].strip()=='0000000000000000' for name in ['CapInh','CapPrm','CapEff','CapBnd','CapAmb']) and fields['NoNewPrivs'].strip()=='1', 'sandbox privilege proof failed'
p=r.get('path');method=r.pop('_method')
if method=='exec':
 env={'PATH':'/usr/bin:/bin','HOME':'/tmp','LANG':'C.UTF-8'}
 env.update(r.get('env') or {})
 command=([r['shell'],'-c',r['command'],*r['args']] if r.get('shell') else [r['command'],*r['args']])
 os.chdir(r.get('cwd') or '/workspace')
 os.execvpe(command[0],command,env)
elif method=='stat':
 p=pathlib.Path(p); exists=p.exists(); result={'exists':exists,'kind':('symlink' if p.is_symlink() else 'directory' if p.is_dir() else 'file') if exists else None,'size_bytes':p.stat().st_size if exists else None}
elif method=='read':
 with open(p,'rb') as f: data=f.read(65537)
 if len(data)>65536: raise ValueError('read limit')
 result={'content_base64':base64.b64encode(data).decode()}
elif method=='write':
 data=base64.b64decode(r['content_base64'],validate=True)
 if len(data)>65536: raise ValueError('write limit')
 created=not os.path.exists(p)
 if r['mode']=='create':
  with open(p,'xb') as f:f.write(data)
 elif r['mode']=='overwrite':
  with open(p,'wb') as f:f.write(data)
 else:raise ValueError('unsupported write mode')
 result={'path':p,'created':created}
elif method=='mkdir':
 os.makedirs(p,exist_ok=True);result={}
elif method=='glob':
 root=r.get('base_dir') or '/workspace';pattern=r['pattern']
 if pattern.startswith('/') or '..' in pathlib.PurePosixPath(pattern).parts:raise ValueError('invalid glob')
 result={'paths':glob.glob(root+'/'+pattern,recursive=False)[:min(r.get('limit') or 100,1000)]}
else:raise ValueError('unsupported operation')
print(json.dumps(result))
'''

def namespace_setup(root, workspace, request):
    """Runs as a trusted setup child; no untrusted code until exec of setpriv."""
    # Before mounting a private procfs, self resolves in the parent's PID view.
    save(root / 'namespace-owner.json', {'pid': int(os.readlink('/proc/self')),
         'start_time': Path('/proc/self/stat').read_text().rpartition(')')[2].split()[19]})
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    for name in ["usr", "workspace", "proc", "tmp", "dev"]:
        (root / name).mkdir()
    subprocess.run(["mount", "--bind", "/usr", str(root / "usr")], check=True)
    subprocess.run(["mount", "-o", "remount,bind,ro,nosuid,nodev", str(root / "usr")], check=True)
    for name in ["bin", "sbin", "lib", "lib64"]:
        (root / name).symlink_to("usr/" + name)
    subprocess.run(["mount", "--bind", workspace, str(root / "workspace")], check=True)
    subprocess.run(["mount", "-o", "remount,bind,nosuid,nodev", str(root / "workspace")], check=True)
    subprocess.run(["mount", "-t", "proc", "proc", str(root / "proc")], check=True)
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=64m,nosuid,nodev", "tmpfs", str(root / "tmp")], check=True)
    for name in ["null", "zero", "random", "urandom"]:
        (root / "dev" / name).touch()
        subprocess.run(["mount", "--bind", "/dev/" + name, str(root / "dev" / name)], check=True)
    root.chmod(0o755)
    os.chroot(root)
    os.chdir("/workspace")
    if os.getcwd() != '/workspace' or not Path('/proc/self/status').is_file():
        raise RuntimeError('sandbox setup proof failed')
    os.execve("/usr/bin/setpriv", ["setpriv", "--reuid="+str(SANDBOX_UID), "--regid="+str(SANDBOX_GID), "--clear-groups", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all", "--no-new-privs", "/usr/bin/python3", "-c", INNER], {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"})

def wait_namespace_exit(root):
    proof = root / 'namespace-owner.json'
    if not proof.exists():
        return  # Setup did not reach untrusted execution.
    owner = json.loads(proof.read_text())
    try:
        descriptor = os.pidfd_open(owner['pid'])
    except ProcessLookupError:
        return
    try:
        try:
            started = Path('/proc/{}/stat'.format(owner['pid'])).read_text().rpartition(')')[2].split()[19]
        except FileNotFoundError:
            return
        if started != owner['start_time']:
            return
        with selectors.DefaultSelector() as selector:
            selector.register(descriptor, selectors.EVENT_READ)
            if not selector.select(5):
                raise ValueError('sandbox cleanup unverified')
    finally:
        os.close(descriptor)

class Sandbox:
    def __init__(self, workspace, scratch):
        self.workspace = str(workspace)
        self.scratch = scratch
        self.lock = threading.Lock()
    def run(self, method, body):
        r = dict(body)
        r['_method'] = method
        r['_host_namespaces'] = {name: os.readlink('/proc/self/ns/'+name) for name in ['pid','mnt','net']}
        for key in ['path', 'cwd', 'base_dir']:
            if r.get(key) is not None:
                r[key] = resolve(r[key])
        if method == 'exec':
            if r.get('extra') not in [None, {}]:raise ValueError('unsupported exec extension')
            timeout_ms = r.get('timeout_ms')
            if timeout_ms is None:timeout_ms = 30000
            if type(timeout_ms) is not int or not 1 <= timeout_ms <= 300000:
                raise ValueError('unsupported timeout')
            timeout = timeout_ms / 1000
            if r.get('env') and any(k in r['env'] for k in ['MODEL_API_KEY', 'SSH_PASSWORD', 'THINKTHREAD_CONTROL_TOKEN']):
                raise ValueError('credential environment forbidden')
        else:
            timeout = 10
        with self.lock, tempfile.TemporaryDirectory(prefix='tool-', dir=self.scratch) as directory:
            command = ['unshare', '--mount', '--pid', '--net', '--ipc', '--uts', '--fork', '--kill-child', '/usr/bin/python3', str(Path(__file__).resolve()), '--namespace-setup', directory, self.workspace]
            child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env={'PATH':'/usr/bin:/bin','LANG':'C.UTF-8'}, start_new_session=True)
            child.stdin.write(json.dumps(r).encode()+b'\n');child.stdin.close()
            sel=selectors.DefaultSelector()
            streams={child.stdout:bytearray(),child.stderr:bytearray()}
            for stream in streams:sel.register(stream,selectors.EVENT_READ)
            deadline=time.monotonic()+timeout;reason=None
            try:
                while sel.get_map():
                    if time.monotonic()>=deadline:reason='timeout';break
                    for key,_ in sel.select(min(.1,max(0,deadline-time.monotonic()))):
                        data=os.read(key.fd,8192)
                        if not data:sel.unregister(key.fileobj);continue
                        if sum(len(v) for v in streams.values())+len(data)>MAX_OUTPUT:reason='output_limit';break
                        streams[key.fileobj].extend(data)
                    if reason:break
            finally:
                sel.close()
                if child.poll() is None:
                    os.killpg(child.pid,signal.SIGKILL)
                child.wait(timeout=5)
                child.stdout.close();child.stderr.close()
                wait_namespace_exit(Path(directory))
            stdout,stderr=streams.values()
            if reason == 'output_limit':raise ValueError('output limit')
            if method == 'exec':
                if child.returncode == 78:raise ValueError('sandbox setup proof failed')
                return {'stdout_base64':base64.b64encode(stdout).decode(),'stderr_base64':base64.b64encode(stderr).decode(),'exit_code':child.returncode,'timed_out':reason=='timeout'}
            if reason or child.returncode:raise ValueError('sandbox operation failed')
            return json.loads(stdout)

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass
    def do_POST(self):
        if not hmac.compare_digest(self.headers.get('Authorization',''), 'Bearer '+self.server.token):
            self.send_error(403);return
        try:
            size=int(self.headers.get('Content-Length','0'))
            if not 0<size<=MAX_RECORD:raise ValueError('request limit')
            body=json.loads(self.rfile.read(size))
            if not self.headers.get('x-xgovernor-turn') or not self.headers.get('x-xgovernor-operation'):
                raise ValueError('operation scope required')
            method=self.path.removeprefix('/v1/')
            if method=='resolve':
                base=body.get('explicit_base') if body.get('base')=='explicit' else '/workspace'
                result={'path':resolve(body['raw_path'],resolve(base or '/workspace'))}
            else:result=self.server.sandbox.run(method,body)
            data=json.dumps(result).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
        except Exception as error:
            codes={'sandbox setup proof failed':'sandbox_setup_unverified','unsupported exec extension':'unsupported_exec_extension','unsupported timeout':'unsupported_timeout','output limit':'output_limit','workspace path required':'workspace_path_required','invalid path':'invalid_path','sandbox operation failed':'sandbox_operation_failed'}
            code=codes.get(str(error),'operation_rejected')
            data=json.dumps({'code':code}).encode();self.send_response(400);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)

def launch(args):
    tty.setraw(sys.stdin.fileno())
    session=Path(args.session); state_path=session/'session.json'
    if (session/'session.failed').exists():
        raise ValueError('failed conversation requires checkpoint recovery')
    config=json.loads(Path(args.config).read_text())
    instructions=''
    for instruction in args.instruction:
        data=Path(instruction).read_bytes()
        if len(data)>65536:raise ValueError('instruction resource limit')
        instructions+='\n'+data.decode('utf-8')
    # Validate before creating state, opening a tool bridge, or spawning a worker.
    bind_policy({'worker_state': blank()}, config)
    snapshot=read_state(state_path)
    record=json.loads(state_path.read_bytes())
    binding=bind_policy(record,config)
    save(state_path,record)
    config.pop('step_role_settings',None)
    config['role_settings']=for_turn(binding)
    config['role_settings']['system_prompt']+=instructions
    trace_path=Path(args.scratch)/('worker-'+hashlib.sha256(str(session).encode()).hexdigest()[:16]+'.ndjson')
    trace=os.fdopen(os.open(trace_path,os.O_WRONLY|os.O_CREAT|os.O_APPEND,0o600),'w')
    server=None
    if args.external_bridge:
        if not args.identity:raise ValueError('external bridge identity required')
        bridge=json.loads(Path(args.external_bridge).read_text())
        bridge_url=bridge['bridge_url'].rstrip('/')+'/'+args.identity
        bridge_token=bridge['bridge_token']
    else:
        server=http.server.HTTPServer(('127.0.0.1',0),Handler)
        server.token=secrets.token_hex(32);server.sandbox=Sandbox(Path(args.workspace),args.scratch)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        bridge_url=f'http://127.0.0.1:{server.server_port}'
        bridge_token=server.token
    config.update(loop_state=snapshot['state'],bridge_url=bridge_url,bridge_token=bridge_token,backend_id='thinkthread-poc',workspace_root='/workspace',home_dir=None,supports_atomic_write=False,supports_grep=False)
    worker=None;reader=None;retiring=None;trace_lock=threading.Lock()
    def journal(row):
        with trace_lock:
            trace.write(json.dumps(row)+'\n');trace.flush();os.fsync(trace.fileno())
    def retire():
        if worker is not None:
            retiring.set()
            if worker.poll() is None:worker.terminate()
            try:worker.wait(timeout=5)
            except subprocess.TimeoutExpired:worker.kill();worker.wait()
            reader.join(timeout=5)
            if reader.is_alive():raise ValueError('worker reader cleanup unverified')
            worker.stdin.close();worker.stdout.close()
    def spawn(turn_id, first=False):
        nonlocal worker,reader,retiring
        current=json.loads(state_path.read_bytes())
        bound=bind_policy(current,{'llm':config['llm'],'role_settings':binding['initial'],
                                    'step_role_settings':binding['step']})
        role=for_turn(bound);role['system_prompt']+=instructions
        bootstrap=copy.deepcopy(config);bootstrap['role_settings']=role
        bootstrap['loop_state']=current['worker_state']['state']
        env=os.environ.copy();env.pop('XGOVERNOR_XIAOO_WORKER_CONFIG',None)
        env.update(XGOVERNOR_XIAOO_WORKER_CONFIG_STDIN='1',PYTHONDONTWRITEBYTECODE='1')
        worker=subprocess.Popen([args.worker],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=sys.stderr,env=env)
        worker.stdin.write(json.dumps(bootstrap).encode()+b'\n');worker.stdin.flush()
        process=worker
        retiring=threading.Event();stop_reading=retiring
        if turn_id is not None:
            current['pending_turn']=turn_id;save(state_path,current)
            journal({'turn_id':turn_id,'policy':role,'policy_index':bound['completed_turns'],
                     'worker_pid':process.pid})
        def output():
            saw_terminal=False
            try:
                for line in iter(lambda:process.stdout.readline(MAX_RECORD+1),b''):
                    if len(line)>MAX_RECORD:raise ValueError('worker record size limit')
                    response=json.loads(line)
                    if response['kind']=='ready':
                        if first:
                            sys.stdout.buffer.write(line);sys.stdout.buffer.flush()
                        continue
                    if turn_id is None:raise ValueError('unsolicited worker output')
                    response['bridge_turn_id']=turn_id
                    if response['kind']=='state':
                        current=json.loads(state_path.read_bytes())
                        if current.get('pending_turn')!=turn_id:
                            raise ValueError('state outside pending turn')
                        current['worker_state']=response['state'];save(state_path,current)
                    if response['kind']=='event' and response['event']['kind'] in ['completed','failed','tool_activity']:
                        row={'turn_id':turn_id,'response':response}
                        if response['event']['kind'] in ['completed','failed']:
                            saw_terminal=True
                            row['usage_evidence']=usage_evidence(response)
                        journal(row)
                    sys.stdout.buffer.write(json.dumps(response).encode()+b'\n');sys.stdout.buffer.flush()
                if not stop_reading.is_set() and not saw_terminal:
                    raise ValueError('worker EOF before committed terminal')
            except Exception as error:
                save(session/'session.failed',{'error':str(error)})
                journal({'turn_id':turn_id,'bridge_error':str(error)})
                failure={'kind':'error','error':{'kind':'worker_unavailable',
                    'message':'worker output could not produce a terminal','retryable':False}}
                sys.stdout.buffer.write(json.dumps(failure).encode()+b'\n');sys.stdout.buffer.flush()
        reader=threading.Thread(target=output,daemon=True);reader.start()
        return role
    try:
        spawn(None,first=True)
        while True:
            line=sys.stdin.buffer.readline(MAX_RECORD+1)
            if not line or len(line)>MAX_RECORD:break
            request=json.loads(line)
            if request.get('kind')=='submit_turn':
                retire()
                if (session/'session.failed').exists():raise ValueError('failed conversation')
                request['ext']={'xiaoo':spawn(request['turn_id'])}
            worker.stdin.write(json.dumps(request).encode()+b'\n');worker.stdin.flush()
    finally:
        retire()
        if server is not None:server.shutdown();server.server_close()
        trace.close()
    return 0

if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--namespace-setup':
        try:namespace_setup(Path(sys.argv[2]),sys.argv[3],None)
        except Exception:
            print('Experimental sandbox setup rejected',file=sys.stderr);sys.exit(78)
    else:
        p=argparse.ArgumentParser();p.add_argument('--session',required=True);p.add_argument('--workspace',required=True);p.add_argument('--worker',required=True);p.add_argument('--config',required=True);p.add_argument('--scratch',required=True);p.add_argument('--instruction',action='append',default=[]);p.add_argument('--external-bridge');p.add_argument('--identity')
        try:
            sys.exit(launch(p.parse_args()))
        except ValueError as error:
            directory=os.environ.get('XGOVERNOR_TT_POC_TRACE_DIR')
            if directory:
                save(Path(directory)/('launcher-error-'+str(os.getpid())+'.json'),
                     {'code':str(error)})
            raise
