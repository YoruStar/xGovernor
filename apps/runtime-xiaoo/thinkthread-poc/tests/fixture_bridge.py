"""Real-SDK integration fixture, restricted to declared small files.

Not a general workspace exporter or a production OperationBackend. SDK clients
are supplied by the test owner; all Fs operations use public Host methods.
"""
import base64
import hashlib
import hmac
import http.server
import json
import os
import stat
from pathlib import Path
import secrets
import tempfile
import threading
import sys
sys.path.insert(0, str(Path(__file__).parents[1]))
from launcher import Sandbox, resolve, SANDBOX_UID, SANDBOX_GID

def prepare_workspace(workspace):
    """Map only an owned exported copy to the isolated tool's fixed identity."""
    workspace=Path(workspace)
    if workspace.is_symlink() or not workspace.is_dir():raise ValueError('fixture directory required')
    paths=list(workspace.iterdir())
    for path in paths:
        mode=path.lstat().st_mode
        if not stat.S_ISREG(mode) or mode&0o7000:raise ValueError('unsupported fixture copy')
    for path in paths:os.chown(path,SANDBOX_UID,SANDBOX_GID,follow_symlinks=False)
    os.chown(workspace,SANDBOX_UID,SANDBOX_GID,follow_symlinks=False)
    workspace.chmod(0o700)

class FileFixtureBridge:
    def __init__(self, scratch, sdk_factory, files):
        self.scratch=Path(scratch);self.sdk_factory=sdk_factory;self.files=set(files)
        self.bindings={};self.proofs=[];self.token=secrets.token_hex(32)
        if any('/' in p or p in ['', '.', '..'] for p in self.files):raise ValueError('fixture names required')
        owner=self
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self,*_):pass
            def do_POST(self):
                if not hmac.compare_digest(self.headers.get('Authorization',''),'Bearer '+owner.token):self.send_error(403);return
                parts=self.path.strip('/').split('/')
                if len(parts)!=3 or parts[1]!='v1' or parts[0] not in owner.bindings:self.send_error(404);return
                target,_,method=parts;binding=owner.bindings[target]
                if not binding['lock'].acquire(blocking=False):self.send_error(409);return
                try:
                    n=int(self.headers.get('Content-Length','0'))
                    if not 0<n<=65536:raise ValueError('fixture request bound')
                    body=json.loads(self.rfile.read(n));turn=self.headers.get('x-xgovernor-turn');operation=self.headers.get('x-xgovernor-operation')
                    if not turn or not operation:raise ValueError('scope missing')
                    message=binding['sdk'].ok('message.get',{'recipientThinkthreadId':target,'messageId':turn})
                    message=message.get('message',message)
                    if message['state'] not in ['queued','awaiting_reply']:raise ValueError('active Message required')
                    result=owner.dispatch(target,method,body,turn)
                    data=json.dumps(result).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
                except Exception as e:
                    detail=e.args[0] if e.args and isinstance(e.args[0],dict) else {}
                    owner.proofs.append({'target':target,'method':method,'status':'rejected','error_type':type(e).__name__,'native_error':detail.get('error',{}).get('code')})
                    data=b'{"code":"fixture_operation_rejected"}';self.send_response(400);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
                finally:binding['lock'].release()
        self.server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Handler)
        threading.Thread(target=self.server.serve_forever,daemon=True).start()
        self.url='http://127.0.0.1:'+str(self.server.server_port)
    def bind(self,target):
        if target in self.bindings:raise ValueError('duplicate fixture target')
        sdk=self.sdk_factory(target);sdk.ok('thinkthread.get',{'thinkthreadId':target})
        self.bindings[target]={'sdk':sdk,'lock':threading.Lock()}
    def close(self):
        self.server.shutdown();self.server.server_close()
        for b in self.bindings.values():b['sdk'].close()
    def name(self,path):
        p=resolve(path);name=p.removeprefix('/workspace/')
        if name not in self.files:raise ValueError('undeclared fixture file')
        return name
    def host(self,target,code,*args):
        r=self.bindings[target]['sdk'].ok('thinkthread.exec',{'thinkthreadId':target,'argv':['/usr/bin/python3','-c',code,*args],'cwd':'.','timeoutMs':'10000','maxOutputBytes':16384},True)
        if r['reason']!='exited' or r['code']!=0:raise ValueError('trusted fixture Host operation failed')
        return json.loads(base64.b64decode(r['stdoutBase64']))
    def manifest(self,target):
        code="import json,stat,hashlib,sys;from pathlib import Path;r={};\nfor name in json.loads(sys.argv[1]):\n p=Path(name)\n if p.is_symlink():raise ValueError('fixture symlink unsupported')\n if p.exists():\n  if not p.is_file() or p.stat().st_size>8192 or stat.S_IMODE(p.stat().st_mode)&0o7000:raise ValueError('fixture file unsupported')\n  r[name]={'mode':stat.S_IMODE(p.stat().st_mode),'sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'size':p.stat().st_size}\nprint(json.dumps(r))"
        return self.host(target,code,json.dumps(sorted(self.files)))
    def read(self,target,name):
        r=self.bindings[target]['sdk'].ok('thinkthread.read',{'thinkthreadId':target,'path':name,'maxBytes':8192})
        return base64.b64decode(r['dataBase64'])
    def write(self,target,name,data,mode):
        if len(data)>8192:raise ValueError('fixture file bound')
        self.bindings[target]['sdk'].ok('thinkthread.write',{'thinkthreadId':target,'path':name,'dataBase64':base64.b64encode(data).decode(),'maxBytes':8192},True)
        self.host(target,"import os,json,sys;os.chmod(sys.argv[1],int(sys.argv[2]));print('{}')",name,str(mode))
    def dispatch(self,target,method,body,turn):
        if method=='resolve':
            base=body.get('explicit_base') if body.get('base')=='explicit' else '/workspace'
            p=resolve(body['raw_path'],resolve(base or '/workspace'))
            if p!='/workspace':self.name(p)
            return {'path':p}
        if method=='stat':
            if body['path']=='/workspace':return {'exists':True,'kind':'directory','size_bytes':None}
            n=self.name(body['path']);m=self.manifest(target)
            return {'exists':n in m,'kind':'file' if n in m else None,'size_bytes':m[n]['size'] if n in m else None}
        if method=='read':return {'content_base64':base64.b64encode(self.read(target,self.name(body['path']))).decode()}
        if method=='write':
            n=self.name(body['path']);m=self.manifest(target)
            if body['mode']=='create' and n in m:raise ValueError('file exists')
            if body['mode'] not in ['create','overwrite']:raise ValueError('unsupported write mode')
            self.write(target,n,base64.b64decode(body['content_base64'],validate=True),m.get(n,{}).get('mode',0o600));return {'path':body['path'],'created':n not in m}
        if method!='exec':raise ValueError('unsupported fixture operation')
        before=self.manifest(target)
        with tempfile.TemporaryDirectory(prefix='external-fixture-',dir=self.scratch) as directory:
            workspace=Path(directory)/'workspace';workspace.mkdir()
            for n,v in before.items():
                data=self.read(target,n)
                if hashlib.sha256(data).hexdigest()!=v['sha256']:raise ValueError('fixture source changed')
                p=workspace/n;p.write_bytes(data);p.chmod(v['mode'])
            prepare_workspace(workspace)
            result=Sandbox(workspace,self.scratch).run('exec',body)
            after={};contents={}
            for p in workspace.iterdir():
                if p.name not in self.files or not p.is_file() or p.is_symlink() or p.stat().st_size>8192 or p.stat().st_mode&0o7000:raise ValueError('unsupported fixture output')
                data=p.read_bytes();after[p.name]={'sha256':hashlib.sha256(data).hexdigest(),'mode':p.stat().st_mode&0o777,'size':len(data)}
                contents[p.name]=data
            if self.manifest(target)!=before:raise ValueError('fixture source changed')
            for name,value in after.items():
                if before.get(name)!=value:self.write(target,name,contents[name],value['mode'])
            for n in before.keys()-after.keys():self.host(target,"import json,os,sys;os.unlink(sys.argv[1]);print('{}')",n)
            verified=self.manifest(target)
            if verified!=after:raise ValueError('fixture import mismatch')
            self.proofs.append({'target':target,'turn':turn,'before':before,'after':after,'status':'namespace_exited_and_public_sdk_import_verified','timed_out':result['timed_out'],'exit_code':result['exit_code']})
            return result
