#!/usr/bin/python3
"""Typed Management transport with durable fixture operations and private children."""
import base64
import hashlib
import fcntl
import json
import os
import struct
import sqlite3
import sys
import time

state_path = os.environ["XG_TEST_STATE"]
trace_path = os.environ["XG_TEST_TRACE"]
root_id = os.environ.get("XG_TEST_ROOT", "fixture-owned-root")
fs = os.environ.get("XG_TEST_FS", "/fixture")

def request(operation, kind, result, state="succeeded"):
    return dict(requestId="req-"+operation, kind=kind, state=state, phase="done" if state=="succeeded" else "accepted", result=result,
                resolvedIfContentRevision=None, continuation="none", continuationMessageId=None,
                executionResume="succeeded" if kind=="create" else None, executionStart=None,
                targetStateAtFinish="running", error=None, acceptedAt="1", finishedAt="2", expiresAt=None)

def view(identity, state, parent=None, branch=None):
    v=dict(thinkthreadId=identity,rootId=root_id,state=state,sessionState="Ready",agent="fixture",fs=fs,contentRevision="1",needsRecovery=False)
    if parent: v["parentId"]=parent
    if branch: v.update(fsBranchId=branch,fsBranchState="attached",derivation=dict(kind="fork",sourceThinkthreadId=root_id))
    return v

def frame(req, result=None, error=None):
    response=dict(protocolVersion=2,id=req["id"],ok=error is None)
    response["error" if error else "result"] = error if error else result
    data=json.dumps(response).encode()
    sys.stdout.buffer.write(struct.pack(">I",len(data))+data)
    sys.stdout.buffer.flush()

while True:
    prefix=sys.stdin.buffer.read(4)
    if not prefix: break
    req=json.loads(sys.stdin.buffer.read(struct.unpack(">I",prefix)[0]))
    method=req["method"]; p=req["params"]
    with open(state_path+".lock","a+") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        state=dict(objects={},operations={},checkpoints={},requests={},messages={})
        if os.path.exists(state_path):
            with open(state_path) as inp: state=json.load(inp)
        control={}
        if os.path.exists(state_path+".control"):
            with open(state_path+".control") as inp: control=json.load(inp)
        checked=False
        action=None
        if p.get("operationId") and method!="operation.get" and os.environ.get("XG_TEST_DB"):
            db=sqlite3.connect(os.environ["XG_TEST_DB"])
            if method=="message.cancel":
                row=db.execute("SELECT c.native_json,c.outcome_json,o.request_json FROM joint_turn_cancels c JOIN joint_operations o ON o.id=c.intent_id WHERE json_extract(c.native_json,'$.operation_id')=?",[p["operationId"]]).fetchone()
            else:
                row=db.execute("SELECT n.intent_json,n.outcome_json,o.request_json FROM joint_native_steps n JOIN joint_operations o ON o.id=n.intent_id WHERE n.operation_id=?",[p["operationId"]]).fetchone()
            assert row is not None
            identity,outcome,prepared=(json.loads(v) for v in row)
            action=(identity.get("journal") or {}).get("logical_action")
            if prepared.get("candidate") or prepared.get("candidate_load"):
                assert identity["method"]==method and identity["operation_id"]==p["operationId"] and identity["digest"]==p["operationDigest"]
                assert identity["params"]=={k:v for k,v in p.items() if k not in ("operationId","operationDigest")}
                assert outcome["state"]=="unknown"
                for previous in db.execute("SELECT outcome_json FROM joint_native_steps WHERE intent_id=? AND step<?",[prepared["context"]["intent_id"],identity["step"]]):
                    assert previous[0] is not None and json.loads(previous[0])["state"] in ("completed","failed","not_sent")
                holders=db.execute("SELECT count(*) FROM joint_fences WHERE kind IN ('source','candidate') AND holder=?",[prepared["context"]["intent_id"]]).fetchone()[0]
                assert holders==2
                checked=True
            db.close()
        if action and control.get("rewrite_action")==action:
            with open(control["rewrite_path"],"w") as rewritten: rewritten.write(control["rewrite_content"])
            control.pop("rewrite_action")
            with open(state_path+".control","w") as out: json.dump(control,out)
        with open(trace_path,"a") as trace: trace.write(json.dumps(dict(method=method,params=p,journal_checked=checked))+"\n")
        checkpoint_role="proof" if state.get("checkpoints",{}).get(p.get("checkpointId"),{}).get("sourceThinkthreadId")==root_id else "retained"
        result=None; error=None; operation=p.get("operationId")
        handle=dict(scope="thinkthread",operationId=operation,operationDigest=p.get("operationDigest"))
        fail = control.get("fail_method")==method and (not control.get("fail_action") or control["fail_action"]==action) and (not control.get("fail_backing_only") or p.get("thinkthreadId")!=root_id)
        if control.get("reject_method")==method:
            error=dict(code="RestoreRejected",message="injected explicit rejection",retryable=False,delivery="not_sent")
        elif fail:
            code=control.get("failure_code","ExecutionFailed")
            attempted="attempted-"+operation
            details=dict(thinkthreadId=attempted,fsSnapshotId="attempted-snapshot-"+operation)
            if code=="ChildDerivationCleanupRequired" and control.get("published_partial"):
                state["objects"][attempted]=view(attempted,"Stopped",root_id,"partial-branch-"+operation)
            error=dict(code=code,message="injected terminal failure",retryable=False,delivery="accepted",details=details if method=="thinkthread.fork" else None)
            state["operations"][operation]=dict(operation=handle,method=method,state="failed",acceptedAt="2026-01-01T00:00:00Z",error=error)
            if method in ("checkpoint.create","thinkthread.restore"):
                r=request(operation,"create" if method=="checkpoint.create" else "restore",None,"failed");r["error"]={"code":error["code"],"message":error["message"]}
                state["requests"][r["requestId"]]=r
            control.pop("fail_method")
            with open(state_path+".control","w") as out:json.dump(control,out)
        elif method=="handshake":
            result=dict(managementProtocolVersion=2,contractFingerprint=p["contractFingerprint"],hostVersion="fixture",hostBuildId="fixture",installationId="fixture",runtimeDefinitionSchemaRange=dict(minimum=1,maximum=1),runtimeStateSchemaRange=dict(minimum=1,maximum=1),supportedFeatures=[])
        elif method=="context.bind": result=dict(bound=True)
        elif method=="profile.show":
            profile_path=os.path.join(os.path.dirname(state_path),"config","fixture-profile.toml")
            with open(profile_path) as profile_input: effective=profile_input.read()
            result=dict(name=p["name"],schemaVersion=4,effectiveToml=control.get("effective_profile",effective),sources=[dict(kind="builtin",present=True)],revision="a"*64)
        elif method=="thinkthread.create":
            state["objects"][root_id]=view(root_id,"Ready")
            result=dict(operation=handle,thinkthreadId=root_id,changed=True)
        elif method=="thinkthread.start":
            state["objects"][p["thinkthreadId"]]["state"]="Running"
            result=dict(operation=handle,thinkthreadId=p["thinkthreadId"],changed=True)
        elif method=="thinkthread.get":
            result=state["objects"].get(p["thinkthreadId"])
            if result is not None:
                result=dict(result)
                if control.get("source_state") and p["thinkthreadId"]==root_id: result["state"]=control["source_state"]
                if p["thinkthreadId"]==root_id:
                    if control.get("source_session"):result["sessionState"]=control["source_session"]
                    if control.get("source_recovery"):result["needsRecovery"]=True
                else:
                    if control.get("view_field"):result[control["view_field"]]=control["view_value"]
                    if control.get("stop_fresh_running") and result["state"]=="Stopped":result["state"]="Running"
                    if control.get("restore_fresh_running") and result.get("lastRestoreRequestId"):result["state"]="Running"
            else: error=dict(code="ThinkThreadNotFound",message="missing",retryable=False,delivery="not_sent")
        elif method=="thinkthread.fork":
            identity="child-"+operation; branch="branch-"+operation
            state["objects"][identity]=view(identity,"Ready",p["parentThinkthreadId"],branch)
            state["objects"][identity]["derivation"]["sourceThinkthreadId"]=p["sourceThinkthreadId"]
            result=dict(operation=handle,thinkthreadId=identity,sourceThinkthreadId=p["sourceThinkthreadId"],parentThinkthreadId=p["parentThinkthreadId"],state="ready",fs="private",fsBranchId=branch)
        elif method in ("thinkthread.stop","thinkthread.remove"):
            targets=[]
            for identity in p["thinkthreadIds"]:
                if method=="thinkthread.stop": state["objects"][identity]["state"]="Stopped"
                else: state["objects"].pop(identity,None)
                targets.append(dict(thinkthreadId=identity,changed=True,accepted=True,status="stopped" if method.endswith("stop") else "removed"))
            result=dict(operation=handle,targets=targets)
        elif method=="thinkthread.restore":
            v=state["objects"][p["thinkthreadId"]]
            previous=v["contentRevision"]
            v["contentRevision"]=str(int(previous)+1)
            v.update(state="Stopped",restoredFromCheckpointId=p["checkpointId"],lastRestoreRequestId="req-"+operation)
            r=request(operation,"restore",dict(kind="restored",checkpointId=p["checkpointId"],thinkthreadId=p["thinkthreadId"],contentRevision=v["contentRevision"]))
            r["resolvedIfContentRevision"]=previous
            state["requests"][r["requestId"]]=r
            result=dict(operation=handle,request=request(operation,"restore",None,"accepted"))
        elif method=="checkpoint.create":
            identity="ckpt-"+operation; target=p["thinkthreadId"]; v=state["objects"][target]
            r=request(operation,"create",dict(kind="created",checkpointId=identity))
            state["requests"][r["requestId"]]=r
            state["checkpoints"][identity]=dict(id=identity,sourceThinkthreadId=target,sourcePresent=True,createdAtUnixMs="1",state="available",sourceContentRevision=v["contentRevision"],sourceFsKind="private" if "fsBranchId" in v else "direct",sessionFormat=dict(id="fixture-native",version=1),boundary="terminal",sessionArtifactDigest="b"*64,sessionArtifactBytes="12",fsSnapshotId="snapshot-"+operation,fsLogicalBytes="1",createdByRequestId=r["requestId"],label=None)
            result=dict(operation=handle,request=request(operation,"create",dict(kind="created",checkpointId=identity),"accepted"))
        elif method=="checkpoint.get":
            result=dict(state["checkpoints"].get(p["checkpointId"],{}))
            if not result: error=dict(code="CheckpointNotFound",message="missing",retryable=False,delivery="not_sent")
            field=control.get("capture_field")
            if field and (not control.get("backing_only") or result["sourceThinkthreadId"]!=root_id): result[field]=control.get("capture_value","mismatch")
        elif method=="checkpoint.request.get":
            r=dict(state["requests"][p["requestId"]])
            if control.get("domain_state"): r["state"]=control["domain_state"]
            sequence=control.get("domain_states")
            if sequence:
                counts=state.setdefault("domain_queries",{});index=counts.get(p["requestId"],0)
                r["state"]=sequence[min(index,len(sequence)-1)];counts[p["requestId"]]=index+1
            if "request_result" in control and (r["kind"]=="create" or control.get("restore_result")):r["result"]=control["request_result"]
            if control.get("request_not_found"):error=dict(code="CheckpointRequestNotFound",message="unknown request",retryable=False,delivery="not_sent")
            if "restore_result_value" in control and r["kind"]=="restore": r["result"]=control["restore_result_value"]
            result=dict(request=r,continuationMessage=None,continuationRecovery=None,recoveryBlocker=None)
        elif method=="checkpoint.remove":
            state["checkpoints"].pop(p["checkpointId"],None)
            r=request(operation,"remove",dict(kind="removed",checkpointId=p["checkpointId"]))
            state["requests"][r["requestId"]]=r
            result=dict(operation=handle,request=r)
        elif method=="operation.get":
            result=state["operations"].get(p["operationId"])
            if result is not None and result["method"]=="thinkthread.stop" and control.get("stop_domain"):
                result=dict(result);result["state"]=control["stop_domain"]
        elif method=="thinkthread.read":
            if control.get("reply_delay_method")==method: time.sleep(control.get("reply_delay_ms",0)/1000)
            data=base64.b64decode(state.setdefault("files",{}).setdefault(p["thinkthreadId"],{}).get(p["path"],""))
            frame(req,dict(thinkthreadId=p["thinkthreadId"],bytesRead=len(data)))
            if data: sys.stdout.buffer.write(struct.pack(">I",len(data))+data)
            sys.stdout.buffer.write(struct.pack(">I",0));sys.stdout.buffer.flush()
            continue
        elif method=="thinkthread.write":
            data=bytearray()
            while True:
                length=struct.unpack(">I",sys.stdin.buffer.read(4))[0]
                if length==0:break
                data.extend(sys.stdin.buffer.read(length))
            assert len(data)==p["byteLength"] and hashlib.sha256(data).hexdigest()==p["sha256"]
            state.setdefault("files",{}).setdefault(p["thinkthreadId"],{})[p["path"]]=base64.b64encode(data).decode()
            result=dict(operation=handle,thinkthreadId=p["thinkthreadId"],bytesWritten=len(data))
        elif method=="thinkthread.exec":
            result=dict(operation=handle,thinkthreadId=p["thinkthreadId"],reason="exited",code=0,stdoutBase64=base64.b64encode(b"fixture exec").decode(),stderrBase64="")
        elif method=="message.cancel":
            message=state["messages"][p["messageId"]];message.update(state="cancelled",replyText=None,replyTruncated=False,completedAtUnixMs="2")
            result=dict(operation=handle,message=message)
        elif method=="message.send":
            mid="message-"+operation
            message=dict(messageId=mid,recipientThinkthreadId=p["recipientThinkthreadId"],text=p["text"],truncated=False,state="awaiting_reply" if control.get("message_running") else "completed",createdAtUnixMs="1",completedAtUnixMs="2",replyText="fixture reply",replyTruncated=False)
            state["messages"][mid]=message
            result=dict(operation=handle,message=message)
        elif method in ("message.get","message.wait"): result=state["messages"][p["messageId"]]
        else: error=dict(code="UnsupportedMethod",message="fixture method unavailable",retryable=False,delivery="not_sent")
        if method=="thinkthread.fork" and result is not None and control.get("fork_field"):
            result[control["fork_field"]]=control["fork_value"]
        if method=="operation.get" and result is not None:
            result=dict(result)
            if control.get("operation_state_method")==result["method"]:result["state"]=control["operation_state"]
            if control.get("operation_result_method")==result["method"] and (not control.get("operation_backing_only") or result.get("result",{}).get("thinkthreadId")!=root_id):
                result["result"]=control.get("operation_result")
        if operation and result is not None and method!="operation.get":
            raw={k:v for k,v in result.items() if k!="operation"}
            state["operations"][operation]=dict(operation=handle,method=method,state="succeeded",acceptedAt="2026-01-01T00:00:00Z",completedAt="2026-01-01T00:00:01Z",result=raw)
            if control.get("fault_action")==action and "fault_result" in control:
                if method in ("checkpoint.create","thinkthread.restore"):state["requests"]["req-"+operation]["result"]=control["fault_result"]
                else:state["operations"][operation]["result"]=control["fault_result"]
        if operation and control.get("fault_action")==action and control.get("fault_result_field"):
            stored=state["requests"]["req-"+operation] if method in ("checkpoint.create","thinkthread.restore") else state["operations"][operation]
            stored["result"][control["fault_result_field"]]=control["fault_result_value"]
        with open(state_path,"w") as out: json.dump(state,out)
        target=p.get("thinkthreadId",p.get("sourceThinkthreadId",(p.get("thinkthreadIds") or [""])[0]))
        if control.get("gate_method")==method and (not control.get("gate_action") or control["gate_action"]==action) and (not control.get("gate_target") or (control["gate_target"]=="root")== (target==root_id)) and (not control.get("gate_checkpoint_role") or control["gate_checkpoint_role"]==checkpoint_role):
            gate=state_path+".gate"
            with open(gate+".reached","w") as out:json.dump(dict(method=method,params=p,result=result,error=error),out)
            if control.get("release_gate_lock"):fcntl.flock(lock,fcntl.LOCK_UN)
            until=time.monotonic()+30
            while os.path.exists(gate) and time.monotonic()<until:time.sleep(.02)
        if control.get("drop_method")==method:
            control.pop("drop_method")
            with open(state_path+".control","w") as out:json.dump(control,out)
            sys.exit(0)
        if method=="thinkthread.get" and result is not None:
            result=dict(result);result["state"]=result["state"].lower();result["sessionState"]=result["sessionState"].lower()
        if control.get("reply_delay_method")==method: time.sleep(control.get("reply_delay_ms",0)/1000)
        frame(req,result,error)
