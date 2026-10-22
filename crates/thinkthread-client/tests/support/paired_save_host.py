#!/usr/bin/python3
"""Typed Management transport with durable fixture operations and private children."""
import fcntl
import json
import os
import struct
import sys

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
        with open(trace_path,"a") as trace: trace.write(json.dumps(dict(method=method,params=p))+"\n")
        result=None; error=None; operation=p.get("operationId")
        handle=dict(scope="thinkthread",operationId=operation,operationDigest=p.get("operationDigest"))
        if method=="handshake":
            result=dict(managementProtocolVersion=2,contractFingerprint=p["contractFingerprint"],hostVersion="fixture",hostBuildId="fixture",installationId="fixture",runtimeDefinitionSchemaRange=dict(minimum=1,maximum=1),runtimeStateSchemaRange=dict(minimum=1,maximum=1),supportedFeatures=[])
        elif method=="context.bind": result=dict(bound=True)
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
            else: error=dict(code="ThinkThreadNotFound",message="missing",retryable=False,delivery="not_sent")
        elif method=="thinkthread.fork":
            identity="child-"+operation; branch="branch-"+operation
            state["objects"][identity]=view(identity,"Ready",p["parentThinkthreadId"],branch)
            result=dict(operation=handle,thinkthreadId=identity,sourceThinkthreadId=p["sourceThinkthreadId"],parentThinkthreadId=p["parentThinkthreadId"],state="ready",fs="private",fsBranchId=branch)
        elif method in ("thinkthread.stop","thinkthread.remove"):
            targets=[]
            for identity in p["thinkthreadIds"]:
                if method=="thinkthread.stop": state["objects"][identity]["state"]="Stopped"
                else: state["objects"].pop(identity,None)
                targets.append(dict(thinkthreadId=identity,changed=True,accepted=True,status="stopped" if method.endswith("stop") else "removed"))
            result=dict(operation=handle,targets=targets)
        elif method=="checkpoint.create":
            identity="ckpt-"+operation; target=p["thinkthreadId"]; v=state["objects"][target]
            r=request(operation,"create",dict(kind="created",checkpointId=identity))
            state["requests"][r["requestId"]]=r
            state["checkpoints"][identity]=dict(id=identity,sourceThinkthreadId=target,sourcePresent=True,createdAtUnixMs="1",state="available",sourceContentRevision="1",sourceFsKind="private" if "fsBranchId" in v else "direct",sessionFormat=dict(id="fixture-native",version=1),boundary="terminal",sessionArtifactDigest="b"*64,sessionArtifactBytes="12",fsSnapshotId="snapshot-"+operation,fsLogicalBytes="1",createdByRequestId=r["requestId"],label=None)
            result=dict(operation=handle,request=r)
        elif method=="checkpoint.get":
            result=dict(state["checkpoints"][p["checkpointId"]])
            field=control.get("capture_field")
            if field and (not control.get("backing_only") or result["sourceThinkthreadId"]!=root_id): result[field]=control.get("capture_value","mismatch")
        elif method=="checkpoint.request.get":
            r=dict(state["requests"][p["requestId"]])
            if control.get("domain_state"): r["state"]=control["domain_state"]
            result=dict(request=r,continuationMessage=None,continuationRecovery=None,recoveryBlocker=None)
        elif method=="checkpoint.remove":
            state["checkpoints"].pop(p["checkpointId"],None)
            r=request(operation,"remove",dict(kind="removed",checkpointId=p["checkpointId"]))
            state["requests"][r["requestId"]]=r
            result=dict(operation=handle,request=r)
        elif method=="operation.get": result=state["operations"].get(p["operationId"])
        elif method=="message.send":
            mid="message-"+operation
            message=dict(messageId=mid,recipientThinkthreadId=p["recipientThinkthreadId"],text=p["text"],truncated=False,state="completed",createdAtUnixMs="1",completedAtUnixMs="2",replyText="fixture reply",replyTruncated=False)
            state["messages"][mid]=message
            result=dict(operation=handle,message=message)
        elif method in ("message.get","message.wait"): result=state["messages"][p["messageId"]]
        else: error=dict(code="UnsupportedMethod",message="fixture method unavailable",retryable=False,delivery="not_sent")
        if operation and result is not None:
            raw={k:v for k,v in result.items() if k!="operation"}
            state["operations"][operation]=dict(operation=handle,method=method,state="succeeded",acceptedAt="2026-01-01T00:00:00Z",result=raw)
        with open(state_path,"w") as out: json.dump(state,out)
        if control.get("drop_method")==method:
            control.pop("drop_method")
            with open(state_path+".control","w") as out:json.dump(control,out)
            sys.exit(0)
        if method=="thinkthread.get" and result is not None:
            result=dict(result);result["state"]=result["state"].lower();result["sessionState"]=result["sessionState"].lower()
        frame(req,result,error)
