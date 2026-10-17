//! Typed Management dispatch behind durable candidate admission; no lifecycle is registered.
use crate::{durable_operation::DurableOperationError, sdk};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use xgovernor_core::*;

pub struct CandidateManagementOperation<'a> {
    client: &'a sdk::ThinkThreadClient,
    repository: Arc<dyn SessionRepository>,
}

type Result<T> = std::result::Result<T, DurableOperationError>;

fn decode<T: DeserializeOwned>(v: Value) -> Result<T> {
    serde_json::from_value(v)
        .map_err(|_| DurableOperationError::Identity("candidate request encoding"))
}
fn encode<T: Serialize>(v: T) -> Result<Value> {
    serde_json::to_value(v)
        .map_err(|_| DurableOperationError::Identity("candidate result encoding"))
}
fn canonical<T: Serialize + DeserializeOwned>(v: &Value) -> Result<()> {
    if encode(decode::<T>(v.clone())?)? != *v {
        return Err(DurableOperationError::Identity(
            "noncanonical candidate parameters",
        ));
    }
    Ok(())
}

impl<'a> CandidateManagementOperation<'a> {
    pub fn new(client: &'a sdk::ThinkThreadClient, repository: Arc<dyn SessionRepository>) -> Self {
        Self { client, repository }
    }

    fn validate(&self, native: &JointNativeIntent) -> Result<()> {
        let p = &native.params;
        match native.method.as_str() {
            "thinkthread.create" => canonical::<sdk::ThinkThreadCreateRequest>(p)?,
            "thinkthread.fork" => canonical::<sdk::ThinkThreadForkRequest>(p)?,
            "thinkthread.start" | "thinkthread.get" => {
                canonical::<sdk::ThinkThreadTargetRequest>(p)?
            }
            "thinkthread.stop" => canonical::<sdk::ThinkThreadStopRequest>(p)?,
            "thinkthread.remove" => canonical::<sdk::ThinkThreadRemoveRequest>(p)?,
            "checkpoint.create" => canonical::<sdk::CheckpointCreateRequest>(p)?,
            "checkpoint.remove" | "checkpoint.get" => canonical::<sdk::CheckpointTargetRequest>(p)?,
            _ => {
                return Err(DurableOperationError::Identity(
                    "unsupported candidate method",
                ))
            }
        }
        if sdk::operation_digest(self.client.context(), &native.method, p)? != native.digest {
            return Err(DurableOperationError::Identity(
                "candidate context or digest changed",
            ));
        }
        Ok(())
    }

    pub async fn execute(&self, a: JointAdmission, name: &str) -> Result<JointNativeOutcome> {
        let pending = self.repository.get_candidate_operation(a.clone()).await?;
        let (step, old) = pending
            .steps
            .iter()
            .find(|(s, _)| s.native.step == name)
            .cloned()
            .ok_or(DurableOperationError::Identity("candidate step missing"))?;
        let native = &step.native;
        self.validate(native)?;
        if let Some(old) = &old {
            if matches!(
                old.state,
                NativeOperationState::Completed
                    | NativeOperationState::Failed
                    | NativeOperationState::NotSent
            ) {
                return Ok(old.clone());
            }
            return self.query(a, &step, old).await;
        }
        if self
            .repository
            .claim_joint_native_send(a.clone(), name.into())
            .await?
            .as_ref()
            != Some(native)
        {
            let pending = self.repository.get_candidate_operation(a.clone()).await?;
            let old = pending
                .steps
                .iter()
                .find(|(s, _)| s.native.step == name)
                .and_then(|(_, o)| o.as_ref())
                .ok_or(DurableOperationError::Identity(
                    "candidate claim result missing",
                ))?;
            return self.query(a, &step, old).await;
        }
        self.send(a, &step).await
    }

    async fn send(
        &self,
        a: JointAdmission,
        step: &CandidateNativeStep,
    ) -> Result<JointNativeOutcome> {
        let n = &step.native;
        let result = match n.method.as_str() {
            "thinkthread.create" => self
                .client
                .thinkthreads()
                .create_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "thinkthread.fork" => self
                .client
                .thinkthreads()
                .fork_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "thinkthread.start" => self
                .client
                .thinkthreads()
                .start_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "thinkthread.stop" => self
                .client
                .thinkthreads()
                .stop_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "thinkthread.remove" => self
                .client
                .thinkthreads()
                .remove_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "thinkthread.get" => self
                .client
                .thinkthreads()
                .get(decode(n.params.clone())?)
                .await
                .map(encode),
            "checkpoint.create" => self
                .client
                .checkpoints()
                .create_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "checkpoint.remove" => self
                .client
                .checkpoints()
                .remove_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
                .await
                .map(encode),
            "checkpoint.get" => self
                .client
                .checkpoints()
                .get(decode(n.params.clone())?)
                .await
                .map(encode),
            _ => {
                return Err(DurableOperationError::Identity(
                    "candidate method not admitted",
                ))
            }
        };
        match result {
            Ok(v) => self.save_reply(a, step, v?, false).await,
            Err(error) => {
                let absence = n.effect == NativeEffect::ObserveAbsence
                    && matches!(&error,sdk::ManagementError::Rejected(body) if (n.method=="checkpoint.get" && body.code=="CheckpointNotFound") || (n.method=="thinkthread.get" && body.code=="ThinkThreadNotFound"));
                if absence {
                    let (kind, id) = if n.method == "checkpoint.get" {
                        ("checkpoint", n.params["checkpointId"].as_str())
                    } else {
                        let pending = self.repository.get_candidate_operation(a.clone()).await?;
                        (
                            if step.target_binding.binding_id == pending.admission.root_binding_id {
                                "root"
                            } else {
                                "child"
                            },
                            n.params["thinkthreadId"].as_str(),
                        )
                    };
                    let id = id.ok_or(DurableOperationError::Identity("absence target missing"))?;
                    return self
                        .persist(
                            a,
                            n,
                            JointNativeOutcome {
                                state: NativeOperationState::Completed,
                                resources: vec![JointNativeObject {
                                    kind: kind.into(),
                                    id: id.into(),
                                }],
                                payload: json!({"absent":true}),
                            },
                        )
                        .await;
                }
                if matches!(&error,sdk::ManagementError::Rejected(body) if n.method=="checkpoint.remove" && body.code=="CheckpointInUse")
                {
                    return self
                        .persist(
                            a,
                            n,
                            JointNativeOutcome {
                                state: NativeOperationState::Failed,
                                resources: vec![],
                                payload: json!({"code":"CheckpointInUse"}),
                            },
                        )
                        .await;
                }
                let state = if error.delivery() == Some(sdk::Delivery::NotSent) {
                    NativeOperationState::NotSent
                } else {
                    NativeOperationState::Unknown
                };
                self.persist(
                    a,
                    n,
                    JointNativeOutcome {
                        state,
                        resources: vec![],
                        payload: json!({"delivery":"unresolved"}),
                    },
                )
                .await?;
                Err(error.into())
            }
        }
    }

    async fn query(
        &self,
        a: JointAdmission,
        step: &CandidateNativeStep,
        old: &JointNativeOutcome,
    ) -> Result<JointNativeOutcome> {
        let n = &step.native;
        if matches!(
            old.state,
            NativeOperationState::Completed
                | NativeOperationState::Failed
                | NativeOperationState::NotSent
        ) {
            return Ok(old.clone());
        }
        if ["thinkthread.get", "checkpoint.get"].contains(&n.method.as_str()) {
            return self.send(a, step).await;
        }
        if let Some(request_id) = old
            .payload
            .get("request")
            .and_then(|v| v.get("requestId"))
            .and_then(Value::as_str)
        {
            let root = n.params["runtimeThinkthreadId"].as_str().ok_or(
                DurableOperationError::Identity("checkpoint Runtime missing"),
            )?;
            let status = self
                .client
                .checkpoints()
                .get_request(sdk::CheckpointRequestGetRequest {
                    runtime_thinkthread_id: root.into(),
                    request_id: request_id.into(),
                })
                .await?;
            if status.request.request_id != request_id || status.recovery_blocker.is_some() {
                return Err(DurableOperationError::Identity(
                    "checkpoint request changed or recovery blocked",
                ));
            }
            return self
                .save_reply(a, step, json!({"request":encode(status.request)?}), true)
                .await;
        }
        let view = self
            .client
            .get_operation(sdk::OperationGetRequest {
                scope: sdk::OperationScope::ThinkThread,
                operation_id: n.operation_id.clone(),
            })
            .await?;
        if view.operation.operation_id != n.operation_id
            || view.operation.operation_digest != n.digest
            || view.operation.scope != sdk::OperationScope::ThinkThread
            || view.method != n.method
        {
            return Err(DurableOperationError::Identity(
                "candidate operation query identity changed",
            ));
        }
        let state = match view.state {
            sdk::OperationState::Accepted | sdk::OperationState::Running => {
                NativeOperationState::Accepted
            }
            sdk::OperationState::NeedsRecovery => NativeOperationState::NeedsRecovery,
            sdk::OperationState::Succeeded => NativeOperationState::Completed,
            sdk::OperationState::Failed => NativeOperationState::Failed,
        };
        if let Some(result) = view.result {
            if ["thinkthread.create", "thinkthread.fork"].contains(&n.method.as_str())
                && state != NativeOperationState::Completed
            {
                let mut resources = Vec::new();
                for (field, kind) in [
                    (
                        "thinkthreadId",
                        if n.method == "thinkthread.create" {
                            "root"
                        } else {
                            "child"
                        },
                    ),
                    ("fsBranchId", "branch"),
                ] {
                    if let Some(id) = result[field].as_str() {
                        resources.push(JointNativeObject {
                            kind: kind.into(),
                            id: id.into(),
                        });
                    }
                }
                return self
                    .persist(
                        a,
                        n,
                        JointNativeOutcome {
                            state,
                            resources,
                            payload: json!({"result":result}),
                        },
                    )
                    .await;
            }
            if state == NativeOperationState::Completed
                || n.method == "thinkthread.fork"
                || n.method.starts_with("checkpoint.")
            {
                let mut reply = result;
                if let Some(map) = reply.as_object_mut() {
                    map.insert("operation".into(), encode(view.operation)?);
                }
                return self.save_reply(a, step, reply, false).await;
            }
        }
        self.persist(
            a,
            n,
            JointNativeOutcome {
                state,
                resources: vec![],
                payload: old.payload.clone(),
            },
        )
        .await
    }

    async fn save_reply(
        &self,
        a: JointAdmission,
        step: &CandidateNativeStep,
        reply: Value,
        domain_query: bool,
    ) -> Result<JointNativeOutcome> {
        let n = &step.native;
        if !["thinkthread.get", "checkpoint.get"].contains(&n.method.as_str()) && !domain_query {
            let handle: sdk::OperationHandle = decode(reply["operation"].clone())?;
            if handle.operation_id != n.operation_id
                || handle.operation_digest != n.digest
                || handle.scope != sdk::OperationScope::ThinkThread
            {
                return Err(DurableOperationError::Identity(
                    "candidate mutation handle changed",
                ));
            }
        }
        let mut resources = vec![];
        let mut payload = json!({"result":reply});
        let mut state = NativeOperationState::Completed;
        match n.method.as_str() {
            "thinkthread.create" => {
                let id = reply["thinkthreadId"]
                    .as_str()
                    .ok_or(DurableOperationError::Identity("create target missing"))?;
                resources.push(JointNativeObject {
                    kind: "root".into(),
                    id: id.into(),
                });
            }
            "thinkthread.fork" => {
                let fork: sdk::ThinkThreadForkResult = decode(reply.clone())?;
                if fork.source_thinkthread_id != n.params["sourceThinkthreadId"]
                    || Some(fork.parent_thinkthread_id.as_str())
                        != n.params["parentThinkthreadId"].as_str()
                    || fork.fs != sdk::ThinkThreadForkFs::Private
                    || fork.state != "ready"
                {
                    return Err(DurableOperationError::Identity(
                        "fork source, parent or private branch changed",
                    ));
                }
                resources.push(JointNativeObject {
                    kind: "child".into(),
                    id: fork.thinkthread_id,
                });
                resources.push(JointNativeObject {
                    kind: "branch".into(),
                    id: fork
                        .fs_branch_id
                        .ok_or(DurableOperationError::Identity("fork branch missing"))?,
                });
            }
            "thinkthread.start" => {
                if reply["thinkthreadId"] != n.params["thinkthreadId"] {
                    return Err(DurableOperationError::Identity("start target changed"));
                }
            }
            "thinkthread.stop" | "thinkthread.remove" => {
                let targets: Vec<sdk::ThinkThreadTargetStatus> = decode(reply["targets"].clone())?;
                if targets.len() != 1
                    || Some(targets[0].thinkthread_id.as_str())
                        != n.params["thinkthreadIds"][0].as_str()
                {
                    return Err(DurableOperationError::Identity("batch target changed"));
                }
                let success = if n.method == "thinkthread.stop" {
                    "stopped"
                } else {
                    "removed"
                };
                let noop = if n.method == "thinkthread.stop" {
                    "already_stopped"
                } else {
                    "already_removed"
                };
                if !((targets[0].accepted && targets[0].status == success)
                    || (!targets[0].changed && targets[0].status == noop))
                {
                    state = NativeOperationState::Failed;
                }
            }
            "checkpoint.create" | "checkpoint.remove" => {
                let request: sdk::CheckpointRequestView = decode(reply["request"].clone())?;
                let raw = encode(&request)?;
                let expected_kind = if n.method == "checkpoint.create" {
                    "create"
                } else {
                    "remove"
                };
                if raw["kind"] != expected_kind {
                    return Err(DurableOperationError::Identity(
                        "checkpoint request kind changed",
                    ));
                }
                if let Some(sdk::CheckpointMainResult::Created { checkpoint_id }) = &request.result
                {
                    resources.push(JointNativeObject {
                        kind: "checkpoint".into(),
                        id: checkpoint_id.clone(),
                    });
                }
                state = match raw["state"].as_str() {
                    Some("accepted" | "running") => NativeOperationState::Accepted,
                    Some("succeeded") => NativeOperationState::Completed,
                    Some("failed") => NativeOperationState::Failed,
                    _ => NativeOperationState::NeedsRecovery,
                };
                payload = json!({"request":raw});
                // Persist request identity and partial main effects before any further observation.
                let intermediate = JointNativeOutcome {
                    state: if state == NativeOperationState::Completed {
                        NativeOperationState::Accepted
                    } else {
                        state.clone()
                    },
                    resources: resources.clone(),
                    payload: payload.clone(),
                };
                self.persist(a.clone(), n, intermediate).await?;
                if state == NativeOperationState::Completed && n.method == "checkpoint.create" {
                    let id = resources
                        .first()
                        .ok_or(DurableOperationError::Identity(
                            "capture lacks checkpoint identity",
                        ))?
                        .id
                        .clone();
                    let cp = self
                        .client
                        .checkpoints()
                        .get(sdk::CheckpointTargetRequest {
                            runtime_thinkthread_id: n.params["runtimeThinkthreadId"]
                                .as_str()
                                .unwrap()
                                .into(),
                            checkpoint_id: id.clone(),
                        })
                        .await?;
                    if cp.id != id
                        || cp.source_thinkthread_id != n.params["thinkthreadId"]
                        || cp.created_by_request_id != request.request_id
                        || encode(cp.state)? != "available"
                        || encode(cp.boundary)? == Value::Null
                    {
                        return Err(DurableOperationError::Identity(
                            "capture metadata binding changed",
                        ));
                    }
                    payload["checkpoint"] = encode(cp)?;
                }
            }
            "checkpoint.get" => {
                let cp: sdk::CheckpointRecord = decode(reply.clone())?;
                if cp.id != n.params["checkpointId"] {
                    return Err(DurableOperationError::Identity("checkpoint lookup changed"));
                }
                payload = json!({"checkpoint":encode(cp)?});
            }
            "thinkthread.get" => {
                let view: sdk::ThinkThreadView = decode(reply.clone())?;
                if view.thinkthread_id != n.params["thinkthreadId"] {
                    return Err(DurableOperationError::Identity("Child lookup changed"));
                }
                payload = json!({"view":encode(view)?});
            }
            _ => {
                return Err(DurableOperationError::Identity(
                    "candidate reply is unsupported",
                ))
            }
        }
        self.persist(
            a,
            n,
            JointNativeOutcome {
                state,
                resources,
                payload,
            },
        )
        .await
    }

    async fn persist(
        &self,
        a: JointAdmission,
        n: &JointNativeIntent,
        outcome: JointNativeOutcome,
    ) -> Result<JointNativeOutcome> {
        self.repository
            .record_joint_native_result(
                a,
                n.step.clone(),
                n.operation_id.clone(),
                n.digest.clone(),
                outcome.clone(),
            )
            .await?;
        Ok(outcome)
    }
}
