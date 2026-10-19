//! Typed Management dispatch behind durable candidate admission; no lifecycle is registered.
use crate::{durable_operation::DurableOperationError, sdk};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use xgovernor_core::*;

#[path = "candidate_checkpoint.rs"]
mod checkpoint;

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
        let result = self.execute_inner(a.clone(), name).await;
        if let Err(original) = result {
            let pending = self.repository.get_candidate_operation(a.clone()).await?;
            if let Some((step, Some(old))) =
                pending.steps.iter().find(|(s, _)| s.native.step == name)
            {
                if !matches!(
                    old.state,
                    NativeOperationState::Completed
                        | NativeOperationState::Failed
                        | NativeOperationState::NotSent
                ) {
                    let mut held = old.clone();
                    held.payload["recovery_blocker"] =
                        json!("unresolved or mismatched original observation");
                    if let Err(persistence) = self.persist(a, &step.native, held).await {
                        return Err(DurableOperationError::RecoveryPersistence {
                            original: Box::new(original),
                            persistence: match persistence {
                                DurableOperationError::Repository(error) => error,
                                _ => SessionDomainError::Unavailable {
                                    message: persistence.to_string(),
                                },
                            },
                        });
                    }
                }
            }
            return Err(original);
        }
        result
    }

    async fn execute_inner(&self, a: JointAdmission, name: &str) -> Result<JointNativeOutcome> {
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
                for (field, expected) in [
                    (
                        "sourceThinkthreadId",
                        n.params["sourceThinkthreadId"].as_str(),
                    ),
                    (
                        "parentThinkthreadId",
                        n.params["parentThinkthreadId"].as_str(),
                    ),
                ] {
                    if result.get(field).is_some() && result[field].as_str() != expected {
                        return Err(DurableOperationError::Identity(
                            "partial result target changed",
                        ));
                    }
                }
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
            if matches!(
                state,
                NativeOperationState::Completed | NativeOperationState::Failed
            ) || n.method == "thinkthread.fork"
                || n.method.starts_with("checkpoint.")
            {
                let mut reply = result;
                if let Some(map) = reply.as_object_mut() {
                    map.insert("operation".into(), encode(view.operation)?);
                }
                if state == NativeOperationState::Failed {
                    reply["outerFailed"] = json!(true);
                } else if state == NativeOperationState::NeedsRecovery {
                    reply["outerNeedsRecovery"] = json!(true);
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
        let mut state = if reply["outerFailed"] == true {
            NativeOperationState::Failed
        } else {
            NativeOperationState::Completed
        };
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
                return self.save_checkpoint(a, step, reply).await;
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

    async fn save_checkpoint(
        &self,
        a: JointAdmission,
        step: &CandidateNativeStep,
        reply: Value,
    ) -> Result<JointNativeOutcome> {
        let n = &step.native;
        let pending = self.repository.get_candidate_operation(a.clone()).await?;
        let previous = pending
            .steps
            .iter()
            .find(|(s, _)| s.native.step == n.step)
            .and_then(|(_, o)| o.as_ref());
        let request: sdk::CheckpointRequestView = decode(reply["request"].clone())?;
        checkpoint::request(n, &request, previous)?;
        let raw = encode(&request)?;
        let mut state = match request.state {
            sdk::CheckpointRequestState::Accepted | sdk::CheckpointRequestState::Running => {
                NativeOperationState::Accepted
            }
            sdk::CheckpointRequestState::Succeeded => NativeOperationState::Completed,
            sdk::CheckpointRequestState::Failed => NativeOperationState::Failed,
            sdk::CheckpointRequestState::NeedsRecovery => NativeOperationState::NeedsRecovery,
        };
        let outer_failed = reply["outerFailed"] == true
            || previous.is_some_and(|o| o.payload["outer_failed"] == true);
        let outer_needs_recovery = reply["outerNeedsRecovery"] == true
            || previous.is_some_and(|o| o.payload["outer_needs_recovery"] == true);
        let mut payload = json!({"request":raw,"outer_failed":outer_failed,"outer_needs_recovery":outer_needs_recovery});
        let mut resources = Vec::new();
        if let Some(sdk::CheckpointMainResult::Created { checkpoint_id }) = &request.result {
            // Retain the committed identity and its reserved owner before metadata IO.
            // It is not an owned, verified checkpoint until exact metadata agrees.
            payload["pending_checkpoint"] =
                json!({"id":checkpoint_id,"owner_binding_id":step.target_binding.binding_id});
            payload["recovery_blocker"] = json!("checkpoint metadata pending");
            self.persist(
                a.clone(),
                n,
                JointNativeOutcome {
                    state: NativeOperationState::Accepted,
                    resources: vec![],
                    payload: payload.clone(),
                },
            )
            .await?;
            let cp = self
                .client
                .checkpoints()
                .get(sdk::CheckpointTargetRequest {
                    runtime_thinkthread_id: n.params["runtimeThinkthreadId"]
                        .as_str()
                        .unwrap()
                        .into(),
                    checkpoint_id: checkpoint_id.clone(),
                })
                .await?;
            let current = self
                .client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: n.params["thinkthreadId"].as_str().unwrap().into(),
                })
                .await?;
            checkpoint::metadata(n, &request, &cp, &current, &pending)?;
            resources.push(JointNativeObject {
                kind: "checkpoint".into(),
                id: checkpoint_id.clone(),
            });
            payload["checkpoint"] = encode(cp)?;
            payload["current_source"] = encode(current)?;
            payload.as_object_mut().unwrap().remove("recovery_blocker");
            if state != NativeOperationState::Completed || outer_failed || outer_needs_recovery {
                payload["recovery_blocker"] = json!("failed capture retains committed checkpoint");
            }
        } else if state != NativeOperationState::Completed {
            payload["recovery_blocker"] =
                json!("checkpoint request has not established its final effect");
        }
        if outer_needs_recovery {
            state = NativeOperationState::NeedsRecovery;
        } else if outer_failed {
            state = NativeOperationState::Failed;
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
