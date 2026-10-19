//! Exact live-Child Message adaptation using the shared durable turn journal.
use crate::{durable_operation::DurableManagementOperation, sdk, ManagementConfig};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use xgovernor_core::*;

#[derive(Clone)]
pub struct CandidateMessages {
    config: ManagementConfig,
    revision: String,
    runtime_kind: String,
    timeout_ms: u64,
}
fn unavailable(reason: &str) -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: reason.into(),
    }
}
impl CandidateMessages {
    pub fn new(
        config: ManagementConfig,
        revision: String,
        runtime_kind: String,
        timeout_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        config
            .validate()
            .map_err(|_| unavailable("invalid explicit Message deployment"))?;
        if revision.is_empty() || runtime_kind.is_empty() || !(1..=120000).contains(&timeout_ms) {
            return Err(unavailable("invalid Message configuration"));
        }
        Ok(Self {
            config,
            revision,
            runtime_kind,
            timeout_ms,
        })
    }
    async fn target(
        &self,
        session: &SessionRecord,
        repo: &Arc<dyn SessionRepository>,
    ) -> Result<(JointBinding, String, String, String), SessionDomainError> {
        let binding = session
            .execution_backing
            .joint()
            .cloned()
            .ok_or_else(|| unavailable("live binding missing"))?;
        if binding.owner_kind != CANDIDATE_OWNER_KIND
            || binding.configuration_revision != self.revision
            || session.runtime.runtime_kind != self.runtime_kind
            || session.tenant_id.is_some()
        {
            return Err(unsupported_joint("candidate_message_profile"));
        }
        let state = repo
            .get_joint_binding(binding.clone())
            .await?
            .ok_or_else(|| unavailable("live binding missing"))?;
        let root_binding = JointBinding {
            owner_kind: CANDIDATE_OWNER_KIND.into(),
            configuration_revision: self.revision.clone(),
            binding_id: state
                .creation
                .root_id
                .strip_prefix("root-binding:")
                .ok_or_else(|| unavailable("logical Root missing"))?
                .into(),
        };
        let root = repo
            .get_joint_binding(root_binding)
            .await?
            .ok_or_else(|| unavailable("Root binding missing"))?;
        let roots: Vec<_> = root.objects.iter().filter(|o| o.kind == "root").collect();
        let children: Vec<_> = state.objects.iter().filter(|o| o.kind == "child").collect();
        let branches: Vec<_> = state
            .objects
            .iter()
            .filter(|o| o.kind == "branch")
            .collect();
        if state.stage != "active"
            || root.stage != "active"
            || roots.len() != 1
            || children.len() != 1
            || branches.len() != 1
        {
            return Err(unavailable("live target ownership incomplete"));
        }
        Ok((
            binding,
            roots[0].id.clone(),
            children[0].id.clone(),
            branches[0].id.clone(),
        ))
    }
    fn ready(view: &sdk::ThinkThreadView, root: &str, child: &str, branch: &str) -> bool {
        view.thinkthread_id == child
            && view.root_id == root
            && view.parent_id.as_deref() == Some(root)
            && view.fs_branch_id.as_deref() == Some(branch)
            && view.state.eq_ignore_ascii_case("running")
            && view
                .session_state
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case("ready"))
            && !view.needs_recovery
    }
    pub async fn admit(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        request: session_protocol::SessionTurnRequest,
        turn_id: String,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnRecord, SessionDomainError> {
        if context.operation != "turn"
            || context.actor_role != Role::Admin
            || context.tenant_id.is_some()
            || context.owner_ref != ADMIN_OWNER_REF
            || context.runtime_kind != self.runtime_kind
            || context.configuration_revision != self.revision
            || context.source_runtime_id.as_deref() != Some(session.runtime_id.as_str())
            || request.runtime_id != session.runtime_id
            || request.llm.is_some()
            || request.reasoning_effort.is_some()
            || !request.ext.is_empty()
            || request.entry != Default::default()
            || !session.capabilities.runtime.is_empty()
            || !session.capabilities.sandbox.is_empty()
        {
            return Err(unsupported_joint("candidate_message_profile"));
        }
        let (binding, _, child, _) = self.target(&session, &repo).await?;
        let client = self
            .config
            .connect()
            .await
            .map_err(|_| unavailable("Message connection failed"))?;
        let params = json!({"recipientThinkthreadId":child,"text":request.text});
        let digest = sdk::operation_digest(client.context(), "message.send", &params)
            .map_err(|_| unavailable("Message digest failed"))?;
        client
            .close()
            .await
            .map_err(|_| unavailable("Message connection close failed"))?;
        if let Some(key) = request.client_request_id.as_ref() {
            if let Some(old) = repo
                .get_joint_turn(session.runtime_id.clone(), key.clone())
                .await?
            {
                if old.identity.input_digest != digest {
                    return Err(SessionDomainError::Conflict {
                        message: "Message idempotency input changed".into(),
                    });
                }
                return Ok(old);
            }
        }
        let state = repo
            .get_joint_binding(binding.clone())
            .await?
            .ok_or_else(|| unavailable("live binding missing"))?;
        let identity = JointTurnIdentity {
            turn_id,
            client_request_id: request.client_request_id,
            input_digest: digest.clone(),
        };
        let admission = repo
            .prepare_joint_operation(JointPrepareRequest {
                context,
                binding,
                root_id: state.creation.root_id,
                source_id: session.runtime_id.clone(),
                exclusive_root: true,
                parent_binding: None,
                reservations: vec![],
                publication_input: None,
                turn: Some(identity.clone()),
                native: vec![JointNativeIntent {
                    step: "message".into(),
                    operation_id: uuid::Uuid::new_v4().to_string(),
                    digest,
                    method: "message.send".into(),
                    params,
                    effect: NativeEffect::Mutate,
                    compensation: false,
                }],
            })
            .await?;
        Ok(JointTurnRecord {
            runtime_id: session.runtime_id,
            identity,
            admission,
            terminal: None,
        })
    }
    pub async fn resume(
        &self,
        pending: JointPendingOperation,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnTerminal, SessionDomainError> {
        let admission = pending.admission.clone();
        match self.resume_inner(pending, repo.clone()).await {
            Ok(value) => Ok(value),
            Err(original) => {
                if let Err(persistence) = repo
                    .block_candidate_turn(admission, "unresolved Child Message observation".into())
                    .await
                {
                    return Err(unavailable(&format!(
                        "{original}; candidate recovery persistence failed: {persistence}"
                    )));
                }
                Err(original)
            }
        }
    }
    async fn resume_inner(
        &self,
        pending: JointPendingOperation,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnTerminal, SessionDomainError> {
        if let Some(result) = repo.joint_turn_result(pending.admission.clone()).await? {
            return Ok(result);
        }
        if pending.request.context.operation != "turn"
            || pending.native.len() != 1
            || pending.request.turn.is_none()
            || pending.request.binding != pending.admission.binding
        {
            return Err(unavailable("persisted Child turn changed"));
        }
        let session = repo
            .get(&pending.request.source_id)
            .await?
            .ok_or_else(|| unavailable("turn Session missing"))?;
        let (_, root, child, branch) = self.target(&session, &repo).await?;
        let (native, prior) = &pending.native[0];
        if native.method != "message.send" || native.params["recipientThinkthreadId"] != child {
            return Err(unavailable("persisted Message recipient changed"));
        }
        let observed = tokio::time::timeout(Duration::from_millis(self.timeout_ms), async {
            let client = self
                .config
                .connect()
                .await
                .map_err(|_| unavailable("Message connection failed"))?;
            if prior.is_none() {
                let view = client
                    .thinkthreads()
                    .get(sdk::ThinkThreadTargetRequest {
                        thinkthread_id: child.clone(),
                    })
                    .await
                    .map_err(|_| unavailable("Message Ready unavailable"))?;
                if !Self::ready(&view, &root, &child, &branch) {
                    return Err(unavailable("live Child not Ready"));
                }
            }
            let bridge = DurableManagementOperation::new(&client, repo.clone());
            let outcome = loop {
                let outcome = bridge
                    .execute(pending.admission.clone(), &native.step)
                    .await
                    .map_err(|_| unavailable("Message unresolved; original UUID retained"))?;
                if matches!(
                    outcome.state,
                    NativeOperationState::Completed | NativeOperationState::Failed
                ) {
                    break outcome;
                }
                if outcome.state == NativeOperationState::NotSent {
                    return Err(unavailable("Message non-delivery requires reconciliation"));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            };
            let id = outcome
                .resources
                .iter()
                .find(|o| o.kind == "message")
                .ok_or_else(|| unavailable("original Message identity missing"))?
                .id
                .clone();
            loop {
                let message = client
                    .messages()
                    .wait(sdk::MessageWaitRequest {
                        recipient_thinkthread_id: child.clone(),
                        message_id: id.clone(),
                        timeout_ms: 250u64.into(),
                    })
                    .await
                    .map_err(|_| unavailable("Message terminal unavailable"))?;
                if message.message_id != id
                    || message.recipient_thinkthread_id != child
                    || message.text != native.params["text"].as_str().unwrap_or("")
                    || message.truncated
                {
                    return Err(unavailable("Message identity or input changed"));
                }
                if !matches!(
                    message.state,
                    sdk::MessageState::Completed
                        | sdk::MessageState::Failed
                        | sdk::MessageState::Cancelled
                ) {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                let view = client
                    .thinkthreads()
                    .get(sdk::ThinkThreadTargetRequest {
                        thinkthread_id: child.clone(),
                    })
                    .await
                    .map_err(|_| unavailable("terminal Ready unavailable"))?;
                let ready = repo
                    .record_candidate_turn_observation(
                        pending.admission.clone(),
                        serde_json::to_value(&message)
                            .map_err(|_| unavailable("Message encoding"))?,
                        serde_json::to_value(&view).map_err(|_| unavailable("Ready encoding"))?,
                    )
                    .await?;
                if !ready || !Self::ready(&view, &root, &child, &branch) {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                let failed = outcome.state == NativeOperationState::Failed
                    || message.state != sdk::MessageState::Completed
                    || message.reply_truncated
                    || message.reply_text.is_none();
                let terminal = JointTurnTerminal {
                    message_id: Some(id),
                    reply: if failed { None } else { message.reply_text },
                    failure: failed.then(|| "message_failed".into()),
                    completed_at_ms: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                };
                client
                    .close()
                    .await
                    .map_err(|_| unavailable("Message close failed before settlement"))?;
                return Ok(terminal);
            }
        })
        .await
        .map_err(|_| unavailable("Child Message deadline; durable fences retained"))??;
        repo.finish_joint_turn(pending.admission.clone(), observed)
            .await?;
        repo.joint_turn_result(pending.admission)
            .await?
            .ok_or_else(|| unavailable("settled turn result missing"))
    }
    pub async fn submit(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        request: session_protocol::SessionTurnRequest,
        turn_id: String,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnSubmission, SessionDomainError> {
        let admitted = self
            .admit(context, session, request, turn_id.clone(), repo.clone())
            .await?;
        if admitted.identity.turn_id != turn_id {
            return Ok(JointTurnSubmission {
                turn_id: admitted.identity.turn_id,
                terminal: None,
            });
        }
        let owner = self.clone();
        Ok(JointTurnSubmission {
            turn_id,
            terminal: Some(Box::pin(async move {
                let pending = repo
                    .pending_joint_operations()
                    .await?
                    .into_iter()
                    .find(|p| p.admission == admitted.admission);
                match pending {
                    Some(pending) => owner.resume(pending, repo).await,
                    None => repo
                        .joint_turn_result(admitted.admission)
                        .await?
                        .ok_or_else(|| unavailable("turn journal missing")),
                }
            })),
        })
    }
}
