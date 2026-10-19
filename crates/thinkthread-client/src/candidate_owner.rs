//! Explicit, unregistered lifecycle owner for a single controlled Root family.
use crate::{
    candidate_message::CandidateMessages, candidate_operation::CandidateManagementOperation, sdk,
    ManagementConfig,
};
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use xgovernor_core::{
    candidate_manifest::CollectorLimits, candidate_seed::inspect_candidate_seed, *,
};

pub const CANDIDATE_RUNTIME_KIND: &str = "thinkthread-candidate";

#[derive(Clone)]
pub struct CandidateSessionOwner {
    pub(crate) config: ManagementConfig,
    pub(crate) create: sdk::ThinkThreadCreateRequest,
    pub(crate) policy: CandidatePolicy,
    pub(crate) limits: CollectorLimits,
    family_id: String,
    seed_digest: String,
    timeout_ms: u64,
}
pub(crate) fn unavailable(message: &str) -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: message.into(),
    }
}
fn conflict(message: &str) -> SessionDomainError {
    SessionDomainError::Conflict {
        message: message.into(),
    }
}
pub(crate) fn encode<T: Serialize>(value: T) -> Result<Value, SessionDomainError> {
    serde_json::to_value(value).map_err(|_| unavailable("candidate encoding failed"))
}
pub(crate) fn canonical<T: Serialize + DeserializeOwned>(
    value: Value,
) -> Result<Value, SessionDomainError> {
    encode(
        serde_json::from_value::<T>(value)
            .map_err(|_| unavailable("candidate parameters invalid"))?,
    )
}
impl CandidateSessionOwner {
    /// Assembly supplies one exclusive mounted volume and import profile per family.
    /// Constructing an owner does not register or enable a production backend.
    pub fn new(
        config: ManagementConfig,
        create: sdk::ThinkThreadCreateRequest,
        policy: CandidatePolicy,
        limits: CollectorLimits,
        family_id: String,
        timeout_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        config
            .validate()
            .map_err(|_| unavailable("invalid candidate deployment"))?;
        limits.validate()?;
        if family_id.trim().is_empty()
            || policy.sdk_fingerprint != crate::EXPECTED_CONTRACT_FINGERPRINT
            || policy.configuration_revision.trim().is_empty()
            || !(1..=300000).contains(&timeout_ms)
            || create.allow_shared_fs
            || create.fs.as_ref() != Some(&config.fs_root)
            || policy.target_replicas != 2
        {
            return Err(conflict("invalid controlled candidate profile"));
        }
        let bounds = policy
            .resource_size_bounds
            .as_ref()
            .ok_or_else(|| conflict("candidate capacity missing"))?;
        bounds.disk_units(
            &CandidateOperationKind::Open,
            &policy.deployment_fingerprint,
            2,
        )?;
        bounds.disk_units(
            &CandidateOperationKind::Save,
            &policy.deployment_fingerprint,
            2,
        )?;
        let seed_digest = inspect_candidate_seed(&config.fs_root, bounds, &limits)?.digest;
        Ok(Self {
            config,
            create,
            policy,
            limits,
            family_id,
            seed_digest,
            timeout_ms,
        })
    }
    pub(crate) fn binding(&self, id: String) -> JointBinding {
        JointBinding {
            owner_kind: CANDIDATE_OWNER_KIND.into(),
            binding_id: id,
            configuration_revision: self.policy.configuration_revision.clone(),
        }
    }
    fn root_binding(&self) -> JointBinding {
        self.binding(format!("candidate-root:{}", self.family_id))
    }
    fn validate_context(
        &self,
        context: &JointOperationContext,
        operation: &str,
    ) -> Result<(), SessionDomainError> {
        if context.actor_role != Role::Admin
            || context.tenant_id.is_some()
            || context.owner_ref != ADMIN_OWNER_REF
            || context.runtime_kind != CANDIDATE_RUNTIME_KIND
            || context.configuration_revision != self.policy.configuration_revision
            || context.operation != operation
        {
            return Err(unsupported_joint("candidate_profile"));
        }
        Ok(())
    }
    pub(crate) async fn step(
        &self,
        client: &sdk::ThinkThreadClient,
        repo: &Arc<dyn SessionRepository>,
        admission: &JointAdmission,
        name: &str,
        method: &str,
        params: Value,
        effect: NativeEffect,
        target: &JointBinding,
        source: Option<JointBinding>,
        sequence: u32,
    ) -> Result<JointNativeOutcome, SessionDomainError> {
        let pending = repo.get_candidate_operation(admission.clone()).await?;
        let digest = sdk::operation_digest(client.context(), method, &params)
            .map_err(|_| unavailable("candidate digest failed"))?;
        let native =
            if let Some((old, _)) = pending.steps.iter().find(|(s, _)| s.native.step == name) {
                if old.native.method != method
                    || old.native.params != params
                    || old.native.digest != digest
                    || old.native.effect != effect
                    || old.target_binding != *target
                    || old.source_binding != source
                    || old.sequence != sequence
                {
                    return Err(conflict("persisted candidate step changed"));
                }
                old.native.clone()
            } else {
                JointNativeIntent {
                    step: name.into(),
                    operation_id: uuid::Uuid::new_v4().to_string(),
                    digest,
                    method: method.into(),
                    params,
                    effect,
                    compensation: false,
                }
            };
        repo.append_candidate_native_step(
            admission.clone(),
            CandidateNativeStep {
                native,
                attempt_id: Some(pending.admission.active_attempt_id),
                sequence,
                target_binding: target.clone(),
                source_binding: source,
            },
        )
        .await?;
        let bridge = CandidateManagementOperation::new(client, repo.clone());
        let operation = async {
            loop {
                let outcome = bridge
                    .execute(admission.clone(), name)
                    .await
                    .map_err(|error| match error {
                        crate::durable_operation::DurableOperationError::Repository(error) => error,
                        _ => unavailable("candidate effect unresolved; original UUID retained"),
                    })?;
                match outcome.state {
                    NativeOperationState::Completed => return Ok(outcome),
                    NativeOperationState::Failed
                    | NativeOperationState::NotSent
                    | NativeOperationState::NeedsRecovery => {
                        return Err(unavailable(
                            "candidate step failed; ownership and reservations retained",
                        ))
                    }
                    _ => tokio::time::sleep(Duration::from_millis(25)).await,
                }
            }
        };
        tokio::time::timeout(Duration::from_millis(self.timeout_ms), operation)
            .await
            .map_err(|_| SessionDomainError::Timeout {
                operation: method.into(),
                timeout_ms: self.timeout_ms,
            })?
    }
    pub(crate) async fn observe(
        &self,
        client: &sdk::ThinkThreadClient,
        repo: &Arc<dyn SessionRepository>,
        a: &JointAdmission,
        name: &str,
        target: &JointBinding,
        id: &str,
        root: &str,
        branch: Option<&str>,
        stopped: bool,
        sequence: u32,
    ) -> Result<CandidateObservation, SessionDomainError> {
        let outcome = self
            .step(
                client,
                repo,
                a,
                name,
                "thinkthread.get",
                json!({"thinkthreadId":id}),
                NativeEffect::Mutate,
                target,
                None,
                sequence,
            )
            .await?;
        let view = &outcome.payload["view"];
        if view["thinkthreadId"] != id
            || view["rootId"] != root
            || view["fs"] != encode(&self.config.fs_root)?
            || view["needsRecovery"] != false
            || view["parentId"].as_str() != branch.map(|_| root)
            || view["fsBranchId"].as_str() != branch
            || view["state"]
                .as_str()
                .map(str::to_ascii_lowercase)
                .as_deref()
                != Some(if stopped { "stopped" } else { "running" })
            || (!stopped
                && view["sessionState"]
                    .as_str()
                    .map(str::to_ascii_lowercase)
                    .as_deref()
                    != Some("ready"))
        {
            return Err(unavailable(
                "candidate exact lifecycle projection is not verified",
            ));
        }
        let observation = CandidateObservation {
            observation_id: format!("{}:{name}", a.intent_id),
            target_binding_id: target.binding_id.clone(),
            native_id: id.into(),
            branch_id: branch.map(str::to_owned),
            native_parent_id: branch.map(|_| root.into()),
            root_runtime_generation: 1,
            state: if stopped { "stopped" } else { "running" }.into(),
            session_ready: !stopped,
            needs_recovery: false,
            original_step: name.into(),
            result_digest: CandidateObservation::digest_for_view(view)
                .map_err(|_| unavailable("candidate projection encoding"))?,
        };
        repo.record_candidate_observation(a.clone(), observation.clone())
            .await?;
        Ok(observation)
    }
    async fn resume_open(
        &self,
        pending: CandidatePendingOperation,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.validate_context(&pending.request.context, "open")?;
        if encode(&pending.request.policy)? != encode(&self.policy)?
            || pending.request.root_binding != self.root_binding()
            || pending.request.native.method != "thinkthread.create"
            || pending.request.native.params != encode(&self.create)?
        {
            return Err(conflict("persisted candidate deployment changed"));
        }
        let a = pending.admission.joint;
        let record = pending
            .request
            .publication_input
            .ok_or_else(|| unavailable("candidate publication input missing"))?;
        if record.runtime.state["deployment_seed_digest"] != self.seed_digest
            || record.runtime.runtime_kind != CANDIDATE_RUNTIME_KIND
            || record.workspace.root != self.config.fs_root.to_string_lossy()
            || record.execution_backing.joint() != Some(&a.binding)
        {
            return Err(conflict("persisted candidate import profile changed"));
        }
        if pending.stage == "published" {
            return repo.publish_joint_session(a, record).await;
        }
        let client = self
            .config
            .connect()
            .await
            .map_err(|_| unavailable("candidate connection failed"))?;
        let result=async {
            let root_binding=self.root_binding();
            let created=self.step(&client,&repo,&a,"create","thinkthread.create",encode(&self.create)?,NativeEffect::Create,&root_binding,None,0).await?;
            let root=created.resources.iter().find(|o|o.kind=="root").ok_or_else(|| unavailable("candidate Root identity missing"))?.id.clone();
            self.step(&client,&repo,&a,"root-start","thinkthread.start",json!({"thinkthreadId":root}),NativeEffect::Mutate,&root_binding,None,1).await?;
            self.observe(&client,&repo,&a,"root-ready",&root_binding,&root,&root,None,false,2).await?;
            let current=inspect_candidate_seed(&self.config.fs_root,self.policy.resource_size_bounds.as_ref().unwrap(),&self.limits)?;
            if current.digest!=self.seed_digest { return Err(conflict("deployment seed changed before private fork")); }
            let fork=self.step(&client,&repo,&a,"fork","thinkthread.fork",canonical::<sdk::ThinkThreadForkRequest>(json!({"sourceThinkthreadId":root,"parentThinkthreadId":root,"fs":"private"}))?,NativeEffect::Create,&a.binding,Some(root_binding),3).await?;
            let child=fork.resources.iter().find(|o|o.kind=="child").ok_or_else(|| unavailable("candidate Child identity missing"))?.id.clone();
            let branch=fork.resources.iter().find(|o|o.kind=="branch").ok_or_else(|| unavailable("candidate branch identity missing"))?.id.clone();
            self.step(&client,&repo,&a,"child-start","thinkthread.start",json!({"thinkthreadId":child}),NativeEffect::Mutate,&a.binding,None,4).await?;
            self.observe(&client,&repo,&a,"child-ready",&a.binding,&child,&root,Some(&branch),false,5).await?;
            self.observe(&client,&repo,&a,"root-ready-final",&self.root_binding(),&root,&root,None,false,6).await?;
            let active=repo.get_candidate_operation(a.clone()).await?.admission.active_attempt_id;
            repo.select_candidate_attempt(a.clone(),active).await?;
            repo.publish_joint_session(a,record).await
        }.await;
        let closed = client
            .close()
            .await
            .map_err(|_| unavailable("candidate connection close failed"));
        match result {
            Err(error) => Err(error),
            Ok(record) => {
                closed?;
                Ok(record)
            }
        }
    }
}

#[async_trait]
impl JointSessionLifecycle for CandidateSessionOwner {
    fn owner_kind(&self) -> &str {
        CANDIDATE_OWNER_KIND
    }
    fn configuration_revision(&self) -> &str {
        &self.policy.configuration_revision
    }
    async fn open(
        &self,
        context: JointOperationContext,
        input: JointOpenInput,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.validate_context(&context, "open")?;
        if inspect_candidate_seed(
            &self.config.fs_root,
            self.policy.resource_size_bounds.as_ref().unwrap(),
            &self.limits,
        )?
        .digest
            != self.seed_digest
        {
            return Err(conflict(
                "deployment seed changed before bootstrap admission",
            ));
        }
        if !input.capabilities.runtime.is_empty()
            || !input.capabilities.sandbox.is_empty()
            || input.normalized.isolation.boundary != IsolationBoundary::Host
            || input.normalized.workspace.root != self.config.fs_root.to_string_lossy()
            || input.request.llm.is_some()
            || input.normalized.llm.is_some()
            || !input.request.ext.is_empty()
        {
            return Err(unsupported_joint("candidate_open_profile"));
        }
        let runtime_id = context
            .target_runtime_id
            .clone()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| conflict("candidate public target missing"))?;
        let binding = self.binding(format!("candidate-live:{runtime_id}"));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| unavailable("clock before epoch"))?
            .as_millis() as u64;
        let record = SessionRecord {
            execution_backing: SessionExecutionBacking::JointV1 {
                binding: binding.clone(),
            },
            runtime_id: runtime_id.clone(),
            conversation_id: input.request.conversation_id.clone(),
            sender_id: input.request.sender_id.clone(),
            status: SessionStatus::Idle,
            created_at_ms: now,
            updated_at_ms: now,
            workspace: input.normalized.workspace,
            isolation: input.normalized.isolation,
            capabilities: input.capabilities,
            runtime: OpaqueRuntimeState {
                runtime_kind: CANDIDATE_RUNTIME_KIND.into(),
                schema_version: 1,
                state: json!({"binding_id":binding.binding_id,"deployment_seed_digest":self.seed_digest}),
            },
            llm: None,
            lease: input.normalized.lease,
            lineage: None,
            last_error: None,
            tenant_id: None,
            created_by: context.principal.clone(),
        };
        let input_digest = CandidateObservation::digest_for_view(&json!([
            &context,
            &input.request,
            &record.workspace,
            &record.isolation,
            &record.capabilities,
            &record.lease,
            &self.seed_digest
        ]))
        .map_err(|_| unavailable("candidate input encoding"))?[7..]
            .to_owned();
        let client = self
            .config
            .connect()
            .await
            .map_err(|_| unavailable("candidate preflight connection failed"))?;
        let params = encode(&self.create)?;
        let digest = sdk::operation_digest(client.context(), "thinkthread.create", &params)
            .map_err(|_| unavailable("candidate create digest failed"))?;
        client
            .close()
            .await
            .map_err(|_| unavailable("candidate preflight close failed"))?;
        let root_binding = self.root_binding();
        let disk = self
            .policy
            .resource_size_bounds
            .as_ref()
            .unwrap()
            .disk_units(
                &CandidateOperationKind::Open,
                &self.policy.deployment_fingerprint,
                2,
            )?;
        let mut request = CandidatePrepareRequest {
            context,
            kind: CandidateOperationKind::Open,
            binding: binding.clone(),
            root_binding: root_binding.clone(),
            policy: self.policy.clone(),
            input_digest,
            expected_binding_generation: 1,
            source_binding: None,
            manifest: None,
            allocations: [
                ("session", 1, binding.binding_id.clone()),
                ("root", 1, root_binding.binding_id.clone()),
                ("replica", 1, binding.binding_id.clone()),
                ("disk", disk, binding.binding_id.clone()),
            ]
            .into_iter()
            .map(|(kind, units, owner)| CandidateAllocation {
                allocation_id: format!("{}:{kind}", binding.binding_id),
                owner_binding_id: owner,
                kind: kind.into(),
                units,
                object: None,
            })
            .collect(),
            native: JointNativeIntent {
                step: "create".into(),
                operation_id: uuid::Uuid::new_v4().to_string(),
                digest,
                method: "thinkthread.create".into(),
                params,
                effect: NativeEffect::Create,
                compensation: false,
            },
            publication_input: Some(record),
        };
        let mut admitted = None;
        for _ in 0..2 {
            if let Some(old) = repo.get_joint_binding(binding.clone()).await? {
                let saved = old
                    .creation
                    .publication_input
                    .ok_or_else(|| conflict("existing candidate input missing"))?;
                let proposed = request.publication_input.as_mut().unwrap();
                proposed.created_at_ms = saved.created_at_ms;
                proposed.updated_at_ms = saved.updated_at_ms;
                if encode(proposed)? != encode(&saved)?
                    || encode(&old.creation.context)? != encode(&request.context)?
                {
                    return Err(conflict("candidate open replay input changed"));
                }
                request.native.operation_id = old
                    .creation
                    .native
                    .first()
                    .ok_or_else(|| conflict("candidate create intent missing"))?
                    .operation_id
                    .clone();
            }
            match repo.prepare_candidate_operation(request.clone()).await {
                Ok(value) => {
                    admitted = Some(value);
                    break;
                }
                Err(SessionDomainError::Conflict { .. })
                    if repo.get_joint_binding(binding.clone()).await?.is_some() =>
                {
                    continue
                }
                Err(error) => return Err(error),
            }
        }
        let admission = admitted.ok_or_else(|| conflict("candidate open admission conflict"))?;
        let a = admission.joint;
        let pending = repo.get_candidate_operation(a.clone()).await?;
        let record = pending.request.publication_input.clone();
        match self.resume_open(pending, repo.clone()).await {
            Ok(record) => Ok(record),
            Err(error) => {
                if repo.get_candidate_operation(a.clone()).await?.stage == "published" {
                    return repo
                        .publish_joint_session(
                            a,
                            record
                                .ok_or_else(|| unavailable("candidate committed input missing"))?,
                        )
                        .await;
                }
                Err(error)
            }
        }
    }
    async fn submit_turn(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        request: session_protocol::SessionTurnRequest,
        turn_id: String,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnSubmission, SessionDomainError> {
        self.validate_context(&context, "turn")?;
        let messages = CandidateMessages::new(
            self.config.clone(),
            self.policy.configuration_revision.clone(),
            CANDIDATE_RUNTIME_KIND.into(),
            self.timeout_ms.min(120000),
        )?;
        messages
            .submit(context, session, request, turn_id, repo)
            .await
    }
    async fn reconcile(
        &self,
        pending: JointPendingOperation,
        repo: Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        if pending.request.context.operation == "turn" {
            CandidateMessages::new(
                self.config.clone(),
                self.policy.configuration_revision.clone(),
                CANDIDATE_RUNTIME_KIND.into(),
                self.timeout_ms.min(120000),
            )?
            .resume(pending, repo)
            .await?;
            return Ok(());
        }
        if pending.request.context.operation != "open" {
            return Err(unsupported_joint("candidate_reconcile"));
        }
        self.validate_context(&pending.request.context, "open")?;
        self.resume_open(repo.get_candidate_operation(pending.admission).await?, repo)
            .await?;
        Ok(())
    }
}
