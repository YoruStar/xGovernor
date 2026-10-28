//! Immutable server-side release references and fail-closed execution admission.
use crate::{
    host::{management_config_digest, CandidateHostOwner},
    root_owner::*,
    sdk, ManagementConfig, EXPECTED_CONTRACT_FINGERPRINT, RELEASE_EVIDENCE_PREFIX, RELEASE_REF,
    RELEASE_VERSION,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use xgovernor_core::*;

pub const SDK_COMMIT: &str = "6bef28e824b682cb7a2452855248a600af3c3491";
pub const RPM_SHA256: &str = "7bdd0ec5f395cafbec4bef869f0468fb41ab8c0c4cedc26c0eefed7e91dcc939";
fn default_false<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    Ok(Option::<bool>::deserialize(d)?.unwrap_or(false))
}
fn is_false(value: &bool) -> bool {
    !*value
}
fn denied() -> SessionDomainError {
    unsupported_joint("execution_profile")
}
pub(crate) fn safe_ref(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._:@+-".contains(&b))
}
fn release_evidence_ref(value: &str) -> bool {
    safe_ref(value) && value.starts_with(RELEASE_EVIDENCE_PREFIX)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseBinding {
    pub public_sdk_commit: String,
    pub release_version: String,
    pub architecture: String,
    pub rpm_sha256: String,
    pub management_fingerprint: String,
    pub builtin_extension_version_ref: String,
    pub endside_version_ref: String,
    pub session_format_ref: String,
    pub compatibility_evidence_ref: String,
}
impl ReleaseBinding {
    fn validate(&self) -> Result<(), SessionDomainError> {
        if self.public_sdk_commit != SDK_COMMIT
            || self.release_version != RELEASE_VERSION
            || self.architecture != "aarch64-unknown-linux-gnu"
            || self.rpm_sha256 != RPM_SHA256
            || self.management_fingerprint != EXPECTED_CONTRACT_FINGERPRINT
            || self.builtin_extension_version_ref != "builtin-xiaoo/v7"
            || !safe_ref(&self.endside_version_ref)
            || !safe_ref(&self.session_format_ref)
            || !release_evidence_ref(&self.compatibility_evidence_ref)
        {
            return Err(denied());
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionMode {
    #[default]
    Disabled,
    Experiment,
    ProductionCandidate,
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Message,
    HostRead,
    HostWrite,
    HostExec,
    OrdinaryCancel,
    TrustedUsage,
    TokenFuse,
    HardPolicy,
    Isolation,
    ControlProtection,
    TaskImage,
    StructuredEvents,
    NewIdentity,
    DurableStorage,
    StorageUsage,
    StorageLimit,
    CancelContinuation,
    CompleteReply,
}
impl Capability {
    fn supported(&self) -> bool {
        matches!(
            self,
            Self::Message
                | Self::HostRead
                | Self::HostWrite
                | Self::HostExec
                | Self::OrdinaryCancel
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityDeclaration {
    pub declaration_id: String,
    pub schema_version: u32,
    pub release_ref: String,
    pub public_contract_refs: BTreeSet<String>,
    pub operation_subset: BTreeSet<Capability>,
    pub usage_mode: UsageMode,
    pub policy_subset: PolicySubset,
    pub cancel_mode: CancelMode,
    pub observation_mode: ObservationMode,
    pub evidence_refs: BTreeMap<Capability, String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageMode {
    Unknown,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicySubset {
    Empty,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelMode {
    OrdinaryCheckpointRequired,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationMode {
    TerminalOnly,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workload {
    Research,
    DefaultMcts,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionRole {
    Author,
    Solver,
    Research,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RolePolicy {
    #[serde(default)]
    pub init_limits: Option<PolicyLimits>,
    #[serde(default)]
    pub step_limits: Option<PolicyLimits>,
    #[serde(default)]
    pub tools_disabled: Option<bool>,
    #[serde(default)]
    pub unattended: Option<bool>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyLimits {
    pub max_tokens: u64,
    pub timeout_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResearchLimits {
    pub token_fuse_enabled: bool,
    pub wall_timeout_ms: u64,
    pub expansion_bound: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentPermit {
    pub approval_ref: String,
    pub principal: String,
    pub tenant_key: String,
    pub profile_revision: String,
    pub release_ref: String,
    pub workload: Workload,
    pub capability_subset: BTreeSet<Capability>,
    pub expires_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentalCandidateSavePermitV1 {
    #[serde(
        default,
        deserialize_with = "default_false",
        skip_serializing_if = "is_false"
    )]
    pub allow_load: bool,
    pub approval_ref: String,
    pub principal: String,
    pub tenant_key: String,
    pub profile_revision: String,
    pub release_ref: String,
    pub expires_at_ms: u64,
    pub environment_scope: String,
    pub policy: JointCandidateCountPolicyV1,
    pub policy_digest: String,
}
/// Candidate admission binds declared startup constraints to independent deployment inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateStartupV1 {
    pub schema_version: u32,
    pub agent: String,
    pub native_config: std::path::PathBuf,
    pub native_config_sha256: String,
    pub tt_profile_toml: std::path::PathBuf,
    pub tt_profile_sha256: String,
    pub agent_executable: std::path::PathBuf,
    pub agent_sha256: String,
    pub bridge_policy_ref: String,
    pub lsp_enabled: bool,
    pub hooker_default: String,
    pub hooker_enabled: Vec<String>,
    pub hooker_plugins: Vec<String>,
}
impl CandidateStartupV1 {
    pub(crate) fn validate_inputs(&self) -> Result<(), SessionDomainError> {
        self.validate_declaration().map_err(|_| denied())?;
        self.validate_sources().map_err(|_| denied())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_startup: Option<CandidateStartupV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experimental_candidate_save: Option<ExperimentalCandidateSavePermitV1>,
    pub profile_id: String,
    pub revision: String,
    pub owner_kind: String,
    pub runtime_kind: String,
    pub backing_schema: String,
    pub deployment_id: String,
    pub context_ref: String,
    pub context_digest: String,
    pub tt_profile_ref: String,
    pub model_refs: BTreeSet<String>,
    pub secret_version_refs: BTreeMap<String, String>,
    pub release_ref: String,
    pub release: ReleaseBinding,
    pub declaration: CapabilityDeclaration,
    pub workload: Workload,
    pub role: ExecutionRole,
    pub policy: RolePolicy,
    pub required_capabilities: BTreeSet<Capability>,
    pub research_limits: ResearchLimits,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub admission_mode: AdmissionMode,
    #[serde(default)]
    pub experiment_allowlist: Vec<ExperimentPermit>,
}
/// Separate trusted inputs supplied by deployment provisioning, never by a Session request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentManifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_startup: Option<CandidateStartupV1>,
    pub host_sha256: String,
    pub owner_kind: String,
    pub runtime_kind: String,
    pub backing_schema: String,
    pub deployment_id: String,
    pub context_ref: String,
    pub context_digest: String,
    pub tt_profile_ref: String,
    pub model_refs: BTreeSet<String>,
    pub secret_version_refs: BTreeMap<String, String>,
    pub release_ref: String,
    pub release: ReleaseBinding,
    pub declaration: CapabilityDeclaration,
}
impl ExecutionProfile {
    /// Configuration parse errors intentionally exclude caller-controlled strings.
    pub fn parse(input: &str) -> Result<Self, SessionDomainError> {
        serde_json::from_str(input).map_err(|_| denied())
    }
    pub fn validate(
        &self,
        manifest: &DeploymentManifest,
        management: &ManagementConfig,
    ) -> Result<(), SessionDomainError> {
        self.validate_mode(manifest, management, false)
    }
    fn validate_mode(
        &self,
        manifest: &DeploymentManifest,
        management: &ManagementConfig,
        recovery: bool,
    ) -> Result<(), SessionDomainError> {
        if self.candidate_startup.is_some() && self.candidate_startup != manifest.candidate_startup
        {
            return Err(denied());
        }
        if let Some(startup) = &self.candidate_startup {
            if recovery {
                startup.validate_declaration().map_err(|_| denied())?;
            } else {
                startup.validate_inputs()?;
            }
        }
        self.release.validate()?;
        management.validate().map_err(|_| denied())?;
        if host_bytes_digest(&std::fs::read(&management.host_executable).map_err(|_| denied())?)
            != manifest.host_sha256
        {
            return Err(denied());
        }
        let declaration = &self.declaration;
        if self.release != manifest.release
            || self.release_ref != manifest.release_ref
            || self.deployment_id != manifest.deployment_id
            || self.context_ref != manifest.context_ref
            || self.context_digest != manifest.context_digest
            || self.context_digest != management_config_digest(management)
            || self.tt_profile_ref != manifest.tt_profile_ref
            || self.model_refs != manifest.model_refs
            || self.secret_version_refs != manifest.secret_version_refs
            || self.declaration != manifest.declaration
            || self.owner_kind != manifest.owner_kind
            || self.runtime_kind != manifest.runtime_kind
            || self.backing_schema != manifest.backing_schema
            || !safe_ref(&self.owner_kind)
            || !safe_ref(&self.runtime_kind)
            || self.backing_schema != "joint_v1"
            || declaration.schema_version != 1
            || declaration.release_ref != self.release_ref
            || !safe_ref(&self.profile_id)
            || !safe_ref(&self.revision)
            || !safe_ref(&self.deployment_id)
            || !safe_ref(&self.context_ref)
            || !safe_ref(&self.tt_profile_ref)
            || self.release_ref != RELEASE_REF
            || !safe_ref(&declaration.declaration_id)
            || declaration.public_contract_refs.is_empty()
            || !declaration.public_contract_refs.iter().all(|v| safe_ref(v))
            || self.secret_version_refs.keys().any(|key| {
                management
                    .base_environment
                    .get(key)
                    .is_none_or(|v| v.is_empty())
            })
            || self.model_refs.is_empty()
            || !self.model_refs.iter().all(|v| safe_ref(v))
            || !self
                .secret_version_refs
                .iter()
                .all(|(key, version)| safe_ref(key) && safe_ref(version))
            || declaration.operation_subset.is_empty()
            || declaration
                .operation_subset
                .iter()
                .any(|cap| !cap.supported())
            || declaration.evidence_refs.keys().collect::<BTreeSet<_>>()
                != declaration.operation_subset.iter().collect::<BTreeSet<_>>()
            || declaration
                .evidence_refs
                .values()
                .any(|v| !release_evidence_ref(v))
        {
            return Err(denied());
        }
        Ok(())
    }
    fn admit(
        &self,
        principal: &str,
        tenant: &str,
        now_ms: u64,
        new_open: bool,
        operation: &Capability,
    ) -> Result<(), SessionDomainError> {
        if self.workload == Workload::DefaultMcts {
            return Err(unsupported_joint(
                "default_workload_requires_trusted_usage_and_hard_policy",
            ));
        }
        if new_open && !self.enabled
            || self.admission_mode != AdmissionMode::Experiment
            || self.policy != RolePolicy::default()
            || self.research_limits.token_fuse_enabled
            || self.research_limits.wall_timeout_ms == 0
            || self.research_limits.wall_timeout_ms > 300_000
            || self.research_limits.expansion_bound == 0
            || self.research_limits.expansion_bound > u32::MAX as u64
            || !self.declaration.operation_subset.contains(operation)
            || !self
                .required_capabilities
                .is_subset(&self.declaration.operation_subset)
        {
            return Err(denied());
        }
        if !self.experiment_allowlist.iter().any(|permit| {
            permit.capability_subset.contains(operation)
                && safe_ref(&permit.approval_ref)
                && permit.principal == principal
                && permit.tenant_key == tenant
                && permit.profile_revision == self.revision
                && permit.release_ref == self.release_ref
                && permit.workload == self.workload
                && now_ms < permit.expires_at_ms
                && permit
                    .capability_subset
                    .is_subset(&self.declaration.operation_subset)
                && self
                    .required_capabilities
                    .is_subset(&permit.capability_subset)
        }) {
            return Err(denied());
        }
        Ok(())
    }
    fn normalize_request(
        &self,
        request: &session_protocol::SessionOpenRequest,
    ) -> Result<(), SessionDomainError> {
        if request.llm.is_some()
            || !request.ext.is_empty()
            || request.deployment != Default::default()
            || !request.requested_capabilities.runtime.is_empty()
            || !request.requested_capabilities.sandbox.is_empty()
        {
            return Err(denied());
        }
        Ok(())
    }
}

/// One frozen adapter and its safe server-side references.
#[derive(Clone)]
pub struct ProfileRevision {
    profile: ExecutionProfile,
    digest: String,
    management: ManagementConfig,
    owner: Arc<dyn JointSessionLifecycle>,
    can_open: bool,
    recovery_only: bool,
    host_sha256: String,
    host_observation_ms: Option<u64>,
}
impl ProfileRevision {
    pub fn root(
        profile: ExecutionProfile,
        manifest: &DeploymentManifest,
        management: ManagementConfig,
        create: sdk::ThinkThreadCreateRequest,
        timeout_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        Self::root_mode(
            profile, manifest, management, create, timeout_ms, false, None,
        )
    }
    /// Enables request-bound Host operations for a newly provisioned Root revision.
    pub fn root_with_host(
        profile: ExecutionProfile,
        manifest: &DeploymentManifest,
        management: ManagementConfig,
        create: sdk::ThinkThreadCreateRequest,
        timeout_ms: u64,
        host_observation_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        if host_observation_ms == 0 || host_observation_ms > 86_400_000 {
            return Err(denied());
        }
        Self::root_mode(
            profile,
            manifest,
            management,
            create,
            timeout_ms,
            false,
            Some(host_observation_ms),
        )
    }
    /// Reconstitutes an existing candidate revision for reconciliation only.
    pub fn recover_root(
        profile: ExecutionProfile,
        manifest: &DeploymentManifest,
        management: ManagementConfig,
        create: sdk::ThinkThreadCreateRequest,
        timeout_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        Self::root_mode(
            profile, manifest, management, create, timeout_ms, true, None,
        )
    }
    fn root_mode(
        profile: ExecutionProfile,
        manifest: &DeploymentManifest,
        management: ManagementConfig,
        create: sdk::ThinkThreadCreateRequest,
        timeout_ms: u64,
        recovery_only: bool,
        host_observation_ms: Option<u64>,
    ) -> Result<Self, SessionDomainError> {
        if recovery_only && profile.candidate_startup.is_none() {
            return Err(denied());
        }
        profile.validate_mode(manifest, &management, recovery_only)?;
        if profile.owner_kind != ROOT_OWNER_KIND || profile.runtime_kind != ROOT_RUNTIME_KIND {
            return Err(denied());
        }
        if host_observation_ms.is_some() && !create.agent_args.is_empty() {
            return Err(denied());
        }
        if let Some(startup) = &profile.candidate_startup {
            let source_dir = create
                .config_dir_override
                .as_ref()
                .unwrap_or(&management.config_root);
            if startup.native_config != source_dir.join("config.toml")
                || !create.agent_args.is_empty()
            {
                return Err(denied());
            }
        }
        let template = serde_json::to_value(&create).map_err(|_| denied())?;
        let mut selector = template["agent"].clone();
        if host_observation_ms.is_some() && profile.candidate_startup.is_none() {
            if let Some(executable) = selector.get("executableOverride") {
                let path = executable
                    .as_str()
                    .map(std::path::Path::new)
                    .ok_or_else(denied)?;
                if !path.is_absolute()
                    || path
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err(denied());
                }
                selector
                    .as_object_mut()
                    .ok_or_else(denied)?
                    .remove("executableOverride");
            }
        }
        if selector != serde_json::json!({"kind":"profile","name":profile.tt_profile_ref})
            || create
                .models
                .as_ref()
                .is_some_and(|models| !models.is_empty())
            || create.allow_shared_fs
            || create.fs.as_ref() != Some(&management.fs_root)
        {
            return Err(denied());
        }
        let mut frozen = profile.clone();
        frozen.enabled = false;
        let mut identity = serde_json::json!({"profile":frozen,"create":template});
        if let Some(ms) = host_observation_ms {
            identity["root_host"] = serde_json::json!({"observation_timeout_ms":ms});
        }
        let digest = host_digest(&identity);
        let mut owner = RootSessionOwner::new(
            management.clone(),
            create,
            profile.revision.clone(),
            0,
            0,
            timeout_ms,
        )?;
        owner.candidate_startup = profile.candidate_startup.clone();
        if let Some(ms) = host_observation_ms {
            owner.host_policy = Some(host_policy(
                &profile,
                &management,
                management.fs_root.to_string_lossy().into(),
            ));
            owner.host_observation_ms = ms;
        }
        Ok(Self {
            profile,
            digest,
            management,
            owner: Arc::new(owner),
            can_open: true,
            recovery_only,
            host_sha256: manifest.host_sha256.clone(),
            host_observation_ms,
        })
    }
    pub fn host(
        profile: ExecutionProfile,
        manifest: &DeploymentManifest,
        management: ManagementConfig,
        timeout_ms: u64,
    ) -> Result<Self, SessionDomainError> {
        profile.validate(manifest, &management)?;
        let mut frozen = profile.clone();
        frozen.enabled = false;
        let digest = host_digest(&serde_json::json!({"profile":frozen,"adapter":"host_v1"}));
        let owner = CandidateHostOwner::new(
            management.clone(),
            profile.owner_kind.clone(),
            profile.revision.clone(),
            std::time::Duration::from_millis(timeout_ms),
        )?;
        Ok(Self {
            profile,
            digest,
            management,
            owner: Arc::new(owner),
            can_open: false,
            recovery_only: false,
            host_sha256: manifest.host_sha256.clone(),
            host_observation_ms: None,
        })
    }
    fn host_owner(&self) -> Result<CandidateHostOwner, SessionDomainError> {
        CandidateHostOwner::new(
            self.management.clone(),
            self.profile.owner_kind.clone(),
            self.profile.revision.clone(),
            std::time::Duration::from_millis(
                self.host_observation_ms
                    .unwrap_or(self.profile.research_limits.wall_timeout_ms),
            ),
        )
    }
    fn context(
        &self,
        context: &JointOperationContext,
        now_ms: u64,
        new_open: bool,
        operation: &Capability,
    ) -> Result<(), SessionDomainError> {
        if self.recovery_only
            || context.configuration_revision != self.profile.revision
            || context.owner_ref
                != context
                    .tenant_id
                    .as_ref()
                    .map(|id| format!("tenant/{id}"))
                    .unwrap_or_else(|| ADMIN_OWNER_REF.into())
            || context.actor_role != Role::Admin
            || context.runtime_kind != self.profile.runtime_kind
        {
            return Err(denied());
        }
        self.profile.admit(
            &context.principal,
            &context.owner_ref,
            now_ms,
            new_open,
            operation,
        )
    }
}
/// Explicit test/research assembly. It does not register a production backend.
#[derive(Clone)]
pub struct ProfileRouter {
    guard: Arc<DeploymentGuard>,
    revisions: BTreeMap<String, ProfileRevision>,
    default_revision: String,
    repository: Arc<dyn SessionRepository>,
    clock: Arc<dyn Clock>,
}
impl ProfileRouter {
    pub fn assemble(
        guard: Arc<DeploymentGuard>,
        budget: JointBudgetPolicy,
        revisions: Vec<ProfileRevision>,
        default_revision: String,
        joint_transactions: bool,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<Self>, SessionDomainError> {
        let mut runtime_states = BTreeMap::new();
        for revision in &revisions {
            if revision.profile.experimental_candidate_save.is_some() {
                crate::host::candidate_runtime_scope(&revision.management)?;
                let runtime = std::fs::canonicalize(&revision.management.runtime_root)
                    .map_err(|_| denied())?;
                if runtime_states
                    .insert(runtime, revision.management.state_root.clone())
                    .is_some_and(|old| old != revision.management.state_root)
                {
                    return Err(denied());
                }
            }
        }
        let mut map = BTreeMap::new();
        for revision in revisions {
            let profile = &revision.profile;
            if profile.experimental_candidate_save.is_some() {
                crate::host::candidate_runtime_scope(&revision.management)?;
            }
            if profile.deployment_id != guard.deployment_id() || map.contains_key(&profile.revision)
            {
                return Err(denied());
            }
            for path in [
                &revision.management.state_root,
                &revision.management.runtime_root,
                &revision.management.config_root,
                &revision.management.cache_root,
                &revision.management.fs_root,
                &revision.management.working_directory,
                &revision.management.home_directory,
            ] {
                guard.protects_directory(path)?;
            }
            guard.validate_host_environment(&revision.management.base_environment)?;
            guard.protect_values(
                profile
                    .secret_version_refs
                    .keys()
                    .filter_map(|key| revision.management.base_environment.get(key))
                    .cloned(),
            )?;
            guard.validate_bytes(&serde_json::to_vec(profile).map_err(|_| denied())?)?;
            let mut references = serde_json::json!({
                "profile_id":profile.profile_id,"revision":profile.revision,
                "owner_kind":profile.owner_kind,"runtime_kind":profile.runtime_kind,"backing_schema":profile.backing_schema,
                "deployment_id":profile.deployment_id,"database_identity":guard.database_identity(),
                "context_ref":profile.context_ref,"context_digest":profile.context_digest,
                "tt_profile_ref":profile.tt_profile_ref,"model_refs":profile.model_refs,
                "secret_version_refs":profile.secret_version_refs,"release_ref":profile.release_ref,
                "role":profile.role,"policy_digest":host_digest(&serde_json::to_value(&profile.policy).map_err(|_|denied())?),"usage_requirement":"unknown", "required_capabilities":profile.required_capabilities,
                "release":profile.release,"declaration":profile.declaration,"host_sha256":revision.host_sha256,
                "state_root":revision.management.state_root,"runtime_root":revision.management.runtime_root,
                "config_root":revision.management.config_root,"cache_root":revision.management.cache_root,
                "working_directory":revision.management.working_directory,"fs_root":revision.management.fs_root,
                "home_directory":revision.management.home_directory,"executable_search_path":revision.management.executable_search_path,
                "environment_keys":revision.management.base_environment.keys().collect::<Vec<_>>(),
            });
            if let Some(startup) = &profile.candidate_startup {
                references["candidate_startup"] =
                    serde_json::to_value(startup).map_err(|_| denied())?;
            }
            if let Some(ms) = revision.host_observation_ms {
                references["root_host"] = serde_json::json!({"observation_timeout_ms":ms});
            }
            if let Some(permit) = &profile.experimental_candidate_save {
                references["experimental_candidate_save"] =
                    serde_json::to_value(permit).map_err(|_| denied())?;
            }
            if revision.recovery_only {
                guard.check_candidate_recovery_configuration(
                    &profile.revision,
                    &revision.digest,
                    &references,
                )?;
            } else {
                guard.register_configuration(&profile.revision, &revision.digest, &references)?;
            }
            map.insert(profile.revision.clone(), revision);
        }
        let selected = map.get(&default_revision).ok_or_else(denied)?;
        if map.values().any(|r| {
            r.profile.owner_kind != selected.profile.owner_kind
                || r.profile.runtime_kind != selected.profile.runtime_kind
        }) {
            return Err(denied());
        }
        let mut repository = guard.repository(budget)?;
        let policies: Vec<_> = map
            .values()
            .filter_map(|r| {
                r.profile
                    .experimental_candidate_save
                    .as_ref()
                    .map(|p| p.policy.clone())
            })
            .collect();
        if let Some(policy) = policies.first() {
            if policies.iter().any(|p| p != policy) {
                return Err(denied());
            }
            repository = repository.with_joint_candidate_transactions(policy.clone())?;
        }
        if !selected.recovery_only {
            guard.activate_default(
                &selected.profile.owner_kind,
                &selected.profile.runtime_kind,
                &selected.profile.revision,
                &selected.digest,
                selected.profile.enabled,
            )?;
        }
        let repository = if joint_transactions {
            repository.with_joint_transactions()
        } else {
            repository
        };
        Ok(Arc::new(Self {
            guard,
            revisions: map,
            default_revision,
            repository: Arc::new(repository),
            clock,
        }))
    }
    pub fn repository(&self) -> Arc<dyn SessionRepository> {
        self.repository.clone()
    }
    fn revision(&self, revision: &str) -> Result<&ProfileRevision, SessionDomainError> {
        let selected = self.revisions.get(revision).ok_or_else(denied)?;
        self.guard.check_configuration(revision, &selected.digest)?;
        if host_bytes_digest(
            &std::fs::read(&selected.management.host_executable).map_err(|_| denied())?,
        ) != selected.host_sha256
        {
            return Err(denied());
        }
        if let Some(startup) = &selected.profile.candidate_startup {
            startup.validate_executable().map_err(|_| denied())?;
        }
        for path in [
            &selected.management.state_root,
            &selected.management.runtime_root,
            &selected.management.config_root,
            &selected.management.cache_root,
            &selected.management.fs_root,
            &selected.management.working_directory,
            &selected.management.home_directory,
        ] {
            self.guard.protects_directory(path)?;
        }
        Ok(selected)
    }
    fn candidate_permit<'a>(
        &self,
        selected: &'a ProfileRevision,
        context: &JointOperationContext,
        repository: &Arc<dyn SessionRepository>,
        load: bool,
    ) -> Result<&'a ExperimentalCandidateSavePermitV1, SessionDomainError> {
        let p = &selected.profile;
        if selected.recovery_only {
            return Err(denied());
        }
        p.candidate_startup
            .as_ref()
            .ok_or_else(denied)?
            .validate_inputs()?;
        let permit = p.experimental_candidate_save.as_ref().ok_or_else(denied)?;
        if !p.enabled
            || p.admission_mode != AdmissionMode::Experiment
            || !repository.supports_joint_candidate_transactions()
            || context.actor_role != Role::Admin
            || context.tenant_id.is_some()
            || context.configuration_revision != p.revision
            || context.runtime_kind != p.runtime_kind
            || permit.principal != context.principal
            || permit.tenant_key != context.owner_ref
            || permit.profile_revision != p.revision
            || permit.release_ref != RELEASE_REF
            || permit.expires_at_ms <= self.clock.now_ms()
            || !safe_ref(&permit.approval_ref)
            || permit.environment_scope != "workspace_files_and_agent_session"
            || permit.policy_digest != permit.policy.digest()
        {
            return Err(denied());
        }
        if p.workload != Workload::Research
            || p.policy != RolePolicy::default()
            || p.research_limits.token_fuse_enabled
            || !(1..=300_000).contains(&p.research_limits.wall_timeout_ms)
            || p.research_limits.expansion_bound == 0
            || !p
                .required_capabilities
                .is_subset(&p.declaration.operation_subset)
        {
            return Err(denied());
        }
        permit.policy.validate()?;
        if load && (!permit.allow_load || permit.policy.max_primary_attempts < 6) {
            return Err(denied());
        }
        Ok(permit)
    }
    fn check_repository(
        &self,
        repository: &Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        self.guard.validate()?;
        if !Arc::ptr_eq(repository, &self.repository) || !repository.supports_joint_transactions() {
            return Err(denied());
        }
        Ok(())
    }
    fn record<'a>(
        &'a self,
        session: &SessionRecord,
    ) -> Result<&'a ProfileRevision, SessionDomainError> {
        if session.status == SessionStatus::Closed {
            return Err(denied());
        }
        let binding = session.execution_backing.joint().ok_or_else(denied)?;
        let selected = self.revision(&binding.configuration_revision)?;
        if selected.recovery_only
            || binding.owner_kind != selected.profile.owner_kind
            || session.runtime.runtime_kind != selected.profile.runtime_kind
        {
            return Err(denied());
        }
        self.revision(&binding.configuration_revision)
    }
}
#[async_trait]
impl SessionEnvironmentNormalizer for ProfileRouter {
    async fn normalize(
        &self,
        context: &SecurityContext,
        request: &session_protocol::SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        if !self.repository.supports_joint_transactions() || !context.is_admin() {
            return Err(denied());
        }
        let selected = self.revision(&self.default_revision)?;
        self.guard.check_default(
            &selected.profile.owner_kind,
            &selected.profile.runtime_kind,
            &selected.profile.revision,
            &selected.digest,
        )?;
        if selected.recovery_only || !selected.can_open {
            return Err(denied());
        }
        selected.profile.admit(
            &context.principal,
            &context.owner_ref(),
            self.clock.now_ms(),
            true,
            &Capability::Message,
        )?;
        self.guard
            .validate_bytes(&serde_json::to_vec(request).map_err(|_| denied())?)?;
        selected.profile.normalize_request(request)?;
        if selected
            .profile
            .required_capabilities
            .iter()
            .any(|c| !matches!(c, Capability::Message))
        {
            return Err(denied());
        }
        match &request.workspace {
            session_protocol::WorkspaceSpec::LocalPath { path }
                if std::path::Path::new(path) == selected.management.fs_root => {}
            session_protocol::WorkspaceSpec::DaemonDefault => {}
            _ => return Err(denied()),
        }
        Ok(NormalizedSessionEnvironment {
            workspace: WorkspaceFacts {
                workspace_id: selected.profile.context_ref.clone(),
                root: selected.management.fs_root.to_string_lossy().into(),
                access: WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::json!({}),
            },
            isolation: IsolationFacts {
                boundary: IsolationBoundary::Host,
                workspace_access: WorkspaceAccess::ReadWrite,
                network: NetworkIsolation::None,
                metadata: serde_json::json!({}),
            },
            sandbox_capabilities: if selected.host_observation_ms.is_some() {
                host_capabilities(
                    &selected.profile,
                    &context.principal,
                    &context.owner_ref(),
                    self.clock.now_ms(),
                )?
            } else {
                BTreeSet::new()
            },
            llm: None,
            lease: None,
        })
    }
}
impl ProfileRevision {
    fn driver_budget(&self) -> (std::time::Duration, std::time::Duration) {
        use std::time::Duration;
        let wait = self.management.connect_timeout.min(Duration::from_secs(1));
        let budget = Duration::from_millis(self.profile.research_limits.wall_timeout_ms)
            .saturating_add(self.management.connect_timeout.saturating_mul(4))
            .saturating_add(Duration::from_secs(15));
        (wait, budget)
    }
}
impl ProfileRouter {
    async fn checkpoint_driven(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<JointCheckpointRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.record(&session)?;
        let p = &selected.profile;
        let permit = self.candidate_permit(selected, &context, &repository, false)?;
        if let Some(saved) = repository
            .get_joint_checkpoint(context.checkpoint_id.as_deref().ok_or_else(denied)?)
            .await?
        {
            let binding = repository
                .get_joint_binding(saved.binding.clone())
                .await?
                .ok_or_else(denied)?;
            if serde_json::to_value(&binding.creation.context).map_err(|_| denied())?
                != serde_json::to_value(&context).map_err(|_| denied())?
            {
                return Err(denied());
            }
            return Ok(saved);
        }
        if let Some(pending) = repository
            .pending_joint_operations()
            .await?
            .into_iter()
            .find(|p| p.admission.intent_id == context.intent_id)
        {
            if serde_json::to_value(&pending.request.context).map_err(|_| denied())?
                != serde_json::to_value(&context).map_err(|_| denied())?
                || pending
                    .request
                    .candidate
                    .as_ref()
                    .is_none_or(|c| c.source_snapshot != session)
            {
                return Err(denied());
            }
            return Err(crate::candidate_save::failure());
        }
        crate::candidate_save::save(
            &selected.management,
            selected
                .profile
                .candidate_startup
                .as_ref()
                .ok_or_else(denied)?,
            &selected.profile.tt_profile_ref,
            context,
            session,
            repository,
            permit.policy.clone(),
            self.clock.now_ms(),
            p.research_limits.wall_timeout_ms,
        )
        .await
    }
    async fn load_driven(
        &self,
        context: JointOperationContext,
        checkpoint: JointCheckpointRecord,
        request: session_protocol::SessionLoadRequest,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.revision(&checkpoint.binding.configuration_revision)?;
        self.candidate_permit(selected, &context, &repository, true)?;
        if request.llm.is_some()
            || request.deployment != Default::default()
            || !request.requested_capabilities.runtime.is_empty()
            || !request.requested_capabilities.sandbox.is_empty()
            || request.lease != Default::default()
            || context.checkpoint_id.as_deref() != Some(&checkpoint.checkpoint_id)
            || context.owner_ref != checkpoint.owner_ref
            || context.tenant_id != checkpoint.tenant_id
        {
            return Err(denied());
        }
        let k = repository
            .get_joint_binding(checkpoint.binding.clone())
            .await?
            .and_then(|b| b.candidate)
            .ok_or_else(denied)?;
        if k.public_checkpoint_id != checkpoint.checkpoint_id {
            return Err(denied());
        }
        let id = context.target_runtime_id.as_deref().ok_or_else(denied)?;
        let p = &selected.profile;
        let mut record = k.provenance.source_snapshot.clone();
        record.runtime_id = id.into();
        record.conversation_id = request.conversation_id.unwrap_or(record.conversation_id);
        record.sender_id = request.sender_id.unwrap_or(record.sender_id);
        record.status = SessionStatus::Idle;
        record.created_at_ms = self.clock.now_ms();
        record.updated_at_ms = record.created_at_ms;
        record.last_error = None;
        record.lease = None;
        record.lineage = None;
        record.created_by = context.principal.clone();
        record.workspace.root = format!(
            "{}/.live/{}",
            selected.management.fs_root.to_string_lossy(),
            id
        );
        record.capabilities.runtime.clear();
        record.capabilities.sandbox.clear();
        let subset = &p.declaration.operation_subset;
        for (profile, capability) in [
            (Capability::HostRead, SandboxCapability::FileRead),
            (Capability::HostWrite, SandboxCapability::FileWrite),
            (Capability::HostExec, SandboxCapability::Exec),
        ] {
            if subset.contains(&profile) {
                p.admit(
                    &context.principal,
                    &context.owner_ref,
                    self.clock.now_ms(),
                    false,
                    &profile,
                )?;
                record.capabilities.sandbox.insert(capability);
            }
        }
        let policy = HostCapabilityPolicyV1 {
            schema_version: 1,
            configuration_revision: p.revision.clone(),
            deployment_id: p.deployment_id.clone(),
            backend_release_ref: p.release.release_version.clone(),
            sdk_fingerprint: EXPECTED_CONTRACT_FINGERPRINT.into(),
            frozen_host_config_digest: management_config_digest(&selected.management),
            evidence_refs: p.declaration.evidence_refs.values().cloned().collect(),
            paths: HostPathPolicyV1 {
                workspace_backend_root: record.workspace.root.clone(),
                fs_relative_workspace: ".".into(),
                home_relative: None,
                mapping_version: 1,
            },
            exec: record
                .capabilities
                .sandbox
                .contains(&SandboxCapability::Exec),
            read: record
                .capabilities
                .sandbox
                .contains(&SandboxCapability::FileRead),
            overwrite: record
                .capabilities
                .sandbox
                .contains(&SandboxCapability::FileWrite),
            max_timeout_ms: p.research_limits.wall_timeout_ms,
            max_output_bytes: 65536,
            max_argv_items: 256,
            max_argv_bytes: 32768,
            max_file_bytes: 1048576,
            max_inflight: 16,
            max_reserved_bytes: 16777216,
            mkdir_timeout_ms: 30000,
            exited_settlement_declared: true,
            timeout_settlement_declared: false,
        };
        Box::pin(crate::candidate_load::load(
            &selected.management,
            selected
                .profile
                .candidate_startup
                .as_ref()
                .ok_or_else(denied)?,
            &selected.profile.tt_profile_ref,
            context,
            k,
            record,
            policy,
            repository,
            p.research_limits.wall_timeout_ms,
        ))
        .await
    }
    async fn reconcile_driven(
        &self,
        pending: JointPendingOperation,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = match self.revision(&pending.admission.binding.configuration_revision) {
            Ok(selected) => selected,
            Err(error) => {
                if pending.request.context.operation == "close" {
                    crate::close::block(&pending, repository, "configuration_changed").await?;
                }
                return Err(error);
            }
        };
        if pending.request.context.operation == "close"
            && selected
                .profile
                .candidate_startup
                .as_ref()
                .is_some_and(|s| s.validate_sources().is_err())
        {
            crate::close::block(&pending, repository, "configuration_changed").await?;
            return Err(denied());
        }
        if selected.recovery_only
            && pending.request.candidate.is_none()
            && pending.request.candidate_load.is_none()
        {
            if pending.request.context.operation == "close" {
                crate::close::block(&pending, repository, "configuration_changed").await?;
            }
            return Err(denied());
        }
        if pending.request.candidate.is_some() || pending.request.candidate_load.is_some() {
            let actual = repository
                .get_joint_operation(pending.admission.clone())
                .await?
                .operation;
            let binding = repository
                .get_joint_binding(pending.admission.binding.clone())
                .await?
                .ok_or_else(denied)?;
            if serde_json::to_value(&actual.request).map_err(|_| denied())?
                != serde_json::to_value(&pending.request).map_err(|_| denied())?
                || binding.creation.context.intent_id != actual.admission.intent_id
                || serde_json::to_value(&binding.creation).map_err(|_| denied())?
                    != serde_json::to_value(&actual.request).map_err(|_| denied())?
                || binding.generation != actual.admission.generation
                || actual.request.context.configuration_revision != selected.profile.revision
            {
                return Err(denied());
            }
        }
        if pending.request.candidate_load.is_some() {
            return Box::pin(crate::candidate_load::reconcile(
                &selected.management,
                selected
                    .profile
                    .candidate_startup
                    .as_ref()
                    .ok_or_else(denied)?,
                &selected.profile.tt_profile_ref,
                pending,
                repository,
                selected.profile.research_limits.wall_timeout_ms,
            ))
            .await;
        }
        if pending.request.candidate.is_some() {
            return Box::pin(crate::candidate_save::reconcile(
                &selected.management,
                selected
                    .profile
                    .candidate_startup
                    .as_ref()
                    .ok_or_else(denied)?,
                &selected.profile.tt_profile_ref,
                pending,
                repository,
                self.clock.now_ms(),
                selected.profile.research_limits.wall_timeout_ms,
            ))
            .await;
        }
        if pending.request.context.operation.starts_with("host_") {
            return selected
                .host_owner()?
                .recover_host(pending.admission.intent_id, repository)
                .await
                .map(|_| ());
        }
        selected.owner.reconcile(pending, repository).await
    }
}

#[async_trait]
impl JointSessionLifecycle for ProfileRouter {
    fn owner_kind(&self) -> &str {
        &self.revisions[&self.default_revision].profile.owner_kind
    }
    fn configuration_revision(&self) -> &str {
        &self.default_revision
    }
    async fn open(
        &self,
        context: JointOperationContext,
        input: JointOpenInput,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.revision(&context.configuration_revision)?;
        if context.configuration_revision != self.default_revision {
            return Err(denied());
        }
        self.guard.check_default(
            &selected.profile.owner_kind,
            &selected.profile.runtime_kind,
            &selected.profile.revision,
            &selected.digest,
        )?;
        selected.context(&context, self.clock.now_ms(), true, &Capability::Message)?;
        self.guard
            .validate_bytes(&serde_json::to_vec(&input.request).map_err(|_| denied())?)?;
        selected.profile.normalize_request(&input.request)?;
        if selected
            .profile
            .required_capabilities
            .iter()
            .any(|c| !matches!(c, Capability::Message))
        {
            return Err(denied());
        }
        selected.owner.open(context, input, repository).await
    }
    async fn submit_turn(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        request: session_protocol::SessionTurnRequest,
        turn_id: String,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<JointTurnSubmission, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.record(&session)?;
        selected.context(&context, self.clock.now_ms(), false, &Capability::Message)?;
        if request.llm.is_some()
            || request.reasoning_effort.is_some()
            || !request.ext.is_empty()
            || request.entry != Default::default()
            || selected
                .profile
                .required_capabilities
                .iter()
                .any(|c| !matches!(c, Capability::Message))
        {
            return Err(denied());
        }
        self.guard
            .validate_bytes(&serde_json::to_vec(&request).map_err(|_| denied())?)?;
        selected
            .owner
            .submit_turn(context, session, request, turn_id, repository)
            .await
    }
    async fn checkpoint(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<JointCheckpointRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.record(&session)?;
        self.candidate_permit(selected, &context, &repository, false)?;
        let (wait, budget) = selected.driver_budget();
        let driver = self.clone();
        self.guard
            .drive_joint(context.intent_id.clone(), Some(wait), budget, async move {
                driver.checkpoint_driven(context, session, repository).await
            })
            .await?
            .ok_or_else(denied)
    }
    async fn load(
        &self,
        context: JointOperationContext,
        checkpoint: JointCheckpointRecord,
        request: session_protocol::SessionLoadRequest,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.revision(&checkpoint.binding.configuration_revision)?;
        self.candidate_permit(selected, &context, &repository, true)?;
        let (wait, budget) = selected.driver_budget();
        let driver = self.clone();
        self.guard
            .drive_joint(context.intent_id.clone(), Some(wait), budget, async move {
                driver
                    .load_driven(context, checkpoint, request, repository)
                    .await
            })
            .await?
            .ok_or_else(denied)
    }
    async fn cancel_turn(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        turn_id: Option<String>,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        self.check_repository(&repository)?;
        let selected = self.record(&session)?;
        selected.context(
            &context,
            self.clock.now_ms(),
            false,
            &Capability::OrdinaryCancel,
        )?;
        selected
            .owner
            .cancel_turn(context, session, turn_id, repository)
            .await
    }
    fn host_request_timeout(
        &self,
        session: &SessionRecord,
        ctx: &SecurityContext,
        capability: &SandboxCapability,
    ) -> Result<Option<std::time::Duration>, SessionDomainError> {
        let selected = self.record(session)?;
        let operation = match capability {
            SandboxCapability::Exec => Capability::HostExec,
            SandboxCapability::FileRead => Capability::HostRead,
            SandboxCapability::FileWrite => Capability::HostWrite,
            _ => return Ok(None),
        };
        selected.profile.admit(
            &ctx.principal,
            &ctx.owner_ref(),
            self.clock.now_ms(),
            false,
            &operation,
        )?;
        if selected.can_open {
            selected
                .host_owner()?
                .host_request_timeout(session, ctx, capability)
        } else {
            selected
                .owner
                .host_request_timeout(session, ctx, capability)
        }
    }
    async fn prepare_host_operation(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        request: JointHostRequest,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<JointHostAccess, SessionDomainError> {
        let preparation_budget = self
            .record(&session)?
            .management
            .connect_timeout
            .saturating_mul(2)
            .saturating_add(std::time::Duration::from_secs(15));
        let preparation = async {
            self.check_repository(&repository)?;
            let selected = self.record(&session)?;
            let capability = match &request {
                JointHostRequest::Exec { .. } => Capability::HostExec,
                JointHostRequest::Read { .. } => Capability::HostRead,
                JointHostRequest::Write { .. } => Capability::HostWrite,
                JointHostRequest::Export { .. } => return Err(denied()),
            };
            selected.context(&context, self.clock.now_ms(), false, &capability)?;
            match &request {
                JointHostRequest::Write { content, path, .. } => {
                    self.guard.validate_bytes(content)?;
                    self.guard.validate_bytes(path.as_bytes())?;
                }
                JointHostRequest::Read { path } | JointHostRequest::Export { path, .. } => {
                    self.guard.validate_bytes(path.as_bytes())?
                }
                JointHostRequest::Exec { request, .. } => {
                    self.guard.validate_bytes(request.command.as_bytes())?;
                    for argument in &request.args {
                        self.guard.validate_bytes(argument.as_bytes())?;
                    }
                    if let Some(path) = &request.cwd {
                        self.guard.validate_bytes(path.0.as_bytes())?;
                    }
                    if let Some(environment) = &request.env {
                        for (key, value) in environment {
                            self.guard.validate_bytes(key.as_bytes())?;
                            self.guard.validate_bytes(value.as_bytes())?;
                        }
                    }
                    if let Some(extra) = &request.extra {
                        self.guard
                            .validate_bytes(&serde_json::to_vec(extra).map_err(|_| denied())?)?;
                    }
                }
            }
            if selected.can_open
                && crate::root_owner::loaded_target(&session, repository.clone())
                    .await?
                    .is_some()
            {
                selected
                    .owner
                    .ensure_attached(&session, repository.clone())
                    .await?;
                return selected
                    .host_owner()?
                    .prepare_host_operation(context, session, request, repository)
                    .await;
            }
            selected
                .owner
                .prepare_host_operation(context, session, request, repository)
                .await
        };
        tokio::time::timeout(preparation_budget, preparation)
            .await
            .map_err(|_| SessionDomainError::Unavailable {
                message: "Host preparation observation expired".into(),
            })?
    }
    async fn ensure_attached(
        &self,
        session: &SessionRecord,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        self.check_repository(&repository)?;
        self.record(session)?
            .owner
            .ensure_attached(session, repository)
            .await
    }
    async fn check_alive(
        &self,
        session: &SessionRecord,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<bool, SessionDomainError> {
        self.check_repository(&repository)?;
        self.record(session)?
            .owner
            .check_alive(session, repository)
            .await
    }
    async fn reconcile(
        &self,
        pending: JointPendingOperation,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<(), SessionDomainError> {
        self.check_repository(&repository)?;
        if pending.request.candidate.is_some() || pending.request.candidate_load.is_some() {
            let selected = self.revision(&pending.admission.binding.configuration_revision)?;
            let (_, budget) = selected.driver_budget();
            let driver = self.clone();
            self.guard
                .drive_joint(
                    pending.admission.intent_id.clone(),
                    None,
                    budget,
                    async move { driver.reconcile_driven(pending, repository).await },
                )
                .await?;
            return Ok(());
        }
        self.reconcile_driven(pending, repository).await
    }
    async fn close(
        &self,
        context: JointOperationContext,
        session: SessionRecord,
        note: Option<String>,
        repository: Arc<dyn SessionRepository>,
    ) -> Result<SessionRecord, SessionDomainError> {
        self.check_repository(&repository)?;
        let binding = session.execution_backing.joint().ok_or_else(denied)?;
        let selected = self
            .revisions
            .get(&binding.configuration_revision)
            .ok_or_else(denied)?;
        if binding.owner_kind != selected.profile.owner_kind
            || session.runtime.runtime_kind != selected.profile.runtime_kind
        {
            return Err(denied());
        }
        if selected.recovery_only
            || self.revision(&binding.configuration_revision).is_err()
            || selected
                .profile
                .candidate_startup
                .as_ref()
                .is_some_and(|s| s.validate_sources().is_err())
        {
            let p = crate::close::prepare(context, session, repository.clone(), note).await?;
            crate::close::block(&p, repository, "configuration_changed").await?;
            return Err(denied());
        }
        selected
            .owner
            .close(context, session, note, repository)
            .await
    }
}

fn host_capabilities(
    p: &ExecutionProfile,
    principal: &str,
    owner: &str,
    now: u64,
) -> Result<BTreeSet<SandboxCapability>, SessionDomainError> {
    let mut capabilities = BTreeSet::new();
    for (operation, capability) in [
        (Capability::HostRead, SandboxCapability::FileRead),
        (Capability::HostWrite, SandboxCapability::FileWrite),
        (Capability::HostExec, SandboxCapability::Exec),
    ] {
        if p.declaration.operation_subset.contains(&operation) {
            p.admit(principal, owner, now, false, &operation)?;
            capabilities.insert(capability);
        }
    }
    Ok(capabilities)
}

fn host_policy(
    p: &ExecutionProfile,
    management: &ManagementConfig,
    workspace: String,
) -> HostCapabilityPolicyV1 {
    HostCapabilityPolicyV1 {
        schema_version: 1,
        configuration_revision: p.revision.clone(),
        deployment_id: p.deployment_id.clone(),
        backend_release_ref: p.release.release_version.clone(),
        sdk_fingerprint: EXPECTED_CONTRACT_FINGERPRINT.into(),
        frozen_host_config_digest: management_config_digest(management),
        evidence_refs: p.declaration.evidence_refs.values().cloned().collect(),
        paths: HostPathPolicyV1 {
            workspace_backend_root: workspace,
            fs_relative_workspace: ".".into(),
            home_relative: None,
            mapping_version: 1,
        },
        exec: p
            .declaration
            .operation_subset
            .contains(&Capability::HostExec),
        read: p
            .declaration
            .operation_subset
            .contains(&Capability::HostRead),
        overwrite: p
            .declaration
            .operation_subset
            .contains(&Capability::HostWrite),
        max_timeout_ms: p.research_limits.wall_timeout_ms,
        max_output_bytes: 65536,
        max_argv_items: 256,
        max_argv_bytes: 32768,
        max_file_bytes: 1048576,
        max_inflight: 16,
        max_reserved_bytes: 16777216,
        mkdir_timeout_ms: 30000,
        exited_settlement_declared: true,
        timeout_settlement_declared: false,
    }
}
