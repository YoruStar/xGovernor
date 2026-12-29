//! Shared application-layer messages for CLI and MCP callers.
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::execution::{
    Capability, EnvironmentRestore, Failure, ForkRequest, Isolation, MutationContext, NetworkPolicy,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum BackendKind {
    Thinkprocess,
    E2b,
    Docker,
    Worktree,
}

/// Auto chooses the first configured backend in E2B, Docker,
/// worktree order. Validate that selection; rejection never falls through.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(tag = "selection", content = "backend", rename_all = "snake_case")]
pub enum BackendSelection {
    Auto,
    Explicit(BackendKind),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct ExecutionRequirements {
    pub capabilities: BTreeSet<Capability>,
    pub isolation: Isolation,
    pub joint_snapshots: bool,
    pub independent_branches: bool,
    #[serde(default)]
    pub can_reset_history: bool,
}

/// Payload belongs to this namespace and schema, never to the common protocol.
/// For example, mcts max_iters and branching live only in `parameters` here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct AlgorithmConfig {
    pub namespace: String,
    pub version: String,
    pub schema: String,
    pub parameters: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OpenCodeModel {
    #[serde(rename = "providerID")]
    pub provider_id: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct RunConfig {
    /// OpenCode message model at submission. Credentials remain on the execution host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opencode_model: Option<OpenCodeModel>,
    /// Effective task default or explicit override, persisted with the run.
    pub network_policy: NetworkPolicy,
    pub backend: BackendSelection,
    pub requirements: ExecutionRequirements,
    pub algorithm: AlgorithmConfig,
}

impl RunConfig {
    /// Construct every host-initiated branch, including scoring and official
    /// evaluation, from this persisted effective configuration. Task defaults
    /// and user overrides must already have been resolved before persistence.
    pub fn fork_request(
        &self,
        context: MutationContext,
        parent_state_id: String,
        inherit_history: bool,
        environment_restore: EnvironmentRestore,
    ) -> ForkRequest {
        ForkRequest {
            context,
            parent_state_id,
            network_policy: self.network_policy,
            inherit_history,
            environment_restore,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CodeSource {
    Task {
        task: String,
        reference: String,
    },
    Snapshot {
        state_id: String,
    },
    /// Package the current contents of this Git repository after confirmation.
    LocalRepository {
        path: std::path::PathBuf,
    },
    WorkspacePackage {
        digest: String,
        manifest_ref: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct WorkspaceApproval {
    /// SHA-256 of the proposed archive.
    pub digest: String,
    /// SHA-256 binding the complete manifest, including the upload target.
    pub manifest_ref: String,
    pub backend: BackendKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct StartApproval {
    /// Required for package upload, bound to digest, manifest and selected target.
    pub workspace: Option<WorkspaceApproval>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct SourceSession {
    pub session_id: String,
    pub turn_id: Option<String>,
}

/// Persist before returning Accepted; packaging/provisioning runs in background.
/// Same start_key and same request returns the same run; changed request conflicts.
/// Validate workspace approval in the endpoint itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct StartRequest {
    pub start_key: String,
    pub goal: String,
    pub content: String,
    pub code_source: CodeSource,
    pub config: RunConfig,
    pub approval: StartApproval,
    pub source_session: Option<SourceSession>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Accepted,
    Running,
    Cancelling,
    Completed,
    Cancelled,
    Failed,
    /// Process disappeared. No crash resume in the first implementation.
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupStatus {
    Pending,
    Complete,
    /// Unconfirmed mutations/resources remain tracked by their identities.
    Unknown,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartResponse {
    pub run_id: String,
    pub status: RunStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusRequest {
    pub run_id: String,
    /// Return only events strictly after this run-local sequence.
    pub after_sequence: u64,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PatchApplication {
    Applied { repository: String },
    Failed { reason: String, patch: String },
    NotAttempted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_application: Option<PatchApplication>,
    pub run_id: String,
    pub status: RunStatus,
    pub summary: String,
    pub backend: Option<BackendKind>,
    pub cleanup: CleanupStatus,
    pub source_session: Option<SourceSession>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub failure: Option<Failure>,
    pub last_model_error: Option<ModelErrorObservation>,
    #[serde(default)]
    pub usage: Usage,
    pub run: RunSummary,
    pub patch_view: PatchView,
    pub events: Vec<crate::event::RunEvent>,
    /// Last sequence returned, or the requested cursor if no events were returned.
    pub next_sequence: u64,
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRequest {
    pub run_id: String,
    pub reason: String,
}

/// Repeatable. effective means Cancelled is durable and execution stopped.
/// A request that is merely accepted returns effective=false/Cancelling.
/// A previously recorded terminal wins; cancellation never overwrites it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelResponse {
    pub run_id: String,
    pub status: RunStatus,
    pub effective: bool,
    pub cleanup: CleanupStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultRequest {
    pub run_id: String,
}

/// Opaque, run-scoped reference resolved through controlled artifact access.
/// It is neither an arbitrary host path nor permission to fetch an external URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub artifact_id: String,
    pub kind: String,
    pub media_type: String,
    pub expires_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Continuation {
    pub agent: String,
    pub reference: ArtifactRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStat {
    pub path: String,
    /// Git reports no line counts for binary changes.
    pub added: Option<u64>,
    pub deleted: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verification {
    pub score: serde_json::Number,
    pub evaluation_version: String,
    pub test_report: Option<String>,
}

/// Summary and controlled references, not unbounded logs or automatic patch apply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed_files: Option<Vec<FileStat>>,
    pub summary: String,
    pub answer: String,
    pub stop_reason: String,
    pub selected_candidate_id: Option<String>,
    pub artifacts: Vec<ArtifactRef>,
    pub continuation: Option<Continuation>,
    pub limitations: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PatchView {
    Delivered {
        bytes: u64,
    },
    Omitted {
        bytes: u64,
    },
    #[default]
    Unregistered,
    Damaged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultResponse {
    pub last_model_error: Option<ModelErrorObservation>,
    #[serde(default)]
    pub usage: Usage,
    pub goal: String,
    pub next_sequence: u64,
    pub verification: Option<Verification>,
    pub run: RunSummary,
    pub patch_view: PatchView,
    pub result: Option<RunResult>,
    pub failure: Option<Failure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRequest {
    pub source_session_id: Option<String>,
    pub cursor: Option<String>,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListResponse {
    pub runs: Vec<RunSummary>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct UsageReport {
    #[serde(flatten)]
    pub usage: Usage,
    pub failure: Option<Failure>,
    pub last_model_error: Option<ModelErrorObservation>,
}

/// Last model request failure in ledger order, independent of the run outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct ModelErrorObservation {
    pub job_id: String,
    #[serde(flatten)]
    pub diagnostic: crate::execution::ModelDiagnostic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum RunErrorCode {
    InvalidRequest,
    RunNotFound,
    CapabilityMismatch,
    BackendUnavailable,
    WorkspaceApprovalMismatch,
    WorkspaceUnsupported,
    StartKeyConflict,
    StartIncomplete {
        #[cfg_attr(feature = "json-schema", schemars(length(min = 1)))]
        run_id: String,
    },
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
enum ErrorCategory {
    Validation,
    NotFound,
    Capability,
    Backend,
    Approval,
    Workspace,
    Conflict,
    Execution,
    Internal,
}

/// Output only. No business operation is safe to replay automatically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, thiserror::Error)]
#[error("{message}")]
pub struct RunError {
    #[serde(flatten)]
    code: RunErrorCode,
    category: ErrorCategory,
    pub message: String,
    retryable: bool,
    request_id: Option<String>,
}

// Close each tagged branch separately. A closed outer object would reject
// fields declared only by a flattened variant (notably run_id).
#[cfg(feature = "json-schema")]
impl schemars::JsonSchema for RunError {
    fn schema_name() -> String {
        "RunError".into()
    }

    fn json_schema(gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut schema = RunErrorCode::json_schema(gen).into_object();
        for variant in schema
            .subschemas()
            .one_of
            .as_mut()
            .expect("tagged error codes")
        {
            let mut branch = variant.clone().into_object();
            let fields = branch.object();
            fields.additional_properties = Some(Box::new(false.into()));
            for (key, ty) in [
                ("message", gen.subschema_for::<String>()),
                ("category", gen.subschema_for::<ErrorCategory>()),
                ("retryable", gen.subschema_for::<bool>()),
                ("request_id", gen.subschema_for::<Option<String>>()),
            ] {
                fields.properties.insert(key.into(), ty);
                fields.required.insert(key.into());
            }
            *variant = branch.into();
        }
        schema.into()
    }
}

impl RunError {
    pub fn new(code: RunErrorCode, message: impl Into<String>) -> Self {
        use RunErrorCode::*;
        let category = match &code {
            InvalidRequest => ErrorCategory::Validation,
            RunNotFound => ErrorCategory::NotFound,
            CapabilityMismatch => ErrorCategory::Capability,
            BackendUnavailable => ErrorCategory::Backend,
            WorkspaceApprovalMismatch => ErrorCategory::Approval,
            WorkspaceUnsupported => ErrorCategory::Workspace,
            StartKeyConflict => ErrorCategory::Conflict,
            StartIncomplete { run_id } if run_id.trim().is_empty() => return Self::internal(),
            StartIncomplete { .. } => ErrorCategory::Execution,
            Internal => ErrorCategory::Internal,
        };
        Self {
            code,
            category,
            message: message.into(),
            retryable: false,
            request_id: None,
        }
    }

    pub fn code(&self) -> RunErrorCode {
        self.code.clone()
    }

    pub fn internal() -> Self {
        Self::new(RunErrorCode::Internal, "run operation unavailable")
    }

    pub fn start_incomplete(id: &str) -> Self {
        Self::new(
            RunErrorCode::StartIncomplete { run_id: id.into() },
            format!("Start incomplete. Check run {id} before taking further action."),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub tokens: u64,
    pub cost_microunits: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub token_usage_incomplete: bool,
}

#[test]
fn public_errors_identify_the_operation_and_only_accepted_starts_carry_an_id() {
    use serde_json::json;
    use RunErrorCode::*;
    for (code, name, category) in [
        (InvalidRequest, "invalid_request", "validation"),
        (RunNotFound, "run_not_found", "not_found"),
        (CapabilityMismatch, "capability_mismatch", "capability"),
        (BackendUnavailable, "backend_unavailable", "backend"),
        (
            WorkspaceApprovalMismatch,
            "workspace_approval_mismatch",
            "approval",
        ),
        (WorkspaceUnsupported, "workspace_unsupported", "workspace"),
        (StartKeyConflict, "start_key_conflict", "conflict"),
        (Internal, "internal", "internal"),
    ] {
        assert_eq!(
            json!(RunError::new(code, "detail")),
            json!({"code":name,"category":category,
            "message":"detail","retryable":false,"request_id":null})
        );
    }
    let accepted = json!(RunError::start_incomplete("r1"));
    assert_eq!(accepted["code"], "start_incomplete");
    assert_eq!(accepted["category"], "execution");
    assert_eq!(accepted["run_id"], "r1");
    assert_eq!(RunError::start_incomplete(" ").code(), Internal);
}
