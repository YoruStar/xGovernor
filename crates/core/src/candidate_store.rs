//! Versioned, internal candidate ownership records. None of these types are wire contracts.
use crate::{
    JointAdmission, JointBinding, JointNativeIntent, JointOperationContext, SessionRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[path = "candidate_fingerprint.rs"]
pub(crate) mod fingerprint;

pub const CANDIDATE_OWNER_KIND: &str = "thinkthread_candidate_v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateOperationKind {
    Open,
    Save,
    Load,
    Repair,
    Delete,
    LiveClose,
    RootLifecycle,
    Cleanup,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateAttemptStart {
    pub attempt_id: String,
    pub prerequisite_repair: bool,
    pub result_scope: String,
    pub source_replica_id: Option<String>,
    pub source_replica_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateFailureConfirmation {
    pub failure_id: String,
    pub original_uuid: String,
    pub replica_id: String,
    pub replica_generation: u64,
    pub evidence_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaState {
    StoppedVerified,
    Active,
    Unknown,
    NeedsRecovery,
    CleanupPending,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePolicy {
    pub configuration_revision: String,
    pub deployment_fingerprint: String,
    pub sdk_fingerprint: String,
    pub session_format: String,
    pub asset_scope_digest: String,
    pub target_replicas: u32,
    pub fault_limit: u32,
    pub max_primary_attempts: u32,
    pub max_prerequisite_repair_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_size_bounds: Option<crate::candidate_capacity::CandidateCapacityBounds>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateAllocation {
    pub allocation_id: String,
    pub owner_binding_id: String,
    pub kind: String,
    pub units: u32,
    pub object: Option<crate::JointNativeObject>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePrepareRequest {
    pub context: JointOperationContext,
    pub kind: CandidateOperationKind,
    pub binding: JointBinding,
    pub root_binding: JointBinding,
    pub policy: CandidatePolicy,
    pub input_digest: String,
    pub expected_binding_generation: u64,
    pub source_binding: Option<JointBinding>,
    pub manifest: Option<CandidateManifest>,
    pub allocations: Vec<CandidateAllocation>,
    pub native: JointNativeIntent,
    pub publication_input: Option<SessionRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateAdmission {
    pub joint: JointAdmission,
    pub root_binding_id: String,
    pub binding_generations: BTreeMap<String, u64>,
    pub source_epochs: BTreeMap<String, u64>,
    pub k_epoch: Option<u64>,
    pub active_attempt_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateManifest {
    pub candidate_binding_id: String,
    pub public_checkpoint_id: String,
    pub source_runtime_id: String,
    pub source_binding_id: String,
    pub source_binding_generation: u64,
    /// Null in an admission template; the source pair freezes the exact captured boundary.
    pub committed_boundary: Value,
    pub agent_digest: String,
    pub host_manifest_digest: String,
    pub host_rules_version: u32,
    pub asset_scope_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateNativeStep {
    pub native: JointNativeIntent,
    pub attempt_id: Option<String>,
    pub sequence: u32,
    pub target_binding: JointBinding,
    pub source_binding: Option<JointBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateObservation {
    pub observation_id: String,
    pub target_binding_id: String,
    pub native_id: String,
    pub branch_id: Option<String>,
    pub native_parent_id: Option<String>,
    pub root_runtime_generation: u64,
    pub state: String,
    pub session_ready: bool,
    pub needs_recovery: bool,
    pub original_step: String,
    pub result_digest: String,
}

impl CandidateObservation {
    pub fn digest_for_view(view: &Value) -> std::result::Result<String, serde_json::Error> {
        Ok(fingerprint::sha256(&serde_json::to_vec(view)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePairEvidence {
    pub evidence_id: String,
    pub attempt_id: String,
    pub target_binding_id: String,
    pub target_binding_generation: u64,
    pub replica_id: Option<String>,
    pub replica_generation: Option<u64>,
    pub native_child_id: String,
    pub branch_id: String,
    pub capture_step: String,
    pub native_checkpoint_id: String,
    pub content_revision: String,
    pub agent_digest: String,
    pub host_manifest_digest: String,
    pub host_report_id: String,
    pub asset_scope_digest: String,
    pub ready_observation_id: String,
    pub stop_observation_id: Option<String>,
    pub root_runtime_generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateHostReport {
    pub report_id: String,
    pub attempt_id: String,
    pub expected_manifest_digest: String,
    pub actual_manifest_digest: String,
    pub rules_version: u32,
    pub equivalent: bool,
    pub required_differences: Vec<Value>,
    pub hardlink_differences: Vec<Value>,
    pub mtime_differences: Vec<Value>,
    pub scope_digest: String,
    pub evidence_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateReplica {
    pub replica_id: String,
    pub candidate_binding_id: String,
    pub owner_binding_generation: u64,
    pub root_binding_id: String,
    pub native_child_id: String,
    pub branch_id: String,
    pub replica_generation: u64,
    pub state: ReplicaState,
    pub verified_generation: Option<u64>,
    pub verification_id: Option<String>,
    pub active_attempt_id: Option<String>,
    pub recovery_blocker_id: Option<String>,
    pub row_version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePendingOperation {
    pub request: CandidatePrepareRequest,
    pub admission: CandidateAdmission,
    pub stage: String,
    pub steps: Vec<(CandidateNativeStep, Option<crate::JointNativeOutcome>)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupState {
    Pending,
    Prepared,
    Blocked,
    WaitingDependency,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateCleanupPlan {
    pub plan_id: String,
    pub origin_intent_id: String,
    pub origin_attempt_id: Option<String>,
    pub root_binding_id: String,
    pub candidate_binding_id: Option<String>,
    pub reason: String,
    pub cleanup_intent_id: Option<String>,
    pub state: CleanupState,
    pub delegated_by: Option<String>,
    pub delegated_fence_token: Option<CandidateAdmission>,
    pub targets: Vec<CandidateCleanupTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateCleanupTarget {
    pub object: crate::JointNativeObject,
    pub owner_binding_id: String,
    pub owner_generation: u64,
    pub allocation_ids: Vec<String>,
    pub dependency_snapshot_digest: String,
}
