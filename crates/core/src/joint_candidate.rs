//! Internal candidate identities and count admission; never a public capability.
use crate::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointCandidateCountPolicyV1 {
    pub policy_ref: String,
    pub limits: BTreeMap<String, u32>,
    pub retained_per_runtime: u32,
    pub retained_per_source: u32,
    pub active_per_runtime: u32,
    pub active_per_target: u32,
    pub max_primary_attempts: u32,
    pub max_observations: u32,
}
impl JointCandidateCountPolicyV1 {
    pub fn validate(&self) -> Result<(), SessionDomainError> {
        let kinds = [
            "root",
            "live_child",
            "backing_child",
            "retained_checkpoint",
            "proof_checkpoint",
            "pending_child",
        ];
        if self.policy_ref.is_empty()
            || self.limits.len() != kinds.len()
            || kinds
                .iter()
                .any(|k| self.limits.get(*k).is_none_or(|v| *v == 0))
            || !(1..=256).contains(&self.retained_per_runtime)
            || !(1..=64).contains(&self.retained_per_source)
            || !(1..=2).contains(&self.active_per_runtime)
            || self.active_per_target != 1
            || !(5..=64).contains(&self.max_primary_attempts)
            || !(8..=1024).contains(&self.max_observations)
        {
            return Err(unsupported_joint("candidate_policy"));
        }
        Ok(())
    }
    pub fn digest(&self) -> String {
        host_digest(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointCandidatePrepareV1 {
    pub schema_version: u32,
    pub source_snapshot: SessionRecord,
    pub source_generation: u64,
    pub source_native_id: String,
    pub native_root_id: String,
    pub root_binding: JointBinding,
    pub root_generation: u64,
    pub runtime_scope: String,
    pub policy: JointCandidateCountPolicyV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointStepIdentityV1 {
    pub schema_version: u32,
    pub seq: u32,
    pub logical_action: String,
    pub attempt_no: u32,
    pub domain: String,
    pub domain_request_id: String,
    pub target: JointNativeObject,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointStepObservationV1 {
    pub observation_id: String,
    pub origin: String,
    pub domain_request_id: String,
    pub domain_state: String,
    pub result: Value,
    pub partial: Vec<JointNativeObject>,
    pub fresh_view: Option<Value>,
    pub capture: Option<JointCaptureEvidenceV1>,
    pub blocker: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointCaptureEvidenceV1 {
    pub request_id: String,
    pub checkpoint_id: String,
    pub source_id: String,
    pub source_state: String,
    pub content_revision: String,
    pub fs_kind: String,
    pub fs: String,
    pub branch_id: Option<String>,
    pub snapshot_id: String,
    pub session_format: Value,
    pub session_artifact_digest: String,
    pub record: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointCandidateStateV1 {
    pub schema_version: u32,
    pub public_checkpoint_id: String,
    pub binding: JointBinding,
    pub generation: u64,
    pub save_intent_id: String,
    pub root_binding: JointBinding,
    pub root_generation: u64,
    pub logical_root_id: String,
    pub lifecycle_parent_id: String,
    pub provenance: JointCandidatePrepareV1,
    pub backing_id: Option<String>,
    pub backing_branch_id: Option<String>,
    pub paired_checkpoint_id: Option<String>,
    pub source_proof_checkpoint_id: Option<String>,
    pub source_capture: Option<JointCaptureEvidenceV1>,
    pub backing_capture: Option<JointCaptureEvidenceV1>,
    pub state: String,
    pub blocker: Option<String>,
    pub owner_intent_id: Option<String>,
    pub owner_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointCleanupItemV1 {
    pub schema_version: u32,
    pub cleanup_id: String,
    pub origin_intent_id: String,
    pub origin_step: String,
    pub binding: JointBinding,
    pub generation: u64,
    pub root_binding: JointBinding,
    pub root_generation: u64,
    pub logical_root_id: String,
    pub native_root_id: String,
    pub runtime_scope: String,
    pub resource_kind: String,
    pub native_id: String,
    pub allocation_key: String,
    pub reason: String,
    pub state: String,
    pub holder_intent_id: Option<String>,
    pub remove_steps: Vec<String>,
    pub blocker: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JointOperationRecordV1 {
    pub operation: JointPendingOperation,
    pub publication: Option<JointPublication>,
}

impl JointNativeIntent {
    /// Validates the immutable candidate journal before storage or recovery I/O.
    pub fn validate_candidate_identity(&self) -> Result<(), SessionDomainError> {
        let invalid = || SessionDomainError::Conflict {
            message: "candidate step identity invalid".into(),
        };
        let j = self.journal.as_ref().ok_or_else(invalid)?;
        let checkpoint =
            self.method.starts_with("checkpoint.") || self.method == "thinkthread.restore";
        let expected = match self.method.as_str() {
            "checkpoint.create" if !self.compensation => j.logical_action.as_str(),
            "thinkthread.restore" if !self.compensation => "restore",
            "thinkthread.fork" if !self.compensation => j.logical_action.as_str(),
            "thinkthread.start" if !self.compensation => j.logical_action.as_str(),
            "thinkthread.stop" if !self.compensation => j.logical_action.as_str(),
            "checkpoint.remove" | "thinkthread.stop" | "thinkthread.remove"
                if self.compensation =>
            {
                j.logical_action.as_str()
            }
            _ => return Err(invalid()),
        };
        let effect = if matches!(
            self.method.as_str(),
            "checkpoint.create" | "thinkthread.fork"
        ) {
            NativeEffect::Create
        } else if self.method.ends_with("remove") {
            NativeEffect::Remove
        } else {
            NativeEffect::Mutate
        };
        if self.effect != effect {
            return Err(invalid());
        }
        if j.schema_version != 1
            || j.attempt_no == 0
            || j.target.id.trim().is_empty()
            || !["root", "child", "checkpoint"].contains(&j.target.kind.as_str())
            || j.logical_action.trim().is_empty()
            || j.seq == u32::MAX
            || self.step.trim().is_empty()
            || uuid::Uuid::parse_str(&self.operation_id).is_err()
            || self.digest.len() != 64
            || !self.digest.bytes().all(|b| b.is_ascii_hexdigit())
            || j.domain
                != (if checkpoint {
                    "checkpoint"
                } else {
                    "management"
                })
            || j.domain_request_id
                != (if checkpoint {
                    format!("req-{}", self.operation_id)
                } else {
                    self.operation_id.clone()
                })
        {
            return Err(invalid());
        }
        let target_matches = match self.method.as_str() {
            "thinkthread.fork" => {
                self.params["sourceThinkthreadId"].as_str() == Some(j.target.id.as_str())
            }
            "thinkthread.start" | "checkpoint.create" | "thinkthread.restore" => {
                self.params["thinkthreadId"].as_str() == Some(j.target.id.as_str())
            }
            "checkpoint.remove" => {
                self.params["checkpointId"].as_str() == Some(j.target.id.as_str())
            }
            "thinkthread.stop" | "thinkthread.remove" => self.params["thinkthreadIds"]
                .as_array()
                .is_some_and(|ids| ids.len() == 1 && ids[0].as_str() == Some(j.target.id.as_str())),
            _ => false,
        };
        if !target_matches
            || (checkpoint
                && self.params["runtimeThinkthreadId"]
                    .as_str()
                    .is_none_or(str::is_empty))
        {
            return Err(invalid());
        }
        if !self.compensation {
            let save = ["source_capture", "fork", "start", "backing_capture", "stop"];
            let load = [
                "restore",
                "backing_start",
                "live_fork",
                "backing_stop",
                "live_start",
                "live_capture",
            ];
            let action = j.logical_action.as_str();
            let method = match action {
                "source_capture" | "backing_capture" | "live_capture" => "checkpoint.create",
                "restore" => "thinkthread.restore",
                "fork" | "live_fork" => "thinkthread.fork",
                "start" | "backing_start" | "live_start" => "thinkthread.start",
                "stop" | "backing_stop" => "thinkthread.stop",
                _ => return Err(invalid()),
            };
            if j.attempt_no != 1
                || j.logical_action != expected
                || self.method != method
                || (save.get(j.seq as usize).copied() != Some(action)
                    && load.get(j.seq as usize).copied() != Some(action))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
