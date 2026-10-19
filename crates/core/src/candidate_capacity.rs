//! Fixed-volume capacity evidence bound to a calibrated deployment and scope.
use crate::{candidate_store::CandidateOperationKind, SessionDomainError};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateCapacityBounds {
    pub trusted: bool,
    pub calibration_digest: String,
    pub deployment_fingerprint: String,
    pub volume_bytes: u64,
    pub volume_inodes: u64,
    pub root_bytes: u64,
    pub child_bytes: u64,
    pub cow_peak_bytes: u64,
    pub capture_peak_bytes: u64,
    pub reports_peak_bytes: u64,
    pub margin_bytes: u64,
    pub peak_inodes: u64,
    pub margin_inodes: u64,
    pub max_entries: u64,
    pub max_file_bytes: u64,
    pub max_total_content_bytes: u64,
}
fn bad() -> SessionDomainError {
    SessionDomainError::Conflict {
        message: "trusted Root/COW/capture/report capacity bounds missing or exceeded".into(),
    }
}
impl CandidateCapacityBounds {
    pub fn disk_units(
        &self,
        kind: &CandidateOperationKind,
        deployment: &str,
        target_replicas: u32,
    ) -> Result<u32, SessionDomainError> {
        let h = &self.calibration_digest;
        if target_replicas < 2
            || !self.trusted
            || self.deployment_fingerprint != deployment
            || h.len() != 71
            || !h.starts_with("sha256:")
            || !h[7..].bytes().all(|b| b.is_ascii_hexdigit())
            || [
                self.volume_bytes,
                self.volume_inodes,
                self.root_bytes,
                self.child_bytes,
                self.cow_peak_bytes,
                self.capture_peak_bytes,
                self.reports_peak_bytes,
                self.margin_bytes,
                self.peak_inodes,
                self.margin_inodes,
                self.max_entries,
                self.max_file_bytes,
                self.max_total_content_bytes,
            ]
            .contains(&0)
            || self
                .peak_inodes
                .checked_add(self.margin_inodes)
                .is_none_or(|n| n > self.volume_inodes)
            || self.max_file_bytes > self.max_total_content_bytes
        {
            return Err(bad());
        }
        let multiplier = if *kind == CandidateOperationKind::Save {
            u64::from(target_replicas)
        } else {
            1
        };
        let bytes = self
            .child_bytes
            .checked_add(self.cow_peak_bytes)
            .and_then(|n| n.checked_add(self.capture_peak_bytes))
            .and_then(|n| n.checked_add(self.reports_peak_bytes))
            .and_then(|n| n.checked_mul(multiplier))
            .and_then(|n| n.checked_add(self.root_bytes))
            .and_then(|n| n.checked_add(self.margin_bytes))
            .ok_or_else(bad)?;
        if bytes > self.volume_bytes {
            return Err(bad());
        }
        u32::try_from(bytes.div_ceil(1024 * 1024)).map_err(|_| bad())
    }
    pub fn admit_scope(
        &self,
        entries: u64,
        file_bytes: u64,
        total_bytes: u64,
    ) -> Result<(), SessionDomainError> {
        if entries == 0
            || entries > self.max_entries
            || file_bytes > self.max_file_bytes
            || total_bytes > self.max_total_content_bytes
        {
            return Err(bad());
        }
        Ok(())
    }
}
