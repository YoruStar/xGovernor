//! Bounded, identity-bound Host report validation for candidate evidence.
use crate::candidate_store::fingerprint::sha256;
use crate::SessionDomainError;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};

fn reject(reason: &str) -> SessionDomainError {
    SessionDomainError::Conflict {
        message: reason.into(),
    }
}
type Result<T> = std::result::Result<T, SessionDomainError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorLimits {
    pub max_entries: u64,
    pub max_manifest_bytes: u64,
    pub max_file_bytes: u64,
    pub max_total_content_bytes: u64,
    pub timeout_ms: u64,
    pub max_page_bytes: u64,
    pub max_pages: u64,
}
impl CollectorLimits {
    pub fn validate(&self) -> Result<()> {
        if !(1..=1_000_000).contains(&self.max_entries)
            || !(1..=256 * 1024 * 1024).contains(&self.max_manifest_bytes)
            || !(1..=32 * 1024 * 1024 * 1024).contains(&self.max_file_bytes)
            || !(1..=128 * 1024 * 1024 * 1024).contains(&self.max_total_content_bytes)
            || !(1..=3_600_000).contains(&self.timeout_ms)
            || !(1..=256 * 1024).contains(&self.max_page_bytes)
            || !(1..=16384).contains(&self.max_pages)
            || self.max_file_bytes > self.max_total_content_bytes
            || self.max_manifest_bytes > self.max_pages.saturating_mul(self.max_page_bytes)
        {
            return Err(reject("invalid bounded collector configuration"));
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<String> {
        self.validate()?;
        Ok(sha256(
            &serde_json::to_vec(self).map_err(|_| reject("collector encoding"))?,
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportBinding {
    pub job_id: String,
    pub native_child_id: String,
    pub branch_id: String,
    pub root_runtime_generation: u64,
    pub scope_digest: String,
    pub fence_digest: String,
    pub collector_sha256: String,
    pub limits_digest: String,
    pub asset_admission_digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostManifestEntry {
    pub path_bytes: String,
    pub kind: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: Option<u64>,
    pub content_sha256: Option<String>,
    pub symlink_target_bytes: Option<String>,
    pub device: Option<u64>,
    pub hardlink_group: Option<String>,
    pub mtime_ns: i128,
    pub acl_scan: String,
    pub xattr_names: Vec<String>,
    pub metadata_scan_digest: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostManifest {
    pub schema_version: u32,
    pub rules_version: u32,
    pub binding: ReportBinding,
    pub entries: Vec<HostManifestEntry>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostComparison {
    pub equivalent: bool,
    pub required_differences: Vec<String>,
    pub hardlink_differences: Vec<String>,
    pub mtime_differences: Vec<String>,
    pub expected_report_digest: String,
    pub actual_report_digest: String,
}
fn hash_string(s: &str) -> bool {
    s.len() == 71
        && s.starts_with("sha256:")
        && s[7..]
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
impl HostManifest {
    pub fn validate(&self, limits: &CollectorLimits) -> Result<()> {
        limits.validate()?;
        if self.schema_version != 1
            || self.rules_version != 1
            || self.binding.root_runtime_generation == 0
            || [
                &self.binding.job_id,
                &self.binding.native_child_id,
                &self.binding.branch_id,
            ]
            .iter()
            .any(|s| s.is_empty())
            || [
                &self.binding.scope_digest,
                &self.binding.fence_digest,
                &self.binding.collector_sha256,
                &self.binding.asset_admission_digest,
            ]
            .iter()
            .any(|s| !hash_string(s))
            || self.binding.limits_digest != limits.digest()?
            || self.entries.is_empty()
            || self.entries.len() as u64 > limits.max_entries
        {
            return Err(reject(
                "manifest identity, version or entry budget mismatch",
            ));
        }
        let mut previous: Option<Vec<u8>> = None;
        let mut total = 0u64;
        let mut directories = std::collections::BTreeSet::new();
        for (i, entry) in self.entries.iter().enumerate() {
            let path = STANDARD
                .decode(&entry.path_bytes)
                .map_err(|_| reject("invalid path encoding"))?;
            if STANDARD.encode(&path) != entry.path_bytes
                || path.contains(&0)
                || path.starts_with(b"/")
                || (i == 0 && (!path.is_empty() || entry.kind != "directory"))
                || (i > 0 && path.is_empty())
                || (!path.is_empty()
                    && path
                        .split(|b| *b == b'/')
                        .any(|s| s.is_empty() || s == b"." || s == b".."))
                || previous.as_ref().is_some_and(|p| p >= &path)
            {
                return Err(reject(
                    "manifest paths are not a complete canonical ordering",
                ));
            }
            if i > 0 {
                let parent = path
                    .iter()
                    .rposition(|b| *b == b'/')
                    .map_or(&b""[..], |at| &path[..at]);
                if !directories.contains(parent) {
                    return Err(reject(
                        "manifest parent directory missing or not a directory",
                    ));
                }
            }
            if entry.kind == "directory" {
                directories.insert(path.clone());
            }
            let type_mode = match entry.kind.as_str() {
                "file" => 0o100000,
                "directory" => 0o040000,
                "symlink" => 0o120000,
                "character" => 0o020000,
                "block" => 0o060000,
                _ => 0,
            };
            if type_mode == 0 || entry.mode & 0o170000 != type_mode {
                return Err(reject("manifest type and mode disagree"));
            }
            previous = Some(path);
            if entry.acl_scan != "absent"
                || !entry.xattr_names.is_empty()
                || !hash_string(&entry.metadata_scan_digest)
                || entry.mode > 0o177777
            {
                return Err(reject("unreviewed or unobservable manifest metadata"));
            }
            match entry.kind.as_str() {
                "file" => {
                    let size = entry.size.ok_or_else(|| reject("file size absent"))?;
                    total = total
                        .checked_add(size)
                        .ok_or_else(|| reject("content budget overflow"))?;
                    if size > limits.max_file_bytes
                        || total > limits.max_total_content_bytes
                        || !entry
                            .content_sha256
                            .as_ref()
                            .is_some_and(|s| hash_string(s))
                        || entry.symlink_target_bytes.is_some()
                        || entry.device.is_some()
                    {
                        return Err(reject("file identity or complete content budget mismatch"));
                    }
                }
                "symlink" => {
                    let bytes = STANDARD
                        .decode(
                            entry
                                .symlink_target_bytes
                                .as_ref()
                                .ok_or_else(|| reject("link target absent"))?,
                        )
                        .map_err(|_| reject("invalid link encoding"))?;
                    if bytes.is_empty()
                        || bytes.contains(&0)
                        || entry.content_sha256.is_some()
                        || entry.size.is_some()
                        || entry.device.is_some()
                        || entry.hardlink_group.is_some()
                    {
                        return Err(reject("invalid link metadata"));
                    }
                }
                "directory" | "character" | "block" => {
                    if entry.content_sha256.is_some()
                        || entry.size.is_some()
                        || entry.symlink_target_bytes.is_some()
                        || entry.hardlink_group.is_some()
                        || (entry.kind == "directory") != entry.device.is_none()
                    {
                        return Err(reject("invalid directory or device metadata"));
                    }
                }
                _ => return Err(reject("unsupported manifest file type")),
            }
        }
        if self.bytes()?.len() as u64 > limits.max_manifest_bytes {
            return Err(reject("complete manifest byte budget exceeded"));
        }
        Ok(())
    }
    pub fn bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|_| reject("manifest encoding"))
    }
    pub fn full_report_digest(&self) -> Result<String> {
        Ok(sha256(&self.bytes()?))
    }
    pub fn equivalence_digest(&self) -> Result<String> {
        let mut entries = self.entries.clone();
        for entry in &mut entries {
            entry.hardlink_group = None;
            entry.mtime_ns = 0;
            entry.metadata_scan_digest = String::new();
        }
        Ok(sha256(
            &serde_json::to_vec(&entries).map_err(|_| reject("manifest encoding"))?,
        ))
    }
    pub fn compare(&self, other: &Self, limits: &CollectorLimits) -> Result<HostComparison> {
        self.validate(limits)?;
        other.validate(limits)?;
        if self.binding.scope_digest != other.binding.scope_digest
            || self.binding.asset_admission_digest != other.binding.asset_admission_digest
            || self.binding.collector_sha256 != other.binding.collector_sha256
        {
            return Err(reject("manifest comparison scope changed"));
        }
        let mut result = HostComparison {
            equivalent: true,
            required_differences: vec![],
            hardlink_differences: vec![],
            mtime_differences: vec![],
            expected_report_digest: self.full_report_digest()?,
            actual_report_digest: other.full_report_digest()?,
        };
        use std::collections::BTreeMap;
        let a: BTreeMap<_, _> = self.entries.iter().map(|e| (&e.path_bytes, e)).collect();
        let b: BTreeMap<_, _> = other.entries.iter().map(|e| (&e.path_bytes, e)).collect();
        let keys: std::collections::BTreeSet<_> = a.keys().chain(b.keys()).copied().collect();
        for key in keys {
            match (a.get(key), b.get(key)) {
                (Some(a), Some(b)) => {
                    if a.hardlink_group != b.hardlink_group {
                        result.hardlink_differences.push(key.clone());
                    }
                    if a.mtime_ns != b.mtime_ns {
                        result.mtime_differences.push(key.clone());
                    }
                    let mut a = (**a).clone();
                    let mut b = (**b).clone();
                    a.hardlink_group = None;
                    b.hardlink_group = None;
                    a.mtime_ns = 0;
                    b.mtime_ns = 0;
                    a.metadata_scan_digest.clear();
                    b.metadata_scan_digest.clear();
                    if a != b {
                        result.required_differences.push(key.clone());
                    }
                }
                _ => result.required_differences.push(key.clone()),
            }
        }
        result.equivalent = result.required_differences.is_empty();
        let bytes = serde_json::to_vec(&result).map_err(|_| reject("comparison encoding"))?;
        if bytes.len() as u64 > limits.max_manifest_bytes {
            return Err(reject("complete comparison budget exceeded"));
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestPage {
    pub binding: ReportBinding,
    pub sequence: u64,
    pub offset: u64,
    pub bytes: Vec<u8>,
    pub byte_length: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEnd {
    pub binding: ReportBinding,
    pub eof: bool,
    pub pages: u64,
    pub entries: u64,
    pub bytes: u64,
    pub sha256: String,
}
/// Persist the whole job after each accepted page; reconnect never reconstructs a fresh deadline.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestJob {
    binding: ReportBinding,
    limits: CollectorLimits,
    started_at_ms: u64,
    deadline_ms: u64,
    pages: u64,
    bytes: Vec<u8>,
    invalid: bool,
    complete: bool,
}
impl ManifestJob {
    pub fn new(
        binding: ReportBinding,
        limits: CollectorLimits,
        started_at_ms: u64,
    ) -> Result<Self> {
        limits.validate()?;
        if binding.limits_digest != limits.digest()? {
            return Err(reject("collector limits not bound"));
        }
        let deadline_ms = started_at_ms
            .checked_add(limits.timeout_ms)
            .ok_or_else(|| reject("collector deadline overflow"))?;
        Ok(Self {
            binding,
            limits,
            started_at_ms,
            deadline_ms,
            pages: 0,
            bytes: vec![],
            invalid: false,
            complete: false,
        })
    }
    fn active(&self, now_ms: u64, binding: &ReportBinding) -> Result<()> {
        if self.invalid
            || self.complete
            || now_ms < self.started_at_ms
            || now_ms >= self.deadline_ms
            || binding != &self.binding
        {
            return Err(reject("report job expired, invalidated or fence changed"));
        }
        Ok(())
    }
    pub fn accept(
        &mut self,
        page: ManifestPage,
        now_ms: u64,
        current: &ReportBinding,
    ) -> Result<()> {
        let result = (|| {
            self.active(now_ms, current)?;
            if page.binding != self.binding
                || page.sequence != self.pages
                || page.offset != self.bytes.len() as u64
                || page.bytes.is_empty()
                || page.byte_length != page.bytes.len() as u64
                || page.sha256 != sha256(&page.bytes)
                || page.byte_length > self.limits.max_page_bytes
                || self.pages >= self.limits.max_pages
                || self.bytes.len() as u64 + page.byte_length > self.limits.max_manifest_bytes
            {
                return Err(reject(
                    "report page sequence, identity, hash or byte budget mismatch",
                ));
            }
            self.bytes.extend(page.bytes);
            self.pages += 1;
            Ok(())
        })();
        if result.is_err() {
            self.invalid = true;
        }
        result
    }
    pub fn finish(
        &mut self,
        end: ManifestEnd,
        now_ms: u64,
        current: &ReportBinding,
    ) -> Result<HostManifest> {
        let result = (|| {
            self.active(now_ms, current)?;
            if end.binding != self.binding
                || !end.eof
                || end.pages != self.pages
                || end.bytes != self.bytes.len() as u64
                || end.sha256 != sha256(&self.bytes)
            {
                return Err(reject("incomplete report ending"));
            }
            let manifest: HostManifest = serde_json::from_slice(&self.bytes)
                .map_err(|_| reject("invalid complete report"))?;
            manifest.validate(&self.limits)?;
            if manifest.binding != self.binding
                || manifest.entries.len() as u64 != end.entries
                || manifest.bytes()? != self.bytes
            {
                return Err(reject(
                    "report content, identity or canonical encoding mismatch",
                ));
            }
            Ok(manifest)
        })();
        if result.is_err() {
            self.invalid = true;
        } else {
            self.complete = true;
        }
        result
    }
}

#[cfg(test)]
#[path = "candidate_manifest_tests.rs"]
mod tests;

/// Trusted deployment measurement, obtained before dispatching the collector.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorRunnerAttestation {
    pub collector_sha256: String,
    pub interpreter_sha256: String,
    pub uid: [u32; 3],
    pub gid: [u32; 3],
    pub supplementary_groups: Vec<u32>,
    pub capabilities: [u64; 5],
    pub no_new_privileges: bool,
}
impl CollectorRunnerAttestation {
    pub fn validate(&self, collector: &str, interpreter: &str) -> Result<()> {
        if !hash_string(collector)
            || !hash_string(interpreter)
            || self.collector_sha256 != collector
            || self.interpreter_sha256 != interpreter
            || self.uid != [65534; 3]
            || self.gid != [65534; 3]
            || !self.supplementary_groups.is_empty()
            || self.capabilities != [0; 5]
            || !self.no_new_privileges
        {
            return Err(reject(
                "collector deployment hash or effective privilege mismatch",
            ));
        }
        Ok(())
    }
}
