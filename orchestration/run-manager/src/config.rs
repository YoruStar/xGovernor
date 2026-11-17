//! File configuration contains descriptors, never model credentials.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use orchestration_contract::execution::{BackendCapabilities, Isolation, NetworkPolicy};
use orchestration_contract::run::{BackendKind, BackendSelection, CodeSource, StartRequest};
use serde::{Deserialize, Serialize};

use crate::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub runs_dir: PathBuf,
    pub algorithms_dir: PathBuf,
    pub models: BTreeMap<String, ModelDescriptor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDescriptor {
    pub provider: String,
    pub model: String,
    pub api_base: String,
    /// Name resolved by the host adapter, never passed to an algorithm process.
    pub credential_ref: String,
}

impl Configuration {
    /// Explicit path; no legacy environment or config.env fallback.
    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        let parent = std::fs::canonicalize(path)?
            .parent()
            .ok_or("configuration has no parent")?
            .to_path_buf();
        for entry in [&mut config.runs_dir, &mut config.algorithms_dir] {
            if entry.is_relative() {
                *entry = parent.join(&entry);
            }
        }
        Ok(config)
    }

    pub fn algorithm_entry(&self, namespace: &str) -> Result<PathBuf> {
        if namespace.is_empty()
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err("invalid algorithm namespace".into());
        }
        Ok(self.algorithms_dir.join(namespace).join("__main__.py"))
    }
}

/// Actual provider/Agent capabilities supplied by the configured backend.
/// External backends must supply their own declaration; the host does not
/// invent guarantees on their behalf.
#[derive(Debug, Clone)]
pub struct BackendRegistration {
    pub kind: BackendKind,
    pub capabilities: BackendCapabilities,
}

pub fn select_backend(
    request: &StartRequest,
    backends: &[BackendRegistration],
) -> Result<BackendKind> {
    let selected = match request.config.backend {
        BackendSelection::Explicit(kind) => backends.iter().find(|b| b.kind == kind),
        BackendSelection::Auto => [
            BackendKind::Thinkprocess,
            BackendKind::E2b,
            BackendKind::Docker,
            BackendKind::Worktree,
        ]
        .iter()
        .find_map(|kind| backends.iter().find(|b| b.kind == *kind)),
    }
    .ok_or("requested backend is not configured")?;
    let caps = &selected.capabilities;
    let needs = &request.config.requirements;
    let isolation = |value| match value {
        Isolation::None => 0,
        Isolation::Workspace => 1,
        Isolation::Sandbox => 2,
    };
    if !needs.capabilities.is_subset(&caps.capabilities)
        || !caps
            .network_policies
            .contains(&request.config.network_policy)
        || isolation(needs.isolation) > isolation(caps.isolation)
        || (needs.joint_snapshots && !caps.joint_snapshots)
        || (needs.independent_branches && !caps.independent_branches)
    {
        return Err("selected backend cannot satisfy run requirements".into());
    }
    Ok(selected.kind)
}

/// The common StartRequest already contains a required effective policy.
/// Human-facing callers use this resolver before constructing that request;
/// a supplied policy in the common request is the explicit override.
pub fn network_policy(
    source: &CodeSource,
    explicit: Option<NetworkPolicy>,
) -> Result<NetworkPolicy> {
    if let Some(policy) = explicit {
        return Ok(policy);
    }
    match source {
        CodeSource::Task { task, .. } => match task.as_str() {
            "swe_bench" | "swe-bench" | "sweverified" => Ok(NetworkPolicy::Offline),
            "deepswe" | "deep_swe" => Ok(NetworkPolicy::AllowInternet),
            _ => Err("task has no registered network default; specify a policy".into()),
        },
        _ => Err("code source requires an explicit network policy".into()),
    }
}
