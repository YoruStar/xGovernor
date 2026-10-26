//! Startup input evidence is independent of the supplier's operation receipts.
use crate::{candidate_save::failure, profile::CandidateStartupV1, sdk, ManagementConfig};
use serde_json::{json, Value};
use std::sync::Arc;
use xgovernor_core::*;

impl CandidateStartupV1 {
    pub(crate) fn validate_declaration(&self) -> Result<(), SessionDomainError> {
        if self.schema_version != 1
            || self.agent != "xiaoo"
            || self.lsp_enabled
            || self.hooker_default != "None"
            || !self.hooker_enabled.is_empty()
            || !self.hooker_plugins.is_empty()
            || !crate::profile::safe_ref(&self.bridge_policy_ref)
        {
            return Err(failure());
        }
        for (path, digest) in [
            (&self.native_config, &self.native_config_sha256),
            (&self.tt_profile_toml, &self.tt_profile_sha256),
            (&self.agent_executable, &self.agent_sha256),
        ] {
            if !path.is_absolute()
                || digest.len() != 64
                || !digest.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(failure());
            }
        }
        self.validate_executable()
    }
    pub(crate) fn validate_executable(&self) -> Result<(), SessionDomainError> {
        if host_bytes_digest(&std::fs::read(&self.agent_executable).map_err(|_| failure())?)
            != self.agent_sha256
        {
            return Err(failure());
        }
        Ok(())
    }
    pub(crate) fn validate_sources(&self) -> Result<(), SessionDomainError> {
        let native = std::fs::read(&self.native_config).map_err(|_| failure())?;
        let profile = std::fs::read(&self.tt_profile_toml).map_err(|_| failure())?;
        if host_bytes_digest(&native) != self.native_config_sha256
            || host_bytes_digest(&profile) != self.tt_profile_sha256
        {
            return Err(failure());
        }
        let config: toml::Value =
            toml::from_str(std::str::from_utf8(&native).map_err(|_| failure())?)
                .map_err(|_| failure())?;
        let empty = |value: Option<&toml::Value>| {
            value.is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
        };
        if config
            .get("lsp")
            .is_some_and(|v| v.get("enabled").and_then(toml::Value::as_bool) != Some(false))
            || config.get("hooker").is_none_or(|h| {
                h.get("default").and_then(toml::Value::as_str) != Some("None")
                    || !["enabled", "disabled", "plugins"]
                        .iter()
                        .all(|k| empty(h.get(*k)))
            })
            || config
                .get("mcp")
                .is_some_and(|m| m.as_table().is_none() || !empty(m.get("servers")))
            || config.get("memory_automation").is_some_and(|m| {
                m.as_table().is_none()
                    || m.get("enabled").is_some_and(|v| v.as_bool() != Some(false))
            })
        {
            return Err(failure());
        }
        let profile: toml::Value =
            toml::from_str(std::str::from_utf8(&profile).map_err(|_| failure())?)
                .map_err(|_| failure())?;
        validate_profile(&profile)
    }
}

pub(crate) fn validate_profile(profile: &toml::Value) -> Result<(), SessionDomainError> {
    let agent = profile.get("agent").ok_or_else(failure)?;
    let extension = agent.get("extension").ok_or_else(failure)?;
    let loader = extension.get("loader").ok_or_else(failure)?;
    if profile
        .get("schemaVersion")
        .and_then(toml::Value::as_integer)
        != Some(4)
        || agent.get("name").and_then(toml::Value::as_str) != Some("xiaoo")
        || agent.get("executable").and_then(toml::Value::as_str) != Some("xiaoo")
        || agent
            .get("configDirEnv")
            .is_some_and(|v| v.as_str() != Some("XIAOO_CONFIG_DIR"))
        || extension
            .get("schemaVersion")
            .and_then(toml::Value::as_integer)
            != Some(1)
        || extension.get("name").and_then(toml::Value::as_str) != Some("xiaoo")
        || loader.get("kind").and_then(toml::Value::as_str) != Some("process")
        || loader
            .get("command")
            .and_then(toml::Value::as_array)
            .is_none_or(|a| a.len() != 1 || a[0].as_str() != Some("thinkthread-extension-xiaoo"))
        || agent.get("args").is_some_and(|v| {
            v.as_array().is_none_or(|a| {
                a.iter().any(|v| {
                    v.as_str().is_none_or(|arg| {
                        arg.starts_with("-c") && !arg.starts_with("--")
                            || arg == "--config"
                            || arg.starts_with("--config=")
                            || arg == "--mcp-config"
                            || arg.starts_with("--mcp-config=")
                    })
                })
            })
        })
        || ["root", "child"].iter().any(|role| {
            profile
                .get("environment")
                .and_then(|e| e.get(*role))
                .is_some_and(|env| {
                    env.as_table().is_none_or(|e| {
                        ["XIAOO_CONFIG_DIR", "XIAOO_CONFIG", "XIAOO_MCP_CONFIG"]
                            .iter()
                            .any(|k| e.contains_key(*k))
                    })
                })
        })
    {
        return Err(failure());
    }
    Ok(())
}

pub(crate) async fn verify_profile(
    client: &sdk::ThinkThreadClient,
    startup: &CandidateStartupV1,
    name: &str,
    config: &ManagementConfig,
) -> Result<Value, SessionDomainError> {
    let view = client
        .profiles()
        .show(sdk::ProfileTargetRequest { name: name.into() })
        .await
        .map_err(|_| failure())?;
    let effective: toml::Value = toml::from_str(&view.effective_toml).map_err(|_| failure())?;
    validate_profile(&effective)?;
    let text = std::fs::read_to_string(&startup.tt_profile_toml)
        .map_err(|_| failure())?
        .replace("${HOME}", &config.home_directory.to_string_lossy())
        .replace(
            "${PROFILE_DIR}",
            &startup
                .tt_profile_toml
                .parent()
                .ok_or_else(failure)?
                .to_string_lossy(),
        );
    let declared: toml::Value = toml::from_str(&text).map_err(|_| failure())?;
    // Only the fields that can select another Agent, Extension or configuration
    // source participate; unrelated sealed policy can add its own defaults.
    let projection = |p: &toml::Value| {
        json!({"agent":p.get("agent"),
            "root":p.get("environment").and_then(|e| e.get("root")),
            "child":p.get("environment").and_then(|e| e.get("child"))})
    };
    if view.name != name
        || view.schema_version != 4
        || projection(&effective) != projection(&declared)
    {
        return Err(failure());
    }
    Ok(json!({"name":view.name,"revision":view.revision,
        "effective_projection_digest":host_digest(&projection(&effective)),
        "declared_projection_digest":host_digest(&projection(&declared))}))
}

/// Requires a create-time witness; a later Profile lookup cannot qualify an old Root.
pub(crate) async fn verify_root(
    repo: &Arc<dyn SessionRepository>,
    startup: &CandidateStartupV1,
    name: &str,
    binding: &JointBinding,
) -> Result<(), SessionDomainError> {
    let root = repo
        .get_joint_binding(binding.clone())
        .await?
        .ok_or_else(failure)?;
    if root.stage != "active"
        || root.creation.context.operation != "open"
        || root.creation.binding != *binding
        || root.creation.parent_binding.is_some()
        || root.creation.native.len() != 1
    {
        return Err(failure());
    }
    let native = &root.creation.native[0];
    if native.method != "thinkthread.create"
        || native.step != "create"
        || native.params["agent"] != json!({"kind":"profile","name":name})
    {
        return Err(failure());
    }
    // This is an exact read of an already registered creation, not a new admission.
    let a = repo.prepare_joint_operation(root.creation.clone()).await?;
    let creation = repo.get_joint_operation(a.clone()).await?;
    if creation.operation.stage != "published"
        || a.binding != *binding
        || a.generation != root.generation
    {
        return Err(failure());
    }
    let outcome = creation
        .operation
        .native
        .iter()
        .find(|(n, _)| n == native)
        .and_then(|(_, o)| o.as_ref())
        .ok_or_else(failure)?;
    let evidence = &outcome.payload["rootStartup"];
    let object = root
        .objects
        .iter()
        .find(|o| o.kind == "root")
        .ok_or_else(failure)?;
    if outcome.state != NativeOperationState::Completed
        || !outcome.resources.contains(object)
        || evidence["schema_version"] != 1
        || evidence["phase"] != "before_create"
        || evidence["verified"] != true
        || evidence["declaration_digest"]
            != host_digest(&serde_json::to_value(startup).map_err(|_| failure())?)
        || evidence["binding"] != serde_json::to_value(binding).map_err(|_| failure())?
        || evidence["generation"] != root.generation
        || evidence["create_operation_id"] != native.operation_id
        || evidence["create_digest"] != native.digest
        || evidence["profile"]["name"] != name
        || evidence["profile"]["effective_projection_digest"]
            != evidence["profile"]["declared_projection_digest"]
        || evidence["profile"]["effective_projection_digest"]
            .as_str()
            .is_none_or(|s| s.len() != 64)
    {
        return Err(failure());
    }
    Ok(())
}

pub(crate) fn aborted(pending: &JointPendingOperation) -> bool {
    pending
        .native
        .iter()
        .filter_map(|(_, o)| o.as_ref())
        .any(|o| {
            o.observations
                .iter()
                .any(|o| o.result["startupInput"]["publish"] == false)
        })
}

/// Records local evidence without rewriting native domain state or receipts.
pub(crate) async fn check(
    startup: &CandidateStartupV1,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
    phase: &str,
    profile_verified: bool,
) -> Result<bool, SessionDomainError> {
    let files: Vec<Value> = [
        (&startup.native_config, &startup.native_config_sha256),
        (&startup.tt_profile_toml, &startup.tt_profile_sha256),
    ]
    .into_iter()
    .map(|(path, expected)| {
        json!({"path":path,"expected":expected,
            "observed":std::fs::read(path).ok().map(|b|host_bytes_digest(&b))})
    })
    .collect();
    let valid = profile_verified
        && files.iter().all(|f| f["expected"] == f["observed"])
        && startup.validate_sources().is_ok();
    let pending = repo.get_joint_operation(a.clone()).await?.operation;
    let old = pending
        .native
        .iter()
        .find(|(old, _)| old.step == n.step)
        .ok_or_else(failure)?
        .1
        .clone();
    let mut outcome = old.unwrap_or(JointNativeOutcome {
        query_attempts: 0,
        observations: vec![],
        state: NativeOperationState::NotSent,
        resources: vec![],
        payload: Value::Null,
    });
    let mut observation = outcome
        .observations
        .last()
        .cloned()
        .unwrap_or(JointStepObservationV1 {
            observation_id: String::new(),
            origin: String::new(),
            domain_request_id: n
                .journal
                .as_ref()
                .ok_or_else(failure)?
                .domain_request_id
                .clone(),
            domain_state: "input_checked".into(),
            result: json!({}),
            partial: vec![],
            fresh_view: None,
            capture: None,
            blocker: None,
        });
    observation.origin = "startup_input".into();
    observation.result["startupInput"] =
        json!({"schema_version":1,"phase":phase,"files":files,"publish":valid});
    observation.observation_id = host_digest(
        &json!({"previous":observation.observation_id,"input":observation.result["startupInput"]}),
    );
    outcome.query_attempts = 0;
    outcome.observations = vec![observation];
    repo.record_joint_native_result(
        a.clone(),
        n.step.clone(),
        n.operation_id.clone(),
        n.digest.clone(),
        outcome,
    )
    .await?;
    #[cfg(test)]
    {
        let boundary = if valid {
            format!("startup_{phase}")
        } else {
            "startup_rejected".into()
        };
        crate::candidate_save::boundary(&boundary, n).await;
    }
    Ok(valid)
}

pub(crate) async fn settle(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    c: &JointCandidatePrepareV1,
    config: &ManagementConfig,
) -> Result<(), SessionDomainError> {
    let pending = repo.get_joint_operation(a.clone()).await?.operation;
    for (n, outcome) in &pending.native {
        if n.compensation {
            continue;
        }
        if outcome.is_none() {
            crate::candidate_save::not_sent(repo, a, n).await?;
        } else if outcome.as_ref().is_some_and(|o| {
            !matches!(
                o.state,
                NativeOperationState::Completed
                    | NativeOperationState::Failed
                    | NativeOperationState::NotSent
            )
        }) {
            let o = Box::pin(crate::candidate_save::step(
                client, repo, a, n, c, config, None,
            ))
            .await?;
            if !matches!(
                o.state,
                NativeOperationState::Completed
                    | NativeOperationState::Failed
                    | NativeOperationState::NotSent
            ) {
                return Err(failure());
            }
        }
    }
    Ok(())
}
