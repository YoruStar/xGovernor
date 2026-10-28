//! Experimental paired capture with a durable owner and exact-request recovery.
use crate::{sdk, ManagementConfig};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use xgovernor_core::*;

pub(crate) fn failure() -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: "candidate operation requires reconciliation".into(),
    }
}
pub(crate) fn value<T: serde::Serialize>(v: &T) -> Result<Value, SessionDomainError> {
    serde_json::to_value(v).map_err(|_| failure())
}
pub(crate) fn native(
    client: &sdk::ThinkThreadClient,
    seq: u32,
    action: &str,
    method: &str,
    params: Value,
    target: JointNativeObject,
    compensation: bool,
) -> Result<JointNativeIntent, SessionDomainError> {
    let uuid = uuid::Uuid::new_v4().to_string();
    let checkpoint = method.starts_with("checkpoint.") || method == "thinkthread.restore";
    Ok(JointNativeIntent {
        journal: Some(JointStepIdentityV1 {
            schema_version: 1,
            seq,
            logical_action: action.into(),
            attempt_no: 1,
            domain: if checkpoint {
                "checkpoint"
            } else {
                "management"
            }
            .into(),
            domain_request_id: if checkpoint {
                format!("req-{uuid}")
            } else {
                uuid.clone()
            },
            target,
        }),
        step: format!("{seq:04}-{action}"),
        operation_id: uuid,
        digest: sdk::operation_digest(client.context(), method, &params).map_err(|_| failure())?,
        method: method.into(),
        params,
        effect: if method == "thinkthread.fork" || method == "checkpoint.create" {
            NativeEffect::Create
        } else if method.ends_with("remove") {
            NativeEffect::Remove
        } else {
            NativeEffect::Mutate
        },
        compensation,
    })
}
pub(crate) fn validate_view(
    v: &sdk::ThinkThreadView,
    id: &str,
    root: &str,
    fs: &std::path::Path,
    ready: bool,
) -> Result<(), SessionDomainError> {
    if v.thinkthread_id != id
        || v.root_id != root
        || v.fs != fs
        || v.needs_recovery
        || (ready
            && (!v.state.eq_ignore_ascii_case("running")
                || !v
                    .session_state
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("ready"))))
    {
        return Err(failure());
    }
    if id != root
        && (v.parent_id.is_none()
            || v.fs_branch_id.is_none()
            || (ready && v.fs_branch_state.as_deref() != Some("attached")))
    {
        return Err(failure());
    }
    Ok(())
}

pub(crate) async fn save(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    context: JointOperationContext,
    session: SessionRecord,
    repository: Arc<dyn SessionRepository>,
    policy: JointCandidateCountPolicyV1,
    now: u64,
    timeout_ms: u64,
) -> Result<JointCheckpointRecord, SessionDomainError> {
    if context.operation != "checkpoint" || !repository.supports_joint_candidate_transactions() {
        return Err(unsupported_joint("candidate_repository"));
    }
    let source_binding = session
        .execution_backing
        .joint()
        .cloned()
        .ok_or_else(failure)?;
    let source = repository
        .get_joint_binding(source_binding.clone())
        .await?
        .ok_or_else(failure)?;
    let (source_id, root_binding) = if let Some(root) =
        source.objects.iter().find(|o| o.kind == "root")
    {
        (root.id.clone(), source_binding.clone())
    } else {
        let (target, _) = repository
            .host_repository()
            .ok_or_else(failure)?
            .host_target(session.runtime_id.clone())
            .await?;
        if target.live_binding != source_binding || target.binding_generation != source.generation {
            return Err(failure());
        }
        (
            target.native_child_id,
            JointBinding {
                owner_kind: source_binding.owner_kind.clone(),
                binding_id: target.root_binding_id,
                configuration_revision: source_binding.configuration_revision.clone(),
            },
        )
    };
    let root = repository
        .get_joint_binding(root_binding.clone())
        .await?
        .ok_or_else(failure)?;
    let native_root = root
        .objects
        .iter()
        .find(|o| o.kind == "root")
        .ok_or_else(failure)?
        .id
        .clone();
    if root.stage != "active"
        || source.stage != "active"
        || root.creation.root_id != source.creation.root_id
        || context.source_runtime_id.as_deref() != Some(&session.runtime_id)
    {
        return Err(failure());
    }
    Box::pin(crate::candidate_startup::verify_root(
        &repository,
        startup,
        profile_name,
        &root_binding,
    ))
    .await?;
    let client = config.connect().await.map_err(|_| failure())?;
    Box::pin(crate::candidate_startup::verify_profile(
        &client,
        startup,
        profile_name,
        config,
    ))
    .await?;
    let current = client
        .thinkthreads()
        .get(sdk::ThinkThreadTargetRequest {
            thinkthread_id: source_id.clone(),
        })
        .await
        .map_err(|_| failure())?;
    validate_view(&current, &source_id, &native_root, &config.fs_root, true)?;
    let first = native(
        &client,
        0,
        "source_capture",
        "checkpoint.create",
        value(&sdk::CheckpointCreateRequest {
            runtime_thinkthread_id: native_root.clone(),
            thinkthread_id: source_id.clone(),
            label: None,
        })?,
        JointNativeObject {
            kind: if source_id == native_root {
                "root"
            } else {
                "child"
            }
            .into(),
            id: source_id.clone(),
        },
        false,
    )?;
    client.close().await.map_err(|_| failure())?;
    let binding = JointBinding {
        owner_kind: source_binding.owner_kind.clone(),
        binding_id: format!("candidate-{}", uuid::Uuid::new_v4()),
        configuration_revision: source_binding.configuration_revision.clone(),
    };
    let source_runtime_id = session.runtime_id.clone();
    let request = JointPrepareRequest {
        candidate_load: None,
        load_host_policy: None,
        candidate: Some(JointCandidatePrepareV1 {
            schema_version: 1,
            source_snapshot: session,
            source_generation: source.generation,
            source_native_id: source_id,
            native_root_id: native_root,
            root_binding,
            root_generation: root.generation,
            runtime_scope: crate::host::candidate_runtime_scope(config)?,
            policy,
        }),
        context,
        binding,
        root_id: source.creation.root_id,
        source_id: source_runtime_id,
        exclusive_root: false,
        parent_binding: Some(source_binding),
        reservations: vec![JointResourceReservation {
            kind: "checkpoint".into(),
            units: 1,
            limit: 0,
        }],
        native: vec![first],
        publication_input: None,
        turn: None,
    };
    let admission = repository.prepare_joint_operation(request).await?;
    let pending = repository.get_joint_operation(admission).await?.operation;
    Box::pin(run(
        config,
        startup,
        profile_name,
        pending,
        repository,
        now,
        timeout_ms,
    ))
    .await
}

pub(crate) async fn reconcile(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    pending: JointPendingOperation,
    repository: Arc<dyn SessionRepository>,
    now: u64,
    timeout_ms: u64,
) -> Result<(), SessionDomainError> {
    let admission = pending.admission.clone();
    match Box::pin(run(
        config,
        startup,
        profile_name,
        pending,
        repository.clone(),
        now,
        timeout_ms,
    ))
    .await
    {
        Ok(_) => Ok(()),
        Err(_)
            if repository
                .get_joint_operation(admission)
                .await?
                .operation
                .stage
                == "compensated" =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

async fn run(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    pending: JointPendingOperation,
    repository: Arc<dyn SessionRepository>,
    now: u64,
    timeout_ms: u64,
) -> Result<JointCheckpointRecord, SessionDomainError> {
    let a = pending.admission;
    let original = repository.get_joint_operation(a.clone()).await?;
    for (native, _) in &original.operation.native {
        native.validate_candidate_identity()?;
    }

    if let Some(JointPublication::Checkpoint { record }) = original.publication {
        return Ok(record);
    }
    let c = original
        .operation
        .request
        .candidate
        .as_ref()
        .ok_or_else(failure)?
        .clone();
    if c.runtime_scope != crate::host::candidate_runtime_scope(config)? {
        return Err(failure());
    }
    let client = match config.connect().await {
        Ok(client) => client,
        Err(_) => {
            retain_unconfirmed(&repository, &a).await;
            return Err(failure());
        }
    };
    let run = async {
        if original.operation.stage == "compensating" {
            Box::pin(compensate(&client, &a, &repository, config)).await?;
            return Err(failure());
        }
        if crate::candidate_startup::aborted(&original.operation)
            || startup.validate_sources().is_err()
            || Box::pin(crate::candidate_startup::verify_root(
                &repository,
                startup,
                profile_name,
                &c.root_binding,
            ))
            .await
            .is_err()
            || Box::pin(crate::candidate_startup::verify_profile(
                &client,
                startup,
                profile_name,
                config,
            ))
            .await
            .is_err()
        {
            let n = &original.operation.native.last().ok_or_else(failure)?.0;
            if !crate::candidate_startup::aborted(&original.operation) {
                Box::pin(crate::candidate_startup::check(
                    startup,
                    &repository,
                    &a,
                    n,
                    "recovery",
                    false,
                ))
                .await?;
            }
            Box::pin(crate::candidate_startup::settle(
                &client,
                &repository,
                &a,
                &c,
                config,
            ))
            .await?;
            repository.begin_joint_compensation(a.clone()).await?;
            Box::pin(compensate(&client, &a, &repository, config)).await?;
            return Err(failure());
        }
        for seq in 0..5 {
            let k = repository
                .get_joint_binding(a.binding.clone())
                .await?
                .and_then(|b| b.candidate)
                .ok_or_else(failure)?;
            let current = repository.get_joint_operation(a.clone()).await?;
            let saved = current
                .operation
                .native
                .iter()
                .find(|(n, _)| n.journal.as_ref().is_some_and(|j| j.seq == seq))
                .cloned();
            let n = if let Some((n, _)) = saved {
                n
            } else {
                let backing = if seq == 1 {
                    c.source_native_id.clone()
                } else {
                    k.backing_id.clone().ok_or_else(failure)?
                };
                let (action, method, params) = match seq {
                    1 => (
                        "fork",
                        "thinkthread.fork",
                        value(&sdk::ThinkThreadForkRequest {
                            source_thinkthread_id: c.source_native_id.clone(),
                            parent_thinkthread_id: Some(c.native_root_id.clone()),
                            fs: sdk::ThinkThreadForkFs::Private,
                        })?,
                    ),
                    2 => (
                        "start",
                        "thinkthread.start",
                        value(&sdk::ThinkThreadTargetRequest {
                            thinkthread_id: backing.clone(),
                        })?,
                    ),
                    3 => (
                        "backing_capture",
                        "checkpoint.create",
                        value(&sdk::CheckpointCreateRequest {
                            runtime_thinkthread_id: c.native_root_id.clone(),
                            thinkthread_id: backing.clone(),
                            label: None,
                        })?,
                    ),
                    4 => (
                        "stop",
                        "thinkthread.stop",
                        value(&sdk::ThinkThreadStopRequest {
                            thinkthread_ids: vec![backing.clone()],
                            force: false,
                        })?,
                    ),
                    _ => return Err(failure()),
                };
                let target = JointNativeObject {
                    kind: "child".into(),
                    id: if seq == 1 {
                        c.source_native_id.clone()
                    } else {
                        backing
                    },
                };
                let n = native(&client, seq, action, method, params, target, false)?;
                #[cfg(all(test, unix))]
                {
                    crate::profile_tests::candidate_save::append_interleaving::boundary(
                        config,
                        &a,
                        &n,
                        "before_append",
                        None,
                    )
                    .await;
                    let appended = repository
                        .append_joint_native_step(a.clone(), n.clone())
                        .await;
                    crate::profile_tests::candidate_save::append_interleaving::boundary(
                        config,
                        &a,
                        &n,
                        "after_append",
                        appended.as_ref().err().map(ToString::to_string),
                    )
                    .await;
                    appended?;
                }
                #[cfg(not(all(test, unix)))]
                repository
                    .append_joint_native_step(a.clone(), n.clone())
                    .await?;
                n
            };
            if seq == 0 && current.operation.native[0].1.is_none() {
                let fresh = client
                    .thinkthreads()
                    .get(sdk::ThinkThreadTargetRequest {
                        thinkthread_id: c.source_native_id.clone(),
                    })
                    .await
                    .map_err(|_| failure())?;
                if validate_view(
                    &fresh,
                    &c.source_native_id,
                    &c.native_root_id,
                    &config.fs_root,
                    true,
                )
                .is_err()
                {
                    not_sent(&repository, &a, &n).await?;
                    repository.begin_joint_compensation(a.clone()).await?;
                    repository.finish_joint_compensation(a.clone()).await?;
                    return Err(failure());
                }
                repository
                    .prepare_joint_checkpoint_boundary(
                        c.source_snapshot
                            .execution_backing
                            .joint()
                            .cloned()
                            .ok_or_else(failure)?,
                        n.clone(),
                    )
                    .await?;
            }
            let outcome = Box::pin(step(
                &client,
                &repository,
                &a,
                &n,
                &c,
                config,
                Some((startup, profile_name)),
            ))
            .await?;
            #[cfg(test)]
            boundary("recorded", &n).await;
            if matches!(
                outcome.state,
                NativeOperationState::Failed | NativeOperationState::NotSent
            ) {
                repository.begin_joint_compensation(a.clone()).await?;
                Box::pin(compensate(&client, &a, &repository, config)).await?;
                return Err(failure());
            }
            if outcome.state != NativeOperationState::Completed {
                return Err(failure());
            }
            if n.method == "thinkthread.start" {
                let verified = Box::pin(crate::candidate_startup::verify_profile(
                    &client,
                    startup,
                    profile_name,
                    config,
                ))
                .await
                .is_ok();
                if !Box::pin(crate::candidate_startup::check(
                    startup,
                    &repository,
                    &a,
                    &n,
                    "after_ready",
                    verified,
                ))
                .await?
                {
                    repository.begin_joint_compensation(a.clone()).await?;
                    Box::pin(compensate(&client, &a, &repository, config)).await?;
                    return Err(failure());
                }
            }
            if seq == 3 {
                let k = repository
                    .get_joint_binding(a.binding.clone())
                    .await?
                    .and_then(|b| b.candidate)
                    .ok_or_else(failure)?;
                if k.source_capture
                    .as_ref()
                    .zip(k.backing_capture.as_ref())
                    .is_none_or(|(s, b)| s.session_format != b.session_format)
                {
                    repository.begin_joint_compensation(a.clone()).await?;
                    Box::pin(compensate(&client, &a, &repository, config)).await?;
                    return Err(failure());
                }
            }
        }
        let last = repository
            .get_joint_operation(a.clone())
            .await?
            .operation
            .native
            .last()
            .ok_or_else(failure)?
            .0
            .clone();
        let verified = Box::pin(crate::candidate_startup::verify_profile(
            &client,
            startup,
            profile_name,
            config,
        ))
        .await
        .is_ok();
        if !Box::pin(crate::candidate_startup::check(
            startup,
            &repository,
            &a,
            &last,
            "publication",
            verified,
        ))
        .await?
        {
            repository.begin_joint_compensation(a.clone()).await?;
            Box::pin(compensate(&client, &a, &repository, config)).await?;
            return Err(failure());
        }
        let source = &c.source_snapshot;
        let published = repository
            .publish_joint_checkpoint(
                a.clone(),
                JointCheckpointRecord {
                    checkpoint_id: pending
                        .request
                        .context
                        .checkpoint_id
                        .clone()
                        .ok_or_else(failure)?,
                    source_runtime_id: source.runtime_id.clone(),
                    runtime_kind: source.runtime.runtime_kind.clone(),
                    binding: a.binding.clone(),
                    workspace: source.workspace.clone(),
                    isolation: source.isolation.clone(),
                    capabilities: source.capabilities.clone(),
                    tenant_id: source.tenant_id.clone(),
                    owner_ref: pending.request.context.owner_ref.clone(),
                    created_by: Some(pending.request.context.principal.clone()),
                    created_at_ms: now,
                },
            )
            .await?;
        #[cfg(test)]
        publication_boundary().await;
        Ok(published)
    };
    let result = tokio::time::timeout(Duration::from_millis(timeout_ms), run)
        .await
        .unwrap_or_else(|_| Err(failure()));
    if matches!(&result, Err(SessionDomainError::Unavailable { .. })) {
        retain_unconfirmed(&repository, &a).await;
    }
    let _ = client.close().await;
    result
}

pub(crate) async fn retain_unconfirmed(
    repo: &Arc<dyn SessionRepository>,
    admission: &JointAdmission,
) {
    let Ok(current) = repo.get_joint_operation(admission.clone()).await else {
        return;
    };
    if matches!(
        current.operation.stage.as_str(),
        "published" | "compensated" | "released" | "settled"
    ) {
        return;
    }
    let Ok(Some(binding)) = repo.get_joint_binding(admission.binding.clone()).await else {
        return;
    };
    if binding
        .candidate
        .as_ref()
        .is_some_and(|k| k.blocker.is_some())
    {
        return;
    }
    if current.operation.request.candidate_load.is_some()
        && current.operation.native.last().is_some_and(|(_, outcome)| {
            outcome.as_ref().is_none_or(|o| {
                matches!(
                    o.state,
                    NativeOperationState::Completed
                        | NativeOperationState::Failed
                        | NativeOperationState::NotSent
                )
            })
        })
    {
        return;
    }
    if let Some((native, _)) = current.operation.native.last() {
        let _ = observe(
            repo,
            admission,
            native,
            "owner",
            "unknown",
            Value::Null,
            None,
            None,
            Some("unconfirmed_request".into()),
        )
        .await;
    }
}

pub(crate) async fn not_sent(
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<(), SessionDomainError> {
    repo.record_joint_native_result(
        a.clone(),
        n.step.clone(),
        n.operation_id.clone(),
        n.digest.clone(),
        JointNativeOutcome {
            query_attempts: 0,
            observations: vec![],
            state: NativeOperationState::NotSent,
            resources: vec![],
            payload: json!({"delivery":"not_sent"}),
        },
    )
    .await
}

pub(crate) async fn step(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
    c: &JointCandidatePrepareV1,
    config: &ManagementConfig,
    startup: Option<(&crate::profile::CandidateStartupV1, &str)>,
) -> Result<JointNativeOutcome, SessionDomainError> {
    n.validate_candidate_identity()?;
    #[cfg(test)]
    boundary("persisted", n).await;
    if sdk::operation_digest(client.context(), &n.method, &n.params).map_err(|_| failure())?
        != n.digest
    {
        return Err(failure());
    }
    let operation = repo.get_joint_operation(a.clone()).await?;
    let (_, old) = operation
        .operation
        .native
        .iter()
        .find(|(old, _)| old.step == n.step)
        .ok_or_else(failure)?;
    if let Some(old) = old {
        if old.state == NativeOperationState::Completed && n.method == "thinkthread.start" {
            let evidence = old
                .observations
                .iter()
                .rev()
                .find(|o| o.domain_state == "succeeded");
            let verified = evidence.is_some_and(|o| {
                o.result["thinkthreadId"] == n.journal.as_ref().unwrap().target.id
                    && o.fresh_view
                        .as_ref()
                        .and_then(|v| {
                            serde_json::from_value::<sdk::ThinkThreadView>(v.clone()).ok()
                        })
                        .is_some_and(|v| {
                            validate_view(
                                &v,
                                &n.journal.as_ref().unwrap().target.id,
                                &c.native_root_id,
                                &config.fs_root,
                                true,
                            )
                            .is_ok()
                        })
            });
            if !verified {
                observe(
                    repo,
                    a,
                    n,
                    "recovery",
                    "succeeded",
                    evidence.map(|o| o.result.clone()).unwrap_or(Value::Null),
                    evidence.and_then(|o| o.fresh_view.clone()),
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
        }
        if matches!(
            old.state,
            NativeOperationState::Completed
                | NativeOperationState::Failed
                | NativeOperationState::NotSent
        ) {
            if old.state == NativeOperationState::Completed
                && n.journal
                    .as_ref()
                    .is_some_and(|j| j.logical_action == "source_capture")
            {
                let capture = old
                    .observations
                    .iter()
                    .rev()
                    .find_map(|o| o.capture.as_ref())
                    .ok_or_else(failure)?;
                let ticket = repo
                    .prepare_joint_checkpoint_boundary(
                        c.source_snapshot
                            .execution_backing
                            .joint()
                            .cloned()
                            .ok_or_else(failure)?,
                        n.clone(),
                    )
                    .await?;
                repo.confirm_joint_checkpoint_boundary(ticket, capture.checkpoint_id.clone())
                    .await?;
            }
            return Ok(old.clone());
        }
    }
    if repo
        .claim_joint_native_send(a.clone(), n.step.clone())
        .await?
        .is_some()
    {
        #[cfg(test)]
        boundary("claimed", n).await;
        if let Some((startup, name)) =
            startup.filter(|_| !n.compensation && n.method == "thinkthread.start")
        {
            let verified = Box::pin(crate::candidate_startup::verify_profile(
                client, startup, name, config,
            ))
            .await
            .is_ok();
            if !Box::pin(crate::candidate_startup::check(
                startup,
                repo,
                a,
                n,
                "before_start",
                verified,
            ))
            .await?
            {
                not_sent(repo, a, n).await?;
                return current_outcome(repo, a, n).await;
            }
        }
        let response = dispatch(client, n).await;
        #[cfg(test)]
        boundary("response", n).await;
        match response {
            Ok((handle, result)) => {
                handle_matches(n, &handle)?;
                let state =
                    if n.method.starts_with("checkpoint.") || n.method == "thinkthread.restore" {
                        result["state"].as_str().ok_or_else(failure)?.to_owned()
                    } else {
                        "accepted".into()
                    };
                observe(repo, a, n, "response", &state, result, None, None, None).await?;
            }
            Err(error) => {
                let rejected = match &error {
                    sdk::ManagementError::Rejected(body) => Some(body),
                    _ => None,
                };
                let state = if error.delivery() == Some(sdk::Delivery::NotSent)
                    && rejected.is_none_or(|e| {
                        ![
                            "NeedsRecovery",
                            "OperationInProgress",
                            "ChildDerivationFailed",
                            "FsDerivationFailed",
                            "ChildDerivationCleanupRequired",
                        ]
                        .contains(&e.code.as_str())
                            && e.details.is_none()
                    }) {
                    "not_sent"
                } else {
                    "unknown"
                };
                observe(
                    repo,
                    a,
                    n,
                    "response",
                    state,
                    json!({"error":rejected}),
                    None,
                    None,
                    None,
                )
                .await?;
                if state == "not_sent" {
                    return current_outcome(repo, a, n).await;
                }
            }
        }
    }
    let used = current_outcome(repo, a, n).await?.query_attempts;
    if used >= c.policy.max_observations {
        return Err(failure());
    }
    for _ in used..c.policy.max_observations.saturating_sub(1) {
        let queried = query(client, n, c).await;
        let (state, result, error) = match queried {
            Ok(v) => v,
            Err(_) => {
                observe(
                    repo,
                    a,
                    n,
                    "query",
                    "unknown",
                    Value::Null,
                    None,
                    None,
                    Some("unconfirmed_request".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
        };
        if ["accepted", "running", "needs_recovery"].contains(&state.as_str()) {
            observe(
                repo,
                a,
                n,
                "query",
                &state,
                result,
                None,
                None,
                Some("unconfirmed_request".into()),
            )
            .await?;
            if state == "needs_recovery" {
                return current_outcome(repo, a, n).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        if state == "failed" {
            let mut evidence = if result.is_object() {
                result.clone()
            } else {
                json!({"result":result})
            };
            evidence["error"] = error.clone().unwrap_or(Value::Null);
            observe(
                repo,
                a,
                n,
                "query",
                &state,
                evidence.clone(),
                None,
                None,
                Some("verification_pending".into()),
            )
            .await?;
            if n.method == "thinkthread.fork" {
                return derivation_failure(client, repo, a, n, c, error).await;
            }
            observe(
                repo,
                a,
                n,
                "verification",
                &state,
                evidence,
                None,
                None,
                None,
            )
            .await?;
            return current_outcome(repo, a, n).await;
        }
        // Persist the domain result and its located effects before asking for
        // current metadata; a lost fresh view must not erase known effects.
        observe(
            repo,
            a,
            n,
            "query",
            &state,
            result.clone(),
            None,
            None,
            Some("verification_pending".into()),
        )
        .await?;
        let j = n.journal.as_ref().ok_or_else(failure)?;
        let mut capture = None;
        let mut fresh = None;
        if n.method == "thinkthread.restore" {
            let v = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: j.target.id.clone(),
                })
                .await
                .map_err(|_| failure())?;
            validate_view(&v, &j.target.id, &c.native_root_id, &config.fs_root, false)?;
            if result["kind"] != "restored"
                || result["checkpointId"] != n.params["checkpointId"]
                || result["thinkthreadId"] != j.target.id
                || result["contentRevision"] != value(&v.content_revision)?
                || result["resolvedIfContentRevision"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_none_or(|old| v.content_revision.0 <= old)
                || v.restored_from_checkpoint_id.as_deref() != n.params["checkpointId"].as_str()
                || v.last_restore_request_id.as_deref() != Some(&j.domain_request_id)
                || !v.state.eq_ignore_ascii_case("stopped")
            {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    Some(value(&v)?),
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            fresh = Some(value(&v)?);
        } else if n.method == "checkpoint.create" {
            if result["kind"] != "created"
                || result["checkpointId"].as_str().is_none_or(str::is_empty)
            {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    None,
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            let id = result["checkpointId"].as_str().ok_or_else(failure)?;
            let record = client
                .checkpoints()
                .get(sdk::CheckpointTargetRequest {
                    runtime_thinkthread_id: c.native_root_id.clone(),
                    checkpoint_id: id.into(),
                })
                .await
                .map_err(|_| failure())?;
            let v = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: j.target.id.clone(),
                })
                .await
                .map_err(|_| failure())?;
            validate_view(&v, &j.target.id, &c.native_root_id, &config.fs_root, true)?;
            if record.id != id
                || record.created_by_request_id != j.domain_request_id
                || record.source_thinkthread_id != j.target.id
                || !record.source_present
                || record.state != sdk::CheckpointState::Available
                || record.source_content_revision != v.content_revision
                || record.fs_snapshot_id.is_empty()
                || record.session_artifact_digest.is_empty()
                || record.session_format.id.is_empty()
                || record.source_fs_kind
                    != if v.fs_branch_id.is_some() {
                        sdk::CheckpointFsKind::Private
                    } else {
                        sdk::CheckpointFsKind::Direct
                    }
            {
                let mut rejected = result.clone();
                rejected["verificationRejected"] = Value::Bool(true);
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    rejected,
                    Some(value(&v)?),
                    None,
                    None,
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            capture = Some(JointCaptureEvidenceV1 {
                request_id: j.domain_request_id.clone(),
                checkpoint_id: id.into(),
                source_id: j.target.id.clone(),
                source_state: "Running".into(),
                content_revision: v.content_revision.0.to_string(),
                fs_kind: if v.fs_branch_id.is_some() {
                    "private"
                } else {
                    "direct"
                }
                .into(),
                fs: v.fs.to_string_lossy().into(),
                branch_id: v.fs_branch_id.clone(),
                snapshot_id: record.fs_snapshot_id.clone(),
                session_format: value(&record.session_format)?,
                session_artifact_digest: record.session_artifact_digest.clone(),
                record: value(&record)?,
            });
            fresh = Some(value(&v)?);
        } else if n.method == "thinkthread.fork" {
            if [
                "thinkthreadId",
                "sourceThinkthreadId",
                "parentThinkthreadId",
                "fsBranchId",
            ]
            .iter()
            .any(|field| result[*field].as_str().is_none_or(str::is_empty))
            {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    None,
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            let id = result["thinkthreadId"].as_str().ok_or_else(failure)?;
            if id == c.source_native_id || id == c.native_root_id {
                return Err(failure());
            }
            let v = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: id.into(),
                })
                .await
                .map_err(|_| failure())?;
            validate_view(&v, id, &c.native_root_id, &config.fs_root, false)?;
            if !v.state.eq_ignore_ascii_case("ready")
                || v.parent_id.as_deref() != Some(&c.native_root_id)
                || v.fs_branch_id.as_deref() != result["fsBranchId"].as_str()
                || result["sourceThinkthreadId"] != c.source_native_id
                || result["parentThinkthreadId"] != c.native_root_id
                || value(&v)?["derivation"]["sourceThinkthreadId"] != c.source_native_id
            {
                let mut rejected = result;
                rejected["verificationRejected"] = Value::Bool(true);
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    rejected,
                    Some(value(&v)?),
                    None,
                    None,
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            fresh = Some(value(&v)?);
        } else if n.method == "thinkthread.start" || n.method == "thinkthread.stop" {
            let v = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: j.target.id.clone(),
                })
                .await
                .map_err(|_| failure())?;
            validate_view(
                &v,
                &j.target.id,
                &c.native_root_id,
                &config.fs_root,
                n.method == "thinkthread.start",
            )?;
            if n.method == "thinkthread.start" && result["thinkthreadId"] != j.target.id {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    Some(value(&v)?),
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            if n.method == "thinkthread.stop"
                && (!v.state.eq_ignore_ascii_case("stopped")
                    || !result["targets"].as_array().is_some_and(|ts| {
                        ts.len() == 1
                            && ts.iter().any(|t| {
                                t["thinkthreadId"] == j.target.id
                                    && (t["status"] == "stopped"
                                        || t["status"] == "already_stopped")
                            })
                    }))
            {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    Some(value(&v)?),
                    None,
                    Some("unconfirmed_request".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
            fresh = Some(value(&v)?);
        }
        if n.effect == NativeEffect::Remove {
            let matches = if n.method == "checkpoint.remove" {
                result["kind"] == "removed" && result["checkpointId"] == j.target.id
            } else {
                result["targets"].as_array().is_some_and(|targets| {
                    targets
                        .iter()
                        .any(|t| t["thinkthreadId"] == j.target.id && t["status"] == "removed")
                })
            };
            if !matches {
                observe(
                    repo,
                    a,
                    n,
                    "verification",
                    "succeeded",
                    result,
                    None,
                    None,
                    Some("main_effect_identity_mismatch".into()),
                )
                .await?;
                return current_outcome(repo, a, n).await;
            }
        }
        let result_out = result.clone();
        observe(
            repo,
            a,
            n,
            "verification",
            "succeeded",
            result,
            fresh,
            capture,
            None,
        )
        .await?;
        if j.logical_action == "source_capture" {
            #[cfg(test)]
            boundary("capture_recorded", n).await;
            let ticket = repo
                .prepare_joint_checkpoint_boundary(
                    c.source_snapshot
                        .execution_backing
                        .joint()
                        .cloned()
                        .ok_or_else(failure)?,
                    n.clone(),
                )
                .await?;
            repo.confirm_joint_checkpoint_boundary(
                ticket,
                result_out["checkpointId"]
                    .as_str()
                    .ok_or_else(failure)?
                    .into(),
            )
            .await?;
        }
        return current_outcome(repo, a, n).await;
    }
    observe(
        repo,
        a,
        n,
        "query",
        "unknown",
        Value::Null,
        None,
        None,
        Some("observation_budget_exhausted".into()),
    )
    .await?;
    current_outcome(repo, a, n).await
}
pub(crate) async fn current_outcome(
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<JointNativeOutcome, SessionDomainError> {
    repo.get_joint_operation(a.clone())
        .await?
        .operation
        .native
        .into_iter()
        .find(|(old, _)| old.step == n.step)
        .and_then(|(_, o)| o)
        .ok_or_else(failure)
}
fn handle_matches(
    n: &JointNativeIntent,
    h: &sdk::OperationHandle,
) -> Result<(), SessionDomainError> {
    if h.scope != sdk::OperationScope::ThinkThread
        || h.operation_id != n.operation_id
        || h.operation_digest != n.digest
    {
        Err(failure())
    } else {
        Ok(())
    }
}
async fn dispatch(
    client: &sdk::ThinkThreadClient,
    n: &JointNativeIntent,
) -> Result<(sdk::OperationHandle, Value), sdk::ManagementError> {
    let decode = |v: Value| {
        serde_json::from_value(v).map_err(|_| {
            sdk::ManagementError::Configuration("persisted candidate parameters invalid".into())
        })
    };
    match n.method.as_str() {
        "checkpoint.create" => client
            .checkpoints()
            .create_with_operation(
                n.operation_id.clone(),
                serde_json::from_value(n.params.clone())
                    .map_err(|_| sdk::ManagementError::Configuration("invalid capture".into()))?,
            )
            .await
            .map(|r| (r.operation, serde_json::to_value(r.request).unwrap())),
        "thinkthread.restore" => {
            let mut params = n.params.clone();
            if params["ifContentRevision"] != json!({"kind":"current"}) {
                return Err(sdk::ManagementError::Configuration(
                    "invalid restore selector".into(),
                ));
            }
            params
                .as_object_mut()
                .ok_or_else(|| sdk::ManagementError::Configuration("invalid restore".into()))?
                .remove("ifContentRevision");
            client
                .thinkthreads()
                .restore_current_with_operation(
                    n.operation_id.clone(),
                    serde_json::from_value(params).map_err(|_| {
                        sdk::ManagementError::Configuration("invalid restore".into())
                    })?,
                )
                .await
                .map(|r| (r.operation, serde_json::to_value(r.request).unwrap()))
        }
        "checkpoint.remove" => client
            .checkpoints()
            .remove_with_operation(
                n.operation_id.clone(),
                serde_json::from_value(n.params.clone())
                    .map_err(|_| sdk::ManagementError::Configuration("invalid removal".into()))?,
            )
            .await
            .map(|r| (r.operation, serde_json::to_value(r.request).unwrap())),
        "thinkthread.fork" => client
            .thinkthreads()
            .fork_with_operation(
                n.operation_id.clone(),
                serde_json::from_value(n.params.clone())
                    .map_err(|_| sdk::ManagementError::Configuration("invalid fork".into()))?,
            )
            .await
            .map(|r| {
                let v = serde_json::to_value(&r).unwrap();
                (r.operation, v)
            }),
        "thinkthread.start" => client
            .thinkthreads()
            .start_with_operation(n.operation_id.clone(), decode(n.params.clone())?)
            .await
            .map(|r| {
                (
                    r.operation,
                    json!({"thinkthreadId":r.thinkthread_id,"changed":r.changed}),
                )
            }),
        "thinkthread.stop" => client
            .thinkthreads()
            .stop_with_operation(
                n.operation_id.clone(),
                serde_json::from_value(n.params.clone())
                    .map_err(|_| sdk::ManagementError::Configuration("invalid stop".into()))?,
            )
            .await
            .map(|r| (r.operation, json!({"targets":r.targets}))),
        "thinkthread.remove" => client
            .thinkthreads()
            .remove_with_operation(
                n.operation_id.clone(),
                serde_json::from_value(n.params.clone())
                    .map_err(|_| sdk::ManagementError::Configuration("invalid removal".into()))?,
            )
            .await
            .map(|r| (r.operation, json!({"targets":r.targets}))),
        _ => Err(sdk::ManagementError::Configuration(
            "unsupported candidate method".into(),
        )),
    }
}
async fn query(
    client: &sdk::ThinkThreadClient,
    n: &JointNativeIntent,
    c: &JointCandidatePrepareV1,
) -> Result<(String, Value, Option<Value>), SessionDomainError> {
    if n.method.starts_with("checkpoint.") || n.method == "thinkthread.restore" {
        let request = client
            .checkpoints()
            .get_request(sdk::CheckpointRequestGetRequest {
                runtime_thinkthread_id: c.native_root_id.clone(),
                request_id: n
                    .journal
                    .as_ref()
                    .ok_or_else(failure)?
                    .domain_request_id
                    .clone(),
            })
            .await
            .map_err(|_| failure())?
            .request;
        if request.request_id != n.journal.as_ref().unwrap().domain_request_id
            || request.kind
                != if n.method == "checkpoint.create" {
                    sdk::CheckpointRequestKind::Create
                } else if n.method == "thinkthread.restore" {
                    sdk::CheckpointRequestKind::Restore
                } else {
                    sdk::CheckpointRequestKind::Remove
                }
        {
            return Err(failure());
        }
        let state = value(&request.state)?
            .as_str()
            .ok_or_else(failure)?
            .to_owned();
        let mut result = value(&request.result)?;
        if n.method == "thinkthread.restore" && result.is_object() {
            result["resolvedIfContentRevision"] = value(&request.resolved_if_content_revision)?;
        }
        Ok((
            state,
            result,
            request.error.as_ref().map(value).transpose()?,
        ))
    } else {
        let r = client
            .get_operation(sdk::OperationGetRequest {
                scope: sdk::OperationScope::ThinkThread,
                operation_id: n.operation_id.clone(),
            })
            .await
            .map_err(|_| failure())?;
        handle_matches(n, &r.operation)?;
        if r.method != n.method {
            return Err(failure());
        }
        Ok((
            value(&r.state)?.as_str().ok_or_else(failure)?.into(),
            r.result.unwrap_or(Value::Null),
            r.error.as_ref().map(value).transpose()?,
        ))
    }
}
pub(crate) async fn observe(
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
    origin: &str,
    state: &str,
    result: Value,
    fresh: Option<Value>,
    capture: Option<JointCaptureEvidenceV1>,
    blocker: Option<String>,
) -> Result<(), SessionDomainError> {
    let j = n.journal.as_ref().ok_or_else(failure)?;
    let mut resources = vec![];
    if n.effect == NativeEffect::Create {
        if let Some(id) = result["checkpointId"]
            .as_str()
            .or_else(|| result["result"]["checkpointId"].as_str())
        {
            resources.push(JointNativeObject {
                kind: "checkpoint".into(),
                id: id.into(),
            });
        }
        if let Some(id) = result["thinkthreadId"].as_str() {
            resources.push(JointNativeObject {
                kind: "child".into(),
                id: id.into(),
            });
        }
        if let Some(id) = result["fsBranchId"].as_str() {
            resources.push(JointNativeObject {
                kind: "branch".into(),
                id: id.into(),
            });
        }
    }
    let identity = host_digest(
        &json!({"origin":origin,"state":state,"result":result,"fresh":fresh,"capture":capture}),
    );
    let settled = origin == "verification"
        && state == "succeeded"
        && blocker.is_none()
        && (n.effect == NativeEffect::Remove || fresh.is_some())
        && (n.method != "checkpoint.create" || capture.is_some());
    let rejected = result.get("verificationRejected").and_then(Value::as_bool) == Some(true);
    let failed_pending = state == "failed" && blocker.is_some();
    let observation = JointStepObservationV1 {
        observation_id: identity,
        origin: origin.into(),
        domain_request_id: j.domain_request_id.clone(),
        domain_state: state.into(),
        result: result.clone(),
        partial: resources.clone(),
        fresh_view: fresh,
        capture,
        blocker,
    };
    repo.record_joint_native_result(
        a.clone(),
        n.step.clone(),
        n.operation_id.clone(),
        n.digest.clone(),
        JointNativeOutcome {
            query_attempts: 0,
            observations: vec![observation],
            state: match state {
                "succeeded" => {
                    if rejected {
                        NativeOperationState::Failed
                    } else if settled {
                        NativeOperationState::Completed
                    } else {
                        NativeOperationState::Accepted
                    }
                }
                "failed" if failed_pending => NativeOperationState::NeedsRecovery,
                "failed" => NativeOperationState::Failed,
                "not_sent" => NativeOperationState::NotSent,
                "accepted" | "running" => NativeOperationState::Accepted,
                "needs_recovery" => NativeOperationState::NeedsRecovery,
                _ => NativeOperationState::Unknown,
            },
            resources,
            payload: json!({"result":result}),
        },
    )
    .await
}
async fn compensate(
    client: &sdk::ThinkThreadClient,
    a: &JointAdmission,
    repo: &Arc<dyn SessionRepository>,
    config: &ManagementConfig,
) -> Result<(), SessionDomainError> {
    let pending = repo.get_joint_operation(a.clone()).await?.operation;
    let c = pending.request.candidate.as_ref().ok_or_else(failure)?;
    // Settle original removals before fresh get: an accepted remove can have
    // deleted the object even when its response never reached this process.
    for (n, outcome) in &pending.native {
        if n.compensation
            && !outcome
                .as_ref()
                .is_some_and(|o| o.state == NativeOperationState::Completed)
        {
            let result = Box::pin(step(client, repo, a, n, c, config, None)).await?;
            #[cfg(test)]
            boundary("recorded", n).await;
            if result.state != NativeOperationState::Completed {
                return Err(failure());
            }
        }
    }
    let binding = repo
        .get_joint_binding(a.binding.clone())
        .await?
        .ok_or_else(failure)?;
    let mut objects = binding.objects;
    objects.sort_by_key(|o| if o.kind == "checkpoint" { 0 } else { 1 });
    for object in objects
        .into_iter()
        .filter(|o| o.kind == "checkpoint" || o.kind == "child")
    {
        if object.kind == "child" {
            let v = client
                .thinkthreads()
                .get(sdk::ThinkThreadTargetRequest {
                    thinkthread_id: object.id.clone(),
                })
                .await
                .map_err(|_| failure())?;
            if !v.state.eq_ignore_ascii_case("stopped") {
                let all = repo.get_joint_operation(a.clone()).await?.operation;
                let n = if let Some((n, _)) = all.native.iter().find(|(n, _)| {
                    n.compensation
                        && n.method == "thinkthread.stop"
                        && n.journal.as_ref().is_some_and(|j| j.target == object)
                }) {
                    n.clone()
                } else {
                    let seq = all.native.len() as u32;
                    let n = native(
                        client,
                        seq,
                        "compensate_stop",
                        "thinkthread.stop",
                        value(&sdk::ThinkThreadStopRequest {
                            thinkthread_ids: vec![object.id.clone()],
                            force: false,
                        })?,
                        object.clone(),
                        true,
                    )?;
                    repo.append_joint_native_step(a.clone(), n.clone()).await?;
                    n
                };
                if Box::pin(step(client, repo, a, &n, c, config, None))
                    .await?
                    .state
                    != NativeOperationState::Completed
                {
                    return Err(failure());
                }
                #[cfg(test)]
                boundary("recorded", &n).await;
            }
        }
        let all = repo.get_joint_operation(a.clone()).await?.operation;
        let method = if object.kind == "checkpoint" {
            "checkpoint.remove"
        } else {
            "thinkthread.remove"
        };
        let n = if let Some((n, _)) = all.native.iter().find(|(n, _)| {
            n.compensation
                && n.method == method
                && n.journal.as_ref().is_some_and(|j| j.target == object)
        }) {
            n.clone()
        } else {
            let params = if object.kind == "checkpoint" {
                value(&sdk::CheckpointTargetRequest {
                    runtime_thinkthread_id: c.native_root_id.clone(),
                    checkpoint_id: object.id.clone(),
                })?
            } else {
                value(&sdk::ThinkThreadRemoveRequest {
                    thinkthread_ids: vec![object.id.clone()],
                    force: true,
                })?
            };
            let n = native(
                client,
                all.native.len() as u32,
                "compensate_remove",
                method,
                params,
                object,
                true,
            )?;
            repo.append_joint_native_step(a.clone(), n.clone()).await?;
            n
        };
        if Box::pin(step(client, repo, a, &n, c, config, None))
            .await?
            .state
            != NativeOperationState::Completed
        {
            return Err(failure());
        }
        #[cfg(test)]
        boundary("recorded", &n).await;
    }
    repo.finish_joint_compensation(a.clone()).await
}

#[cfg(test)]
pub(crate) async fn boundary(phase: &str, native: &JointNativeIntent) {
    if std::env::var_os("XG_SAVE_CRASH_CONTROL").is_none() {
        return;
    }
    let mut action = if native.compensation {
        format!("compensation:{}", native.method)
    } else {
        native.journal.as_ref().unwrap().logical_action.clone()
    };
    if native.compensation && native.method == "thinkthread.stop" {
        if let Some(j) = &native.journal {
            if j.logical_action == "compensate_backing_stop" {
                action = "compensation:backing_stop".into();
            }
            if j.logical_action == "compensate_live_stop" {
                action = "compensation:live_stop".into();
            }
        }
    }
    if native.compensation && native.method == "checkpoint.remove" {
        let path = std::env::var("XG_NATIVE_SAVE_CONFIG").unwrap();
        let input: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let db = rusqlite::Connection::open(input["database"].as_str().unwrap()).unwrap();
        let proof:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_allocations_v1 WHERE allocation_key='proof' AND native_id=?1)",[&native.journal.as_ref().unwrap().target.id],|r|r.get(0)).unwrap();
        action.push_str(if proof { ":proof" } else { ":retained" });
    }
    crash_boundary(phase, &action, &native.operation_id).await;
}
#[cfg(test)]
pub(crate) async fn publication_boundary() {
    crash_boundary("published", "publication", "").await;
}
#[cfg(test)]
async fn crash_boundary(phase: &str, action: &str, uuid: &str) {
    let Ok(path) = std::env::var("XG_SAVE_CRASH_CONTROL") else {
        return;
    };
    let control: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    if control["phase"] != phase || control["action"] != action {
        return;
    }
    let marker = format!("{path}.reached");
    std::fs::write(
        &marker,
        serde_json::to_vec(&json!({"phase":phase,"action":action,"operation_id":uuid})).unwrap(),
    )
    .unwrap();
    for _ in 0..1500 {
        if !std::path::Path::new(&path).exists() {
            return;
        }
        if let Ok(raw) = std::fs::read(&path) {
            if serde_json::from_slice::<Value>(&raw)
                .is_ok_and(|next| next["phase"] != phase || next["action"] != action)
            {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("crash observer was not released");
}

async fn derivation_failure(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    n: &JointNativeIntent,
    c: &JointCandidatePrepareV1,
    error: Option<Value>,
) -> Result<JointNativeOutcome, SessionDomainError> {
    let error = error.unwrap_or(Value::Null);
    let code = error["code"].as_str().unwrap_or("");
    let attempted = error["details"]["thinkthreadId"].as_str();
    if let Some(id) = attempted {
        let view = client
            .thinkthreads()
            .get(sdk::ThinkThreadTargetRequest {
                thinkthread_id: id.into(),
            })
            .await;
        if ["ChildDerivationFailed", "FsDerivationFailed"].contains(&code)
            && matches!(&view,Err(sdk::ManagementError::Rejected(e)) if e.code=="ThinkThreadNotFound")
        {
            observe(
                repo,
                a,
                n,
                "verification",
                "failed",
                json!({"derivationCleaned":true,"error":error,"freshError":"ThinkThreadNotFound"}),
                None,
                None,
                None,
            )
            .await?;
            return current_outcome(repo, a, n).await;
        }
        if code == "ChildDerivationCleanupRequired" {
            if let Ok(v) = view {
                if v.thinkthread_id == id
                    && v.root_id == c.native_root_id
                    && v.parent_id.as_deref() == Some(&c.native_root_id)
                    && v.state.eq_ignore_ascii_case("stopped")
                    && v.fs_branch_id.is_some()
                {
                    observe(repo,a,n,"verification","failed",json!({"thinkthreadId":id,"sourceThinkthreadId":c.source_native_id,"parentThinkthreadId":c.native_root_id,"fsBranchId":v.fs_branch_id,"error":error}),Some(value(&v)?),None,None).await?;
                    return current_outcome(repo, a, n).await;
                }
            }
        }
    }
    observe(
        repo,
        a,
        n,
        "verification",
        "failed",
        json!({"error":error}),
        None,
        None,
        Some("unlocated_derivation".into()),
    )
    .await?;
    current_outcome(repo, a, n).await
}
