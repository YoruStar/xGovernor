//! Exact-request loading of a candidate into a separately owned live Child.
use crate::{candidate_save::*, sdk, ManagementConfig};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use xgovernor_core::*;

pub(crate) async fn load(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    context: JointOperationContext,
    k: JointCandidateStateV1,
    mut record: SessionRecord,
    policy: HostCapabilityPolicyV1,
    repo: Arc<dyn SessionRepository>,
    timeout_ms: u64,
) -> Result<SessionRecord, SessionDomainError> {
    Box::pin(crate::candidate_startup::verify_root(
        &repo,
        startup,
        profile_name,
        &k.root_binding,
    ))
    .await?;
    let id = context.target_runtime_id.as_deref().ok_or_else(failure)?;
    let binding = JointBinding {
        owner_kind: k.binding.owner_kind.clone(),
        configuration_revision: k.binding.configuration_revision.clone(),
        binding_id: format!("loaded-binding-{id}"),
    };
    record.execution_backing = SessionExecutionBacking::JointV1 {
        binding: binding.clone(),
    };
    record.runtime.state = json!({"binding_id":binding.binding_id});
    if let Some(old) = repo.get(id).await? {
        let state = repo
            .get_joint_binding(binding.clone())
            .await?
            .ok_or_else(failure)?;
        let original = state
            .creation
            .publication_input
            .as_ref()
            .ok_or_else(failure)?;
        record.created_at_ms = original.created_at_ms;
        record.updated_at_ms = original.updated_at_ms;
        if state.creation.context.intent_id != context.intent_id
            || state
                .creation
                .candidate_load
                .as_ref()
                .is_none_or(|f| f.binding != k.binding)
            || original != &record
        {
            return Err(failure());
        }
        let admission = repo.prepare_joint_operation(state.creation.clone()).await?;
        repo.publish_joint_session(admission, original.clone())
            .await?;
        return Ok(old);
    }
    if let Some(existing) = repo.find_joint_operation(context.intent_id.clone()).await? {
        let pending = existing.operation;
        let original = pending
            .request
            .publication_input
            .as_ref()
            .ok_or_else(failure)?;
        record.created_at_ms = original.created_at_ms;
        record.updated_at_ms = original.updated_at_ms;
        if value(&pending.request.context)? != value(&context)?
            || original != &record
            || pending
                .request
                .candidate_load
                .as_ref()
                .is_none_or(|f| f.binding != k.binding)
        {
            return Err(failure());
        }
        if matches!(
            pending.stage.as_str(),
            "published" | "released" | "compensated" | "settled"
        ) {
            return Err(failure());
        }
        return Box::pin(run(
            config,
            startup,
            profile_name,
            pending,
            repo,
            timeout_ms,
        ))
        .await;
    }
    let client = config.connect().await.map_err(|_| failure())?;
    Box::pin(crate::candidate_startup::verify_profile(
        &client,
        startup,
        profile_name,
        config,
    ))
    .await?;
    let backing = k.backing_id.clone().ok_or_else(failure)?;
    let mut params = value(&sdk::ThinkThreadRestoreCurrentRequest {
        runtime_thinkthread_id: k.lifecycle_parent_id.clone(),
        thinkthread_id: backing.clone(),
        checkpoint_id: k.paired_checkpoint_id.clone().ok_or_else(failure)?,
        continuation: None,
    })?;
    params["ifContentRevision"] = json!({"kind":"current"});
    let first = native(
        &client,
        0,
        "restore",
        "thinkthread.restore",
        params,
        JointNativeObject {
            kind: "child".into(),
            id: backing,
        },
        false,
    )?;
    client.close().await.map_err(|_| failure())?;
    let request = JointPrepareRequest {
        candidate_load: Some(k.clone()),
        load_host_policy: Some(policy),
        candidate: None,
        context,
        binding,
        root_id: k.logical_root_id.clone(),
        source_id: k.public_checkpoint_id.clone(),
        exclusive_root: false,
        parent_binding: Some(k.binding),
        reservations: vec![JointResourceReservation {
            kind: "session".into(),
            units: 1,
            limit: 0,
        }],
        native: vec![first],
        publication_input: Some(record),
        turn: None,
    };
    let a = repo.prepare_joint_operation(request).await?;
    let pending = repo.get_joint_operation(a).await?.operation;
    Box::pin(run(
        config,
        startup,
        profile_name,
        pending,
        repo,
        timeout_ms,
    ))
    .await
}
pub(crate) async fn reconcile(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    pending: JointPendingOperation,
    repo: Arc<dyn SessionRepository>,
    timeout_ms: u64,
) -> Result<(), SessionDomainError> {
    let a = pending.admission.clone();
    match Box::pin(run(
        config,
        startup,
        profile_name,
        pending,
        repo.clone(),
        timeout_ms,
    ))
    .await
    {
        Ok(_) => Ok(()),
        Err(_) if repo.get_joint_operation(a).await?.operation.stage == "compensated" => Ok(()),
        Err(error) => Err(error),
    }
}
fn context(k: &JointCandidateStateV1) -> Result<JointCandidatePrepareV1, SessionDomainError> {
    let mut c = k.provenance.clone();
    c.source_native_id = k.backing_id.clone().ok_or_else(failure)?;
    Ok(c)
}
async fn preflight(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    k: &JointCandidateStateV1,
    n: &JointNativeIntent,
    config: &ManagementConfig,
) -> Result<bool, SessionDomainError> {
    let root = client
        .thinkthreads()
        .get(sdk::ThinkThreadTargetRequest {
            thinkthread_id: k.lifecycle_parent_id.clone(),
        })
        .await
        .map_err(|_| failure())?;
    validate_view(
        &root,
        &k.lifecycle_parent_id,
        &k.lifecycle_parent_id,
        &config.fs_root,
        false,
    )?;
    if !root.state.eq_ignore_ascii_case("running") {
        observe(
            repo,
            a,
            n,
            "preflight",
            "not_sent",
            json!({"root":value(&root)?,"candidateUnavailable":false}),
            None,
            None,
            None,
        )
        .await?;
        repo.begin_joint_compensation(a.clone()).await?;
        repo.finish_joint_compensation(a.clone()).await?;
        return Ok(false);
    }
    let backing = k.backing_id.as_deref().ok_or_else(failure)?;
    let cp = k.paired_checkpoint_id.as_deref().ok_or_else(failure)?;
    let current = client
        .thinkthreads()
        .get(sdk::ThinkThreadTargetRequest {
            thinkthread_id: backing.into(),
        })
        .await;
    let checkpoint = client
        .checkpoints()
        .get(sdk::CheckpointTargetRequest {
            runtime_thinkthread_id: k.lifecycle_parent_id.clone(),
            checkpoint_id: cp.into(),
        })
        .await;
    let unavailable = match (&current, &checkpoint) {
        (Ok(v), Ok(c)) => {
            validate_view(v, backing, &k.lifecycle_parent_id, &config.fs_root, false).is_err()
                || !v.state.eq_ignore_ascii_case("stopped")
                || v.fs_branch_id != k.backing_branch_id
                || c.id != cp
                || c.state != sdk::CheckpointState::Available
                || c.source_thinkthread_id != backing
                || c.created_by_request_id
                    != k.backing_capture.as_ref().ok_or_else(failure)?.request_id
        }
        (Err(sdk::ManagementError::Rejected(e)), _) if e.code == "ThinkThreadNotFound" => true,
        (_, Err(sdk::ManagementError::Rejected(e))) if e.code == "CheckpointNotFound" => true,
        _ => return Err(failure()),
    };
    if unavailable {
        observe(
            repo,
            a,
            n,
            "preflight",
            "not_sent",
            json!({"candidateUnavailable":true,"root":value(&root)?,
                "backing":match &current { Ok(view)=>json!({"view":value(view)?}), Err(sdk::ManagementError::Rejected(error))=>json!({"error":value(error)?}), _=>return Err(failure()) },
                "checkpoint":match &checkpoint { Ok(view)=>json!({"view":value(view)?}), Err(sdk::ManagementError::Rejected(error))=>json!({"error":value(error)?}), _=>return Err(failure()) }}),
            None,
            None,
            Some("candidate_unavailable".into()),
        )
        .await?;
        repo.begin_joint_compensation(a.clone()).await?;
        repo.finish_joint_compensation(a.clone()).await?;
        return Ok(false);
    }
    Ok(true)
}
async fn run(
    config: &ManagementConfig,
    startup: &crate::profile::CandidateStartupV1,
    profile_name: &str,
    pending: JointPendingOperation,
    repo: Arc<dyn SessionRepository>,
    timeout_ms: u64,
) -> Result<SessionRecord, SessionDomainError> {
    let a = pending.admission.clone();
    let k = pending.request.candidate_load.clone().ok_or_else(failure)?;
    let c = context(&k)?;
    let client = config.connect().await.map_err(|_| failure())?;
    let work = async {
        let current = repo.get_joint_operation(a.clone()).await?;
        if let Some(JointPublication::Session { record }) = current.publication {
            return repo.publish_joint_session(a.clone(), record).await;
        }
        if current.operation.stage == "compensating" {
            Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
            return Err(failure());
        }
        if current.operation.stage == "compensated" {
            return Err(failure());
        }
        if crate::candidate_startup::aborted(&current.operation)
            || startup.validate_sources().is_err()
            || Box::pin(crate::candidate_startup::verify_root(
                &repo,
                startup,
                profile_name,
                &k.root_binding,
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
            let n = &current.operation.native.last().ok_or_else(failure)?.0;
            if !crate::candidate_startup::aborted(&current.operation) {
                Box::pin(crate::candidate_startup::check(
                    startup, &repo, &a, n, "recovery", false,
                ))
                .await?;
            }
            Box::pin(crate::candidate_startup::settle(
                &client, &repo, &a, &c, config,
            ))
            .await?;
            repo.begin_joint_compensation(a.clone()).await?;
            Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
            return Err(failure());
        }
        if current.operation.native.len() == 1
            && current.operation.native[0].1.is_none()
            && !preflight(
                &client,
                &repo,
                &a,
                &k,
                &current.operation.native[0].0,
                config,
            )
            .await?
        {
            return Err(failure());
        }
        for seq in 0..6 {
            let all = repo.get_joint_operation(a.clone()).await?.operation;
            let existing = all
                .native
                .iter()
                .find(|(n, _)| n.journal.as_ref().is_some_and(|j| j.seq == seq));
            let n = if let Some((n, _)) = existing {
                n.clone()
            } else {
                let backing = k.backing_id.as_deref().ok_or_else(failure)?;
                let live = repo
                    .get_joint_binding(a.binding.clone())
                    .await?
                    .ok_or_else(failure)?
                    .objects
                    .into_iter()
                    .find(|o| o.kind == "child")
                    .map(|o| o.id);
                let target = if seq < 4 {
                    backing
                } else {
                    live.as_deref().ok_or_else(failure)?
                };
                let (action, method, params) = match seq {
                    1 => (
                        "backing_start",
                        "thinkthread.start",
                        value(&sdk::ThinkThreadTargetRequest {
                            thinkthread_id: target.into(),
                        })?,
                    ),
                    2 => (
                        "live_fork",
                        "thinkthread.fork",
                        value(&sdk::ThinkThreadForkRequest {
                            source_thinkthread_id: backing.into(),
                            parent_thinkthread_id: Some(k.lifecycle_parent_id.clone()),
                            fs: sdk::ThinkThreadForkFs::Private,
                        })?,
                    ),
                    3 => (
                        "backing_stop",
                        "thinkthread.stop",
                        value(&sdk::ThinkThreadStopRequest {
                            thinkthread_ids: vec![target.into()],
                            force: false,
                        })?,
                    ),
                    4 => (
                        "live_start",
                        "thinkthread.start",
                        value(&sdk::ThinkThreadTargetRequest {
                            thinkthread_id: target.into(),
                        })?,
                    ),
                    5 => (
                        "live_capture",
                        "checkpoint.create",
                        value(&sdk::CheckpointCreateRequest {
                            runtime_thinkthread_id: k.lifecycle_parent_id.clone(),
                            thinkthread_id: target.into(),
                            label: None,
                        })?,
                    ),
                    _ => return Err(failure()),
                };
                let n = native(
                    &client,
                    seq,
                    action,
                    method,
                    params,
                    JointNativeObject {
                        kind: "child".into(),
                        id: target.into(),
                    },
                    false,
                )?;
                repo.append_joint_native_step(a.clone(), n.clone()).await?;
                n
            };
            let outcome = Box::pin(step(
                &client,
                &repo,
                &a,
                &n,
                &c,
                config,
                Some((startup, profile_name)),
            ))
            .await?;
            #[cfg(test)]
            boundary("recorded", &n).await;
            if n.method == "thinkthread.start" && outcome.state == NativeOperationState::Completed {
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
                    &repo,
                    &a,
                    &n,
                    "after_ready",
                    verified,
                ))
                .await?
                {
                    repo.begin_joint_compensation(a.clone()).await?;
                    Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
                    return Err(failure());
                }
            }
            if seq == 5
                && outcome.state == NativeOperationState::Completed
                && outcome
                    .observations
                    .iter()
                    .rev()
                    .find_map(|o| o.capture.as_ref())
                    .is_none_or(|cap| {
                        Some(&cap.session_format)
                            != k.backing_capture.as_ref().map(|c| &c.session_format)
                    })
            {
                repo.begin_joint_compensation(a.clone()).await?;
                Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
                return Err(failure());
            }
            if outcome.state != NativeOperationState::Completed {
                if [NativeOperationState::Failed, NativeOperationState::NotSent]
                    .contains(&outcome.state)
                {
                    repo.begin_joint_compensation(a.clone()).await?;
                    Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
                }
                return Err(failure());
            }
        }
        let last = repo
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
            &repo,
            &a,
            &last,
            "publication",
            verified,
        ))
        .await?
        {
            repo.begin_joint_compensation(a.clone()).await?;
            Box::pin(compensate(&client, &repo, &a, &k, config)).await?;
            return Err(failure());
        }
        let record = pending
            .request
            .publication_input
            .clone()
            .ok_or_else(failure)?;
        let published = repo.publish_joint_session(a.clone(), record).await?;
        #[cfg(test)]
        publication_boundary().await;
        Ok(published)
    };
    let result = tokio::time::timeout(Duration::from_millis(timeout_ms), Box::pin(work))
        .await
        .unwrap_or_else(|_| Err(failure()));
    if result.is_err() {
        retain_unconfirmed(&repo, &a).await;
    }
    let _ = client.close().await;
    result
}
async fn compensate(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    k: &JointCandidateStateV1,
    config: &ManagementConfig,
) -> Result<(), SessionDomainError> {
    let c = context(k)?;
    let pending = repo.get_joint_operation(a.clone()).await?.operation;
    for (n, o) in &pending.native {
        if n.compensation
            && !o
                .as_ref()
                .is_some_and(|o| o.state == NativeOperationState::Completed)
            && Box::pin(step(client, repo, a, n, &c, config, None))
                .await?
                .state
                != NativeOperationState::Completed
        {
            return Err(failure());
        }
    }
    let objects = repo
        .get_joint_binding(a.binding.clone())
        .await?
        .ok_or_else(failure)?
        .objects;
    for object in objects
        .into_iter()
        .filter(|o| o.kind == "checkpoint" || o.kind == "child")
    {
        if object.kind == "child" {
            stop(client, repo, a, &c, &object, config).await?;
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
                    runtime_thinkthread_id: k.lifecycle_parent_id.clone(),
                    checkpoint_id: object.id.clone(),
                })?
            } else {
                value(&sdk::ThinkThreadRemoveRequest {
                    thinkthread_ids: vec![object.id.clone()],
                    force: false,
                })?
            };
            let n = native(
                client,
                all.native.len() as u32,
                "compensate_remove",
                method,
                params,
                object.clone(),
                true,
            )?;
            repo.append_joint_native_step(a.clone(), n.clone()).await?;
            n
        };
        if Box::pin(step(client, repo, a, &n, &c, config, None))
            .await?
            .state
            != NativeOperationState::Completed
        {
            return Err(failure());
        }
        #[cfg(test)]
        boundary("recorded", &n).await;
    }
    // The borrowed backing is stopped independently and is never removed here.
    stop(
        client,
        repo,
        a,
        &c,
        &JointNativeObject {
            kind: "child".into(),
            id: k.backing_id.clone().ok_or_else(failure)?,
        },
        config,
    )
    .await?;
    repo.finish_joint_compensation(a.clone()).await
}
async fn stop(
    client: &sdk::ThinkThreadClient,
    repo: &Arc<dyn SessionRepository>,
    a: &JointAdmission,
    c: &JointCandidatePrepareV1,
    object: &JointNativeObject,
    config: &ManagementConfig,
) -> Result<(), SessionDomainError> {
    let all = repo.get_joint_operation(a.clone()).await?.operation;
    if let Some((n, _)) = all.native.iter().find(|(n, _)| {
        n.compensation
            && n.method == "thinkthread.stop"
            && n.journal.as_ref().is_some_and(|j| j.target == *object)
    }) {
        return if Box::pin(step(client, repo, a, n, c, config, None))
            .await?
            .state
            == NativeOperationState::Completed
        {
            Ok(())
        } else {
            Err(failure())
        };
    }
    let v = client
        .thinkthreads()
        .get(sdk::ThinkThreadTargetRequest {
            thinkthread_id: object.id.clone(),
        })
        .await
        .map_err(|_| failure())?;
    validate_view(&v, &object.id, &c.native_root_id, &config.fs_root, false)?;
    if v.state.eq_ignore_ascii_case("stopped") {
        return Ok(());
    }
    let n = native(
        client,
        all.native.len() as u32,
        if object.id == c.source_native_id {
            "compensate_backing_stop"
        } else {
            "compensate_live_stop"
        },
        "thinkthread.stop",
        value(&sdk::ThinkThreadStopRequest {
            thinkthread_ids: vec![object.id.clone()],
            force: false,
        })?,
        object.clone(),
        true,
    )?;
    repo.append_joint_native_step(a.clone(), n.clone()).await?;
    if Box::pin(step(client, repo, a, &n, c, config, None))
        .await?
        .state
        != NativeOperationState::Completed
    {
        return Err(failure());
    }
    #[cfg(test)]
    boundary("recorded", &n).await;
    Ok(())
}
