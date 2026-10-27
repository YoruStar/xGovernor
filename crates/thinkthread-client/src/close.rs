//! Close releases a public Session independently of retained candidates.
use crate::{
    durable_operation::DurableManagementOperation,
    root_owner::{LiveTarget, RootSessionOwner},
    sdk,
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use xgovernor_core::*;

fn unavailable(message: &str) -> SessionDomainError {
    SessionDomainError::Unavailable {
        message: message.into(),
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) async fn prepare(
    mut context: JointOperationContext,
    session: SessionRecord,
    repository: Arc<dyn SessionRepository>,
    note: Option<String>,
) -> Result<JointPendingOperation, SessionDomainError> {
    let binding = session
        .execution_backing
        .joint()
        .ok_or_else(|| unavailable("close binding missing"))?
        .clone();
    if context.actor_role != Role::Admin
        || context.tenant_id != session.tenant_id
        || context.configuration_revision != binding.configuration_revision
        || context.source_runtime_id.as_deref() != Some(&session.runtime_id)
    {
        return Err(unavailable("close ownership mismatch"));
    }
    context.intent_id = format!("close:{}", session.runtime_id);
    context.operation = "close".into();
    context.target_runtime_id = Some(session.runtime_id.clone());
    if let Some(p) = repository
        .pending_joint_operations()
        .await?
        .into_iter()
        .find(|p| p.admission.intent_id == context.intent_id)
    {
        return Ok(p);
    }
    let state = repository
        .get_joint_binding(binding.clone())
        .await?
        .ok_or_else(|| unavailable("close binding absent"))?;
    let params = json!({"runtime_id":session.runtime_id,"note":note});
    let native = JointNativeIntent {
        journal: None,
        step: "close_plan".into(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        digest: host_digest(&params),
        method: "joint.close.plan".into(),
        params,
        effect: NativeEffect::Mutate,
        compensation: false,
    };
    let request = JointPrepareRequest {
        context,
        binding,
        root_id: state.creation.root_id,
        source_id: session.runtime_id,
        exclusive_root: true,
        parent_binding: None,
        reservations: vec![],
        native: vec![native],
        publication_input: None,
        candidate: None,
        candidate_load: None,
        load_host_policy: None,
        turn: None,
    };
    let admission = repository.prepare_joint_operation(request).await?;
    Ok(repository.get_joint_operation(admission).await?.operation)
}

pub(crate) async fn block(
    p: &JointPendingOperation,
    repository: Arc<dyn SessionRepository>,
    reason: &str,
) -> Result<(), SessionDomainError> {
    let (n, o) = p
        .native
        .iter()
        .find(|(n, _)| n.method == "joint.close.plan")
        .ok_or_else(|| unavailable("close plan absent"))?;
    let mut o = o
        .clone()
        .ok_or_else(|| unavailable("close plan unconfirmed"))?;
    o.payload["blocker"] = json!(reason);
    repository
        .record_joint_native_result(
            p.admission.clone(),
            n.step.clone(),
            n.operation_id.clone(),
            n.digest.clone(),
            o,
        )
        .await
}

pub(crate) async fn resume(
    owner: &RootSessionOwner,
    p: JointPendingOperation,
    repository: Arc<dyn SessionRepository>,
) -> Result<(), SessionDomainError> {
    let (plan, old) = p
        .native
        .iter()
        .find(|(n, _)| n.method == "joint.close.plan")
        .ok_or_else(|| unavailable("close plan absent"))?;
    let mut progress = old
        .clone()
        .ok_or_else(|| unavailable("close plan unconfirmed"))?;
    if progress.payload["blocker"].is_string() {
        return Err(unavailable("close has a persistent blocker"));
    }
    if progress.query_attempts >= 16 {
        block(&p, repository, "close_observation_budget_exhausted").await?;
        return Err(unavailable("close observation budget exhausted"));
    }
    progress.query_attempts += 1;
    repository
        .record_joint_native_result(
            p.admission.clone(),
            plan.step.clone(),
            plan.operation_id.clone(),
            plan.digest.clone(),
            progress.clone(),
        )
        .await?;
    let result = async {
        if progress.resources.is_empty() {
            return Ok(());
        }
        let state = repository
            .get_joint_binding(p.admission.binding.clone())
            .await?
            .ok_or_else(|| unavailable("close binding absent"))?;
        let id = progress
            .resources
            .iter()
            .find(|o| o.kind == "root" || o.kind == "child")
            .ok_or_else(|| unavailable("close target absent"))?
            .id
            .clone();
        let loaded = state.creation.candidate_load.as_ref();
        let target = LiveTarget {
            id: id.clone(),
            root: loaded
                .map(|k| k.lifecycle_parent_id.clone())
                .unwrap_or(id.clone()),
            branch: progress
                .resources
                .iter()
                .find(|o| o.kind == "branch")
                .map(|o| o.id.clone()),
            source: loaded.and_then(|k| k.backing_id.clone()),
        };
        let client = owner.connect().await?;
        let bridge = DurableManagementOperation::new(&client, repository.clone());
        for (step, method, effect) in [
            ("close_stop", "thinkthread.stop", NativeEffect::Mutate),
            ("close_remove", "thinkthread.remove", NativeEffect::Remove),
        ] {
            let current = repository
                .get_joint_operation(p.admission.clone())
                .await?
                .operation;
            let started = current
                .native
                .iter()
                .any(|(n, o)| n.step == step && o.is_some());
            if !started {
                match client
                    .thinkthreads()
                    .get(sdk::ThinkThreadTargetRequest {
                        thinkthread_id: id.clone(),
                    })
                    .await
                {
                    Ok(view)
                        if target.matches(&view, &owner.config.fs_root) && !view.needs_recovery => {
                    }
                    Err(sdk::ManagementError::Rejected(e)) if e.code == "ThinkThreadNotFound" => {
                        break
                    }
                    _ => return Err(unavailable("close fresh identity unavailable or changed")),
                }
            }
            owner
                .step(
                    &client,
                    &repository,
                    &p.admission,
                    step,
                    method,
                    json!({"thinkthreadIds":[id],"force":false}),
                    effect,
                )
                .await?;
            boundary("persisted", step).await;
            let outcome = bridge
                .execute(p.admission.clone(), step)
                .await
                .map_err(|_| unavailable("close mutation unresolved; original UUID retained"))?;
            boundary("recorded", step).await;
            if outcome.state != NativeOperationState::Completed {
                return Err(unavailable(
                    "close mutation has no successful target receipt",
                ));
            }
        }
        match client
            .thinkthreads()
            .get(sdk::ThinkThreadTargetRequest {
                thinkthread_id: id.clone(),
            })
            .await
        {
            Err(sdk::ManagementError::Rejected(e)) if e.code == "ThinkThreadNotFound" => {}
            _ => return Err(unavailable("close absence is not confirmed")),
        }
        // A Child receipt covers its private branch, but never its independently retained proof.
        let n = JointNativeIntent {
            journal: None,
            step: "close_absence".into(),
            operation_id: uuid::Uuid::new_v4().to_string(),
            digest: host_digest(&progress.resources),
            method: "joint.close.absence".into(),
            params: json!({"objects":progress.resources}),
            effect: NativeEffect::ObserveAbsence,
            compensation: false,
        };
        let current = repository
            .get_joint_operation(p.admission.clone())
            .await?
            .operation;
        if !current.native.iter().any(|(old, _)| old.step == n.step) {
            repository
                .append_joint_native_step(p.admission.clone(), n.clone())
                .await?;
        }
        let current = repository
            .get_joint_operation(p.admission.clone())
            .await?
            .operation;
        let (n, o) = current
            .native
            .iter()
            .find(|(n, _)| n.step == "close_absence")
            .unwrap();
        if o.is_none() {
            repository
                .record_joint_native_result(
                    p.admission.clone(),
                    n.step.clone(),
                    n.operation_id.clone(),
                    n.digest.clone(),
                    JointNativeOutcome {
                        query_attempts: 0,
                        observations: vec![],
                        state: NativeOperationState::Completed,
                        resources: progress.resources.clone(),
                        payload: json!({"code":"ThinkThreadNotFound","delivery":"not_sent"}),
                    },
                )
                .await?;
        }
        boundary("recorded", "close_absence").await;
        let _ = client.close().await;
        Ok(())
    }
    .await;
    if let Err(e) = result {
        progress.payload["last_error"] = json!(e.to_string());
        repository
            .record_joint_native_result(
                p.admission.clone(),
                plan.step.clone(),
                plan.operation_id.clone(),
                plan.digest.clone(),
                progress.clone(),
            )
            .await?;
        if progress.query_attempts >= 16 {
            let current = repository
                .get_joint_operation(p.admission.clone())
                .await?
                .operation;
            block(&current, repository, "close_observation_budget_exhausted").await?;
        }
        return Err(e);
    }
    boundary("before_commit", "close_release").await;
    repository
        .finish_joint_release(p.admission, "session".into(), p.request.source_id, now())
        .await?;
    boundary("committed", "close_release").await;
    Ok(())
}

pub(crate) async fn boundary(phase: &str, action: &str) {
    #[cfg(test)]
    if let Ok(path) = std::env::var("XG_SAVE_CRASH_CONTROL") {
        if let Ok(raw) = std::fs::read(&path) {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&raw) {
                if v["phase"] == phase && v["action"] == action {
                    std::fs::write(
                        format!("{path}.reached"),
                        serde_json::to_vec(&json!({"phase":phase,"action":action})).unwrap(),
                    )
                    .unwrap();
                    while std::path::Path::new(&path).exists() {
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                }
            }
        }
    }
    let _ = (phase, action);
}
