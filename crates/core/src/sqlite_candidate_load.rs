//! Loading borrows an existing candidate while owning only its newly derived live objects.
use crate::{sqlite_joint::*, *};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

fn request(tx: &Connection, a: &JointAdmission) -> Result<JointPrepareRequest> {
    let raw: String = tx.query_row(
        "SELECT request_json FROM joint_operations WHERE id=?1",
        [&a.intent_id],
        |r| r.get(0),
    )?;
    decode(&raw)
}
fn frozen(r: &JointPrepareRequest) -> Result<&JointCandidateStateV1> {
    r.candidate_load
        .as_ref()
        .ok_or_else(|| conflict("candidate load source missing"))
}
fn current(tx: &Connection, a: &JointAdmission) -> Result<JointCandidateStateV1> {
    let r = request(tx, a)?;
    crate::sqlite_candidate::load(tx, &frozen(&r)?.binding.binding_id)?
        .ok_or_else(|| conflict("candidate no longer exists"))
}
pub(crate) fn check_owner(tx: &Connection, a: &JointAdmission) -> Result<()> {
    let r = request(tx, a)?;
    let old = frozen(&r)?;
    let k = current(tx, a)?;
    let (epoch, holder): (u64, Option<String>) = tx.query_row(
        "SELECT epoch,holder FROM joint_fences WHERE kind='candidate' AND id=?1",
        [&k.binding.binding_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if k.binding != old.binding
        || k.generation != old.generation
        || k.owner_intent_id.as_deref() != Some(&a.intent_id)
        || k.owner_epoch != epoch
        || a.candidate_epoch != Some(epoch)
        || holder.as_deref() != Some(&a.intent_id)
    {
        return Err(conflict("candidate load owner changed"));
    }
    Ok(())
}
pub(crate) fn validate_prepare(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    policy: Option<&JointCandidateCountPolicyV1>,
) -> Result<()> {
    let f = frozen(r)?;
    let k = crate::sqlite_candidate::load(tx, &f.binding.binding_id)?
        .ok_or_else(|| conflict("candidate unavailable"))?;
    let mut immutable = k.clone();
    // A caller's frozen holder and epoch are provenance, never authorization.
    immutable.owner_intent_id = f.owner_intent_id.clone();
    immutable.owner_epoch = f.owner_epoch;
    if host_digest(&immutable) != host_digest(f)
        || k.state != "available"
        || k.blocker.is_some()
        || k.owner_intent_id.is_some()
        || policy != Some(&k.provenance.policy)
        || k.provenance.policy.max_primary_attempts < 6
        || r.candidate.is_some()
        || r.exclusive_root
        || r.context.operation != "load"
        || r.root_id != k.logical_root_id
        || r.source_id != k.public_checkpoint_id
        || r.parent_binding.as_ref() != Some(&k.binding)
        || r.binding.configuration_revision != k.binding.configuration_revision
        || r.binding.owner_kind != k.binding.owner_kind
        || r.binding == k.binding
        || r.native.len() != 1
        || r.publication_input.is_none()
        || r.turn.is_some()
    {
        return Err(conflict("candidate load source or policy mismatch"));
    }
    k.provenance.policy.validate()?;
    let backing = k
        .backing_id
        .as_deref()
        .ok_or_else(|| conflict("candidate backing absent"))?;
    let cp = k
        .paired_checkpoint_id
        .as_deref()
        .ok_or_else(|| conflict("candidate checkpoint absent"))?;
    let capture = k
        .backing_capture
        .as_ref()
        .ok_or_else(|| conflict("candidate pair unverified"))?;
    if capture.source_id != backing
        || capture.checkpoint_id != cp
        || capture.branch_id != k.backing_branch_id
    {
        return Err(conflict("candidate pair identity mismatch"));
    }
    for (binding, generation, kind, native) in [
        (&k.binding, k.generation, "child", backing),
        (&k.binding, k.generation, "checkpoint", cp),
        (
            &k.root_binding,
            k.root_generation,
            "root",
            k.lifecycle_parent_id.as_str(),
        ),
    ] {
        let owned: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects o JOIN joint_bindings b ON b.id=o.binding_id WHERE o.binding_id=?1 AND o.generation=?2 AND o.kind=?3 AND o.native_id=?4 AND o.root_id=?5 AND o.absent=0 AND b.state='active' AND b.generation=o.generation)", params![binding.binding_id,generation,kind,native,k.logical_root_id], |r| r.get(0))?;
        if !owned {
            return Err(conflict("candidate load ownership chain unavailable"));
        }
    }
    let source = &k.provenance.source_snapshot;
    let live = r.publication_input.as_ref().unwrap();
    let host = r
        .load_host_policy
        .as_ref()
        .ok_or_else(|| conflict("candidate Host policy missing"))?;
    host.validate()?;
    if live.runtime.runtime_kind != source.runtime.runtime_kind
        || live.runtime.schema_version != source.runtime.schema_version
        || live.isolation != source.isolation
        || live.tenant_id != source.tenant_id
        || live.runtime.runtime_kind != r.context.runtime_kind
        || host.configuration_revision != r.binding.configuration_revision
        || host.paths.workspace_backend_root != live.workspace.root
    {
        return Err(conflict("candidate sealed configuration changed"));
    }
    let configured: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='execution_configurations')",
        [],
        |r| r.get(0),
    )?;
    if configured {
        let raw: String = tx.query_row(
            "SELECT references_json FROM execution_configurations WHERE revision=?1",
            [&r.binding.configuration_revision],
            |r| r.get(0),
        )?;
        let refs: serde_json::Value = decode(&raw)?;
        if refs["candidate_startup"].is_null()
            || refs["deployment_id"] != host.deployment_id
            || refs["experimental_candidate_save"]["allow_load"] != true
            || refs["state_root"].as_str().is_none_or(|state| {
                k.provenance.runtime_scope != format!("management/state-v1:{state}")
            })
        {
            return Err(conflict("candidate load configuration unavailable"));
        }
    }
    if crate::sqlite_candidate::unprotected_refs(tx, &k.binding.binding_id)? != 1 {
        return Err(conflict("candidate has unexplained references"));
    }
    validate_primary(&k, &r.native[0], None)?;
    crate::sqlite_candidate::check_counts(tx, &k.provenance.runtime_scope, &k.provenance.policy)
}
pub(crate) fn prepare(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &mut JointAdmission,
) -> Result<()> {
    let f = frozen(r)?;
    let mut k = crate::sqlite_candidate::load(tx, &f.binding.binding_id)?
        .ok_or_else(|| conflict("candidate missing"))?;
    let changed = tx.execute("UPDATE joint_fences SET epoch=epoch+1,holder=?1 WHERE kind='candidate' AND id=?2 AND holder IS NULL", params![a.intent_id,k.binding.binding_id])?;
    if changed != 1 {
        return Err(conflict("candidate already held"));
    }
    let epoch: u64 = tx.query_row(
        "SELECT epoch FROM joint_fences WHERE kind='candidate' AND id=?1",
        [&k.binding.binding_id],
        |r| r.get(0),
    )?;
    k.owner_epoch = epoch;
    k.owner_intent_id = Some(a.intent_id.clone());
    k.state = "loading".into();
    a.candidate_epoch = Some(epoch);
    a.host_root_runtime_generation = Some(crate::sqlite_host::ensure_root_generation(
        tx,
        &k.root_binding.binding_id,
    )?);
    let pending = format!("pending/{}", a.intent_id);
    for (key, kind, source, target) in [
        ("live", "pending_child", None, None),
        ("live_peak", "live_child", None, None),
        ("proof", "proof_checkpoint", Some(pending.as_str()), None),
        ("runtime_transaction", "active_checkpoint", None, None),
        (
            "backing_transaction",
            "target_checkpoint",
            None,
            k.backing_id.as_deref(),
        ),
        (
            "live_transaction",
            "target_checkpoint",
            None,
            Some(pending.as_str()),
        ),
    ] {
        tx.execute("INSERT INTO joint_candidate_allocations_v1 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'reserved',NULL,NULL,NULL,NULL,NULL)",params![a.intent_id,key,a.binding.binding_id,a.generation,kind,k.provenance.runtime_scope,source,target])?;
    }
    tx.execute(
        "INSERT INTO joint_refs VALUES('candidate_pending',?1,?2)",
        params![a.binding.binding_id, k.binding.binding_id],
    )?;
    crate::sqlite_candidate::check_counts(tx, &k.provenance.runtime_scope, &k.provenance.policy)?;
    tx.execute(
        "UPDATE joint_operations SET admission_json=?2 WHERE id=?1",
        params![a.intent_id, encode(a)?],
    )?;
    crate::sqlite_candidate::store(tx, &k)
}
const ACTIONS: [&str; 6] = [
    "restore",
    "backing_start",
    "live_fork",
    "backing_stop",
    "live_start",
    "live_capture",
];
fn validate_primary(
    k: &JointCandidateStateV1,
    n: &JointNativeIntent,
    live: Option<&str>,
) -> Result<()> {
    n.validate_candidate_identity()?;
    let j = n.journal.as_ref().unwrap();
    if ACTIONS.get(j.seq as usize).copied() != Some(j.logical_action.as_str()) {
        return Err(conflict("candidate load sequence invalid"));
    }
    let target = if j.seq < 4 {
        k.backing_id.as_deref()
    } else {
        live
    };
    if target != Some(j.target.id.as_str())
        || j.target.kind != "child"
        || (j.seq == 0
            && (n.params["checkpointId"].as_str() != k.paired_checkpoint_id.as_deref()
                || n.params["ifContentRevision"] != serde_json::json!({"kind":"current"})
                || !n.params["continuation"].is_null()))
        || (j.seq == 2 && n.params["parentThinkthreadId"] != k.lifecycle_parent_id)
        || ((j.seq == 0 || j.seq == 5) && n.params["runtimeThinkthreadId"] != k.lifecycle_parent_id)
    {
        return Err(conflict("candidate load target changed"));
    }
    Ok(())
}
fn live_id(tx: &Connection, a: &JointAdmission) -> Result<Option<String>> {
    Ok(tx.query_row("SELECT native_id FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND allocation_key='live'", [&a.intent_id], |r|r.get(0)).optional()?.flatten())
}
fn verify_receipt(
    k: &JointCandidateStateV1,
    n: &JointNativeIntent,
    o: &JointStepObservationV1,
    live: Option<&str>,
) -> Result<()> {
    let j = n
        .journal
        .as_ref()
        .ok_or_else(|| conflict("load journal absent"))?;
    let v = o.fresh_view.as_ref();
    let id = if j.logical_action == "live_fork" {
        o.result["thinkthreadId"].as_str()
    } else {
        Some(j.target.id.as_str())
    };
    if o.domain_state != "succeeded"
        || o.domain_request_id != j.domain_request_id
        || o.blocker.is_some()
    {
        return Err(conflict("load receipt is not a verified terminal"));
    }
    if n.effect == NativeEffect::Remove {
        let removed = if n.method == "checkpoint.remove" {
            o.result["kind"] == "removed" && o.result["checkpointId"] == j.target.id
        } else {
            o.result["targets"].as_array().is_some_and(|ts| {
                ts.iter()
                    .any(|t| t["thinkthreadId"] == j.target.id && t["status"] == "removed")
            })
        };
        return if removed {
            Ok(())
        } else {
            Err(conflict("load removal receipt mismatch"))
        };
    }
    let v = v.ok_or_else(|| conflict("load fresh view absent"))?;
    if id.is_none()
        || v["thinkthreadId"].as_str() != id
        || v["rootId"] != k.lifecycle_parent_id
        || v["parentId"] != k.lifecycle_parent_id
        || v["needsRecovery"] != false
        || v["fsBranchId"].as_str().is_none_or(str::is_empty)
        || v["fs"]
            != k.backing_capture
                .as_ref()
                .ok_or_else(|| conflict("load source capture missing"))?
                .fs
    {
        return Err(conflict("load fresh view identity mismatch"));
    }
    let state = |s: &str| {
        v["state"]
            .as_str()
            .is_some_and(|x| x.eq_ignore_ascii_case(s))
    };
    let valid = match n.method.as_str() {
        "thinkthread.restore" => {
            o.result["kind"] == "restored"
                && o.result["thinkthreadId"] == j.target.id
                && o.result["checkpointId"].as_str() == k.paired_checkpoint_id.as_deref()
                && o.result["contentRevision"] == v["contentRevision"]
                && o.result["resolvedIfContentRevision"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .zip(
                        o.result["contentRevision"]
                            .as_str()
                            .and_then(|s| s.parse::<u64>().ok()),
                    )
                    .is_some_and(|(old, new)| new > old)
                && v["lastRestoreRequestId"] == j.domain_request_id
                && v["restoredFromCheckpointId"] == o.result["checkpointId"]
                && state("stopped")
        }
        "thinkthread.start" => {
            o.result["thinkthreadId"] == j.target.id
                && state("running")
                && v["sessionState"]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case("ready"))
        }
        "thinkthread.stop" => {
            o.result["targets"].as_array().is_some_and(|ts| {
                ts.iter().any(|t| {
                    t["thinkthreadId"] == j.target.id
                        && ["stopped", "already_stopped"]
                            .contains(&t["status"].as_str().unwrap_or(""))
                })
            }) && state("stopped")
        }
        "thinkthread.fork" => {
            id != k.backing_id.as_deref()
                && id != Some(&k.lifecycle_parent_id)
                && o.result["sourceThinkthreadId"].as_str() == k.backing_id.as_deref()
                && o.result["parentThinkthreadId"] == k.lifecycle_parent_id
                && o.result["fsBranchId"] == v["fsBranchId"]
                && v["derivation"]["sourceThinkthreadId"].as_str() == k.backing_id.as_deref()
                && state("ready")
        }
        "checkpoint.create" => o.capture.as_ref().is_some_and(|c| {
            o.result["kind"] == "created"
                && o.result["checkpointId"] == c.checkpoint_id
                && c.request_id == j.domain_request_id
                && c.source_id == j.target.id
                && Some(c.source_id.as_str()) == live
                && c.source_state == "Running"
                && c.branch_id.as_deref() == v["fsBranchId"].as_str()
                && c.content_revision == v["contentRevision"].as_str().unwrap_or("")
                && !c.snapshot_id.is_empty()
                && !c.session_artifact_digest.is_empty()
        }),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(conflict("load main effect identity mismatch"))
    }
}

pub(crate) fn validate_step(
    tx: &Connection,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<()> {
    n.validate_candidate_identity()?;
    let k = current(tx, a)?;
    let j = n.journal.as_ref().unwrap();
    if !n.compensation {
        validate_primary(&k, n, live_id(tx, a)?.as_deref())?;
    } else {
        let owned: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4 AND absent=0)", params![a.binding.binding_id,a.generation,j.target.kind,j.target.id],|r|r.get(0))?;
        if !owned
            && !(n.method == "thinkthread.stop" && k.backing_id.as_deref() == Some(&j.target.id))
        {
            return Err(conflict("load compensation target is not owned"));
        }
        if n.method == "checkpoint.remove"
            && n.params["runtimeThinkthreadId"] != k.lifecycle_parent_id
        {
            return Err(conflict("load cleanup Root changed"));
        }
    }
    if !n.compensation {
        for action in ACTIONS.iter().take(j.seq as usize) {
            let (previous, observation) = completed(tx, a, action)?;
            validate_primary(&k, &previous, live_id(tx, a)?.as_deref())?;
            verify_receipt(&k, &previous, &observation, live_id(tx, a)?.as_deref())?;
        }
    }
    let old: Option<String> = tx
        .query_row(
            "SELECT intent_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",
            params![a.intent_id, n.step],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(old) = old {
        return if decode::<JointNativeIntent>(&old)? == *n {
            Ok(())
        } else {
            Err(conflict("load step changed"))
        };
    }
    let seq: Option<u32>=tx.query_row("SELECT max(json_extract(intent_json,'$.journal.seq')) FROM joint_native_steps WHERE intent_id=?1",[&a.intent_id],|r|r.get(0))?;
    let unsettled: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND (outcome_json IS NULL OR json_extract(outcome_json,'$.state') IN ('accepted','unknown','needs_recovery')))",[&a.intent_id],|r|r.get(0))?;
    if j.seq != seq.map_or(0, |s| s + 1) || unsettled {
        return Err(conflict("load predecessor is unsettled"));
    }
    Ok(())
}
pub(crate) fn before_claim(
    tx: &Connection,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<()> {
    if !n.compensation {
        crate::sqlite_candidate::check_startup_decision(tx, a)?;
    }
    check_owner(tx, a)?;
    let k = current(tx, a)?;
    validate_step(tx, a, n)?;
    if !n.compensation && k.blocker.is_some() {
        return Err(conflict("candidate load blocked"));
    }
    if !n.compensation {
        let attempts: u32=tx.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id=?1 AND outcome_json IS NOT NULL AND coalesce(json_extract(intent_json,'$.compensation'),0)=0",[&a.intent_id],|r|r.get(0))?;
        if attempts >= k.provenance.policy.max_primary_attempts {
            return Err(conflict("candidate load attempt limit"));
        }
        crate::sqlite_candidate::check_counts(
            tx,
            &k.provenance.runtime_scope,
            &k.provenance.policy,
        )?;
    }
    Ok(())
}
fn own(
    tx: &Connection,
    a: &JointAdmission,
    k: &JointCandidateStateV1,
    kind: &str,
    id: &str,
    step: &str,
) -> Result<()> {
    if id.is_empty()
        || [
            Some(k.lifecycle_parent_id.as_str()),
            k.backing_id.as_deref(),
            k.paired_checkpoint_id.as_deref(),
        ]
        .contains(&Some(id))
    {
        return Err(conflict("load created object aliases candidate"));
    }
    tx.execute("INSERT INTO joint_objects VALUES(?1,?2,?3,?4,?5,0) ON CONFLICT(binding_id,generation,kind,native_id) DO NOTHING",params![a.binding.binding_id,a.generation,k.logical_root_id,kind,id])?;
    if kind == "child" || kind == "checkpoint" {
        let key = if kind == "child" { "live" } else { "proof" };
        let changed=tx.execute("UPDATE joint_candidate_allocations_v1 SET state='owned',native_kind=?3,native_id=?4,origin_step=?5 WHERE intent_id=?1 AND allocation_key=?2 AND state!='released' AND (native_id IS NULL OR native_id=?4)",params![a.intent_id,key,kind,id,step])?;
        if changed != 1 {
            return Err(conflict("load effect identity changed"));
        }
    }
    if kind == "child" {
        tx.execute("UPDATE joint_candidate_allocations_v1 SET source_key=?2 WHERE intent_id=?1 AND allocation_key='proof'",params![a.intent_id,id])?;
        tx.execute("UPDATE joint_candidate_allocations_v1 SET target_key=?2 WHERE intent_id=?1 AND allocation_key='live_transaction'",params![a.intent_id,id])?;
    }
    Ok(())
}
pub(crate) fn record(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    n: &JointNativeIntent,
    mut outcome: JointNativeOutcome,
) -> Result<()> {
    n.validate_candidate_identity()?;
    let j = n.journal.as_ref().unwrap();
    let mut k = current(tx, a)?;
    let old: Option<String> = tx.query_row(
        "SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, n.step],
        |r| r.get(0),
    )?;
    let incoming = outcome.observations.clone();
    if let Some(raw) = old {
        let previous: JointNativeOutcome = decode(&raw)?;
        outcome.query_attempts = previous
            .query_attempts
            .saturating_add(u32::from(incoming.iter().any(|o| o.origin == "query")));
        for resource in previous.resources {
            if !outcome.resources.contains(&resource) {
                outcome.resources.push(resource);
            }
        }
        outcome.observations = previous.observations;
        for o in &incoming {
            if !outcome
                .observations
                .iter()
                .any(|x| x.observation_id == o.observation_id)
            {
                outcome.observations.push(o.clone());
            }
        }
    }
    if outcome.observations.len() > k.provenance.policy.max_observations as usize {
        return Err(conflict("load observation limit"));
    }
    let mut terminal = None;
    let mut permanent = k.blocker.clone().filter(|b| {
        [
            "conflicting_domain_terminal",
            "main_effect_identity_mismatch",
            "observation_budget_exhausted",
        ]
        .contains(&b.as_str())
    });
    for o in &outcome.observations {
        if o.domain_request_id != j.domain_request_id {
            return Err(conflict("load observation request changed"));
        }
        if ["succeeded", "failed"].contains(&o.domain_state.as_str()) {
            if terminal.is_some_and(|old| old != o.domain_state) {
                permanent = Some("conflicting_domain_terminal".to_owned());
            }
            terminal = Some(o.domain_state.as_str());
        }
    }
    for o in &incoming {
        if j.logical_action == "restore"
            && ((o.origin == "preflight" && o.blocker.as_deref() == Some("candidate_unavailable"))
                || o.domain_state == "failed"
                || (o.domain_state == "not_sent" && o.origin == "response"))
        {
            k.state = "unavailable".into();
            k.blocker = Some("candidate_unavailable".into());
        }
        if n.effect == NativeEffect::Create {
            for resource in outcome
                .resources
                .clone()
                .into_iter()
                .chain(o.partial.clone())
            {
                if [
                    "child",
                    "branch",
                    "checkpoint",
                    "attempted_child",
                    "attempted_fs_snapshot",
                ]
                .contains(&resource.kind.as_str())
                {
                    if resource.id.is_empty()
                        || [
                            Some(k.lifecycle_parent_id.as_str()),
                            k.backing_id.as_deref(),
                            k.paired_checkpoint_id.as_deref(),
                        ]
                        .contains(&Some(resource.id.as_str()))
                    {
                        permanent = Some("main_effect_identity_mismatch".into());
                        continue;
                    }
                    let changed = if resource.kind == "child" || resource.kind == "checkpoint" {
                        let key = if resource.kind == "child" {
                            "live"
                        } else {
                            "proof"
                        };
                        let old:Option<String>=tx.query_row("SELECT native_id FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND allocation_key=?2",params![a.intent_id,key],|r|r.get(0))?;
                        old.is_some_and(|id| id != resource.id)
                    } else {
                        false
                    };
                    if changed {
                        permanent = Some("main_effect_identity_mismatch".into());
                        continue;
                    }
                    own(tx, a, &k, &resource.kind, &resource.id, &n.step)?;
                } else {
                    return Err(conflict("unexpected load creation resource"));
                }
            }
        }
        if n.effect == NativeEffect::Remove && o.domain_state == "succeeded" {
            let removed = if n.method == "checkpoint.remove" {
                o.result["kind"] == "removed" && o.result["checkpointId"] == j.target.id
            } else {
                o.result["targets"].as_array().is_some_and(|ts| {
                    ts.iter()
                        .any(|t| t["thinkthreadId"] == j.target.id && t["status"] == "removed")
                })
            };
            if removed {
                let changed=tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4",params![a.binding.binding_id,a.generation,j.target.kind,j.target.id])?;
                if changed != 1 {
                    return Err(conflict("load deletion target not owned"));
                }
                if j.target.kind == "child" {
                    tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind='branch' AND native_id IN (SELECT json_extract(e.value,'$.result.fsBranchId') FROM joint_native_steps n,json_each(json_extract(n.outcome_json,'$.observations')) e WHERE n.intent_id=?3 AND json_extract(n.intent_json,'$.method')='thinkthread.fork' AND json_extract(e.value,'$.result.thinkthreadId')=?4)",params![a.binding.binding_id,a.generation,a.intent_id,j.target.id])?;
                }
                tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released',release_step=?2,release_evidence_json=?3 WHERE intent_id=?1 AND native_kind=?4 AND native_id=?5",params![a.intent_id,n.step,encode(o)?,j.target.kind,j.target.id])?;
            }
        }
        if o.result["derivationCleaned"] == true {
            let code = o.result["error"]["code"].as_str().unwrap_or("");
            if n.method != "thinkthread.fork"
                || o.domain_state != "failed"
                || !["ChildDerivationFailed", "FsDerivationFailed"].contains(&code)
                || o.result["freshError"] != "ThinkThreadNotFound"
            {
                return Err(conflict("invalid load derivation receipt"));
            }
            for (kind, field) in [
                ("attempted_child", "thinkthreadId"),
                ("attempted_fs_snapshot", "fsSnapshotId"),
            ] {
                if let Some(id) = o.result["error"]["details"][field].as_str() {
                    own(tx, a, &k, kind, id, &n.step)?;
                    tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4",params![a.binding.binding_id,a.generation,kind,id])?;
                }
            }
            tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released',release_step=?2,release_evidence_json=?3 WHERE intent_id=?1 AND allocation_key IN ('live','live_peak')",params![a.intent_id,n.step,encode(o)?])?;
        }
    }
    if outcome.state == NativeOperationState::Completed {
        let verified = outcome.observations.last().is_some_and(|o| {
            verify_receipt(&k, n, o, live_id(tx, a).ok().flatten().as_deref()).is_ok()
        });
        if !verified {
            permanent = Some("main_effect_identity_mismatch".into());
            outcome.state = NativeOperationState::NeedsRecovery;
        }
    }
    if k.state != "unavailable" {
        k.blocker =
            permanent.or_else(|| outcome.observations.last().and_then(|o| o.blocker.clone()));
    }
    if outcome.query_attempts >= k.provenance.policy.max_observations {
        k.blocker = Some("observation_budget_exhausted".into());
    }
    if k.blocker.is_some() && k.state != "unavailable" {
        outcome.state = NativeOperationState::NeedsRecovery;
    }
    tx.execute(
        "UPDATE joint_native_steps SET outcome_json=?3 WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, n.step, encode(&outcome)?],
    )?;
    tx.execute("UPDATE joint_operations SET stage=CASE WHEN stage='compensating' THEN stage ELSE 'accepted' END WHERE id=?1",[&a.intent_id])?;
    crate::sqlite_candidate::store(tx, &k)
}
fn completed(
    tx: &Connection,
    a: &JointAdmission,
    action: &str,
) -> Result<(JointNativeIntent, JointStepObservationV1)> {
    let (raw,body):(String,String)=tx.query_row("SELECT intent_json,outcome_json FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.journal.logical_action')=?2 AND coalesce(json_extract(intent_json,'$.compensation'),0)=0",params![a.intent_id,action],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let n: JointNativeIntent = decode(&raw)?;
    let outcome: JointNativeOutcome = decode(&body)?;
    if outcome.state != NativeOperationState::Completed {
        return Err(conflict("load primary effect incomplete"));
    }
    let o = outcome
        .observations
        .into_iter()
        .rev()
        .find(|o| o.domain_state == "succeeded" && o.blocker.is_none() && o.fresh_view.is_some())
        .ok_or_else(|| conflict("load primary evidence missing"))?;
    Ok((n, o))
}
fn host_target(
    a: &JointAdmission,
    r: &JointPrepareRequest,
    record: &SessionRecord,
    k: &JointCandidateStateV1,
    live: &str,
    branch: &str,
) -> Result<HostTargetV1> {
    let policy = r
        .load_host_policy
        .as_ref()
        .ok_or_else(|| conflict("load Host policy absent"))?;
    let target = HostTargetV1 {
        logical_root_id: Some(k.logical_root_id.clone()),
        root_binding_generation: Some(k.root_generation),
        schema_version: 1,
        public_runtime_id: record.runtime_id.clone(),
        live_binding: a.binding.clone(),
        tenant_key: tenant_key(record.tenant_id.as_deref()),
        owner_ref: r.context.owner_ref.clone(),
        deployment_id: policy.deployment_id.clone(),
        root_binding_id: k.root_binding.binding_id.clone(),
        root_id: k.lifecycle_parent_id.clone(),
        native_child_id: live.to_owned(),
        branch_id: branch.to_owned(),
        binding_generation: a.generation,
        root_runtime_generation: a
            .host_root_runtime_generation
            .ok_or_else(|| conflict("load Host Root epoch missing"))?,
        workspace_mapping_digest: host_digest(&policy.paths),
        source_checkpoint_id: None,
        source_pair_ref: None,
    };
    Ok(target)
}

pub(crate) fn validate_published_host(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &JointPrepareRequest,
    record: &SessionRecord,
) -> Result<()> {
    let k = frozen(r)?;
    let (_, fork) = completed(tx, a, "live_fork")?;
    let live = fork.result["thinkthreadId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| conflict("published load Child absent"))?;
    let branch = fork.result["fsBranchId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| conflict("published load branch absent"))?;
    let target = host_target(a, r, record, k, live, branch)?;
    crate::sqlite_host::validate_registered_target_tx(
        tx,
        &target,
        r.load_host_policy
            .as_ref()
            .ok_or_else(|| conflict("load Host policy absent"))?,
    )
}

pub(crate) fn publish(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &JointPrepareRequest,
    record: &SessionRecord,
) -> Result<()> {
    crate::sqlite_candidate::check_startup_decision(tx, a)?;
    check_owner(tx, a)?;
    let mut k = current(tx, a)?;
    if k.state != "loading" || k.blocker.is_some() {
        return Err(conflict("candidate load unavailable"));
    }
    let live = live_id(tx, a)?.ok_or_else(|| conflict("load child missing"))?;
    let cp = k.paired_checkpoint_id.as_deref().unwrap();
    let backing = k.backing_id.as_deref().unwrap();
    let mut branch = None;
    let mut proof = None;
    let mut proof_step = String::new();
    for action in ACTIONS {
        let (n, o) = completed(tx, a, action)?;
        validate_primary(&k, &n, Some(&live))?;
        let j = n.journal.as_ref().unwrap();
        if o.domain_request_id != j.domain_request_id {
            return Err(conflict("load request chain mismatch"));
        }
        let v = o.fresh_view.as_ref().unwrap();
        let id = if j.seq < 4 { backing } else { live.as_str() };
        if v["thinkthreadId"].as_str() != Some(if action == "live_fork" { &live } else { id })
            || v["rootId"] != k.lifecycle_parent_id
            || v["parentId"] != k.lifecycle_parent_id
            || v["needsRecovery"] != false
        {
            return Err(conflict("load fresh identity chain mismatch"));
        }
        match action {
            "restore" => {
                if o.result["kind"] != "restored"
                    || o.result["checkpointId"] != cp
                    || o.result["thinkthreadId"] != backing
                    || o.result["contentRevision"]
                        .as_str()
                        .is_none_or(str::is_empty)
                    || o.result["contentRevision"] != v["contentRevision"]
                    || o.result["resolvedIfContentRevision"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .zip(
                            o.result["contentRevision"]
                                .as_str()
                                .and_then(|s| s.parse::<u64>().ok()),
                        )
                        .is_none_or(|(old, new)| new <= old)
                    || v["restoredFromCheckpointId"] != cp
                    || v["lastRestoreRequestId"] != j.domain_request_id
                    || !v["state"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case("stopped"))
                {
                    return Err(conflict("load restore proof mismatch"));
                }
            }
            "live_fork" => {
                let b = o.result["fsBranchId"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| conflict("load branch missing"))?;
                if o.result["thinkthreadId"] != live
                    || o.result["sourceThinkthreadId"] != backing
                    || o.result["parentThinkthreadId"] != k.lifecycle_parent_id
                    || v["fsBranchId"] != b
                    || v["derivation"]["sourceThinkthreadId"] != backing
                    || !v["state"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case("ready"))
                {
                    return Err(conflict("load derivation chain mismatch"));
                }
                branch = Some(b.to_owned());
            }
            "backing_start" | "live_start" => {
                if o.result["thinkthreadId"] != id
                    || !v["state"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case("running"))
                    || !v["sessionState"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case("ready"))
                {
                    return Err(conflict("load start proof mismatch"));
                }
            }
            "backing_stop" => {
                if !o.result["targets"].as_array().is_some_and(|ts| {
                    ts.iter().any(|t| {
                        t["thinkthreadId"] == backing
                            && ["stopped", "already_stopped"]
                                .contains(&t["status"].as_str().unwrap_or(""))
                    })
                }) || !v["state"]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case("stopped"))
                {
                    return Err(conflict("load stop proof mismatch"));
                }
            }
            "live_capture" => {
                let capture = o
                    .capture
                    .ok_or_else(|| conflict("load capture evidence missing"))?;
                if o.result["kind"] != "created"
                    || o.result["checkpointId"] != capture.checkpoint_id
                    || capture.request_id != j.domain_request_id
                    || capture.source_id != live
                    || capture.source_state != "Running"
                    || capture.branch_id != branch
                    || capture.session_format != k.backing_capture.as_ref().unwrap().session_format
                    || capture.checkpoint_id == cp
                    || capture.checkpoint_id.is_empty()
                    || capture.snapshot_id.is_empty()
                    || capture.session_artifact_digest.is_empty()
                    || capture.content_revision.is_empty()
                {
                    return Err(conflict("load capture chain mismatch"));
                }
                proof = Some(capture.checkpoint_id);
                proof_step = n.step;
            }
            _ => unreachable!(),
        }
    }
    let proof = proof.ok_or_else(|| conflict("load proof absent"))?;
    let branch = branch.ok_or_else(|| conflict("load branch absent"))?;
    for (kind, id) in [
        ("child", live.as_str()),
        ("branch", branch.as_str()),
        ("checkpoint", proof.as_str()),
    ] {
        let good:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4 AND absent=0)",params![a.binding.binding_id,a.generation,kind,id],|r|r.get(0))?;
        if !good {
            return Err(conflict("load publication object ownership missing"));
        }
    }
    let cleanup = JointCleanupItemV1 {
        schema_version: 1,
        cleanup_id: format!("{}/live-proof", a.intent_id),
        origin_intent_id: a.intent_id.clone(),
        origin_step: proof_step,
        binding: a.binding.clone(),
        generation: a.generation,
        root_binding: k.root_binding.clone(),
        root_generation: k.root_generation,
        logical_root_id: k.logical_root_id.clone(),
        native_root_id: k.lifecycle_parent_id.clone(),
        runtime_scope: k.provenance.runtime_scope.clone(),
        resource_kind: "proof_checkpoint".into(),
        native_id: proof,
        allocation_key: "proof".into(),
        reason: "live_proof".into(),
        state: "pending".into(),
        holder_intent_id: None,
        remove_steps: vec![],
        blocker: None,
    };
    tx.execute("INSERT INTO joint_cleanup_items_v1 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'proof_checkpoint',?9,'proof','pending',NULL,?10)",params![cleanup.cleanup_id,a.intent_id,cleanup.origin_step,a.binding.binding_id,a.generation,k.root_binding.binding_id,k.root_generation,cleanup.runtime_scope,cleanup.native_id,encode(&cleanup)?])?;
    tx.execute(
        "INSERT INTO joint_refs VALUES('proof_cleanup',?1,?2)",
        params![cleanup.cleanup_id, k.root_binding.binding_id],
    )?;
    let changed=tx.execute("UPDATE joint_refs SET kind='candidate_live' WHERE kind='candidate_pending' AND public_id=?1 AND binding_id=?2",params![a.binding.binding_id,k.binding.binding_id])?;
    if changed != 1 {
        return Err(conflict("load pending reference changed"));
    }
    tx.execute("UPDATE joint_candidate_allocations_v1 SET kind='live_child' WHERE intent_id=?1 AND allocation_key='live'",[&a.intent_id])?;
    tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released' WHERE intent_id=?1 AND allocation_key='live_peak' OR intent_id=?1 AND kind IN ('active_checkpoint','target_checkpoint')",[&a.intent_id])?;
    tx.execute(
        "UPDATE joint_bindings SET state='active' WHERE id=?1 AND generation=?2",
        params![a.binding.binding_id, a.generation],
    )?;
    let target = host_target(a, r, record, &k, &live, &branch)?;
    crate::sqlite_host::register_host_target_tx(
        tx,
        &target,
        r.load_host_policy
            .as_ref()
            .ok_or_else(|| conflict("load Host policy absent"))?,
    )?;
    k.state = "available".into();
    k.owner_intent_id = None;
    crate::sqlite_candidate::store(tx, &k)
}
pub(crate) fn finish_compensation(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    let mut k = current(tx, a)?;
    if k.blocker.is_some() && k.state != "unavailable" {
        return Err(conflict("load effects remain unconfirmed"));
    }
    tx.execute(
        "DELETE FROM joint_refs WHERE kind='candidate_pending' AND public_id=?1 AND binding_id=?2",
        params![a.binding.binding_id, k.binding.binding_id],
    )?;
    tx.execute(
        "UPDATE joint_candidate_allocations_v1 SET state='released' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    if k.state != "unavailable" {
        k.state = "available".into();
    }
    k.owner_intent_id = None;
    crate::sqlite_candidate::store(tx, &k)
}
