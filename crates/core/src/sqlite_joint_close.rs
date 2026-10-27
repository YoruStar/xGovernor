//! Session release preserves independent candidate and proof ownership.
use super::*;

pub(super) fn prepare(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
) -> Result<()> {
    if r.context.operation != "close"
        || r.native.len() != 1
        || r.native[0].method != "joint.close.plan"
    {
        return Ok(());
    }
    if !r.exclusive_root || r.candidate.is_some() || r.candidate_load.is_some() {
        return Err(conflict("close requires an exclusive original Root fence"));
    }
    let objects = tx.prepare("SELECT kind,native_id FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND absent=0")?
        .query_map(params![a.binding.binding_id,a.generation], |v| Ok(JointNativeObject {kind:v.get(0)?,id:v.get(1)?}))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let root = objects.iter().any(|o| o.kind == "root");
    let holds: u64 = tx.query_row(
        "SELECT count(*) FROM joint_refs WHERE binding_id=?1 AND kind!='session'",
        [&a.binding.binding_id],
        |v| v.get(0),
    )?;
    let candidate: bool = if crate::sqlite_candidate::validate_existing(tx)? {
        tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_refs r JOIN joint_candidates_v1 k ON k.binding_id=r.public_id WHERE r.binding_id=?1 AND r.kind='binding' AND k.state!='compensated')",[&a.binding.binding_id],|v|v.get(0))?
    } else {
        false
    };
    let reason = if root && holds > 0 {
        if candidate {
            "candidate_hold"
        } else {
            "cleanup_hold"
        }
    } else {
        "release"
    };
    let targets: Vec<_> = objects
        .into_iter()
        .filter(|o| {
            if root {
                reason == "release"
            } else {
                o.kind == "child" || o.kind == "branch"
            }
        })
        .collect();
    if !root && targets.iter().filter(|o| o.kind == "child").count() != 1 {
        return Err(conflict("close does not own a unique live Child"));
    }
    let outcome = JointNativeOutcome {
        query_attempts: 0,
        observations: vec![],
        state: NativeOperationState::Completed,
        resources: targets,
        payload: serde_json::json!({"reason":reason,"note":r.native[0].params["note"],"blocker":null}),
    };
    tx.execute(
        "UPDATE joint_native_steps SET outcome_json=?1 WHERE intent_id=?2 AND step=?3",
        params![encode(&outcome)?, a.intent_id, r.native[0].step],
    )?;
    Ok(())
}

pub(super) fn finish(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
    at: u64,
) -> Result<bool> {
    let raw:Option<String>=tx.query_row("SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.method')='joint.close.plan'",[&a.intent_id],|v|v.get(0)).optional()?.flatten();
    let Some(raw) = raw else { return Ok(false) };
    let plan: JointNativeOutcome = decode(&raw)?;
    if plan.payload["blocker"].is_string() {
        return Err(conflict("close has a persistent blocker"));
    }
    for object in &plan.resources {
        let absent:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4 AND absent=1)",params![a.binding.binding_id,a.generation,object.kind,object.id],|v|v.get(0))?;
        if !absent {
            return Err(conflict("close object absence is not confirmed"));
        }
    }
    let runtime = &r.source_id;
    let created: String = tx.query_row(
        "SELECT creation_intent FROM joint_bindings WHERE id=?1",
        [&a.binding.binding_id],
        |v| v.get(0),
    )?;
    let body: String = tx.query_row(
        "SELECT body FROM joint_sessions WHERE runtime_id=?1 AND binding_id=?2",
        params![runtime, a.binding.binding_id],
        |v| v.get(0),
    )?;
    let mut record: SessionRecord = decode(&body)?;
    record.status = SessionStatus::Closed;
    record.updated_at_ms = at;
    record.lease = None;
    record.last_error = plan.payload["reason"]
        .as_str()
        .filter(|v| *v != "release")
        .or_else(|| plan.payload["note"].as_str())
        .map(str::to_owned)
        .or(record.last_error);
    let changed = tx.execute(
        "DELETE FROM joint_refs WHERE kind='session' AND public_id=?1 AND binding_id=?2",
        params![runtime, a.binding.binding_id],
    )?;
    if changed != 1 {
        return Err(conflict("close Session reference changed"));
    }
    tx.execute(
        "UPDATE joint_sessions SET status='closed',updated_at_ms=?1,body=?2 WHERE runtime_id=?3",
        params![at, encode(&record)?, runtime],
    )?;
    tx.execute(
        "UPDATE joint_reservations SET state='released' WHERE intent_id=?1 AND kind='session'",
        [&created],
    )?;
    let creation: String = tx.query_row(
        "SELECT request_json FROM joint_operations WHERE id=?1",
        [&created],
        |v| v.get(0),
    )?;
    let creation: JointPrepareRequest = decode(&creation)?;
    if let Some(k) = &creation.candidate_load {
        let changed = tx.execute(
            "DELETE FROM joint_refs WHERE kind='candidate_live' AND public_id=?1 AND binding_id=?2",
            params![a.binding.binding_id, k.binding.binding_id],
        )?;
        if changed != 1 {
            return Err(conflict("loaded close candidate reference changed"));
        }
        let evidence = serde_json::json!({"close_intent":a.intent_id,"objects":plan.resources});
        tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released',release_step=?1,release_evidence_json=?2 WHERE intent_id=?3 AND allocation_key='live' AND kind='live_child'",params![a.intent_id,encode(&evidence)?,created])?;
    }
    let alive:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND absent=0)",params![a.binding.binding_id,a.generation],|v|v.get(0))?;
    if !alive {
        tx.execute(
            "DELETE FROM joint_refs WHERE kind='binding' AND public_id=?1",
            [&a.binding.binding_id],
        )?;
        tx.execute(
            "UPDATE joint_bindings SET state='removed' WHERE id=?1",
            [&a.binding.binding_id],
        )?;
        tx.execute(
            "UPDATE joint_reservations SET state='released' WHERE intent_id=?1",
            [&created],
        )?;
        tx.execute(
            "UPDATE joint_operations SET stage='released' WHERE id=?1",
            [&created],
        )?;
        tx.execute(
            "DELETE FROM joint_workspace_claims WHERE binding_id=?1",
            [&a.binding.binding_id],
        )?;
    } else {
        tx.execute(
            "UPDATE joint_bindings SET state='active' WHERE id=?1",
            [&a.binding.binding_id],
        )?;
    }
    tx.execute(
        "UPDATE joint_operations SET stage='released' WHERE id=?1",
        [&a.intent_id],
    )?;
    release_fences(tx, &a.intent_id)?;
    Ok(true)
}
