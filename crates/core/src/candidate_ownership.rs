//! Native result identities are checked before any allocation or ownership is attached.
use super::*;

pub(super) fn unblocked(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    let t = token(tx, a)?;
    let blocked: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE root_binding_id=?1 AND status='open' AND blocker_id LIKE 'identity-conflict:%')", [&t.root_binding_id], |r| r.get(0))?;
    require(!blocked, "NativeIdentityConflict: result quarantined")
}

pub(super) fn admit_result(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
    outcome: &JointNativeOutcome,
) -> Result<bool> {
    let t = token(tx, a)?;
    let root = key(&t.root_binding_id);
    let generation = t.binding_generations[&step.target_binding.binding_id];
    let mut collisions = Vec::new();
    let mut kinds = std::collections::BTreeSet::new();
    for object in &outcome.resources {
        let valid = match step.native.method.as_str() {
            "thinkthread.create" => object.kind == "root",
            "thinkthread.fork" => ["child", "branch"].contains(&object.kind.as_str()),
            "checkpoint.create" => object.kind == "checkpoint",
            _ => false,
        };
        require(
            valid && nonempty(&object.id) && kinds.insert(&object.kind),
            "creation returned an unexpected or duplicate object kind",
        )?;
        // Root and Child share the ThinkThread identity domain. Branch and checkpoint
        // IDs are checked across Roots as well, including retained ownership history.
        let rows = tx.prepare("SELECT root_id,kind,native_id,binding_id,generation,absent FROM joint_objects WHERE native_id=?1 AND (kind=?2 OR (kind IN ('root','child') AND ?2 IN ('root','child'))) UNION SELECT l.root_id,l.kind,l.native_id,l.owner_binding_id,l.owner_binding_generation,coalesce(o.absent,0) FROM joint_native_lineage l LEFT JOIN joint_objects o ON o.root_id=l.root_id AND o.kind=l.kind AND o.native_id=l.native_id AND o.binding_id=l.owner_binding_id AND o.generation=l.owner_binding_generation WHERE l.native_id=?1 AND (l.kind=?2 OR (l.kind IN ('root','child') AND ?2 IN ('root','child')))")?
            .query_map(params![object.id, object.kind], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,u64>(4)?,r.get::<_,bool>(5)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for row in rows {
            let original: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_lineage l JOIN joint_candidate_steps c ON c.attempt_id=l.creation_attempt_id JOIN joint_native_steps n USING(intent_id,step),json_each(n.outcome_json,'$.resources') j WHERE l.root_id=?1 AND l.kind=?2 AND l.native_id=?3 AND l.owner_binding_id=?4 AND l.owner_binding_generation=?5 AND c.intent_id=?6 AND c.step=?7 AND n.operation_id=?8 AND json_extract(j.value,'$.kind')=?2 AND json_extract(j.value,'$.id')=?3)", params![row.0,row.1,row.2,row.3,row.4,a.intent_id,step.native.step,step.native.operation_id], |r|r.get(0))?;
            if row.0 != root
                || row.1 != object.kind
                || row.3 != step.target_binding.binding_id
                || row.4 != generation
                || row.5
                || !original
            {
                collisions.push(row);
            }
        }
    }
    for (old_root, kind, id, owner, old_generation, absent) in &collisions {
        let object_key = encode(&(old_root, old_generation, kind, id))?;
        let allocations = tx.prepare("SELECT allocation_id,intent_id,kind,units,state,release_evidence_id FROM joint_resource_allocations WHERE owner_binding_id=?1 AND (object_key=?2 OR allocation_id IN (SELECT claim.allocation_id FROM joint_candidate_allocation_claims claim JOIN joint_candidate_steps c ON c.intent_id=claim.intent_id AND c.step=claim.step JOIN joint_native_steps n ON n.intent_id=c.intent_id AND n.step=c.step JOIN joint_native_lineage l ON l.creation_attempt_id=c.attempt_id,json_each(n.outcome_json,'$.resources') j WHERE l.root_id=?3 AND l.kind=?4 AND l.native_id=?5 AND l.owner_binding_id=?1 AND l.owner_binding_generation=?6 AND json_extract(j.value,'$.kind')=?4 AND json_extract(j.value,'$.id')=?5)) ORDER BY allocation_id")?
            .query_map(params![owner,object_key,old_root,kind,id,old_generation],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,u64>(3)?,r.get::<_,String>(4)?,r.get::<_,Option<String>>(5)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let evidence = serde_json::json!({"kind":"native_identity_conflict","original_uuid":step.native.operation_id,"step":step.native.step,"incoming_binding":step.target_binding.binding_id,"incoming_root":root,"incoming_generation":generation,"existing_root":old_root,"existing_kind":kind,"existing_id":id,"existing_owner":owner,"existing_generation":old_generation,"was_absent":absent,"allocations_before":allocations,"incoming_outcome":outcome});
        let identity = encode(&(
            a.intent_id.as_str(),
            step.native.step.as_str(),
            old_root,
            kind,
            id,
            owner,
            old_generation,
        ))?;
        let blocker = format!("identity-conflict:{}", sha256(identity.as_bytes()));
        tx.execute("INSERT INTO joint_recovery_blockers VALUES(?1,?2,NULL,NULL,?3,?4,?5,?6,'open',NULL) ON CONFLICT(blocker_id) DO NOTHING",params![blocker,t.root_binding_id,a.intent_id,step.attempt_id,step.native.operation_id,encode(&evidence)?])?;
        if *absent {
            // A late result invalidates the release, even if restoring the charge
            // exceeds today's admission limit. It must never become free capacity.
            tx.execute("UPDATE joint_objects SET absent=0 WHERE root_id=?1 AND binding_id=?2 AND generation=?3 AND kind=?4 AND native_id=?5",params![old_root,owner,old_generation,kind,id])?;
            for (allocation, intent, allocation_kind, _, state, _) in &allocations {
                tx.execute("UPDATE joint_resource_allocations SET state=CASE WHEN state='released' THEN 'cleanup_pending' ELSE state END,release_evidence_id=NULL WHERE allocation_id=?1",[allocation])?;
                if state == "released" {
                    tx.execute("UPDATE joint_reservations SET units=(SELECT sum(units) FROM joint_resource_allocations WHERE intent_id=?1 AND kind=?2 AND state!='released'),state='reserved' WHERE intent_id=?1 AND kind=?2",params![intent,allocation_kind])?;
                }
            }
            tx.execute("UPDATE joint_candidate_cleanup_targets SET state='pending',absence_evidence_id=NULL WHERE owner_binding_id=?1 AND object_key=?2",params![owner,object_key])?;
            tx.execute("UPDATE joint_native_observations SET valid=0 WHERE exact_target=?1 AND json_extract(body,'$.target_binding_id')=?2",params![id,owner])?;
            tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='native identity conflict' WHERE target_binding_id=?1 AND (native_child_id=?2 OR native_checkpoint_id=?2)",params![owner,id])?;
            let old_binding: Option<String> = tx
                .query_row(
                    "SELECT root_binding_id FROM joint_binding_roles WHERE binding_id=?1",
                    [owner],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(old_binding) = old_binding {
                tx.execute("INSERT INTO joint_recovery_blockers VALUES(?1,?2,NULL,NULL,?3,?4,?5,?6,'open',NULL) ON CONFLICT(blocker_id) DO NOTHING",params![format!("{blocker}:owner"),old_binding,a.intent_id,step.attempt_id,step.native.operation_id,encode(&evidence)?])?;
            }
        }
    }
    if !collisions.is_empty() {
        return Ok(false);
    }
    unblocked(tx, a)?;
    Ok(true)
}
