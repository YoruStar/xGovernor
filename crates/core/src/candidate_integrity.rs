//! Candidate journal checks shared by dispatch, observation and publication transactions.
use super::*;

pub(super) fn next_order(tx: &Transaction<'_>) -> Result<i64> {
    Ok(tx.query_row("SELECT coalesce(max(max(coalesce(send_order,0),coalesce(result_order,0))),0)+1 FROM joint_candidate_steps",[],|r|r.get(0))?)
}

pub(super) fn require_created_target(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
    kind: &str,
    id: Option<&str>,
) -> Result<()> {
    let owned: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_lineage l JOIN joint_candidate_attempts c ON c.attempt_id=l.creation_attempt_id WHERE c.intent_id=?1 AND c.attempt_id=?2 AND l.owner_binding_id=?3 AND l.kind=?4 AND l.native_id=?5 AND l.owner_binding_generation=?6)",params![a.intent_id,step.attempt_id,step.target_binding.binding_id,kind,id,token(tx,a)?.binding_generations.get(&step.target_binding.binding_id)],|r|r.get(0))?;
    require(
        owned,
        "compensation target was not created by this intent and attempt",
    )
}

fn creation_kind(step: &CandidateNativeStep) -> Option<&'static str> {
    match step.native.method.as_str() {
        "thinkthread.create" => Some("root"),
        "thinkthread.fork" => Some("replica"),
        "checkpoint.create" => Some("checkpoint"),
        _ => None,
    }
}

fn reservation(tx: &Transaction<'_>, intent: &str, kind: &str) -> Result<()> {
    let sums: (u64,u64) = tx.query_row("SELECT coalesce(sum(units),0),coalesce(sum(CASE WHEN state='reserved' THEN units ELSE 0 END),0) FROM joint_resource_allocations WHERE intent_id=?1 AND kind=?2",params![intent,kind],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let aggregate: Option<(u64, String)> = tx
        .query_row(
            "SELECT units,state FROM joint_reservations WHERE intent_id=?1 AND kind=?2",
            params![intent, kind],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    require(
        sums.0 > 0 && sums.0 == sums.1 && aggregate == Some((sums.0, "reserved".into())),
        "ReservationMissingOrReleased: aggregate differs from allocations",
    )
}

pub(super) fn claim_allocation(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
) -> Result<()> {
    let Some(kind) = creation_kind(step) else {
        return Ok(());
    };
    reservation(tx, &a.intent_id, kind)?;
    let row: Option<(String,u32)> = tx.query_row("SELECT allocation_id,units FROM joint_resource_allocations WHERE intent_id=?1 AND owner_binding_id=?2 AND kind=?3 AND class='ordinary' AND state='reserved' AND object_key IS NULL AND allocation_id NOT IN (SELECT allocation_id FROM joint_candidate_allocation_claims) ORDER BY allocation_id LIMIT 1",params![a.intent_id,step.target_binding.binding_id,kind],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (available, units) =
        row.ok_or_else(|| conflict("native send has no available object allocation"))?;
    let id = if units == 1 {
        available.clone()
    } else {
        format!("{available}:claim:{}", step.native.operation_id)
    };
    if units > 1 {
        tx.execute(
            "UPDATE joint_resource_allocations SET units=units-1 WHERE allocation_id=?1",
            [&available],
        )?;
        tx.execute("INSERT INTO joint_resource_allocations SELECT ?1,intent_id,?2,kind,class,1,owner_binding_id,NULL,state,NULL FROM joint_resource_allocations WHERE allocation_id=?3",params![id,step.attempt_id,available])?;
    } else {
        tx.execute(
            "UPDATE joint_resource_allocations SET attempt_id=?1 WHERE allocation_id=?2",
            params![step.attempt_id, id],
        )?;
    }
    tx.execute(
        "INSERT INTO joint_candidate_allocation_claims VALUES(?1,?2,?3)",
        params![id, a.intent_id, step.native.step],
    )?;
    Ok(())
}

// Older journals claimed delivery before allocation associations were introduced.
// Reconciliation may associate existing capacity, but never claim another send.
pub(super) fn recover_legacy_claim(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
    old: &JointNativeOutcome,
    incoming: &JointNativeOutcome,
) -> Result<()> {
    if incoming.state == NativeOperationState::NotSent {
        let recovered: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM joint_candidate_claim_recoveries WHERE intent_id=?1 AND step=?2)",
            params![a.intent_id, step.native.step],
            |r| r.get(0),
        )?;
        require(
            !recovered,
            "recovered uncertain delivery cannot be inferred unsent",
        )?;
    }
    let legacy: bool = tx.query_row(
        "SELECT c.send_order IS NULL AND NOT EXISTS(SELECT 1 FROM joint_candidate_allocation_claims x WHERE x.intent_id=c.intent_id AND x.step=c.step) FROM joint_candidate_steps c WHERE c.intent_id=?1 AND c.step=?2",
        params![a.intent_id, step.native.step], |r| r.get(0),
    )?;
    if !legacy
        || matches!(
            old.state,
            NativeOperationState::Completed
                | NativeOperationState::Failed
                | NativeOperationState::NotSent
        )
    {
        return Ok(());
    }
    require(
        incoming.state != NativeOperationState::NotSent,
        "legacy uncertain delivery cannot be inferred unsent",
    )?;
    let kind = creation_kind(step).ok_or_else(|| conflict("untyped legacy creation"))?;
    reservation(tx, &a.intent_id, kind)?;
    let mut associated = None;
    for object in &old.resources {
        require_created_target(tx, a, step, &object.kind, Some(&object.id))?;
        let key = allocation_key(tx, &step.target_binding.binding_id, object)?;
        let allocations = tx.prepare(
            "SELECT allocation_id,units,state,class,attempt_id FROM joint_resource_allocations WHERE intent_id=?1 AND owner_binding_id=?2 AND kind=?3 AND object_key=?4",
        )?.query_map(params![a.intent_id, step.target_binding.binding_id, kind, key],
            |r| Ok((r.get::<_,String>(0)?,r.get::<_,u64>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        require(
            allocations.len() <= 1,
            "legacy object has ambiguous capacity",
        )?;
        if let Some((id, units, state, class, attempt)) = allocations.into_iter().next() {
            let claimed: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_allocation_claims WHERE allocation_id=?1)",[&id],|r|r.get(0))?;
            require(
                !claimed
                    && units == 1
                    && state == "reserved"
                    && class == "ordinary"
                    && (attempt.is_none() || attempt == step.attempt_id),
                "legacy object allocation is unavailable",
            )?;
            require(
                associated.is_none(),
                "legacy backing has ambiguous allocations",
            )?;
            associated = Some(id);
        }
    }
    let source = if let Some(id) = &associated {
        tx.execute(
            "INSERT INTO joint_candidate_allocation_claims VALUES(?1,?2,?3)",
            params![id, a.intent_id, step.native.step],
        )?;
        tx.execute(
            "UPDATE joint_resource_allocations SET attempt_id=?1 WHERE allocation_id=?2",
            params![step.attempt_id, id],
        )?;
        "legacy_object"
    } else {
        claim_allocation(tx, a, step)?;
        "legacy_reservation"
    };
    tx.execute(
        "INSERT INTO joint_candidate_claim_recoveries SELECT c.intent_id,c.step,c.allocation_id,?1,?2,?3,?4,CAST(strftime('%s','now') AS INTEGER)*1000 FROM joint_candidate_allocation_claims c WHERE c.intent_id=?5 AND c.step=?6",
        params![step.native.operation_id, step.native.digest, source, encode(old)?, a.intent_id, step.native.step],
    )?;
    Ok(())
}

pub(super) fn attach_claimed_resources(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
    outcome: &JointNativeOutcome,
) -> Result<()> {
    let kind = creation_kind(step).ok_or_else(|| conflict("untyped creation effect"))?;
    let claimed: Option<(String,Option<String>)> = tx.query_row("SELECT r.allocation_id,r.object_key FROM joint_candidate_allocation_claims c JOIN joint_resource_allocations r USING(allocation_id) WHERE c.intent_id=?1 AND c.step=?2 AND r.intent_id=c.intent_id AND r.owner_binding_id=?3 AND r.kind=?4 AND r.units=1 AND r.state='reserved'",params![a.intent_id,step.native.step,step.target_binding.binding_id,kind],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if claimed.is_none() && outcome.state == NativeOperationState::NotSent {
        let never_sent: bool=tx.query_row("SELECT c.send_order IS NULL AND n.outcome_json IS NULL FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.step=?2",params![a.intent_id,step.native.step],|r|r.get(0))?;
        require(
            never_sent && outcome.resources.is_empty(),
            "missing claim cannot establish NotSent for an uncertain send",
        )?;
        return Ok(());
    }
    let (allocation, old_key) =
        claimed.ok_or_else(|| conflict("native result has no valid allocation claim"))?;
    if outcome.state == NativeOperationState::NotSent {
        require(
            outcome.resources.is_empty() && old_key.is_none(),
            "not-sent allocation already owns a partial object",
        )?;
        tx.execute(
            "DELETE FROM joint_candidate_allocation_claims WHERE allocation_id=?1",
            [&allocation],
        )?;
        tx.execute(
            "UPDATE joint_resource_allocations SET attempt_id=NULL WHERE allocation_id=?1",
            [&allocation],
        )?;
        return Ok(());
    }
    let mut kinds = std::collections::BTreeSet::new();
    let mut keys = Vec::new();
    for object in &outcome.resources {
        let valid = match kind {
            "root" => object.kind == "root",
            "replica" => ["child", "branch"].contains(&object.kind.as_str()),
            _ => object.kind == "checkpoint",
        };
        require(
            valid && nonempty(&object.id) && kinds.insert(&object.kind),
            "creation returned an unexpected or duplicate object kind",
        )?;
        keys.push(allocation_key(tx, &step.target_binding.binding_id, object)?);
    }
    if let Some(key) = old_key {
        require(
            keys.contains(&key),
            "partial backing lost its allocation member",
        )?;
    } else if let Some(key) = keys.first() {
        tx.execute(
            "UPDATE joint_resource_allocations SET object_key=?1 WHERE allocation_id=?2",
            params![key, allocation],
        )?;
    }
    Ok(())
}

fn native_target(step: &CandidateNativeStep) -> Option<&str> {
    match step.native.method.as_str() {
        "thinkthread.get" | "thinkthread.start" => step.native.params["thinkthreadId"].as_str(),
        "thinkthread.stop" | "thinkthread.remove" => {
            step.native.params["thinkthreadIds"][0].as_str()
        }
        _ => None,
    }
}

pub(super) fn invalidate_observations(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    step: &CandidateNativeStep,
) -> Result<()> {
    if let Some(id) = native_target(step) {
        tx.execute(
            "UPDATE joint_native_observations SET valid=0 WHERE intent_id=?1 AND exact_target=?2",
            params![a.intent_id, id],
        )?;
        if step.native.method != "thinkthread.get" {
            tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='later lifecycle mutation' WHERE intent_id=?1 AND native_child_id=?2",params![a.intent_id,id])?;
        }
    }
    Ok(())
}

fn get_evidence(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    o: &CandidateObservation,
) -> Result<(i64, i64)> {
    let step = read_step(tx, a, &o.original_step)?;
    require(
        step.native.method == "thinkthread.get"
            && step.target_binding.binding_id == o.target_binding_id
            && native_target(&step) == Some(o.native_id.as_str()),
        "observation requires an exact typed get",
    )?;
    let (body,sent,finished): (String,Option<i64>,Option<i64>)=tx.query_row("SELECT n.outcome_json,c.send_order,c.result_order FROM joint_native_steps n JOIN joint_candidate_steps c USING(intent_id,step) WHERE n.intent_id=?1 AND n.step=?2",params![a.intent_id,o.original_step],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let result: JointNativeOutcome = decode(&body)?;
    let view = &result.payload["view"];
    require(
        result.state == NativeOperationState::Completed && sent.is_some() && finished.is_some(),
        "observation get has not completed",
    )?;
    require(
        view["thinkthreadId"] == o.native_id
            && view["rootId"].as_str()
                == native_root(tx, &token(tx, a)?.root_binding_id)?.as_deref()
            && view["parentId"].as_str() == o.native_parent_id.as_deref()
            && view["fsBranchId"].as_str() == o.branch_id.as_deref(),
        "observation get identity differs",
    )?;
    require(
        view["state"]
            .as_str()
            .map(str::to_ascii_lowercase)
            .as_deref()
            == Some(o.state.as_str())
            && o.session_ready
                == view["sessionState"]
                    .as_str()
                    .is_some_and(|state| state.eq_ignore_ascii_case("ready"))
            && view["needsRecovery"].as_bool() == Some(o.needs_recovery),
        "observation state or Ready differs from durable get",
    )?;
    require(
        o.result_digest == CandidateObservation::digest_for_view(view)?,
        "observation result digest differs from durable get",
    )?;
    Ok((sent.unwrap(), finished.unwrap()))
}

fn fresh_at(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    id: &str,
    sent: i64,
    before: Option<i64>,
) -> Result<bool> {
    let newer: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.send_order>?2 AND (?3 IS NULL OR c.send_order<?3) AND ((json_extract(n.intent_json,'$.method') IN ('thinkthread.get','thinkthread.start') AND json_extract(n.intent_json,'$.params.thinkthreadId')=?4) OR (json_extract(n.intent_json,'$.method') IN ('thinkthread.stop','thinkthread.remove') AND json_extract(n.intent_json,'$.params.thinkthreadIds[0]')=?4)))",params![a.intent_id,sent,before,id],|r|r.get(0))?;
    // A get overlapping an earlier mutation cannot establish its settled state.
    // Terminal legacy rows without ordering predate every newly ordered get;
    // later reconciliation always writes result_order before it can be reused.
    let overlapping: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND n.outcome_json IS NOT NULL AND (?3 IS NULL OR coalesce(c.send_order,0)<?3) AND (json_extract(n.outcome_json,'$.state') NOT IN ('completed','failed','not_sent') OR c.result_order>=?2) AND ((json_extract(n.intent_json,'$.method')='thinkthread.start' AND json_extract(n.intent_json,'$.params.thinkthreadId')=?4) OR (json_extract(n.intent_json,'$.method') IN ('thinkthread.stop','thinkthread.remove') AND json_extract(n.intent_json,'$.params.thinkthreadIds[0]')=?4)))",
        params![a.intent_id, sent, before, id], |r| r.get(0),
    )?;
    Ok(!newer && !overlapping)
}

pub(super) fn record_observation(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    o: CandidateObservation,
) -> Result<()> {
    let t = check(tx, a)?;
    require(
        t.binding_generations.contains_key(&o.target_binding_id) && o.root_runtime_generation == 1,
        "observation generation differs",
    )?;
    require(
        object_owned(
            tx,
            &o.target_binding_id,
            if o.target_binding_id == t.root_binding_id {
                "root"
            } else {
                "child"
            },
            &o.native_id,
        )?,
        "observation object is not owned",
    )?;
    let (sent, _) = get_evidence(tx, a, &o)?;
    if let Some(old) = tx
        .query_row(
            "SELECT body FROM joint_native_observations WHERE observation_id=?1",
            [&o.observation_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        require(old == encode(&o)?, "observation identity changed")?;
        return Ok(());
    }
    require(
        fresh_at(tx, a, &o.native_id, sent, None)?,
        "observation get was superseded",
    )?;
    if o.target_binding_id != t.root_binding_id {
        require(
            o.branch_id.is_some(),
            "Child observation lacks a private branch",
        )?;
        let paired: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps n JOIN joint_candidate_steps c USING(intent_id,step) WHERE c.target_binding_id=?1 AND json_extract(n.intent_json,'$.method')='thinkthread.fork' AND EXISTS(SELECT 1 FROM json_each(n.outcome_json,'$.resources') WHERE json_extract(value,'$.kind')='child' AND json_extract(value,'$.id')=?2) AND EXISTS(SELECT 1 FROM json_each(n.outcome_json,'$.resources') WHERE json_extract(value,'$.kind')='branch' AND json_extract(value,'$.id')=?3))",params![o.target_binding_id,o.native_id,o.branch_id],|r|r.get(0))?;
        require(paired, "Child observation branch is not paired")?;
    }
    let native = read_step(tx, a, &o.original_step)?.native;
    tx.execute(
        "UPDATE joint_native_observations SET valid=0 WHERE intent_id=?1 AND exact_target=?2",
        params![a.intent_id, o.native_id],
    )?;
    tx.execute("INSERT INTO joint_native_observations(observation_id,intent_id,attempt_id,method,exact_target,original_uuid,root_runtime_generation,fence_token_digest,observed_state,session_ready,needs_recovery,result_digest,observed_at_ms,settlement_evidence_digest,body,valid,get_step,get_order) VALUES(?1,?2,?3,'thinkthread.get',?4,?5,?6,?7,?8,?9,?10,?11,CAST(strftime('%s','now') AS INTEGER)*1000,NULL,?12,1,?13,?14)",params![o.observation_id,a.intent_id,t.active_attempt_id,o.native_id,native.operation_id,o.root_runtime_generation,sha256(encode(&t)?.as_bytes()),o.state,o.session_ready,o.needs_recovery,o.result_digest,encode(&o)?,o.original_step,sent])?;
    tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='conflicting later observation' WHERE intent_id=?1 AND native_child_id=?2 AND (?3=1 OR (stop_observation IS NOT NULL AND ?4!='stopped') OR (stop_observation IS NULL AND (?4!='running' OR ?5=0)))",params![a.intent_id,o.native_id,o.needs_recovery,o.state,o.session_ready])?;
    if o.needs_recovery {
        let blocker = format!("observation:{}", o.observation_id);
        tx.execute("INSERT INTO joint_recovery_blockers VALUES(?1,?2,NULL,NULL,?3,?4,?5,'native needs_recovery','open',NULL)",params![blocker,t.root_binding_id,a.intent_id,t.active_attempt_id,native.operation_id])?;
        if o.target_binding_id == t.root_binding_id {
            tx.execute(
                "INSERT OR IGNORE INTO joint_root_failure_observations VALUES(?1,?2,?3,?4)",
                params![
                    native.operation_id,
                    t.root_binding_id,
                    o.root_runtime_generation,
                    o.result_digest
                ],
            )?;
        }
    }
    Ok(())
}

pub(super) fn observation(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    id: &str,
    target: &str,
    state: &str,
    before: Option<i64>,
) -> Result<CandidateObservation> {
    let row: Option<(String,bool)>=tx.query_row("SELECT body,valid FROM joint_native_observations WHERE observation_id=?1 AND intent_id=?2",params![id,a.intent_id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (body, valid) = row.ok_or_else(|| conflict("MissingEvidence: lifecycle observation"))?;
    let o: CandidateObservation = decode(&body)?;
    let (sent, finished) = get_evidence(tx, a, &o)?;
    require(
        o.native_id == target
            && o.state == state
            && !o.needs_recovery
            && (state != "running" || o.session_ready),
        "InvalidEvidence: lifecycle observation",
    )?;
    require(
        (before.is_some() || valid)
            && before.is_none_or(|limit| finished < limit)
            && fresh_at(tx, a, target, sent, before)?,
        "InvalidEvidence: superseded lifecycle observation",
    )?;
    Ok(o)
}

pub(super) fn validate_pair_order(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    e: &CandidatePairEvidence,
) -> Result<()> {
    let capture = read_step(tx, a, &e.capture_step)?;
    require(
        capture
            .source_binding
            .as_ref()
            .unwrap_or(&capture.target_binding)
            .binding_id
            == e.target_binding_id,
        "capture source binding differs from pair",
    )?;
    if let Some(stopped) = &e.stop_observation_id {
        let stop_get = observation(tx, a, stopped, &e.native_child_id, "stopped", None)?;
        require(
            stop_get.target_binding_id == e.target_binding_id
                && stop_get.branch_id.as_deref() == Some(e.branch_id.as_str()),
            "paired stopped identity differs",
        )?;
        let ordered: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND json_extract(n.intent_json,'$.method')='thinkthread.stop' AND json_extract(n.intent_json,'$.params.thinkthreadIds[0]')=?2 AND json_extract(n.outcome_json,'$.state')='completed' AND c.send_order>(SELECT result_order FROM joint_candidate_steps WHERE intent_id=?1 AND step=?3) AND c.result_order<(SELECT send_order FROM joint_candidate_steps WHERE intent_id=?1 AND step=?4))",params![a.intent_id,e.native_child_id,e.capture_step,stop_get.original_step],|r|r.get(0))?;
        require(
            ordered,
            "paired stop requires capture, ordinary stop, then exact get",
        )?;
    }
    Ok(())
}

pub(super) fn validate_publication_allocations(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &CandidatePrepareRequest,
) -> Result<()> {
    let mut expected = BTreeMap::<(String, String), u64>::new();
    for v in &r.allocations {
        *expected
            .entry((v.owner_binding_id.clone(), v.kind.clone()))
            .or_default() += u64::from(v.units);
    }
    let rows=tx.prepare("SELECT owner_binding_id,kind,units,state,class FROM joint_resource_allocations WHERE intent_id=?1")?.query_map([&a.intent_id],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,u64>(2)?,row.get::<_,String>(3)?,row.get::<_,String>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut actual = BTreeMap::new();
    for (owner, kind, units, state, class) in rows {
        require(
            units > 0 && state == "reserved" && class == "ordinary",
            "ReservationMissingOrReleased: invalid allocation",
        )?;
        *actual.entry((owner, kind)).or_insert(0u64) += units;
    }
    require(
        actual == expected,
        "ReservationMissingOrReleased: owner, kind or units differ",
    )?;
    let mut kinds = std::collections::BTreeSet::new();
    for (_, kind) in expected.keys() {
        kinds.insert(kind);
    }
    for kind in &kinds {
        reservation(tx, &a.intent_id, kind)?;
    }
    let count: usize = tx.query_row(
        "SELECT count(*) FROM joint_reservations WHERE intent_id=?1",
        [&a.intent_id],
        |row| row.get(0),
    )?;
    require(
        count == kinds.len(),
        "ReservationMissingOrReleased: unexpected aggregate",
    )?;
    let (public_kind, public_id, budget_kind) = if r.kind == CandidateOperationKind::Open {
        (
            "public_session",
            r.context.target_runtime_id.as_deref(),
            "session",
        )
    } else {
        (
            "public_checkpoint",
            r.context.checkpoint_id.as_deref(),
            "checkpoint",
        )
    };
    let key = allocation_key(
        tx,
        &a.binding.binding_id,
        &JointNativeObject {
            kind: public_kind.into(),
            id: public_id
                .ok_or_else(|| conflict("public allocation identity missing"))?
                .into(),
        },
    )?;
    let public: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_resource_allocations WHERE intent_id=?1 AND owner_binding_id=?2 AND kind=?3 AND object_key=?4 AND units=1 AND state='reserved')",params![a.intent_id,a.binding.binding_id,budget_kind,key],|row|row.get(0))?;
    require(
        public,
        "ReservationMissingOrReleased: public metadata allocation",
    )?;
    let objects=tx.prepare("SELECT o.binding_id,o.kind,o.native_id,o.generation FROM joint_objects o JOIN joint_bindings b ON b.id=o.binding_id WHERE b.creation_intent=?1 AND o.absent=0")?.query_map([&a.intent_id],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,u64>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (binding, kind, id, generation) in objects {
        require(
            token(tx, a)?.binding_generations.get(&binding) == Some(&generation),
            "GenerationMismatch: native allocation owner",
        )?;
        let lineage: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_lineage l JOIN joint_candidate_attempts p ON p.attempt_id=l.creation_attempt_id WHERE p.intent_id=?1 AND l.owner_binding_id=?2 AND l.kind=?3 AND l.native_id=?4 AND l.owner_binding_generation=?5)",params![a.intent_id,binding,kind,id,generation],|row|row.get(0))?;
        require(lineage, "ReservationMissingOrReleased: native lineage")?;
        let budget = match kind.as_str() {
            "root" => "root",
            "child" | "branch" => "replica",
            "checkpoint" => "checkpoint",
            _ => return Err(conflict("untyped publication object")),
        };
        let row: Option<(String,String)>=tx.query_row("SELECT n.outcome_json,r.object_key FROM joint_candidate_allocation_claims c JOIN joint_native_steps n USING(intent_id,step) JOIN joint_resource_allocations r USING(allocation_id) JOIN joint_candidate_steps s USING(intent_id,step) WHERE c.intent_id=?1 AND s.target_binding_id=?2 AND r.owner_binding_id=?2 AND r.intent_id=?1 AND r.kind=?3 AND r.units=1 AND r.state='reserved' AND EXISTS(SELECT 1 FROM json_each(n.outcome_json,'$.resources') WHERE json_extract(value,'$.kind')=?4 AND json_extract(value,'$.id')=?5)",params![a.intent_id,binding,budget,kind,id],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
        let (body, key) =
            row.ok_or_else(|| conflict("ReservationMissingOrReleased: native backing allocation"))?;
        let result: JointNativeOutcome = decode(&body)?;
        let members = result
            .resources
            .iter()
            .map(|object| allocation_key(tx, &binding, object))
            .collect::<Result<Vec<_>>>()?;
        require(
            members.contains(&key),
            "ReservationMissingOrReleased: backing members differ",
        )?;
    }
    Ok(())
}

pub(super) fn validate_failure_attribution(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    failure: &CandidateFailureConfirmation,
    o: &CandidateObservation,
) -> Result<()> {
    let t = token(tx, a)?;
    let (observed_order, _) = get_evidence(tx, a, o)?;
    let get = read_step(tx, a, &o.original_step)?;
    if failure.original_uuid == get.native.operation_id {
        return Ok(());
    }
    let root_event: Option<(String,u64,String)>=tx.query_row("SELECT root_binding_id,runtime_generation,evidence_digest FROM joint_root_failure_observations WHERE observation_uuid=?1",[&failure.original_uuid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    if let Some((root, generation, digest)) = root_event {
        let known: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_observations o JOIN joint_candidate_intents i USING(intent_id) JOIN joint_candidate_fence_tokens t USING(intent_id) WHERE o.original_uuid=?1 AND o.needs_recovery=1 AND o.root_runtime_generation=?2 AND o.result_digest=?3 AND json_extract(t.body,'$.root_binding_id')=?4 AND o.exact_target=(SELECT native_root_id FROM joint_root_state WHERE root_binding_id=?4) AND o.get_order<=?5)",params![failure.original_uuid,generation,digest,root,observed_order],|r|r.get(0))?;
        require(
            root == t.root_binding_id && generation == o.root_runtime_generation && known,
            "failure Root event does not match this observation",
        )?;
        return Ok(());
    }
    let rows=tx.prepare("SELECT c.body,n.outcome_json,c.send_order FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.send_order<?2 ORDER BY c.send_order DESC")?.query_map(params![a.intent_id,observed_order],|row|Ok((row.get::<_,String>(0)?,row.get::<_,Option<String>>(1)?,row.get::<_,i64>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (body, result, _) in rows {
        let step: CandidateNativeStep = decode(&body)?;
        if step.native.method == "thinkthread.get" || step.native.method == "checkpoint.get" {
            continue;
        }
        let result = result
            .as_deref()
            .map(decode::<JointNativeOutcome>)
            .transpose()?;
        if result
            .as_ref()
            .is_some_and(|v| v.state == NativeOperationState::NotSent)
        {
            continue;
        }
        let target = native_target(&step).or_else(|| {
            if step.native.method == "checkpoint.create" {
                step.native.params["thinkthreadId"].as_str()
            } else {
                None
            }
        });
        let created = result.as_ref().is_some_and(|v| {
            v.resources
                .iter()
                .any(|r| r.kind == "child" && r.id == o.native_id)
        });
        if target == Some(o.native_id.as_str()) || created {
            require(
                step.native.operation_id == failure.original_uuid
                    && result.is_some_and(|v| {
                        matches!(
                            v.state,
                            NativeOperationState::Completed
                                | NativeOperationState::Failed
                                | NativeOperationState::NeedsRecovery
                        )
                    }),
                "failure UUID is not the corresponding settled mutation",
            )?;
            return Ok(());
        }
    }
    Err(conflict(
        "failure UUID is unrelated to the confirming observation",
    ))
}
