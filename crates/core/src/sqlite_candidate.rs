//! Candidate ownership transactions share the public repository connection.
use super::*;
use crate::candidate_store::*;
use crate::{JointBinding, JointOperationContext};
use std::collections::BTreeMap;

#[path = "candidate_integrity.rs"]
mod integrity;
#[path = "candidate_ownership.rs"]
mod ownership;
use crate::candidate_store::fingerprint::{parameter_digest, sha256};

const SCHEMA: &str = include_str!("candidate_schema.sql");
const MIGRATION_ID: &str = "candidate-ownership-v1";

#[cfg(test)]
#[path = "candidate_store_tests.rs"]
mod tests;

pub(super) fn init(conn: &Connection) -> rusqlite::Result<()> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute_batch(
        &SCHEMA
            .split_once(';')
            .ok_or(rusqlite::Error::InvalidQuery)?
            .0
            .replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1),
    )?;
    migrate(&tx)?;
    tx.commit()
}

fn migrate(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let migrations = [
        (
            1,
            MIGRATION_ID,
            SCHEMA,
            SCHEMA
                .split_once(';')
                .ok_or(rusqlite::Error::InvalidQuery)?
                .1,
        ),
        (
            2,
            "candidate-integrity-v2",
            include_str!("candidate_integrity.sql"),
            include_str!("candidate_integrity.sql"),
        ),
        (
            3,
            "candidate-reconciliation-v3",
            include_str!("candidate_reconciliation.sql"),
            include_str!("candidate_reconciliation.sql"),
        ),
        (
            4,
            "candidate-parameters-v4",
            include_str!("candidate_parameters.sql"),
            include_str!("candidate_parameters.sql"),
        ),
        (
            5,
            "candidate-turn-targets-v5",
            include_str!("candidate_turns.sql"),
            include_str!("candidate_turns.sql"),
        ),
    ];
    let stored = tx
        .prepare("SELECT version,name,checksum FROM joint_schema_migrations ORDER BY version")?
        .query_map([], |r| {
            Ok((
                r.get::<_, usize>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if stored.len() > migrations.len() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    for (i, row) in stored.iter().enumerate() {
        let (version, name, content, _) = migrations[i];
        if row != &(version, name.into(), sha256(content.as_bytes())) {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    for (version, name, content, sql) in &migrations[stored.len()..] {
        tx.execute_batch(sql)?;
        if *version == 4 {
            let rows = tx
                .prepare("SELECT intent_id,step,body FROM joint_candidate_steps")?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (intent, step, body) in rows {
                let step_body: CandidateNativeStep =
                    serde_json::from_str(&body).map_err(|_| rusqlite::Error::InvalidQuery)?;
                let digest = parameter_digest(&step_body.native.params)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                tx.execute("UPDATE joint_candidate_steps SET request_digest=?1 WHERE intent_id=?2 AND step=?3",params![digest,intent,step])?;
            }
        }
        tx.execute("INSERT INTO joint_schema_migrations VALUES(?1,?2,?3,CAST(strftime('%s','now') AS INTEGER)*1000)",params![*version as i64,name,sha256(content.as_bytes())])?;
    }
    Ok(())
}

pub(super) fn owns(a: &JointAdmission) -> bool {
    a.binding.owner_kind == CANDIDATE_OWNER_KIND
}

fn key(root: &str) -> String {
    format!("root-binding:{root}")
}

fn require(condition: bool, reason: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(conflict(reason))
    }
}

fn read_request(tx: &Transaction<'_>, id: &str) -> Result<CandidatePrepareRequest> {
    let body: String = tx.query_row(
        "SELECT request_json FROM joint_candidate_intents WHERE intent_id=?1",
        [id],
        |r| r.get(0),
    )?;
    decode(&body)
}

fn token(tx: &Transaction<'_>, a: &JointAdmission) -> Result<CandidateAdmission> {
    let body: String = tx.query_row(
        "SELECT body FROM joint_candidate_fence_tokens WHERE intent_id=?1",
        [&a.intent_id],
        |r| r.get(0),
    )?;
    let token: CandidateAdmission = decode(&body)?;
    require(token.joint == *a, "candidate admission token mismatch")?;
    Ok(token)
}

fn check(tx: &Transaction<'_>, a: &JointAdmission) -> Result<CandidateAdmission> {
    ownership::unblocked(tx, a)?;
    check_fenced(tx, a)
}

fn check_fenced(tx: &Transaction<'_>, a: &JointAdmission) -> Result<CandidateAdmission> {
    let t = token(tx, a)?;
    let (stage, delegated): (String, Option<String>) = tx.query_row(
        "SELECT state,delegated_by FROM joint_candidate_intents WHERE intent_id=?1",
        [&a.intent_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    require(
        ![
            "suspended_waiting_dependency",
            "released",
            "compensated",
            "published",
        ]
        .contains(&stage.as_str()),
        "candidate intent is not executable",
    )?;
    let holder = delegated.as_deref().unwrap_or(&a.intent_id);
    if let Some(parent) = delegated.as_ref() {
        let stage: String = tx.query_row(
            "SELECT state FROM joint_candidate_intents WHERE intent_id=?1",
            [parent],
            |r| r.get(0),
        )?;
        require(
            ![
                "unknown",
                "blocked",
                "suspended_waiting_dependency",
                "compensated",
                "released",
            ]
            .contains(&stage.as_str()),
            "delegating intent is blocked",
        )?;
    }
    let (epoch, owner): (u64, Option<String>) = tx.query_row(
        "SELECT epoch,holder FROM joint_fences WHERE kind='root' AND id=?1",
        [key(&t.root_binding_id)],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    require(
        epoch == a.root_epoch && owner.as_deref() == Some(holder),
        "candidate Root fence changed",
    )?;
    for (binding, generation) in &t.binding_generations {
        let (g, state): (u64, String) = tx.query_row(
            "SELECT generation,state FROM joint_bindings WHERE id=?1",
            [binding],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        require(
            g == *generation && state != "removed",
            "candidate binding generation changed",
        )?;
    }
    for (source, epoch) in &t.source_epochs {
        let row: (u64, Option<String>) = tx.query_row(
            "SELECT epoch,holder FROM joint_fences WHERE kind='source' AND id=?1",
            [source],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        require(
            row.0 == *epoch && row.1.as_deref() == Some(holder),
            "candidate source fence changed",
        )?;
    }
    if let Some(epoch) = t.k_epoch {
        let row: (u64, Option<String>) = tx.query_row(
            "SELECT epoch,holder FROM joint_fences WHERE kind='candidate' AND id=?1",
            [&a.binding.binding_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        require(
            row.0 == epoch && row.1.as_deref() == Some(holder),
            "candidate K fence changed",
        )?;
    }
    Ok(t)
}

fn take_fence(
    tx: &Transaction<'_>,
    kind: &str,
    id: &str,
    root: &str,
    tenant: &str,
    holder: &str,
) -> Result<u64> {
    if kind == "root" {
        let busy: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM joint_fences WHERE root_id=?1 AND holder IS NOT NULL)",
            [root],
            |row| row.get(0),
        )?;
        require(!busy, "candidate Root has active writers")?;
    }
    tx.execute(
        "INSERT OR IGNORE INTO joint_fences VALUES(?1,?2,?3,?4,0,NULL)",
        params![kind, id, root, tenant],
    )?;
    let (owner, old): (String, Option<String>) = tx.query_row(
        "SELECT tenant_key,holder FROM joint_fences WHERE kind=?1 AND id=?2",
        params![kind, id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    require(
        owner == tenant && old.is_none(),
        "candidate resource is fenced",
    )?;
    tx.execute(
        "UPDATE joint_fences SET epoch=epoch+1,holder=?1 WHERE kind=?2 AND id=?3",
        params![holder, kind, id],
    )?;
    Ok(tx.query_row(
        "SELECT epoch FROM joint_fences WHERE kind=?1 AND id=?2",
        params![kind, id],
        |r| r.get(0),
    )?)
}

fn store_token(tx: &Transaction<'_>, t: &CandidateAdmission) -> Result<()> {
    tx.execute("INSERT INTO joint_candidate_fence_tokens VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(intent_id) DO UPDATE SET root_epoch=excluded.root_epoch,k_epoch=excluded.k_epoch,binding_generations=excluded.binding_generations,source_epochs=excluded.source_epochs,active_attempt_id=excluded.active_attempt_id,body=excluded.body",
        params![t.joint.intent_id,t.joint.root_epoch,t.k_epoch,t.joint.generation,encode(&t.binding_generations)?,encode(&t.source_epochs)?,t.active_attempt_id,encode(t)?])?;
    Ok(())
}

fn binding_matches(
    tx: &Transaction<'_>,
    b: &JointBinding,
    c: &JointOperationContext,
    root: &str,
) -> Result<u64> {
    b.validate()?;
    let (owner,revision,tenant,kind,stored_root,g,state): (String,String,String,String,String,u64,String) = tx.query_row(
        "SELECT owner_kind,revision,tenant_key,runtime_kind,root_id,generation,state FROM joint_bindings WHERE id=?1", [&b.binding_id],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)),
    )?;
    require(
        owner == CANDIDATE_OWNER_KIND
            && owner == b.owner_kind
            && revision == c.configuration_revision
            && revision == b.configuration_revision
            && tenant == tenant_key(c.tenant_id.as_deref())
            && kind == c.runtime_kind
            && stored_root == root
            && state == "active",
        "candidate foreign or inactive binding",
    )?;
    Ok(g)
}

fn insert_binding(
    tx: &Transaction<'_>,
    b: &JointBinding,
    c: &JointOperationContext,
    root: &str,
    role: &str,
    root_binding: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO joint_bindings VALUES(?1,?2,?3,?4,?5,?6,1,'prepared',?7,NULL)",
        params![
            b.binding_id,
            b.owner_kind,
            b.configuration_revision,
            c.runtime_kind,
            tenant_key(c.tenant_id.as_deref()),
            root,
            c.intent_id
        ],
    )?;
    tx.execute(
        "INSERT INTO joint_binding_roles VALUES(?1,1,?2,?3)",
        params![b.binding_id, role, root_binding],
    )?;
    Ok(())
}

fn allocate(
    tx: &Transaction<'_>,
    r: &CandidatePrepareRequest,
    budget: &JointBudgetPolicy,
) -> Result<()> {
    let mut sums = BTreeMap::<String, u64>::new();
    for allocation in &r.allocations {
        require(
            allocation.units > 0 && nonempty(&allocation.allocation_id),
            "invalid candidate allocation",
        )?;
        require(
            [&r.binding.binding_id, &r.root_binding.binding_id]
                .contains(&&allocation.owner_binding_id),
            "foreign allocation owner",
        )?;
        require(
            v_owner_matches(r, allocation),
            "allocation kind has the wrong owner",
        )?;
        require(
            allocation.object.is_none(),
            "new admission cannot claim existing objects",
        )?;
        *sums.entry(allocation.kind.clone()).or_default() += u64::from(allocation.units);
    }
    let required = match r.kind {
        CandidateOperationKind::Open => {
            vec![("session", 1), ("root", 1), ("replica", 1), ("disk", 1)]
        }
        CandidateOperationKind::Save => vec![
            ("checkpoint", u64::from(r.policy.target_replicas) + 2),
            ("replica", u64::from(r.policy.target_replicas)),
            ("disk", 1),
        ],
        _ => return Err(conflict("candidate resource lifecycle is not implemented")),
    };
    for (kind, units) in required {
        require(
            sums.get(kind).is_some_and(|v| *v >= units),
            "candidate peak reservation is incomplete",
        )?;
    }
    for (kind, units) in &sums {
        let b = budget.get(kind).copied().unwrap_or_default();
        let mut used: u64 = tx.query_row("SELECT coalesce(sum(r.units),0) FROM joint_reservations r JOIN joint_operations o ON o.id=r.intent_id WHERE o.tenant_key=?1 AND r.kind=?2 AND r.state!='released'", params![tenant_key(r.context.tenant_id.as_deref()),kind], |row| row.get(0))?;
        if kind == "session" {
            let legacy: u64 = tx.query_row("SELECT count(*) FROM sessions WHERE tenant_id IS ?1 AND status IN ('opening','idle','running','paused')", [r.context.tenant_id.as_deref()], |row| row.get(0))?;
            used += legacy;
        }
        let mut limit = b.total - b.recovery_reserve;
        if kind == "session" && r.context.actor_role == crate::Role::Tenant {
            if let Some(maximum) = r.context.quota.max_sessions {
                limit = limit.min(maximum);
            }
        }
        if used + units > u64::from(limit) {
            return Err(SessionDomainError::QuotaExceeded {
                scope: format!("joint_{kind}"),
                limit,
            }
            .into());
        }
        tx.execute(
            "INSERT INTO joint_reservations VALUES(?1,?2,?3,'reserved')",
            params![r.context.intent_id, kind, units],
        )?;
    }
    for v in &r.allocations {
        tx.execute("INSERT INTO joint_resource_allocations VALUES(?1,?2,NULL,?3,'ordinary',?4,?5,NULL,'reserved',NULL)", params![v.allocation_id,r.context.intent_id,v.kind,v.units,v.owner_binding_id])?;
    }
    Ok(())
}

fn v_owner_matches(r: &CandidatePrepareRequest, v: &CandidateAllocation) -> bool {
    match v.kind.as_str() {
        "root" => v.owner_binding_id == r.root_binding.binding_id,
        "session" | "replica" | "checkpoint" => v.owner_binding_id == r.binding.binding_id,
        _ => true,
    }
}

fn native_root(tx: &Transaction<'_>, root: &str) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT native_root_id FROM joint_root_state WHERE root_binding_id=?1",
        [root],
        |r| r.get(0),
    )?)
}

fn object_owned(tx: &Transaction<'_>, binding: &str, kind: &str, id: &str) -> Result<bool> {
    Ok(tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND kind=?2 AND native_id=?3 AND absent=0)", params![binding,kind,id], |r| r.get(0))?)
}

fn allocation_key(
    tx: &Transaction<'_>,
    binding: &str,
    object: &JointNativeObject,
) -> Result<String> {
    let (root, generation): (String, u64) = tx.query_row(
        "SELECT root_id,generation FROM joint_bindings WHERE id=?1",
        [binding],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    encode(&(root, generation, object.kind.as_str(), object.id.as_str()))
}

fn authorize(tx: &Transaction<'_>, a: &JointAdmission, step: &CandidateNativeStep) -> Result<()> {
    let t = check(tx, a)?;
    let request = read_request(tx, &a.intent_id)?;
    let blocked: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE root_binding_id=?1 AND status='open')", [&t.root_binding_id], |row|row.get(0))?;
    require(
        !blocked || ["thinkthread.get", "checkpoint.get"].contains(&step.native.method.as_str()),
        "candidate Root recovery is blocked",
    )?;
    let target = &step.target_binding;
    require(
        target.owner_kind == CANDIDATE_OWNER_KIND
            && target.configuration_revision == a.binding.configuration_revision
            && t.binding_generations.contains_key(&target.binding_id),
        "foreign candidate target binding",
    )?;
    let p = &step.native.params;
    let state: String = tx.query_row(
        "SELECT state FROM joint_candidate_intents WHERE intent_id=?1",
        [&a.intent_id],
        |row| row.get(0),
    )?;
    require(
        !["blocked", "unknown"].contains(&state.as_str())
            || ["thinkthread.get", "checkpoint.get"].contains(&step.native.method.as_str()),
        "candidate intent is blocked",
    )?;
    if request.kind == CandidateOperationKind::Cleanup {
        let body: String = tx.query_row(
            "SELECT body FROM joint_candidate_cleanup_plans WHERE cleanup_intent_id=?1",
            [&a.intent_id],
            |row| row.get(0),
        )?;
        let plan: CandidateCleanupPlan = decode(&body)?;
        require(
            ["checkpoint.get", "checkpoint.remove"].contains(&step.native.method.as_str())
                && plan.targets.iter().any(|v| {
                    v.owner_binding_id == target.binding_id
                        && v.object.kind == "checkpoint"
                        && Some(v.object.id.as_str()) == p["checkpointId"].as_str()
                }),
            "cleanup target is outside its durable plan",
        )?;
    }
    let effect_matches = match step.native.method.as_str() {
        "thinkthread.create" | "thinkthread.fork" | "checkpoint.create" => {
            step.native.effect == NativeEffect::Create
        }
        "thinkthread.start" | "thinkthread.stop" => step.native.effect == NativeEffect::Mutate,
        "thinkthread.remove" | "checkpoint.remove" => step.native.effect == NativeEffect::Remove,
        "thinkthread.get" | "checkpoint.get" => matches!(
            step.native.effect,
            NativeEffect::Mutate | NativeEffect::ObserveAbsence
        ),
        _ => false,
    };
    require(effect_matches, "candidate native effect mismatch")?;
    let root = native_root(tx, &t.root_binding_id)?;
    let source = step.source_binding.as_ref().unwrap_or(target);
    require(
        source.owner_kind == target.owner_kind
            && source.configuration_revision == target.configuration_revision
            && t.binding_generations.contains_key(&source.binding_id),
        "foreign candidate source binding",
    )?;
    let source_id = match step.native.method.as_str() {
        "thinkthread.create" => {
            require(
                request.kind == CandidateOperationKind::Open
                    && target.binding_id == t.root_binding_id
                    && step.native.effect == NativeEffect::Create
                            && step.native.params == request.native.params
                            && root.is_none(),
                "Root creation is not bootstrap-owned",
            )?;
            return Ok(());
        }
        "thinkthread.fork" => {
            require(
                step.native.effect == NativeEffect::Create
                    && p["fs"] == "private"
                    && target.binding_id != t.root_binding_id
                    && p["parentThinkthreadId"].as_str() == root.as_deref(),
                "private fork parent or effect mismatch",
            )?;
            p["sourceThinkthreadId"].as_str()
        }
        "thinkthread.start" | "thinkthread.get" => p["thinkthreadId"].as_str(),
        "thinkthread.stop" | "thinkthread.remove" => {
            require(
                p["force"] == false && p["thinkthreadIds"].as_array().is_some_and(|v| v.len() == 1),
                "candidate batches must be exact and non-force",
            )?;
            require(
                step.native.method != "thinkthread.remove"
                    || step.native.compensation
                    || request.kind == CandidateOperationKind::Cleanup,
                "candidate removal is not authorized",
            )?;
            if step.native.compensation {
                integrity::require_created_target(tx,a,step,if target.binding_id==t.root_binding_id {"root"} else {"child"},p["thinkthreadIds"][0].as_str())?;
            }
            if p["thinkthreadIds"][0].as_str()==root.as_deref() {
                let children: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE root_id=?1 AND kind!='root' AND absent=0)", [key(&t.root_binding_id)], |row|row.get(0))?;
                require(request.kind==CandidateOperationKind::Open && step.native.compensation && !children,"Root teardown cannot replace local compensation")?;
            }
            if step.native.method == "thinkthread.remove" {
                let id = p["thinkthreadIds"][0].as_str().ok_or_else(||conflict("remove target missing"))?;
                let proof: Option<String> = tx.query_row("SELECT observation_id FROM joint_native_observations WHERE intent_id=?1 AND exact_target=?2 AND observed_state='stopped' AND needs_recovery=0 AND valid=1 AND json_extract(body,'$.target_binding_id')=?3 ORDER BY get_order DESC LIMIT 1",params![a.intent_id,id,target.binding_id],|r|r.get(0)).optional()?;
                let proof = proof.ok_or_else(||conflict("remove requires a fresh exact stopped observation"))?;
                observation(tx,a,&proof,id,"stopped")?;
            }
            p["thinkthreadIds"][0].as_str()
        }
        "checkpoint.create" => {
            require(
                step.native.effect == NativeEffect::Create
                    && p["runtimeThinkthreadId"].as_str() == root.as_deref(),
                "capture Root or effect mismatch",
            )?;
            p["thinkthreadId"].as_str()
        }
        "checkpoint.get" | "checkpoint.remove" => {
            require(
                p["runtimeThinkthreadId"].as_str() == root.as_deref(),
                "checkpoint Root mismatch",
            )?;
            let id = p["checkpointId"]
                .as_str()
                .ok_or_else(|| conflict("checkpoint target missing"))?;
            require(
                object_owned(tx, &target.binding_id, "checkpoint", id)?,
                "checkpoint is not owned",
            )?;
            require(
                step.native.method != "checkpoint.remove"
                    || step.native.compensation
                    || request.kind == CandidateOperationKind::Cleanup,
                "checkpoint deletion is not authorized",
            )?;
            if step.native.method=="checkpoint.remove" && request.kind!=CandidateOperationKind::Cleanup {
                integrity::require_created_target(tx,a,step,"checkpoint",Some(id))?;
            }
            return Ok(());
        }
        _ => return Err(conflict("unsupported candidate native method")),
    }
    .ok_or_else(|| conflict("candidate exact target missing"))?;
    let source_binding =
        if ["thinkthread.fork", "checkpoint.create"].contains(&step.native.method.as_str()) {
            &source.binding_id
        } else {
            &target.binding_id
        };
    require(
        object_owned(tx, source_binding, "child", source_id)?
            || object_owned(tx, source_binding, "root", source_id)?,
        "native target is not owned by the authorized binding",
    )?;
    if ["thinkthread.fork", "checkpoint.create"].contains(&step.native.method.as_str()) {
        let ready: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_observations WHERE intent_id=?1 AND exact_target=?2 AND observed_state='running' AND session_ready=1 AND needs_recovery=0 AND valid=1)", params![a.intent_id,source_id], |r| r.get(0))?;
        require(ready, "candidate source lacks Ready evidence")?;
    }
    Ok(())
}

fn append(tx: &Transaction<'_>, a: &JointAdmission, step: CandidateNativeStep) -> Result<()> {
    validate_native(&step.native)?;
    check(tx, a)?;
    if let Some(old) = tx
        .query_row(
            "SELECT body FROM joint_candidate_steps WHERE intent_id=?1 AND step=?2",
            params![a.intent_id, step.native.step],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        require(old == encode(&step)?, "candidate native step changed")?;
        return Ok(());
    }
    authorize(tx, a, &step)?;
    let mut t = token(tx, a)?;
    let request = read_request(tx, &a.intent_id)?;
    let target = match step.native.method.as_str() {
        "thinkthread.fork" => step.native.params["sourceThinkthreadId"].as_str(),
        "thinkthread.start" | "thinkthread.get" | "checkpoint.create" => {
            step.native.params["thinkthreadId"].as_str()
        }
        "thinkthread.stop" | "thinkthread.remove" => {
            step.native.params["thinkthreadIds"][0].as_str()
        }
        _ => None,
    };
    if let Some(target) = target {
        let source = format!("native:{target}");
        if !t.source_epochs.contains_key(&source) {
            let epoch = take_fence(
                tx,
                "source",
                &source,
                &key(&t.root_binding_id),
                &tenant_key(request.context.tenant_id.as_deref()),
                &a.intent_id,
            )?;
            t.source_epochs.insert(source, epoch);
            store_token(tx, &t)?;
        }
    }
    let stage: String = tx.query_row(
        "SELECT state FROM joint_candidate_intents WHERE intent_id=?1",
        [&a.intent_id],
        |r| r.get(0),
    )?;
    require(
        step.native.compensation == (stage == "compensating"),
        "candidate native phase mismatch",
    )?;
    if let Some(attempt) = &step.attempt_id {
        let good: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_attempts WHERE attempt_id=?1 AND intent_id=?2 AND (state IN ('prepared','executing','unknown','compensating') OR (?3=1 AND state='failed') OR (?4=1 AND state IN ('verified','selected'))))", params![attempt,a.intent_id,step.native.compensation,step.native.method == "thinkthread.get" && step.native.effect == NativeEffect::Mutate], |r| r.get(0))?;
        require(good, "candidate attempt does not admit steps")?;
    } else {
        let kind: String = tx.query_row(
            "SELECT kind FROM joint_candidate_intents WHERE intent_id=?1",
            [&a.intent_id],
            |r| r.get(0),
        )?;
        require(kind == "cleanup", "candidate step lacks attempt")?;
    }
    if let Some(old) = tx
        .query_row(
            "SELECT body FROM joint_candidate_steps WHERE intent_id=?1 AND step=?2",
            params![a.intent_id, step.native.step],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        require(old == encode(&step)?, "candidate native step changed")?;
        return Ok(());
    }
    let unsettled: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND (outcome_json IS NULL OR json_extract(outcome_json,'$.state') NOT IN ('completed','failed','not_sent')))", [&a.intent_id], |row|row.get(0))?;
    require(
        !unsettled || ["thinkthread.get", "checkpoint.get"].contains(&step.native.method.as_str()),
        "candidate prior native effect is unsettled",
    )?;
    tx.execute(
        "INSERT INTO joint_native_steps VALUES(?1,?2,?3,?4,?5,NULL)",
        params![
            a.intent_id,
            step.native.step,
            step.native.operation_id,
            step.native.digest,
            encode(&step.native)?
        ],
    )?;
    tx.execute(
        "INSERT INTO joint_candidate_steps(intent_id,step,attempt_id,sequence,phase,target_binding_id,body) VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            a.intent_id,
            step.native.step,
            step.attempt_id,
            step.sequence,
            if step.native.compensation {
                "compensation"
            } else if step.native.effect == NativeEffect::ObserveAbsence {
                "observe"
            } else {
                "forward"
            },
            step.target_binding.binding_id,
            encode(&step)?
        ],
    )?;
    tx.execute(
        "UPDATE joint_candidate_steps SET request_digest=?1 WHERE intent_id=?2 AND step=?3",
        params![
            parameter_digest(&step.native.params)?,
            a.intent_id,
            step.native.step
        ],
    )?;
    Ok(())
}

fn read_step(tx: &Transaction<'_>, a: &JointAdmission, name: &str) -> Result<CandidateNativeStep> {
    let body: String = tx.query_row(
        "SELECT body FROM joint_candidate_steps WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, name],
        |r| r.get(0),
    )?;
    let step: CandidateNativeStep = decode(&body)?;
    let (digest, original): (Option<String>, String) = tx.query_row(
        "SELECT c.request_digest,n.intent_json FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.step=?2",
        params![a.intent_id,name], |r|Ok((r.get(0)?,r.get(1)?)))?;
    require(
        digest == Some(parameter_digest(&step.native.params)?)
            && decode::<JointNativeIntent>(&original)? == step.native,
        "candidate canonical parameters or original step changed",
    )?;
    Ok(step)
}

pub(super) fn claim(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    name: &str,
) -> Result<Option<JointNativeIntent>> {
    let step = read_step(tx, a, name)?;
    check(tx, a)?;
    let old: Option<String> = tx.query_row(
        "SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, name],
        |r| r.get(0),
    )?;
    if old.is_some() {
        return Ok(None);
    }
    let request = read_request(tx, &a.intent_id)?;
    if step.native.effect == NativeEffect::Create {
        let bounds = request
            .policy
            .resource_size_bounds
            .as_ref()
            .ok_or_else(|| conflict("unbounded legacy candidate cannot claim a new mutation"))?;
        bounds
            .disk_units(
                &request.kind,
                &request.policy.deployment_fingerprint,
                request.policy.target_replicas,
            )
            .map_err(|e| conflict(&e.to_string()))?;
    }
    authorize(tx, a, &step)?;
    integrity::claim_allocation(tx, a, &step)?;
    let order = integrity::next_order(tx)?;
    tx.execute(
        "UPDATE joint_candidate_steps SET send_order=?1 WHERE intent_id=?2 AND step=?3",
        params![order, a.intent_id, name],
    )?;
    integrity::invalidate_observations(tx, a, &step)?;
    let unknown = JointNativeOutcome {
        state: NativeOperationState::Unknown,
        resources: vec![],
        payload: serde_json::json!({"delivery":"sent_unknown"}),
    };
    tx.execute(
        "UPDATE joint_native_steps SET outcome_json=?1 WHERE intent_id=?2 AND step=?3",
        params![encode(&unknown)?, a.intent_id, name],
    )?;
    tx.execute(
        "UPDATE joint_operations SET stage='unknown' WHERE id=?1",
        [&a.intent_id],
    )?;
    tx.execute("UPDATE joint_candidate_intents SET state=CASE WHEN state='compensating' THEN state ELSE 'executing' END WHERE intent_id=?1", [&a.intent_id])?;
    if step.native.method == "thinkthread.start" {
        tx.execute("UPDATE joint_candidate_replicas SET state='active',replica_generation=replica_generation+1,verified_generation=NULL,verification_id=NULL,active_attempt_id=?1,row_version=row_version+1 WHERE native_child_id=?2 AND state='stopped_verified'", params![step.attempt_id,step.native.params["thinkthreadId"].as_str()])?;
        tx.execute("UPDATE joint_candidate_replicas SET body=json_set(body,'$.state',state,'$.replica_generation',replica_generation,'$.verified_generation',NULL,'$.verification_id',NULL,'$.active_attempt_id',active_attempt_id,'$.row_version',row_version) WHERE native_child_id=?1 AND state='active'", [step.native.params["thinkthreadId"].as_str()])?;
        tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='replica attached' WHERE native_child_id=?1 AND validity='valid'", [step.native.params["thinkthreadId"].as_str()])?;
    }
    Ok(Some(step.native))
}

fn attach_allocation(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    binding: &str,
    object: &JointNativeObject,
    kind: &str,
) -> Result<()> {
    let object_key = allocation_key(tx, binding, object)?;
    let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_resource_allocations WHERE owner_binding_id=?1 AND kind=?2 AND object_key=?3 AND state!='released')", params![binding,kind,object_key], |r| r.get(0))?;
    if exists {
        return Ok(());
    }
    let row: Option<(String,u32)> = tx.query_row("SELECT allocation_id,units FROM joint_resource_allocations WHERE intent_id=?1 AND owner_binding_id=?2 AND kind=?3 AND object_key IS NULL AND state='reserved' AND allocation_id NOT IN (SELECT allocation_id FROM joint_candidate_allocation_claims) ORDER BY allocation_id LIMIT 1", params![a.intent_id,binding,kind], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (id, units) = row.ok_or_else(|| conflict("native object has no reserved allocation"))?;
    if units > 1 {
        tx.execute(
            "UPDATE joint_resource_allocations SET units=units-1 WHERE allocation_id=?1",
            [&id],
        )?;
        tx.execute("INSERT INTO joint_resource_allocations SELECT ?1,intent_id,attempt_id,kind,class,1,owner_binding_id,?2,state,NULL FROM joint_resource_allocations WHERE allocation_id=?3", params![format!("{id}:{}",encode(object)?),object_key,id])?;
    } else {
        tx.execute(
            "UPDATE joint_resource_allocations SET object_key=?1 WHERE allocation_id=?2",
            params![object_key, id],
        )?;
    }
    Ok(())
}

pub(super) fn record_result(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    name: &str,
    uuid: &str,
    digest: &str,
    mut outcome: JointNativeOutcome,
) -> Result<bool> {
    let t = check_fenced(tx, a)?;
    let step = read_step(tx, a, name)?;
    if step.native.effect != NativeEffect::Create {
        ownership::unblocked(tx, a)?;
    }
    if let Some(request_id) = outcome
        .payload
        .get("request")
        .and_then(|v| v.get("requestId"))
        .and_then(serde_json::Value::as_str)
    {
        require(nonempty(request_id), "checkpoint request identity missing")?;
        let old: Option<String> = tx.query_row(
            "SELECT capture_request_id FROM joint_candidate_steps WHERE intent_id=?1 AND step=?2",
            params![a.intent_id, name],
            |row| row.get(0),
        )?;
        require(
            old.is_none() || old.as_deref() == Some(request_id),
            "checkpoint request identity changed",
        )?;
        tx.execute(
            "UPDATE joint_candidate_steps SET capture_request_id=?1 WHERE intent_id=?2 AND step=?3",
            params![request_id, a.intent_id, name],
        )?;
    }
    require(
        step.native.operation_id == uuid && step.native.digest == digest,
        "candidate native result identity mismatch",
    )?;
    let old: Option<String> = tx.query_row(
        "SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, name],
        |r| r.get(0),
    )?;
    let observed = outcome.resources.clone();
    let previous = old
        .as_deref()
        .map(decode::<JointNativeOutcome>)
        .transpose()?;
    let mut replay = false;
    if let Some(previous) = previous.as_ref() {
        let old = previous;
        let incoming = std::mem::replace(&mut outcome.resources, old.resources.clone());
        for resource in &incoming {
            if !outcome.resources.contains(resource) {
                outcome.resources.push(resource.clone());
            }
        }
        replay = *old == outcome;
        require(
            replay
                || !matches!(
                    old.state,
                    NativeOperationState::Completed
                        | NativeOperationState::Failed
                        | NativeOperationState::NotSent
                ),
            "candidate terminal result changed",
        )?;
    }
    require(
        no_credentials(&outcome.payload),
        "credential-bearing candidate result",
    )?;
    let root_key = key(&t.root_binding_id);
    let generation = *t
        .binding_generations
        .get(&step.target_binding.binding_id)
        .ok_or_else(|| conflict("target generation missing"))?;
    if step.native.effect == NativeEffect::Create {
        require(
            outcome.state != NativeOperationState::NotSent || outcome.resources.is_empty(),
            "not-sent create owns resources",
        )?;
        require(
            outcome.state != NativeOperationState::Completed || !outcome.resources.is_empty(),
            "completed create lacks identity",
        )?;
        if !ownership::admit_result(tx, a, &step, &outcome)? {
            return Ok(false);
        }
        if let Some(previous) = previous.as_ref() {
            integrity::recover_legacy_claim(tx, a, &step, previous, &outcome)?;
        }
        if replay {
            return Ok(true);
        }
        integrity::attach_claimed_resources(tx, a, &step, &outcome)?;
        for resource in &observed {
            require(
                nonempty(&resource.id)
                    && ["root", "child", "branch", "checkpoint"].contains(&resource.kind.as_str()),
                "invalid candidate object",
            )?;
            require(
                (step.native.method == "thinkthread.create") == (resource.kind == "root"),
                "native object kind does not match create",
            )?;
            tx.execute("INSERT INTO joint_objects VALUES(?1,?2,?3,?4,?5,0) ON CONFLICT(binding_id,generation,kind,native_id) DO UPDATE SET absent=0", params![step.target_binding.binding_id,generation,root_key,resource.kind,resource.id])?;
            tx.execute(
                "INSERT INTO joint_native_lineage VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,?8) ON CONFLICT(root_id,kind,native_id) DO NOTHING",
                params![
                    root_key,
                    resource.kind,
                    resource.id,
                    step.target_binding.binding_id,
                    generation,
                    native_root(tx, &t.root_binding_id)?,
                    step.native.params["sourceThinkthreadId"].as_str(),
                    step.attempt_id
                ],
            )?;
            if resource.kind == "root" {
                let previous = native_root(tx, &t.root_binding_id)?;
                require(
                    previous.is_none() || previous.as_deref() == Some(&resource.id),
                    "bootstrap Root identity changed",
                )?;
                tx.execute(
                    "UPDATE joint_root_state SET native_root_id=?1 WHERE root_binding_id=?2",
                    params![resource.id, t.root_binding_id],
                )?;
            }
        }
    }
    if replay {
        return Ok(true);
    }
    if step.native.effect == NativeEffect::ObserveAbsence
        && outcome.state == NativeOperationState::Completed
    {
        require(
            !observed.is_empty() && outcome.payload["absent"] == true,
            "absence evidence missing",
        )?;
        let target = if step.native.method == "checkpoint.get" {
            ("checkpoint", step.native.params["checkpointId"].as_str())
        } else {
            (
                if step.target_binding.binding_id == t.root_binding_id {
                    "root"
                } else {
                    "child"
                },
                step.native.params["thinkthreadId"].as_str(),
            )
        };
        require(
            observed.len() == 1
                && observed[0].kind == target.0
                && Some(observed[0].id.as_str()) == target.1,
            "absence target differs from exact lookup",
        )?;
        let unsettled: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND step!=?2 AND (outcome_json IS NULL OR json_extract(outcome_json,'$.state') NOT IN ('completed','failed','not_sent')))", params![a.intent_id,name], |row|row.get(0))?;
        require(
            !unsettled,
            "absence cannot settle an unknown original effect",
        )?;
        let removed: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.target_binding_id=?2 AND json_extract(n.outcome_json,'$.state')='completed' AND ((json_extract(n.intent_json,'$.method')='thinkthread.remove' AND json_extract(n.intent_json,'$.params.thinkthreadIds[0]')=?3) OR (json_extract(n.intent_json,'$.method')='checkpoint.remove' AND json_extract(n.intent_json,'$.params.checkpointId')=?3)))",params![a.intent_id,step.target_binding.binding_id,target.1],|r|r.get(0))?;
        require(removed, "absence requires a settled exact remove")?;
        for object in &observed {
            require(
                object_owned(
                    tx,
                    &step.target_binding.binding_id,
                    &object.kind,
                    &object.id,
                )?,
                "absence belongs to another owner",
            )?;
            tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4", params![step.target_binding.binding_id,generation,object.kind,object.id])?;
        }
    }
    let missing_identity = step.native.effect == NativeEffect::Create
        && outcome.state == NativeOperationState::Failed
        && match step.native.method.as_str() {
            "thinkthread.create" => !outcome.resources.iter().any(|o| o.kind == "root"),
            "thinkthread.fork" => !["child", "branch"]
                .iter()
                .all(|k| outcome.resources.iter().any(|o| o.kind == *k)),
            "checkpoint.create" => !outcome.resources.iter().any(|o| o.kind == "checkpoint"),
            _ => false,
        };
    let blocker = format!("candidate-observation:{}:{}", a.intent_id, name);
    if missing_identity || outcome.payload.get("recovery_blocker").is_some() {
        tx.execute("INSERT INTO joint_recovery_blockers VALUES(?1,?2,NULL,NULL,?3,?4,?5,?6,'open',NULL) ON CONFLICT(blocker_id) DO UPDATE SET status='open',reason=excluded.reason,resolution_evidence_id=NULL",params![blocker,t.root_binding_id,a.intent_id,step.attempt_id,uuid,encode(&serde_json::json!({"missing_identity":missing_identity,"owner_binding_id":step.target_binding.binding_id,"outcome":outcome}))?])?;
    } else if matches!(
        outcome.state,
        NativeOperationState::Completed
            | NativeOperationState::Failed
            | NativeOperationState::NotSent
    ) {
        tx.execute("UPDATE joint_recovery_blockers SET status='resolved',resolution_evidence_id=?1 WHERE blocker_id=?2",params![uuid,blocker])?;
    }
    tx.execute(
        "UPDATE joint_native_steps SET outcome_json=?1 WHERE intent_id=?2 AND step=?3",
        params![encode(&outcome)?, a.intent_id, name],
    )?;
    let order = integrity::next_order(tx)?;
    tx.execute(
        "UPDATE joint_candidate_steps SET result_order=?1 WHERE intent_id=?2 AND step=?3",
        params![order, a.intent_id, name],
    )?;
    if step.native.method != "thinkthread.get" {
        integrity::invalidate_observations(tx, a, &step)?;
    }
    let unsettled: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND (outcome_json IS NULL OR json_extract(outcome_json,'$.state') NOT IN ('completed','failed','not_sent')))", [&a.intent_id], |r| r.get(0))?;
    tx.execute(
        "UPDATE joint_operations SET stage=?1 WHERE id=?2",
        params![if unsettled { "unknown" } else { "accepted" }, a.intent_id],
    )?;
    Ok(true)
}

impl SqliteSessionRepository {
    pub async fn select_candidate_attempt(
        &self,
        a: JointAdmission,
        attempt: String,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = check(tx,&a)?;
            require(t.active_attempt_id == attempt, "UnselectedAttempt: not current")?;
            completed_candidate_steps(tx,&a)?;
            let final_scope: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_attempts WHERE attempt_id=?1 AND purpose='primary' AND result_scope='final')", [&attempt], |row|row.get(0))?;
            require(final_scope,"prerequisite repair cannot select the final result")?;
            let r = read_request(tx,&a.intent_id)?;
            if r.kind == CandidateOperationKind::Save { validate_pairs(tx,&a,&r)?; }
            let selected: Option<String> = tx.query_row("SELECT selected_attempt_id FROM joint_candidate_intents WHERE intent_id=?1", [&a.intent_id], |row| row.get(0))?;
            require(selected.is_none() || selected.as_ref() == Some(&attempt), "candidate final result already selected")?;
            tx.execute("UPDATE joint_candidate_attempts SET state='selected' WHERE attempt_id=?1 AND intent_id=?2 AND state IN ('prepared','executing','verified','selected')", params![attempt,a.intent_id])?;
            tx.execute("UPDATE joint_candidate_intents SET selected_attempt_id=?1,state='verified' WHERE intent_id=?2", params![attempt,a.intent_id])?;
            Ok(())
        }).await
    }

    pub async fn record_candidate_host_report(
        &self,
        a: JointAdmission,
        report: CandidateHostReport,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = check(tx, &a)?;
            require(
                report.attempt_id == t.active_attempt_id
                    && report.equivalent
                    && report.required_differences.is_empty()
                    && report.rules_version == 1
                    && report.expected_manifest_digest == report.actual_manifest_digest
                    && report.evidence_digest.len() == 64
                    && no_credentials(&serde_json::to_value(&report)?),
                "InvalidEvidence: Host comparison",
            )?;
            if let Some(old) = tx
                .query_row(
                    "SELECT body FROM joint_host_reports WHERE report_id=?1",
                    [&report.report_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            {
                require(old == encode(&report)?, "Host comparison identity changed")?;
                return Ok(());
            }
            tx.execute(
                "INSERT INTO joint_host_reports VALUES(?1,?2,?3,?4,?5,1,1,'[]',?6,?7,?8,?9,?10)",
                params![
                    report.report_id,
                    a.intent_id,
                    report.attempt_id,
                    report.expected_manifest_digest,
                    report.actual_manifest_digest,
                    encode(&report.hardlink_differences)?,
                    encode(&report.mtime_differences)?,
                    report.scope_digest,
                    report.evidence_digest,
                    encode(&report)?
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn record_candidate_pair_evidence(
        &self,
        a: JointAdmission,
        e: CandidatePairEvidence,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = check(tx,&a)?;
            require(e.attempt_id == t.active_attempt_id && t.binding_generations.get(&e.target_binding_id) == Some(&e.target_binding_generation), "GenerationMismatch: pair target")?;
            let r = read_request(tx,&a.intent_id)?;
            let m = r.manifest.as_ref().ok_or_else(|| conflict("candidate manifest missing"))?;
            require(e.agent_digest == m.agent_digest && e.host_manifest_digest == m.host_manifest_digest && e.asset_scope_digest == m.asset_scope_digest && e.root_runtime_generation == 1, "InvalidEvidence: candidate content mismatch")?;
            let capture_order: Option<i64> = tx.query_row("SELECT send_order FROM joint_candidate_steps WHERE intent_id=?1 AND step=?2",params![a.intent_id,e.capture_step],|row|row.get(0))?;
            require(capture_order.is_some(),"MissingEvidence: claimed paired capture")?;
            let ready=integrity::observation(tx,&a,&e.ready_observation_id,&e.native_child_id,"running",capture_order)?;
            require(ready.target_binding_id==e.target_binding_id && ready.branch_id.as_deref()==Some(e.branch_id.as_str()) && ready.root_runtime_generation==e.root_runtime_generation,"InvalidEvidence: Ready pair identity")?;
            if let Some(id) = &e.stop_observation_id { observation(tx,&a,id,&e.native_child_id,"stopped")?; }
            let step = read_step(tx,&a,&e.capture_step)?;
            require(step.native.method == "checkpoint.create" && step.native.params["thinkthreadId"].as_str() == Some(e.native_child_id.as_str()), "InvalidEvidence: capture target")?;
            let outcome: String = tx.query_row("SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2", params![a.intent_id,e.capture_step], |row| row.get(0))?;
            let o: JointNativeOutcome = decode(&outcome)?;
            require(o.state == NativeOperationState::Completed && o.resources.contains(&JointNativeObject { kind:"checkpoint".into(),id:e.native_checkpoint_id.clone() }), "MissingEvidence: completed paired capture")?;
            integrity::validate_pair_order(tx,&a,&e)?;
            let raw = &o.payload["checkpoint"];
            require(raw["sourceThinkthreadId"] == e.native_child_id && raw["sessionArtifactDigest"] == e.agent_digest && raw["sourceContentRevision"].as_str() == Some(e.content_revision.as_str()), "InvalidEvidence: capture metadata")?;
            let report: Option<String> = tx.query_row("SELECT body FROM joint_host_reports WHERE report_id=?1 AND intent_id=?2", params![e.host_report_id,a.intent_id], |row| row.get(0)).optional()?;
            let report: CandidateHostReport = decode(&report.ok_or_else(|| conflict("MissingEvidence: Host comparison"))?)?;
            require(report.attempt_id == e.attempt_id && report.actual_manifest_digest == e.host_manifest_digest && report.scope_digest == e.asset_scope_digest, "InvalidEvidence: Host comparison binding")?;
            if let Some(old) = tx.query_row("SELECT body FROM joint_pair_evidence WHERE evidence_id=?1", [&e.evidence_id], |row| row.get::<_,String>(0)).optional()? {
                require(old == encode(&e)?, "paired evidence identity changed")?;
                return Ok(());
            }
            if e.replica_id.is_none() {
                require(e.target_binding_id==m.source_binding_id && e.target_binding_generation==m.source_binding_generation,"source evidence binding differs")?;
                let mut frozen=m.clone();
                frozen.committed_boundary=serde_json::json!({"sourceThinkthreadId":e.native_child_id,"checkpointId":e.native_checkpoint_id,"sourceContentRevision":e.content_revision,"sessionArtifactDigest":e.agent_digest});
                require(m.committed_boundary.is_null() || m.committed_boundary==frozen.committed_boundary,"source committed boundary differs")?;
                if let Some(old)=tx.query_row("SELECT body FROM joint_candidate_manifests WHERE candidate_binding_id=?1",[&m.candidate_binding_id],|row|row.get::<_,String>(0)).optional()? {
                    require(old==encode(&frozen)?,"immutable candidate source changed")?;
                } else {
                    let m=&frozen;
                    let c=&r.context;
                    tx.execute("INSERT INTO joint_candidate_manifests VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)", params![m.candidate_binding_id,m.public_checkpoint_id,tenant_key(c.tenant_id.as_deref()),r.root_binding.binding_id,m.source_runtime_id,m.source_binding_id,m.source_binding_generation,encode(&m.committed_boundary)?,m.agent_digest,m.host_manifest_digest,m.host_rules_version,r.policy.deployment_fingerprint,r.policy.sdk_fingerprint,r.policy.session_format,m.asset_scope_digest,r.policy.target_replicas,c.intent_id,encode(m)?])?;
                    tx.execute("INSERT INTO joint_candidate_provenance VALUES(?1,?2,?3,?4,?5)", params![m.candidate_binding_id,m.source_runtime_id,m.source_binding_id,m.source_binding_generation,e.evidence_id])?;
                    tx.execute("INSERT INTO joint_candidate_fault_budget VALUES(?1,?2,0,?3,0)", params![m.candidate_binding_id,r.policy.fault_limit,c.configuration_revision])?;
                    tx.execute("INSERT INTO joint_candidate_health VALUES(?1,'degraded',NULL,0)", [&m.candidate_binding_id])?;
                }
            }
            tx.execute("INSERT INTO joint_pair_evidence VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,'valid',NULL,?23)", params![e.evidence_id,a.intent_id,e.attempt_id,e.target_binding_id,e.target_binding_generation,e.replica_id,e.replica_generation,e.root_runtime_generation,e.native_child_id,e.branch_id,e.capture_step,e.native_checkpoint_id,e.content_revision,e.agent_digest,e.host_manifest_digest,e.host_report_id,e.asset_scope_digest,a.root_epoch,t.k_epoch,encode(&t.source_epochs)?,e.ready_observation_id,e.stop_observation_id,encode(&e)?])?;
            Ok(())
        }).await
    }

    pub async fn invalidate_candidate_evidence(
        &self,
        a: JointAdmission,
        evidence_id: String,
        reason: String,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            check(tx,&a)?;
            require(nonempty(&reason), "evidence invalidation reason missing")?;
            let changed = tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason=?1 WHERE evidence_id=?2 AND intent_id=?3", params![reason,evidence_id,a.intent_id])?;
            require(changed == 1, "paired evidence is foreign")
        }).await
    }

    pub async fn record_candidate_replica(
        &self,
        a: JointAdmission,
        replica: CandidateReplica,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = check(tx,&a)?;
            require(replica.candidate_binding_id == a.binding.binding_id && replica.root_binding_id == t.root_binding_id && replica.owner_binding_generation == a.generation && replica.replica_generation == 1 && replica.row_version == 0 && replica.state == ReplicaState::StoppedVerified && replica.verified_generation == Some(1) && replica.recovery_blocker_id.is_none(), "invalid new replica generation")?;
            require(object_owned(tx,&a.binding.binding_id,"child",&replica.native_child_id)? && object_owned(tx,&a.binding.binding_id,"branch",&replica.branch_id)?, "replica native objects are foreign")?;
            let id = replica.verification_id.as_ref().ok_or_else(|| conflict("MissingEvidence: replica verification"))?;
            let body: String = tx.query_row("SELECT body FROM joint_pair_evidence WHERE evidence_id=?1 AND intent_id=?2 AND validity='valid'", params![id,a.intent_id], |row| row.get(0))?;
            let e: CandidatePairEvidence = decode(&body)?;
            require(e.replica_id.as_ref() == Some(&replica.replica_id) && e.replica_generation == Some(1) && e.native_child_id == replica.native_child_id && e.branch_id == replica.branch_id && e.stop_observation_id.is_some(), "InvalidEvidence: replica verification")?;
            tx.execute("INSERT INTO joint_candidate_replicas VALUES(?1,?2,?3,?4,?5,?6,1,'stopped_verified',1,?7,NULL,NULL,0,?8)", params![replica.replica_id,replica.candidate_binding_id,replica.owner_binding_generation,replica.root_binding_id,replica.native_child_id,replica.branch_id,replica.verification_id,encode(&replica)?])?;
            Ok(())
        }).await
    }

    pub async fn pending_candidate_cleanup(
        &self,
    ) -> std::result::Result<Vec<CandidateCleanupPlan>, SessionDomainError> {
        self.joint_transaction(|tx| {
            let rows = tx.prepare("SELECT body FROM joint_candidate_cleanup_plans WHERE state!='done' ORDER BY plan_id")?.query_map([], |row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter().map(|s|decode(&s)).collect()
        }).await
    }

    pub async fn prepare_candidate_cleanup(
        &self,
        plan_id: String,
    ) -> std::result::Result<CandidateAdmission, SessionDomainError> {
        self.joint_transaction(move |tx| {
            let body: String = tx.query_row("SELECT body FROM joint_candidate_cleanup_plans WHERE plan_id=?1", [&plan_id], |row|row.get(0))?;
            let mut plan: CandidateCleanupPlan = decode(&body)?;
            if let Some(id) = &plan.cleanup_intent_id {
                let body: String = tx.query_row("SELECT body FROM joint_candidate_fence_tokens WHERE intent_id=?1", [id], |row| row.get(0))?;
                return decode(&body);
            }
            let origin = read_request(tx,&plan.origin_intent_id)?;
            let stage: String = tx.query_row("SELECT stage FROM joint_operations WHERE id=?1", [&plan.origin_intent_id], |row| row.get(0))?;
            require(stage == "published", "cleanup origin is not committed")?;
            let root = key(&plan.root_binding_id);
            let id = format!("cleanup:{}",plan.plan_id);
            let epoch = take_fence(tx,"root",&root,&root,&tenant_key(origin.context.tenant_id.as_deref()),&id)?;
            let k_epoch = if let Some(k) = &plan.candidate_binding_id { Some(take_fence(tx,"candidate",k,&root,&tenant_key(origin.context.tenant_id.as_deref()),&id)?) } else { None };
            let mut r = origin.clone();
            r.context.intent_id = id.clone();
            r.context.operation = "cleanup".into();
            r.kind = CandidateOperationKind::Cleanup;
            r.allocations.clear();
            let mut t: CandidateAdmission = tx.query_row("SELECT body FROM joint_candidate_fence_tokens WHERE intent_id=?1", [&plan.origin_intent_id], |row|row.get::<_,String>(0)).map(|s| decode(&s))??;
            t.joint.intent_id = id.clone();
            t.joint.root_epoch = epoch;
            t.k_epoch = k_epoch;
            t.source_epochs.clear();
            t.active_attempt_id.clear();
            for target in &plan.targets {
                require(target.object.kind == "checkpoint", "cleanup target is not a retired proof")?;
                require(object_owned(tx,&target.owner_binding_id,&target.object.kind,&target.object.id)?, "cleanup target is foreign")?;
                let generation: u64 = tx.query_row("SELECT generation FROM joint_bindings WHERE id=?1", [&target.owner_binding_id], |row| row.get(0))?;
                require(generation == target.owner_generation, "cleanup owner generation changed")?;
                for allocation in &target.allocation_ids {
                    let good: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_resource_allocations WHERE allocation_id=?1 AND owner_binding_id=?2 AND state='cleanup_pending')", params![allocation,target.owner_binding_id], |row|row.get(0))?;
                    require(good, "cleanup reservation missing or released")?;
                }
                let source = format!("checkpoint:{}",target.object.id);
                let source_epoch = take_fence(tx,"source",&source,&root,&tenant_key(origin.context.tenant_id.as_deref()),&id)?;
                t.source_epochs.insert(source,source_epoch);
            }
            let legacy = JointPrepareRequest { context:r.context.clone(),binding:r.binding.clone(),root_id:root,source_id:plan.plan_id.clone(),exclusive_root:true,parent_binding:None,reservations:vec![],native:vec![],publication_input:None,turn:None };
            tx.execute("INSERT INTO joint_operations VALUES(?1,?2,?3,?4,?5,'prepared',NULL)", params![id,encode(&legacy)?,encode(&t.joint)?,r.binding.binding_id,tenant_key(r.context.tenant_id.as_deref())])?;
            tx.execute("INSERT INTO joint_candidate_intents(intent_id,schema_version,kind,expected_binding_generation,input_digest,cleanup_state,state,policy_id,request_json) VALUES(?1,1,'cleanup',?2,?3,'pending','prepared',?4,?5)", params![id,t.joint.generation,r.input_digest,r.context.configuration_revision,encode(&r)?])?;
            store_token(tx,&t)?;
            plan.cleanup_intent_id = Some(id);
            plan.state = CleanupState::Prepared;
            tx.execute("UPDATE joint_candidate_cleanup_plans SET cleanup_intent_id=?1,state='prepared',body=?2 WHERE plan_id=?3", params![plan.cleanup_intent_id,encode(&plan)?,plan.plan_id])?;
            tx.execute("UPDATE joint_candidate_cleanup_targets SET state='claimed' WHERE plan_id=?1", [&plan.plan_id])?;
            Ok(t)
        }).await
    }
}
impl SqliteSessionRepository {
    pub async fn append_candidate_native_step(
        &self,
        admission: JointAdmission,
        step: CandidateNativeStep,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| append(tx, &admission, step))
            .await
    }

    pub async fn get_candidate_operation(
        &self,
        admission: JointAdmission,
    ) -> std::result::Result<CandidatePendingOperation, SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = token(tx,&admission)?;
            let request = read_request(tx,&admission.intent_id)?;
            let stage = tx.query_row("SELECT state FROM joint_candidate_intents WHERE intent_id=?1", [&admission.intent_id], |r| r.get(0))?;
            let rows = tx.prepare("SELECT c.body,n.outcome_json FROM joint_candidate_steps c JOIN joint_native_steps n ON n.intent_id=c.intent_id AND n.step=c.step WHERE c.intent_id=?1 ORDER BY c.sequence,c.step")?.query_map([&admission.intent_id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let steps = rows.into_iter().map(|(s,o)| { let parsed: CandidateNativeStep = decode(&s)?; Ok((read_step(tx,&admission,&parsed.native.step)?,o.as_deref().map(decode).transpose()?)) }).collect::<Result<Vec<_>>>()?;
            Ok(CandidatePendingOperation { request,admission:t,stage,steps })
        }).await
    }

    pub async fn record_candidate_observation(
        &self,
        admission: JointAdmission,
        observation: CandidateObservation,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| integrity::record_observation(tx, &admission, observation))
            .await
    }
}

fn completed_candidate_steps(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    let t = token(tx, a)?;
    settled_native(tx, &a.intent_id)?;
    let (count,incomplete): (u64,u64) = tx.query_row("SELECT count(*),coalesce(sum(CASE WHEN json_extract(n.outcome_json,'$.state')='completed' THEN 0 ELSE 1 END),0) FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.attempt_id=?2 AND c.phase='forward'", params![a.intent_id,t.active_attempt_id], |row|Ok((row.get(0)?,row.get(1)?)))?;
    require(
        count > 0 && incomplete == 0,
        "selected candidate attempt is not completed",
    )
}

impl SqliteSessionRepository {
    pub async fn settle_candidate_attempt(
        &self,
        a: JointAdmission,
        reason: String,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            require(!tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE intent_id=?1 AND status='open' AND blocker_id LIKE 'candidate-observation:%')",[&a.intent_id],|r|r.get::<_,bool>(0))?,"candidate original effect remains blocked")?;
            let t = check(tx,&a)?;
            require(nonempty(&reason),"attempt settlement reason missing")?;
            settled_native(tx,&a.intent_id)?;
            let count = tx.execute("UPDATE joint_candidate_attempts SET state='failed',failure_reason=?1 WHERE attempt_id=?2 AND intent_id=?3 AND state IN ('prepared','executing','unknown','failed')", params![reason,t.active_attempt_id,a.intent_id])?;
            require(count==1,"candidate selected attempt cannot be failed")
        }).await
    }

    pub async fn begin_candidate_attempt(
        &self,
        a: JointAdmission,
        start: CandidateAttemptStart,
    ) -> std::result::Result<CandidateAdmission, SessionDomainError> {
        self.joint_transaction(move |tx| {
            require(!tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE intent_id=?1 AND status='open' AND blocker_id LIKE 'candidate-observation:%')",[&a.intent_id],|r|r.get::<_,bool>(0))?,"candidate original effect remains blocked")?;
            let mut t = check(tx,&a)?;
            require(nonempty(&start.attempt_id) && nonempty(&start.result_scope),"attempt identity missing")?;
            if let Some(old) = tx.query_row("SELECT request_json FROM joint_candidate_attempts WHERE attempt_id=?1 AND intent_id=?2", params![start.attempt_id,a.intent_id], |row|row.get::<_,String>(0)).optional()? {
                require(old==encode(&start)?,"attempt identity changed")?;
                return Ok(t);
            }
            let old_state: String = tx.query_row("SELECT state FROM joint_candidate_attempts WHERE attempt_id=?1", [&t.active_attempt_id], |row|row.get(0))?;
            require(["failed","compensated"].contains(&old_state.as_str()),"previous attempt is not settled")?;
            settled_native(tx,&a.intent_id)?;
            let r = read_request(tx,&a.intent_id)?;
            if r.kind==CandidateOperationKind::Open && native_root(tx,&r.root_binding.binding_id)?.is_none() {
                let original: Option<String> = tx.query_row("SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2", params![a.intent_id,r.native.step], |row|row.get(0))?;
                require(original.as_deref().map(decode::<JointNativeOutcome>).transpose()?.is_some_and(|o|o.state==NativeOperationState::NotSent),"unidentified failed create cannot start another attempt")?;
            }
            require(!start.prerequisite_repair || (r.kind==CandidateOperationKind::Load && start.result_scope!="final"),"prerequisite repair requires a load parent")?;
            require(start.prerequisite_repair || start.result_scope=="final","primary attempt requires final scope")?;
            if matches!(r.kind,CandidateOperationKind::Load|CandidateOperationKind::Repair) {
                let (limit,used): (u64,u64) = tx.query_row("SELECT \"limit\",used FROM joint_candidate_fault_budget WHERE candidate_binding_id=?1", [&r.binding.binding_id], |row|Ok((row.get(0)?,row.get(1)?)))?;
                require(used<limit,"candidate fault budget exhausted")?;
                let available: u64 = tx.query_row("SELECT count(*) FROM joint_candidate_slots s JOIN joint_candidate_replicas r USING(replica_id) JOIN joint_pair_evidence e ON e.evidence_id=r.verification_id WHERE s.candidate_binding_id=?1 AND r.state='stopped_verified' AND r.verified_generation=r.replica_generation AND e.validity='valid' AND r.recovery_blocker_id IS NULL", [&r.binding.binding_id], |row|row.get(0))?;
                require(available >= if start.prerequisite_repair || r.kind==CandidateOperationKind::Repair {1} else {2},"candidate minimum replicas unavailable")?;
                let source: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_replicas WHERE replica_id=?1 AND candidate_binding_id=?2 AND replica_generation=?3 AND state='stopped_verified' AND recovery_blocker_id IS NULL)", params![start.source_replica_id,r.binding.binding_id,start.source_replica_generation], |row|row.get(0))?;
                require(source,"attempt source generation changed")?;
            }
            let (primary,repair): (u32,u32) = tx.query_row("SELECT primary_attempts_used,prerequisite_repair_attempts_used FROM joint_candidate_intents WHERE intent_id=?1", [&a.intent_id], |row|Ok((row.get(0)?,row.get(1)?)))?;
            let peak = if start.prerequisite_repair || r.kind==CandidateOperationKind::Repair { vec![("replica",1),("checkpoint",1),("repair",1),("disk",1)] } else { match r.kind { CandidateOperationKind::Open=>vec![("root",1),("replica",1),("disk",1)], CandidateOperationKind::Save=>vec![("replica",r.policy.target_replicas),("checkpoint",r.policy.target_replicas+1),("disk",1)], _=>vec![("replica",1),("checkpoint",2),("disk",1)] } };
            for (kind,units) in peak {
                let free: u32 = tx.query_row("SELECT coalesce(sum(units),0) FROM joint_resource_allocations WHERE intent_id=?1 AND kind=?2 AND object_key IS NULL AND state='reserved' AND class=?3 AND allocation_id NOT IN (SELECT allocation_id FROM joint_candidate_allocation_claims)", params![a.intent_id,kind,if start.prerequisite_repair || r.kind==CandidateOperationKind::Repair {"recovery"} else {"ordinary"}], |row|row.get(0))?;
                require(free>=units,"attempt lacks unconsumed peak reservations")?;
            }
            require(if start.prerequisite_repair {repair<r.policy.max_prerequisite_repair_attempts} else {primary<r.policy.max_primary_attempts},"candidate attempt budget exhausted")?;
            tx.execute("UPDATE joint_candidate_intents SET primary_attempts_used=primary_attempts_used+?1,prerequisite_repair_attempts_used=prerequisite_repair_attempts_used+?2 WHERE intent_id=?3", params![!start.prerequisite_repair,start.prerequisite_repair,a.intent_id])?;
            tx.execute("INSERT INTO joint_candidate_attempts(attempt_id,intent_id,ordinal,purpose,result_scope,source_replica_id,source_replica_generation,expected_k_generation,state,request_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'prepared',?9)", params![start.attempt_id,a.intent_id,primary+repair+1,if start.prerequisite_repair {"repair_prerequisite"} else {"primary"},start.result_scope,start.source_replica_id,start.source_replica_generation,r.manifest.as_ref().map(|_|a.generation),encode(&start)?])?;
            t.active_attempt_id=start.attempt_id;
            store_token(tx,&t)?;
            Ok(t)
        }).await
    }

    pub async fn confirm_candidate_failure(
        &self,
        a: JointAdmission,
        failure: CandidateFailureConfirmation,
    ) -> std::result::Result<u32, SessionDomainError> {
        self.joint_transaction(move |tx| {
            let t = check(tx,&a)?;
            let row: (String,u64,String) = tx.query_row("SELECT candidate_binding_id,replica_generation,native_child_id FROM joint_candidate_replicas WHERE replica_id=?1", [&failure.replica_id], |row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?;
            require(row.0==a.binding.binding_id && row.1==failure.replica_generation,"failure replica generation changed")?;
            let body: String = tx.query_row("SELECT body FROM joint_native_observations WHERE observation_id=?1 AND intent_id=?2", params![failure.evidence_id,a.intent_id], |row|row.get(0))?;
            let observation: CandidateObservation = decode(&body)?;
            require(observation.needs_recovery && observation.native_id==row.2,"failure is not confirmed")?;
            integrity::validate_failure_attribution(tx,&a,&failure,&observation)?;
            let (limit,used): (u32,u32) = tx.query_row("SELECT \"limit\",used FROM joint_candidate_fault_budget WHERE candidate_binding_id=?1", [&a.binding.binding_id], |row|Ok((row.get(0)?,row.get(1)?)))?;
            let existing: Option<String> = tx.query_row("SELECT failure_id FROM joint_candidate_failures WHERE candidate_binding_id=?1 AND original_uuid=?2 UNION SELECT failure_id FROM joint_candidate_failure_objects WHERE candidate_binding_id=?1 AND replica_id=?3 AND replica_generation=?4 LIMIT 1", params![a.binding.binding_id,failure.original_uuid,failure.replica_id,failure.replica_generation], |row|row.get(0)).optional()?;
            let id = existing.clone().unwrap_or_else(||failure.failure_id.clone());
            let charged = existing.is_none() && used<limit;
            if existing.is_none() { tx.execute("INSERT INTO joint_candidate_failures VALUES(?1,?2,?3,?4,CAST(strftime('%s','now') AS INTEGER)*1000,?5)", params![id,a.binding.binding_id,failure.original_uuid,failure.evidence_id,charged])?; }
            tx.execute("INSERT OR IGNORE INTO joint_candidate_failure_objects VALUES(?1,?2,?3,?4,?5)", params![id,a.binding.binding_id,failure.replica_id,failure.replica_generation,failure.evidence_id])?;
            tx.execute("UPDATE joint_candidate_fault_budget SET used=used+?1,row_version=row_version+1 WHERE candidate_binding_id=?2", params![charged,a.binding.binding_id])?;
            tx.execute("UPDATE joint_candidate_replicas SET state='needs_recovery',verified_generation=NULL,recovery_blocker_id=?1,row_version=row_version+1 WHERE replica_id=?2", params![id,failure.replica_id])?;
            tx.execute("UPDATE joint_candidate_replicas SET body=json_set(body,'$.state',state,'$.verified_generation',NULL,'$.recovery_blocker_id',recovery_blocker_id,'$.row_version',row_version) WHERE replica_id=?1", [&failure.replica_id])?;
            tx.execute("UPDATE joint_candidate_health SET status=CASE WHEN (SELECT count(*) FROM joint_candidate_replicas WHERE candidate_binding_id=?1 AND state='stopped_verified' AND verified_generation=replica_generation AND recovery_blocker_id IS NULL)>0 THEN 'degraded' ELSE 'needs_recovery' END,reason='confirmed replica failure',row_version=row_version+1 WHERE candidate_binding_id=?1", [&a.binding.binding_id])?;
            tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='confirmed replica failure' WHERE replica_id=?1", [&failure.replica_id])?;
            tx.execute("INSERT OR IGNORE INTO joint_recovery_blockers VALUES(?1,?2,?3,?4,?5,?6,?7,'confirmed replica failure','open',NULL)", params![id,t.root_binding_id,a.binding.binding_id,failure.replica_id,a.intent_id,t.active_attempt_id,failure.original_uuid])?;
            Ok(used+u32::from(charged))
        }).await
    }
}

fn observation(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    id: &str,
    target: &str,
    state: &str,
) -> Result<CandidateObservation> {
    integrity::observation(tx, a, id, target, state, None)
}

fn validate_pairs(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &CandidatePrepareRequest,
) -> Result<()> {
    let body: Option<String> = tx
        .query_row(
            "SELECT body FROM joint_candidate_manifests WHERE candidate_binding_id=?1",
            [&r.binding.binding_id],
            |row| row.get(0),
        )
        .optional()?;
    let m: CandidateManifest =
        decode(&body.ok_or_else(|| conflict("MissingEvidence: frozen candidate manifest"))?)?;
    let t = token(tx, a)?;
    let evidence_tokens = tx.prepare("SELECT attempt_id,k_epoch,source_epochs,target_binding_id,target_binding_generation FROM joint_pair_evidence WHERE intent_id=?1 AND validity='valid'")?.query_map([&a.intent_id], |row|Ok((row.get::<_,String>(0)?,row.get::<_,Option<u64>>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?,row.get::<_,u64>(4)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (attempt, k_epoch, sources, binding, generation) in evidence_tokens {
        let sources: BTreeMap<String, u64> = decode(&sources)?;
        require(
            attempt == t.active_attempt_id
                && k_epoch == t.k_epoch
                && t.binding_generations.get(&binding) == Some(&generation)
                && sources
                    .iter()
                    .all(|(id, epoch)| t.source_epochs.get(id) == Some(epoch)),
            "GenerationMismatch: paired evidence fence",
        )?;
    }
    let source: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_pair_evidence WHERE intent_id=?1 AND target_binding_id=?2 AND replica_id IS NULL AND validity='valid' AND agent_digest=?3 AND host_manifest_digest=?4 AND root_epoch=?5 AND attempt_id=?6)", params![a.intent_id,m.source_binding_id,m.agent_digest,m.host_manifest_digest,a.root_epoch,t.active_attempt_id], |row|row.get(0))?;
    require(source, "MissingEvidence: fenced source pair")?;
    let boundary: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_pair_evidence WHERE intent_id=?1 AND replica_id IS NULL AND validity='valid' AND native_child_id=?2 AND native_checkpoint_id=?3 AND content_revision=?4 AND agent_digest=?5)",params![a.intent_id,m.committed_boundary["sourceThinkthreadId"].as_str(),m.committed_boundary["checkpointId"].as_str(),m.committed_boundary["sourceContentRevision"].as_str(),m.committed_boundary["sessionArtifactDigest"].as_str()],|row|row.get(0))?;
    require(boundary, "InvalidEvidence: committed source boundary")?;
    let rows = tx.prepare("SELECT body,verified_generation,replica_generation,state FROM joint_candidate_replicas WHERE candidate_binding_id=?1")?.query_map([&r.binding.binding_id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,Option<u64>>(1)?,row.get::<_,u64>(2)?,row.get::<_,String>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    require(
        rows.len() >= r.policy.target_replicas as usize,
        "MissingEvidence: retained replicas",
    )?;
    for (body, verified, generation, state) in rows {
        let replica: CandidateReplica = decode(&body)?;
        require(
            state == "stopped_verified" && verified == Some(generation),
            "GenerationMismatch: replica verification",
        )?;
        let evidence: Option<(String, String, u64)> = tx
            .query_row(
                "SELECT body,validity,root_epoch FROM joint_pair_evidence WHERE evidence_id=?1",
                [&replica.verification_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let (body, valid, epoch) =
            evidence.ok_or_else(|| conflict("MissingEvidence: paired replica"))?;
        let e: CandidatePairEvidence = decode(&body)?;
        require(
            valid == "valid"
                && epoch == a.root_epoch
                && e.replica_generation == verified
                && e.target_binding_generation == a.generation
                && e.agent_digest == m.agent_digest
                && e.host_manifest_digest == m.host_manifest_digest
                && e.asset_scope_digest == m.asset_scope_digest,
            "InvalidEvidence: paired replica",
        )?;
        let stopped = e
            .stop_observation_id
            .as_deref()
            .ok_or_else(|| conflict("MissingEvidence: stopped replica"))?;
        observation(tx, a, stopped, &replica.native_child_id, "stopped")?;
    }
    Ok(())
}

fn validate_publication(
    tx: &Transaction<'_>,
    a: &JointAdmission,
) -> Result<CandidatePrepareRequest> {
    check(tx, a)?;
    let r = read_request(tx, &a.intent_id)?;
    let root_generation: u64 = tx.query_row("SELECT runtime_generation FROM joint_root_state WHERE root_binding_id=?1 AND recovery_blocker_id IS NULL", [&r.root_binding.binding_id], |row|row.get(0))?;
    require(root_generation == 1, "GenerationMismatch: Root runtime")?;
    let selected: Option<String> = tx.query_row(
        "SELECT selected_attempt_id FROM joint_candidate_intents WHERE intent_id=?1",
        [&a.intent_id],
        |row| row.get(0),
    )?;
    let selected = selected.ok_or_else(|| conflict("UnselectedAttempt"))?;
    let good: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_attempts WHERE attempt_id=?1 AND intent_id=?2 AND purpose='primary' AND result_scope='final' AND state='selected')", params![selected,a.intent_id], |row| row.get(0))?;
    require(good, "UnselectedAttempt")?;
    integrity::validate_publication_allocations(tx, a, &r)?;
    let blocker: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE root_binding_id=?1 AND status='open')", [&r.root_binding.binding_id], |row| row.get(0))?;
    require(!blocker, "UnsettledEffect: recovery blocker")?;
    completed_candidate_steps(tx, a)?;
    if r.kind == CandidateOperationKind::Save {
        validate_pairs(tx, a, &r)?;
    }
    Ok(r)
}

fn register_cleanup(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &CandidatePrepareRequest,
) -> Result<()> {
    let objects = tx.prepare("SELECT native_id,binding_id,generation FROM joint_objects WHERE binding_id=?1 AND kind='checkpoint' AND absent=0")?.query_map([&a.binding.binding_id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,u64>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let has_objects = !objects.is_empty();
    for (id, binding, generation) in objects {
        let object = JointNativeObject {
            kind: "checkpoint".into(),
            id,
        };
        let object_key = allocation_key(tx, &binding, &object)?;
        let allocations = tx.prepare("SELECT allocation_id FROM joint_resource_allocations WHERE owner_binding_id=?1 AND object_key=?2 AND state!='released'")?.query_map(params![binding,object_key], |row| row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        require(
            !allocations.is_empty(),
            "checkpoint cleanup allocation missing",
        )?;
        let target = CandidateCleanupTarget {
            object: object.clone(),
            owner_binding_id: binding.clone(),
            owner_generation: generation,
            allocation_ids: allocations,
            dependency_snapshot_digest: r.input_digest.clone(),
        };
        let plan = CandidateCleanupPlan {
            plan_id: format!("{}:proof:{}", a.intent_id, object.id),
            origin_intent_id: a.intent_id.clone(),
            origin_attempt_id: Some(token(tx, a)?.active_attempt_id),
            root_binding_id: r.root_binding.binding_id.clone(),
            candidate_binding_id: r.manifest.as_ref().map(|m| m.candidate_binding_id.clone()),
            reason: "proof_gc".into(),
            cleanup_intent_id: None,
            state: CleanupState::Pending,
            delegated_by: None,
            delegated_fence_token: None,
            targets: vec![target.clone()],
        };
        tx.execute("INSERT INTO joint_candidate_cleanup_plans VALUES(?1,?2,?3,?4,?5,'proof_gc',NULL,'pending',?6)", params![plan.plan_id,a.intent_id,plan.origin_attempt_id,plan.root_binding_id,plan.candidate_binding_id,encode(&plan)?])?;
        tx.execute(
            "INSERT INTO joint_candidate_cleanup_targets VALUES(?1,?2,?3,?4,?5,?6,NULL,'pending')",
            params![
                plan.plan_id,
                object_key,
                binding,
                generation,
                encode(&target.allocation_ids)?,
                target.dependency_snapshot_digest
            ],
        )?;
        tx.execute("UPDATE joint_resource_allocations SET state='cleanup_pending' WHERE owner_binding_id=?1 AND object_key=?2", params![binding,object_key])?;
    }
    tx.execute(
        "UPDATE joint_candidate_intents SET cleanup_state=?1 WHERE intent_id=?2",
        params![if has_objects { "pending" } else { "clean" }, a.intent_id],
    )?;
    Ok(())
}

fn finish_publication(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    r: &CandidatePrepareRequest,
    publication: &JointPublication,
) -> Result<()> {
    tx.execute("UPDATE joint_candidate_intents SET state='published',result_json=?1,publication_digest=?3 WHERE intent_id=?2", params![encode(publication)?,a.intent_id,sha256(encode(publication)?.as_bytes())])?;
    tx.execute("UPDATE joint_candidate_attempts SET state='published' WHERE attempt_id=(SELECT selected_attempt_id FROM joint_candidate_intents WHERE intent_id=?1)", [&a.intent_id])?;
    tx.execute(
        "UPDATE joint_operations SET stage='published',publication_json=?1 WHERE id=?2",
        params![encode(publication)?, a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_bindings SET state='active' WHERE id IN (?1,?2)",
        params![r.binding.binding_id, r.root_binding.binding_id],
    )?;
    tx.execute(
        "UPDATE joint_reservations SET state='committed' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute("UPDATE joint_resource_allocations SET state='committed' WHERE intent_id=?1 AND state='reserved'", [&a.intent_id])?;
    register_cleanup(tx, a, r)?;
    release_fences(tx, &a.intent_id)
}

pub(super) fn publish_session(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    record: SessionRecord,
) -> Result<SessionRecord> {
    ownership::unblocked(tx, a)?;
    let (_, stage, old) = operation(tx, a)?;
    let publication = JointPublication::Session {
        record: record.clone(),
    };
    if stage == "published" {
        require(
            old == Some(encode(&publication)?),
            "candidate publication replay changed",
        )?;
        return Ok(record);
    }
    let r = validate_publication(tx, a)?;
    require(
        r.kind == CandidateOperationKind::Open && r.publication_input.as_ref() == Some(&record),
        "candidate Session input mismatch",
    )?;
    let root = native_root(tx, &r.root_binding.binding_id)?
        .ok_or_else(|| conflict("MissingEvidence: Root identity"))?;
    let roots: u64 = tx.query_row(
        "SELECT count(*) FROM joint_objects WHERE binding_id=?1 AND kind='root' AND absent=0",
        [&r.root_binding.binding_id],
        |row| row.get(0),
    )?;
    let children = tx
        .prepare(
            "SELECT native_id FROM joint_objects WHERE binding_id=?1 AND kind='child' AND absent=0",
        )?
        .query_map([&a.binding.binding_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    require(
        roots == 1 && children.len() == 1,
        "MissingEvidence: bootstrap objects",
    )?;
    for (target, binding) in [
        (&root, &r.root_binding.binding_id),
        (&children[0], &a.binding.binding_id),
    ] {
        let evidence: Option<String> = tx.query_row("SELECT observation_id FROM joint_native_observations WHERE intent_id=?1 AND exact_target=?2 AND valid=1 ORDER BY get_order DESC LIMIT 1",params![a.intent_id,target],|row|row.get(0)).optional()?;
        let o = observation(
            tx,
            a,
            &evidence.ok_or_else(|| conflict("MissingEvidence: latest Ready bootstrap"))?,
            target,
            "running",
        )?;
        require(
            o.target_binding_id == *binding,
            "InvalidEvidence: bootstrap owner",
        )?;
        let started: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_steps c JOIN joint_native_steps n USING(intent_id,step) WHERE c.intent_id=?1 AND c.target_binding_id=?2 AND json_extract(n.intent_json,'$.method')='thinkthread.start' AND json_extract(n.intent_json,'$.params.thinkthreadId')=?3 AND json_extract(n.outcome_json,'$.state')='completed' AND c.result_order<(SELECT send_order FROM joint_candidate_steps WHERE intent_id=?1 AND step=?4))",params![a.intent_id,binding,target,o.original_step],|row|row.get(0))?;
        require(started, "MissingEvidence: bootstrap start before exact get")?;
    }
    crate::joint_lifecycle::validate_committed_session(&record, &r.context, CANDIDATE_OWNER_KIND)?;
    tx.execute(
        "INSERT INTO joint_sessions VALUES(?1,?2,?3,'idle',?4,?5)",
        params![
            record.runtime_id,
            a.binding.binding_id,
            record.tenant_id,
            record.updated_at_ms,
            encode(&record)?
        ],
    )?;
    tx.execute(
        "INSERT INTO joint_refs VALUES('session',?1,?2)",
        params![record.runtime_id, a.binding.binding_id],
    )?;
    tx.execute(
        "UPDATE joint_root_state SET lifecycle_state='running' WHERE root_binding_id=?1",
        [&r.root_binding.binding_id],
    )?;
    tx.execute(
        "UPDATE joint_bootstrap_opens SET stage='published' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    finish_publication(tx, a, &r, &publication)?;
    Ok(record)
}

pub(super) fn publish_checkpoint(
    tx: &Transaction<'_>,
    a: &JointAdmission,
    record: crate::JointCheckpointRecord,
) -> Result<crate::JointCheckpointRecord> {
    ownership::unblocked(tx, a)?;
    let (_, stage, old) = operation(tx, a)?;
    let publication = JointPublication::Checkpoint {
        record: record.clone(),
    };
    if stage == "published" {
        require(
            old == Some(encode(&publication)?),
            "candidate publication replay changed",
        )?;
        return Ok(record);
    }
    let r = validate_publication(tx, a)?;
    require(
        r.kind == CandidateOperationKind::Save
            && record.binding == r.binding
            && Some(&record.checkpoint_id) == r.context.checkpoint_id.as_ref()
            && Some(&record.source_runtime_id) == r.context.source_runtime_id.as_ref()
            && record.tenant_id == r.context.tenant_id
            && record.owner_ref == r.context.owner_ref
            && record.runtime_kind == r.context.runtime_kind,
        "candidate checkpoint identity mismatch",
    )?;
    tx.execute(
        "INSERT INTO joint_checkpoints VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            record.checkpoint_id,
            a.binding.binding_id,
            record.tenant_id,
            record.source_runtime_id,
            record.created_by,
            record.created_at_ms,
            encode(&record)?
        ],
    )?;
    tx.execute(
        "INSERT INTO joint_refs VALUES('checkpoint',?1,?2)",
        params![record.checkpoint_id, a.binding.binding_id],
    )?;
    let replicas = tx.prepare("SELECT replica_id FROM joint_candidate_replicas WHERE candidate_binding_id=?1 AND state='stopped_verified' ORDER BY replica_id")?.query_map([&a.binding.binding_id], |row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (slot, replica) in replicas.iter().enumerate() {
        tx.execute(
            "INSERT INTO joint_candidate_slots VALUES(?1,?2,?3,?4)",
            params![a.binding.binding_id, slot as u64, replica, a.generation],
        )?;
    }
    tx.execute("UPDATE joint_candidate_health SET status='available',row_version=row_version+1 WHERE candidate_binding_id=?1", [&a.binding.binding_id])?;
    finish_publication(tx, a, &r, &publication)?;
    Ok(record)
}

pub(super) fn finish_compensation(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    let t = check(tx, a)?;
    let (_, stage, _) = operation(tx, a)?;
    require(
        stage == "compensating",
        "candidate compensation not prepared",
    )?;
    require(!tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE intent_id=?1 AND status='open')",[&a.intent_id],|r|r.get::<_,bool>(0))?,"candidate original effect remains blocked")?;
    settled_native(tx, &a.intent_id)?;
    for (binding, generation) in &t.binding_generations {
        let created: String = tx.query_row(
            "SELECT creation_intent FROM joint_bindings WHERE id=?1",
            [binding],
            |row| row.get(0),
        )?;
        if created != a.intent_id {
            continue;
        }
        let alive: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND absent=0)", params![binding,generation], |row| row.get(0))?;
        require(!alive, "candidate compensation requires exact absence")?;
    }
    tx.execute(
        "UPDATE joint_bindings SET state='removed' WHERE creation_intent=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_operations SET stage='compensated' WHERE id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_candidate_intents SET state='compensated' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_bootstrap_opens SET stage='compensated' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_resource_allocations SET state='released' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_reservations SET state='released' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_dependencies SET state='released' WHERE holder_intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "DELETE FROM joint_public_claims WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    release_fences(tx, &a.intent_id)
}

pub(super) fn begin_compensation(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    check(tx, a)?;
    let (_, stage, _) = operation(tx, a)?;
    if stage == "compensating" {
        return Ok(());
    }
    require(
        stage != "published",
        "published candidate cannot use creation compensation",
    )?;
    require(!tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE intent_id=?1 AND status='open')",[&a.intent_id],|r|r.get::<_,bool>(0))?,"candidate original effect remains blocked")?;
    settled_native(tx, &a.intent_id)?;
    let refs: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_refs r JOIN joint_bindings b ON b.id=r.binding_id WHERE b.creation_intent=?1)", [&a.intent_id], |row|row.get(0))?;
    require(!refs, "candidate compensation has public references")?;
    tx.execute(
        "UPDATE joint_candidate_intents SET state='compensating' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_operations SET stage='compensating' WHERE id=?1",
        [&a.intent_id],
    )?;
    tx.execute(
        "UPDATE joint_bindings SET state='compensating' WHERE creation_intent=?1",
        [&a.intent_id],
    )?;
    tx.execute("UPDATE joint_candidate_attempts SET state='compensating' WHERE intent_id=?1 AND state!='failed'", [&a.intent_id])?;
    Ok(())
}

impl SqliteSessionRepository {
    pub async fn finish_candidate_cleanup(
        &self,
        a: JointAdmission,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            token(tx,&a)?;
            let body: String = tx.query_row("SELECT body FROM joint_candidate_cleanup_plans WHERE cleanup_intent_id=?1", [&a.intent_id], |row|row.get(0))?;
            let mut plan: CandidateCleanupPlan = decode(&body)?;
            if plan.state==CleanupState::Done { return Ok(()); }
            check(tx,&a)?;
            settled_native(tx,&a.intent_id)?;
            for target in &plan.targets {
                let absent: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4 AND absent=1)", params![target.owner_binding_id,target.owner_generation,target.object.kind,target.object.id], |row|row.get(0))?;
                require(absent, "cleanup object absence is not confirmed")?;
                for id in &target.allocation_ids {
                    let (origin,kind,units): (String,String,u32) = tx.query_row("SELECT intent_id,kind,units FROM joint_resource_allocations WHERE allocation_id=?1 AND state='cleanup_pending'", [id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?;
                    let remaining: u32 = tx.query_row("SELECT units FROM joint_reservations WHERE intent_id=?1 AND kind=?2 AND state!='released'", params![origin,kind], |row|row.get(0))?;
                    require(remaining >= units, "cleanup accounting mismatch")?;
                    if remaining == units {
                        tx.execute("UPDATE joint_reservations SET state='released' WHERE intent_id=?1 AND kind=?2", params![origin,kind])?;
                    } else {
                        tx.execute("UPDATE joint_reservations SET units=units-?1 WHERE intent_id=?2 AND kind=?3", params![units,origin,kind])?;
                    }
                    tx.execute("UPDATE joint_resource_allocations SET state='released',release_evidence_id=?1 WHERE allocation_id=?2", params![a.intent_id,id])?;
                }
            }
            plan.state = CleanupState::Done;
            tx.execute("UPDATE joint_candidate_cleanup_targets SET state='released',absence_evidence_id=?1 WHERE plan_id=?2", params![a.intent_id,plan.plan_id])?;
            tx.execute("UPDATE joint_candidate_cleanup_plans SET state='done',body=?1 WHERE plan_id=?2", params![encode(&plan)?,plan.plan_id])?;
            tx.execute("UPDATE joint_operations SET stage='released' WHERE id=?1", [&a.intent_id])?;
            tx.execute("UPDATE joint_candidate_intents SET state='released',cleanup_state='clean' WHERE intent_id=?1", [&a.intent_id])?;
            let remaining: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidate_cleanup_plans WHERE origin_intent_id=?1 AND state!='done')", [&plan.origin_intent_id], |row|row.get(0))?;
            if !remaining { tx.execute("UPDATE joint_candidate_intents SET cleanup_state='clean' WHERE intent_id=?1", [&plan.origin_intent_id])?; }
            release_fences(tx,&a.intent_id)
        }).await
    }
}

impl SqliteSessionRepository {
    pub async fn prepare_candidate_operation(
        &self,
        r: CandidatePrepareRequest,
    ) -> std::result::Result<CandidateAdmission, SessionDomainError> {
        if !matches!(
            r.kind,
            CandidateOperationKind::Open | CandidateOperationKind::Save
        ) {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Runtime,
                capability: "candidate_operation".into(),
            });
        }
        let budgets = self.joint_budget_policy.clone();
        self.joint_transaction(move |tx| {
            let c = &r.context;
            for b in [&r.binding, &r.root_binding] {
                b.validate()?;
                require(b.owner_kind == CANDIDATE_OWNER_KIND && b.configuration_revision == c.configuration_revision, "candidate owner mismatch")?;
            }
            require(c.owner_ref == tenant_key(c.tenant_id.as_deref()) && nonempty(&c.intent_id) && nonempty(&c.runtime_kind) && (c.actor_role != crate::Role::Tenant || c.tenant_id.is_some()), "invalid candidate identity")?;
            require(r.input_digest.len() == 64 && r.policy.target_replicas >= 2 && r.policy.fault_limit > 0 && r.policy.max_primary_attempts == 3 && r.policy.max_prerequisite_repair_attempts == 3 && r.policy.configuration_revision == c.configuration_revision, "invalid candidate policy")?;
            require(r.expected_binding_generation == 1, "GenerationMismatch: new candidate binding")?;
            require(no_credentials(&serde_json::to_value(&r)?), "credential-bearing candidate request")?;
            validate_native(&r.native)?;
            if let Some(old) = tx.query_row("SELECT request_json FROM joint_candidate_intents WHERE intent_id=?1", [&c.intent_id], |row| row.get::<_,String>(0)).optional()? {
                require(old == encode(&r)?, "candidate operation identity changed")?;
                let body: String = tx.query_row("SELECT body FROM joint_candidate_fence_tokens WHERE intent_id=?1", [&c.intent_id], |row| row.get(0))?;
                return decode(&body);
            }
            let bounds=r.policy.resource_size_bounds.as_ref().ok_or_else(||conflict("trusted capacity bounds required before candidate admission"))?;
            let required= u64::from(bounds.disk_units(&r.kind,&r.policy.deployment_fingerprint,r.policy.target_replicas).map_err(|e|conflict(&e.to_string()))?);
            let reserved:u64=r.allocations.iter().filter(|a|a.kind=="disk").map(|a|u64::from(a.units)).sum();
            require(reserved>=required,"calibrated peak disk reservation missing")?;
            let root = key(&r.root_binding.binding_id);
            let tenant = tenant_key(c.tenant_id.as_deref());
            let policy_json = encode(&r.policy)?;
            let budget_json = encode(&budgets.iter().map(|(kind,b)| (kind, (b.total,b.recovery_reserve))).collect::<BTreeMap<_,_>>())?;
            let policy_content = encode(&(policy_json, budget_json))?;
            if let Some(old) = tx.query_row("SELECT policy_json FROM joint_candidate_policy WHERE configuration_revision=?1", [&c.configuration_revision], |row| row.get::<_,String>(0)).optional()? {
                require(old == policy_content, "candidate writer policy changed")?;
            } else {
                tx.execute("INSERT INTO joint_candidate_policy VALUES(?1,?1,?2,?3)", params![c.configuration_revision,policy_content,sha256(policy_content.as_bytes())])?;
            }
            let mut generations = BTreeMap::new();
            let (public_kind, public_id, operation, source) = match r.kind {
                CandidateOperationKind::Open => {
                    require(c.operation == "open" && r.source_binding.is_none() && r.manifest.is_none() && r.binding != r.root_binding, "invalid candidate bootstrap")?;
                    let record = r.publication_input.as_ref().ok_or_else(|| conflict("bootstrap publication input missing"))?;
                    crate::joint_lifecycle::validate_committed_session(record,c,CANDIDATE_OWNER_KIND)?;
                    require(record.execution_backing.joint() == Some(&r.binding) && record.status == SessionStatus::Idle && r.native.method == "thinkthread.create", "invalid bootstrap input")?;
                    insert_binding(tx,&r.root_binding,c,&root,"root",&r.root_binding.binding_id)?;
                    insert_binding(tx,&r.binding,c,&root,"live",&r.root_binding.binding_id)?;
                    tx.execute("INSERT INTO joint_root_state VALUES(?1,?2,NULL,1,'prepared',NULL)", params![r.root_binding.binding_id,r.policy.deployment_fingerprint])?;
                    tx.execute("INSERT INTO joint_roots VALUES(?1,?2,?3,?4,?5)", params![root,CANDIDATE_OWNER_KIND,c.configuration_revision,tenant,r.root_binding.binding_id])?;
                    generations.insert(r.root_binding.binding_id.clone(),1);
                    ("session",record.runtime_id.clone(),"open",record.runtime_id.clone())
                }
                CandidateOperationKind::Save => {
                    require(c.operation == "checkpoint" && r.publication_input.is_none(), "invalid candidate save")?;
                    let root_g = binding_matches(tx,&r.root_binding,c,&root)?;
                    generations.insert(r.root_binding.binding_id.clone(),root_g);
                    let source = r.source_binding.as_ref().ok_or_else(|| conflict("candidate source missing"))?;
                    let source_g = binding_matches(tx,source,c,&root)?;
                    generations.insert(source.binding_id.clone(),source_g);
                    let owned: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_refs WHERE kind='session' AND public_id=?1 AND binding_id=?2)", params![c.source_runtime_id,source.binding_id], |row| row.get(0))?;
                    require(owned, "candidate source does not own Session")?;
                    let idle:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_sessions WHERE runtime_id=?1 AND binding_id=?2 AND status IN ('idle','failed'))",params![c.source_runtime_id,source.binding_id],|row|row.get(0))?;
                    require(idle,"candidate source has an active or unsettled turn")?;
                    let m = r.manifest.as_ref().ok_or_else(|| conflict("candidate manifest missing"))?;
                    require(m.candidate_binding_id == r.binding.binding_id && Some(&m.public_checkpoint_id) == c.checkpoint_id.as_ref() && Some(&m.source_runtime_id) == c.source_runtime_id.as_ref() && m.source_binding_id == source.binding_id && m.source_binding_generation == source_g && m.asset_scope_digest == r.policy.asset_scope_digest, "candidate manifest provenance mismatch")?;
                    insert_binding(tx,&r.binding,c,&root,"candidate",&r.root_binding.binding_id)?;
                    ("checkpoint",m.public_checkpoint_id.clone(),"checkpoint",m.source_runtime_id.clone())
                }
                _ => return Err(conflict("candidate operation is not available")),
            };
            generations.insert(r.binding.binding_id.clone(),1);
            let (split,joint,column) = if public_kind == "session" { ("sessions","joint_sessions","runtime_id") } else { ("checkpoints","joint_checkpoints","checkpoint_id") };
            let exists: bool = tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM {split} WHERE {column}=?1 UNION ALL SELECT 1 FROM {joint} WHERE {column}=?1)"), [&public_id], |row| row.get(0))?;
            require(!exists, "candidate public identity already exists")?;
            tx.execute("INSERT INTO joint_public_claims VALUES(?1,?2,?3)", params![public_kind,public_id,c.intent_id])?;
            let active_sources: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_fences WHERE root_id=?1 AND holder IS NOT NULL)", [&root], |row| row.get(0))?;
            require(!active_sources, "candidate Root has active writers")?;
            let root_epoch = take_fence(tx,"root",&root,&root,&tenant,&c.intent_id)?;
            let k_epoch = if r.kind == CandidateOperationKind::Save { Some(take_fence(tx,"candidate",&r.binding.binding_id,&root,&tenant,&c.intent_id)?) } else { None };
            let legacy = JointPrepareRequest { context: JointOperationContext { operation: operation.into(), ..c.clone() }, binding:r.binding.clone(),root_id:root.clone(),source_id:source,exclusive_root:true,parent_binding:None,reservations:vec![],native:vec![r.native.clone()],publication_input:r.publication_input.clone(),turn:None };
            let joint = JointAdmission { intent_id:c.intent_id.clone(),binding:r.binding.clone(),generation:1,root_epoch,source_epoch:None };
            tx.execute("INSERT INTO joint_operations VALUES(?1,?2,?3,?4,?5,'prepared',NULL)", params![c.intent_id,encode(&legacy)?,encode(&joint)?,r.binding.binding_id,tenant])?;
            let kind = encode(&r.kind)?.trim_matches('"').to_owned();
            tx.execute("INSERT INTO joint_candidate_intents(intent_id,schema_version,kind,candidate_binding_id,expected_binding_generation,input_digest,primary_attempts_used,prerequisite_repair_attempts_used,cleanup_state,state,policy_id,request_json) VALUES(?1,1,?2,?3,1,?4,1,0,'clean','prepared',?5,?6)", params![c.intent_id,kind,r.manifest.as_ref().map(|m| &m.candidate_binding_id),r.input_digest,c.configuration_revision,encode(&r)?])?;
            let attempt = format!("{}:primary:1",c.intent_id);
            tx.execute("INSERT INTO joint_candidate_attempts(attempt_id,intent_id,ordinal,purpose,result_scope,state) VALUES(?1,?2,1,'primary','final','prepared')", params![attempt,c.intent_id])?;
            if r.kind == CandidateOperationKind::Open {
                tx.execute("INSERT INTO joint_bootstrap_opens VALUES(?1,?2,?3,1,1,?4,?5,NULL,NULL,NULL,NULL,'prepared')", params![c.intent_id,r.root_binding.binding_id,r.binding.binding_id,public_id,r.native.step])?;
            }
            allocate(tx,&r,&budgets)?;
            if r.kind==CandidateOperationKind::Open {
                attach_allocation(tx,&joint,&r.binding.binding_id,&JointNativeObject {kind:"public_session".into(),id:public_id.clone()},"session")?;
            }
            if r.kind==CandidateOperationKind::Save {
                attach_allocation(tx,&joint,&r.binding.binding_id,&JointNativeObject {kind:"public_checkpoint".into(),id:public_id.clone()},"checkpoint")?;
            }
            tx.execute("INSERT INTO joint_dependencies VALUES(?1,?2,?3,'root_hold',?4,'held')", params![format!("{}:root-hold",c.intent_id),r.binding.binding_id,r.root_binding.binding_id,c.intent_id])?;

            let t = CandidateAdmission { joint,root_binding_id:r.root_binding.binding_id.clone(),binding_generations:generations,source_epochs:BTreeMap::new(),k_epoch,active_attempt_id:attempt.clone() };
            store_token(tx,&t)?;
            let first_target = if r.kind == CandidateOperationKind::Open { r.root_binding.clone() } else if r.native.method == "thinkthread.get" { r.source_binding.clone().unwrap_or_else(|| r.binding.clone()) } else { r.binding.clone() };
            append(tx,&t.joint,CandidateNativeStep { native:r.native,attempt_id:Some(attempt),sequence:0,target_binding:first_target,source_binding:r.source_binding })?;
            token(tx,&t.joint)
        }).await
    }
}

/// Candidate turns use the existing turn journal, without a publication attempt.
pub(super) fn lifecycle_operation(tx: &Transaction<'_>, a: &JointAdmission) -> Result<bool> {
    let (request, _, _) = operation(tx, a)?;
    Ok(request.context.operation != "turn")
}
fn turn_target(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
) -> Result<(String, String, String, u64, u64)> {
    require(
        r.context.operation == "turn"
            && r.turn.is_some()
            && r.exclusive_root
            && r.native.len() == 1
            && r.native[0].method == "message.send"
            && r.native[0].effect == NativeEffect::Mutate
            && !r.native[0].compensation,
        "candidate admission requires typed ownership or an exact live turn",
    )?;
    let params = r.native[0]
        .params
        .as_object()
        .ok_or_else(|| conflict("Message parameters must be an object"))?;
    require(
        params.len() == 2
            && params
                .get("recipientThinkthreadId")
                .is_some_and(|v| v.is_string())
            && params.get("text").is_some_and(|v| v.is_string())
            && r.turn
                .as_ref()
                .is_some_and(|t| t.input_digest == r.native[0].digest),
        "Message request fields or input digest changed",
    )?;
    let role:Option<(String,String,String,u64)> = tx.query_row("SELECT b.root_id,b.owner_kind,roles.root_binding_id,b.generation FROM joint_bindings b JOIN joint_binding_roles roles ON roles.binding_id=b.id WHERE b.id=?1 AND b.state='active' AND roles.role='live' AND b.revision=?2 AND b.tenant_key=?3 AND b.runtime_kind=?4",params![r.binding.binding_id,r.context.configuration_revision,tenant_key(r.context.tenant_id.as_deref()),r.context.runtime_kind],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional()?;
    let (root, owner, root_binding, generation) =
        role.ok_or_else(|| conflict("Message requires an active live binding"))?;
    require(
        root == r.root_id && owner == CANDIDATE_OWNER_KIND,
        "Message Root or owner mismatch",
    )?;
    let (native_root,root_generation):(String,u64)=tx.query_row("SELECT native_root_id,runtime_generation FROM joint_root_state WHERE root_binding_id=?1 AND lifecycle_state='running' AND recovery_blocker_id IS NULL",[&root_binding],|row|Ok((row.get(0)?,row.get(1)?)))?;
    let targets=tx.prepare("SELECT native_id FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND kind='child' AND absent=0")?.query_map(params![r.binding.binding_id,generation],|row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    require(
        targets.len() == 1,
        "Message live binding does not own exactly one Child",
    )?;
    let child = targets[0].clone();
    let branch:String=tx.query_row("SELECT o.native_id FROM joint_objects o JOIN joint_native_lineage l ON l.owner_binding_id=o.binding_id AND l.kind='child' AND l.native_id=?1 WHERE o.binding_id=?2 AND o.generation=?3 AND o.kind='branch' AND o.absent=0 AND l.native_parent_id=?4",params![child,r.binding.binding_id,generation,native_root],|row|row.get(0))?;
    require(
        r.native[0].params["recipientThinkthreadId"] == child,
        "Message recipient is not the exact live Child",
    )?;
    let blocked:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE root_binding_id=?1 AND status='open' AND blocker_id!=?2)",params![root_binding,format!("candidate-message:{}",r.context.intent_id)],|row|row.get(0))?;
    require(!blocked, "Message Root recovery blocked")?;
    Ok((root_binding, child, branch, root_generation, generation))
}
pub(super) fn validate_turn_request(tx: &Transaction<'_>, r: &JointPrepareRequest) -> Result<()> {
    turn_target(tx, r).map(|_| ())
}
pub(super) fn register_turn_target(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
) -> Result<()> {
    let (root, child, branch, root_generation, generation) = turn_target(tx, r)?;
    let epoch = take_fence(
        tx,
        "source",
        &format!("native:{child}"),
        &r.root_id,
        &tenant_key(r.context.tenant_id.as_deref()),
        &a.intent_id,
    )?;
    tx.execute(
        "INSERT INTO joint_candidate_turn_targets VALUES(?1,?2,?3,?4,?5,?6,?7,NULL)",
        params![
            a.intent_id,
            root,
            child,
            branch,
            root_generation,
            generation,
            epoch
        ],
    )?;
    // A pending Message invalidates old Ready/capture observations before dispatch.
    tx.execute(
        "UPDATE joint_native_observations SET valid=0 WHERE exact_target=?1 AND valid=1",
        [&child],
    )?;
    tx.execute("UPDATE joint_pair_evidence SET validity='invalid',invalid_reason='live Message admitted' WHERE native_child_id=?1 AND validity='valid'",[&child])?;
    Ok(())
}
pub(super) fn check_turn_target(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
) -> Result<()> {
    let target = turn_target(tx, r)?;
    let steps = tx
        .prepare(
            "SELECT intent_json,operation_id,digest FROM joint_native_steps WHERE intent_id=?1",
        )?
        .query_map([&a.intent_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    require(
        steps.len() == 1,
        "Message must retain exactly one native step",
    )?;
    let stored_native: JointNativeIntent = serde_json::from_str(&steps[0].0)?;
    require(
        stored_native == r.native[0]
            && steps[0].1 == stored_native.operation_id
            && steps[0].2 == stored_native.digest,
        "Message stored step differs from the original request",
    )?;
    let stored:(String,String,String,u64,u64,u64)=tx.query_row("SELECT root_binding_id,native_child_id,branch_id,root_runtime_generation,binding_generation,native_source_epoch FROM joint_candidate_turn_targets WHERE intent_id=?1",[&a.intent_id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)))?;
    require(
        target == (stored.0, stored.1.clone(), stored.2, stored.3, stored.4),
        "Message target generation changed",
    )?;
    let good:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_fences WHERE kind='source' AND id=?1 AND root_id=?2 AND epoch=?3 AND holder=?4)",params![format!("native:{}",stored.1),r.root_id,stored.5,a.intent_id],|row|row.get(0))?;
    require(good, "Message exact Child fence changed")
}

impl SqliteSessionRepository {
    pub async fn record_candidate_turn_observation(
        &self,
        a: JointAdmission,
        message: serde_json::Value,
        view: serde_json::Value,
    ) -> std::result::Result<bool, SessionDomainError> {
        self.joint_transaction(move |tx| {
            let (r,stage,_)=operation(tx,&a)?;check_fences(tx,&r,&a)?;check_turn_target(tx,&r,&a)?;
            require(stage!="settled","turn already settled")?;
            let (_,child,branch,_,_)=turn_target(tx,&r)?;
            let root:String=tx.query_row("SELECT native_root_id FROM joint_root_state WHERE root_binding_id=(SELECT root_binding_id FROM joint_candidate_turn_targets WHERE intent_id=?1)",[&a.intent_id],|row|row.get(0))?;
            let outcome:String=tx.query_row("SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",params![a.intent_id,r.native[0].step],|row|row.get(0))?;
            let outcome:JointNativeOutcome=decode(&outcome)?;
            require(outcome.resources.iter().any(|o|o.kind=="message" && Some(o.id.as_str())==message["messageId"].as_str()) && message["recipientThinkthreadId"]==child && message["text"]==r.native[0].params["text"] && message["truncated"]==false && ["completed","failed","cancelled"].contains(&message["state"].as_str().unwrap_or("")),"terminal Message identity mismatch")?;
            require(view["thinkthreadId"]==child && view["rootId"]==root && view["parentId"]==root && view["fsBranchId"]==branch,"turn observation target changed")?;
            let ready=view["state"].as_str().is_some_and(|s|s.eq_ignore_ascii_case("running")) && view["sessionState"].as_str().is_some_and(|s|s.eq_ignore_ascii_case("ready")) && view["needsRecovery"]==false;
            tx.execute("UPDATE joint_candidate_turn_targets SET observation_json=?1 WHERE intent_id=?2",params![encode(&serde_json::json!({"message":message,"view":view,"ready":ready}))?,a.intent_id])?;
            if ready {
                tx.execute("UPDATE joint_recovery_blockers SET status='resolved',resolution_evidence_id=?1 WHERE blocker_id=?2",params![sha256(encode(&(message,view))?.as_bytes()),format!("candidate-message:{}",a.intent_id)])?;
            } else { block_turn(tx,&r,&a,"terminal Message lacks fresh Ready")?; }
            Ok(ready)
        }).await
    }
}

pub(super) fn require_turn_ready(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
    terminal: &JointTurnTerminal,
) -> Result<()> {
    check_turn_target(tx, r, a)?;
    let blocked: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM joint_recovery_blockers WHERE intent_id=?1 AND status='open')",
        [&a.intent_id],
        |row| row.get(0),
    )?;
    require(!blocked, "Message observation remains blocked")?;
    let raw: Option<String> = tx.query_row(
        "SELECT observation_json FROM joint_candidate_turn_targets WHERE intent_id=?1",
        [&a.intent_id],
        |row| row.get(0),
    )?;
    let proof: serde_json::Value =
        decode(&raw.ok_or_else(|| conflict("turn has no settled Ready observation"))?)?;
    require(
        proof["ready"] == true
            && proof["message"]["messageId"].as_str() == terminal.message_id.as_deref(),
        "turn terminal cannot release a source without current Ready",
    )?;
    if terminal.failure.is_none() {
        require(
            proof["message"]["state"] == "completed"
                && proof["message"]["replyTruncated"] == false
                && proof["message"]["replyText"].as_str() == terminal.reply.as_deref(),
            "turn reply is not the complete observed Message",
        )?;
    }
    Ok(())
}

fn block_turn(
    tx: &Transaction<'_>,
    r: &JointPrepareRequest,
    a: &JointAdmission,
    reason: &str,
) -> Result<()> {
    let (root, _, _, _, _) = turn_target(tx, r)?;
    let blocker = format!("candidate-message:{}", a.intent_id);
    tx.execute("INSERT INTO joint_recovery_blockers VALUES(?1,?2,NULL,NULL,?3,NULL,?4,?5,'open',NULL) ON CONFLICT(blocker_id) DO UPDATE SET status='open',reason=excluded.reason,resolution_evidence_id=NULL",params![blocker,root,a.intent_id,r.native[0].operation_id,reason])?;
    Ok(())
}
impl SqliteSessionRepository {
    pub async fn block_candidate_turn(
        &self,
        a: JointAdmission,
        reason: String,
    ) -> std::result::Result<(), SessionDomainError> {
        self.joint_transaction(move |tx| {
            let (r, _, _) = operation(tx, &a)?;
            check_fences(tx, &r, &a)?;
            check_turn_target(tx, &r, &a)?;
            block_turn(tx, &r, &a, &reason)
        })
        .await
    }
}
