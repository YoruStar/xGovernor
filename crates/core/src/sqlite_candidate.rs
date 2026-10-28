//! Candidate bookkeeping shares the Session database and its writer transaction.
use crate::{sqlite_joint::*, *};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

const SCHEMA: &str = "
CREATE TABLE joint_candidate_schema(version INTEGER PRIMARY KEY CHECK(version=1),checksum TEXT NOT NULL);
CREATE TABLE joint_candidates_v1(binding_id TEXT PRIMARY KEY REFERENCES joint_bindings(id),generation INTEGER NOT NULL,public_checkpoint_id TEXT NOT NULL UNIQUE,save_intent_id TEXT NOT NULL UNIQUE REFERENCES joint_operations(id),root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),root_generation INTEGER NOT NULL,lifecycle_parent_id TEXT NOT NULL,provenance_json TEXT NOT NULL,backing_id TEXT UNIQUE,backing_branch_id TEXT,paired_checkpoint_id TEXT UNIQUE,source_proof_checkpoint_id TEXT UNIQUE,state TEXT NOT NULL,verification_json TEXT NOT NULL,blocker_json TEXT);
CREATE TABLE joint_candidate_allocations_v1(intent_id TEXT NOT NULL REFERENCES joint_operations(id),allocation_key TEXT NOT NULL,binding_id TEXT NOT NULL REFERENCES joint_bindings(id),generation INTEGER NOT NULL,kind TEXT NOT NULL,runtime_scope TEXT NOT NULL,source_key TEXT,target_key TEXT,state TEXT NOT NULL CHECK(state IN ('reserved','owned','released')),native_kind TEXT,native_id TEXT,origin_step TEXT,release_step TEXT,release_evidence_json TEXT,PRIMARY KEY(intent_id,allocation_key));
CREATE UNIQUE INDEX joint_candidate_native_slot ON joint_candidate_allocations_v1(runtime_scope,native_kind,native_id) WHERE state!='released' AND native_id IS NOT NULL;
CREATE INDEX joint_candidate_runtime_count ON joint_candidate_allocations_v1(runtime_scope,kind,state);
CREATE INDEX joint_candidate_source_count ON joint_candidate_allocations_v1(runtime_scope,source_key,state);
CREATE INDEX joint_candidate_target_count ON joint_candidate_allocations_v1(runtime_scope,target_key,state);
CREATE TABLE joint_cleanup_items_v1(cleanup_id TEXT PRIMARY KEY,origin_intent_id TEXT NOT NULL REFERENCES joint_operations(id),origin_step TEXT NOT NULL,binding_id TEXT NOT NULL REFERENCES joint_bindings(id),generation INTEGER NOT NULL,root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),root_generation INTEGER NOT NULL,runtime_scope TEXT NOT NULL,resource_kind TEXT NOT NULL CHECK(resource_kind='proof_checkpoint'),native_id TEXT NOT NULL,allocation_key TEXT NOT NULL,state TEXT NOT NULL,holder_intent_id TEXT REFERENCES joint_operations(id),body TEXT NOT NULL,UNIQUE(origin_intent_id,resource_kind,native_id),FOREIGN KEY(origin_intent_id,allocation_key) REFERENCES joint_candidate_allocations_v1(intent_id,allocation_key));
CREATE INDEX joint_candidate_cleanup_pending ON joint_cleanup_items_v1(state,runtime_scope);
";

pub(crate) fn validate_existing(conn: &Connection) -> rusqlite::Result<bool> {
    let count: u32 = conn.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('joint_candidate_schema','joint_candidates_v1','joint_candidate_allocations_v1','joint_cleanup_items_v1')", [], |r| r.get(0))?;
    if count == 0 {
        return Ok(false);
    }
    if count != 4 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let versions: Vec<(u32, String)> = conn
        .prepare("SELECT version,checksum FROM joint_candidate_schema")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    if versions != vec![(1, host_bytes_digest(SCHEMA.as_bytes()))] {
        return Err(rusqlite::Error::InvalidQuery);
    }
    for statement in SCHEMA.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let words: Vec<_> = statement.split_whitespace().collect();
        let name = if words[1] == "UNIQUE" {
            words[3]
        } else {
            words[2]
        };
        let name = name.split('(').next().unwrap();
        let stored: Option<String> = conn
            .query_row("SELECT sql FROM sqlite_master WHERE name=?1", [name], |r| {
                r.get(0)
            })
            .optional()?;
        if stored.as_deref().map(str::trim) != Some(statement) {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    conn.prepare("SELECT binding_id,generation,public_checkpoint_id,save_intent_id,root_binding_id,root_generation,lifecycle_parent_id,provenance_json,backing_id,backing_branch_id,paired_checkpoint_id,source_proof_checkpoint_id,state,verification_json,blocker_json FROM joint_candidates_v1 LIMIT 0")?;
    conn.prepare("SELECT intent_id,allocation_key,binding_id,generation,kind,runtime_scope,source_key,target_key,state,native_kind,native_id,origin_step,release_step,release_evidence_json FROM joint_candidate_allocations_v1 LIMIT 0")?;
    conn.prepare("SELECT cleanup_id,origin_intent_id,origin_step,binding_id,generation,root_binding_id,root_generation,runtime_scope,resource_kind,native_id,allocation_key,state,holder_intent_id,body FROM joint_cleanup_items_v1 LIMIT 0")?;
    let mut rows=conn.prepare("SELECT binding_id,generation,root_binding_id,root_generation,lifecycle_parent_id,verification_json FROM joint_candidates_v1")?;
    let states = rows.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, u64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, u64>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;
    for row in states {
        let (binding, generation, root, root_generation, parent, body) = row?;
        let state: JointCandidateStateV1 =
            serde_json::from_str(&body).map_err(|_| rusqlite::Error::InvalidQuery)?;
        if state.schema_version != 1
            || state.provenance.schema_version != 1
            || state.binding.binding_id != binding
            || state.generation != generation
            || generation == 0
            || state.root_binding.binding_id != root
            || state.root_generation != root_generation
            || root_generation == 0
            || state.lifecycle_parent_id != parent
            || state.root_binding != state.provenance.root_binding
            || state.root_generation != state.provenance.root_generation
            || state.lifecycle_parent_id != state.provenance.native_root_id
            || state.logical_root_id.is_empty()
            || state.provenance.source_native_id.is_empty()
            || state.provenance.runtime_scope.is_empty()
            || state.provenance.policy.validate().is_err()
        {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    Ok(true)
}

pub(crate) fn init(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    if !validate_existing(tx)? {
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO joint_candidate_schema VALUES(1,?1)",
            [host_bytes_digest(SCHEMA.as_bytes())],
        )?;
    }
    Ok(())
}

pub(crate) fn load(tx: &Connection, binding_id: &str) -> Result<Option<JointCandidateStateV1>> {
    if !validate_existing(tx)? {
        return Ok(None);
    }
    let raw: Option<String> = tx
        .query_row(
            "SELECT verification_json FROM joint_candidates_v1 WHERE binding_id=?1",
            [binding_id],
            |r| r.get(0),
        )
        .optional()?;
    raw.as_deref().map(decode).transpose()
}
pub(crate) fn store(tx: &Connection, k: &JointCandidateStateV1) -> Result<()> {
    tx.execute("UPDATE joint_candidates_v1 SET backing_id=?2,backing_branch_id=?3,paired_checkpoint_id=?4,source_proof_checkpoint_id=?5,state=?6,verification_json=?7,blocker_json=?8 WHERE binding_id=?1 AND generation=?9", params![k.binding.binding_id,k.backing_id,k.backing_branch_id,k.paired_checkpoint_id,k.source_proof_checkpoint_id,k.state,encode(k)?,k.blocker,k.generation])?;
    Ok(())
}
fn candidate(request: &JointPrepareRequest) -> Result<&JointCandidatePrepareV1> {
    request
        .candidate
        .as_ref()
        .ok_or_else(|| conflict("candidate preparation missing"))
}

pub(crate) fn validate_prepare(
    tx: &Transaction<'_>,
    request: &JointPrepareRequest,
    policy: Option<&JointCandidateCountPolicyV1>,
) -> Result<()> {
    let c = candidate(request)?;
    if !validate_existing(tx)?
        || policy != Some(&c.policy)
        || c.schema_version != 1
        || request.context.operation != "checkpoint"
        || request.exclusive_root
        || request.parent_binding.as_ref() != c.source_snapshot.execution_backing.joint()
        || request.source_id != c.source_snapshot.runtime_id
        || c.source_native_id.is_empty()
        || c.native_root_id.is_empty()
        || c.runtime_scope.is_empty()
        || c.root_binding.owner_kind != request.binding.owner_kind
        || c.root_binding.configuration_revision != request.binding.configuration_revision
    {
        return Err(conflict("candidate source or policy mismatch"));
    }
    c.policy.validate()?;
    let configured: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='execution_configurations')",
        [],
        |r| r.get(0),
    )?;
    if configured {
        let raw: String = tx.query_row(
            "SELECT references_json FROM execution_configurations WHERE revision=?1",
            [&c.root_binding.configuration_revision],
            |r| r.get(0),
        )?;
        let refs: serde_json::Value = decode(&raw)?;
        let state = refs["state_root"]
            .as_str()
            .ok_or_else(|| conflict("candidate Runtime identity absent"))?;
        let runtime = refs["runtime_root"]
            .as_str()
            .ok_or_else(|| conflict("candidate Runtime transport identity absent"))?;
        let ambiguous:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_configurations WHERE json_extract(references_json,'$.runtime_root')=?1 AND json_extract(references_json,'$.state_root')!=?2)",params![runtime,state],|r|r.get(0))?;
        if ambiguous {
            return Err(conflict("candidate Runtime has multiple state identities"));
        }
        if c.runtime_scope != format!("management/state-v1:{state}") {
            return Err(conflict("candidate Runtime identity mismatch"));
        }
    }

    let first = request
        .native
        .first()
        .ok_or_else(|| conflict("candidate source capture missing"))?;
    first.validate_candidate_identity()?;
    let identity = first
        .journal
        .as_ref()
        .ok_or_else(|| conflict("candidate initial identity missing"))?;
    if request.native.len() != 1
        || first.method != "checkpoint.create"
        || first.effect != NativeEffect::Create
        || identity.seq != 0
        || identity.logical_action != "source_capture"
        || identity.target.id != c.source_native_id
        || identity.domain_request_id != format!("req-{}", first.operation_id)
    {
        return Err(conflict("invalid candidate initial step"));
    }

    let source: String = tx.query_row("SELECT s.body FROM joint_sessions s JOIN joint_bindings b ON b.id=s.binding_id WHERE s.runtime_id=?1 AND b.generation=?2 AND b.state='active' AND b.root_id=?3",params![request.source_id,c.source_generation,request.root_id],|r|r.get(0))?;
    if encode(&decode::<SessionRecord>(&source)?)? != encode(&c.source_snapshot)?
        || !matches!(
            c.source_snapshot.status,
            SessionStatus::Idle | SessionStatus::Failed
        )
        || c.source_snapshot.last_error.as_deref() == Some("message_execution_invalidated")
    {
        return Err(conflict("candidate source snapshot changed"));
    }
    let turn: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM joint_turns WHERE runtime_id=?1 AND terminal_json IS NULL)",
        [&request.source_id],
        |r| r.get(0),
    )?;
    let root: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_roots r JOIN joint_bindings b ON r.binding_id=b.id JOIN joint_objects o ON o.binding_id=b.id AND o.generation=b.generation WHERE r.id=?1 AND b.id=?2 AND b.generation=?3 AND b.state='active' AND o.kind='root' AND o.native_id=?4 AND o.absent=0)",params![request.root_id,c.root_binding.binding_id,c.root_generation,c.native_root_id],|r|r.get(0))?;
    if turn || !root {
        return Err(conflict("candidate Root or active turn mismatch"));
    }
    let source_owned: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_objects WHERE binding_id=?1 AND generation=?2 AND native_id=?3 AND kind IN ('root','child') AND absent=0)",params![request.parent_binding.as_ref().unwrap().binding_id,c.source_generation,c.source_native_id],|r|r.get(0))?;
    if !source_owned {
        return Err(conflict("candidate source is not owned"));
    }
    check_counts(tx, &c.runtime_scope, &c.policy)?;
    Ok(())
}

pub(crate) fn prepare(
    tx: &Transaction<'_>,
    request: &JointPrepareRequest,
    admission: &mut JointAdmission,
) -> Result<()> {
    let c = candidate(request)?;
    let k = JointCandidateStateV1 {
        schema_version: 1,
        public_checkpoint_id: request.context.checkpoint_id.clone().unwrap(),
        binding: admission.binding.clone(),
        generation: admission.generation,
        save_intent_id: admission.intent_id.clone(),
        root_binding: c.root_binding.clone(),
        root_generation: c.root_generation,
        logical_root_id: request.root_id.clone(),
        lifecycle_parent_id: c.native_root_id.clone(),
        provenance: c.clone(),
        backing_id: None,
        backing_branch_id: None,
        paired_checkpoint_id: None,
        source_proof_checkpoint_id: None,
        source_capture: None,
        backing_capture: None,
        state: "preparing".into(),
        blocker: None,
        owner_intent_id: Some(admission.intent_id.clone()),
        owner_epoch: 1,
    };
    tx.execute("INSERT INTO joint_candidates_v1 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,NULL,NULL,NULL,NULL,'preparing',?9,NULL)",params![k.binding.binding_id,k.generation,k.public_checkpoint_id,k.save_intent_id,k.root_binding.binding_id,k.root_generation,k.lifecycle_parent_id,encode(c)?,encode(&k)?])?;
    tx.execute(
        "INSERT INTO joint_fences VALUES('candidate',?1,?2,?3,1,?4)",
        params![
            k.binding.binding_id,
            request.root_id,
            tenant_key(request.context.tenant_id.as_deref()),
            admission.intent_id
        ],
    )?;
    admission.candidate_epoch = Some(1);
    let pending = format!("pending/{}", admission.intent_id);
    for (key, kind, source, target) in [
        ("backing", "backing_child", None, None),
        (
            "proof",
            "proof_checkpoint",
            Some(c.source_native_id.as_str()),
            None,
        ),
        (
            "retained",
            "retained_checkpoint",
            Some(pending.as_str()),
            None,
        ),
        ("runtime_transaction", "active_checkpoint", None, None),
        (
            "source_transaction",
            "target_checkpoint",
            None,
            Some(c.source_native_id.as_str()),
        ),
        (
            "backing_transaction",
            "target_checkpoint",
            None,
            Some(pending.as_str()),
        ),
    ] {
        tx.execute("INSERT INTO joint_candidate_allocations_v1 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'reserved',NULL,NULL,NULL,NULL,NULL)",params![admission.intent_id,key,k.binding.binding_id,k.generation,kind,c.runtime_scope,source,target])?;
    }
    check_counts(tx, &c.runtime_scope, &c.policy)?;
    tx.execute(
        "UPDATE joint_operations SET admission_json=?2 WHERE id=?1",
        params![admission.intent_id, encode(admission)?],
    )?;
    Ok(())
}
pub(crate) fn check_counts(
    tx: &Connection,
    scope: &str,
    p: &JointCandidateCountPolicyV1,
) -> Result<()> {
    let configured: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='execution_configurations')",
        [],
        |r| r.get(0),
    )?;
    let mut roots = std::collections::BTreeSet::<String>::new();
    let mut known_roots = std::collections::BTreeSet::<String>::new();
    if configured {
        let mut stmt=tx.prepare("SELECT r.id,c.references_json FROM joint_roots r JOIN joint_bindings b ON b.id=r.binding_id LEFT JOIN execution_configurations c ON c.revision=b.revision")?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?;
        for row in rows {
            let (root, body) = row?;
            known_roots.insert(root.clone());
            let refs: serde_json::Value = decode(
                body.as_deref()
                    .ok_or_else(|| conflict("Runtime configuration missing"))?,
            )?;
            let state = refs["state_root"]
                .as_str()
                .ok_or_else(|| conflict("Runtime state identity missing"))?;
            if scope == format!("management/state-v1:{state}") {
                roots.insert(root);
            }
        }
    } else {
        // A bare repository has no verified Runtime partition. It can admit
        // only one scope, so missing configuration cannot split its counts.
        let other:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidates_v1 WHERE json_extract(provenance_json,'$.runtime_scope')!=?1)",[scope],|r|r.get(0))?;
        if other {
            return Err(conflict("unverified Runtime partition"));
        }
        roots = tx
            .prepare("SELECT id FROM joint_roots")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
    }
    known_roots.extend(roots.iter().cloned());
    let scoped_roots = roots;
    let roots = encode(&scoped_roots)?;
    // Count a binding's represented peak separately so creation reservations
    // contribute only their unconsumed units, even after an observed deletion.
    let represented = |kind: &str, binding: Option<&str>, consumed: bool| -> Result<u64> {
        let reserved:u64=tx.query_row("SELECT count(*) FROM joint_candidate_allocations_v1 a JOIN joint_bindings b ON b.id=a.binding_id WHERE b.root_id IN (SELECT value FROM json_each(?1)) AND a.kind=?2 AND (a.state!='released' OR (?4 AND a.native_id IS NOT NULL)) AND (?3 IS NULL OR b.id=?3)",params![roots,kind,binding,consumed],|r|r.get(0))?;
        let objects: u64 = if ["root", "live_child", "pending_child"].contains(&kind) {
            tx.query_row("SELECT count(*) FROM joint_objects o WHERE (?4 OR o.absent=0) AND o.root_id IN (SELECT value FROM json_each(?1)) AND (?3 IS NULL OR o.binding_id=?3) AND ((?2='root' AND o.kind='root') OR (o.kind='child' AND ?2 IN ('live_child','pending_child') AND NOT EXISTS(SELECT 1 FROM joint_candidates_v1 k WHERE k.binding_id=o.binding_id) AND ((?4 OR (?2='live_child' AND EXISTS(SELECT 1 FROM joint_sessions s JOIN joint_bindings live ON live.id=s.binding_id WHERE s.binding_id=o.binding_id AND live.generation=o.generation)) OR (?2='pending_child' AND NOT EXISTS(SELECT 1 FROM joint_sessions s JOIN joint_bindings live ON live.id=s.binding_id WHERE s.binding_id=o.binding_id AND live.generation=o.generation)))))) AND NOT EXISTS(SELECT 1 FROM joint_candidate_allocations_v1 a WHERE a.binding_id=o.binding_id AND a.native_kind=o.kind AND a.native_id=o.native_id AND a.kind=?2 AND (a.state!='released' OR (?4 AND a.native_id IS NOT NULL)))",params![roots,kind,binding,consumed],|r|r.get(0))?
        } else {
            0
        };
        reserved
            .checked_add(objects)
            .ok_or_else(|| conflict("candidate count overflow"))
    };
    let mut unconsumed = std::collections::BTreeMap::<String, u64>::new();
    let mut reservations=tx.prepare("SELECT r.intent_id,r.kind,r.units,r.state,o.binding_id,b.creation_intent,b.root_id FROM joint_reservations r LEFT JOIN joint_operations o ON o.id=r.intent_id LEFT JOIN joint_bindings b ON b.id=o.binding_id WHERE r.state!='released'")?;
    let entries = reservations.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, u64>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
        ))
    })?;
    for entry in entries {
        let (intent, kind, units, state, binding, creation, root) = entry?;
        let (Some(binding), Some(creation), Some(root)) = (binding, creation, root) else {
            return Err(conflict("reservation ownership is unknown"));
        };
        if !known_roots.contains(&root) {
            return Err(conflict("reservation Runtime is unknown"));
        }
        if !scoped_roots.contains(&root) {
            continue;
        }
        if !["reserved", "committed"].contains(&state.as_str()) || units == 0 || creation != intent
        {
            return Err(conflict("reservation creation identity is unknown"));
        }
        if kind == "session" {
            // Root/direct reserves both the public Session and its native Root.
            let root_units:u64=tx.query_row("SELECT coalesce(sum(units),0) FROM joint_reservations WHERE intent_id=?1 AND kind='root' AND state!='released'",[&intent],|r|r.get(0))?;
            let published_child:u64=tx.query_row("SELECT count(*) FROM joint_objects o JOIN joint_sessions s ON s.binding_id=o.binding_id WHERE o.binding_id=?1 AND o.kind='child'",[&binding],|r|r.get(0))?;
            let loading: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_operations WHERE id=?1 AND json_extract(request_json,'$.candidate_load') IS NOT NULL AND EXISTS(SELECT 1 FROM joint_candidate_allocations_v1 WHERE intent_id=?1 AND allocation_key='live'))", [&intent], |r| r.get(0))?;
            if root_units < units && published_child < units && !loading {
                return Err(conflict("Session reservation native peak is unknown"));
            }
            continue;
        }
        if kind == "checkpoint" {
            // Candidate allocations already represent proof and retained peaks;
            // the generic public checkpoint reservation adds no native object.
            let candidate:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_candidates_v1 WHERE save_intent_id=?1 AND binding_id=?2)",params![intent,binding],|r|r.get(0))?;
            if !candidate {
                return Err(conflict("checkpoint reservation native kind is unknown"));
            }
            continue;
        }
        if !p.limits.contains_key(&kind) {
            return Err(conflict("reservation native kind is unknown"));
        }
        let remaining = units.saturating_sub(represented(&kind, Some(&binding), true)?);
        if remaining > 0 && ["proof_checkpoint", "retained_checkpoint"].contains(&kind.as_str()) {
            return Err(conflict("reservation checkpoint source is unknown"));
        }
        let total = unconsumed.entry(kind).or_default();
        *total = total
            .checked_add(remaining)
            .ok_or_else(|| conflict("reservation count overflow"))?;
    }
    let count = |kind: &str| -> Result<u64> {
        represented(kind, None, false)?
            .checked_add(unconsumed.get(kind).copied().unwrap_or(0))
            .ok_or_else(|| conflict("candidate count overflow"))
    };
    for (kind, limit) in &p.limits {
        if count(kind)? > u64::from(*limit) {
            return Err(conflict("candidate resource count exceeded"));
        }
    }
    if count("proof_checkpoint")? + count("retained_checkpoint")?
        > u64::from(p.retained_per_runtime)
        || count("active_checkpoint")? > u64::from(p.active_per_runtime)
    {
        return Err(conflict("candidate Runtime count exceeded"));
    }
    let retained:u64=tx.query_row("SELECT coalesce(max(n),0) FROM (SELECT count(*) n FROM joint_candidate_allocations_v1 a JOIN joint_bindings b ON b.id=a.binding_id WHERE b.root_id IN (SELECT value FROM json_each(?1)) AND a.kind IN ('retained_checkpoint','proof_checkpoint') AND a.state!='released' GROUP BY a.source_key)",[&roots],|r|r.get(0))?;
    let active:u64=tx.query_row("SELECT coalesce(max(n),0) FROM (SELECT count(*) n FROM joint_candidate_allocations_v1 a JOIN joint_bindings b ON b.id=a.binding_id WHERE b.root_id IN (SELECT value FROM json_each(?1)) AND a.kind='target_checkpoint' AND a.state!='released' GROUP BY a.target_key)",[&roots],|r|r.get(0))?;
    if retained > u64::from(p.retained_per_source) || active > u64::from(p.active_per_target) {
        return Err(conflict("candidate target count exceeded"));
    }
    Ok(())
}

pub(crate) fn check_owner(tx: &Connection, a: &JointAdmission) -> Result<()> {
    let k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate state missing"))?;
    let (epoch, holder): (u64, Option<String>) = tx.query_row(
        "SELECT epoch,holder FROM joint_fences WHERE kind='candidate' AND id=?1",
        [&a.binding.binding_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if a.candidate_epoch != Some(epoch)
        || holder.as_deref() != Some(&a.intent_id)
        || k.generation != a.generation
    {
        return Err(conflict("candidate owner changed"));
    }
    Ok(())
}

pub(crate) fn validate_step(
    tx: &Connection,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<()> {
    n.validate_candidate_identity()?;
    let j = n.journal.as_ref().unwrap();
    if !n.compensation {
        let expected = ["source_capture", "fork", "start", "backing_capture", "stop"];
        if expected.get(j.seq as usize).copied() != Some(j.logical_action.as_str())
            || j.attempt_no != 1
        {
            return Err(conflict("candidate primary sequence invalid"));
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
            Err(conflict("candidate step changed"))
        };
    }
    let seq:Option<u32>=tx.query_row("SELECT max(json_extract(intent_json,'$.journal.seq')) FROM joint_native_steps WHERE intent_id=?1",[&a.intent_id],|r|r.get(0))?;
    if j.seq != seq.map_or(0, |x| x + 1) {
        return Err(conflict("candidate step order changed"));
    }
    let unsettled:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND (outcome_json IS NULL OR json_extract(outcome_json,'$.state') IN ('accepted','unknown','needs_recovery')))",[&a.intent_id],|r|r.get(0))?;
    if unsettled {
        return Err(conflict("candidate predecessor is not settled"));
    }
    Ok(())
}

pub(crate) fn before_claim(
    tx: &Connection,
    a: &JointAdmission,
    n: &JointNativeIntent,
) -> Result<()> {
    n.validate_candidate_identity()?;
    if !n.compensation {
        check_startup_decision(tx, a)?;
    }
    check_owner(tx, a)?;
    let k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate state missing"))?;
    if k.blocker.is_some() {
        return Err(conflict("candidate has a persistent blocker"));
    }
    if !n.compensation {
        let sent:u32=tx.query_row("SELECT count(*) FROM joint_native_steps WHERE intent_id=?1 AND outcome_json IS NOT NULL AND coalesce(json_extract(intent_json,'$.compensation'),0)=0",[&a.intent_id],|r|r.get(0))?;
        if sent >= k.provenance.policy.max_primary_attempts {
            return Err(conflict("candidate attempt limit exceeded"));
        }
        check_counts(tx, &k.provenance.runtime_scope, &k.provenance.policy)?;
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
    let mut k =
        load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate state missing"))?;
    let j = n
        .journal
        .as_ref()
        .ok_or_else(|| conflict("candidate step identity missing"))?;
    let is_query = outcome.observations.iter().any(|o| o.origin == "query");
    let old: Option<String> = tx.query_row(
        "SELECT outcome_json FROM joint_native_steps WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, n.step],
        |r| r.get(0),
    )?;
    if let Some(raw) = old {
        let old: JointNativeOutcome = decode(&raw)?;
        outcome.query_attempts = old.query_attempts.saturating_add(u32::from(is_query));
        for o in old.resources {
            if !outcome.resources.contains(&o) {
                outcome.resources.push(o);
            }
        }
        let incoming = std::mem::take(&mut outcome.observations);
        outcome.observations = old.observations;
        for o in incoming {
            if !outcome
                .observations
                .iter()
                .any(|x| x.observation_id == o.observation_id)
            {
                outcome.observations.push(o);
            }
        }
    }
    if outcome.query_attempts >= k.provenance.policy.max_observations {
        outcome.state = NativeOperationState::NeedsRecovery;
        k.blocker = Some("observation_budget_exhausted".into());
    }
    if outcome.observations.len() > k.provenance.policy.max_observations as usize {
        return Err(conflict("candidate observation limit exceeded"));
    }
    let mut terminal: Option<&str> = None;
    let mut identity_conflict = false;
    let mut unverified_resources = std::collections::BTreeSet::new();
    let latest = outcome.observations.last().cloned();
    for o in &outcome.observations {
        if o.domain_request_id != j.domain_request_id {
            return Err(conflict("candidate request identity mismatch"));
        }
        if ["succeeded", "failed"].contains(&o.domain_state.as_str()) {
            if terminal.is_some_and(|old| old != o.domain_state) {
                k.blocker = Some("conflicting_domain_terminal".into());
            }
            terminal = Some(&o.domain_state);
        }

        for resource in &o.partial {
            if !outcome.resources.contains(resource) {
                outcome.resources.push(resource.clone());
            }
        }
        if ["source_capture", "backing_capture"].contains(&j.logical_action.as_str()) {
            if let Some(id) = o
                .result
                .get("checkpointId")
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
                .or_else(|| {
                    o.result
                        .get("result")
                        .and_then(|v| v.get("checkpointId"))
                        .and_then(|v| v.as_str())
                })
            {
                let old = if j.logical_action == "source_capture" {
                    &k.source_proof_checkpoint_id
                } else {
                    &k.paired_checkpoint_id
                };
                if old.as_deref().is_some_and(|old| old != id) {
                    identity_conflict = true;
                    unverified_resources.insert(id.to_owned());
                    continue;
                }
                let slot = if j.logical_action == "source_capture" {
                    k.source_proof_checkpoint_id = Some(id.into());
                    "proof"
                } else {
                    k.paired_checkpoint_id = Some(id.into());
                    "retained"
                };
                own_slot(tx, a, slot, "checkpoint", id, &n.step)?;
            }
        }
        if let Some(capture) = &o.capture {
            if capture.request_id != j.domain_request_id
                || capture.source_id != j.target.id
                || capture.source_state != "Running"
                || capture.checkpoint_id.is_empty()
                || capture.snapshot_id.is_empty()
                || capture.session_artifact_digest.is_empty()
                || capture.content_revision.is_empty()
            {
                return Err(conflict("candidate capture evidence mismatch"));
            }
            let (slot, dest) = if j.logical_action == "source_capture" {
                k.source_proof_checkpoint_id = Some(capture.checkpoint_id.clone());
                ("proof", &mut k.source_capture)
            } else if j.logical_action == "backing_capture" {
                k.paired_checkpoint_id = Some(capture.checkpoint_id.clone());
                ("retained", &mut k.backing_capture)
            } else {
                return Err(conflict("capture action changed"));
            };
            if dest.as_ref().is_some_and(|old| old != capture) {
                return Err(conflict("candidate capture changed"));
            }
            *dest = Some(capture.clone());
            own_slot(tx, a, slot, "checkpoint", &capture.checkpoint_id, &n.step)?;
        }
        if j.logical_action == "fork" {
            if let Some(id) = o
                .result
                .get("thinkthreadId")
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
            {
                // A reported creation must never transfer ownership of its
                // source or lifecycle parent to a compensating candidate.
                if id == k.provenance.source_native_id || id == k.lifecycle_parent_id {
                    k.blocker = Some("fork_identity_alias".into());
                    continue;
                }
                if k.backing_id.as_deref().is_some_and(|old| old != id) {
                    identity_conflict = true;
                    unverified_resources.insert(id.to_owned());
                    if let Some(branch) = o.result["fsBranchId"].as_str() {
                        unverified_resources.insert(branch.to_owned());
                    }
                    continue;
                }
                let branch = o
                    .result
                    .get("fsBranchId")
                    .and_then(|v| v.as_str())
                    .filter(|v| !v.is_empty());
                if branch.is_none() {
                    k.backing_id = Some(id.into());
                    own_slot(tx, a, "backing", "child", id, &n.step)?;
                    k.blocker = Some("main_effect_identity_mismatch".into());
                    continue;
                }
                let branch = branch.unwrap();
                if k.backing_id.as_deref().is_some_and(|old| old != id)
                    || k.backing_branch_id
                        .as_deref()
                        .is_some_and(|old| old != branch)
                {
                    identity_conflict = true;
                    unverified_resources.insert(id.to_owned());
                    unverified_resources.insert(branch.to_owned());
                    continue;
                }
                k.backing_id = Some(id.into());
                k.backing_branch_id = Some(branch.into());
                own_slot(tx, a, "backing", "child", id, &n.step)?;
                own_object(tx, a, &k.logical_root_id, "branch", branch)?;
                tx.execute("UPDATE joint_candidate_allocations_v1 SET source_key=?2 WHERE intent_id=?1 AND allocation_key='retained'",params![a.intent_id,id])?;
                tx.execute("UPDATE joint_candidate_allocations_v1 SET target_key=?2 WHERE intent_id=?1 AND allocation_key='backing_transaction'",params![a.intent_id,id])?;
            }
        }
        if n.effect == NativeEffect::Remove && o.domain_state == "succeeded" {
            let removed = if n.method == "checkpoint.remove" {
                o.result["kind"] == "removed" && o.result["checkpointId"] == j.target.id
            } else {
                o.result["targets"].as_array().is_some_and(|targets| {
                    targets
                        .iter()
                        .any(|t| t["thinkthreadId"] == j.target.id && t["status"] == "removed")
                })
            };
            if removed {
                release_object(tx, a, &j.target, n, &encode(o)?)?;
            }
        }
    }
    if let Some(latest) = latest {
        if !matches!(
            k.blocker.as_deref(),
            Some(
                "conflicting_domain_terminal"
                    | "observation_budget_exhausted"
                    | "fork_identity_alias"
            )
        ) {
            k.blocker = latest.blocker;
        }
    }
    if identity_conflict {
        k.blocker = Some("main_effect_identity_mismatch".into());
        outcome.state = NativeOperationState::NeedsRecovery;
    }
    for resource in &outcome.resources {
        if n.effect == NativeEffect::Create
            && k.blocker.as_deref() != Some("fork_identity_alias")
            && !unverified_resources.contains(&resource.id)
        {
            own_object(tx, a, &k.logical_root_id, &resource.kind, &resource.id)?;
        }
    }
    for o in &outcome.observations {
        if o.result["derivationCleaned"] == true {
            let code = o.result["error"]["code"].as_str().unwrap_or("");
            if n.method != "thinkthread.fork"
                || o.domain_state != "failed"
                || !["ChildDerivationFailed", "FsDerivationFailed"].contains(&code)
                || o.result["freshError"] != "ThinkThreadNotFound"
            {
                return Err(conflict("invalid derivation cleanup evidence"));
            }
            for (kind, field) in [
                ("attempted_child", "thinkthreadId"),
                ("attempted_fs_snapshot", "fsSnapshotId"),
            ] {
                if let Some(id) = o.result["error"]["details"][field].as_str() {
                    own_object(tx, a, &k.logical_root_id, kind, id)?;
                    tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4",params![a.binding.binding_id,a.generation,kind,id])?;
                }
            }
            tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released',release_step=?2,release_evidence_json=?3 WHERE intent_id=?1 AND allocation_key='backing'",params![a.intent_id,n.step,encode(o)?])?;
        }
    }
    if k.blocker.is_some() {
        k.state = "blocked".into();
        outcome.state = NativeOperationState::NeedsRecovery;
    }
    tx.execute(
        "UPDATE joint_native_steps SET outcome_json=?3 WHERE intent_id=?1 AND step=?2",
        params![a.intent_id, n.step, encode(&outcome)?],
    )?;
    tx.execute("UPDATE joint_operations SET stage=CASE WHEN stage='compensating' THEN stage ELSE 'accepted' END WHERE id=?1",[&a.intent_id])?;
    store(tx, &k)
}
fn own_object(tx: &Connection, a: &JointAdmission, root: &str, kind: &str, id: &str) -> Result<()> {
    tx.execute("INSERT INTO joint_objects VALUES(?1,?2,?3,?4,?5,0) ON CONFLICT(binding_id,generation,kind,native_id) DO NOTHING",params![a.binding.binding_id,a.generation,root,kind,id])?;
    Ok(())
}
fn own_slot(
    tx: &Connection,
    a: &JointAdmission,
    key: &str,
    kind: &str,
    id: &str,
    step: &str,
) -> Result<()> {
    let k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate missing"))?;
    let changed=tx.execute("UPDATE joint_candidate_allocations_v1 SET state='owned',native_kind=?3,native_id=?4,origin_step=?5 WHERE intent_id=?1 AND allocation_key=?2 AND state!='released' AND (native_id IS NULL OR native_id=?4)",params![a.intent_id,key,kind,id,step])?;
    if changed != 1 {
        return Err(conflict("candidate allocation mismatch"));
    }
    own_object(tx, a, &k.logical_root_id, kind, id)
}
fn release_object(
    tx: &Connection,
    a: &JointAdmission,
    target: &JointNativeObject,
    n: &JointNativeIntent,
    evidence: &str,
) -> Result<()> {
    let changed=tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind=?3 AND native_id=?4",params![a.binding.binding_id,a.generation,target.kind,target.id])?;
    if changed != 1 {
        return Err(conflict("candidate deletion does not own target"));
    }
    tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released',release_step=?3,release_evidence_json=?4 WHERE intent_id=?1 AND native_kind=?5 AND native_id=?2",params![a.intent_id,target.id,n.step,evidence,target.kind])?;
    if target.kind == "child" {
        let k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate missing"))?;
        if k.backing_id.as_deref() == Some(&target.id) {
            tx.execute("UPDATE joint_objects SET absent=1 WHERE binding_id=?1 AND generation=?2 AND kind='branch' AND native_id=?3",params![a.binding.binding_id,a.generation,k.backing_branch_id])?;
        }
    }
    Ok(())
}

/// A locally rejected startup can only be reconciled and compensated.
pub(crate) fn check_startup_decision(tx: &Connection, a: &JointAdmission) -> Result<()> {
    let rejected: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps n,json_each(json_extract(n.outcome_json,'$.observations')) o WHERE n.intent_id=?1 AND json_extract(o.value,'$.origin')='startup_input' AND json_extract(o.value,'$.result.startupInput.publish')=0)", [&a.intent_id], |r|r.get(0))?;
    if rejected {
        return Err(conflict("startup input rejected publication"));
    }
    Ok(())
}

pub(crate) fn publish(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    check_startup_decision(tx, a)?;
    check_owner(tx, a)?;
    let mut k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate missing"))?;
    let source = k
        .source_capture
        .as_ref()
        .ok_or_else(|| conflict("source capture missing"))?;
    let backing = k
        .backing_capture
        .as_ref()
        .ok_or_else(|| conflict("backing capture missing"))?;
    if k.blocker.is_some()
        || k.backing_id.as_deref() != Some(&backing.source_id)
        || k.backing_branch_id != backing.branch_id
        || source.source_id != k.provenance.source_native_id
        || source.session_format != backing.session_format
    {
        return Err(conflict("candidate pair verification failed"));
    }
    let fork: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps n,json_each(json_extract(n.outcome_json,'$.observations')) e WHERE n.intent_id=?1 AND json_extract(n.intent_json,'$.journal.logical_action')='fork' AND json_extract(n.outcome_json,'$.state')='completed' AND json_extract(e.value,'$.domain_state')='succeeded' AND json_extract(e.value,'$.result.thinkthreadId')=?2 AND json_extract(e.value,'$.result.sourceThinkthreadId')=?3 AND json_extract(e.value,'$.result.parentThinkthreadId')=?4 AND json_extract(e.value,'$.result.fsBranchId')=?5 AND json_extract(e.value,'$.fresh_view.thinkthreadId')=?2 AND json_extract(e.value,'$.fresh_view.rootId')=?4 AND json_extract(e.value,'$.fresh_view.parentId')=?4 AND json_extract(e.value,'$.fresh_view.derivation.sourceThinkthreadId')=?3 AND json_extract(e.value,'$.fresh_view.fsBranchId')=?5)", params![a.intent_id,k.backing_id,k.provenance.source_native_id,k.lifecycle_parent_id,k.backing_branch_id], |r| r.get(0))?;
    if !fork {
        return Err(conflict("candidate fork identity chain is not verified"));
    }
    let started:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps n,json_each(json_extract(n.outcome_json,'$.observations')) o WHERE n.intent_id=?1 AND json_extract(n.intent_json,'$.journal.logical_action')='start' AND json_extract(n.outcome_json,'$.state')='completed' AND json_extract(o.value,'$.domain_state')='succeeded' AND json_extract(o.value,'$.result.thinkthreadId')=?2 AND json_extract(o.value,'$.fresh_view.thinkthreadId')=?2 AND lower(json_extract(o.value,'$.fresh_view.state'))='running' AND lower(json_extract(o.value,'$.fresh_view.sessionState'))='ready')",params![a.intent_id,k.backing_id],|r|r.get(0))?;
    if !started {
        return Err(conflict("candidate start main effect is not verified"));
    }
    let stopped:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM joint_native_steps WHERE intent_id=?1 AND json_extract(intent_json,'$.journal.logical_action')='stop' AND json_extract(outcome_json,'$.state')='completed' AND EXISTS(SELECT 1 FROM json_each(json_extract(outcome_json,'$.observations')) WHERE json_extract(value,'$.domain_state')='succeeded' AND lower(json_extract(value,'$.fresh_view.state'))='stopped' AND json_extract(value,'$.fresh_view.thinkthreadId')=?2))",params![a.intent_id,k.backing_id],|r|r.get(0))?;
    if !stopped {
        return Err(conflict("candidate stop is not verified"));
    }
    let proof = k
        .source_proof_checkpoint_id
        .clone()
        .ok_or_else(|| conflict("candidate proof missing"))?;
    if k.paired_checkpoint_id.as_ref() == Some(&proof) {
        return Err(conflict("candidate proof aliases retained checkpoint"));
    }
    let cleanup = JointCleanupItemV1 {
        schema_version: 1,
        cleanup_id: format!("{}/source-proof", a.intent_id),
        origin_intent_id: a.intent_id.clone(),
        origin_step: "0000-source_capture".into(),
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
        reason: "source_proof".into(),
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
    tx.execute("UPDATE joint_candidate_allocations_v1 SET state='released' WHERE intent_id=?1 AND kind IN ('active_checkpoint','target_checkpoint')",[&a.intent_id])?;
    k.state = "available".into();
    k.owner_intent_id = None;
    store(tx, &k)
}

pub(crate) fn finish_compensation(tx: &Transaction<'_>, a: &JointAdmission) -> Result<()> {
    let mut k = load(tx, &a.binding.binding_id)?.ok_or_else(|| conflict("candidate missing"))?;
    if k.blocker.is_some() {
        return Err(conflict("candidate effects are not located"));
    }
    tx.execute(
        "UPDATE joint_candidate_allocations_v1 SET state='released' WHERE intent_id=?1",
        [&a.intent_id],
    )?;
    k.state = "compensated".into();
    k.owner_intent_id = None;
    store(tx, &k)
}

pub(crate) fn unprotected_refs(tx: &Connection, binding: &str) -> Result<u64> {
    if !validate_existing(tx)? {
        return Ok(tx.query_row(
            "SELECT count(*) FROM joint_refs WHERE binding_id=?1",
            [binding],
            |r| r.get(0),
        )?);
    }
    Ok(tx.query_row("SELECT count(*) FROM joint_refs r WHERE r.binding_id=?1 AND NOT ((r.kind='binding' AND EXISTS(SELECT 1 FROM joint_candidates_v1 k JOIN joint_bindings b ON b.id=k.binding_id WHERE k.binding_id=r.public_id AND k.root_binding_id=r.binding_id AND k.generation=b.generation AND k.state!='compensated')) OR (r.kind='binding' AND EXISTS(SELECT 1 FROM joint_bindings live JOIN joint_operations o ON o.id=live.creation_intent JOIN joint_candidates_v1 k ON k.binding_id=json_extract(o.request_json,'$.candidate_load.binding.binding_id') WHERE live.id=r.public_id AND k.root_binding_id=r.binding_id AND live.root_id=json_extract(k.verification_json,'$.logical_root_id') AND live.parent_id=k.root_binding_id AND live.state IN ('prepared','active','compensating') AND json_extract(o.request_json,'$.candidate_load.generation')=k.generation)) OR (r.kind IN ('candidate_pending','candidate_live') AND EXISTS(SELECT 1 FROM joint_bindings live JOIN joint_operations o ON o.id=live.creation_intent JOIN joint_candidates_v1 k ON k.binding_id=r.binding_id WHERE live.id=r.public_id AND json_extract(o.request_json,'$.candidate_load.binding.binding_id')=k.binding_id AND json_extract(o.request_json,'$.candidate_load.generation')=k.generation AND live.parent_id=k.root_binding_id AND live.root_id=json_extract(k.verification_json,'$.logical_root_id') AND ((r.kind='candidate_pending' AND live.state IN ('prepared','compensating') AND o.stage NOT IN ('published','compensated','released')) OR (r.kind='candidate_live' AND live.state='active' AND o.stage='published' AND EXISTS(SELECT 1 FROM joint_sessions s WHERE s.binding_id=live.id))))) OR (r.kind='proof_cleanup' AND EXISTS(SELECT 1 FROM joint_cleanup_items_v1 c WHERE c.cleanup_id=r.public_id AND c.root_binding_id=r.binding_id AND c.state!='done')))",[binding],|r|r.get(0))?)
}

impl SqliteSessionRepository {
    pub fn with_joint_candidate_transactions(
        mut self,
        policy: JointCandidateCountPolicyV1,
    ) -> std::result::Result<Self, SessionDomainError> {
        policy.validate()?;
        #[cfg(unix)]
        if self.deployment.is_none() {
            return Err(unsupported_joint("candidate_deployment"));
        }
        {
            let mut conn = self
                .conn
                .lock()
                .map_err(|_| unsupported_joint("candidate_schema"))?;
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|_| unsupported_joint("candidate_schema"))?;
            crate::sqlite_repository::verify_writer(
                &tx,
                #[cfg(unix)]
                self.deployment.as_deref(),
            )
            .map_err(|_| unsupported_joint("candidate_writer"))?;
            init(&tx).map_err(|_| unsupported_joint("candidate_schema"))?;
            tx.commit()
                .map_err(|_| unsupported_joint("candidate_schema"))?;
        }
        #[cfg(unix)]
        self.deployment
            .as_ref()
            .ok_or_else(|| unsupported_joint("candidate_deployment"))?
            .install_content_guard(&self)?;
        self.candidate_policy = Some(policy);
        Ok(self)
    }
    pub async fn get_joint_operation(
        &self,
        admission: JointAdmission,
    ) -> std::result::Result<JointOperationRecordV1, SessionDomainError> {
        self.joint_transaction(move|tx|{
            let (request,stage,publication)=operation(tx,&admission)?;
            let rows=tx.prepare("SELECT intent_json,outcome_json FROM joint_native_steps WHERE intent_id=?1 ORDER BY step")?.query_map([&admission.intent_id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let native=rows.into_iter().map(|(n,o)|Ok((decode(&n)?,o.as_deref().map(decode).transpose()?))).collect::<Result<_>>()?;
            Ok(JointOperationRecordV1 {operation:JointPendingOperation{request,admission,stage,native},publication:publication.as_deref().map(decode).transpose()?})
        }).await
    }
    pub async fn find_joint_operation(
        &self,
        intent_id: String,
    ) -> std::result::Result<Option<JointOperationRecordV1>, SessionDomainError> {
        self.joint_transaction(move |tx| {
            let admission: Option<String> = tx
                .query_row(
                    "SELECT admission_json FROM joint_operations WHERE id=?1",
                    [intent_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(admission) = admission else { return Ok(None) };
            let admission: JointAdmission = decode(&admission)?;
            let (request, stage, publication) = operation(tx, &admission)?;
            let rows = tx.prepare("SELECT intent_json,outcome_json FROM joint_native_steps WHERE intent_id=?1 ORDER BY step")?
                .query_map([&admission.intent_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let native = rows.into_iter().map(|(n, o)| Ok((decode(&n)?, o.as_deref().map(decode).transpose()?))).collect::<Result<_>>()?;
            Ok(Some(JointOperationRecordV1 {
                operation: JointPendingOperation { request, admission, stage, native },
                publication: publication.as_deref().map(decode).transpose()?,
            }))
        }).await
    }
}
