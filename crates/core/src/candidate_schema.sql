CREATE TABLE joint_schema_migrations (
    version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
    applied_at_ms INTEGER NOT NULL
);
CREATE TABLE joint_binding_roles (
    binding_id TEXT PRIMARY KEY REFERENCES joint_bindings(id), schema_version INTEGER NOT NULL CHECK(schema_version=1),
    role TEXT NOT NULL CHECK(role IN ('root','live','candidate')),
    root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id)
);
CREATE TABLE joint_root_state (
    root_binding_id TEXT PRIMARY KEY REFERENCES joint_bindings(id), deployment_id TEXT NOT NULL,
    native_root_id TEXT UNIQUE, runtime_generation INTEGER NOT NULL CHECK(runtime_generation>0),
    lifecycle_state TEXT NOT NULL CHECK(lifecycle_state IN ('prepared','running','stopped','unknown','needs_recovery','cleanup_pending','removed')),
    recovery_blocker_id TEXT
);
CREATE TABLE joint_candidate_policy (
    policy_id TEXT PRIMARY KEY, configuration_revision TEXT UNIQUE NOT NULL,
    policy_json TEXT NOT NULL, policy_hash TEXT NOT NULL
);
CREATE TABLE joint_candidate_intents (
    intent_id TEXT PRIMARY KEY REFERENCES joint_operations(id), schema_version INTEGER NOT NULL CHECK(schema_version=1),
    kind TEXT NOT NULL CHECK(kind IN ('open','save','load','repair','delete','live_close','root_lifecycle','cleanup')),
    candidate_binding_id TEXT REFERENCES joint_bindings(id), expected_binding_generation INTEGER NOT NULL,
    input_digest TEXT NOT NULL, primary_attempts_used INTEGER NOT NULL DEFAULT 0 CHECK(primary_attempts_used BETWEEN 0 AND 3),
    prerequisite_repair_attempts_used INTEGER NOT NULL DEFAULT 0 CHECK(prerequisite_repair_attempts_used BETWEEN 0 AND 3),
    selected_attempt_id TEXT, publication_digest TEXT, result_json TEXT,
    cleanup_state TEXT NOT NULL CHECK(cleanup_state IN ('pending','clean','blocked')),
    delegated_by TEXT REFERENCES joint_operations(id), delegated_fence_token TEXT,
    state TEXT NOT NULL CHECK(state IN ('prepared','executing','unknown','blocked','verified','published','compensating','compensated','released','suspended_waiting_dependency')),
    policy_id TEXT NOT NULL REFERENCES joint_candidate_policy(policy_id), request_json TEXT NOT NULL
);
CREATE TABLE joint_bootstrap_opens (
    intent_id TEXT PRIMARY KEY REFERENCES joint_candidate_intents(intent_id),
    root_binding_id TEXT UNIQUE NOT NULL REFERENCES joint_bindings(id),
    live_binding_id TEXT UNIQUE NOT NULL REFERENCES joint_bindings(id),
    root_binding_generation INTEGER NOT NULL, live_binding_generation INTEGER NOT NULL,
    target_runtime_id TEXT UNIQUE NOT NULL, create_step TEXT NOT NULL, root_start_step TEXT,
    child_fork_step TEXT, child_start_step TEXT, ready_observation_id TEXT,
    stage TEXT NOT NULL CHECK(stage IN ('prepared','executing','unknown','verified','published','compensating','compensated'))
);
CREATE TABLE joint_candidate_attempts (
    attempt_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES joint_candidate_intents(intent_id),
    ordinal INTEGER NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('primary','repair_prerequisite')),
    result_scope TEXT NOT NULL, source_replica_id TEXT, source_replica_generation INTEGER,
    expected_k_generation INTEGER,
    state TEXT NOT NULL CHECK(state IN ('prepared','executing','unknown','failed','verified','selected','published','compensating','compensated')),
    failure_uuid TEXT, failure_reason TEXT, settlement_evidence_id TEXT,
    request_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE(intent_id,ordinal)
);
CREATE TABLE joint_candidate_repair_results (
    intent_id TEXT NOT NULL REFERENCES joint_candidate_intents(intent_id), result_scope TEXT NOT NULL,
    selected_attempt_id TEXT NOT NULL REFERENCES joint_candidate_attempts(attempt_id),
    expected_k_generation INTEGER NOT NULL, result_k_generation INTEGER,
    stage TEXT NOT NULL CHECK(stage IN ('prepared','published')), result_json TEXT,
    PRIMARY KEY(intent_id,result_scope)
);
CREATE TABLE joint_candidate_steps (
    intent_id TEXT NOT NULL, step TEXT NOT NULL, attempt_id TEXT REFERENCES joint_candidate_attempts(attempt_id),
    sequence INTEGER NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('forward','compensation','observe')),
    target_binding_id TEXT NOT NULL REFERENCES joint_bindings(id), target_object_key TEXT,
    source_replica_generation INTEGER, capture_request_id TEXT, request_digest TEXT,
    body TEXT NOT NULL, PRIMARY KEY(intent_id,step),
    FOREIGN KEY(intent_id,step) REFERENCES joint_native_steps(intent_id,step)
);
CREATE TABLE joint_candidate_fence_tokens (
    intent_id TEXT PRIMARY KEY REFERENCES joint_candidate_intents(intent_id), root_epoch INTEGER NOT NULL,
    k_epoch INTEGER, binding_generation INTEGER NOT NULL, binding_generations TEXT NOT NULL,
    source_epochs TEXT NOT NULL, active_attempt_id TEXT, body TEXT NOT NULL
);
CREATE TABLE joint_candidate_manifests (
    candidate_binding_id TEXT PRIMARY KEY REFERENCES joint_bindings(id), public_checkpoint_id TEXT UNIQUE NOT NULL,
    tenant_key TEXT NOT NULL, root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    source_runtime_id TEXT NOT NULL, source_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    source_binding_generation INTEGER NOT NULL, committed_boundary TEXT NOT NULL,
    agent_digest TEXT NOT NULL, host_manifest_digest TEXT NOT NULL, host_rules_version INTEGER NOT NULL,
    deployment_fingerprint TEXT NOT NULL, sdk_fingerprint TEXT NOT NULL, session_format TEXT NOT NULL,
    asset_scope_digest TEXT NOT NULL, target_replicas INTEGER NOT NULL CHECK(target_replicas>=2),
    creation_intent_id TEXT NOT NULL REFERENCES joint_operations(id), body TEXT NOT NULL
);
CREATE TRIGGER candidate_manifest_immutable BEFORE UPDATE ON joint_candidate_manifests
    BEGIN SELECT RAISE(ABORT,'candidate content is immutable'); END;
CREATE TABLE joint_candidate_provenance (
    candidate_binding_id TEXT PRIMARY KEY REFERENCES joint_candidate_manifests(candidate_binding_id),
    source_runtime_id TEXT NOT NULL, source_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    source_generation INTEGER NOT NULL, boundary_proof_id TEXT NOT NULL
);
CREATE TABLE joint_native_lineage (
    root_id TEXT NOT NULL, kind TEXT NOT NULL, native_id TEXT NOT NULL,
    owner_binding_id TEXT NOT NULL REFERENCES joint_bindings(id), owner_binding_generation INTEGER NOT NULL,
    native_parent_id TEXT, fork_source_id TEXT, replica_id TEXT,
    creation_attempt_id TEXT REFERENCES joint_candidate_attempts(attempt_id),
    PRIMARY KEY(root_id,kind,native_id)
);
CREATE TABLE joint_dependencies (
    dependency_id TEXT PRIMARY KEY, from_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    to_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    kind TEXT NOT NULL CHECK(kind IN ('root_hold','candidate_pin','operation_pin')),
    holder_intent_id TEXT REFERENCES joint_operations(id), state TEXT NOT NULL CHECK(state IN ('held','released'))
);
CREATE UNIQUE INDEX candidate_dependency_held ON joint_dependencies(from_binding_id,to_binding_id,kind,coalesce(holder_intent_id,'')) WHERE state='held';
CREATE TABLE joint_candidate_replicas (
    replica_id TEXT PRIMARY KEY, candidate_binding_id TEXT NOT NULL REFERENCES joint_candidate_manifests(candidate_binding_id),
    owner_binding_generation INTEGER NOT NULL, root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    native_child_id TEXT NOT NULL, branch_id TEXT NOT NULL, replica_generation INTEGER NOT NULL CHECK(replica_generation>0),
    state TEXT NOT NULL CHECK(state IN ('stopped_verified','active','unknown','needs_recovery','cleanup_pending','removed')),
    verified_generation INTEGER, verification_id TEXT, active_attempt_id TEXT, recovery_blocker_id TEXT,
    row_version INTEGER NOT NULL, body TEXT NOT NULL
);
CREATE UNIQUE INDEX candidate_replica_identity ON joint_candidate_replicas(root_binding_id,native_child_id) WHERE state!='removed';
CREATE TABLE joint_candidate_slots (
    candidate_binding_id TEXT NOT NULL REFERENCES joint_candidate_manifests(candidate_binding_id), slot_no INTEGER NOT NULL,
    replica_id TEXT NOT NULL UNIQUE REFERENCES joint_candidate_replicas(replica_id), binding_generation INTEGER NOT NULL,
    PRIMARY KEY(candidate_binding_id,slot_no)
);
CREATE TABLE joint_pair_evidence (
    evidence_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES joint_candidate_intents(intent_id),
    attempt_id TEXT NOT NULL REFERENCES joint_candidate_attempts(attempt_id), target_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    target_binding_generation INTEGER NOT NULL, replica_id TEXT, replica_generation INTEGER,
    root_runtime_generation INTEGER NOT NULL, native_child_id TEXT NOT NULL, branch_id TEXT NOT NULL,
    capture_step TEXT NOT NULL, native_checkpoint_id TEXT NOT NULL, content_revision TEXT NOT NULL,
    agent_digest TEXT NOT NULL, host_manifest_digest TEXT NOT NULL, host_report_id TEXT NOT NULL,
    asset_scope_digest TEXT NOT NULL, root_epoch INTEGER NOT NULL, k_epoch INTEGER,
    source_epochs TEXT NOT NULL, ready_observation TEXT NOT NULL, stop_observation TEXT,
    validity TEXT NOT NULL CHECK(validity IN ('valid','invalid')), invalid_reason TEXT, body TEXT NOT NULL
);
CREATE TABLE joint_native_observations (
    observation_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES joint_operations(id), attempt_id TEXT,
    method TEXT NOT NULL, exact_target TEXT NOT NULL, original_uuid TEXT, root_runtime_generation INTEGER NOT NULL,
    fence_token_digest TEXT NOT NULL, observed_state TEXT NOT NULL, session_ready INTEGER,
    needs_recovery INTEGER NOT NULL, result_digest TEXT NOT NULL, observed_at_ms INTEGER NOT NULL,
    settlement_evidence_digest TEXT, body TEXT NOT NULL
);
CREATE TABLE joint_recovery_blockers (
    blocker_id TEXT PRIMARY KEY, root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    candidate_binding_id TEXT, replica_id TEXT, intent_id TEXT NOT NULL REFERENCES joint_operations(id),
    attempt_id TEXT, original_uuid TEXT, reason TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('open','resolved')), resolution_evidence_id TEXT
);
CREATE TABLE joint_resource_allocations (
    allocation_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES joint_operations(id), attempt_id TEXT,
    kind TEXT NOT NULL CHECK(kind IN ('session','root','replica','checkpoint','repair','disk')),
    class TEXT NOT NULL CHECK(class IN ('ordinary','recovery')), units INTEGER NOT NULL CHECK(units>0),
    owner_binding_id TEXT NOT NULL REFERENCES joint_bindings(id), object_key TEXT,
    state TEXT NOT NULL CHECK(state IN ('reserved','committed','cleanup_pending','released')),
    release_evidence_id TEXT
);
CREATE TABLE joint_candidate_fault_budget (
    candidate_binding_id TEXT PRIMARY KEY REFERENCES joint_candidate_manifests(candidate_binding_id),
    "limit" INTEGER NOT NULL CHECK("limit">0), used INTEGER NOT NULL CHECK(used BETWEEN 0 AND "limit"),
    policy_revision TEXT NOT NULL, row_version INTEGER NOT NULL
);
CREATE TABLE joint_candidate_failures (
    failure_id TEXT PRIMARY KEY, candidate_binding_id TEXT NOT NULL REFERENCES joint_candidate_manifests(candidate_binding_id),
    original_uuid TEXT NOT NULL, evidence_id TEXT NOT NULL, confirmed_at_ms INTEGER NOT NULL, charged INTEGER NOT NULL,
    UNIQUE(candidate_binding_id,original_uuid)
);
CREATE TABLE joint_candidate_failure_objects (
    failure_id TEXT NOT NULL REFERENCES joint_candidate_failures(failure_id), candidate_binding_id TEXT NOT NULL,
    replica_id TEXT NOT NULL REFERENCES joint_candidate_replicas(replica_id), replica_generation INTEGER NOT NULL,
    evidence_id TEXT NOT NULL, PRIMARY KEY(failure_id,replica_id,replica_generation),
    UNIQUE(candidate_binding_id,replica_id,replica_generation)
);
CREATE TABLE joint_root_failure_observations (
    observation_uuid TEXT PRIMARY KEY, root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id),
    runtime_generation INTEGER NOT NULL, evidence_digest TEXT NOT NULL
);
CREATE TABLE joint_candidate_health (
    candidate_binding_id TEXT PRIMARY KEY REFERENCES joint_candidate_manifests(candidate_binding_id),
    status TEXT NOT NULL CHECK(status IN ('available','degraded','needs_recovery','deleting')),
    reason TEXT, row_version INTEGER NOT NULL
);
CREATE TABLE joint_host_reports (
    report_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL REFERENCES joint_candidate_intents(intent_id), attempt_id TEXT NOT NULL,
    expected_manifest_digest TEXT NOT NULL, actual_manifest_digest TEXT NOT NULL, rules_version INTEGER NOT NULL,
    equivalent INTEGER NOT NULL, required_differences TEXT NOT NULL, hardlink_differences TEXT NOT NULL,
    mtime_differences TEXT NOT NULL, scope_digest TEXT NOT NULL, evidence_digest TEXT NOT NULL, body TEXT NOT NULL
);
CREATE TABLE joint_candidate_cleanup_plans (
    plan_id TEXT PRIMARY KEY, origin_intent_id TEXT NOT NULL REFERENCES joint_operations(id), origin_attempt_id TEXT,
    root_binding_id TEXT NOT NULL REFERENCES joint_bindings(id), candidate_binding_id TEXT,
    reason TEXT NOT NULL CHECK(reason IN ('proof_gc','failed_attempt','retired_replica','live_residue')),
    cleanup_intent_id TEXT UNIQUE REFERENCES joint_operations(id),
    state TEXT NOT NULL CHECK(state IN ('pending','prepared','blocked','waiting_dependency','done')),
    body TEXT NOT NULL
);
CREATE TABLE joint_candidate_cleanup_targets (
    plan_id TEXT NOT NULL REFERENCES joint_candidate_cleanup_plans(plan_id), object_key TEXT NOT NULL,
    owner_binding_id TEXT NOT NULL REFERENCES joint_bindings(id), owner_generation INTEGER NOT NULL,
    allocation_ids TEXT NOT NULL, dependency_snapshot_digest TEXT NOT NULL, absence_evidence_id TEXT,
    state TEXT NOT NULL CHECK(state IN ('pending','claimed','absent','released')),
    PRIMARY KEY(plan_id,object_key)
);
CREATE UNIQUE INDEX candidate_cleanup_object_claim ON joint_candidate_cleanup_targets(object_key) WHERE state!='released';
