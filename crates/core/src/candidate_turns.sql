CREATE TABLE joint_candidate_turn_targets (
    intent_id TEXT PRIMARY KEY REFERENCES joint_turns(intent_id),
    root_binding_id TEXT NOT NULL REFERENCES joint_root_state(root_binding_id),
    native_child_id TEXT NOT NULL, branch_id TEXT NOT NULL,
    root_runtime_generation INTEGER NOT NULL, binding_generation INTEGER NOT NULL,
    native_source_epoch INTEGER NOT NULL, observation_json TEXT
);
