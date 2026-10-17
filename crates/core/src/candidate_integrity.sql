ALTER TABLE joint_candidate_steps ADD COLUMN send_order INTEGER;
ALTER TABLE joint_candidate_steps ADD COLUMN result_order INTEGER;
ALTER TABLE joint_native_observations ADD COLUMN valid INTEGER NOT NULL DEFAULT 0 CHECK(valid IN (0,1));
ALTER TABLE joint_native_observations ADD COLUMN get_step TEXT;
ALTER TABLE joint_native_observations ADD COLUMN get_order INTEGER NOT NULL DEFAULT 0;
CREATE TABLE joint_candidate_allocation_claims (
    allocation_id TEXT PRIMARY KEY REFERENCES joint_resource_allocations(allocation_id),
    intent_id TEXT NOT NULL, step TEXT NOT NULL,
    UNIQUE(intent_id,step),
    FOREIGN KEY(intent_id,step) REFERENCES joint_candidate_steps(intent_id,step)
);
