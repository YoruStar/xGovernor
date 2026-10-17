CREATE TABLE joint_candidate_claim_recoveries (
    intent_id TEXT NOT NULL, step TEXT NOT NULL,
    allocation_id TEXT NOT NULL REFERENCES joint_resource_allocations(allocation_id),
    operation_id TEXT NOT NULL, operation_digest TEXT NOT NULL,
    association_source TEXT NOT NULL CHECK(association_source IN ('legacy_object','legacy_reservation')),
    prior_outcome_json TEXT NOT NULL,
    recovered_at_ms INTEGER NOT NULL,
    PRIMARY KEY(intent_id,step),
    FOREIGN KEY(intent_id,step) REFERENCES joint_candidate_steps(intent_id,step)
);
