-- Replace the historical operation fingerprint with the local canonical parameter fingerprint.
UPDATE joint_candidate_steps SET request_digest=NULL;
