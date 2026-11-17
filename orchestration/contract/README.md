# Orchestration contract

This crate contains shared types and the `execution::ExecutionBackend` trait.
It does not implement execution or run management. `run` defines the five shared
entry actions: start, status, cancel, result and list. `event` defines durable,
cursor-addressable run events and namespaced algorithm extensions.

`rpc` maps execution requests and job notifications to the existing
`mcts-rpc-v1` JSON-RPC shape. `plugin.*` remains the algorithm lifecycle wire
spelling. Algorithm-specific configuration belongs in
`config.algorithm.parameters`, under a versioned namespace and schema.
The backend's `execution::ForkRequest.network_policy` is a required
`NetworkPolicy` with no default. Run management loads the effective policy from
the persisted run record (resolved task default or user override).
`rpc::HostForkParams` alone retains the legacy `offline` boolean.
`into_backend_request(&recorded_config)` clamps it to the run policy: an offline
run stays offline when the algorithm sends false or omits the field. An online
run may request an offline branch. Run management must authorize the run ID and
load its record before mapping; algorithm-supplied configuration is not trusted.
Host-initiated branches, including scoring and official evaluation, use
`RunConfig::fork_request` with that same recorded configuration, regardless of
whether conversation history is inherited. There is no evaluation exception.

On the wire, `Unsupported` is classified as `INCOMPATIBLE_PROTOCOL` (-32008):
the existing vocabulary includes required capability unavailable in this class.
It does not redefine -32008 as a new error. `data.kind = "rejected"` and
`data.code = "unsupported"` identify the backend capability rejection, while
protocol/version incompatibility retains the existing class meaning.

Mutation keys are scoped by run and method, survive uncertain results, and are
retained until run reclamation. Same key with changed arguments conflicts.
An unknown outcome carries its operation identity; the host uses `reconcile`
with that identity before retry or cleanup. `Pending` and `Unknown` are not
success or evidence of absence. `wait_job` and `reconcile` are backend-side
queries, not additional algorithm RPCs.

Agent turns and commands return receipts, followed by ordered `host.job.*`
notifications. Nonzero command exit is completed execution; execution timeout,
transport failure and cancellation cannot be converted into a zero score.
Cancellation acceptance is distinct from confirmed stop. Cleanup waits for
confirmed stop, retains unresolved resource identities, and preserves selected
snapshots and artifacts for their recorded lifetime.

Implementations enforce ownership, capability admission, branch exclusivity,
finite deadlines, snapshot consistency and the requested network policy. A
capability declaration describes actual guarantees, including deployment
isolation. Unsupported requirements are rejected without fallback. Model
credentials belong to the host/Agent adapter and must not enter branch files,
conversation state, event payloads or logs.
