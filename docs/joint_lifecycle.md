# Joint execution lifecycle

`RuntimeRegistration::new` retains the provider/runtime split lifecycle. An explicit `with_joint_lifecycle` strategy can instead own indivisible execution resources. This is an internal application boundary; it adds no HTTP fields and no server backend registration.

The application retains authorization, environment normalization, capability checks, leases, public identifiers and event projection. `JointOperationContext` carries the authenticated role/quota, tenant ownership, parent intent, public identities and pinned configuration revision. It never carries model credentials.

A joint owner returns records already committed by the supplied durable repository. The application checks their identity and persisted result; it does not independently save a second copy or adjust resource references. Ordinary SQLite session writes cannot create a joint record or replace an existing joint/unknown route with a split route.

Session routing is persisted as a versioned `SessionExecutionBacking`. Existing databases acquire the `split_v1` default without changing their records. Unknown variants fail decoding. Joint bindings name an owner, binding and configuration revision; they are internal and excluded from public projections.

Open, capture, load, close, attachment and health checks use the joint strategy for joint records. Unsupported turns, interaction, cancel, fork and Host operations fail before invoking a split runtime/provider. Closing a joint session invokes one owner and never the split cleanup sequence. Joint operations do not hold the legacy global snapshot lock across downstream work; they require durable source/Root fencing.

`SessionRepository::supports_joint_transactions` defaults to false. The SQLite repository requires an explicit `with_joint_transactions()` assembly opt-in for a verified joint owner; its default remains disabled. The legacy path remains usable. A strategy must not claim this capability by relying on default no-op intent methods.

Joint checkpoint records use a real binding reference; legacy checkpoints keep their real provider snapshot and runtime state. No placeholder provider snapshot ID is used to represent a joint resource. Durable migration/publication and recovery are requirements for enabling a joint owner, and do not follow merely from selecting the strategy.

## Durable admission and publication

SQLite stores joint sessions and checkpoints in independent tables in the same database. Legacy readers see only split records; triggers prevent a legacy writer from taking a published or reserved joint public identity. New readers merge the two routes for authorized listings and quota restoration. Ordinary `save` remains exclusively for split records.

The durable repository API commits a binding, public identity claim, native UUID/digest/parameters, reservations, parent reference and Root/source fence before downstream effects. A repeated parent intent must match the original request exactly. Admission counts active legacy sessions plus joint reservations, including unpublished and unknown operations. A new Root requires its own reservation. Every later binding in that Root has an explicit active parent with matching tenant, owner, runtime and configuration revision. Independent native objects have one owner within a Root.

Record native outcomes with their exact original UUID and digest. Accepted, unknown and failed results retain the union of resource identities already observed for the same native step. The payload is the latest observation; intermediate payload history is not retained. Terminal outcomes remain immutable. An unknown result does not release a reservation, identity claim or fence. A later create result invalidates earlier absence for its objects. Native parameters and results must be sanitized by the trusted adapter before persistence; the repository rejects known credential fields but does not provide arbitrary secret discovery.

Public session/checkpoint publication atomically checks parent stage, binding generation, Root/source fence and completed native results, then commits the public record, reference, reservations and publication result. Replaying the same publication returns the committed result. No provider snapshot placeholder or separate second save is involved.

A release first prevents new dependent references. Final release requires settled original operations, exact absence for every owned object in the binding generation and no other references. Unpublished creation has a separate compensation finish with the same requirements; unknown delivery cannot be treated as not sent. Known resource identities, UUIDs and terminal outcomes remain after release for reconciliation. Pending intents are dispatched to their persisted joint owner; the application does not create replacement mutations or invoke legacy cleanup.

This API supplies durable storage primitives. `supports_joint_transactions` remains false by default; an explicitly assembled owner can opt into the verified SQLite implementation. These primitives do not enable a server backend or provide a multi-writer deployment contract for the legacy lifecycle.

A prepared operation can atomically enter compensation after all original mutations
are settled and no public/dependent reference exists. Compensation is a durable
phase: ordinary sends and publication are excluded, including after restart before
the first cleanup step. Native steps identify their execution or compensation
purpose; new optional fields preserve the encoding of legacy intents. Safe Session
publication input can be persisted with admission and cannot be replaced later.

## Assembled resource budgets

Configure `SqliteSessionRepository::with_joint_budget_policy` on every repository
that admits joint resources. `JointBudgetPolicy` maps a resource kind to a
`JointResourceBudget { total, recovery_reserve }`; `recovery_reserve` defaults to
zero. An omitted kind has zero capacity, and an empty policy denies new
allocations. Assembly rejects a reserve larger than its total or an unknown
resource kind. Setting a policy does not enable `supports_joint_transactions`;
the separate lifecycle opt-in remains necessary.

The policy is supplied by trusted server assembly, not by an operation request.
It is not persisted or revisioned in SQLite. All processes accessing one database
must be assembled with the same policy, and coordinated configuration changes
must update every writer. This deployment requirement does not introduce a
multi-writer contract for the legacy lifecycle. Reopening with lower limits
retains existing records and reservations, and rejects new ordinary allocations
while the remaining capacity is insufficient. Recovery, exact request replay,
publication and release of an admitted operation do not allocate again and are
not blocked by a later policy reduction or an empty policy.

All supported allocations (`open`, `load`, `checkpoint`) are ordinary. For each
kind they must satisfy both `ordinary_used + units <= total - recovery_reserve`
and `total_used + units <= total` in the same prepare transaction, before native
execution. Every unreleased reservation contributes to both counts; for sessions,
active legacy sessions contribute too. An authenticated tenant's `max_sessions`
further limits session admission. Each tenant/owner is accounted independently.
Session and Root reserves are zero unless explicitly configured otherwise.

`JointResourceReservation.limit` is accepted only for decoding older requests
and source compatibility. Its value is ignored for admission and replay identity,
and new serialized requests omit it. Older stored request bodies remain intact
and can be decoded, reconciled and published. Other request fields, including
native UUIDs, digests, parameters and resource quantities, still have to match on
replay. The legacy Session/Root limit arguments to `RootSessionOwner::new` are
also accepted for source compatibility and do not control admission; repository
assembly is the sole resource-budget authority.

Reserved and committed units both remain charged. Unknown delivery,
`needs_recovery`, known failure with residual objects and pending cleanup do not
release capacity through timeout, TTL, restart or a single missing projection.
Release requires confirmed non-delivery without residual resources, or settled
original operations, validated absence of all owned objects and no surviving
references. Release is transactional and idempotent; repeating it cannot return
capacity twice.

A nonzero recovery reserve withholds capacity from ordinary admissions; it does
not create resources or provide a repair facility. The Root/direct owner consumes
only ordinary Session/Root capacity. No supported operation consumes the reserved
recovery pool. Replica creation, failure budgets, minimum retained copies,
replacement publication and retirement of old copies require their own resource
lifecycle implementations. Reservation names such as `replica` and `repair` do
not establish those capabilities, and capacity pressure never authorizes deletion
of a last usable copy.


Concurrent open recovery accepts a committed Session only after matching the
original intent, binding, generation, complete creation request and publication
input. The idempotent publication transaction verifies the full admission token
and persisted result. A public runtime ID alone is insufficient. If another
executor publishes while a caller is resuming a pending operation, that caller
returns the verified committed result without another native mutation. Missing or
mismatching durable evidence remains an error.

Unpublished Root compensation resolves residual identities from the durable
binding, including older journals whose last outcome omitted a previously known
Root. A failed create with no known object in either the outcome or binding keeps
its ownership and capacity; an empty result is not proof of absence.

The internal binding lookup keeps live objects in `objects` and exposes known
objects with durable absence evidence separately in `absent_objects`, scoped to
the same binding generation. After compensation reaches durable absence, a
restart can complete the existing strict finish transaction without repeating
stop/remove, including older journals whose create result omitted the identity.
A failed create with no identity in either object collection or its outcome is
still rejected, even if its operation is already compensating. Release still
requires settled native steps, no surviving references and no live objects.

Repeated terminal observations first retain the previously known resource
identities, then compare the normalized result. The same state and payload with
no new resource identity is idempotent, including an empty incoming resource list.
A changed terminal state, payload or added resource identity remains a conflict.

## Candidate ownership storage

The internal `thinkthread_candidate_v1` route has its own versioned SQLite
migration and typed repository methods. It does not install a lifecycle owner or
register a server backend. The public contract and the default value of
`supports_joint_transactions` are unchanged. Existing split and Root/direct
records retain their original routes, request encodings and release rules.

Candidate records separate the owning Root binding, live Child binding and
immutable checkpoint manifest. A provenance row records the business source
without adding a binding reference that prevents live release. Native lineage,
Root holds, temporary pins, replica health, verification generations, paired
evidence and per-object allocations have separate records. The migration also
includes independent primary and prerequisite repair counters, persistent failure
deduplication, recovery blockers and cleanup delegation/waiting states. Schema
version or migration identity mismatches reject opening the database. Migration,
policy, publication and observation-token fingerprints use SHA-256 with an
explicit algorithm prefix over their stable encodings.

Typed bootstrap preparation commits both new bindings, the public identity claim,
ordinary capacity and fence token atomically. The native Root belongs to the Root
binding; the initial private Child belongs to the live binding. Session publication
requires their exact owned identities, completed native steps, durable Ready
observations, matching generations and fences, an explicitly selected primary
attempt, and unreleased allocations. It does not use the Root/direct rule that a
public Session owns its Root. A committed result can be replayed after reopening
without another allocation or native mutation.

The fenced source pair freezes the immutable manifest with its exact native
checkpoint, source, content revision and Agent digest. An admission template is
not a committed boundary. Checkpoint publication additionally requires that source pair and the
configured number of stopped, verified replicas. Invalidated evidence, an old
verification generation, a missing Host comparison, an unselected attempt or a
released reservation rejects publication even through the original public
repository methods. Public rows, references, slots, allocations, publication and
cleanup plans share one transaction. These storage checks do not establish native
filesystem equivalence or execution isolation.

Cleanup plans are recorded before a publication transaction commits. A restart
between publication and cleanup admission can find the original objects and
allocations. Repeated cleanup preparation uses the same intent and does not charge
again. Proof cleanup is restricted to the exact checkpoints in that plan; it cannot
stop or delete the live Child or its Root. Exact absence is required before the
corresponding allocation is released. A missing observation, unknown delivery or
dependency rejection retains ownership and capacity. Delegated cleanup and
dependency-waiting transitions require their explicit persisted fence tokens;
their schema records do not enable automatic recovery.

The candidate Management bridge uses the pinned typed SDK for private fork,
Root/Child start/stop/remove, checkpoint capture, lookup and deletion. It verifies
canonical parameters and the original UUID/digest before dispatch. Checkpoint
domain request identity and partial main results are persisted before metadata is
queried; operation success alone is not completed paired capture. Fork recovery
keeps known Child and branch identities, including failed operations. Native
target ownership may cross bindings only within the authorized Root and operation;
foreign parents, branches and cleanup targets fail before dispatch.

These APIs are persistence and transport primitives. Production load, replacement
publication, dependency-waiting orchestration, Root recovery and live lifecycle
assembly remain unavailable. Transport fixtures exercise these boundaries without
starting a native Runtime.


Candidate integrity migrations retain the original migration checksum and journal
encodings. Dispatch claims reserve a particular allocation before any create,
fork or capture is sent. A partial Child/branch backing shares that claim, including
branch-only failures. A definitive unsent step can settle without inventing an
object or consuming another allocation. Compensation mutations require the
creating intent and attempt; a borrowed business source grants no deletion right.

Lifecycle observations refer to completed exact `thinkthread.get` results. Their
state, Ready flag, parent, branch and SHA-256 result digest must agree with the
persisted view. Durable send/result ordering rejects superseded observations;
paired capture retains the historical Ready proof before capture and requires an
ordinary stop followed by a fresh stopped get. Publication verifies every native
and public metadata allocation against its owner, kind, units and aggregate ledger.
Failure accounting accepts the corresponding settled mutation, confirming get UUID
or a matching confirmed Root failure event, so unrelated UUIDs cannot merge faults.

Older candidate journals with uncertain create, fork or capture delivery resume
by querying the original operation UUID, or the persisted checkpoint request ID.
Result reconciliation associates the original intent's reserved capacity with the
step in the same transaction. An existing partial object's allocation takes
precedence; otherwise an unassigned reserved unit is associated without increasing
the charge. The association audit preserves the prior outcome, UUID, digest and
whether the source was an owned object or an unused reservation. Missing or
ambiguous capacity remains blocked, and uncertain delivery cannot be inferred
unsent. Existing migration checksums and journal identities are retained.

A publishable lifecycle get must follow settlement of all mutations on its target.
An overlapping get is rejected even when a previously sent mutation finishes
later; recording a changed mutation result also invalidates its observations.
Legacy observations without durable ordering remain invalid after upgrade. A
fresh get can establish current state, but cannot reconstruct the historical
capture/stop order of an old verified pair. Such an unpublished checkpoint keeps
its owner, fence and capacity and is refused while the audited backing associations
or full ordered proof are missing. Terminal legacy captures are not assigned
fabricated send/result ordering during migration.


## Candidate live turns and bounded reports

Candidate live Messages reuse `joint_turns`, the existing native dispatch claim,
receipt identity and terminal projection. `CandidateMessages` is an explicit
administrator adapter; it does not register a runtime or implement bootstrap,
save, load, repair or automatic reconciliation. A turn must resolve to the one
owned live Child and private branch. Root, candidate replicas and foreign targets
cannot acquire a turn admission. Root and exact Child fences remain held across
unknown delivery or a terminal Message without a current Ready view. Durable
terminal/Ready observations bind the original Message, Child, branch and local
Root generation. Only a matching complete terminal can settle the shared turn
journal and release those fences. Persistence failures propagate to the caller.

New candidate creation admissions require deployment-bound physical capacity
evidence and a sufficient disk reservation. Missing, untrusted, overflowing or
incomplete bounds reject the transaction before bindings or native steps are
created. Existing admitted journals remain readable and queryable, but absent
capacity evidence cannot authorize another creation send. The configuration
must come from a separately verified, fixed-size/inode deployment and a measured
scope; these types do not provision a volume or validate a calibration themselves.

`candidate_manifest` validates the five finite collector budgets, ordered report
pages, exact identity/fence binding, persistent deadline, explicit ending and full
canonical hash. Invalid pages poison the job; reconnecting does not reset time or
turn partial pages into valid evidence. File bytes, type, mode, uid/gid, directory
structure and symlink bytes participate in equivalence. Hardlink topology and
mtime differences remain visible in the full comparison. Unknown ACL/xattrs,
invalid metadata, unknown types or incomplete content reject the report.

The fixed collector script in the experimental Agent package requires UID/GID
65534, empty supplementary groups, zero capability sets and no-new-privileges.
It reads the complete scope without following links, fails on unreadable or
changing objects, and places its bounded report outside workload scope in a
separately managed directory. Transport chunks may be compressed; decompressed
bytes are still subject to the finite logical-page and complete-report limits,
while the exec response has its own smaller wire-output bound. A controller must
verify deployment hashes and privileges before dispatch, persist the job/pages
and managed storage ownership, validate the complete result and only then record
candidate evidence. The report primitives and script do not install that owner
or provide native filesystem equivalence evidence by themselves.

A successful Child removal and an exact Child NotFound do not establish absence
of its private branch or any checkpoint. Those remaining objects retain their
owners and capacity. The pinned Management SDK exposes Child and checkpoint
lookups; its API does not expose an independent branch lookup. Agent POSIX branch
queries use a separate execution-bound authority. This adapter does not acquire
that authority or add a Host-to-Agent control channel.

`CandidateSessionOwner` is an explicit, unregistered owner for one controlled
Root family. Bootstrap scans the immutable deployment import with finite entry,
record, file, content and time limits before native creation. Unknown attributes
or an unreadable or changing import reject admission. Its deployment-seed block
chain identifies the import; it is separate from the Host manifest and session
artifact digests. Assembly remains responsible for the exclusive volume, fixed
profile, measured scope and resource limits.

Bootstrap records Root creation, starts, private fork and exact Ready observations
through the candidate journal. Root objects belong to the Root binding; only the
live Child binding becomes a public Session. Reopening the complete same input
uses the admitted steps and original operation IDs. Publication failure preserves
ownership and reservations. A failed fork without both result identities retains
the Root fence, recovery blocker and peak reservation; it cannot authorize another
fork or release capacity. The owner delegates live Child turns to the existing
durable Message journal. Save, load, repair and close are not enabled by this
bootstrap implementation.
