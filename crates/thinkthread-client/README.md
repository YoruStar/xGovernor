# ThinkThread Management client

This crate provides a Host-side client for the pinned alpha13 Management SDK
(`2.3.0`, protocol v2, Git revision
`6bef28e824b682cb7a2452855248a600af3c3491`). It requires Rust 1.89 or newer.
The alpha13 release notes retain Management `2.3.0` and the exact contract
fingerprint from alpha12. The default server does not assemble it as an execution backend.

`profile::ProfileRouter` is the sole Session execution assembly entry point.
Create validated `ProfileRevision` values from the fixed release and deployment
manifest, then assemble the router with its deployment guard and repository.
Every lifecycle call selects the persisted configuration revision and verifies
its registration before delegating. Unknown or unavailable revisions are refused
before local control writes or Management connections. Concrete Root and Host
owners are crate-private; their lifecycle tests run inside the crate.

Construct `ManagementConfig` with an explicit Management Host executable,
state/runtime/config/cache roots, working directory, filesystem root, home,
executable search directories, selected base environment, and a positive
connection timeout. Paths must be absolute. Validation does not create paths.
The selected environment is copied into the Host process; diagnostic `Debug`
output contains environment keys, not values.

`config.connect().await` returns the supplier's `ThinkThreadClient` after its
exact protocol/fingerprint handshake and immutable context binding. Use the
SDK's typed operation groups directly. A missing executable, incompatible
handshake, rejected context, or connection timeout fails without selecting
another executable or runtime. Preserve SDK delivery certainty, especially
`SentUnknown`; durable operation IDs and reconciliation belong to the future
integration owner. Connection closure terminates the SDK Host connection, not
a ThinkThread tree.

Offline contract tests use a Python 3 subprocess fixture on Unix:

```bash
cargo test -p xgovernor-thinkthread-client
```

The fixture covers connection framing and failure boundaries. It provides no
native Runtime, Ready, ownership, checkpoint, isolation, model, or production
readiness evidence.

## Lifecycle probe

The Unix example `lifecycle_probe` uses the fixed SDK to create a run-owned Root,
check inactive/running projections, start twice, execute two distinct managed
Messages, read stable terminal projections, stop twice, remove the Root, and
verify absence. This is a lifecycle subset; it does not prove native checkpoint
Ready, paired save/restore, queued/active cancellation, or production readiness.

```bash
cargo run -p xgovernor-thinkthread-client --example lifecycle_probe -- \
  /absolute/protected-config.json /absolute/new-journal.ndjson
```

The JSON configuration contains `host_executable`, `wait_timeout_ms` (1–300000),
`context` in the public SDK ClientContext shape, and `create` in the public SDK
ThinkThreadCreateRequest shape. Every context root, home and search directory
must be explicit and absolute. `create.fs` must equal `context.fsRoot`. Profile,
model and executable references must already be provisioned in an isolated
matching deployment. Environment values are read only for the named
`context.environmentKeys`; do not put credential values in the JSON.

Use a matching alpha13 installation and the Linux 6.12+ validation baseline.
The probe does not install a Runtime, create profiles, select a fallback Host,
or infer binary provenance from a filename. Keep the selected environment and
model credential files protected.

The new journal is mode 0600. It syncs each operation UUID before sending a
mutation and records only public operation/target IDs, checks and safe error
categories, never native reply text or environment values. Request errors,
nonterminal/truncated replies, partial batch outcomes, or unconfirmed absence
fail the probe. Unknown delivery is retained without automatic mutation retry,
global resource discovery, or destructive force-stop. Failed runs can retain
resources: use the journal's exact run-owned IDs and public SDK operation queries
for explicit reconciliation before cleanup; closing the Management client does
not stop a native Runtime.

Default lifecycle/checkpoint tests use a Python transport fixture. They verify
SDK framing, caller checks, exact revision and reconnect identity, not native
Session/Fs state. A restore main result can be committed even when execution
startup/continuation fails; preserve that partial result and the failed outcome.

## Durable operation bridge

`durable_operation::DurableManagementOperation` connects persisted joint intents
in `SessionRepository` to typed lifecycle and Message operations, with
`get_operation` for recovery. It reads the original admission and native step from storage,
checks canonical request parameters and their digest against the bound SDK
context, then atomically claims the sole initial send before invoking a mutation.
The claim remains unknown if the caller crashes or loses its response.

A later caller queries the original UUID and verifies its method, scope and
digest. Unknown delivery, missing operation records and observation failures do
not authorize another send or release ownership. Partial create results retain
their Root identity. Start requires a Root already confirmed by a completed
creation in the same binding. The bridge does not discover targets, replace
configuration, repair Roots, publish Sessions or register a server backend.
This is durable send admission, not a network-level exactly-once guarantee.

The SQLite recovery test uses the existing transport fixture, drops the create
response, reopens the repository and reconnects, then proves only one create was
sent and recovery queried its original UUID. It is a storage/SDK contract test;
it supplies no native Runtime, filesystem or isolation proof.

## Root lifecycle owner

`root_owner::RootSessionOwner` implements a deliberately limited joint lifecycle
for an explicitly configured administrator deployment. It accepts no tenant
execution, requested LLM override, arbitrary extension parameters or advertised
runtime/sandbox capabilities. The configured filesystem must match the normalized
workspace. A durable workspace claim prevents another binding from taking the
same configured path. This Root/direct profile provides no private Child,
checkpoint, Host operations or isolation guarantee.

Open persists sanitized publication input, budgets and native intent before
create/start. A verified running Root with a committed Ready session is required
before atomic Session publication. The runtime state contains an opaque binding
reference. Reconciliation uses the original persisted inputs and operation IDs;
configuration changes do not replace a pending creation. Attachment and health
checks resolve native identity from the durable binding rather than public IDs.

Unpublished compensation atomically fences ordinary execution and publication
before stop/remove. It uses only the binding's exact known Root, never force or
resource discovery, and requires a separate public absence observation before
releasing ownership. Failed create without a trustworthy residual identity stays
pending. Session close and lease/reaper cleanup use the persistent release path
below. Retained checkpoints remain unsupported on the direct owner.

`SqliteSessionRepository::with_joint_transactions()` explicitly enables the
storage seam for assembly with a verified owner. Its default remains disabled;
this crate adds no server registration or selectable production profile. After a
successful commit, closing the Management connection cannot change the business
result. Credentials and raw request extension/configuration are not persisted.

## Durable Message turns

An explicitly assembled `RootSessionOwner` can admit terminal-only Message
turns for its administrator-owned Root. It accepts an empty policy/capability
profile; model overrides, reasoning controls, entry metadata and extensions are
rejected before Message dispatch. Production token-budget work is unsupported.

The owner persists the public turn, idempotency key, input digest and native
operation UUID before sending. A disconnected send is recovered by querying that
UUID, without another mutation. Message identity, admitted text and owned Root
must match. A successful reply also requires native Session Ready. Truncated,
failed or missing replies fail; an observation timeout or EOF retains the durable
source fence for reconciliation. Client disconnection does not cancel execution.

Terminal state and source-fence release commit together. The application emits
one full reply delta and one terminal, with explicit unknown metering. Replaying
an idempotency key returns the original receipt; changed input conflicts. These
operations provide ordinary cancellation as described below; streaming, policy
enforcement and public checkpoints remain unsupported on the direct owner.

## Server-side execution profiles

The default pi/xiaoo daemon does not acquire a deployment guard or inspect a
`deployment-locks` directory. Deployment locks apply to explicit ThinkThread
profile assembly.

On Linux, `profile` provides an explicit research assembly around the existing
joint lifecycle. Parse `ExecutionProfile` strictly, verify it against an
independently trusted `DeploymentManifest`, then construct frozen `ProfileRevision`
adapters. The manifest binds the pinned SDK, ARM RPM, exact Management contract,
built-in xiaoO extension, endside/session-format evidence, Host executable digest,
Context, model and secret-version references. Provision those inputs separately
from Session requests. Changing an immutable revision requires a new revision.

Acquire a core `DeploymentGuard` before assembling a `ProfileRouter`. Provision
its private lock namespace and managed directories first. The guard holds OS
object locks on the database, managed roots and their ancestors for its lifetime;
consistent database copies retain the same identity and lock namespace. It accepts
only supported local Linux filesystems and rejects changed object identities.
Shared ancestor locks prevent nested resource claims and detect parent replacement;
the filesystem allowlist applies to exclusively protected objects. A bound
repository checks identity before joint and split writes, including snapshot
intents and checkpoints. Detected identity changes permanently invalidate that
holder. Keep the guard alive until daemon exit. Locks establish local writer ownership;
they provide no evidence that a previous backend operation stopped.

Supply a `DeploymentBudgetConfiguration` with a stable policy reference, finite
resource totals and recovery reserves. Missing capacities are zero. Every joint
connection must use the holder's exact policy. `operation` bounds retained pending
operations, including Host cleanup-pending; `record_bytes` counts the serialized
column bytes of owned SQLite records. It bounds logical record content, excluding
SQLite page/index/WAL overhead and the fixed deployment identity row. Neither unit
measures backend storage. Reducing budgets preserves existing records and refuses
growth beyond available ordinary capacity. Recovery reserves are not ordinary
capacity and do not introduce a new recovery allocation protocol.

Register server bearer/database/operations secrets with
`guard.protect_server_values` before assembly. They are prohibited from selected
Host environments as well as stored content. Public error projections and audit
fields redact registered values even when Session lookup fails before profile
admission. Registrations expire with their owning deployment value sets. Management/model secret values stay
in the explicitly selected Host environment; the profile records only environment
keys and secret-version references. The guard rejects known protected values in
request content and SQLite writes, including nested JSON and encoded binary
results. It fails closed on excessive nesting. It does not sanitize arbitrary
third-party logs or make unknown secrets safe to forward.

Both profile enablement and joint transactions require explicit opt-in.
`disabled` is the default admission mode. `experiment` requires a nonexpired
allowlist entry for the authenticated principal, tenant, revision, release,
workload and capability subset. Administrator status alone grants no exception.
Each Message open/turn and Host operation must itself appear in both the fixed
declaration and its matching permit, even when workload requirements are empty.
Evidence references must identify the fixed alpha13 release.
Research configuration must explicitly disable token fuse and retain finite wall
and expansion bounds. Default MCTS workloads and `production_candidate` are
refused. Required usage, hard policies, isolation, images, complete event streams
and backend storage guarantees remain unsupported.

The router preserves the original revision for existing Sessions and pending
intents. A changed default affects new opens; disabling a revision preserves its
readers. Missing original dependencies fail without selecting another revision.
The Root adapter supports administrator Messages with terminal-only unknown
metering. Explicit `root_with_host` revisions also project the permitted read,
overwrite and exec capabilities, freeze their policy into Root publication, and
register the exact direct Root target in the same transaction. Legacy Root
revisions retain their empty capabilities and original digests. Private Child
mapping and execution limits remain unchanged. The independent Host observation
budget belongs to its original revision and also applies during Host recovery.
Ordinary cancel requires the supplier evidence, checkpoint requirement and
matching caller permission before delegating to the original owner. Candidate
capture/load require explicit experimental permission. Session close preserves
independent candidate ownership as described below.
No production backend registration is added.

An enrolled database retains its deployment protection across connection and
process lifetimes. Unbound session connections can read existing schema but do
not initialize, migrate, or write it. Split and joint writes check the holder
inside an immediate SQLite transaction, serialized with deployment enrollment.
The SQLite provider ledger has no deployment-holder binding and therefore
refuses schema initialization and all writes to an enrolled database; existing
ledger rows remain readable. Ordinary databases without deployment registration
retain their legacy session and provider-ledger behavior. The default server
uses one database file for session records and all provider ledgers. The opt-in
[research server deployment](../../docs/thinkthread_deployment.md) requires a
separate persistent provider ledger, refuses existing shared provider data, and
reopens the original ledger path after restart.

## Ordinary Message cancellation

Explicit Root assembly supports public Session cancellation through the original
joint owner. `ProfileRouter` additionally requires the original revision's
`OrdinaryCancel` declaration, matching evidence and caller permission. The
operation targets the durably associated Message, retains its original UUID
across reconnects, and never uses force-stop or Root reconstruction. Cancel
acknowledgement is separate from the authoritative Message terminal.

Cancellation is projected using the existing cancelled outcome and unknown
usage. It does not guarantee tool exit, workspace convergence or continued
Session availability. A separate persistent boundary record blocks stable
artifact publication until a matching later checkpoint success is verified.
The internal `prepare_checkpoint_boundary_observation` and
`observe_checkpoint_boundary` methods consume the caller's original typed SDK
request and observations; they do not send checkpoint mutations or enable public
save/load. A stale checkpoint observation cannot clear a newer cancellation.
Post-cancellation Message failure or a stopped Root is explicit failure requiring
recovery, without an automatic replacement resource.

## Profile environment

`ManagementConfig` forwards only `base_environment`; `home_directory` does not
add a `HOME` environment variable. Assemblies using the built-in xiaoO profile
must explicitly include `HOME` with the selected caller home so that profile
`${HOME}` templates can resolve. Keep this value in the frozen profile Context
across preflight, execution and recovery connections.

Idempotent turn submissions can reconnect to the original Message observation or
replay its persisted terminal through a new event stream. Each stream has one
terminal; replay keeps the original turn ID and never sends a replacement
Message. A successful checkpoint settles the workspace boundary but does not
remove the persistent cancellation history used to block execution after a
subsequent failed Message.

Existing enrolled repositories can acquire the additive cancellation control
schema under the deployment holder's object and identity locks. The table
creation and registration update share one transaction. Unbound connections do
not migrate an older repository; existing reads remain available, while writes
and cancellation controls require the holder. Partial control schemas are
rejected rather than silently repaired.

## Candidate startup inputs

Experimental candidate revisions bind the native xiaoO configuration, effective
ThinkThread Profile and Agent executable to independent deployment inputs. Native
startup must disable LSP and user hooks, contain no MCP servers, and leave memory
automation disabled. The effective Profile must use the built-in xiaoO extension
without arguments or role environment that select another configuration source.
Save and load verify source digests before each start, after Ready and before
publication. A changed input aborts that operation and retains its evidence;
loading does not invalidate the saved candidate merely because deployment inputs
changed.

Candidate eligibility also requires a witness captured before the owning Root's
initial create send. The witness binds the validated effective Profile to the
startup declaration, creation UUID and binding generation. Forked backing and
live children use that original Root's sealed Profile inheritance chain. A later
safe `profile.show` cannot qualify an older Root with no witness or a failed
creation-time check. Such Roots remain usable for ordinary operations, while
candidate save and load are refused before connecting to Management. Recovery
queries preserve the original witness and never replace it with a current view.

`ProfileRevision::recover_root` is restricted to reconciliation of already
registered candidate operations. Assembly verifies the original configuration
registration and operation/binding relationship without registering a replacement
revision. This state refuses ordinary Session operations and all new admissions.
It permits original UUID queries and directed compensation when configuration
sources are unreadable, malformed or changed. An operation's recorded rejection
is irreversible, including after another process restart or restoration of the
original configuration. Unknown effects retain their ownership and reservations
until reconciliation proves compensation complete. Ordinary strict assembly can
then load the same candidate again.

## Session close and retained ownership

Explicit close, orphan reaping and reclaim use the same persistent close intent.
Each stop/remove is claimed once; lost responses are recovered only through the
original operation UUID. Fresh identity checks precede deletion. Successful
per-target receipts and a public absence observation precede release. Sixteen
unsuccessful reconciliation attempts produce a persistent blocker; automatic
native observations then stop. Configuration drift also blocks cleanup without
replacing the original revision or operation identity.

Closing a Root Session with candidate or proof references retires only its public
Session reference, Session reservation and lease. The Root binding, creation
journal, generation, startup evidence and Root reservation remain available for
candidate loading. Candidate holds and cleanup-only holds have separate retained
reasons. Without those holds, close stops/removes the owned Root and records its
absence before releasing the binding.

Closing a loaded Session removes only its live Child and private branch. It
releases the live candidate reference and live allocation, retaining independent
proof checkpoints, cleanup items and proof allocations. Candidate deletion,
proof cleanup consumption and Root-wide recovery remain unavailable. Retained
resources count against deployment budgets; closing public Sessions does not
recover those units. Closed public Sessions reject execution, attachment and
Host access. A restart watches every unclosed joint Session for orphan reaping,
including Sessions that never established a client heartbeat.
