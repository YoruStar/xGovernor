# ThinkThread xiaoO worker PoC

Experimental protocol-v7 Agent Extension for the public SDK at commit
`378fd41df1773e00dc01e4ddb5b28ac1df987719`. This is a standalone Cargo workspace,
not a registered xGovernor backend. It does not change the public Session API or
the existing xiaoO worker dependency pin.

The Extension uses the public `xiaoo` Profile with an explicit executable and
Extension override. The executable is `launcher.py`; the appended Agent arguments
are `--worker <xiaoo-worker> --config <protected-json> --scratch <owned-directory>`.
The protected JSON contains the existing worker's `llm` descriptor (credential
**environment name**, never a key value) and `role_settings`. Required version-1
instruction resources are read into the system prompt at each launch. Other required resources
and platform model binding are rejected.

The launcher forwards the existing WorkerRequest/WorkerResponse NDJSON protocol
through the PTY, durably saves a versioned worker state before forwarding State,
and records terminal usage against the original Message/turn ID. The Extension
requires matching persisted State before accepting a terminal result. Identical
terminal retransmissions while idle are accepted only when the persisted State
is unchanged, and never publish a second TurnResult. A new delivery invalidates
that receipt; deduplication does not infer cross-turn identity. Capture
revalidates the state digest; materialization accepts only its own Session format
and does not overwrite an existing artifact. Interrupted and incomplete outcomes
are distinguished from a complete reply. Native fork/capture/restore still belong
to ThinkThread, and production ownership/publication still belong to the future
xGovernor integration owner.

The launch JSON may also contain `step_role_settings`. Both role objects require
`system_prompt`, a positive `max_turns` up to 1000, `tools_enabled`, and
`allow_interaction: false`. Unknown fields, interactive roles, and a step that
expands initial tool authority are rejected before worker startup. The first
committed turn uses the initial policy; subsequent turns use the step policy.
The sealed Session record preserves both policies and the committed-turn cursor
across fork and restore. Changed launch policy and historical nonempty records
without a policy binding are rejected. Platform instruction resources are
integrated separately, since a Child may receive different resources from its
Root. This fixed sequence is experimental; it is not a caller-controlled policy
channel in the public Session API. The Rust Extension alone advances the cursor,
after typed protocol validation and a matching persisted State. It atomically
replaces and syncs the record before publishing TurnResult. A pending Message or
protocol failure prevents checkpoint publication and conversation reuse; recovery
must materialize a previously committed checkpoint.

Each delivery uses a fresh worker process bootstrapped from the last saved state.
The bridge tags its PTY output with that process's fixed Message ID, without
changing the worker request/response protocol. The previous worker and reader
must exit before the next worker starts. Late input retains its original identity;
Rust rejects an identity mismatch even after the next turn's State is present.
Retransmitted identical idle terminals do not advance the cursor again. Worker
EOF before a terminal is an explicit failure.

The Extension's interrupt action writes the existing worker Cancel request for
the active Message. It remains Busy until a matching durable State and terminal
are observed. This Agent-authority hook does not add a Management Host active
cancel entry point or establish that an external tool runner has stopped.
Execution invalidation and recovery must wait for independently confirmed tool
exit before reloading a prior checkpoint.

The tool bridge is a per-launch authenticated loopback HTTP server using the
existing operation bridge routes. Its Linux-only runner creates fresh PID,
mount, network, IPC and UTS namespaces, binds the supplied workspace, mounts a
private procfs and tmpfs, makes system files read-only, drops all capabilities,
and sets no-new-privileges. Before running the requested command it checks cwd,
namespace separation and privilege state. Failed setup refuses execution.
The tool environment starts with a small explicit allowlist and receives no model
or management credentials. Timeout and combined-output limits cover setup and
all descendants; termination of the PID namespace also kills detached children.

Supported operation routes are resolve/stat/read/write/mkdir/glob/exec. Atomic
write, grep, temp allocation, export, arbitrary exec extensions, Host-facing ordinary
active cancel, event-store ingestion, and production admission are unsupported. Exec
accepts 1–300000 ms with a fixed combined 65536-byte output bound. Larger requested
limits must be rejected; they are not an equivalent implementation of default
scoring. The runner uses fixed UID/GID 65534 with no supplementary groups, no capabilities
and no-new-privileges inside its chroot. Setup verifies all real/effective/saved
IDs and capability sets before executing a requested command. After termination,
the controller waits for its recorded namespace init identity through a pidfd,
so detached descendants finish exiting before a result is returned. The external fixture
maps ownership only on its exported workspace copy, preserving file modes and
native source ownership. Runtime/worker control processes remain trusted host
processes. The full production security boundary is unreviewed.

`--external-bridge <protected-json>` explicitly delegates the unchanged operation
bridge protocol to a test-owner service. The JSON contains `bridge_url` and
`bridge_token`; the Extension supplies the current native identity so the service
can bind a separate route to that exact Child. These transient credentials are
excluded from Session artifacts. `tests/fixture_bridge.py` demonstrates this with
public Host SDK read/write/exec only: copy declared regular files into a separate
namespace workspace, wait for its processes to exit, validate every output and
confirm the native source is unchanged, then import bytes/modes and verify hashes.
It rejects undeclared files, symlinks, special permission bits and files over
8192 bytes. This fixture is not a general workspace exporter or a durable owner.

The in-process bridge requires compatible mount/PID namespace support and refuses
user commands unless its cwd, procfs and privilege checks succeed.
**Do not enable this PoC as a production execution backend.**
The external small-file fixture supports native tool execution, private Child
workspaces, post-tool capture and original-target restore through public APIs.
General workspace export/import, shared writer admission, recovery, quota and
production ownership remain required before admitting a workload. Terminal journal
rows retain the original Message ID and raw worker usage. Missing, empty, null,
inconsistent, and all-zero numeric usage remain explicitly unknown; positive
numeric samples are labeled reported rather than independently verified. The
worker's numeric decoder loses provider presence information, so its zeros cannot
prove zero consumption and these samples cannot enable a production token fuse.
Structured events are not advertised; output remains terminal-only.

Build the standalone manifest with the exact public SDK revision. An exported
SDK may substitute that single dependency with a verified local SDK path; record
its source commit, fingerprint, manifest substitution and lockfile separately.
Run Rust tests via this manifest and Python tests with
`python3 -m unittest discover -s tests -v`. The real integration test also requires
a matched Runtime release, the existing worker, protected model configuration,
exclusive roots and resource limits. Linux namespace tools require mount, PID
and network namespace permissions.
