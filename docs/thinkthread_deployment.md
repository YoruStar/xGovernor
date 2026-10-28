# ThinkThread research server deployment

Set `XGOVERNOR_TT_DEPLOYMENT_CONFIG` to an administrator-provisioned JSON file
to register `thinkthread-root` alongside the existing `pi` and `xiaoo` runtimes.
The default runtime remains `pi`. Without this variable, the existing server
assembly and database layout are unchanged. The admin listener remains loopback
only; tenant requests cannot open this Host-backed runtime.

This assembly uses the pinned alpha13 Management SDK and matching ARM64 release.
It does not declare isolation, trusted token usage, hard policy, candidate or
production readiness. Checkpoint/load enablement is separate and requires an
explicit administrator-provisioned `profile.experimental_candidate_save` permit.
Without a permit the experimental registration switch stays off; a permit also
has to pass the per-request candidate admission checks.

The deployment JSON has these required fields:

| Field | Meaning |
| --- | --- |
| `deployment_id` | Stable deployment identity matching every profile/manifest |
| `lock_namespace` | Existing private lock directory, mode 0700 |
| `provider_ledger_path` | Absolute path to a separate persistent provider ledger |
| `budget` | `DeploymentBudgetConfiguration`: `policy_ref` and resource budgets |
| `default_revision` | Revision selected for new opens |
| `revisions` | Complete original revision configurations required for routing |

Each revision contains `profile` (`ExecutionProfile`), `manifest`
(`DeploymentManifest`), `management`, `create` (the public SDK create request),
`root_timeout_ms`, `endside_executable`, and `endside_sha256`. `create` must select
the built-in `xiaoo` profile and a configuration
directory containing `config.toml`, and the fixed exclusive Fs. Provision the
native xiaoO model configuration and registered provider before starting the
server. Secrets remain in the environment, never in the profile or manifest. Nonempty
`create.agentArgs` are refused. Server bearer tokens and `E2B_API_KEY` cannot
be forwarded into the selected Host environment. Bearer replacements from SIGHUP
and tenant administration enter the protection set before activation; previous
values remain protected for persisted content, diagnostics and audit output.

For an ordinary Host deployment without `candidate_startup`, `create.agent` must
include the exact `executableOverride` matching `endside_executable`. Candidate
revisions use the unmodified built-in Profile selector, without that override;
the existing matching `profile.candidate_startup` and `manifest.candidate_startup`
freeze the native config, Profile source and endside executable with their hashes.
The startup executable and hash must match the deployment endside fields.

The candidate permit uses `ExperimentalCandidateSavePermitV1`: `approval_ref`,
`principal`, `tenant_key` (the admin owner `admin`), `profile_revision`,
`release_ref`, `expires_at_ms`, `environment_scope`
(`workspace_files_and_agent_session`), `policy` and its `policy_digest`.
Loading additionally requires `allow_load: true`. The existing research admission
and startup evidence checks still apply; a permit does not add public capability
claims. Budget for retained candidates and unconsumed proof cleanup, including
recovery reserves. Restart with every original revision before recovery starts;
a newer default does not replace a candidate's original permit or inputs.
Closing a Session uses the existing joint close lifecycle. Candidate/proof holds
may retain its native Root; candidate deletion remains subject to the existing
reference protection and supported cleanup operations.

`management` supplies `host_executable`, `state_root`, `runtime_root`,
`config_root`, `cache_root`, `working_directory`, `fs_root`, `home_directory`,
`executable_search_path`, `environment_keys`, and `connect_timeout_ms`. All Context
directories must already exist and satisfy the deployment guard. Only the named
process environment keys are forwarded. `environment_keys` must include `HOME`,
and its value must exactly match `home_directory`; no home value is inferred.
Missing values cause startup refusal naming the field without printing its value.

Set `host_observation_timeout_ms` explicitly on new revisions to enable Root Host
read, overwrite and exec. It must be positive and no greater than 86400000 ms.
The value is frozen into the revision identity and used by both ordinary and
loaded Session Host requests and Host recovery. It includes observation overhead;
choose enough margin beyond the execution time and, for parent creation, both
mkdir and write. It does not extend exec execution limits: those retain the
research wall timeout, at most 300000 ms. File request bodies and budget lookup retain a shared 30-second control deadline.
Only an authorized Host execution wait can extend that deadline; other file
requests retain the same deadline through the handler. The HTTP router selects
its Host wait from the Session's original revision,
including bounded attachment/preparation, connection and settlement overhead;
the execution timeout does not change. Observation expiry retains unknown
operations, ownership and fences until their original operations are reconciled.
Completed Host requests release their in-flight allocation and Root hold after
execution and local cleanup settle. Restart reconciliation also retires committed
cleanup without repeating native operations. Results and read evidence remain
persisted under the separate record budget. Unknown effects or live cleanup
dependencies retain their allocation and hold.

Omit `host_observation_timeout_ms` only when reconstituting a legacy Root revision
with its original behavior, digest and parameters. Do not add defaults to existing
revision identities. Preserve original environment, create template, profile,
manifest and observation budget across restarts; changed inputs require a new
revision. A newer default never rebinds existing Sessions or unknown operations.

This layout is for a newly provisioned research deployment. An existing shared
Session database containing provider ledger rows is refused; no data is migrated.
The provider ledger cannot alias the Session database through a path, symlink or
hard link. Its canonical path is registered immutably, and restart requires the
original ledger file and its adjacent `.NAME.xgovernor-owner` receipt. Provision
the ledger parent directory with mode 0700. The receipt binds the deployment and
Session database identity to the ledger inode; the daemon holds an exclusive
ledger lock throughout its lifetime. Unowned provider rows and hard-linked
ledgers are refused. A failed first assembly retains an initialized, owned ledger
so corrected configuration can be retried safely. Do not remove either database,
the ownership receipt or their resource records as
a means of retrying startup.

Use the existing Session HTTP/SSE endpoints with `runtime_kind: "thinkthread-root"`.
Keep `deployment`, `ext`, `llm` and requested capabilities absent or empty, as
required by research admission. Host capabilities are projected from the trusted
profile declaration and its matching, unexpired research permit. Public file
reads retain their committed bytes and evidence; backend identity stays private.

Candidate save/load requests and recovery share an intent driver owned by the deployment guard, including across routers and repository connections. Requests wait at most one second for a busy driver and return the existing unavailable error if it stays busy; recovery skips busy intents until its next sweep. Cancelling the HTTP waiter does not cancel admitted work. The driver remains bounded by the frozen lifecycle budget and connection/preflight allowance, and any already submitted SQL transaction retains its driver credential until commit or rollback. Restart recovery reads the original revision, publication and step identities; a claimed step with an unknown outcome is queried using its original UUID.
