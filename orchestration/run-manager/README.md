# Run records and admission

`RunManager` implements the five typed `RunClient` actions used by the MCP
adapter. It provides durable admission, start-key deduplication, budget approval,
capability admission, cancellation requests, event cursors and terminal records.
It does not launch a worker or provide an execution backend. An accepted record
must be claimed by a separately attached worker within 30 seconds, otherwise a
query records it as interrupted. This library alone is not a runnable service.

SQLite WAL with full synchronous commits is authoritative. Each run has a
directory containing `config.json`, `state.json`, `usage.json`, `events.jsonl`
and `result.json`. These projections are repaired from committed records before
an entry action returns; concurrent projections serialize with database writers.
Run IDs are generated locally and never used as caller-controlled filesystem
paths. The deployment is single-user and its run directory must be private.

The worker claims ownership with its PID, kernel boot ID and process start
ticks. A missing, reused or zombie process becomes `interrupted`, with cleanup
`unknown`; execution is not resumed. Cancellation first records `cancelling`.
Only the owner may confirm `cancelled` after stopping execution. The first
recorded terminal is immutable. Cleanup status describes actual knowledge and
is separate from execution status.

Backend registrations contain actual capabilities supplied by each configured
backend. Auto selection uses ThinkProcess, E2B, Docker, worktree order, chooses
the first configured backend and then checks admission. Failed admission never
falls through to another backend. Workspace uploads are unsupported.

`network_policy(source, override)` resolves SWE-bench to offline and DeepSWE to
allow internet; unknown task defaults require an explicit policy. The common
start request already contains the required effective policy and a supplied
value is an explicit override. Persist it before creating any branch. Execution
callers must load that record and use the contract's RPC fork mapping.

Budget approval must match the exact requested limits. Zero is zero allowance.
`account_usage` accepts cumulative monotonic token and cost usage, records tail
usage and returns whether new work may be admitted. Replayed job usage must be
deduplicated by the worker before computing cumulative totals. Budget exhaustion
does not fabricate a successful execution or an evaluation score.

Configuration is an explicit JSON file read with `Configuration::load`. Relative
paths resolve against its directory. It contains `runs_dir`, `algorithms_dir`
and named `models` with `provider`, `model`, `api_base`, `credential_ref`.
Credentials are resolved by the host adapter and never persisted in run records
or passed into an algorithm. No legacy environment or `config.env` is read.

| Previous configuration | File configuration |
| --- | --- |
| `XGOVERNOR_MCTS_DEFAULT_MODEL`, `XIAOO_MCTS_MODEL` | `models.<name>.model` |
| `XGOVERNOR_LLM_PROVIDER`, `XGOVERNOR_LLM_API_BASE`, `XGOVERNOR_LLM_KEY_ENV` | `models.<name>.provider`, `.api_base`, `.credential_ref` |
| `XIAOO_MCTS_TOKEN_FUSE_LIMIT` | approved run `config.budget.max_tokens` |
| `XIAOO_MCTS_*` search settings | `config.algorithm.parameters` |
| `XIAOO_PROMPT_*` | versioned prompts inside the selected algorithm package |
| `config.env` | explicit JSON configuration file and typed run request |

The original session host continues to use its own configuration. This library
does not modify that host or offer compatibility environment aliases.
