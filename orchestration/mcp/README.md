# Run MCP adapter

`xgovernor-mcp` exposes `mcts_start`, `mcts_status`, `mcts_cancel`, `mcts_result`
and `mcts_list` over classic MCP JSON-RPC stdio. It has no run engine or storage.
The CLI's `mcts mcp` entry constructs `McpServer::new(client)` and calls
`serve` with buffered stdin and stdout. Diagnostic output belongs on stderr.

Implement `RunClient::invoke` using the same application entry actions as the
CLI. `Start` receives `{start_key, config}`; status/cancel/result receive
`{run_id, ...}`; list receives a filter object. Arguments and application replies
are forwarded unchanged. The MCP result includes JSON text and
`structuredContent.result`; application failures set `isError: true`.

The application must enforce budget confirmations and admission, deduplicate
start keys, persist acceptance before returning the run ID, own background
execution, confirm cancellation, and return summaries with controlled artifact
references. Closing MCP input only stops this adapter. It does not cancel runs.
There is no production run client in this package; callers supply one. The test
client records calls and returns receipts without executing a task.

Messages are newline delimited and capped at 1 MiB. Initialization supports
protocol revisions 2024-11-05 through 2025-11-25. Local workspace upload is not
supported by this entry; use tasks with their own code source.
