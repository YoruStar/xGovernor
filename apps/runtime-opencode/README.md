# OpenCode runtime

This crate implements `agent_runtime_protocol::AgentRuntime` for **OpenCode 2.3.0 only**. Supply an absolute executable path to `OpenCodeRuntime::new`, an explicit OpenAI-compatible endpoint, model and credential in `RuntimeStartRequest.llm`, and the sandbox's operation backend in `RuntimeExecutionContext`. Unsupported model protocol/capability overrides are rejected.

Each runtime session owns a loopback HTTP server, private configuration and database. The bundled V2 plugin redirects `shell`, `read`, `write`, `edit`, `glob` and `grep` to the supplied operation backend. Commands run in the sandbox; file paths resolve there. Background shell calls, other tools, project configuration, MCP, skills, browser, LSP, formatters, dynamic provider installation and unapproved plugins are disabled. Hosts with `/etc/opencode` are rejected because the CLI cannot disable that configuration source. Install the official executable and its built-in provider support before starting sessions; the adapter does not install packages.

The model key stays in the Rust adapter. OpenCode receives a temporary credential for a local model proxy. Child processes start with a private HOME/XDG tree and a cleared environment. Sandbox operations receive no adapter credentials. Raw OpenCode stdout/stderr are discarded. Runtime errors omit transport diagnostics that could contain credentials.

A turn streams text and tool activity through the native HTTP event stream. It fences operations before reporting a terminal event and waits for backend cleanup. Failed or unconfirmed cleanup prevents further turns. Checkpoint export requires an idle session. Restore through `RuntimeStartRequest.state` creates a new server, database, session identity and operation binding; in-place state replacement is unsupported.

`continuation(runtime_id)` returns the selected live server URL, OpenCode session ID and its HTTP password. This is a privileged control-plane handle: retain the runtime and its sandbox until the caller releases the selected branch, and never serialize or log the handle. A later process resumes from the immutable exported state and newly supplied model credentials.

The ignored `e2b_tools_credentials_and_parallel_restore` test requires `OPENCODE_EXECUTABLE`, `E2B_API_KEY`, `MODEL_API_KEY`, `XGOVERNOR_LLM_API_BASE` and `DEEPSEEK_LLM_MODEL`. It provisions bounded-lived E2B resources and deletes them after the run. The ordinary binding test requires no external services.
