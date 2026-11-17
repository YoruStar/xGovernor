# Installing and using mcts

The native bundle installs the `mcts` command, a private Python environment with
`xgovernor-mcts` and `xgovernor-tasks`, and the OpenCode plugin and Skill assets.
It also includes `xgovernor-opencode-host` because task registration still imports
its DeepSWE adapter. The session server is distributed separately.

## Build a bundle

On the target Linux architecture, install Rust/Cargo 1.94+, Python 3.11+ with
venv/pip, a C compiler and the repository's native build prerequisites. From
a clean checkout, with Internet access for Cargo and Python dependencies:

```sh
python3 orchestration/cli/distribution/build.py --output "$PWD/mcts-linux.tar.gz"
```

The build uses Cargo.lock with `--locked`. It collects Python wheels and their
dependencies; installing the resulting archive needs no package index. Bundles
are native and require a compatible Linux/glibc host. Build on the oldest host
you intend to support. Downloads and building need no root when prerequisites
are already available. Build the repository only from a trusted revision.

For a local lifecycle smoke run without E2B or a model, explicitly build a
**test-only bundle** instead:

```sh
python3 orchestration/cli/distribution/build.py --profile dev --test-support \
  --output "$PWD/mcts-smoke.tar.gz"
```

This includes the memory driver and minimal stdio algorithm. It is unsuitable
for solving tasks or deployment. The normal bundle rejects test driver names.

## Install into your user directory

The receiving host needs the same Python major/minor version used to build the
bundle (3.11 or later), with venv support. Use a fresh directory:

```sh
mkdir -p "$HOME/mcts-download"
tar -xzf mcts-smoke.tar.gz -C "$HOME/mcts-download"
python3 "$HOME/mcts-download/mcts/install.py"
export PATH="$HOME/.local/share/mcts/bin:$PATH"
mcts --help
mcts install --target opencode
```

For a normal bundle, substitute its archive name. The installer creates
`~/.local/share/mcts` and `~/.config/mcts/config.json` (mode 0600); it preserves
existing destinations by refusing an overwrite. `--prefix PATH --config PATH`
select other new paths. An alternate configuration must be passed to `mcts
--config PATH`; the standard plugin uses the default configuration. Keep the
prefix in place: its private Python environment has absolute interpreter paths.
Add its `bin` directory to your shell startup file and the environment used to
launch OpenCode. You may remove the unpacked archive after installation.

The OpenCode command installs the plugin and Skill in automatically discovered
directories. The plugin registers the local `mcts mcp` server at startup;
it does not edit existing JSON/JSONC settings. Restart OpenCode after installing.
Use OpenCode 2.3.0; no OpenCode download is included in the bundle. Existing
server name `mcts` or modified plugin files cause an explicit conflict. See the
[plugin guide](plugins/opencode/README.md) for removal and custom config directories.

To remove a user installation, stop its runs, run
`mcts install --target opencode --uninstall`, then remove only the prefix and
configuration you created. Retain or export your run directories first.

## Configuration and credentials

The [configuration sample](cli/examples/config.json) is the unified file schema.
The installer fills absolute paths for the run directory, private Python,
algorithm entries and packaged plugin assets. Config-relative paths are also
accepted. Keep the runs directory private; each run persists its config, state,
events, usage, result and selected artifacts.

`models.solver` and `models.reviewer` describe model/provider/API endpoint and
credential sources. Replace the `.invalid` endpoint and model names for your
deployment. `credential_ref` uses `env:NAME` or `file:/absolute/path`; put the
secret only in that environment variable or a private file, never in JSON.
For example, read an existing secret interactively without storing it in history:

```sh
read -r -s -p 'Solver API key: ' MCTS_SOLVER_API_KEY; echo
export MCTS_SOLVER_API_KEY
read -r -s -p 'E2B API key: ' E2B_API_KEY; echo
export E2B_API_KEY
```

E2B connection settings are `backends[].e2b.api_url`, `domain`, `envd_scheme`,
`credential_ref`, `timeout_secs`, `model`, and `opencode_executable`. Configure the endpoint/domain and template
availability for your E2B deployment. Task entries define an image naming rule,
working directory, default network policy and `instances` repository/full Git
commit pairs. SWE-bench defaults offline; DeepSWE defaults allow_internet. An
explicit effective `config.network_policy` is required in each start request
and is persisted; algorithm requests cannot relax it.

The CLI assembles `driver: "own"`, `kind: "e2b"` using OwnBackend, E2B and
OpenCodeRuntime. `e2b.model` selects a named model (default solver), and
`e2b.opencode_executable` must name an absolute OpenCode 2.3.0 executable.
Credentials are resolved only inside the worker: env references remain host
references; file references are read into a private worker environment variable.
They are never passed into the algorithm environment.

The current backend implements the ten algorithm capabilities but does not yet
implement root preparation, run lease/reclaim and workspace export. Requests
requiring those capabilities are rejected at admission; other requests reach an
explicit Unsupported failure at root preparation. A completed production search
requires those backend entries and the algorithm launch integration. Do not switch to a memory driver to mask a failed
production configuration. The test bundle explicitly selects memory-test and
uses no model/E2B settings. See [legacy configuration mapping](run-manager/README.md)
for the replaced environment variables; there is no compatibility fallback.

## Run from the command line

With the test bundle, run the included lifecycle example:

```sh
mcts run --request "$HOME/.local/share/mcts/examples/memory-request.json"
# Save the returned run_id, then use it below.
mcts status RUN_ID
mcts result RUN_ID
mcts list
# To stop a running request:
mcts cancel RUN_ID --reason 'stop requested'
```

The start response is durable acceptance; the background worker survives the
entry command. Use a new start_key for a new run and reuse the same key after
an uncertain acceptance. Budget approval must match config.budget exactly.
The sample uses a test snapshot and minimal algorithm; it is not a SWE-bench
result. Production task launch instructions will use the assembled backend and
the task's repository/commit instead of this fixture.

`result` gives a summary and artifact references. Read
`<runs_dir>/<run_id>/selected.patch`, `workspace.tar`, `workspace-summary.json`
and `events.jsonl` after completion. Review the patch before applying it yourself;
the tool never applies it automatically. Cancellation acceptance is separate
from a confirmed cancelled terminal and cleanup. Interrupted/unknown cleanup
requires resource investigation, not assuming success.

## Run from OpenCode

Launch OpenCode with the installed command on PATH. Ask it to use the MCTS
Skill, agree the goal, code source and exact budget, and provide the example
request's fields for a local smoke run. Its tools are `mcts_mcts_start`,
`mcts_mcts_status`, `mcts_mcts_cancel`, `mcts_mcts_result`, and `mcts_mcts_list`.
Save the returned run ID and retrieve the result with the same tools or CLI.
OpenCode is only the entry; the configured run worker owns execution.

The two [installed entry scenarios](../tests/e2e/README.md) exercise this bundle
in fresh HOME directories. They use the real command and MCP service, an
OpenCode plugin context substitute, a memory backend and minimal algorithm;
actual OpenCode/E2B/model execution is a separate integration run.
