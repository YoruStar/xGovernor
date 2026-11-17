# Installed entry scenarios

Build the explicit test distribution as described in the [installation guide](../../orchestration/README.md).
Unpack it, set `MCTS_E2E_BUNDLE` to its `mcts` directory and `TMPDIR` to a writable
scratch directory, then run:

```sh
python3 -m unittest discover -s tests/e2e -v
```

Python 3.11+ with venv and Node.js 22+ are required. `MCTS_E2E_NODE` can select
an absolute Node executable. Each of the two scenarios installs into a fresh
HOME, checks the bundled Python packages, installs the OpenCode files, and
retrieves a completed run with its patch and workspace. No model or cloud
credentials are used. Test directories are removed on exit.

The CLI scenario invokes the installed command. The plugin scenario loads the
actual installed JavaScript V2 entry with a minimal OpenCode context, uses its
registered MCP command, and invokes the real stdio MCP service. This is a plugin
entry skeleton, not evidence of a real OpenCode session or E2B search.

For real execution, replace the explicit test bundle's memory driver and minimal
algorithm with the assembled own backend and MCTS, supply a SWE-bench task and
approved model budget, and replace the plugin context with an installed OpenCode
session. Keep both entry scenarios and inspect selected artifacts and cleanup;
never treat the memory result as an actual benchmark score.
