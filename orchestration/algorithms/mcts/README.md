# MCTS algorithm

Python 3.11+ package `xgovernor-mcts`. Search scheduling is in `engine/`, shared memory in `memory/`, stdio lifecycle and host clients in `bridge/`, and offline drivers in `benchmarks/`.

From the repository root, install the three Python packages together:

```sh
python3 -m pip install ./orchestration/tasks ./orchestration/algorithms/mcts ./orchestration/legacy/opencode-host
python3 -m unittest discover -s orchestration/algorithms/mcts/tests -v
```

The host starts `python3 -m xgovernor_mcts.engine.main --mode sweverified --instance-id <id>` over stdio. SWE dataset loading additionally requires `datasets`. The algorithm uses host capabilities for execution and does not hold model or sandbox credentials. Task registration and profile resources use the installed `xgovernor-tasks` package.

The optional `run_union.sh` wrapper reads `config.env` beside the script; start it with the Python environment containing these installed packages.
