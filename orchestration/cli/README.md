# xg-go CLI

The `orchestration-cli` crate builds `xg-go`. The installed launcher adds the
bundled Python environment to `PATH` before starting the native binary.

## Start and follow a run

Run `xg-go check` to [check the default environment](../../docs/install.md#配置) without a model request.

[Install the CLI](../../docs/install.md) and
[run a task in a local Git repository](../../docs/usage.md#发起运行).
Use the [run ID to reconnect](../../docs/usage.md#实时跟随).

## Errors

In JSON mode (including redirected stdout), `run`, `status`, `result`,
`cancel`, `list` without `--ids`, `export`, `reap` and `reconcile-usage`
write one [error object](../contract/README.md#公共错误) under `error` on
stdout and exit 1 on an application error. Interactive errors and errors from
other commands go to stderr. CLI syntax errors use stderr and exit 2.
A successful query exits 0 even when the run failed.

## Export and view run records

[Replay a run or share a single record](../../docs/viewer.md).
Use [pending export](../../docs/usage.md#取回未评分的候选) to retrieve an unscored patch separately.

## Schedule E2B expiry cleanup

See [scheduled cleanup](../../docs/configuration.md#定期回收).

## Build a distribution

Follow the [build guide](../../docs/build.md#构建安装包).

## Tests

```bash
cargo test --locked -p orchestration-cli
```
