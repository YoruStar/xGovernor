# 配对评测离线报告

在 `runner.py` 结束后，对它打印的单个配对目录执行以下命令。保留原目录、配置和运行存储，使用能读取该配置的 `xg-go`。

```sh
python3 orchestration/tests/paired/report.py /tmp/paired-example
python3 orchestration/tests/paired/report.py /tmp/paired-example --xg-go /opt/bin/xg-go \
  --verify 'python3 /opt/check.py' --verify-timeout 300 --output /tmp/checked.json
```

默认写入配对目录下的 `report.json`，保留 `pair.json`。省略 `--verify` 只汇总。报告保留两组分配及原始可比性，包括启动失败和无赢家的运行。已启动的运行需进入终态才可验收。

## 统计口径

- `arms` 各组的 `costs` 按 job_id 去重，分 profile 和角色汇总。首组独自承担初始 Author 成本，终选和修复均归 reviewer。任务从启动到用量事件的观测时长分别按累加和区间并集计算为 `elapsed_ms` 和 `wall_ms`。缺少端点时只统计已知区间，标记 `timing_incomplete`。运行墙钟从首个生命周期事件算到首次终态。
- `usage` 保留运行总账。用量残缺或与逐任务汇总不一致时，`total_tokens` 保留可信下界并标记 `incomplete`。缓存和推理分项缺失时为 `null`，当前 ACP 链路无法可靠提供这两项。
- `products` 按运行内基准和完整非空补丁 SHA-256 归组。首现按最早的 `pending_sequence`，最浅层取全部关联节点的最小深度。`candidates` 保留节点和内部评测事件序号。重复比例为重复数除以完整候选数，分母为零时为 `null`。有完整摘要但正文超限的补丁仍计数。
- `intersection` 给出共同摘要、交集和并集数量。两组须核对配对事件、题目、输入和评分脚本摘要，且各自的候选基准唯一。无法确认时为 `null`。运行内部状态编号只在本组有效。

## 外部验收

工具从常规导出取最终交付，从 `--candidate` 取留存的已评分落选候选，从 `--pending` 取未评分候选。校验身份、字节数和摘要后按节点逐份调用，重复补丁也独立验收。命令按 shell 引号拆分，不经 shell 执行，默认不限时。可用 `--verify-timeout` 指定每份外部验收的秒数，超时记录为 `error`，原因为 `timeout`。

回调从标准输入读取单个 JSON 对象，含 `patch_path`（仅本次调用有效的临时文件）、`run_id`、`node_id`、`patch_sha256` 和布尔值 `is_final`。回调在搜索工作区外自行准备干净基线、运行测试并持久化证据。以零退出码结束，标准输出只写一个 JSON 对象，例如 `{"status":"pass","evidence":"/results/test.log"}`。证据路径可省略，日志写入标准错误。

`pass` 和 `fail` 均为有效判定。`error`、非零退出、超时、非法返回、制品缺失、超限或额度耗尽均令 `verification_incomplete` 为真。未请求验收或无赢家也标记不完整。无赢家时无法导出已评分候选。只有交付与获选候选可比且一致时才共享判定。`first_pass_depth` 取已通过外部验收的候选中最早待评分者的深度，验收不完整时可能漏掉更早的正确补丁。
