# 回放查看器

查看器用于展示一次运行的推进过程、哪些分支参与了评分以及最终选中了哪个补丁。它直接读取已保存的运行记录，无需重新执行任务。

## 打开查看器

操作指南见[回放和分享运行记录](../../docs/viewer.md)。

对于查看器所在主机上的运行，可在页面 URL 末尾追加 `#run=<id>&tab=result` 直接打开结果面板。其他标签页为 `events`、`node` 和 `run`。追加 `&node=<id>` 可直接选中指定节点。

## Run record

导出的运行记录是一个格式标识为 `urn:xgovernor:run-record:1` 的单个 JSON 文档；查看器也可以直接读取运行目录。[未评分补丁导出](../../docs/usage.md#取回未评分的候选)是供人工检查的独立 JSON 文件。

| 字段 | 运行目录中的来源 |
| --- | --- |
| `run`、`patch_view` | `state.json` 中的运行摘要与补丁状态 |
| `request` | `config.json` |
| `usage`、`result`、`failure` | 优先取 `state.json` 的 `record` 下对应字段，否则分别回退至 `usage.json`、`result.json` 和 `failure.json` |
| `events` | 按序号排列的 `events.jsonl`，截至已记录的最后序号 |
| `selection`、`cleanup` | `selection.json` 和 `cleanup.json` |
| `patch` | 当状态为 `delivered` 且字节数匹配时，取 `selected.patch` 的 UTF-8 文本 |
| `omitted` | 未包含在记录中的产物及其省略原因 |

运行目录必须包含带有 `patch_view` 的 `state.json`。查看器只读取普通文件。对于标记为已交付但缺失或损坏的补丁，查看器将其报为 `damaged`。导出超限或损坏详情可查看 `omitted`。

## 评分与选择

[实时跟随显示](../contract/query/src/follow.rs)与[回放前端](static/replay.js)使用 [MCTS](../algorithms/mcts/resources/events-v1.schema.json)、[BoN](../algorithms/bon/resources/events-v1.schema.json) 和 [CrossSolve](../algorithms/crosssolve/resources/events-v1.schema.json) 上报的整数评分版本 `revision`。发布新版本或收到更高版本的测量时，当前分数会清空，迟到的旧版本事件只保留在历史记录中。

| 事件 | 对节点当前评分的影响 |
| --- | --- |
| `evaluation`、`selection_decision` | 当前版本的测量有效（`valid`）且具备终选资格（`eligible`）时展示分数，否则清除该节点的当前分数。没有整数版本的记录不更新评分。 |
| `evaluation_failed` | 清除该节点在当前版本的分数。CrossSolve 带 `test_id` 的事件只表示单个验证格执行失败，不会清除上一轮完整排名。 |
| `score` | 保留原始指标和版本标签，供查看历史事件。 |

CrossSolve 的 `revision` 对应交叉验证轮次。首轮早停原因见[算法说明](../algorithms/crosssolve/README.md#流水线和首轮早停)。旧记录的 `reason` 为 `early_stop_satisfied` 时，使用 `condition` 区分停止原因。

摘要显示当前合格候选的最高分。同分时摘要显示节点 ID 最小的候选，最终选中结果以 `selection` 事件为准。

查看器与 OpenCode 均使用 `replay.js`。MCP 进度视图则基于同一组事件在 `Follow` 中绘制完整的文本搜索树。

| 规则 | 回放查看器与 OpenCode | MCP 进度视图 |
| --- | --- | --- |
| 来自 `node`、`expansion` 和 `node_stage` 的父节点（按首次出现去重排序） | 首个已知非出题者父节点决定节点位置，额外父边用虚线绘制 | 在该父节点下缩进展示，其余父节点用 ↖ 标出 |
| 最新 `node` 状态或 `node_stage` 阶段（包括完成后） | 节点标签 | 显示在 ID 旁的文本 |
| 出题者不纳入求解者树 | 独立轮次区域 | 顶部标题显示当前轮次与阶段 |
| 按上述规则计算的最新评分与版本 | 节点评分 | 显示在阶段旁的评分与版本 |
| 最新 `selection` 及沿所有父边回溯的全部祖先 | 高亮路径 | 候选节点标 ◆，祖先节点标 ◇ |

## 读取进行中的运行

使用相对于查看器页面的路径：`GET api/runs` 列出可用运行；`GET api/runs/<run_id>?after=N` 返回运行记录及序号大于 `N` 的事件；附加 `&patch=0` 可跳过补丁正文。

页面每两秒轮询一次未完成的运行，并在读者从结果面板点击查看完整补丁时才请求补丁正文。

## 测试

```bash
node --test orchestration/viewer/tests/test_replay.js
pip install orchestration/viewer
python -m unittest discover -s orchestration/viewer/tests
```
