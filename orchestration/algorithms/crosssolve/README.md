# CrossSolve@6

面向 generic 仓库任务的六节点搜索。默认最多发起 6 次 Agent 回合，启用读前缀复用后最多 7 次，每个回合可以包含多次模型请求。协调器不额外调用 Author 或终选模型。

## 运行

使用 Python 3.11+，在仓库根目录将下面四个包安装到宿主配置的同一个 Python 环境。算法目录指向本仓库的 `orchestration/algorithms`。宿主编译时会嵌入算法注册表，已有的旧版二进制需要重新构建。执行环境需提供 Bash 和 Git。

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks \
  ./orchestration/algorithms/common ./orchestration/algorithms/crosssolve
python3 -m unittest discover -s orchestration/algorithms/crosssolve/tests -v
cargo build -p orchestration-cli --bin xg-go
./target/debug/xg-go run -a crosssolve --param max_concurrent=3 -- "修复导入失败"
```

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `max_concurrent` | 3 | 求解、产品快照恢复和交叉测试共享的并发上限 |
| `fork_policy` | `fixed` | `fixed` 从干净根分别开始，`pre_write` 让首轮三个 Solver 共享首次写入前的阅读历史 |
| `early_stop` | `both` | 首轮胜者没有有效失败点或完整矩阵同分时早停。可单选严格的 `all_pass`、`all_equal`，或用 `off` 关闭 |
| `weighting` | `bounded` | 默认使用基础权重加熵增量。设为 `entropy` 时仅使用熵，全部为零时回退到等权 |
| `entropy_weight` | 0.5 | 默认模式中熵的系数，范围 0 到 1。设为 0 可做等权对照 |
| `max_matrix_runs` | 不限 | 交叉执行次数上限，最小 9，含重试。无法补齐下一轮时返回最近的完整排名 |
| `roles` | 使用宿主配置 | 分别设置 `solver-init` 和 `solver-step` 的模型与推理参数 |

## 读前缀复用

两种模式都把共同的任务、验证要求和已有交叉验证证据放在提示词前部，把本轮的求解指令放在末尾。模型服务能否命中缓存取决于具体提供方。

```sh
./target/debug/xg-go run -a crosssolve --param fork_policy=pre_write -- "修复导入失败"
```

启用后，先用 `solver-init` 阅读仓库。协调器拒绝首次文件写入，等待回合结束，核对写请求所属的分支和作业，并检查相对干净根的工作区差异。只有确认写入被拒且工作区未变，才从同一个快照分别派生 A、B、C。每个分支继承阅读历史，单独接收自己的求解方向。如果第一名继承了这段阅读历史，R0、R1 会随第一名的完整会话一起继承。挑战、产品快照恢复和交叉测试仍使用空会话。

若读前缀不可用，首轮从干净根独立求解。若读取回合已经完成了产品补丁，则作为 A 的产出独立验证，B、C 仍从干净根开始。单个恢复请求被拒时，仅该分支回退。查看 `read_prefix` 事件可了解快照、耗时、token 和处理原因，单分支回退记录在 `prefix_fallback`。

共享成功时，首轮早停共发起 4 次 Agent 回合，完整搜索共 7 次。前缀回合不参与矩阵评分。实验可比较两种模式的总 token、缓存命中、端到端耗时和候选多样性。

## 第二轮恢复父节点会话

在 `fixed` 和 `pre_write` 两种模式下，首轮 Solver 先单独交出验证脚本，清理工作区中的 `.xgovernor/`，再用 `<run_id>:<node_id>:history` 保存工作区和求解会话的联合快照。此快照不绑定 `candidate_id`，仅供 R0、R1 通过 `inherit_history=True` 续接胜者的对话和工具结果。

协调器通过宿主的 `snapshot` 和 `fork` 恢复产品。首轮复用已去除验证资产的联合快照。后续节点使用 `<run_id>:<node_id>:product` 临时快照。恢复产品时设定 `inherit_history=False`，再用 `host.diff` 对照干净根核验产品差异。只有核验一致才以 `<run_id>:<node_id>:solution` 和对应的 `candidate_id` 绑定正式快照。交叉验证、X 和最终交付都使用正式快照。这样分支无需 `.git`，Git 对象格式和二进制补丁由宿主处理。

`history_restored` 的 `state_ref` 指向联合快照，`product_state_ref` 指向同一父节点的正式候选。保存会话失败时记录 `history_export_failed`，再尝试保存临时产品快照。缺少会话或恢复失败的修复节点会记录 `history_fallback`，从父节点的正式候选和完整任务提示重新启动。产品快照保存、恢复或绑定失败时，候选不参与评分，已提取的有效脚本仍可参与交叉验证。

运行 `cargo test -p orchestration-run-manager --lib crosssolve_` 可通过真实 worker 验证 R0、R1、X 分别凭新补丁获胜，以及 SHA-256 仓库二进制补丁的交付和自动写回。

[OpenCode 集成测试](../../../platform/tests/compat/tests/fixtures/crosssolve_history.py)用本地模拟模型检查两种模式的实际请求。将编译好的 `xg-go`、`xg-opencode-acp` 和 OpenCode 放入 `PATH`，将 `XGOVERNOR_TEST_PYTHON` 指向安装上述四个包的解释器后运行该脚本。测试在临时仓库中使用 `worktree.isolation=none` 执行固定命令。

## 流水线和首轮早停

同一轮的 Solver 只读取上一轮的结果。每个 Solver 完成求解和产品快照恢复后，协调器立即将已具备产品和脚本的组合加入验证队列。例如 A 还在求解时，B、C 之间的四个组合就可以执行。若矩阵预算不足以覆盖本轮最大新增格数，先等本轮去重，再决定是否执行。整轮结束后按固定派发顺序确定重复资产的代表、汇总结果和重试，再计算排名。单并发时仍按顺序执行。

分支调用超时、连接中断或无法确认分支释放时，执行器保留首个致命错误，停止派发并取消排队任务。运行中的作业在下一次轮询时通过宿主的 `cancel_job` 请求取消（需宿主授权），各分支仍会尝试释放。若作业失败后释放也失败，终态保留作业错误，清理错误单独记录在进度中。宿主提供的部分输出保存在失败事件的 `partial_output` 字段中。

普通 Solver 作业失败且分支成功释放时，仍保留该节点的有效脚本。验证作业报告的超时按下表重试。

每轮评分前必须至少有一列有效测试，即使设置 `early_stop=off` 也适用。脚本缺失、全部无效或互相冲突导致无法评分时，运行以 `invalid_scoring_basis` 失败。超时、基础设施错误或未判定结果在重试后仍使所有列不可用时，运行以 `execution_error` 失败。此时 `matrix_rank` 记录 `winner=null` 和空的 `scores`，不沿用上一轮胜者，不生成交付补丁或自动写回计划。有效脚本明确报告的 `FAIL` 仍参与评分，即使所有候选全部失败。

默认 `early_stop=both` 在首轮重试、隔离和排名结束后，按下表顺序判断。只有胜者在有效列中存在明确的失败检查点，且未触发同分早停，才派发 R0、R1。胜者的加权相对分即使为 1，也可能仍有失败检查点。完整矩阵指 A、B、C 都提交了可恢复的产品和测试，且没有列被排除。相同内容的提交可复用同一格的结果。

| `search_stopped.condition` | 触发条件 |
| --- | --- |
| `all_pass` | 矩阵完整且所有候选全部通过 |
| `leader_pass` | 矩阵完整，胜者全过，其他候选仍有失败 |
| `no_repair_target` | 提交不全或有排除列，胜者通过全部剩余有效检查。保留排除记录，不计作 `all_pass` |
| `all_equal` | 矩阵完整且最高与最低加权分之差不超过 `1e-12`。即使全部检查失败或各自失败项不同，仍按派发顺序选择并在 `limitations` 列出胜者失败项 |

触发后跳过 R0、R1 和 X。结果的 `stop_reason` 与 `search_stopped` 事件的 `reason` 都直接使用表中的条件名。事件还保留 `condition`、`revision=1` 和 `saved_turns=3`。Viewer 和 Follow 回放旧记录时会读取 `condition` 区分早停原因。单独指定 `early_stop=all_pass` 或 `early_stop=all_equal` 时只检查对应的严格条件。固定六回合对照使用 `--param fork_policy=fixed --param early_stop=off`，并保证预算充足。

每轮排名发布时，`evaluation.valid` 表示分数有效，`eligible` 表示可参与终选，`passed` 表示是否通过全部有效检查。即使没有通过任何检查，候选也可能有有效分数。`elapsed_ms` 累计本轮该候选实际执行的验证耗时，包含重试，不计复用的格子。评分完成后节点进入 `completed`，预算不足未评分的新候选进入 `stopped`。

## 验证状态和重试

每次实际执行都会生成一个 `matrix_cell` 事件。新字段 `status` 区分六种状态，原有 `verdict` 仍表示通过、失败或未判定。重试仅针对该格，在新分支上进行，受 `max_matrix_runs` 限制。

| status | 判定依据 | 处理 |
| --- | --- | --- |
| `pass` | 具名检查全部通过，退出 0 | 参与评分 |
| `fail` | 至少一项具名检查失败，退出 1 | 按通过的检查点比例评分 |
| `invalid_test` | 非法或重复 ID、退出 0 却无检查、检查结果和退出码矛盾、脚本按约定退出 2 | 该格不重试，本列不评分 |
| `infra_error` | 宿主或分支操作失败、执行中断、命令不可用（126、127） | 最多重试一次 |
| `timeout` | 宿主报告超时，或脚本退出 124 | 最多重试一次 |
| `unknown` | 退出 1 且没有检查标记，或其他无法归类的退出码 | 记录错误指纹，最多重试一次 |

错误指纹 `error_fingerprint` 根据状态、退出码和截断前的诊断计算。同一脚本在两个不同产品上返回相同的 `invalid_test` 指纹，且尚未观察到正常判定时，协调器取消该列尚未启动的任务，后续轮次也跳过相同内容的脚本。已启动的验证会正常收尾。取消的格子不占预算，不生成虚构结果。`test_quarantined` 记录触发指纹和本轮跳过的格数。相同的 `unknown` 指纹不会触发整列停跑。

单个无效格就足以让整列退出评分。即使其他列全部通过，也不能触发首轮 `all_pass` 或 `all_equal`。在提交阶段未通过 Bash 语法检查的脚本直接被拒绝，同样无法提供早停证据。

## 求解与验证

- A、B、C 从干净根独立求解，分别从最小复现、调用方和边界条件入手。R0、R1 从当前第一名的候选快照出发，使用完全相同的提示词独立修复有需求依据的缺陷。若对照实验关闭默认早停且所有检查均通过，两个节点都检查调用方是否出现兼容性回归。X 对新的第一名构造反例，可以只提供测试。
- 每个回合最多提供一行产品和一列测试。协调器单独读取 `.xgovernor/verify.sh`，清理保留目录后保存快照，并核对恢复后的产品差异。失败回合若留下可读取的脚本，仍可贡献测试。
- 行和列分别按内容去重，每格从候选快照分叉，只注入本列脚本。公共 generic 评分器一次解析标准输出并检查退出码，校验通过后将检查点 ID 和布尔结果交给矩阵。标准输出只允许 `PASS <id>` 或 `FAIL <id> <原因>`，诊断信息写入标准错误。全部通过时退出 0，存在失败时退出 1。重试后仍有未判定结果时整列暂缓计分。网络、凭据隔离和命令超时沿用宿主策略与任务环境，请在适合执行生成代码的环境运行。
- 脚本可用单行注释 `# crosssolve: {"input":"操作及全部前提","expected":"期望结果"}` 声明断言。相同结构化输入出现不同期望时，相关列暂停计分并进入审查材料。未标注的语义冲突需要 Challenge 检查。
- 检查应通过原仓库公开入口或任务明确要求的接口验证行为，不得依赖候选新建的私有文件或辅助函数。同一脚本在所有候选上必须输出相同的检查点 ID 集合，每个 ID 恰好一次，如 `PASS login.ok`、`FAIL login.empty expected ... actual ...`。产品错误应报告受影响的 ID，测试脚本自身错误退出 2。ID 集合不同则整列排除。
- 排名只使用相对分。每轮对同一脚本下各候选通过的检查点数 n 计算 (n − min) / (max − min)。由于检查点集合一致，这与对通过率做 Min-Max 归一化等价。全列同分时均记 0.5。原始通过率仅供复核，是否全过以检查点实际结果为准。
- 每个检查点按候选通过比例计算二元熵，取该脚本各检查点熵的平均值 H。默认脚本权重为 `1 + entropy_weight × H`，脚本不会因为检查点多而多得票。最终得分为各有效脚本列内得分的加权平均。平局按 A、B、C、R0、R1、X 的派发顺序决胜。没有有效产品时运行失败。
- 同一运行内复用旧格。互不重复且无重试时，累计执行数为 9、25、25 至 36。可在 `assets`、`matrix_cell`、`matrix_rank` 事件中查看来源、逐格检查点 ID 与结果、通过数和总数、绝对分与相对分、执行时间、权重、排除原因和删列后的赢家。脚本与补丁正文仅用于本次搜索，测试不会写入交付快照。

generic 任务没有内置独立验收。交叉得分反映本次候选池里的表现，不能替代外部基准的解决率。
