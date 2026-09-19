# AGENTS.md

## 仓库职责

xGovernor 是异构 Agent Session 的 Rust 控制面，负责 `SessionApplication`、runtime 注册、provider 与 `InstanceManager`、`OperationBackend`、checkpoint 编排、Host execution、security/tenant 准入、quota、ownership、cleanup 和 recovery。

`RunApplication` / Plugin Host 是已经确定的目标职责，但当前不是已交付子系统。它必须作为 Session execution 之上的窄层实现，Run 与 Session 必须保持分层。

## 开发基线

- 默认开发分支：`master`。
- 开发必须绑定明确的 Task ID，并遵守该 Task 的验收标准。
- `/root/code/atomgit/xiaoO-plan` 是跨仓设计基线。涉及 Run、plugin、ownership、checkpoint、cancel、recovery、Host scoring 或 production readiness 时，必须先阅读对应 Task、Gate、Repository Change Map 和架构决策。
- 任何提交如需推送，只允许推送到名为 `github` 且 URL 指向 `github.com` 的远端；推送前必须核对 remote URL，禁止向 `origin`、`upstream` 或其他非 GitHub 远端推送。

## 修改前必读

阅读 `README.md`、`docs/protocol_boundaries.md`，以及所有受影响 protocol crate 的 README。涉及认证或 ownership 时还需阅读 `docs/tenancy_design.md`；涉及具体 runtime/provider 时需阅读对应开发指南。MCTS 插件化工作必须先阅读：

- `/root/code/atomgit/xiaoO-plan/架构文档/跨仓/规划中/MCTS插件化与xGovernor托管架构决策.md`
- `/root/code/atomgit/xiaoO-plan/开发计划/MCTS插件化与执行后端开发计划.md`

## 架构边界

- `SessionApplication` 始终是唯一的 execution lifecycle owner。
- 规划中的 Run 可以组合并治理多个 Session，但不得复制 Session 状态机。
- Run host 必须通过 `SessionApplication` 请求 Session 操作；只有既有 manager/provider 路径可以管理 provider resource。
- Host exec、文件、搜索和导出操作必须通过 `OperationBackend` 及其 capability 检查。
- `AgentRuntime` 用于适配 Agent decision loop。MCTS 是托管 application/plugin，不是 `AgentRuntime`。
- tenant identity 是授权与 quota 边界；`run_id`、`runtime_id`、provider `owner_ref`、principal 和 backend-native identity 必须保持独立。
- 通用 wire vocabulary 必须保持 runtime/provider neutral；实现专有字段只能位于版本化 extension 边界。

## 允许修改范围

只在职责归属明确的 crate/app 及其测试中完成 Task 所需的最小修改。复用现有 Session、runtime、provider、operation、security、quota 和 cleanup 路径。Task 要求新增 Run 状态或 ownership 记录时，记录必须显式且具备相应持久性；不得从名称前缀、进程 ID 或日志推断 ownership。

## 禁止事项

- 不得把 MCTS tree、UCT/search policy、Author、Solver、selector、scorer 或 official evaluation 放入 xGovernor core。
- 不得把 MCTS 建模为 `AgentRuntime`，不得新建第二套 Session 状态机。
- 不得让 Run host 绕过 `SessionApplication` 管理 provider resource。
- Host 操作不得绕过 `OperationBackend`。
- 不得为 MCTS 托管破坏已有 runtime/provider 路径。
- 不得通过通用 Run API 泄漏 ThinkThread Root、private Child、native snapshot 等后端专有 identity。
- 不得混淆 tenant identity 与 run identity，也不得从不可信请求 body 接受授权 identity。
- 不得把 unsupported 当 success、把 unknown state 当 clean，或用 mock 成功代替真实 provider/runtime correctness。
- 不得降低 protocol boundary、security、ownership、cleanup 或 recovery 测试标准。

## 验证

使用 `README.md` 规定的 Rust 工具链。在仓库根目录、能够访问锁定 registry 和 Git 依赖的环境中运行统一验证入口：

```bash
./scripts/verify.sh
```

该入口依次执行 `cargo fmt --all --check` 和 `cargo test --workspace -j "${CARGO_BUILD_JOBS:-2}"`，默认并发数为 2，可通过 `CARGO_BUILD_JOBS` 覆盖。开发期间应补充针对 package 或 test target 的聚焦验证，但完成前不能以聚焦测试替代全 workspace 测试。`apps/runtime-*/demo/` 下的真实 E2B/runtime 验证需要额外凭据和二进制，仅在 Task 验收要求集成证据时执行。

### 开发期聚焦验证

- 开发循环应按实际变更范围运行 `cargo test -p <package> -j "${CARGO_BUILD_JOBS:-2}"`，避免每次修改都触发全 workspace 编译。
- 聚焦测试不能替代完成前的统一验证；最终仍须运行 `/root/code/atomgit/xGovernor/scripts/verify.sh`。

### 全量验证资源与串行约束

- xGovernor 与 xiaoO 的全量 Rust 验证不得并行运行；两仓统一使用 `/tmp/xiaoo-rust-full-verify.lock` 互斥。
- 默认限制 Cargo 编译并发和测试线程为 2，并降低 CPU 与 I/O 优先级。除非 Task 有明确不同要求，使用：

  ```bash
  flock /tmp/xiaoo-rust-full-verify.lock \
    env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" \
        RUST_TEST_THREADS="${RUST_TEST_THREADS:-2}" \
    nice -n 10 ionice -c2 -n7 \
    /root/code/atomgit/xGovernor/scripts/verify.sh
  ```

### 持久构建缓存与磁盘安全线

- 所有常规 Cargo 编译和测试使用持久目录 `/root/code/atomgit/xGovernor/target`；不得将 `CARGO_TARGET_DIR` 指向 `/tmp` 或其他任务临时目录。
- `/root/code/atomgit/xGovernor/target` 是用户管理的跨任务构建缓存。禁止执行 `cargo clean`，禁止删除、清空、移动或用临时目录替换该目录，也不得将其登记为任务结束时要清理的产物；只有用户再次明确授权时才可处理。
- 开始预期会显著扩充缓存的冷构建或全量构建前，检查 `df -h /` 和 `du -sh /root/code/atomgit/xGovernor/target`。根分区可用空间低于 15 GiB 或使用率达到 75% 时，不得启动新的冷构建；应报告容量状态并等待人工决定，不能通过删除持久 `target` 释放空间。

项目工具链未建立 Clippy baseline，`cargo clippy --workspace --all-targets` 不作为全仓强制门禁。不得为通过当前 Task 而格式化无关文件、自动修复格式或压制 warning。

## 跨仓规则

- MCTS 负责搜索与任务语义；xGovernor 负责托管生命周期和执行治理。
- xiaoO 保持 Agent runtime/native endside 职责；新增通用编排时必须保护现有 xiaoO 和 pi runtime adapter。
- ThinkThread 是存在外部能力 blocker 的未来 backend workstream；其 adapter 必须位于通用 Run/Session contract 之下。
- 除非另有明确批准并改变任务范围，不得修改 `capsule_public`。

## 何时停止编码并请求评审

如果 Task 需要新增跨仓协议、改变公共 wire shape、复制 Session/provider lifecycle、改变 ownership 语义、泄漏 backend identity、推翻 plan 假设，或要求扩大 runtime/provider 影响范围，应停止扩展实现并报告具体设计缺口。只完成可独立安全交付的最小部分，不得自行重设既定架构。

## 完成前自检

确认分支和 Task ID，检查 diff 是否包含无关修改，运行聚焦测试和 workspace 测试，保持 protocol 与 tenant 边界，验证 cleanup/recovery 失败路径，并明确区分目标架构与已交付能力。
