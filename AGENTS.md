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

使用 `README.md` 规定的 Rust 工具链。验证不得降低 correctness、security、ownership、cleanup、recovery、格式或测试门禁；应按以下三级模型选择与当前阶段和风险匹配的最小验证范围。

1. **Level 1 — Development loop**：运行最小受影响 package 和最小受影响 test target，获得快速反馈。
2. **Level 2 — Task-level validation**：扩大到当前 Task 涉及的相关 package、integration test 和失败路径，覆盖 Task 验收范围。
3. **Level 3 — Final verification**：在需要全量证据时运行一次 `./scripts/verify.sh`，或使用与其等价的 GitHub Actions `Verify` 结果。该入口依次执行 `cargo fmt --all --check` 和 `cargo test --workspace -j "${CARGO_BUILD_JOBS:-2}"`。

### 开发期和 Task 级聚焦验证

- 日常开发循环禁止默认执行全 workspace verification，不得在每次代码修改后运行 `./scripts/verify.sh`、`cargo test --workspace` 或 `cargo build --workspace`。Level 3 不得在每个开发循环重复执行。
- 从最小受影响 package 开始，例如 `cargo test -p <affected-package> -j "${CARGO_BUILD_JOBS:-2}"`。如果可以进一步限定，应优先使用 `cargo test -p <affected-package> <test-name>` 或 `cargo test -p <affected-package> --test <test-target>`；命令必须根据实际 crate 和 test 决定，不得机械套用示例。
- 只有聚焦验证不足以覆盖当前 Task 风险时，才扩大到相关 package 或 integration tests，而不是直接升级为全 workspace 验证。
- 普通聚焦测试不使用全量验证锁，也不需要仅因已有 cache 下的单 package/test 验证而执行磁盘容量检查。
- `apps/runtime-*/demo/` 下的真实 E2B/runtime 验证需要额外凭据和二进制，仅在 Task 验收要求集成证据时执行。

### 最终全量验证

只有以下场景允许执行 full workspace verification：

1. 当前 Task 已完成，准备最终交付，并且该变更需要全量验证证据；
2. 用户明确要求执行全量验证；
3. 修改确实跨越多个核心 crate，聚焦验证不足以覆盖风险；
4. 正在调查只有 workspace composition 才能复现的问题。

即使符合条件，也应集中执行一次，而不是在每轮修改后重复执行。在 GitHub Actions `Verify` 尚未启用时，影响代码、测试、依赖或构建配置的 Task 在最终交付前保留一次必要的本地 `./scripts/verify.sh`；聚焦测试不替代这份最终全量证据。

如果 `./scripts/verify.sh` 已针对当前最终代码状态成功执行，并且此后没有影响代码、测试、依赖或构建配置的修改，不得为了“确认”再次运行。只修改 PR 描述、查看 diff 或输出总结不触发重跑。全量验证后若又修改实际代码，先按范围运行聚焦测试，最终交付前再判断是否需要重新取得全量证据，不得机械重复。

当 GitHub Actions `Verify` workflow 已启用，并且当前 PR/commit SHA 的 CI 已成功执行与 `./scripts/verify.sh` 等价的全量验证时，该 CI 结果可作为 Level 3 证据；不得再次在本地重复完整 workspace verification，除非用户明确要求或正在调查 CI/local 差异。正常情况下不应无具体理由同时执行本地和 CI 两份全量验证。

### 文档类修改

如果修改仅限 `AGENTS.md`、PR Template、普通 Markdown、注释性文档或 workflow metadata，且没有改变 Rust source、tests、`Cargo.toml`、`Cargo.lock`、build scripts 或 generated source，默认不运行 `cargo test --workspace` 或 `./scripts/verify.sh`。只执行与变更相关的轻量检查，例如 `git diff --check` 及文档自身已有的专用检查。

### 当前共享开发机资源约束

以下共享开发机资源约束仅适用于仓库位于 `/root/code/atomgit/` 的当前共享开发环境。GitHub Actions、独立容器和其他开发机不得被要求存在 `/root/code/atomgit`、`/tmp/xiaoo-rust-full-verify.lock` 或本节指定的持久 `target` 路径。

- 只有实际执行 Level 3 本地全量 Rust verification 时，xGovernor 与 xiaoO 才使用 `/tmp/xiaoo-rust-full-verify.lock` 互斥；普通 package/test 聚焦验证不得抢占该锁。
- 本地全量验证默认限制 Cargo 编译并发和测试线程为 2，并降低 CPU 与 I/O 优先级。除非 Task 有明确不同要求，使用：

  ```bash
  flock /tmp/xiaoo-rust-full-verify.lock \
    env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" \
        RUST_TEST_THREADS="${RUST_TEST_THREADS:-2}" \
    nice -n 10 ionice -c2 -n7 \
    /root/code/atomgit/xGovernor/scripts/verify.sh
  ```

- 所有常规 Cargo 编译和测试使用持久目录 `/root/code/atomgit/xGovernor/target`；不得将 `CARGO_TARGET_DIR` 指向 `/tmp` 或其他任务临时目录。
- `/root/code/atomgit/xGovernor/target` 是用户管理的跨任务构建缓存。禁止执行 `cargo clean`，禁止删除、清空、移动或用临时目录替换该目录，也不得将其登记为任务结束时要清理的产物；只有用户再次明确授权时才可处理。
- 仅在预期会触发大量重新编译的 cold build 或 full workspace verification 前检查 `df -h /` 和 `du -sh /root/code/atomgit/xGovernor/target`；已有 cache 下的普通单 package/test 验证不需要每次检查。根分区可用空间低于 15 GiB 或使用率达到 75% 时，不得启动新的冷构建；应报告容量状态并等待人工决定，不能通过删除持久 `target` 释放空间。

项目工具链未建立 Clippy baseline，`cargo clippy --workspace --all-targets` 不作为全仓强制门禁。不得为通过当前 Task 而格式化无关文件、自动修复格式或压制 warning。

## 跨仓规则

- MCTS 负责搜索与任务语义；xGovernor 负责托管生命周期和执行治理。
- xiaoO 保持 Agent runtime/native endside 职责；新增通用编排时必须保护现有 xiaoO 和 pi runtime adapter。
- ThinkThread 是存在外部能力 blocker 的未来 backend workstream；其 adapter 必须位于通用 Run/Session contract 之下。
- 除非另有明确批准并改变任务范围，不得修改 `capsule_public`。

## 何时停止编码并请求评审

如果 Task 需要新增跨仓协议、改变公共 wire shape、复制 Session/provider lifecycle、改变 ownership 语义、泄漏 backend identity、推翻 plan 假设，或要求扩大 runtime/provider 影响范围，应停止扩展实现并报告具体设计缺口。只完成可独立安全交付的最小部分，不得自行重设既定架构。

## 完成前自检

确认分支和 Task ID，检查 diff 是否包含无关修改，按三级模型记录适用的聚焦、Task 级和最终验证证据，保持 protocol 与 tenant 边界，验证 cleanup/recovery 失败路径，并明确区分目标架构与已交付能力。
