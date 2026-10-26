# Agent Runtime 接入指南

runtime 直接实现 `agent_runtime_protocol::AgentRuntime`。

## 必须实现的边界

```rust
#[async_trait]
pub trait AgentRuntime: Send + Sync {
    fn runtime_kind(&self) -> &str;
    fn capabilities(&self) -> BTreeSet<RuntimeCapability>;
    async fn start(&self, request: RuntimeStartRequest,
                   context: RuntimeExecutionContext) -> Result<(), RuntimeError>;
    async fn attach(&self, runtime_id: &str,
                    context: RuntimeExecutionContext) -> Result<(), RuntimeError>;
    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError>;
    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError>;
    async fn submit_turn(&self, request: RuntimeTurnRequest)
        -> Result<RuntimeEventReceiver, RuntimeError>;
    async fn answer_interaction(&self, request: RuntimeInteractionRequest)
        -> Result<(), RuntimeError>;
    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError>;
    async fn export_state(&self, runtime_id: &str) -> Result<RuntimeStateSnapshot, RuntimeError>;
    async fn load_state(&self, runtime_id: &str, state: RuntimeStateSnapshot)
        -> Result<(), RuntimeError>;
}
```

`RuntimeExecutionContext` 只有 `operation_backend`。provider 的创建、恢复、停止、checkpoint 和删除由 `SessionApplication` 通过 `InstanceManager` 完成。runtime 可以保存自身 `ext` 中的 backend 标识，但不持有 manager，也不自行创建、恢复或删除 provider。

## Worker

Pi 和 xiaoO 都采用每个 runtime 实例一个 worker 的形态。worker 使用 `WorkerRequest` / `WorkerResponse` NDJSON；runtime supervisor 负责 worker 进程、turn、interaction、取消和事件转发。worker 退出或协议损坏必须产生 `WorkerUnavailable`，已接受的 turn 必须恰好产生一个 terminal event。

`submit_turn` 必须快速返回 receiver，实际 turn 在后台 task/worker 中执行。`cancel` 必须能影响正在执行的 turn，而不是只返回成功。

## Provider 与操作 backend

Application open/restore 流程先通过 `InstanceManager` 获取 backend，再调用 runtime：

```text
normalizer -> InstanceManager::start/attach -> OperationBackend
           -> RuntimeExecutionContext -> AgentRuntime::start
```

runtime 只能通过 `OperationBackend` 执行文件、命令和搜索操作，不能绕过 provider 隔离边界。

## 状态、checkpoint 和 fork

runtime state 是带 `runtime_kind` 与 `schema_version` 的 opaque snapshot。runtime 只实现 export/load；checkpoint snapshot 的创建、恢复、删除属于 provider manager，Application 负责协调和原子持久化。fork 同样由 Application 组合 provider snapshot 与 runtime state，生成隔离的子 session。

## 新 runtime 清单

1. 实现 `AgentRuntime` 和 worker RPC；
2. 定义自己的 `runtime_kind`、`ext` 命名空间和版本化 state；
3. 只从 `RuntimeExecutionContext` 获取 operation backend；
4. 实现 capability、事件、interaction、cancel 和 worker crash 映射；
5. 在 server 注册 runtime，并为其配置 normalizer 与 provider manager；
6. 添加 protocol round-trip、worker NDJSON、state schema、terminal event exactly-once 测试。

## xiaoO 模型限流

`runtime-xiaoo` 在同一 turn 内重发被 HTTP 429/529 拒绝的模型请求，保留工具循环上下文。部署进程可设置以下环境变量；worker 启动时校验，不接受逐 turn 覆盖：

| 变量 | 默认值 | 范围 |
| --- | --- | --- |
| `XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES` | 10 | 0..=50 |
| `XGOVERNOR_XIAOO_RATE_LIMIT_MAX_WAIT_MS` | 900000 | 0..=3600000 毫秒 |

任一预算为 0 时不重试。次数上限与退避指数按单个模型请求计算，请求成功后清零；下一请求的首次退避从 2 秒档开始。累计等待预算按整个 turn 共享，包括工具循环及上下文压缩的模型调用。Responses 支持 `Retry-After` 秒数和 HTTP 日期；Responses 的显式零值或过期日期按零秒加抖动等待。SDK 路径沿用 SDK 的毫秒建议值（529 为 5000 毫秒，零值和 HTTP 日期回退到退避）。无建议时从 2 秒起翻倍，加入最多 20% 抖动，并封顶 60 秒；有建议时加 0..1 秒抖动。下一次完整等待超出累计预算时立即失败。

限流重试逻辑仅在等待阶段响应取消；进行中的模型请求沿用运行时和 SDK 的取消行为。若一次流式尝试已经调用过输出回调，随后遇到限流则直接以可重试失败结束，不在 turn 内重发该请求，避免拼接重复或作废输出。限流重试用尽后，终态失败的 `retryable` 为 `true`，`details.retry_after_ms` 给出建议等待；额度耗尽（`error.code` 或 `error.type` 为 `insufficient_quota`）、认证等其他错误不重试。被拒请求不计 usage。

每次完成等待后，turn 发送 `xiaoo` Extension：`kind=model_rate_limit_retry`，字段为 `attempt`（本请求的重试次数）、`wait_ms`（本次等待毫秒）、`total_wait_ms`（整个 turn 的累计等待毫秒）和 `reason=rate_limited`。诊断不包含服务 URL、密钥或响应正文。

新 session 的模型预检使用相同的部署配置和等待规则，每次 open 独立计算重试次数与累计等待，不消耗后续 turn 的预算。10 秒超时只限制每次预检请求，限流等待不占用这 10 秒。预检限流用尽或下一次等待超出累计预算，以及单次请求超时，均返回 `Unavailable`（HTTP 503）；认证失败、模型不存在和额度耗尽仍返回 `InvalidRequest`（HTTP 400），不重试。503 的 message 可包含可读的建议等待毫秒数，但既有 open 错误结构没有机器可读的等待字段，客户端不得依赖解析 message。预检不产生 turn 事件，也不计入 turn usage。

预检 future 被丢弃时，等待和在途请求随之停止，tenant 配额预留被释放。资源启动前先持久化 Opening 记录，启动阶段由应用层完成在途操作；调用方未接收 open 结果时，应用层通过既有 close 路径清理资源。发布确认只阻塞对应 runtime ID，不持有全局发布锁。只有资源清理和 Closed 记录写入都成功才释放配额；清理失败保留活动记录与占额，重启时从记录恢复计数，可重试 close 或交由回收流程处理。未完成的 Opening 记录以及保留 open operation intent 的记录均不能重新附着为可用 Session。该 intent 在资源分配前持久化，直到结果确认与快照保存均成功，或 close 确认清理完成后才移除；最终记录已写入 Idle 但保存返回错误时仍由 intent 保持不可附着。open、load 的目标 ID 与 fork 的父/目标 ID 共用屏障；多个 ID 按字典序去重取锁，再进入全局快照事务/发布锁。load 与 fork 拒绝已有记录的目标 ID（含关闭记录），不覆盖其归属。SessionApplication 不另设 open 总期限，HTTP 入口既有的 900 秒传输时限仍生效。重复 open、checkpoint load、fork 和重启恢复不新增模型预检。

普通 open 返回成功时，后台的确认保存与 open intent 退役可能尚未完成；成功响应不代表已取得重启可恢复的持久化确认。若服务在这个窗口崩溃，重启后该 Session 按未完成 open 拒绝附着，并保留资源归属与 tenant 占额。调用方须完成 close 清理，再使用新的 runtime ID 重新 open，不能依赖原成功响应继续附着该未完成的 Session。

Session 的 tenant 占额按同一判定恢复和释放：记录非终态，或仍有该 ID 的 open intent，均占一个额度；两者同时存在只计一次。运行中的预留按 runtime ID 维护，Closed/Failed 但 intent 退休失败的记录在重启后仍占额。close 确认这两个条件均不再成立后仅移除该 ID 的额度，重复 close 不释放其他 Session 的额度。写入已提交但返回错误时，按回读的持久状态判断。

准入写入或核实失败时，应用保留该 ID 的待回收准入信息和已取得的清理句柄。调用方可使用同一 runtime ID 重试 open、load、fork 或 close/reclaim；应用先核实已有记录、intent 与已发起的资源操作，完成必要清理后才重新准入。没有记录的 close/reclaim 仍可返回 NotFound，但会先核实并回收该 ID 的旧预留。恢复计数前也会重试未完成的准入清理；核实或清理仍失败时保留预留，不将未知结果视为已回收。
