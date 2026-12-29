# Agent Runtime 接入指南

OpenCode 和 xiaoO 实现 [`AcpAgent`](../agents/acp/src/runtime.rs)，由共享的 `AcpRuntime` 实现 [`AgentRuntime`](../contracts/agent/src/runtime.rs)。适配器提供可执行文件探测、启动命令和状态传输方式。宿主在分配执行环境前检查 Agent 安装。

## 回合与取消

`submit_turn` 返回事件接收器。运行时在后台处理 ACP 提示、工具回调及权限请求。每个已接受的回合只发送一个终态事件，连接中断前收到的部分输出不能作为成功凭据。

取消时拦截新操作，通知 Agent 并等待已有操作清理。若取消后无法确认结果，运行时报告 `operation_result_unknown`。停止实例时回收 ACP 进程组。

当工作区桥接插件封锁、运行时断开或执行结果无法确认时，宿主中断当前回合，拒绝在同一实例上继续执行或导出状态。旧操作或清理结果未知时报告 `operation_result_unknown`，已确认停止和清理但实例不可用时报告 `execution_environment_unusable`。`RuntimeFailure.details` 保留首次失败的 `operation`、`stage`、`stop_confirmed` 和 `cleanup_confirmed`，`has_unknown_outcome` 记录是否有未确认的操作，回合清理结果另见 `turn_cleanup_confirmed`。若清理失败前已有明确的模型错误或终端拒绝，`primary_failure` 保留其分类和脱敏诊断。

## Provider 与操作 backend

宿主在启动或恢复时通过 `InstanceManager` 获取 backend，再调用 runtime。

```text
InstanceManager::start/attach -> OperationBackend
           -> RuntimeExecutionContext -> AgentRuntime::start
```

runtime 只能通过 `OperationBackend` 执行文件、命令和搜索操作，不能绕过 provider 隔离边界。

## 状态、checkpoint 和 fork

runtime state 是带 `runtime_kind` 与 `schema_version` 的 opaque snapshot。runtime 只实现 export/load；checkpoint snapshot 的创建、恢复、删除属于 provider manager，宿主负责将工作区快照与运行时状态关联。搜索分叉时，后端用它们恢复新分支。

## 接入检查

- 核对可执行文件、启动配置和状态格式。
- 通过宿主注入的操作接口访问工作区，验证权限拒绝与取消。
- 检查成功、失败和中断时的终态事件，以及分支恢复后的隔离。
