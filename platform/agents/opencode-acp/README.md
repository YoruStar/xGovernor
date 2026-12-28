# 通过 ACP 运行 OpenCode

使用 `xg-opencode-acp` 让客户端接管 OpenCode 2.3.0 及以上版本的文件访问与 shell 命令执行。客户端与 OpenCode 通过标准输入输出以 Agent Client Protocol（ACP）v1 交换消息。

## 启动会话

1. 在仓库根目录构建可执行文件：

   ```sh
   cargo build --locked -p xg-opencode-acp
   ```

2. 配置 ACP 客户端启动构建出的可执行文件：

   ```sh
   target/debug/xg-opencode-acp
   ```

   进程会等待客户端的第一条消息，默认使用 `PATH` 中的 `opencode` 以及你现有的 OpenCode 模型设置和登录状态。设置 `OPENCODE_EXECUTABLE` 可指定其他可执行文件，设置 `OPENCODE_CONFIG` 可指定特定配置文件。

3. 在客户端中启用文件读取、文件写入和终端能力，并在打开会话时传入工作区的绝对路径。

每次工具运行前，客户端都会收到权限请求。搜索按读取处理，编辑按写入处理。允许执行 shell 命令同样意味着允许 Agent 通过 shell 写入文件。OpenCode 不会向你发起交互式提问。

## 受管工具的执行规则

新建和恢复的会话都只开放六个工具。同一受管实例中的 `edit`、`write`、`shell` 在授权后按入队顺序执行。`read`、`glob`、`grep` 可以并发运行。不同候选使用独立进程，互不等待。

- `edit` 从读取到写入确认期间独占队列。可以用 LF 匹配 CRLF 文本，插入的换行沿用目标区域的格式。旧文本已被改掉时，编辑失败。
- `write` 会覆盖整个文件。新内容未带 UTF-8 BOM 时，写入前只检查已有普通文件的前 3 个字节，以保留原有 BOM。此检查包含在写入权限内，不向模型返回文件内容。
- 取消会跳过排队中的操作。已发出的写入仍会等待回执，取消不会撤销已落盘的更改。终端在退出确认前发生异常或取消时，适配器会请求停止、确认退出并释放终端。若写入结果或终端清理无法确认，包装进程立即上报并终止当前会话，不等待并发读取或清理完成。插件侧的纯读取不会触发新写入或启动命令。

`XGOVERNOR_AGENT_SEARCH_ENTRIES` 限制每页目录项和搜索结果条数，与工具请求的条数取较小值。未设置时不额外限制条数，设置时须为正整数。结果被截断时，提示会显示在分页内容之后。如果终端输出已被裁剪，返回的首条结果可能并非实际第一条。

创建终端时，桥接插件将 OpenCode 提供的 `context.id` 写入 `_meta["org.openeuler.xgovernor/toolCallId"]`。宿主据此关联工具调用和终端，独立监控每条命令的输出。缺少 ID 时省略该字段。

写入、目录列表、搜索和命令依赖客户端终端中的 Bash 及标准 Linux 工具。除了 `shell` 调用指定的毫秒级超时，xGovernor 还可通过 `command_timeout_s` 限制每条沙箱命令。沙箱确认超时并停止后，模型会收到超时提示、实际退出码、已有输出和截断状态，即使退出码为 0 也会标明超时。目录探测、搜索或写入准备超时会中止本次工具调用，允许后续调用继续。

在 worktree 和远程会话中，OpenCode 看到的工作区路径均为 `.`，写入、编辑和搜索均以相对路径上报工作区文件；客户端仍会收到绝对文件路径和终端工作目录。在 shell 命令中请使用 `"${TMPDIR:-/tmp}"` 存放临时文件。shell 输出和文件内容中已包含的绝对路径会原样保留。

## xGovernor 的 ACP 终端回执

`terminal/wait_for_exit` 的结果与 `terminal/output` 的 `exitStatus` 共用退出状态。xGovernor 在 `_meta["org.openeuler.xgovernor/terminal"]` 中提供以下字段。

| 字段 | 含义 |
| --- | --- |
| `timedOut` | 沙箱是否报告命令超时。仅凭退出码或输出无法判定超时。 |
| `timeoutSource` | 命令截止为 `"sandbox"`，终端无进展为 `"tool_idle"`，未超时为 `null`。 |
| `timeoutMs` | 触发空闲超时时为工具空闲时限，否则为 ACP 交给沙箱的命令时限（毫秒）。未指定时为 `null`，不推断后端自身的默认值。 |
| `stopConfirmed` | 返回退出状态时为 `true`，表示命令已经停止。 |

命令确定未启动时，等待和读取输出都会返回 JSON-RPC 错误 `-32602`，`error.data.reason` 为 `not_started`、`invalid_path` 或 `permission_denied`。适配器只需释放终端，释放成功后可继续调用。执行或清理结果未知时，xGovernor 会中断回合并回收实例，客户端不能依赖模型继续处理工具错误。

包装进程按插件实例、会话和工具编号核对操作，收到该回合的工具结束回执后才转交回合结果。插件被替换时，若旧实例仍有未结算工具，包装进程上报实例失效。插件首次封锁时，包装进程通过 ACP 通知 `_org.openeuler.xgovernor/environment_blocked` 立即上报。参数包括 `sessionId`、失败的 ACP 方法 `operation`、停止确认 `stopConfirmed` 和清理确认 `cleanupConfirmed`。只有明确收到确认时对应标记才为真。若连接终止后仍缺少工具结束回执且未收到具体失败通知，包装进程以 `bridge` 标记未确认的操作。若命令明确未启动而释放终端失败，`primaryFailure` 保留原始拒绝分类。若包装进程已收到模型错误，`promptError` 保留 RPC 错误码、HTTP 状态、超时和重试标记。通知不携带命令、文件内容或异常原文。

## 在另一个 worktree 中继续会话

1. 等待当前回合结束，然后使用原始会话 ID 和数据目录导出对话：

   ```sh
   target/debug/xg-opencode-acp export "$SESSION" > conversation.json
   ```

2. 将 `WORKTREE` 设为目标 worktree 的绝对路径。因为导入可能会保留原始会话 ID，请为每个目标使用独立的数据目录：

   ```sh
   export XDG_DATA_HOME="$HOME/.local/share/branch-a"
   target/debug/xg-opencode-acp import conversation.json "$WORKTREE"
   ```

   该命令仅输出导入后的会话 ID。

3. 使用与导入时相同的 `XDG_DATA_HOME` 启动端点，向其发送携带上述 ID 和目标 worktree 路径的 `session/load`，即可在该 worktree 中继续对话。
