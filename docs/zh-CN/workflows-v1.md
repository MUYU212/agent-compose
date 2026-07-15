# 多 Agent 工作流编排 V1

工作流是独立于 Project 的一级资源，用于把固定命令、Agent、LLM、条件、HTTP、Capability/Action 和事件发布等步骤组织成一个可持久运行的无环 DAG。工作流通过 `agent_definition_id` 引用现有 AgentDefinition，不复制或隶属于某个 Project。

V1 提供后端、Connect API 和 TypeScript 客户端契约。可视化画布由独立的 `agent-compose-ui` 仓库实现，不在本仓库范围内。

## 生命周期

工作流采用以下生命周期：

1. `CreateWorkflow` 创建工作流和初始草稿。
2. `UpdateWorkflowDraft` 通过 `expected_spec_hash` 做乐观并发更新。
3. `ValidateWorkflowDraft` 规范化并检查 DAG、CEL、节点配置及 Agent/Action 引用。
4. `PublishWorkflow` 创建不可变 revision，并原子替换当前触发器投影。
5. `StartWorkflowRun` 只启动已发布 revision。Run 始终固定到一个 revision，后续草稿修改或重新发布不会改变正在运行的实例。

相同内容的重复发布不会创建新 revision。删除是软删除，会同时禁用工作流和当前触发器。

## 图与执行语义

V1 支持顺序、并行 fan-out、条件分支和多路汇聚，不支持循环、人工审批、等待节点和子工作流。

- Trigger 节点必须是图的根节点。
- 图必须无环，且每个节点都必须能从至少一个 Trigger 到达。
- 边条件为 CEL 布尔表达式。条件为 false 的边不会参与本次执行。
- 汇聚节点等待所有上游进入终态，再根据 active 边决定是否运行。
- 没有 active 输入的节点会标记为 `skipped`。
- 节点失败默认使 Run 失败；`failure_policy: CONTINUE` 允许下游继续处理失败结果。
- 一个 Run 默认最多并行执行 4 个节点，可通过 `settings.maxParallelNodes` 调整。
- 同一工作流默认串行运行多个 Run；`PARALLEL` 允许多个 Run 同时执行。

节点默认使用独立 sandbox。多个 Agent/Command 节点设置相同 `sandboxGroup` 后，会在同一个 Run 内共享文件环境，且组内节点强制串行。sandbox 不会跨 Run 复用，Run 终止后由控制器清理。

## CEL 上下文

输入绑定、JSON Transform、Condition 和边条件使用 CEL，不执行任意 JavaScript。可读上下文固定为：

| 变量 | 内容 |
| --- | --- |
| `trigger` | 启动 Run 时的 JSON 输入，或定时/事件触发器生成的输入。 |
| `nodes` | 已执行节点的结构化输出、原始文本、状态、错误和工件。 |
| `workflow` | 工作流 ID、名称和 revision。 |
| `run` | Run ID、状态、correlation 和 parent 信息。 |

节点对象会直接暴露结构化输出字段，并额外提供：

- `_status`: 节点状态。
- `_raw_text`: Agent、LLM、Command 或 HTTP 的原始文本。
- `_error`: 执行错误。
- `_artifacts`: 工件列表。

示例：

```cel
nodes.analyze.score >= 0.8
```

```cel
{"summary": nodes.agent_a.text + "\n" + nodes.agent_b.text}
```

CEL 的根对象使用动态类型。需要布尔结果时，应写成 `nodes.route.result == true`，不要仅写 `nodes.route.result`。

## 内置节点

| 分类 | 节点 |
| --- | --- |
| Trigger | Manual、Cron、Interval、Webhook、Event |
| Agent | Agent、LLM |
| Integration | HTTP、Capability、Action、Publish Event |
| Flow/Transform | Condition、JSON Transform |
| Utility | Command、Shell、Log |

`ListWorkflowNodeTypes` 返回每个节点的配置、输入、输出 JSON Schema、分类、副作用标记、重试能力和 sandbox 要求，供客户端动态生成属性表单。

Agent 与 LLM 的 `config.output_schema` 是可选 JSON Schema。存在结构化输出时，下游直接读取其字段；原始文本仍保存在 `_raw_text`，相关 stdout、stderr、transcript 和文件通过工件返回。

Action 通过可注册的 `ActionProvider` 执行。V1 自带 Capability/Connect JSON 适配边界，但不内置飞书凭证或飞书 SDK。真实通知可以由具备 Capset 的 Agent 自主发送，也可以注册专用 ActionProvider。

## 触发器

- Manual：通过 `StartWorkflowRun` 显式启动。
- Cron：五段 cron 表达式，可设置 IANA timezone。
- Interval：按 `interval_ms` 调度。
- Event：按持久 Topic Event 的 topic pattern 匹配。
- Webhook：扫描现有 webhook 写入的持久 Topic Event，不直接竞争 Loader Bus。

Event 和 Webhook Trigger 在发布或从 disabled 切换到 enabled 时记录事件高水位，默认不会回放启用前的事件。

Publish Event 会保留 `correlation_id`、parent event/run 和链路深度。超过目标工作流的 `maxEventChainDepth` 后，事件 delivery 会标记为 `skipped`，避免工作流相互触发形成无限链路。

## 运行、幂等与恢复

Run 状态：`QUEUED`、`RUNNING`、`CANCELING`、`SUCCEEDED`、`FAILED`、`CANCELED`。

Node 状态：`BLOCKED`、`READY`、`RUNNING`、`RETRY_WAIT`、`SUCCEEDED`、`FAILED`、`SKIPPED`、`CANCELED`。

- `StartWorkflowRun.client_request_id` 在工作流范围内幂等；重复请求返回同一个 Run。
- 每次 attempt 有唯一 `execution_id`。
- HTTP、Command、Agent、Action/Capability 同时得到稳定的 `run_id/node_id` 幂等键。
- 有副作用节点默认只执行一次。显式配置重试时，验证器会提示调用方必须真正支持幂等键。
- Worker 使用 owner/lease 和 CAS claim，外部调用期间不持有 SQLite 事务。
- daemon 重启后，安全节点可按重试策略重新排队；有副作用且结果未知的 attempt 会标记为 `UNKNOWN/INTERRUPTED` 并使节点明确失败，不伪装为恰好一次。
- `StopWorkflowRun` 先持久化 `CANCELING`，停止领取新节点并取消活动 context；活动 attempt 收敛后才进入 `CANCELED`。

`FollowWorkflowRunEvents` 从 SQLite 回放持久事件。传入 `after_sequence` 可以在断线后续订；`follow: false` 只读取当前 backlog，`follow: true` 会持续到 Run 进入终态。

## 工件与大小边界

SQLite 中 Run、Node 和 Attempt 的输入、输出及 raw output 均限制为最多 1 MiB。超过限制时：

- 完整 JSON、stdout、stderr、transcript 或大响应写入 `DATA_ROOT/workflows/runs/...`。
- SQLite 和公开 API 中保留摘要、SHA-256、大小和 `artifact_ref`。
- 控制器在执行下游 CEL 或节点时会自动从工件恢复完整 JSON。
- HTTP 和 Capability 响应另有 64 MiB 安全上限，1 MiB 到 64 MiB 的结果正常工件化。

HTTP 结果只保留允许列表中的安全响应头，避免把 Cookie、Authorization 或 API key 写入持久运行结果。

## Connect JSON 示例

示例目录：

- [主验收链](../../examples/workflows/primary-agent-chain.json)：固定 Command -> 分析 Agent -> Condition -> 通知 Agent -> Action Mock。
- [并行汇总](../../examples/workflows/parallel-agents.json)：两个 Agent 并行执行后由 LLM 汇总。

两份文件都是 `CreateWorkflowRequest` 的 Connect JSON body。先把其中的 Agent ID 改为已存在且启用的 AgentDefinition；主验收链中的 `mock` ActionProvider 仅用于测试，需要由宿主注册实现。

```bash
curl -sS \
  -H 'Content-Type: application/json' \
  --data-binary @examples/workflows/primary-agent-chain.json \
  http://127.0.0.1:7410/agentcompose.v2.WorkflowService/CreateWorkflow
```

取得响应中的 `workflow.summary.workflowId` 与 `workflow.draft.specHash` 后发布：

```bash
curl -sS \
  -H 'Content-Type: application/json' \
  -d '{"workflowId":"WORKFLOW_ID","expectedSpecHash":"DRAFT_HASH"}' \
  http://127.0.0.1:7410/agentcompose.v2.WorkflowService/PublishWorkflow
```

然后启动已发布版本：

```bash
curl -sS \
  -H 'Content-Type: application/json' \
  -d '{"workflowId":"WORKFLOW_ID","triggerNodeId":"trigger","input":{"incident":"disk full"},"clientRequestId":"demo-run-1"}' \
  http://127.0.0.1:7410/agentcompose.v2.WorkflowRunService/StartWorkflowRun
```

生产部署通常会通过 UI server/reverse proxy 访问 API，并附带该部署要求的认证信息，不建议把 daemon 端口直接暴露到公网。
