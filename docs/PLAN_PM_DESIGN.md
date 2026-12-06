# 计划任务与 Plan PM 设计

> 状态：设计草案，尚未实现。2026-12-01 用户已确认：新增独立 Plan PM；所有派发由 PM 被回调后从任务列表挑选；合入冲突等决策由用户处理；任务文件为 `.mesh/plans/*.plan.yaml`；计划可指定交付分支，本地合入沿用现有自动流程。
>
> 本设计**不修改**单任务生命周期（dedicated reviewer → developer → merge，见 AGENTS.md 第 22/24 条）。计划层只在其上做编排，读取任务终态并通过既有入口派发、重试。与 [Workspace PM 设计](WORKSPACE_PROJECT_MANAGER_DESIGN.md)（只读顾问）相互独立。

---

## 1. 目标与非目标

**目标**

1. 用户在 workspace 中编写 YAML 计划文件，描述若干任务及其依赖（DAG），导入后指定一个 Agent 作为该计划的 PM。
2. 计划启动、任务完成、任务失败等事件发生时，宿主唤醒 PM；PM 从任务列表中挑选依赖已满足的任务派发，补满系统配置的并发水位。
3. 任务失败时 PM 在预算内拉起（原地重试、换执行者、改写重做），或上报用户。
4. 用户可在对话面板与 PM 交互，查询状态、下达调整指令；面板同时展示不依赖 PM 的确定性状态看板。

**非目标（首版）**

- PM 不审阅任务（审阅仍由每个任务的专用 Reviewer 负责），不回答 `wait_decision`，不推送远端、不建 MR。
- 不做跨 workspace、跨仓库计划；一个计划只交付到一个本地分支。
- 不做定时（cron）触发；"计划任务"指编排计划，不是定时器。
- 不回写 workspace 内的计划文件。

## 2. 术语

| 术语 | 含义 |
|---|---|
| Plan / 计划 | 一次导入的计划实例，`planId` 唯一，状态存在 `~/.agent-mesh-bridge/plans/<planId>/` |
| Node / 节点 | 计划中的一个任务定义；被派发后绑定一个 `threadId` |
| Plan PM | 该计划的 PM Agent 及其**计划专属原生会话** |
| PM turn | 一次 PM 进程运行（事件 turn 或对话 turn） |
| PlanScheduler | 扩展宿主内的确定性调度器，计划状态唯一写入方 |
| 有效水位 | 本计划同时允许处于非终态的节点任务数 |

---

## 3. 总体架构

计划编排是建立在现有任务管理之上的独立业务层。计划面板和 MCP 的 `plan_*` 工具共用计划查询及意图接口。常驻宿主通过现有 MCP 任务工具背后的应用用例执行计划动作。完整层间接口见 [架构设计 §2.9](../DESIGN.md#29-目标分层与接口草案)。

```mermaid
flowchart TB
  subgraph WS["Workspace（只读输入）"]
    F[".mesh/plans/*.plan.yaml"]
  end
  subgraph Host["VS Code 扩展宿主"]
    IMP["PlanImporter<br/>受限 YAML 解析 + 校验 + 快照"]
    SCH["PlanScheduler<br/>唯一写入方：节点派生、事件、意图执行、对账"]
    PMS["PlanPmService<br/>PM turn 单飞队列、会话、turn token"]
    UI["Plan 面板 / 任务树分组"]
  end
  subgraph Store["~/.agent-mesh-bridge"]
    PST[("计划记录、意图与事件")]
    TST[("任务账本（既有）")]
  end
  PM["Plan PM CLI"]
  MCP["MCP server<br/>普通任务工具与 Plan PM 工具"]
  PLAN["计划查询与意图接口"]
  TASK["共用任务应用用例<br/>查询、派发、重试、改派"]
  F --> IMP --> SCH
  SCH <--> PST
  SCH -- 唤醒请求 --> PMS -- 拉起/续聊 --> PM
  PM -->|"plan_*"| MCP
  MCP -->|"计划工具"| PLAN
  UI --> PLAN
  PLAN -->|"读取计划、提交意图"| PST
  SCH -->|"执行意图、查询任务"| TASK
  TASK <--> TST
  TST -.->|"变化提示对账"| SCH
  MCP -->|"普通任务工具"| TASK
  UI -- 用户消息 --> PMS
```

**职责划分（核心原则）**

- **PlanScheduler 决定"能不能"**：依赖、槽位、重试预算、幂等、状态派生、对账。确定性、可重放、宿主重启后可恢复。
- **PM 决定"该不该、怎么做"**：派哪些就绪节点、给下游补充什么上下文、失败后如何处理、是否调整计划。
- **PM 只提交意图，不直接执行副作用。** MCP 侧的 `plan_*` 工具在计划短写锁内校验并落盘意图；由宿主 PlanScheduler 执行真正的派发/重试。理由见难点 D2、D3。

---

## 4. 计划文件格式

### 4.1 位置与示例

用户文件：`<workspaceRoot>/.mesh/plans/<name>.plan.yaml`。

```yaml
schema: mesh-plan/v1
id: login-refactor
title: 登录模块重构
pm:
  agent: codex                  # PM Agent；模型取 initiatorModels.codex
targetBranch: main              # 可选；缺省为导入时源 checkout 当前分支
defaults:
  agent: codex                  # 节点执行者默认值；模型取 models.codex
  reviewer: claude_code         # 节点专用 Reviewer 默认值；缺省等于 pm.agent
  templateId: programming
policy:
  maxActiveTasks: 3             # 可选；不得超过系统配置上限
  maxRetriesPerNode: 2          # 可选；不得超过系统配置上限
context: |
  全局背景（可选），会附加到每个节点 brief 之前。
tasks:
  - id: api-schema
    title: 定义登录 API schema
    prompt: |
      ……完整任务说明……
    acceptance:
      - schema 通过 lint
  - id: backend
    title: 后端实现
    dependsOn: [api-schema]
    agent: deepseek_harness
    prompt: |
      ……
  - id: frontend
    title: 前端接入
    dependsOn: [api-schema]
    exclusiveGroup: ui          # 同组节点不并行，降低合入冲突
    prompt: |
      ……
  - id: e2e
    title: 端到端测试
    dependsOn: [backend, frontend]
    prompt: |
      ……
```

### 4.2 字段约束

| 字段 | 必填 | 约束 |
|---|---|---|
| `schema` | 是 | 固定 `mesh-plan/v1`；未知版本拒绝 |
| `id` | 是 | `^[a-z0-9][a-z0-9-]{0,63}$` |
| `pm.agent` | 是 | `codex` 或 `antigravity`，且已安装、可作为 initiator |
| `targetBranch` | 否 | 本地已存在分支；导入时解析为固定的 `deliveryTarget` |
| `tasks[].id` | 是 | 计划内唯一，同 `id` 规则 |
| `tasks[].title` / `prompt` | 是 | 非空；`prompt` ≤ 32KB |
| `tasks[].dependsOn` | 否 | 指向存在节点；整体无环 |
| `tasks[].agent` / `reviewer` | 否 | 合法 AgentId；禁止 `default`（见难点 D9） |
| `tasks[].templateId` | 否 | 必须能被 `resolveTaskTemplate()` 解析 |
| `tasks[].exclusiveGroup` | 否 | 字符串；同组同时最多一个活跃节点 |
| `tasks[].acceptance` | 否 | 字符串数组，拼入 brief 的"验收条件"段 |
| `model` / `reviewerModel` | **禁止** | 计划文件不是"用户点名模型"，出现即拒绝（铁律 18） |
| 其他未知字段 | 拒绝 | fail-closed，防止拼写错误被静默忽略 |

存量计划可继续读取和执行用户发起的节点控制。配置为其他 Agent 的历史 PM 会阻止新 PM 轮次和 PM MCP 操作，既有轮次仍按退出证据回收。扩展 PM Agent 支持前，需独立验证该 CLI 的原生受限启动、续聊和 MCP 行为。

### 4.3 导入流程

1. 读取文件，按受限 YAML 子集解析（难点 D1）。
2. 结构校验 → 引用校验（agent、template、branch）→ DAG 校验（Kahn 拓扑排序，报告环路径）。
3. 容量预检：节点数 ≤ 账本当前可接受余量；不满足给出提示但允许导入（运行时再逐个检查）。
4. Git 预检：workspace 是 Git 仓库、HEAD 有效、目标分支存在；计划文件在目标 checkout 中的状态（难点 D11）。
5. 展示确认框：PM Agent 与模型、交付分支、节点数与依赖图、每个节点的执行者/Reviewer 及其配置默认模型。用户点击确认后写入 PlanStore，状态 `draft`；用户点击"启动"后进入 `running`。
6. 快照记录源文件路径、`sha256`、导入时间。之后修改源文件不影响运行中计划；面板检测到 hash 变化时提示"源文件已修改，可重新导入为新计划或作为修订合并"（修订见 §9.4）。

---

## 5. 数据模型

存储目录 `~/.agent-mesh-bridge/plans/<planId>/`：

| 文件 | 写入方 | 说明 |
|---|---|---|
| `plan.json` | PlanScheduler（短写锁 + revision CAS） | 计划主记录 |
| `events.jsonl` | PlanScheduler | 追加式事件日志（审计 + PM 输入来源） |
| `intents/<intentId>.json` | MCP（Plan PM 模式）/ 面板 | PM 或用户提交的待执行意图 |
| `chat.jsonl` | PlanPmService | 用户消息、PM 最终答复、时间戳 |
| `pm/turn_<n>.log` | PlanPmService | PM turn 的 stdio 日志（有字节上限） |
| `pm/turn-token.json` | PlanPmService | 当前 turn 的一次性凭证 |

```ts
interface PlanRecord {
  schema: 'mesh-plan/v1';
  planId: string;                     // plan_<yyyymmdd>_<hhmmss>_<rand>
  revision: number;                   // 每次写入 +1，CAS 用
  title: string;
  workspaceId: string;
  deliveryTarget: string;             // 导入时固定，所有节点 targetBranch
  source: { path: string; sha256: string; importedAt: string };
  context?: string;
  status: 'draft' | 'running' | 'paused' | 'needs_attention' | 'completed' | 'failed' | 'cancelled';
  statusReason?: string;
  policy: { maxActiveTasks: number; maxRetriesPerNode: number; countWaitingAsActive: boolean };
  pm: {
    agent: AgentId;
    model?: string;                   // 导入时由 initiatorModels.* 解析并固定
    sessionId?: string;
    sessionCaptured: boolean;
    consecutiveFailures: number;
    lastTurn?: { n: number; kind: 'event' | 'chat'; result: 'ok' | 'no_action' | 'failed'; at: string; error?: string };
  };
  nodes: PlanNode[];
  eventCursor: number;                // 已被 PM 成功 ack 的最大事件序号
  nextEventSeq: number;
  createdAt: string; updatedAt: string;
}

interface PlanNode {
  id: string; title: string; prompt: string; acceptance?: string[];
  dependsOn: string[]; exclusiveGroup?: string;
  agent: AgentId; reviewer: AgentId; templateId?: string;
  origin: 'file' | 'pm_amend' | 'user';
  state: PlanNodeState;               // 见 §6
  threadId?: string;                  // 当前绑定任务
  pendingIntentId?: string;           // 已接受、尚未完成的意图
  attempts: PlanNodeAttempt[];
  retriesUsed: number;
  skippedReason?: string;
}

interface PlanNodeAttempt {
  attemptNo: number;
  action: 'dispatch' | 'retry' | 'retry_merge' | 'retarget' | 'replace';
  threadId?: string;
  briefAddendum?: string;
  by: 'pm' | 'user';
  intentId: string;
  at: string;
  result?: 'accepted' | 'rejected' | 'executed' | 'execution_failed';
  error?: string;
}
```

**任务侧新增字段**（唯一需要改动账本结构的地方）：

```ts
// DelegationThread
planRef?: { planId: string; nodeId: string; attemptNo: number; intentId: string };
// DispatchTaskParams
planRef?: DelegationThread['planRef'];   // 仅宿主内部调用可传；MCP dispatch_task 忽略该字段
```

`planRef` 随首次 `upsertTask` 一起落盘，是派发幂等与对账的依据（难点 D3）。`TaskStore.upsertTask()` 合并时必须保留该字段。

---

## 6. 节点状态机

节点状态一部分由计划自身决定，一部分由绑定任务**派生**，不复制任务生命周期。

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> ready: 所有依赖 completed 或 skipped
  ready --> dispatching: 接受 plan_dispatch 意图
  dispatching --> active: 任务行已创建（planRef 已落账）
  dispatching --> ready: 派发执行失败（不计重试）
  active --> completed: 任务 completed（已合入 deliveryTarget）
  active --> failed: 任务 failed 且已稳定
  failed --> dispatching: plan_retry / retarget / replace（消耗重试）
  failed --> skipped: plan_skip
  pending --> blocked: 某依赖 failed 且未处理 / 依赖被 cancelled
  blocked --> pending: 依赖恢复（重试成功或被 skip）
  active --> detached: 任务被用户删除
  detached --> dispatching: plan_replace
  detached --> skipped: plan_skip
  completed --> [*]
  skipped --> [*]
```

- `active` 期间 UI 显示绑定任务的真实状态（queued / running / reviewing / merging / wait_decision / paused）。
- **"依赖满足"定义为上游 `completed`**，即已 CAS 合入 `deliveryTarget`。任务 worktree 从派发时目标分支的提交开始（铁律 8），只有这样下游才能看到上游代码。
- `skipped` 视为满足依赖，但下游 PM 输入中标明"依赖 X 被跳过，原因 …"。
- 计划状态派生：所有节点 `completed|skipped` → `completed`；存在节点 `failed` 且预算耗尽、PM 已 escalate → `needs_attention`；用户取消 → `cancelled`。

---

## 7. 调度与派发

### 7.1 有效水位与槽位

```
有效水位 W = min(plan.policy.maxActiveTasks, plan.maxActiveTasksCap 配置)
           若 concurrency.enabled，额外受全局 maxConcurrentTasks 影响（见难点 D7）
活跃数 A  = state ∈ {dispatching, active} 的节点数
          （countWaitingAsActive=false 时，绑定任务处于 wait_decision / paused 的不计）
空槽 S    = max(0, W − A)
可派发    = state=ready 且 exclusiveGroup 无活跃同组节点 的节点
```

### 7.2 唤醒 PM 的事件

| 事件 | 产生条件 | 是否唤醒 PM |
|---|---|---|
| `plan_started` | 用户启动/恢复计划 | 是 |
| `node_completed` | 绑定任务进入 `completed` | 是 |
| `node_failed` | 绑定任务进入**稳定** `failed`（难点 D5） | 是 |
| `node_waiting_decision` | 绑定任务进入 `wait_decision` | 合并进下一次 turn，不单独唤醒 |
| `node_detached` | 绑定任务被删除 | 是 |
| `intent_failed` | 宿主执行意图失败（如 worktree 创建失败、账本满） | 是 |
| `plan_amended` | 用户修订计划 | 是 |
| `plan_completed` | 全部节点完成 | 通知用户；不唤醒 PM（首版） |

只有满足"事件需要决策"或"`S > 0` 且存在可派发节点"时才真正拉起 PM，否则只记录事件，避免无意义的 turn。

### 7.3 一次事件 turn 的完整流程

```mermaid
sequenceDiagram
  participant T as TaskStore
  participant S as PlanScheduler
  participant Q as PlanPmService
  participant P as PM CLI + MCP
  T->>S: thread X → completed（changed / 文件监听）
  S->>S: 派生 node=completed，解锁下游，追加 event#42
  S->>Q: requestTurn(planId)
  Q->>Q: 单飞：若有 turn 在跑则标记 dirty 后返回
  Q->>Q: 生成 turnToken，固定事件区间 (cursor, 42]
  Q->>P: 续聊 PM 会话（prompt=快照+事件+turnToken）
  P->>P: plan_get_status（可选）
  P->>S: plan_dispatch(nodes=[backend, frontend], addendum)  [写意图]
  S-->>P: ACCEPTED intentId（同步校验结果）
  P->>S: plan_ack(turnToken)
  P-->>Q: 进程退出（exit 0 + 实际输出）
  Q->>S: turn 成功 → eventCursor=42
  S->>S: 执行意图：AsyncDispatcher.dispatchTask(planRef…) ×2
  S->>S: node → active，绑定 threadId
  Q->>Q: 若 dirty 则立即排下一次 turn
```

### 7.4 节点 brief 的组装

宿主（而非 PM）按固定结构拼接派发 prompt，PM 只能追加：

```
[计划] <plan.title>（planId，节点 <id>，第 <attemptNo> 次尝试）
[计划背景] <plan.context>
[任务说明] <node.prompt>                 ← 原文，不可被 PM 修改
[验收条件] <node.acceptance>
[上游结果] 依赖节点的 finalSummary 摘要（宿主自动附带，有长度上限）
[PM 补充] <briefAddendum>                ← PM 本次追加，≤ 8KB，落入 attempts 审计
[重试上下文] 上一次失败的 stage/code/reason（仅 retarget/replace）
```

模板（`templateId`）仍按既有 `appendTemplateInstructions()` 规则作用于 worker/reviewer。

---

## 8. 失败处理

### 8.1 三层重试

| 层级 | 负责方 | 触发 | 动作 |
|---|---|---|---|
| L0 | ExecutionController（既有） | 明确 transient 错误 | 预算内自动重试 2 次；配额进 `queued(quota)`，不消耗重试 |
| L1 | Plan PM | 节点 `node_failed` | 见 8.2 |
| L2 | 用户 | PM escalate、预算耗尽、PM 不可用 | 面板或对话处理 |

### 8.2 PM 可用的失败动作与底层映射

| PM 动作 | 适用 | 底层执行 | 是否消耗 `retriesUsed` |
|---|---|---|---|
| `plan_retry` | `failure.stage` = execution / review / bootstrap | 既有 `retry_task` 控制面：原地重跑、同轮号、同会话 | 是 |
| `plan_retry` | `failure.stage` = merge 且失败原因可重试（验证偶发失败） | 既有 `retry_merge` | 是 |
| `plan_retarget` | 执行者能力不足或 Agent 不可用 | 既有 `retarget_task`（换 Agent 重置会话、新 Agent 配置默认模型）后 `retry_task` | 是 |
| `plan_replace` | 任务方向错误、合入冲突需基于新基线重做、任务被删除 | 新建任务（新 threadId、新 worktree，基于最新目标分支），旧任务保留不动 | 是 |
| `plan_skip` | 节点不再需要 | 节点 `skipped`，下游依赖视为满足 | 否 |
| `plan_escalate` | 需要用户判断 | 计划 `needs_attention`，通知用户 | 否 |

规则：

- `retriesUsed ≥ maxRetriesPerNode` 时，宿主拒绝 retry/retarget/replace，PM 只能 skip 或 escalate。
- **不视为失败、不触发 PM 拉起**：用户 pause / stop、`wait_decision`（合入冲突等，**由用户决策**，PM 无 `submit_*_decision` 权限）。PM 输入里会列出这些节点，但只能 `plan_ack`。
- `plan_replace` 不删除旧任务：旧任务可能含未合入成果，受账本"未合入成果保留"约束（铁律 6）；由用户决定删除。
- 改派、换模型完全沿用铁律 18：PM 不得指定非默认模型；`retarget` 只用新 Agent 的配置默认模型。

### 8.3 失败信息输入（有界）

PM 收到：`finalSummary`（verdict、改动文件、error、轮数）、`failure{stage, code, reason, round}`、末轮 `assessment.errorCode/warnings`、`interruption`、最近一次 `reviewFailure.reason`。**不**提供原始 stdio 日志与完整轮次输出；PM 需要细节时可调用只读 `get_task_summary`。

---

## 9. PM 唤醒、会话与权限

### 9.1 PM turn 输入契约

```
[Agent Mesh Bridge Plan PM] 你是计划 <title>（planId）的 PM。
turnToken: <token>   ← 所有 plan_* 调用必须携带
触发事件: event#38..#42（列表）
计划快照: 节点表（id、状态、依赖、执行者、threadId、retriesUsed/上限、exclusiveGroup）
空槽: S=2；可派发节点: [backend, frontend]
需要用户决策中的节点: [...]（只读，不要处理）
你可以调用: plan_get_status, get_task_summary, plan_dispatch, plan_retry, plan_retarget,
          plan_replace, plan_skip, plan_amend, plan_escalate, plan_ack
规则: 不得调用 dispatch_task；派发后调用 plan_ack 并立即结束 turn；不要轮询任务进度。
```

快照总长度上限 24KB；节点超过 60 个时只列出非终态节点与最近 20 个终态节点，并给出统计。

### 9.2 输出契约与成功判定

- 进程层：沿用铁律 15 双条件（exit 0 + 实际最终输出）。
- 业务层：事件 turn 必须以 `plan_ack(turnToken)` 收尾（之前可有任意数量的动作意图）。未 ack → 本次 turn 记 `no_action`，`eventCursor` 不前进，`consecutiveFailures+1`，按退避重新唤醒（30s / 2min / 10min）。
- `consecutiveFailures ≥ pmFailureThreshold` → 计划 `needs_attention`，停止自动唤醒，通知用户。已派发任务继续运行。
- 已接受的意图**不依赖 turn 成功**：即使 PM 随后崩溃，已落盘意图照常执行（意图本身幂等）。

### 9.3 会话

- 每个计划一个 PM 原生会话；首个 turn 新建，捕获方式沿用各 Agent 适配（Claude 预分配 `--session-id`、DSH 首事件回填等，见 AGENTS.md DSH 要点）。
- 模型在导入时由 `initiatorModels.<pm.agent>` 解析并固定在 `plan.pm.model`，不随全局配置漂移。
- 会话长度增长：优先使用原生会话压缩 v2（若该 Agent 已认证）；否则在 turn 数超过阈值时提示用户"重置 PM 会话"，新会话首个 turn 注入完整快照与最近 50 条事件。PM 的跨 turn 记忆不是正确性依赖（每次 turn 都带完整快照）。
- PM 会话不属于任何任务：不取得 task role lock，不写 `SessionOwnershipStore` 的 developer/reviewer 角色，计划删除时清理（复用 `native-session-cleanup`）。

### 9.4 MCP 工具（Plan PM 模式）

| 工具 | 入参 | 语义 |
|---|---|---|
| `plan_get_status` | `planId, turnToken` | 返回与 turn prompt 同构的最新快照 |
| `plan_dispatch` | `planId, turnToken, nodeIds[], briefAddendum?` | 校验 ready、空槽、exclusiveGroup、容量；写 dispatch 意图；超出空槽的节点返回 `NO_SLOT` |
| `plan_retry` | `planId, turnToken, nodeId, note?` | 校验 failed + 预算；按 stage 映射 retry_task / retry_merge |
| `plan_retarget` | `planId, turnToken, nodeId, targetAgent, reason` | 换执行者后重试；禁止 `model` 参数 |
| `plan_replace` | `planId, turnToken, nodeId, briefAddendum, reason` | 新建任务替代 |
| `plan_skip` | `planId, turnToken, nodeId, reason` | 跳过 |
| `plan_amend` | `planId, turnToken, ops[]` | 增加节点、给 pending 节点增删依赖、拆分 pending 节点；DAG 重新校验；不得修改 active/completed 节点 |
| `plan_escalate` | `planId, turnToken, message` | 上报用户 |
| `plan_ack` | `planId, turnToken, summary` | 结束本 turn |
| `get_task_summary` | `threadId` | 既有工具；限制为本计划节点任务 |

**隐藏且拒绝**：`dispatch_task`、`invoke_agent`、`request_rework`、`approve_task`、`delete_task`、`pause_task`、`resume_task`、`retry_task`、`retarget_task`、`retry_merge`、`record_merge_request`、`submit_merge_decision`、`submit_task_decision`。PM 只能通过 `plan_*` 间接、受控地触达任务。

### 9.5 用户对话 turn

- 用户在面板输入 → PlanPmService 排入同一单飞队列（对话优先于事件，但不抢占运行中的 turn）。
- prompt 附带最新快照与用户消息；对话 turn 同样拿到 turnToken，PM 可执行用户要求的调整（意图 `by: 'user-via-pm'`），但：
  - 对话 turn 不要求 `plan_ack`，成功即"exit 0 + 实际输出"，输出作为回答展示；
  - 对话 turn 中提交的意图在面板显示为"PM 根据你的指令提交"，用户可撤销尚未执行的意图（难点 D3 的意图队列天然支持）。
- 对话 turn 结束后若有积压事件，立即排一次事件 turn。

### 9.6 面板直接操作（不经 PM）

启动 / 暂停 / 取消计划、手动 skip 节点、重置 PM 会话、重新唤醒 PM、撤销未执行意图、打开任务详情。这些操作直接写意图（`by: 'user'`），保证 PM 离线时用户仍可控制计划。

---

## 10. 对话面板

- **确定性看板**（顶部）：DAG 图 + 节点表（状态、执行者 → Reviewer、threadId 链接、尝试次数、活跃时间、token 汇总）、空槽、PM 状态（空闲 / 运行中 turn n / 失败原因）、待执行意图。数据直接来自 PlanStore + TaskStore，不经过 PM。
- **对话区**：消息流、PM 正在运行时显示排队；每条 PM 回答旁列出本 turn 提交的意图。
- **事件流**：`events.jsonl` 的可读视图，可筛选。
- **任务树**：新增"计划"分组，节点任务挂在计划下；节点任务详情页显示所属计划与节点。
- 渲染与消息通信复用 `TaskDetailPanel` 的安全模式（CSP、消息白名单、转义）。

### 10.1 工作区甘特图（待实现）

导入时固定工作区、仓库身份和完整本地交付 ref。派发、替换与看板查询沿用该绑定。工作区不可用或目标 ref 无法核验时，保留计划和历史，暂停新派发。

甘特图与 DAG 共用工作区和交付 ref 筛选条件。每行显示一个计划节点，可切换日或周视图。已派发任务按账本中的创建和终态时间绘制，正在运行的任务延伸到当前时间。尚未派发的节点显示 `未开始`，不推算日程。

点击任务条打开任务详情。任务已淘汰时，展示计划保留的完成回执与时间快照。节点被替换时可以展开各次任务，原地重试仍归入同一 `threadId`。

---

## 11. 配置项

| 设置 | 默认 | 说明 |
|---|---|---|
| `agentMeshBridge.plan.enabled` | `false` | 功能开关 |
| `agentMeshBridge.plan.defaultMaxActiveTasks` | `2` | 计划文件未指定时的水位 |
| `agentMeshBridge.plan.maxActiveTasksCap` | `6` | 计划文件可声明的水位上限 |
| `agentMeshBridge.plan.maxRetriesPerNode` | `2` | 计划文件可声明的重试上限 |
| `agentMeshBridge.plan.countWaitingAsActive` | `true` | wait_decision / paused 是否占槽 |
| `agentMeshBridge.plan.pmTurnTimeoutMinutes` | `20` | PM 单次 turn 活跃时间上限（扣除主机挂起） |
| `agentMeshBridge.plan.pmFailureThreshold` | `3` | 连续失败后进入 needs_attention |
| `agentMeshBridge.plan.maxConcurrentPmTurns` | `2` | 全局同时运行的 PM turn 数 |
| `agentMeshBridge.plan.autoDispatchOnPmFailure` | `false` | 应急：PM 不可用时宿主按原 brief 补位 |

配置随 `bridge-policy.json` 镜像给 MCP 进程，以便 MCP 侧做同步校验。

---

## 12. 难点与细节

### D1. YAML 解析：项目没有运行时依赖

`package.json` 只有 devDependencies，打包使用 `vsce package --no-dependencies`，编译产物为 tsc 直出、无 bundler。引入 `yaml` 包意味着改打包链路。

**方案**：自研**受限 YAML 子集**解析器 `src/bridge/plan-yaml.ts`，只支持：块映射、块序列、`|` / `>` 块标量、单行流式序列 `[a, b]`、单/双引号字符串、整数、布尔、`#` 注释。**显式拒绝**：锚点/别名（`&` `*`，防止 billion-laughs）、标签（`!!`）、多文档（`---` 之后第二个文档）、流式映射 `{}`、合并键 `<<`、Tab 缩进。错误报告带行列号。文件大小上限 256KB、节点上限 200。

**测试重点**：块标量缩进与尾随换行、中文与 CRLF、注释在字符串内、空值、重复键（拒绝）。

### D2. 计划意图与常驻执行

v2 下 `AsyncDispatcher.dispatchTask()` 在 MCP 进程中是 submit-only，且要求驻留宿主（`RESIDENT_EXECUTION_REQUIRED`）。派发还涉及 worktree 创建、模型确认弹窗、bootstrap token，这些都更适合在宿主做。

MCP 侧 `plan_*` 读取计划，在计划短写锁内校验并写入意图，返回 ACCEPTED/REJECTED。宿主 PlanScheduler 监听 `intents/` 目录，通过任务应用用例执行已接受的意图。PlanScheduler 是 `plan.json` 的唯一写入方。普通 MCP 任务工具沿用现有提交路径和权限校验。

**同步校验的竞态**：MCP 校验时看到 `S=2`，执行时可能已变化。执行端以 `plan.revision` 重新校验，失败则意图标记 `rejected_at_execution` 并产生 `intent_failed` 事件。为避免同一 turn 内多次 `plan_dispatch` 超额，MCP 校验时把"已接受未执行的意图"计入活跃数。

### D3. 派发幂等与崩溃对账

`dispatchTask()` 依次创建 worktree、写账本并写入 bootstrap token。宿主可能在任意步骤崩溃。当前实现中，任务账本写入失败可能保留 worktree、分支和产物目录。见 [派发实现](../src/bridge/async-dispatcher.ts#L237) 和 [持久化失败回归](../src/test/worktree-dispatch.test.ts#L82)。

1. 意图带 `intentId`。宿主在计划短写锁内记录 `pendingIntentId` 与 `attemptNo`，状态设为 `dispatching`，释放计划锁后调用任务应用用例。
2. 任务派发以 `planId:nodeId:attemptNo` 识别同一次创建尝试。任务应用层在创建 worktree 前持久关联该尝试与预分配的 `threadId`，供重复提交和崩溃后检查任务及其产物。任务首次落账时一同写入 `planRef{planId,nodeId,attemptNo,intentId}`。
3. 宿主启动或周期对账时，计划层通过任务查询接口读取尝试结果。
   - 找到唯一且匹配的任务 → 绑定该 `threadId`，按真实任务状态推进。账本已创建后的 bootstrap 失败按同一任务的失败流程处理。
   - 任务应用层确认该尝试未创建任务且副作用已清理或从未开始 → 将意图记为 `execution_failed`，节点回到 `ready`，产生 `intent_failed`。
   - 尝试仍在执行 → 保持 `dispatching`，后续继续对账。
   - 出现多条匹配记录、残留资源或其他无法确认的证据 → 保留尝试及证据并标记计划 `needs_attention`。尝试恢复期间暂停该节点的再次派发。
4. 超时触发重新对账。派发重放、资源清理和可重试结论均使用任务应用层的持久结果，沿用任务与 Git 的恢复准入。

### D4. 事件来源与可靠投递

TaskStore 的 `changed` 事件在宿主内可用，但任务状态也会被其他进程（MCP、合入 helper）修改；宿主可能在事件发生时不在线。

**方案**：不依赖内存事件做正确性，只把它当"尽快触发对账"的提示。PlanScheduler 的核心是幂等的 `reconcile(planId)`：遍历节点 → 读取绑定任务当前状态 → 计算派生状态 → 对比上次记录（节点上存 `observed{status, failureRevision, updatedAt}`）→ 差异生成事件。触发来源：`changed` 事件（防抖 1s）、`intents/` 变化、宿主启动、60s 周期兜底。事件序号单调，PM 处理进度用 `eventCursor`，未 ack 的事件下次 turn 继续带上，保证**至少一次**投递；PM 动作幂等保证不会重复派发。

### D5. "稳定失败"的判定

任务 `failed` 之后可能仍被系统自动处理：L0 自动重试中、Reviewer 唤醒重试中、`queued(quota)`。过早唤醒 PM 会导致 PM 与系统同时重试同一任务。

**方案**：节点仅在以下条件同时满足时产生 `node_failed`：`status === 'failed'`；`execution.run` 不存在或已确认退出；无待执行的自动重试（`autoRetriesUsed` 已达上限或失败分类为不可重试）；该 `failureRevision` 未被处理过。以 `(threadId, failureRevision)` 去重。`failure.stage === 'merge'` 且任务已进入 `wait_decision` 的情况不是失败，按 `node_waiting_decision` 处理。

### D6. 单飞 PM turn 与事件合并

同一原生会话不能并发续聊；任务完成往往成串到达。

**方案**：PlanPmService 对每个计划维护 `{running, dirty, queue}`。运行中收到触发只置 `dirty=true`；turn 结束（无论成败）后若 `dirty` 则立即开下一次，事件区间重新从 `eventCursor` 取。PM turn 的运行记录（pid + birthId、turnToken、开始时间）持久化在 `plan.json`，宿主重启后据此判断旧 turn 是否仍活着：活着则等待退出并作废其 token；已退出则直接开新 turn。

### D7. 并发水位与全局并发限额的关系

既有 `concurrency.*` 是**启动准入**限额（只限制同时运行的进程，best-effort，`enabled` 默认关闭）；计划水位是**在途任务数**（包括 queued、reviewing、merging）。

**方案**：两者独立叠加。计划水位控制"派多少"，全局限额控制"同时跑多少"。全局限额开启时，计划派发的任务可能停在 `queued`，这是正常的；面板显示"已派发、等待全局并发槽"。不把计划水位折算成全局槽，避免两个机制互相猜测。多个计划并存时各自独立计算水位，用户应通过全局限额控制总体资源。PM turn 本身也是 Agent 进程，由 `maxConcurrentPmTurns` 独立限制，不计入任务并发。

### D8. PM 身份识别：MCP 环境变量不可靠

AGENTS.md 铁律 22 记录了两次事故：Codex 只把 `config.toml` 的 env 表传给 MCP 子进程，DSH 会清洗继承变量，MCP server 也可能看不到真实父进程。仅靠 `MESH_PLAN_PM=1` 判断 PM 模式会失效。

**方案**：以 **prompt 中的 turnToken** 为主凭证：每个 `plan_*` 调用必须携带 `planId + turnToken`，MCP 读取 `pm/turn-token.json` 校验（常量时间比较、未过期、未作废）。turnToken 每 turn 轮换，turn 结束或超时立即作废，因此超时后才苏醒的旧 PM 进程无法再提交意图。环境变量 `MESH_PLAN_PM` / `MESH_PLAN_ID` 只作为辅助：用于在 `tools/list` 中暴露 `plan_*` 并隐藏转发工具；环境缺失时 `plan_*` 仍可在 token 校验通过后调用，而 `dispatch_task` 等工具在调用时也会检测"携带 turnToken 的进程"并拒绝。PM 日志写盘时对 token 做脱敏（参考 bootstrap 的 `[redacted]` 处理）。

### D9. Reviewer Agent、自审阅约束与 `default` 选路

`dispatchTask()` 以 `initiatorAgent` 作为该任务专用 Reviewer 的 Agent，并要求同 Agent 时 reviewer 模型与执行模型不同；`targetAgent=default` 会走"当前前台 Agent"选路。

**方案**：

- 计划派发时 `initiatorAgent = node.reviewer`（默认等于 `pm.agent`），由宿主显式传入，不依赖 `MESH_CALLER_AGENT`。
- 导入时对每个节点预先执行同 Agent 校验（`node.agent === node.reviewer` 时，两侧配置默认模型必须存在且不同），失败直接在导入确认框中报错，而不是运行时派发失败。
- 禁止 `default`：计划是长时间无人值守的，前台 Agent 会变化，选路不可重放。

### D10. 模型确认弹窗与无人值守

非默认模型需要用户点击确认，超时即派发失败。计划在无人值守时运行，弹窗会卡住或失败。

**方案**：计划文件与 PM 都不能指定模型（导入即拒绝、工具不提供参数），所以计划派发永远走配置默认，不会触发弹窗。用户若想让某节点使用非默认模型，只能在面板对该节点执行"换模型"操作（用户点击即同意，参照 `retargetTask` 命令的处理），记录在节点 attempts 中。PM 的模型同理固定为 `initiatorModels.*`。

### D11. 计划文件与目标 checkout 的"干净"判定

合入检查使用 `git status --porcelain --untracked-files=all`。若计划文件是目标分支 checkout 中**未跟踪**的文件，会让 checkout 被视为不干净，影响合入后的 checkout 同步（铁律 8：dirty 时保留用户文件并阻止交付同步）。

**方案**：

- 导入预检 `.mesh/plans/<file>` 的 Git 状态：已提交 → 正常；被忽略 → 正常；未跟踪 / 已修改 → 确认框给出警告与两个选项："提交计划文件后再启动"或"写入 `.git/info/exclude`（仅本地，不改仓库文件）"。
- 计划运行期间的任何状态**绝不**写回 workspace，全部位于 `~/.agent-mesh-bridge/plans/`。
- 任务 worktree 从目标分支提交创建，若计划文件已提交，worktree 中也会出现该文件；brief 中注明"计划文件仅供参考，不要修改 `.mesh/plans/`"，Reviewer 模板同样检查。

### D12. 并行兄弟任务的合入冲突

DAG 允许并行，但并行节点改同一区域时，后合入者会进入 `wait_decision`，需要用户处理，并持续占槽。

**方案**：

- `exclusiveGroup` 让计划作者声明互斥节点，调度时串行化。
- 合入冲突进入 `wait_decision` 后由用户决策（已确认）。用户选择放弃时，任务失败 → `node_failed` → PM 可 `plan_replace`，新任务基于最新目标分支重做，避免在旧基线上反复冲突。
- PM 输入中提供"同时活跃节点"列表，提示 PM 在派发时避免把可能冲突的节点同时放出（软约束）。

### D13. 与锁简化 v2 的过渡

`LOCK_AND_QUEUE_SIMPLIFICATION_DESIGN.md` 正在把角色锁/会话租约替换为唯一 v2 run，且尚未切换完成。

计划层通过任务应用接口查询任务和使用派发、重试、改派用例。任务应用层根据当前运行准入和账本版本判断任务操作是否合法，向计划层返回任务状态与命令结果。计划拥有自己的短写锁 `plans/<planId>/plan.lock`，复用任务短写锁的 OS 实现。PM 运行身份保存在计划自己的记录中，进程管理复用平台适配能力。任务角色、会话归属、执行登记和 Git 锁域由 Bridge 核心负责。

### D14. AutonomousRunner 与"非任务"进程

`AutonomousRunner.execute()` 围绕任务设计（`taskThreadId`、`executionIdentity`、原生会话租约、Token 落轮）。PM turn 不是任务。

**方案**：在 runner 增加一个窄入口 `executeAuxiliary({ ownerKind: 'plan_pm', ownerId: planId, ... })`：复用命令构建、免交互参数、stdin 关闭、流质量评估、主机挂起扣除、输出提取与会话 id 捕获；跳过任务登记、任务 role/租约与轮次 token 落账。PM 的 token 用量记入 `plan.json` 的 `pm.tokenUsage`（按 turn 累加，归一化口径同铁律 21），不进入任务账本汇总。

**权限**：PM 只需要 MCP 工具与只读查看。按 Workspace PM 设计的原则，尽量关闭 CLI 原生写文件与 shell 工具；若某 Agent CLI 无法可靠关闭（需逐一核实 Claude `--allowedTools`、Codex sandbox read-only、agy、DSH profile 能力），该 Agent 的 PM 以只读/受限模式运行，并且 cwd 设为计划目录而非 workspace，降低误改风险。此项需要在实现阶段逐个 CLI 验证后写入 `agent-capabilities.ts`。

### D15. 账本容量与归档

- 每次执行 dispatch/replace 意图前调用 `canAcceptTask()`；不足时意图失败、计划 `needs_attention`（"账本已满：请合入或删除已保留任务"）。
- 计划节点任务照常参与"保留最近 20 个"归档。归档后 `finalSummary` 仍保留，计划层与 PM 只依赖 `finalSummary` 与状态，因此归档不影响计划。
- 删除计划：只删除计划目录与 PM 会话；节点任务**不随之删除**（可能有未合入成果）。面板提供"同时删除已完成的节点任务"可选项，逐个走 `delete_task` 规则。

### D16. 计划暂停与取消的语义

| 操作 | PM 唤醒 | 新派发 | 在途任务 |
|---|---|---|---|
| 暂停计划 | 停止 | 停止 | 继续运行（可选"同时暂停在途任务"，逐个走 `pause_task`） |
| 恢复计划 | 产生 `plan_started` | 恢复 | — |
| 取消计划 | 停止并作废 token | 停止，未执行意图作废 | 不动；面板提示用户自行处理 |

### D17. 计划修订（`plan_amend` / 重新导入）

- 只能修改 `pending` / `ready` / `blocked` 节点，或新增节点；`active` / `completed` 节点不可修改（历史可追溯）。
- 每次修订后重新做 DAG 校验；新增依赖不得指向 `skipped` 以外的已失败节点。
- 源文件变更后的"作为修订合并"：按节点 `id` 做三方比较（导入快照 / 当前计划 / 新文件），只把可修改节点的差异作为一个 `plan_amend` 预览给用户确认。

---

## 13. 恢复与异常矩阵

| 场景 | 处理 |
|---|---|
| 宿主重启 | 读取所有 `running` 计划 → 检查旧 PM turn（pid+birthId）→ `reconcile()` 对账节点与意图 → 有未 ack 事件则排 turn |
| PM CLI 不可用 / 未登录 | turn 失败计数；达到阈值 `needs_attention`；不自动换 Agent |
| PM 输出空 / 非零退出 / 超时 | 同上；超时按活跃时间计算并终止进程树，作废 token |
| PM 调用越权工具 | 工具隐藏 + 调用即拒绝，错误回给 PM |
| PM 重复调用 `plan_dispatch` | 已接受未执行意图计入活跃数；同节点已有 pending 意图则返回 `ALREADY_PENDING` |
| 用户直接删除节点任务 | 节点 `detached`，`node_detached` 事件，不自动重试 |
| 用户在任务层手动 retry/approve 节点任务 | 计划层通过对账自然感知新状态；不冲突 |
| 计划 `deliveryTarget` 分支被删除 | 新派发因目标无效失败 → `intent_failed` → 计划 `needs_attention` |
| 计划目录损坏 | 计划进入只读错误态，节点任务不受影响；提示用户删除或从源文件重新导入 |

---

## 14. 实施阶段

与现有 Bridge 分层改造共用的 3–4 人天工作包、前置依赖与并行排期见 [架构设计 §2.10](../DESIGN.md#210-工作拆分与并行安排)。

| 阶段 | 内容 | 验证 |
|---|---|---|
| P1 计划核心 | `plan-yaml.ts` 受限解析器、导入校验、PlanStore（短写锁 + CAS）、节点派生、任务查询与派发接口、`planRef` 字段、意图执行与对账 | 单测、派发故障注入，以及 mock agent E2E 中以脚本扮演 PM 写意图跑通 4 节点 DAG |
| P2 PM 唤醒 | `executeAuxiliary`、PlanPmService 单飞队列、turnToken、PM 模式 MCP 工具、输出契约、退避与阈值 | mock agent 扮演 PM；token 失效、未 ack、超时、重启恢复 |
| P3 失败处理 | 稳定失败判定、retry/retry_merge/retarget/replace/skip/escalate、预算、blocked 传递 | 故障注入：执行失败、Reviewer 失败、合入验证失败、任务删除 |
| P4 面板 | 看板、对话、事件流、任务树分组、面板直接操作 | Extension Host 冒烟 |
| P5 各 CLI 的 PM 权限核实 | 逐个确认只读/受限能力并写入能力表 | 真实 CLI 冒烟 |

## 15. 验收条件

1. 有环、悬空依赖、未知字段、指定 `model`、`agent: default`、同 Agent 同模型自审阅、YAML 锚点/标签的计划文件导入即被拒绝，并给出行号或节点 id。
2. 下游节点只在全部上游 `completed` 后才可派发，其 worktree 基线包含上游合入提交。
3. 任意时刻本计划 `dispatching + active` 节点数 ≤ 有效水位；同 `exclusiveGroup` 不并行；PM 重复提交不产生重复任务。
4. 宿主在派发任意步骤崩溃后重启，能够绑定唯一的已创建任务、在确认安全时回到 `ready`，或保留可追踪的待恢复证据。未结算的尝试保持隔离，重放同一意图只绑定同一个任务。
5. 任务 L0 自动重试期间不唤醒 PM；稳定失败只唤醒一次；`wait_decision`、用户 pause/stop/delete 不触发 PM 拉起。
6. 重试次数不超过预算；预算耗尽后 PM 只能 skip/escalate。
7. 过期 turnToken 的调用全部被拒绝；PM 无法调用 `dispatch_task`、`approve_task`、`delete_task`、`submit_*_decision`，无法指定模型。
8. PM 连续失败达到阈值后计划进入 `needs_attention` 并通知用户，在途任务不受影响。
9. 面板在 PM 运行中或离线时仍显示准确状态；用户可直接暂停/取消计划、跳过节点、撤销未执行意图。
10. 计划运行全程不在 workspace 中写入任何文件。
11. 计划全部完成后通知"已全部合入 `<deliveryTarget>`"；不自动推送远端或记录 MR。

## 16. 已知开放问题

1. 各 Agent CLI 能否可靠关闭原生写文件/shell 工具（D14），需实现阶段逐一验证。
2. 是否需要计划完成后由 PM 汇总并建远端 MR（`plan.remoteMr: none | pm`），首版默认 `none`。
3. PM 会话压缩：若该 Agent 未通过原生压缩 v2 认证，长计划需定期重置 PM 会话，阈值待实测。
