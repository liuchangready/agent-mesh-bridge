# 🌉 多 Agent 协同桥接 VSCode 插件设计与架构规范 (Agent Mesh Bridge)

> 2026-11-20：新任务强制 dedicated，移除 legacy 审阅回退及设置；旧 requester-review 任务禁止继续执行。日志仅按任务目录读写，不兼容旧全局或按 Agent 日志目录；旧 Git `targetRef` 不再作为缺失 `deliveryTarget` 时的执行后备。保留账本历史、摘要和安全删除保护，不迁移既有会话、任务目录或真实交付分支。当前 dedicated/v1 任务仍可执行，锁与队列 v2 的停机切换不属于本次清理。下文旧兼容描述以此边界为准。

> 测试分层、覆盖边界及四并发性能验收见 [测试分层与性能验收设计](docs/TEST_LAYERING_DESIGN.md)。完整测试集实测有稳定收益后才尝试合入。

> 文件夹级 Bridge Workspace 的实现状态和上线条件见 [WORKSPACE_DESIGN.md](docs/WORKSPACE_DESIGN.md)。上线前必须处理所有未终态旧任务；新模型不兼容或迁移旧账本，代码任务继续要求有 HEAD 的 Git 仓库及隔离 worktree。

> MCP 调用窗口来源与显式目标空间分别解析；来源不明确时不能由目标目录猜测窗口。Git linked worktree 经 worktree 列表和 common directory 验证后归入主 checkout 空间，交付分支仍固定为原 checkout 的分支或显式目标。

> **版本**：1.0.0  
> **状态**：已评审 (Approved)  
> **适用范围**：VSCode 扩展、本地 Agent 协同网格 (Antigravity ⟷ OpenAI Codex ⟷ Anthropic Claude Code ⟷ DeepSeek Harness)

---

## 1. 系统定位与核心价值

本项目旨在构建一个高可靠的 Visual Studio Code 插件（**Agent Mesh Bridge**），将本地运行的四大主流 AI Agent——**Google Antigravity (`agy`)**、**OpenAI Codex (`codex`)**、**Anthropic Claude Code (`claude`)** 与 **DeepSeek Harness (`dsh`)**——无缝打通为对等协作网络（Peer-to-Peer Agent Mesh）。

### 核心能力与关键特性

1. **默认 Agent 智能选路**：若有多款 Agent 可用，默认自动使用当前 VSCode 插件环境正在使用的 Agent，亦支持状态栏快速手动锁定。
2. **全向互派任务**：任意 Agent 均可作为发起方（Caller/A），通过插件内置 MCP 桥向任意接收方（Receiver/B）派发复杂开发任务；**接收方执行期间不得再次转发任务**。
3. **接收方原生会话留痕**：任务严格注入到接收方自身的原生会话存储中（Codex `rollout`、Claude `sessions`、Antigravity `brain`），接收方历史完全可见且可查。
4. **异步非阻塞回调 (Reactive Callback)**：A 下发任务后**立即释放当前对话**（无需长轮询等待），B 在后台无人值守运行；任务完成后，插件通过回调机制**主动唤醒 A 的原对话继续**。
5. **同会话多次返修直至认可 (Multi-Turn Rework)**：若 A 对 B 的产出不满意，可在**同一个原生会话中多次要求其返修**（保留上下文、修改历史与中间思考），直至 A 验收通过。
6. **1000 条任务中心与对话看板**：VSCode 侧边栏提供实时任务列表，以 `A -> B 标题` 格式呈现，显示对话摘要与轮次进度，支持点开查看全量多轮对话与 Diff 详情，持久化保留最新 1,000 条。
7. **全自动无人值守运行 (`skip-danger`)**：严格封装非交互与权限旁路参数，避免后台进程因权限询问、终端等待或 Git 安全检查而挂起卡死；Codex 的全局审批参数必须位于 `exec` 之前，DSH 必须注入 `DSH_PERMISSION_MODE=danger-full-access`。
8. **按候选并发调度**：开发不存在全局执行锁或 workspace 队头。同一仓库任务在独立 worktree 并发执行；只受 thread 级单轮、角色锁、bootstrap 与可选并发限额约束。暂停、待检视及 bootstrap pending 不阻挡其他候选。

---

## 2. 整体系统架构与模块分解

下一版的职责分层和接口约定见 [2.9 目标分层与接口](#29-目标分层与接口草案)。下图保留早期的模块关系作为演进背景。

```mermaid
flowchart TD
    subgraph VSCode_Host ["VSCode 插件宿主 (Agent Mesh Bridge Extension)"]
        UI["UI 层: 状态栏活动切换器 / 侧边栏任务树 / 详情 Webview"]
        Router["ActiveAgentResolver<br/>(默认/当前 Agent 智能识别与选路)"]
        Dispatcher["AsyncTaskDispatcher<br/>(任务状态机 & 异步派发引擎)"]
        ReworkCtrl["MultiTurnReworkController<br/>(同会话连续返修控制器)"]
        CallbackMgr["CallbackManager<br/>(回调唤醒引擎: Codex queue / Claude resume / Anti wake / DSH headless)"]
        TaskStore[("本地统一任务存储<br/>~/.agent-mesh-bridge/delegation_threads.json<br/>(上限 1000 条，安全终态优先淘汰，未合入成果保留)")]
        Runner["AutonomousProcessRunner<br/>(skip-danger 进程执行器 & 看门狗)"]
        MCPServer["MCP JSON-RPC Stdio 服务<br/>(bin/agent-bridge-mcp.cjs)"]
        ConfigSync["ConfigSyncService<br/>(自动向四端写入 MCP 配置)"]
    end

    subgraph Agents ["四端 Agent 宿主与原生本地存储"]
        Anti["Google Antigravity<br/>(agy.exe / brain logs)"]
        Claude["Anthropic Claude Code<br/>(claude.cmd / ~/.claude/sessions)"]
        Codex["OpenAI Codex<br/>(codex.exe / ~/.codex/sessions)"]
        Dsh["DeepSeek Harness<br/>(dsh.cmd / ~/.dsh/sessions)"]
    end

    Anti <-->|MCP Stdio 协议| MCPServer
    Claude <-->|MCP Stdio 协议| MCPServer
    Codex <-->|MCP Stdio 协议| MCPServer
    Dsh <-->|MCP Stdio 协议| MCPServer

    MCPServer --> Router
    Router --> Dispatcher
    Dispatcher --> ReworkCtrl
    ReworkCtrl --> Runner
    Runner -->|spawn non-blocking| Agents
    Runner -->|实时进度与结果| TaskStore
    Runner -->|触发回调完成| CallbackMgr
    CallbackMgr -->|唤醒主任务会话| Agents
    UI <--> TaskStore
```

### 核心模块职责说明

1. **`ActiveAgentResolver`（默认 Agent 判定）**：
   - 侦测当前 VSCode 前台宿主（Antigravity IDE 识别）；
   - 侦测前台活动扩展（`openai.chatgpt-*` 活跃状态）；
   - 侦测最近 5 分钟内会话文件（`mtime`）活跃度；
   - 响应状态栏手动切换事件。
2. **`AsyncTaskDispatcher`（异步派发引擎）**：
   - 负责解析 A 的下发意向，生成全局唯一 `threadId` 与接收方原生 `receiverSessionId`；
   - 立即向发起方返回 `DISPATCHED` / `QUEUED` 确认报文，断开长连接等待，允许 A 结束当前 Turn；
   - 只有显式启用的并发限额阻止启动时返回 `QUEUED`；调度器跳过该候选并继续扫描其他任务。paused / reviewing / blocked / bootstrap pending 仅阻挡自身后续 developer 轮次。
3. **`MultiTurnReworkController`（多轮返修控制器）**：
   - 维系 `threadId` ↔ `receiverSessionId` 强绑定；
   - 处理 A 的 `request_rework` 指令，递增轮次并在接收方原有原生会话中触发续聊命令；
   - **硬不变量**：同一任务任一时刻只允许一个轮次处于 `running`。上一轮未终结时，`request_rework` / `retry_failed_round` 一律拒绝，轮号严格单调递增（`nextRoundNumber`），杜绝并发轮次导致的两个 Agent 进程同时改写同一工作区。
4. **`AutonomousProcessRunner`（无人值守执行器）**：
   - 适配 Windows/macOS/Linux 跨平台进程拉起；
   - 注入各 Agent 专属的免交互与权限旁路标志（`--dangerously-skip-permissions` 等）；
   - 关闭 `stdin` 并配置 `CI=1` 环境变量；
   - 输出流质量 assessment 评估、stream 间隔测量与扣除挂起；移除独立静默 kill 看门狗，由控制器统一管理活动时间预算。
5. **`CallbackManager`（审阅唤醒）**：
   - 通过统一控制器请求启动下一轮审阅。
   - 使用账本固定的 reviewer 会话与当前 run 身份，经对应 Agent 的原生续聊参数启动审阅。
6. **`TaskStore`（1,000 条任务中心）**：
   - 单文件/轻量存储 `~/.agent-mesh-bridge/delegation_threads.json`；
   - 最多 1,000 条；只淘汰可安全丢弃的收口任务，没有安全候选时拒绝新任务；
   - 跨进程文件监听与原子写入。
7. **`TaskExecutionRegistry`（跨进程执行登记，不互斥）**：
   - 以 `~/.agent-mesh-bridge/executions/` 登记活动 thread、round、agent、workspace 与 PID，供跨进程观察与定向取消；它不创建全局锁或 workspace 锁，旧 `execution.lock` / `leases/` 不参与启动判定；
   - 每条登记带 token 和更新时间，维护子进程 PID 以支持定向取消及过期登记回收；登记只供观察，不作为加锁/互斥证明。跨进程并发限额基于读取到的活跃登记，属于 best-effort，不能保证原子限额；
   - `pause_task` / `delete_task` 先发 cancellation，再按 thread 登记杀掉该任务的孤儿进程；不影响其他 thread。
8. **`QueueDrainer`（回退候选扫描器）**：
   - 无常驻 supervisor 时扫描所有 ready 候选；因角色、bootstrap 或限额阻塞的候选不阻止扫描后续任务；
   - paused / reviewing / blocked / bootstrap pending 只跳过自身，不形成全局或 workspace 队头。
9. **Git worktree and local delivery**: Each new task records an isolated task branch/worktree and pins the real local delivery target (`targetBranch` if explicit, otherwise the source checkout branch), repository identity/path, and base/head/approved commits. Child tasks inherit the target and start from its current committed SHA, never parent unapproved changes. Under the global lock, merge against the latest target, run compile/test, then CAS-update the target ref. A checked-out target is synchronized only when clean; preserve dirty files and block delivery otherwise. Retain validation path/commit/cleanup metadata. Legacy tasks without `deliveryTarget` keep the old `targetRef` meaning.
   - Approval binds to the clean `approvedCommit`. After reviewer exit, the bridge takes the mesh-wide lock before reading the real target SHA.
   - The lock covers the temporary three-way merge, real compile/test, target ref CAS update and ledger persistence. It does not cover development, individual tests, review, or remote push.
   - Persist source/target/candidate SHA and transaction phase for crash recovery. Approved tasks enter `queued` with `queuePhase: merge`; only the global lock holder enters `merging`. Conflicts, validation failures and dirty target checkouts return to `reviewing`, preserving the checkout and merge context.
   - `mergeRequest` 仅表示远端交付。未集成的成果不能自动归档、容量淘汰或普通删除；force 才可明确丢弃。旧任务不自动迁移。
   - **统一任务数据目录**：新任务的所有 bridge 侧产物固定放在 `<taskDataRoot>/<threadId>/`，其中 `worktree/` 是 Git worktree，`worker_log/` / `reviewer_log/` 保存轮次日志与压缩归档，`Archive/` 保存终态 tar.gz + JSON，`bootstrap/` 保存一次性 reviewer 凭证，`validation/` 保存合并验证临时 worktree，`model-overlays/` 保存桥接生成的 DSH 单次运行模型 patch。绝对路径在创建时写入 `thread.artifactDir` / `taskDataDir`，后续轮次只读该值，不重新解析全局设置；`agentMeshBridge.taskDataRoot` 为空时默认 `<bridge home>/tasks`，相对路径相对 bridge home 解析。旧 ledger 条目继续使用已记录的 `worktree.path`；旧日志目录仅从已存在的 `bridge-policy.json` 读取兼容，不迁移。
10. **`ExecutionController`（统一生命周期与执行控制器）**：
    - 统一管控 `develop`、`review`（含专用 reviewer bootstrap）与 `merge`（含有界合并修复）三个阶段的执行生命周期；
    - 管理单任务单调累计活动时间预算（默认 120 分钟），通过 `HostSuspensionGuard` 扣除主机休眠/挂起，输出流不予延长预算；
    - 作为唯一执行启动与停止观察入口，通过进程真实身份探测（`pid + birthId`）与 10 秒退出确认，防止 PID 复用误判；
    - 统一处理结果分类与安全重试策略：明确临时错误（transient）在预算内最多额外自动重试 2 次（5s / 30s 退避），已知配额重置自动入队等待；未知超时与不确定状态直接进入终态 `failed`；
    - 结合 `TaskStore.transitionExecution`，在任务短写锁下提供 CAS 版本比对校验与原子文件写入，防陈旧覆盖；
    - 支持跨阶段的 `wait_decision` 状态及恢复，保留既有消耗预算。

### 2.1 运行时三条硬准则

1. **拆分任务不因权限停摆**：所有被派发的轮次必须携带各端 `skip-danger` 参数；Codex 的 `--ask-for-approval` 是全局参数，必须位于 `exec` 之前；DSH 注入 `DSH_PERMISSION_MODE=danger-full-access`，使其 `approval` 策略变为 `never`。
2. **多任务并发、同任务单轮**：不同任务在各自独立 worktree 并发执行，可同时编辑相同文件；同一 thread 同时只允许一个 round/role。只有明确启用的并发限额、bootstrap 和角色锁会阻止启动。
3. **接收方不转发**：`AutonomousRunner` 以 `MESH_TASK_RECEIVER=1`（及 `MESH_TASK_THREAD_ID` / `MESH_TASK_ROUND`）标记任务接收方进程；该进程继承给其 MCP server 后，`dispatch_task` / `invoke_agent` / 旧版 `invoke_*` 会被隐藏并拒绝，`request_rework` / `approve_task` 也不能作用于它自己正在执行的任务。`CallbackManager` 唤醒发起方时会显式清除这些标记。

### 2.2 单任务角色链（reviewer → developer → reviewer）

同一 `threadId` 任一时刻只允许一个活跃角色：

- `reviewer`（下发 / 检视）：负责输出设计与开发任务、验收结论、修改意见和报告；
- `developer`（开发 / 返修）：负责输出开发报告与修改结果。

角色锁写入 `~/.agent-mesh-bridge/roles/<threadId>.json`（5s 心跳、30s 僵尸回收）。规则：

1. `CallbackManager.notifyReviewer()` 必须先校验 `reviewing`、无在飞轮次，并取得 `reviewer` 锁；重复唤醒直接拒绝，不再拉起第二个检视进程。
2. developer 轮次必须先取得 `developer` 锁；若 reviewer 仍持有，则任务进入 `queued`，等交接后由 supervisor/queue-drainer 启动。
3. developer 轮次结束、状态落为 `reviewing` 后，先释放 developer 锁，再唤醒 reviewer，避免双向等待死锁。
4. reviewer 在 `request_rework` / `approve_task` 成功时持久化决策。v2 等待当前 reviewer run 的进程子树退出，再推进交接。
5. **中断恢复不是新建任务**：只能沿用原 `threadId`、原 `receiverSessionId` / `callerSessionId`，并以账本中的历轮 `prompt`（设计/返修指令）、`output`（开发/返修报告）、review feedback 作为中间文档链继续；禁止新建任务、另起会话或把同一任务拆成新的 reviewer/developer 任务。

### 2.3 响应成功判定（错误码 + 流健康）

Agent 响应成功不再只看退出码，而是两段式判定：

1. **错误码**：`exitCode === 0`；非 0 记录 `NONZERO_EXIT`，暂停/超时/看门狗记录对应中断码。
2. **流质量**：
   - stdout 必须能提取到**实际最终答案**（不能只是 JSON status/元数据）；
   - 至少收到一个输出 chunk；
   - 相邻 chunk（含启动到首个 chunk）的最长间隔不超过 `silenceTimeoutMs`。
   - **间隔按「活跃时间」计算**：用单调时钟（`performance.now()`）度量，并由 `HostSuspensionGuard` 每秒心跳识别主机挂起窗口（`sleep` / `hibernate` / Windows Modern Standby / 扩展宿主被冻结 / 调试器暂停）。这些窗口从间隔中扣除，机器睡多久都不算 agent 的静默；原始墙钟间隔留在 `rawMaxGapMs`，扣除量留在 `excludedSuspensionMs`。看门狗与总超时同样按扣除后的活跃时间判定（睡眠不消耗任务预算）。

**长间隔默认降级为 warning**：当 `exitCode === 0` 且已提取到实际输出时，扣除挂起后仍超阈值的间隔记 `STREAM_GAP_EXCEEDED` 警告（`success` 仍为 `true`），不得据此外抛失败、丢弃已完成的工作或整轮重跑；`STREAM_STALLED` 只在显式 `streamGapPolicy: 'fail'` 时使用。

结果写入 `RunResult.assessment` 并持久化到 `round.assessment`：

```ts
interface ResponseAssessment {
  success: boolean;
  errorCode: 'OK' | 'NONZERO_EXIT' | 'EMPTY_OUTPUT' | 'STREAM_STALLED' | 'PAUSED' | 'TIMEOUT' | 'WATCHDOG' | ...;
  exitCode: number;
  stream: {
    chunkCount: number;
    stdoutBytes: number;
    stderrBytes: number;
    firstOutputAtMs?: number;
    lastOutputAtMs?: number;
    maxGapMs: number;          // 扣除主机挂起后的最长间隔（判定依据）
    rawMaxGapMs?: number;      // 原始墙钟间隔（诊断用）
    excludedSuspensionMs?: number;
    suspensionCount?: number;
    gapThresholdMs: number;
    hasActualOutput: boolean;
    continuous: boolean;
    gapExceeded?: boolean;
  };
  reason?: string;
  warnings?: { code: string; message: string }[];
}
```

`exitCode === 0` 但没有实际输出（例如只有 status 事件）时，轮次必须判为 `failed`，不得进入 `reviewing`，也不得唤醒 reviewer。

已适配的最终答案来源：

- Codex `exec --json`: `{"type":"item.completed","item":{"type":"agent_message","text":"..."}}`，并由 `thread.started.thread_id` 采纳原生会话 ID；
- DSH: `{"type":"final","text":"..."}`；
- Antigravity: `{"event":"result","result":{"response":"..."}}`；
- Claude Code: `result` 字符串；
- 非 JSON 纯文本：原始文本本身。

### 2.4 候选调度与隔离工作区

调度器独立扫描 ready 轮次。暂停、待检视、bootstrap pending 与返修任务只影响自身；明确启用的并发限额、角色锁和 bootstrap 才会阻止启动。所有新任务有独立 Git worktree，因此相同文件也能并发编辑；文件变化记录不用于排队或归属判定。

旧任务（缺少 `deliveryTarget`）保留账本中记录的集成 ref 语义，不自动迁移。新任务固定真实本地交付分支，任务分支从派发时该目标的已提交 SHA 创建。

New tasks pin the real local delivery branch selected at dispatch (`targetBranch` or the source checkout branch), rather than sharing an internal integration ref. Task branches start from that pinned target commit. Legacy ledger entries without `deliveryTarget` retain their historical `targetRef` behavior.
### 2.5 MR 收口（调用者）

任务或同一批任务验收通过后，MR 由**调用者/检视方**统一收口，不由开发者负责：

1. 开发者(receiver)只交付代码与测试报告，不提交、不推送、不建 MR；
2. 调用者汇总该任务及同批尚未推送的改动，只创建一个 MR，使用仓库既有远端与 `gh` / `glab` / 等价 CLI 推送；
3. 推送后调用 `record_merge_request(threadId, url, branch, commit, remote, baseBranch, status, summary)`；
4. 桥接器把 `MergeRequestInfo` 持久化到 `thread.mergeRequest`，并在任务树与详情面板展示；
5. `record_merge_request` 是调用者控制面工具，receiver 进程不可调用；已完成任务仍允许补记 MR；
6. MR 是一批任务的收口动作，不为每个子任务单独推送/建 MR。

### 2.6 暂停 / 删除 / 中断追溯

- **暂停**：`TaskControlService.pauseTask()` 先把线程与当前轮次标记为 `paused`，写入 `TaskInterruption { kind: 'paused', reason, at, by }`，然后通过 `CancellationRegistry` 发布跨进程取消请求；真正持有子进程的 `AutonomousRunner` 轮询到请求后终止进程树，并在 `RunResult.interruption` 中回传同一原因。暂停轮次保留原 prompt 与原生会话。
- **恢复**：`ReworkController.resumePausedTask()` 清除当前 `interruption`（历史保留在 `interruptions[]`），将轮次恢复为 `running`；`shouldResumeNativeSession()` 决定是续聊（已捕获原生会话/返修轮）还是以初始轮重新执行。
- **删除**：`TaskControlService.deleteTask()` 先发布 `delete` 取消请求并终止进程，再 `TaskStore.deleteTask()` 移除账本条目，并把 `{ threadId, title, statusAtDeletion, reason, by, at }` 追加到 `~/.agent-mesh-bridge/deleted_tasks.log` 墓碑日志。随后调用 `cleanupThreadNativeSessions()` 清理该任务在接收方留下的原生对话（`thread.receiverSessionId`，以及改派历史中 `retargets[].previousReceiverSessionId` 对应的旧会话）：Claude `~/.claude/projects/*/<sessionId>.jsonl`（含子代理目录、`session-env`、`file-history`、todos）、Codex `~/.codex/sessions/**/rollout-*-<sessionId>.jsonl` + `session_index.jsonl` 条目 + `thread-writer-locks`、Antigravity `conversations/<id>.db` + `brain/` + `annotations/` + `implicit/` + `cache` 元数据（`antigravity-cli` 与 `antigravity` 两套存储都探测）、DSH `sessions/<slug>/<sessionId>/` + `session_projcache` + `storages/workspace.json` 中的 sessionIds/pinned/archived 引用。清理是 **best-effort**：找不到对话不是错误，单个路径失败只记录在墓碑 `nativeSessions[].error`，不回滚删除、不阻断队列；`callerSessionId` 是用户自己的会话，永不清理。应用自有的 SQLite 索引（如 `conversation_summaries.db`、Codex `state_*.sqlite`）不做改写，避免与运行中的应用抢写导致损坏。
- **自动中断**：看门狗与总超时由 runner 直接写入 `interruption.kind = 'watchdog' | 'timeout'`；所有执行器通过 `TaskStore.updateRound(..., interruption)` 统一落盘，UI 在任务详情与轮次卡片中展示原因。

### 2.7 模型发现与发送/接收模型路由

四端 CLI 的模型能力并不一致，因此每条下发任务都同时记录**发送方模型**与**接收方模型**：

- **发现（`list_agent_models`）**：Antigravity 解析 `agy models`；Codex 解析 `codex debug models`（失败时回退 `~/.codex/models_cache.json` 与 `config.toml`）；Claude Code 查询其网关的 `GET {ANTHROPIC_BASE_URL}/v1/models`（失败时回退 `sonnet/opus/haiku` 别名与 `settings.json` 的别名映射）；DeepSeek Harness 查询 provider 的 `GET {baseUrl}/models`（失败时回退 profile 路由里的模型）。结果缓存于 `~/.agent-mesh-bridge/models-cache.json`（默认 6 小时）。
- **配置（两端分开）**：`agentMeshBridge.models.<agent>` 是**接收者默认**（该 Agent 执行被派发任务时用），`agentMeshBridge.initiatorModels.<agent>` 是**下发者默认**（该 Agent 作为下发者/检视者被唤醒时用）。命令 **Agent Bridge: Select Model for Agent** 先选「接收者 / 下发者」，再选型号；两者分别写入 `~/.agent-mesh-bridge/model-config.json` 的 `models` / `initiatorModels`，供无 VS Code API 的独立 MCP server 进程读取，互不覆盖。同一个 Agent 可以自派发，但仅限专用 reviewer 流程，且 reviewer 模型与执行模型必须不同（同模型不得审阅自己的输出）。
- **注入**：Codex 用全局 `-c model="..."`（对 `exec` 与 `exec resume` 都有效，且不会误判为位置参数）；Claude 用 `--model`；Antigravity 用 `--model`；DSH 无 `--model`，改为生成一次性 overlay patch 并以 `dsh headless --patch <file>` 应用（`--dump-config` 已验证：只覆盖本次运行的 `agent-default-model` 与 `llm-pi-ai`，不改用户 profile）。检视/失败唤醒 caller 时同样按**下发者默认**注入上述参数（`CallbackManager.launchReviewer()`），caller 实际模型写入 `callbacks.log` 与 reviewer 日志头。
- **记录**：`dispatch_task` 把 `initiatorModel`（显式传参 → 环境提示 → 下发者配置默认 → 接收者配置默认（兼容回退））与 `targetModel`（显式 `model` → 接收者配置默认）落到账本；`initiatorModelSource` 用 `sender-configured` / `configured` 区分两端默认来源。返修/重试沿用同一 `targetModel`，避免中途换模型。任务树、详情面板与 MCP 响应统一用 `getModelRouting()` 输出 `sender A: x -> receiver B: y`。

### 2.8 专用 Reviewer 会话、会话级锁与终态归档

新任务（`reviewFlow: 'dedicated'`）不再 resume 请求方会话，而是由桥接创建独立的 reviewer 会话：

1. `dispatch_task` 解析两端模型并校验同 Agent 时 `reviewerModel !== targetModel`，创建 `status=queued`、`reviewBootstrap.phase='pending'` 的任务；developer 轮次被 `isReviewerBootstrapPending()` 拦住。
2. 扩展宿主的 `ReviewerBootstrapService` 可独立启动多个待处理任务的**全新** reviewer 会话（每个 thread 单独登记与加锁，不设全局队头或执行槽）；启动使用 `MESH_REVIEW_BOOTSTRAP=1` + 一次性 token，token 同时写进 bootstrap prompt，该轮只调用一次 `dispatch_task`。MCP 的 `confirmReviewerBootstrap()` 用账本固化的 brief 确认任务，不创建第二个任务。识别按序走四条通道（prompt 里的 `reviewBootstrap` 凭证 → env 三元组 → 启动记录 pid == `process.ppid` → 无 brief 调用且该 Agent 只有唯一待确认任务），因为宿主可能清洗环境变量，也可能让 MCP server 的父进程不是桥接启动的 CLI。
3. reviewer 进程退出后，宿主捕获原生会话 id 写入 `reviewerSessionId` / `callerSessionId`，结束该 thread 的执行登记并释放 reviewer 角色；开发者轮次由独立候选调度启动。
4. developer 完成后，审阅唤醒沿用 **reviewer 会话**。v2 通过账本中的当前 reviewer run 与固定会话校验 `approve_task` / `request_rework`，并等待 reviewer 子树退出后推进交接。缺失 `reviewFlow` 或值为 `legacy` 的记录只开放历史操作和安全清理。
5. bootstrap 失败（超时、未调用工具、token 不匹配）→ 任务 `failed` + interruption，不会启动 developer。只靠 env 或只靠 pid 的识别会以 `the reviewer turn ended without calling dispatch_task` 误报失败（reviewer 其实已经调过工具）——2026-11-02 的 `thread_20261102_224144_b057` 即此事故。

终态与保留边界（`AGENTS.md` 第 23 条）：

- `completed` / `failed` 时生成确定性 `finalSummary`，`get_task_summary` 可读；归档只保留摘要与轻量元数据。
- 检视失败（`reviewWake.gaveUp`：自动重试耗尽或挂起在不可观测依赖上）转成终态 `failed` (failure.stage=review)，`thread.reviewFailure` 记录 `{ kind, reason, at, round, by }` 并释放队列槽；重新检视会 `reopenFailedReview()` 回到 `reviewing` 并保留失败记录。
- 默认保留最新 20 个任务，超出的终态任务自动归档：清空 rounds、会话 id、bootstrap/wake 状态，删除 bridge 日志与 native 会话；`mergePending` worktree 任务不自动归档。
- `delete_task` 是彻底清除：账本条目、bridge 日志、bootstrap token、native 会话全部删除；legacy 请求方会话永不清理。

### 2.9 目标分层与接口草案

计划任务以独立的**计划编排层**建立在现有任务管理和 MCP 管理契约之上。计划层决定哪些节点可以派发、何时唤醒 PM、如何根据任务结果推进依赖。节点一旦派发，就成为任务账本中的一条普通 Bridge 任务，沿用专用 Reviewer、开发、返修与合入生命周期。

下图的箭头表示使用哪一组能力。VS Code 扩展宿主装配 UI、计划调度器和任务执行控制器。独立 MCP 装配协议适配器及其获准调用的用例。计划调度器在宿主进程内调用同一套任务用例。UI 和 MCP 都可以提交计划请求，计划调度也可以由任务账本变化或宿主恢复触发。

```mermaid
flowchart TB
    UI["交互与展示层<br/>任务界面 · 计划面板"]
    Entry["协议与宿主入口层<br/>MCP · CLI · VS Code 激活"]
    Plan["计划编排层<br/>计划节点 · PM · 意图与对账"]
    Task["任务应用层<br/>现有 MCP 工具背后的任务管理用例"]
    Domain["任务领域层<br/>任务 · 轮次 · 裁决 · run · 交付目标"]
    Infra["基础设施层<br/>账本 · 日志 · CLI · 进程 · Git"]
    UI --> Plan
    UI --> Task
    Entry --> Plan
    Entry --> Task
    Plan --> Task
    Task --> Domain
    Task -->|"经应用接口装配"| Infra
```

| 层 | 职责和建议落点 |
|---|---|
| 交互与展示 | `src/ui/` 负责任务树、详情、日志、模型确认，以及计划看板和 PM 对话。将用户操作提交给相应应用用例，根据查询结果和更新通知刷新。 |
| 协议与宿主入口 | `src/bridge/entrypoints/` 承载 MCP 工具定义、参数解码、身份识别、回包和轮询抑制。`src/extension.ts` 与 `bin/` 保留宿主装配和稳定启动入口。 |
| 计划编排 | `src/bridge/planning/` 承载 YAML 导入、DAG、计划配额、PM 会话和意图处理。常驻宿主的 `PlanScheduler` 写入计划主记录并执行已接受的意图。 |
| 任务应用 | `src/bridge/application/` 承载任务查询、派发、审阅、控制和生命周期编排。从 `AsyncDispatcher`、`ReworkController`、`TaskControlService`、`ExecutionController` 提取现有用例，供 MCP、UI 和计划层共同调用。 |
| 任务领域 | `src/bridge/domain/` 承载任务、轮次、run、裁决、交付目标及其规则。状态判断使用调用者提供的时钟和进程证据。 |
| 基础设施 | `src/bridge/infrastructure/` 提供任务和计划记录落盘、日志读取、原生 CLI 及会话适配、进程树、工作树和 Git 事务。应用层声明所需能力，宿主绑定实现。 |

#### 层间接口

接口名表示建议的内部边界。现有 MCP 工具名、回包和调用方行为沿用当前契约。

| 调用方 → 提供方 | 接口与约定 |
|---|---|
| UI、MCP → 任务查询 | `listTasks`、`getTask`、`getTaskSummary`、`readRoundLog`。查询层负责工作区范围、历史截断、摘要和原文分页，入口负责工具及界面格式。任务变更通知提示刷新，查询以账本里的耐久状态为准。 |
| UI、MCP → 任务操作 | 复用现有派发、暂停、恢复、重试、改派、返修、批准和合入决策用例。入口提供经识别的操作主体，任务应用层验证该主体、目标任务和当前状态；Reviewer 裁决仍校验当前 reviewer 身份。 |
| 计划面板、MCP `plan_*` → 计划编排 | 读取计划快照、预览导入、提交节点意图或用户操作。PM 请求绑定 `planId` 与当前 `turnToken`。意图被接受表示已持久化，可通过 `intentId` 查询执行结果。常驻宿主执行前重读计划并校验 revision、节点和可用水位。 |
| 计划编排 → 任务查询 | 按 `threadId` 读节点关联任务的状态、失败阶段和版本、待决策、是否进入自动重试、交付结果与终态摘要。任务应用层提供这些派生信息；任务记录暂不可读时，计划保留绑定并安排对账。 |
| 计划编排 → 任务操作 | 按现有 `dispatch_task`、`retry_task`、`retarget_task`、`retry_merge` 的业务语义调用内部用例。派发和显式替换通过宿主内部入口传 `planRef`，固定计划工作区和交付目标；重试、改派按 `threadId` 操作，仍须通过任务侧准入。 |
| 任务应用 → 任务领域 | 输入当前任务、请求动作和验证过的证据，返回准入结论、状态变化或失败原因。应用层执行副作用，并用当前 revision 提交状态。 |
| 任务应用、计划编排 → 各自存储 | 任务控制写入沿用 `TaskStore.transitionExecution` 和受保护的清理接口。计划通过计划短写锁与 revision 更新节点和意图。先持久化计划意图并释放计划锁，再调用任务用例，最后按计划 revision 提交结果；跨账本中断靠对账恢复。 |
| 任务执行、PM 执行 → 平台适配 | 任务阶段由 `ExecutionController` 按 run 启动并结算；PM 使用计划专属会话和辅助执行入口。命令构建、进程树确认与输出解析可复用。任务阶段交接以真实子树退出为准；Git 交付遵循任务 run/角色准入 → 目标锁 → 仓库锁的获取顺序。 |

#### 计划与任务的关联契约

- **关联。** 任务首次提交时一同写入内部 `planRef = { planId, nodeId, attemptNo, intentId }`。计划记录当前绑定的 `threadId`。普通 MCP 派发调用仅由既有参数构建，内部关联由受信的宿主入口生成。
- **提交与对账。** 计划先登记节点尝试，再发起任务派发。任务侧在创建工作树前持久关联派发尝试与预分配的 `threadId`。恢复时按 `planRef` 找到任务就绑定并读取真实结果，包括 bootstrap 失败。计划按任务应用层提供的确认结果处理已创建、明确未产生剩余副作用、执行中和证据不明四种情况。超时触发对账。
- **写入责任。** 计划拥有节点状态、依赖和计划预算。任务拥有 run、轮次、会话、重试、批准 SHA、Git 交付与归档事实。计划面板从关联任务读取 `wait_decision`，合入冲突等决策由用户经现有任务控制入口提交。
- **恢复后推进。** 任务变更通知只是唤醒信号。宿主启动和周期对账均从账本重新读取；计划重新判断节点结果和依赖，PM 从就绪节点中决定下一批派发。

#### 实施顺序

1. 收口任务查询与现有 MCP 工具背后的操作用例，先让普通任务通过 MCP 和 VS Code 共用。保留入口权限、生命周期、账本与 Git 协议的现有生效边界。
2. 增加独立计划编排层与宿主内部关联接口。用可重放意图验证计划派发、稳定失败、用户决策等待，以及宿主中断后的任务绑定。
3. 接入计划面板和 PM MCP 工具。用现有策略、边界和集成测试覆盖单任务路径，再通过 mock Agent 与扩展宿主测试验证计划路径。阶段执行器与平台文件的目录搬迁可在接口稳定后独立推进。

具体工作包、前置依赖和三人排期见 [2.10 工作拆分与并行安排](#210-工作拆分与并行安排)。

计划格式、工具及重试映射见 [计划任务与 Plan PM 设计](docs/PLAN_PM_DESIGN.md)。Workspace PM 的只读顾问能力单独定义，可复用任务查询接口。见 [Workspace Project Manager 设计](docs/WORKSPACE_PROJECT_MANAGER_DESIGN.md)。

### 2.10 工作拆分与并行安排

以下按完整分层和首版计划能力估算，包含每项自身的验证。共 **18 项，每项 3–4 人天，合计 64 人天**。最后一项负责跨层验收。真实 CLI 的验证以可用的环境和已确认的权限能力为前提。生产停机切换和存量任务收尾单独安排。

| 编号 | 工作包 | 交付与验收 | 人天 | 前置 |
|---|---|---|---:|---|
| 01 | 任务查询 | 提取任务列表、详情、摘要、日志分页和任务变更通知，接入现有任务 UI。用查询回归覆盖历史截断、归档和 Token 汇总。MCP 接线归 03。 | 3 | — |
| 02 | 任务操作用例 | 收口派发、审阅、暂停、恢复、重试和改派的调用入口。验证操作主体、现有审批与错误语义。MCP 接线归 03。 | 4 | — |
| 03 | MCP 与宿主装配 | 把 01、02 接入现有工具和扩展宿主，保留工具契约、轮询抑制和常驻宿主独有的 run 启动权。验证 stdio、启动准入和空闲构建切换。 | 3 | 01、02 |
| 04 | 任务领域规则 | 提取任务、轮次及 run 的准入规则与执行结果分类，`types.ts` 保持现有调用可用。用策略测试覆盖旧记录以及裁决归属。 | 3 | — |
| 05 | 账本适配器 | 从 `TaskStore` 提取记录解码与文件持久化，保留 revision、墓碑、受保护清理及 11 引入的计划关联。验证真实文件原子替换和陈旧副本写入。 | 3 | 04、11 |
| 06 | 开发与审阅阶段 | 提取 develop、bootstrap、review 的阶段适配。控制器统一管理预算与结算。验证专用会话、同轮返修、过期回调和阶段交接。 | 4 | 04 |
| 07 | 合入执行阶段 | 提取 merge 阶段适配并接入 08 的交付能力，保留控制器对 run、暂停、恢复及真实退出后的结算。验证合入中止后续跑及陈旧结果拒绝。 | 3 | 06、08 |
| 08 | Git 事务边界 | 在 `MergeCoordinator` 内分理候选验证、共享落地和恢复。验证目标锁与仓库锁的现行语义、stash 恢复及子树未退出时的隔离。 | 4 | — |
| 09 | CLI 与辅助执行 | 提取现有 CLI 命令、输出与会话适配的共用部分，给 PM 提供计划专属的辅助执行入口。用受控进程验证现有任务调用和辅助运行。 | 4 | — |
| 10 | 计划核心 | 实现 YAML 导入、DAG 校验、计划快照、短写锁和 revision，定义计划查询与意图输入。验证非法计划、依赖和计划存储重载。 | 4 | — |
| 11 | 任务侧计划关联 | 在任务用例中持久关联派发尝试与预分配的 `threadId`，首次落账写 `planRef`，并提供对账查询。故障注入覆盖 worktree 已创建、账本已写入和 bootstrap 失败三个窗口。 | 4 | 02 |
| 12 | 计划调度与对账 | 消费派发意图，检查依赖、并发水位和互斥组，基于任务账本推进节点。验证重复提交、重启恢复、已交付结果和证据不明时的保留。 | 4 | 10、11 |
| 13 | 计划失败处理与用户控制 | 接入稳定失败判断、重试、改派、替换和预算，落实暂停、取消计划与在途任务的关系。验证 `wait_decision` 由用户通过现有任务用例处理。 | 4 | 12 |
| 14 | Plan PM 运行 | 实现计划专属 PM 会话、单飞、事件游标、turn token 和会话恢复。验证重复唤醒、旧 token、宿主重启和辅助进程退出。 | 4 | 09、10 |
| 15 | 计划 MCP 工具 | 接入 `plan_*` 的查询、意图和凭证校验，限制 Plan PM 的任务工具范围。验证跨计划请求、过期凭证及既有 MCP 工具行为。 | 3 | 03、12、14 |
| 16 | 计划面板 | 接入导入预览、节点看板、任务详情跳转、计划控制和 PM 对话。通过计划查询及意图接口验证 PM 离线时的展示和操作。 | 4 | 12、14 |
| 17 | 四端能力核验 | 逐端核验 PM 模式的权限限制、原生续聊和 MCP 凭证。对每端记录已验证能力或具体阻塞项。 | 3 | 15 |
| 18 | 构建与联合验收 | 检查 MCP 构建指纹、worker 与 Windows helper 产物和 VSIX。执行普通任务、计划 DAG、派发故障恢复，以及相关跨进程 Git 回归。 | 3 | 05、07、13、16、17 |

#### 并行与合并顺序

- **可以直接并行。** 01、02、04、08、09、10 可按各自接口开工。06 提取开发和审阅阶段时，08 可以独立整理 Git 事务。计划链路 10–16 可与执行及 Git 重构并行，靠现有任务应用接口集成。
- **共享文件按顺序接线。** 01、02 先写各自用例和测试，03 统一修改 `mcp-server.ts` 和 `extension.ts`，15 在此基础上增加计划工具。04 与 11 涉及 `types.ts`，其改动顺序合入；11 的 `TaskStore` 写入契约先落地，05 随后拆存储。06 先改 `ExecutionController` 的 develop/review，07 再接 merge。09 负责通用 CLI 执行，14 在计划目录实现 PM 生命周期。
- **依赖链决定最快完成时间。** 02 → 11 → 12 → 15 → 17 → 18 合计 **21 个工作日**。三人按下表排可在约 **24 个工作日**完成实现与验收，考虑联调和环境等待，计划为 **5–6 周**。

下表为按工作日编号的可行排法。空档可用于检视、联调和确认真实 CLI 环境。

| 人员 | 工作包与工作日 |
|---|---|
| A | 02（第 1–4 天）→ 11（第 5–8 天）→ 12（第 9–12 天）→ 13（第 13–16 天）→ 16（第 17–20 天）→ 18（第 22–24 天） |
| B | 09（第 1–4 天）→ 03（第 5–7 天）→ 14（第 8–11 天）→ 04（第 12–14 天）→ 06（第 15–18 天）→ 17（第 19–21 天） |
| C | 01（第 1–3 天）→ 10（第 4–7 天）→ 08（第 8–11 天）→ 15（第 13–15 天）→ 05（第 16–18 天）→ 07（第 19–21 天） |

开发和验收使用独立 worktree、构建产物、测试账本和测试 Git 仓库。生产在途任务由当前宿主继续处理。执行或合入锁协议涉及生产切换时，按既有停机预检和正式切换流程处理。

---

---

## 3. 核心业务流程与交互时序

### 3.1 初始下发与异步回调流程 (Initial Dispatch & Callback)

```mermaid
sequenceDiagram
    autonumber
    actor User as 开发者
    participant Caller as 发起方 Agent A (如 Antigravity)
    participant Bridge as VSCode 插件桥 (Bridge MCP)
    participant Store as 任务存储 (TaskStore)
    participant Receiver as 接收方 Agent B (如 Codex)

    Caller->>Bridge: 1. dispatch_task(target="codex", title="重构 TCP 编解码", prompt="...")
    Note over Bridge: 自动生成 threadId = thread_01<br/>生成 receiverSessionId = rollout-uuid<br/>记录 callerSessionId
    Bridge->>Store: 2. 初始化线程，状态标记 RUNNING (Round 1)
    Bridge-->>Caller: 3. 立即响应: { status: "DISPATCHED", threadId: "thread_01" }
    Note over Caller: A 结束当前对话回合！<br/>向用户报告：“任务已委派给 Codex，待完成后唤醒继续”

    Bridge->>Receiver: 4. 后台拉起 codex exec "<prompt>" (含 skip-danger 参数)
    Receiver->>Store: 5. 流式追加输出与进度
    Receiver-->>Bridge: 6. 进程正常结束退出
    Bridge->>Store: 7. 更新状态为 WAITING_REVIEW，更新摘要

    Note over Bridge,Caller: 8. 执行主动回调唤醒 (Callback Notification)
    Bridge->>Caller: 触发 agy --conversation {callerSessionId} -p "[回调通知] Codex 已完成第1轮任务..."
    Note over Caller: A 重新被激活，读取 B 的产出并审查！
```

### 3.2 同会话多轮返修流程 (Multi-Turn Rework Loop)

```mermaid
sequenceDiagram
    autonumber
    participant Caller as 发起方 Agent A
    participant Bridge as VSCode 插件桥
    participant Store as 任务存储
    participant Receiver as 接收方 Agent B (保持同一会话)

    Note over Caller: A 审查代码后发现测试未通过
    Caller->>Bridge: 1. request_rework(threadId="thread_01", feedback="发现2处边界空指针，请修复并在单测中覆盖")
    Bridge->>Store: 2. 更新线程状态 REWORKING (Round 2)，追加 A 的返修意见
    Bridge-->>Caller: 3. 立即响应: { status: "REWORK_DISPATCHED", round: 2 }
    Note over Caller: A 再次释放当前回合等待

    Bridge->>Receiver: 4. codex exec resume {receiverSessionId} "[返修 Round 2] A 意见: ..."
    Note over Receiver: B 在同一个原生会话中继续工作，<br/>保留上下文与先前已修改的文件
    Receiver-->>Bridge: 5. 进程执行完毕，输出修正结果
    Bridge->>Store: 6. 更新状态为 WAITING_REVIEW (Round 2 完成)

    Bridge->>Caller: 7. 回调唤醒 A 审查第 2 轮改动
    Note over Caller: A 再次审查改动，确认通过
    Caller->>Bridge: 8. approve_task(threadId="thread_01", remarks="验证通过，准予合并")
    Bridge->>Store: 9. 状态流转为 COMPLETED，归档该任务
```

---

## 四、数据契约与存储规格 (保留 1000 条)

### 4.1 数据模型定义 (`DelegationThread`)

```typescript
export type AgentId = 'antigravity' | 'claude_code' | 'codex' | 'deepseek_harness';
export type ThreadStatus = 'queued' | 'running' | 'reviewing' | 'merging' | 'wait_decision' | 'paused' | 'completed' | 'failed';

export type RoundStatus = 'running' | 'paused' | 'completed' | 'failed';
export type InterruptionKind = 'paused' | 'stopped' | 'deleted' | 'timeout' | 'watchdog' | 'error';

export interface TaskInterruption {
  kind: InterruptionKind;
  reason: string;
  at: string; // ISO8601
  by?: string; // user / agent / supervisor / watchdog
}

export interface DelegationThread {
  threadId: string; // 唯一任务线程ID, e.g. "thread_20261016_163000_a7f9"
  title: string; // 任务简短标题, e.g. "修复 TCP 游标错位"
  initiatorAgent: AgentId; // 发起方 A
  targetAgent: AgentId; // 执行方 B
  status: ThreadStatus; // 线程生命周期状态
  currentRound: number; // 当前轮次 (1: 初次, 2+: 返修第N轮)
  createdAt: string; // ISO8601 创建时间戳
  updatedAt: string; // ISO8601 最近更新时间戳

  // 原生会话标识绑定 (关键: 支持在同一会话中持续 resume)
  receiverSessionId: string; // 目标 Agent 原生会话 ID
  receiverSessionCaptured?: boolean; // 是否已捕获真实原生会话（决定暂停恢复能否续聊）
  callerSessionId?: string; // 发起方会话 ID (用于回调定位)
  workspace: TaskWorkspaceBinding; // 空间身份、根目录、来源与 executionPath

  // 模型路由 (任务列表/详情/MCP 响应都展示两端)
  initiatorModel?: string; // 发送方模型 (显式 > 环境提示 > 下发者配置默认 > 接收者配置默认)
  initiatorModelSource?: 'explicit' | 'env' | 'sender-configured' | 'configured' | 'none';
  targetModel?: string; // 接收方模型 (显式 model > 接收方配置默认), 返修/重试沿用

  // 中断追溯
  interruption?: TaskInterruption; // 最近一次暂停/停止/超时
  interruptions?: TaskInterruption[]; // 完整中断历史

  // 列表快速摘要 (用于侧边栏直接展示)
  summary: {
    lastPromptSnippet: string; // A 最近一次发言简述 (前 100 字符)
    lastOutputSnippet: string; // B 最近一次回复简述 (前 150 字符)
    totalDurationMs: number; // 累计耗时 (毫秒)
  };

  // 完整多轮交互历史 (点开详情时展示)
  rounds: DelegationRound[];
}

export interface DelegationRound {
  round: number; // 轮次编号: 1, 2, 3...（严格单调递增；同一任务任一时刻最多一个轮次为 running）
  type: 'initial' | 'rework' | 'approval';
  prompt: string; // A 在此轮下发的任务说明或返修意见
  output?: string; // B 在此轮产出的回复正文与修改描述
  error?: string; // 若执行失败，记录错误信息
  durationMs: number; // 该单轮执行耗时
  status: 'running' | 'paused' | 'completed' | 'failed';
  timestamp: string; // 该轮触发时间
  interruption?: TaskInterruption; // 该轮被暂停/中断的原因
}
```

`failed` carries `failure.stage` (`bootstrap`, `execution`, `review`, or `merge`) and a monotonic `failureRevision`. Legacy ledger statuses and the deprecated `review_failed` / `merge_failed` filter inputs are normalized on read. Only `retry_merge` can restart a merge failure; unmerged results remain protected from archival and capacity eviction. See [FAILED_STATE_UNIFICATION_DESIGN.md](docs/FAILED_STATE_UNIFICATION_DESIGN.md).

开发、检视、合并共用运行记录、活动时间预算和自动重试策略的后续方案见 [统一执行设计](docs/UNIFIED_EXECUTION_LIFECYCLE_DESIGN.md)。该文为待实现设计，不改变本节已实现行为。

### 4.2 1000 条容量控制与磁盘持久化规则

1. **物理路径**：`~/.agent-mesh-bridge/delegation_threads.json`。
2. **容量策略**：超过 1,000 条时仅淘汰已安全收口的任务；未合入成果不可淘汰。没有安全候选时拒绝新任务并给出明确错误。
3. **原子写入**：使用 `fs.writeFileSync` 写入临时文件后执行原子重命名，防止多进程或多窗口写入竞争。
4. **变动监听**：VSCode 扩展宿主采用 `fs.watchFile`（1秒防抖轮询），一旦磁盘数据变化即触发侧边栏 UI 响应刷新。

---

## 五、全自动无人值守执行规范 (`skip-danger`)

针对四端 Agent，制定统一的免交互、提权与防挂起命令行矩阵：

| 目标 Agent                 | 命令行执行模板                                                                                                                                               | 关键安全与免交互参数说明                                                                                                                                                                                 |
| :------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **OpenAI Codex**           | `codex.exe --ask-for-approval never exec "<prompt>" --dangerously-bypass-approvals-and-sandbox --dangerously-bypass-hook-trust --skip-git-repo-check --json` | • `--ask-for-approval` 是**全局参数，必须在 `exec` 之前**；放在子命令后会被 CLI 判为 `unexpected argument` 并导致派发任务直接失败<br/>• `--dangerously-bypass-approvals-and-sandbox`：绕过命令执行确认<br/>• `--skip-git-repo-check`：允许非 Git 或有未提交改动的目录 |
| **Codex (返修续聊)**       | `codex.exe --ask-for-approval never exec resume <receiverSessionId> "<feedback>" --dangerously-bypass-approvals-and-sandbox --dangerously-bypass-hook-trust --skip-git-repo-check --json` | 继承上一次的 thread/session 会话上下文继续执行，并保持同样的权限旁路                                                                                                                                       |
| **Claude Code**            | `cmd.exe /c "claude.cmd" -p "<prompt>" --session-id <uuid> -n "<title>" --permission-mode bypassPermissions --output-format json`                            | • `--permission-mode bypassPermissions`：跳过所有权限确认<br/>• `-p`：非交互式管道模式<br/>• `--session-id`：指定会话以供后续 resume                                                                     |
| **Claude (返修续聊)**      | `cmd.exe /c "claude.cmd" -p "<feedback>" --resume <receiverSessionId> --permission-mode bypassPermissions --output-format json`                              | 利用 `--resume` 原生参数在原对话中执行返修                                                                                                                                                               |
| **Antigravity**            | `agy.exe -p "<prompt>" --dangerously-skip-permissions --mode accept-edits --output-format stream-json`                                                       | • `--output-format stream-json`：流式输出防止看门狗误杀，并在首行获取原生 conversation_id<br/>• `--dangerously-skip-permissions`：自动同意所有工具调用<br/>• `--mode accept-edits`：自动接受代码编辑改动 |
| **Antigravity (返修续聊)** | `agy.exe --conversation <receiverSessionId> -p "<feedback>" --dangerously-skip-permissions --mode accept-edits --output-format stream-json`                  | 自动在原有 conversation 中追加回合，流式传输降低静默看门狗误杀风险（默认阈值 10 分钟）                                                                                                                    |
| **DeepSeek Harness**       | `<安装根>/DeepSeek Harness.exe --expose-internals <cli.js> headless --json "<prompt>"`（注入 `ELECTRON_RUN_AS_NODE=1`、`DSH_PERMISSION_MODE=danger-full-access`） | • `headless --json`：单次任务跑完即退出，输出 NDJSON 事件流<br/>• 首个 `{"type":"session"}` 事件回传原生 `sessionId`<br/>• 首轮**不传** `--session-id`（该参数只用于接管已存在会话）<br/>• `DSH_PERMISSION_MODE=danger-full-access` 同时把 sandbox 设为 full-access、approval 设为 `never`<br/>• `stdin.end()` 立即关闭，杜绝交互挂起 |
| **DSH (返修续聊)**         | `<安装根>/DeepSeek Harness.exe --expose-internals <cli.js> headless --json --session-id <receiverSessionId> "<feedback>"`（同样注入 `DSH_PERMISSION_MODE=danger-full-access`） | 以 `--session-id` 接管原生 Session 继续执行；未知 id 会直接报错，因此必须使用首轮回填的真实 id                                                                                                          |

### 进程防护机制：

- **`child.stdin.end()`**：进程启动后立即关闭标准输入流，若 CLI 尝试等待用户交互键盘输入将立即退回或报错，防止永久假死。
- **环境变量注入**：
  `CI=1`, `NON_INTERACTIVE=true`, `FORCE_COLOR=0`, `TERM=dumb`, `DEBIAN_FRONTEND=noninteractive`。
- **静默看门狗**：若子进程连续 **10 分钟**无任何 stdout/stderr 输出且仍在运行，触发告警或强制 kill，避免死循环；可通过 `RunOptions.silenceTimeoutMs` 按任务覆盖。静默时长按「扣除主机挂起后的活跃时间」计算（`HostSuspensionGuard`），机器休眠/合盖苏醒后不会立刻误杀仍在正常工作的子进程。
- **单轮总超时**：默认放宽至 2 小时（120 分钟 / 7,200 秒）的**活跃运行时间**，支持配置项 `agentMeshBridge.taskTimeoutMinutes` 自定义，充分满足超大型代码重构与多文件自动化开发需求；主机挂起时间不计入预算。

---

## 六、对外提供的标准 MCP 工具清单

插件随附的 Stdio MCP 服务器（`bin/agent-bridge-mcp.cjs`）向四端 Agent 暴露以下核心能力：

### 1. `dispatch_task`（异步下发初始任务）

- **功能**：由 A 向 B 发起全新任务，创建任务线程并立即返回。
- **参数**：
  - `targetAgent` (string, 可选): `'default' | 'codex' | 'claude_code' | 'antigravity' | 'deepseek_harness'`（默认 `'default'`）
  - `title` (string, 必填): 任务名称简述（10–30字）
  - `prompt` (string, 必填): 具体任务要求、目标与约束
  - `callerSessionId` (string, 可选): A 当前会话 ID（用于完成时唤醒）
  - `workspaceRoot` / `workspaceId` (string, 可选): 本地绝对根目录或已注册空间 ID；未提供时仅使用已绑定连接上下文。
- **返回值**：`{ threadId, status: "DISPATCHED", message: "Task started in background. Conclude your turn and await callback." }`

### 2. `request_rework`（要求在同一会话中返修）

- **功能**：A 对 B 的某轮结果不满意，向同一个会话下发返修意见。
- **参数**：
  - `threadId` (string, 必填): 原任务线程 ID
  - `feedback` (string, 必填): 具体的返修意见、缺陷描述或补充要求
- **返回值**：`{ threadId, round, status: "REWORK_DISPATCHED", message: "Rework dispatched to the same session. Await callback." }`

### 3. `approve_task`（验收通过，终结任务）

- **功能**：A 确认 B 的工作已达到验收标准，关闭任务线程。
- **参数**：
  - `threadId` (string, 必填): 任务线程 ID
  - `remarks` (string, 可选): 最终总结或确认信息
- **返回值**：`{ threadId, status: "COMPLETED", message: "Task approved and archived." }`

### 3.1 `pause_task` / `resume_task` / `retry_task` / `delete_task`（暂停、恢复、重试、删除）

- **`pause_task(threadId, reason)`**：终止运行中的 Agent 进程，轮次标记 `paused`，记录中断原因；排队中的任务只标记暂停。
- **`resume_task(threadId)`**：恢复暂停轮次；已捕获原生会话时续聊，否则以初始轮重新执行。
- **`retry_task(threadId)`**：原地重跑失败轮——复用同一轮号、同一 prompt、同一原生会话，不追加新轮次。调用者想「把原任务再做一遍」时用它；把原始 prompt 原样传给 `request_rework` 会在账本里留下两条指令完全相同的轮次（`repeatOfRound` 会标记这种重复）。
- **`delete_task(threadId, reason)`**：先终止进程，再移除账本条目；原因写入 `deleted_tasks.log` 墓碑日志。随后尽力清理接收方原生对话（Claude/Codex/Antigravity/DSH），找不到对话不报错，失败只记录在墓碑的 `nativeSessions` 字段；调用方会话不清理。
- 失败回调：轮次进入 `failed` 时，`CallbackManager.notifyReviewerOfFailure()` 会唤醒调用方并给出上述处置选项；同一轮只通知一次（`thread.failureNotifications`），每个任务最多 3 次，`paused`/`stopped` 等用户主动中断不通知。
- 四者均为控制面操作，接收方进程不能对自己正在执行的任务调用。
- 失败轮若仍持有已捕获的原生会话，`AutonomousRunner` 的进程内重试（网络抖动）会**续聊该会话**，而不是另开一个新会话重做整件事。

### 4. `list_recent_tasks`（查询历史任务列表）

- **功能**：检索最近的委派任务列表（上限 1000 条）。
- **参数**：
  - `limit` (number, 可选): 默认 20，最大 1000
  - `statusFilter` (string, 可选): `'all' | 'active' | 'queued' | 'running' | 'reviewing' | 'merging' | 'wait_decision' | 'paused' | 'completed' | 'failed'`。旧输入别名 `'reworking'` 筛选运行中的返修，`'review_failed'` / `'merge_failed'` 分别筛选失败的检视 / 合并阶段；返回状态均为新值。
- **返回值**：包含 `threadId, title, initiatorAgent, targetAgent, status, currentRound, summary` 的对象数组。

### 5. `get_thread_details`（查看单条任务完整交互历史）

- **功能**：拉取某任务全部轮次的详细 Prompt 与 Output。
- **参数**：
  - `threadId` (string, 必填): 任务线程 ID
- **返回值**：完整的 `DelegationThread` 对象。

### 6. `invoke_agent`（同步阻塞调用，保留轻量级即时使用）

- **功能**：适合 30 秒内的即时问答或小型代码片段审查。

---

## 七、VSCode 插件 UI 呈现与用户体验

### 1. 侧边栏任务中心 (`Agent Mesh Hub`)

VSCode 左侧活动栏新增专属图标，展开后显示两组视图：

- **活跃与待验收任务 (Active & In-Review)**：
  - 以徽章显示发起方与接收方：`[Anti ➔ Codex]`
  - 显示轮次与状态：`🟡 修复 TCP 游标错位 (第 2 轮返修中)`
  - 两者对话最近一条摘要：
    - _A: "第48行断言在重连时仍会触发空指针，请补充边界判断"_
    - _B: "正在运行回归测试并重新构建..."_
- **历史归档列表 (Recent 1,000 Tasks)**：
  - 支持关键字搜索（支持按标题、发起方、接收方检索）
  - 显示完成时间与总轮次（例如：`🟢 共 3 轮返修完成 · 耗时 2m15s`）

### 2. 详情交互抽屉 (Task Detail Webview)

双击任务列表中的任意一项，在编辑器区域打开丰富的交互面板：

- **顶部信息条**：展示 `Thread ID`、双方 Agent 标识、原生会话 ID、当前轮次。
- **操作快捷键**：
  - 【在终端中接管原生会话】（自动拼接 `codex resume`、`claude -r` 或 `dsh tui --resume` 指令）
  - 【人工介入追加返修意见】（允许人工在 UI 界面输入 prompt 直接唤醒 B）
  - 【一键标记通过 (Approve)】
- **多轮交互时间轴**：按 Round 1、Round 2、Round 3 分卡片渲染，支持 Markdown 渲染、语法高亮与 Git Diff 视图。

### 3. 状态栏活动 Agent 切换器 (Status Bar)

右下角常驻状态栏按钮：

- `$(hubot) Agent Bridge: Codex (Auto)`
- 点击弹出快速选择框：
  - `Auto-Detect (Current: OpenAI Codex)`
  - `Force: Google Antigravity`
  - `Force: Anthropic Claude Code`
  - `Force: OpenAI Codex`
  - `Force: DeepSeek Harness`

---

## 八、目录结构与工程落地蓝图

```text
D:\agent_bridge\
├── package.json                   # VSCode 扩展配置 (含 commands, views, settings)
├── tsconfig.json                  # TypeScript 编译配置
├── DESIGN.md                      # 本设计架构规范全文
├── AGENTS.md                      # Agent 运行与开发指南 (开发本插件的规则)
├── bin\
│   └── agent-bridge-mcp.cjs       # 独立的 Stdio MCP 服务入口
├── src\
│   ├── extension.ts               # VSCode 扩展组合根与生命周期管理
│   ├── bridge\
│   │   ├── types.ts               # DelegationThread, AgentId, Round 等类型定义
│   │   ├── active-agent-resolver.ts# 默认 Agent 探测与选路算法
│   │   ├── task-execution-registry.ts # 非互斥执行登记与 child PID 定向恢复
│   │   ├── git-probe.ts           # 轮次改动测量 (git status 前后快照 -> round.touchedFiles)
│   │   ├── cancellation-registry.ts# 跨进程暂停/删除信号
│   │   ├── task-role-lock.ts      # 单任务 reviewer/developer 角色锁
│   │   ├── task-control.ts        # 暂停/删除控制面与删除墓碑
│   │   ├── native-session-cleanup.ts# 删除任务时尽力清理接收方原生对话
│   │   ├── queue-drainer.ts       # 无 supervisor 时的候选扫描与启动
│   │   ├── async-dispatcher.ts    # 异步非阻塞任务派发器
│   │   ├── rework-controller.ts   # 同会话多轮返修控制器
│   │   ├── autonomous-runner.ts   # 跨平台 skip-danger 进程执行器
│   │   ├── callback-manager.ts    # 回调唤醒引擎 (Codex/Claude/Anti/DSH 适配)
│   │   ├── task-store.ts          # 1000 条账本与未合入成果保护
│   │   ├── agent-detector.ts      # 本地可执行文件与环境探测
│   │   ├── deepseek-harness.ts    # DSH 专属接入面 (安装探测/headless 契约/原生会话/MCP patch)
│   │   └── mcp-server.ts          # MCP JSON-RPC 协议解析与工具分发
│   ├── config\
│   │   └── config-sync.ts         # 自动向 ~/.gemini, ~/.claude, ~/.codex, ~/.dsh 注入配置
│   └── ui\
│       ├── task-tree-provider.ts  # 侧边栏 1000 条任务树视图
│       ├── detail-panel.ts        # 任务详情与多轮时间轴 Webview
│       └── status-bar.ts          # 状态栏当前 Agent 切换器
└── resources\
    └── bridge-icon.svg            # 插件品牌图标
```
## 原生会话压缩 v2

原生会话压缩是独立于账本 v1 的版本化能力，必须保持原 thread/session/worktree/model 路由并通过原生控制面完成；不能通过改写原生文件、摘要 prompt 或新会话实现。实现与认证要求见 [docs/NATIVE_SESSION_COMPACTION_DESIGN.md](docs/NATIVE_SESSION_COMPACTION_DESIGN.md)。适配未按 executable/version/provider 认证时保持 `needs_validation`，Bridge 自动维护默认关闭。

## Repository/ref merge lock domains (2026-12-01)

The single mesh-wide Git integration lock is replaced by two scopes for the new protocol. The target lock key is Git-verified canonical `git common dir` plus the task's dispatch-pinned full local `deliveryTarget.ref`; the ref spelling must exactly match Git's `for-each-ref` inventory. On Windows files storage, the bridge also detects case-equivalent packed/loose refs that resolve to one case-insensitive loose write path and refuses the ambiguous target at dispatch, merge admission and CAS. If directory case behavior is unknown, the conflicting target fails closed. Exact distinct refs on case-sensitive backends and directories retain distinct keys. The repository identity is never the worktree or checkout path. A separate repository mutation lock protects checkout landing/synchronization, `refs/stash` and its reflog, restoration/recovery, and conflicting deletion or cleanup. Paths are hashed into `<bridge-home>/merge-locks/target/` and `merge-locks/repository/` respectively. Different repositories can progress concurrently; different refs in one repository can prepare and validate concurrently; the same repository/ref serializes target reread, approved SHA validation, combined validation, CAS and transaction settlement.

The lock acquisition order is run/role admission → target lock → repository mutation lock. Lock waits hold no task short-write lock. Owner/channel, helper, Windows Job/POSIX child tracking, release proof, shutdown recovery and deletion records must identify the same lock path and durable run. A busy or unverifiable lock domain quarantines that candidate while scheduling continues for independent candidates. Never infer an identity for a historical record missing `deliveryTarget`.

With no cutover gate, v1 entrypoints continue to hold the old `merge.lock` for the complete operation. Scoped admission is explicitly enabled by `agent-bridge-preflight --enable-merge-lock-protocol` only after full read-only shutdown preflight, verified component protocol/version consistency, and drained old owner/helper/subtree, transaction and stash evidence. Every participating process must also set `MESH_MERGE_LOCK_PROTOCOL=repo-ref-v1`; a present gate with a missing/invalid process opt-in blocks merge and Git cleanup. Old binaries do not read the gate, so production cutover still requires stopping and draining the complete old runtime before enabling it. A missing, unreadable, active or unverifiable old lock/transaction blocks cutover. Existing task/session/artifact/worktree/branch/execution-version records remain unchanged; isolated implementation and testing do not imply production cutover.
