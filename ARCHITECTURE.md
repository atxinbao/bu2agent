# bu2agent 架构：个人 Glean + PA 执行层

- 方向（2026-12-15 已拍板）：Mac 个人版 Glean（Personal Context Layer）+ PA 执行层。第一性原理、领域模型、长期执行、恢复与路线图见 [`PA-ARCHITECTURE.md`](PA-ARCHITECTURE.md)；本文件只负责客户端结构、crate 划分、传输、契约与平台隔离。
- 两层关系：**PA-ARCHITECTURE.md 是执行层**（Goal / Workspace / Task / Execution / Effect / Inbox / Approval 状态机、D1 单一账本），**本文件是结构层**（代码长什么样、谁依赖谁、数据怎么流、平台怎么隔离）。执行层的语义（状态机、审批绑定、Effect 生命周期）不由本文件改写；结构层的改动（分 crate、拆文件、换依赖）不得改变执行层语义。
- Muse 的作用：客户端结构、统一 Gateway、工具、审批、连接器与系统能力的逆向参考；不把未知的 Muse 服务端 schema、鉴权或 Tool 语义写成已实现等价。真实 Muse 服务端等价不是当前产品目标。
- 实现路线：Rust workspace（同一套 Rust 代码覆盖 macOS / Linux / Windows）+ TypeScript 前端；R0–R6 按重构草稿串行推进，一批一推。
- 语言：本文使用 zh-CN。

## 1. 产品形态（R4 才见得到，R0–R3 是地基）

Mac 个人版 Glean v1（R4）：一个全局搜索框（邮件/备注/iMessage/日历/通讯录，证据溯源 + 深链接）+ 今日战情流（下一场会议卡、遗漏承诺雷达、MCP 卡），安装后 180 秒内可见。R0/R1 是地基，不是产品。

搜索深度分三层：R0 之前只有明文字段（主题/发件人/标题/姓名/电话/邮箱，邮件与备注正文只存 hash）；R1 加本地全文检索（邮件/备注正文进本地 `source_payloads`，Q-R-11 已批，仅本地）；R2/R3 加向量检索与实体统一。

入口型产品（Q-R-12 已定）：首批用户是亲手交付的技术创始人/CTO/负责人（用户本人是 0 号种子用户）；入口产品是遗漏承诺雷达 + 会议战情卡（雷达打差异化 + 审批写回护城河，会议卡是高频锚点，R5 优先的 MCP 卡是 R4 首屏第三张卡）。定价未定。

## 2. Crate 划分（R0 落地）

```text
crates/bu2-contract        共享契约（R0 只有 PrivacyScope；大契约按需抽，不预写）
crates/bu2-agent-runtime   治理运行时：approval_store / effect_store / binding_store /
                           operation_binding / process（WorkerRunRow、进程组原语）
crates/bu2-storage-graph   单文件 SQLite 存储与图谱表：sqlite_store（已拆分子模块）
                           + memory/plan/swarm/mail_owner/policy/execution/chat/code_search/
                           feed/location/node/peer/project/session/space/task/patch/voice/worktree_store
crates/bu2-model-router    模型驱动与流式 plumbing：deepseek / model_store / sse
crates/bu2-connectors      源连接器：mail/notes/contacts/imessage/calendar/device/location
                           + 各 sync/send、mailbox_store、calendar_store、source_registry
crates/bu2-mcp             Local MCP Server 与 bu2-mcp-server sidecar：stdio 传输、
                           5 个只读工具（search / entity_search / entity_get / memory_list / memory_read）
                           + 6 个审批门控写工具（reminders_set_completed / reminders_create / calendar_create / memory_save / memory_deactivate / commitments_confirm）
services/mock-gateway      剩余编排：server（已拆子模块）、24 个 routes_*.rs、loop_engine、
                           task_runner（已拆子模块）、worker、wake_driver、evidence、
                           memory_context、stream_store、gateway_lock、lib、main
apps/desktop               Rust 客户端壳（Tauri 桥、gateway、transport、密钥库抽象）
apps/web                   TypeScript 前端（Domain Store）
apps/shell                 Tauri 壳（独立 workspace，不在主 workspace 内）
```

依赖方向（无环）：

```text
bu2-contract（无依赖）
  ↑
bu2-agent-runtime（serde / serde_json / sha2）
  ↑
bu2-storage-graph（rusqlite bundled / serde / serde_json + agent-runtime）
  ↑                ↑
bu2-model-router ──┘   （+ reqwest rustls-tls / tokio / agent-desktop）
  ↑
bu2-connectors（+ rusqlite / agent-desktop / eventkit 仅 macOS）
  ↑
bu2-mcp（+ bu2-contract / bu2-agent-runtime / bu2-storage-graph / bu2-connectors / rmcp）
  ↑
services/mock-gateway（axum / reqwest / rusqlite / tokio / tower-http / image
                        + 全部五个新 crate + agent-desktop + eventkit 仅 macOS）
```

留守 mock-gateway 的模块及原因（见 R0 验证记录 §8）：`loop_engine`、`loop_fault`、`loop_store`、`deepseek_loop`、`worker`（已抽 3 项）、`wake_driver`、`evidence`、`memory_context`、`stream_store`、`gateway_lock`——全部因为依赖 `server::AppState` 或 loop 引擎，跨 crate 会成环或错位；`server`、`task_runner` 拆在 crate 内。

## 3. 分层架构

```text
TS 前端 UI（只展示与触发）
  ↓
TS Domain Store（chat / files / tasks / activity / identity / approvals / settings）
  ↓
Rust↔TS 桥（bridge.rs：白名单 invoke + 类型化事件 + 桥版本 + 错误映射）
  ↓
Rust 客户端壳 apps/desktop/src/
  ├─ shell：窗口、WebView 宿主、生命周期、深链接
  ├─ gateway.rs：连接、健康检查、重连、流式事件、认证状态
  ├─ transport.rs：GatewayTransport trait（Mock / HTTPS / WebSocket / Noise）
  ├─ file_client.rs：/fs/* 分块读写、上传、原始下载、缩略图、401 刷新
  ├─ node.rs：节点注册、命令派发、历史、同步、权限门控、invoke result/ack
  ├─ session.rs：认证等价抽象 + GatewayTargetKey + generation
  ├─ permission.rs：权限快照、预检、降级
  ├─ tools.rs + approval.rs：工具注册、审批状态机、审批前置校验
  ├─ sync.rs：SyncEnvelope 结构
  ├─ platform/：系统差异适配层（WebView 引擎、密钥库、文件根、权限模型、打包）
  └─ observability.rs：脱敏日志、致命错误上报、bug report
  ↓
Mock Gateway（Rust + Axum：状态机 + 审批 + 失败注入 + fixture）
  ↓（后期替换，不改前端与 Store）
真实 Gateway 适配器（HTTPS / WebSocket / Noise，接口不变）
```

硬约束：

- 前端不直接调后端裸接口，不直接调系统能力；系统能力一律走 Rust 桥。
- Domain Store 是前端唯一事实来源；UI 状态不得绕过 Store。
- Transport 只负责发、收、超时、取消、重连，不负责业务语义。
- 业务逻辑、传输、审批前置、文件作用域校验不得按系统分叉；系统差异只允许在 `platform/` 适配层。
- Mock 与真实适配器实现同一契约，替换时前端与 Store 不改代码。

## 4. 核心接口

- `GatewayTargetKey = { vmName, gatewayUrl, vmId?, generation }`：目标切换或 generation 变化后，旧请求、旧 stream、旧 invocation 结果一律丢弃。
- `GatewayRequest = { requestId, method, path, service, noiseOnly, timeoutMs, targetKey, body? }`，其中 service 为 `gateway | daemon | authd | sentinel | vault | noise-only | media`。
- `GatewayResponse = { status, headers（脱敏后）, body, requestId, targetKey }`。
- `SubscriptionRecord = { streamId, sequence, eventType, payload, resumeCursor }`：按 sequence 去重，断线用 resumeCursor 续传，续传失败重新 hydrate。
- `AgentInvocation = { turnId, invocationId, tool, argsSummary（脱敏摘要）, approvalStatus, startedAt, endedAt, resultRef, error }`。
- `UnifiedError = { code, capability?, retryable, userAction, redactedDetail }`，code 枚举见契约 Schema；Rust 原始错误、堆栈、系统路径不得透传到前端或日志。
- `PermissionSnapshot = { capability, systemStatus, scope, source, updatedAt }`。
- 桥命令：`{ action, payload, requestId, bridgeVersion: "1" }`，只允许白名单；桥事件：`{ event, payload, bridgeVersion: "1", requestId?, streamId? }`；桥版本不匹配时启动即明确报错。

## 5. 状态机（执行层语义，详见 PA-ARCHITECTURE.md）

### 5.1 Gateway 连接

```text
idle -> dialing -> transport_ready -> server_confirmed -> active
  ^          |                 |                |
  |          +-> failed -------+----------------+
  +---------------- reconnect(backoff/jitter) --+
```

失败分类：`transport_failed | closed_before_confirm | keepalive_timeout | private_auth_unverified | backend_error | intentional_disconnect`。私有 gateway 未验证时拒绝传输，不降级到不可信传输。

### 5.2 Agent turn

```text
created -> submitted -> thinking -> tool_call_pending
  -> awaiting_approval -> tool_running -> streaming
  -> completed | cancelled | failed
```

流式事件：`delta.message_start | delta.placeholder | delta.text_append | delta.turn_start | delta.agent_status | delta.message_done | message.assistant | stream/apply_event`。取消要贯穿 UI → Store → 桥 → Transport → Mock；取消后不得再写入该 turn 的后续 delta；断线重连不得重复消息。

### 5.3 审批与 Effect

```text
审批：pending -> approved | rejected | edited
Effect：planned -> authorized -> started -> succeeded / failed / unknown
        -> reconciling -> reconciled
```

审批是服务端（Mock）状态，不是 UI 本地变量；未审批的敏感请求在 Mock 侧也必须被拒绝；连接器操作必须先形成显式 scope；审批历史可查，编辑后参数为准。审批绑定的是 `effect_id + input_digest`，Mandate 不是第三类审批。历史行永不删除/修改，只 tombstone。

## 6. 存储与隐私红线

- SQLite 单文件（`gateway.sqlite3`，WAL + synchronous FULL），当前 schema **v28**，前向迁移-only；`db_meta` 存 `db_schema_version`，`PRAGMA user_version` 恒为 0。
- 事件是唯一事实来源：`events` 表 + `fold` 可重建状态表；Inbox/Outbox 在 SQLite store；JSONL 是导出/审计形态，不再是事实来源。
- 隐私脱敏单 choke point：`redact_event_payload`（事件写盘前唯一脱敏点）；验证码明文永不进表/事件/日志/响应/digest 输入，只存 `code_hash`；邮件/备注正文只进本地 `source_payloads`（Q-R-11 已批），永不进事件/日志/未授权出站。
- `PrivacyScope`（`bu2-contract`）：`LocalOnly` 数据永不进云模型与云镜像；`CloudAllowed` 出境也要过脱敏门。
- 同步元数据预留（R1/R2 新表）：TEXT UUID 主键、单调 `updated_at`/`sync_seq`、软失效 tombstone、`privacy_scope`。
- 本仓库任何形式都不跑 `cargo fmt`（裸跑重排 138 文件，带路径跑仍重排 192 文件）。

## 7. 平台隔离与依赖红线

- **rustls-only**：全 workspace 禁 `native-tls` / `openssl`；reqwest 只用 `rustls-tls`。CI 有 grep 门，命中即失败。
- 平台差异只允许在适配层：`eventkit` 仅 `cfg(target_os = "macos")`；macOS 之外编译不带它，网关用 Fake 后端。
- iOS / Android 只有 **check 门**（`cargo check --workspace --target aarch64-apple-ios` / `aarch64-linux-android`），不链接、不打包、不跑测试；移动端不等 R0–R5 跑完不启动（Q-R-02）。
- Shell（Tauri）是独立 workspace，不在主 workspace 内；VM 编译不了 shell，CI 的 shell job 是唯一覆盖。

## 8. 重构批次（R0–R6，串行，一批一推）

| 批 | 内容 | 状态 |
|---|---|---|
| R0 | crate 骨架拆分，零行为改变（本轮） | 已完成 |
| R1 | 统一索引底座 + 跨源搜索（`source_payloads` + `context_chunks` + FTS5 + `/api/search`；jieba-rs 预分词 + unicode61，先跑分词 spike） | 已完成 |
| R2 | 实体对齐 + 双时态边（最小版） | 已完成（DB v27） |
| R3 | 向量混合检索 + 模型路由（fastembed candle `bge-small-zh-v1.5` + 纯 Rust 余弦 / RRF 混合检索，后台向量回填） | 已完成（DB v28） |
| R5 | Local MCP Server（在 R4 之前） | 已扩充至 11 工具（5 读 + 6 审批门控写）；`mcp-config-cli` 支持 `antigravity` / `claude` / `cursor`（macOS 默认注入 `MOCK_DEVICE_BACKEND=eventkit`） |
| R4 | 战情流首页 + 全局热键（Option+Space，可重绑） | 已落地：支持设置页动态重绑/冲突提示与顶栏“快速搜索”兜底按钮；启动+定时静默增量同步、承诺规则 v2、工作台行内可读审批摘要已落地 |
| R6 | 云镜像 + 移动端（另批，单独报批） | 未开始（单独报批） |

Loop 白名单在 R1 加只读 `context.search`（与 `memory.read` 同等治理）。R4 首屏三张卡：会议卡 + 遗漏承诺卡 + MCP 卡。语音转 Codex/Claude Code/Cursor 的终局复用现有 ORC/task_runner/worktree_store/patch_store，不建第二引擎。一人管多组织 = 单用户多项目/业务空间（现有 `space_store`），不是企业 SaaS，不用 Cedar。

## 9. 测试与等价验证策略

- 契约测试：字段、必填、可空、枚举、sequence 去重、generation 失效、审批前置、桥白名单、桥版本不匹配。
- Mock 端到端：聊天主线、文件主线、审批主线。
- 失败矩阵：断线、取消、超时、401、权限拒绝、审批拒绝、旧 generation、目标切换、keepalive 超时、服务端关闭。
- 跨平台冒烟：同一套 Rust 代码与同一套 TS 前端在 macOS / Linux / Windows 上跑通主线。
- 反验收：只有前端动画、Mock 永远成功、取消只关 spinner、旧会话结果混入新会话、权限拒绝显示成功、日志含 secret、把静态路由数当作已对接接口数，一律不算通过。
- 证据口径：本地验证、CI 五项全绿、窗口验收（行为变化时）三者闭环才算关闭；Mac 本地证据按用户汇报记，不把链接当亲手读过。
