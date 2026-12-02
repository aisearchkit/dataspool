# Dataspool 开发路线与阶段收敛规则

本文定义 Dataspool 后续阶段的交付顺序、范围边界和完成标准。它是阶段规划依据；具体实现仍以代码、API 契约和对应运维文档为准。

## 1. 开发治理原则

> 不再为了证明某个基础设施能力而无限增加测试场景。每个阶段都必须有明确的业务交付物、有限的验收条件和结束标准。

执行时遵循以下规则：

1. **业务交付优先**：每个阶段必须交付用户或运维人员可以实际使用、观察或操作的能力，不能仅以新增抽象、协议或测试框架作为阶段成果。
2. **验收范围预先固定**：开始阶段开发前，列出交付物、关键安全/正确性不变量和有限的验收场景。除发现阻断性缺陷外，不在阶段中不断追加相似测试场景。
3. **测试服务于验收**：测试覆盖公开行为、关键状态转换、故障恢复边界和回归风险。相同不变量已有可靠证明时，不为追求测试数量重复建设测试框架。Mock、单元测试和进程级 E2E 必须明确区分，不能互相冒充。
4. **明确结束条件**：所有预先约定的交付物和验收条件通过、文档更新、变更提交并推送后，阶段即结束。非阻断性增强进入后续计划，不得无限留在当前阶段。
5. **控制范围变更**：只有影响数据正确性、安全边界、恢复能力或发布阻断项的问题，才允许扩大当前阶段范围；新增范围必须说明原因、影响和新的结束条件。
6. **避免基础设施自我扩张**：基础设施能力达到业务所需的可靠性后应冻结接口和协议，后续只处理缺陷、兼容性和明确的业务需求。

## 2. Phase 2.9 — 联邦信任与审计安全收尾（已完成并冻结）

### 2.1 阶段目标

已完成现有 Raft 管理的 Auditor Trust Store、审计归档证明和 CA 生命周期之间的安全闭环。Phase 2.9 于 2026-12-02 关闭并冻结；不再扩展 Auditor、Trust Store 或 CA 协议本身。

### 2.2 已交付安全门禁与验收条件

| 安全门禁 | 必须交付的行为 | 验收条件 |
|---|---|---|
| Peer ACK | ACK 必须绑定当前有效的归档验证结果、检查点和对端身份 | 密钥吊销或验证报告失效后，历史签名重放不能重新获得 ACK；拒绝结果由 Raft 状态确定 |
| Retention / Prune | 保留策略启用和审计清理必须依赖有效的双侧归档确认 | 缺少、过期、不匹配或已失效的归档证明时，策略启用和 Prune 均失败关闭；不得删除未获双侧确认覆盖的审计记录 |
| CA Lifecycle | 受保护的 CA 生命周期变更必须检查当前 Raft 信任与归档状态 | 归档证明失效或安全前置条件不满足时，Stage、Activate、Retire 等受保护操作失败关闭，不绕过既有生命周期状态机 |

### 2.3 必须保留的验证范围

- Raft Trust Store 注册、激活、吊销及快照/成员恢复后的状态一致性。
- 两个独立三成员 Raft 集群的进程级故障恢复：真实 Leader 终止、重启、旧快照注入和恢复锚点校验。
- 吊销后历史签名重放，以及 Peer ACK、Retention / Prune、CA Lifecycle 三类拒绝路径。
- 与上述变更相关的 CI 回归。

进程级 E2E 用于证明跨进程、持久化和 Raft 故障边界；单元测试用于覆盖局部状态机分支。不得把模拟测试描述为真实多进程验证。已经通过且未受本次变更影响的场景不需要重复扩展。

### 2.4 明确不在本阶段做的事

- 不新增 Auditor 服务能力、Trust Store 状态、信任协议或 CA 生命周期协议。
- 不为增加测试数量而继续添加相似故障注入场景。
- 不要求配置或连接 AWS、GCP，也不把云端资源验证列为当前阶段验收条件。
- **现有 AWS、GCP 相关代码、配置、依赖、部署文件和文档暂时保留**；本阶段不启用、不删除、不重构，也不要求实际云端验证。未来是否使用由独立需求决定。

### 2.5 阶段结束标准与完成记录

上述三个安全门禁均有明确的拒绝路径和持久化行为证明；约定的进程级 E2E 与相关 CI 通过；运维文档与实际行为一致；代码已提交并推送。**本阶段验收已完成**：

- 密钥吊销后的历史签名重放、Peer ACK、Retention 启用、Prune 和 CA Stage 均由真实 Raft 状态拒绝。
- 两个独立三成员 Raft 集群完成 Leader 故障、重启、旧快照注入和恢复锚点校验。
- 修复 CA 生命周期命令在“提交成功但 ACK 丢失”后的幂等重放：已提交请求先由原命令处理器验证 payload，新的生命周期变更仍必须通过当前归档门禁。
- CI：<https://github.com/aisearchkit/dataspool/actions/runs/46772901104>，成功。
- Federation Process E2E：<https://github.com/aisearchkit/dataspool/actions/runs/46772901125>，8 项通过，0 项失败。

Phase 2.9 现已关闭并冻结。后续只接受缺陷修复、安全修复和兼容性修复，不继续扩展该阶段的协议与功能。

## 3. Phase 3.0 — Federated Migration Orchestration（已完成并关闭）

### 3.1 启动条件

Phase 2.9 的三个安全门禁和阶段验收条件均已通过，因此 Phase 3.0 于 2026-12-02 正式启动。工作重心从信任基础设施转回 Dataspool 的核心业务：跨集群 Elasticsearch 数据迁移的编排、执行和恢复。

### 3.2 已有业务能力基线（避免重复建设）

代码盘点确认以下能力已有实现；后续只补齐明确的业务缺口，不重新建设同类基础设施：

- **3.0.1 Cluster Registry：已完成基线**。`/api/v1/federation/clusters` 提供注册和列表，heartbeat 更新健康状态；Raft 状态机固定集群身份指纹，并覆盖幂等注册、身份变更拒绝和快照恢复。
- **3.0.2 Migration Orchestration：操作闭环已完成（2026-12-02）**。Leader 驱动的 `FederatedOrchestrator` 通过 mTLS gRPC 在目标集群创建任务，使用 generation-scoped 幂等请求、Prepare/Commit 两阶段提交、失败补偿和 SLA 策略。已补齐手动 Pause/Resume 的双侧状态同步、目标任务已进入终态时的对账，并由独立 Raft 组的真实 mTLS E2E 验证。
- **3.0.3 Recovery：已完成（2026-12-02）**。在两个独立 OS 子进程和独立持久化 Raft/RocksDB 状态下，Target Commit 已提交但 ACK 被闸门阻塞时，对 Source 执行真实 SIGKILL；Source 重启后重放原 Commit 并收敛为 Completed。专用 Federation Process E2E 和常规 CI 均通过。
- **Migration Operations：API 基线已存在**。现有接口提供迁移列表、详情和带 `expected_generation` 的状态转换；远端进度、checkpoint、失败原因和 SLA 告警已有数据模型或查询入口。先修复操作语义，不为已有能力重复增加 API。

### 3.3 业务目标

让用户能够在两个独立 Dataspool 集群之间创建、观察、控制并恢复迁移任务；源端、目标端和协调流程在进程崩溃、Leader 切换或网络短暂中断后能够收敛到可解释、可恢复的状态。

### 3.4 已完成：Cross-Cluster Migration 操作闭环

已完成以下业务缺口，没有新增通用协议或测试框架：

- Pause：源端进入 Paused 后，协调器必须通过 mTLS 将目标任务暂停，并持久化目标侧观测状态。
- Resume：源端从 Paused 进入 Preparing 后，协调器必须恢复目标任务，再将源端推进到 Running。
- 目标任务在 Pause 到达前已 Completed、Failed 或 Cancelled 时，协调器必须对账终态，不能对终态任务重复发送 Pause 并把迁移永久卡住。
- Cancel / Failed：继续使用已有远端补偿协议，保证目标侧不会遗留未处理的迁移副作用。
- Retry：使用新 generation 和新的远端任务幂等键，不能复用上一代执行结果。

**有限验收已通过**：在真实 mTLS gRPC 下完成 Running → Paused → Preparing → Running；验证源端状态、目标任务状态和远端进度一致；并通过 Prepare/Commit ACK 丢失及源端恢复测试。该交付已关闭，不再为 Pause/Resume 增加相似测试场景。

### 3.5 已完成：独立进程级 Recovery & Reconciliation

已验证一个预先确定的提交边界：

1. Source 和 Target 是两个独立 OS 子进程，各自持有独立、持久化的 Raft/RocksDB 状态。
2. Target 已将远端迁移操作提交为 `Committed`，测试代理在提交后、返回 gRPC ACK 前阻塞响应。
3. Parent 对 Source 进程执行真实 `SIGKILL`，随后释放 Target 响应闸门。
4. Source 从原 Raft/RocksDB 状态重启，使用原 migration ID、generation 和幂等请求重放 Commit 并完成对账。
5. 最终断言 Source 为 `Completed`、Target 操作为 `Committed`、目标任务数量仍为 1，且 generation 不变。

**验收已通过**：<https://github.com/aisearchkit/dataspool/actions/runs/46783862210>。本场景通过 Target Raft 的 `CompleteShard` 测试控制完成远端任务，以隔离并证明进程级提交/ACK 恢复边界；**它不是实时 Elasticsearch 数据面迁移测试**。真实 ES 数据路径仍由既有 Source/Sink 集成测试覆盖，后续跨集群实时 ES E2E 单独作为业务交付，不混入本次恢复门禁。

### 3.6 后续里程碑与状态

| 里程碑 | 业务交付物 | 当前状态与结束标准 |
|---|---|---|
| 3.0.1 Federated Cluster Registry | 集群注册、身份绑定、Peer 关系和健康/能力视图 | **已有实现**；只修复发现的缺陷，不重复开发 |
| 3.0.2 Cross-Cluster Migration | 跨集群任务创建、执行、Pause/Resume、幂等提交和补偿 | **已完成**；真实 mTLS Pause/Resume 与远端终态对账通过 |
| 3.0.3 Recovery & Reconciliation | 独立源端进程在目标端提交后、源端 ACK 前崩溃；重启后自动对账 | **已完成**；真实 SIGKILL、持久化恢复、幂等重放、无重复目标任务，专用 E2E 通过 |
| 3.0.4 Live Elasticsearch Federation | 通过现有跨集群编排执行真实 Elasticsearch Source → Target 数据迁移 | **已完成**；两个独立 ES 8.19.8 实例、两个独立 Dataspool/Raft 集群、mTLS FederatedOrchestrator、目标 WorkerPool 真实执行；5 篇文档的 count、ID、完整 `_source` 均匹配，源端迁移与目标任务均为 `Completed`。专用 CI 通过：<https://github.com/aisearchkit/dataspool/actions/runs/46808821364> |

3.0.4 不新增 Registry、Raft 协议或 Auditor/Trust Store/CA 能力。只修复这条业务路径暴露的集成缺陷；本里程碑已关闭，不继续扩展基础设施证明场景。

各里程碑开始时再细化有限验收用例，不预先建设与交付无关的通用平台能力。优先复用现有 Raft 控制面、任务状态、调度、租约 fencing、checkpoint、DLQ 和 Elasticsearch Source/Sink。

### 3.7 已完成：Migration Operations REST API 业务契约

已补齐真实单节点 Raft + RocksDB 下的 HTTP 业务生命周期验收，使用认证后的 REST 请求而非直接调用状态机：

- 注册 Source / Target 集群后，通过 `POST /api/v1/federation/migrations` 创建迁移。
- 通过列表与详情 API 观察迁移记录和状态。
- 通过状态转换 API 完成 Planned → Preparing → Paused → Preparing。
- 验证失败后 Retry 使用新 generation，旧 generation 的写请求返回 `409 Conflict`。
- 保留未认证 `401`、不存在资源 `404`、Raft 不可用 `503` 的既有契约测试。

**有限验收已通过**：CI <https://github.com/aisearchkit/dataspool/actions/runs/46837773983>，全部 Unit Tests 通过；新增 API 生命周期测试包含在其中。该测试不模拟或替代跨集群 mTLS/真实 ES 数据面验收，后两者分别由 3.0.2 和 3.0.4 的既有 E2E 覆盖。

### 3.8 Phase 3.0 阶段关闭记录

Phase 3.0 的业务结束条件现已满足：集群注册、跨集群创建与控制、失败重试、远端进度对账、进程崩溃恢复、真实 Elasticsearch 数据传输，以及经过认证的运维 REST 查询和状态控制均已有实现及对应验收。**Phase 3.0 正式关闭。**

后续不自动扩展相似测试、Raft/Registry/审计基础设施或通用运维 API。Phase 3.1 暂不预设技术任务，须由明确的下一项业务需求驱动。

说明：本次提交触发的 Federation Process E2E 工作流中，迁移进程恢复相关测试通过，但整体工作流仍被既有 `federated_trust_bundle_rotation_survives_sigkill_of_both_three_member_raft_leaders` 测试失败阻断。该失败属于已冻结的 Trust Bundle/CA 范围，不是本次 API 变更；不将其伪装成全绿，也不借此扩展 Phase 2.9。Phase 3.0.3 的独立进程恢复验收已有专用通过记录（见 3.5）。

## 4. 阶段计划维护

每个阶段的计划文档至少记录：业务问题、交付物、范围内/范围外事项、验收条件、结束标准和已知限制。阶段关闭时记录实际结果与未完成事项；未完成但不阻断交付的增强项移入后续计划，不得默认为当前阶段永久扩项。

## 5. Phase 3.1 — Dataspool Web Console（进行中）

### 5.1 业务目标

提供统一、可实际用于日常运维的 Dataspool Web Console，覆盖集群、迁移、验证、执行器和运维管理。优先复用已有 API 和状态；只有界面缺少真实业务数据或操作入口时才补充必要 API，不重建 Phase 3.0 的 Registry、FederatedOrchestrator、Raft 能力。

### 5.1.1 当前交付进度（Console increment 1）

- 新增统一入口 `/admin`，提供全局导航和 Dashboard。
- 新增受 Bearer Token 保护的 `GET /api/v1/overview`，汇总 TaskStore 的 operational metrics、task aggregate、联邦集群（脱敏投影）、迁移（不包含 source/sink 配置）、SLA alerts 和 Worker node 状态。
- Dashboard 展示集群数量/健康、联邦迁移状态、文档处理总量、Task/Shard 生命周期统计、SLA 告警、Worker 节点和已上报容量。
- 页面每 15 秒读取真实 API；未上报的容量数据明确显示为空，不生成模拟指标。
- 原 `/admin/migrations`、`/admin/dlq`、`/admin/trust-rotations` 保留，并增加返回 Dashboard 的导航。
- Cluster Management 首个增量：新增 `/admin/clusters`，复用 overview 安全投影展示集群状态、endpoint、版本、能力、身份指纹前缀和心跳时间；通过现有注册 API 添加 Peer。未提供编辑、删除或主动连通性探测，因为后端目前没有对应的安全业务 API。
- Worker 观察页面首个增量：新增 `/admin/workers`，使用 overview 的节点状态、心跳、活动 Shard lease、容量和重试指标；只读展示，不虚构 Worker 管理控制操作。
- DLQ 操作入口优化：新增受认证保护的 Task / Shard 安全列表 API，现有 DLQ 页面改为先选 Task、再选 Shard，无需运维人员手工查找并粘贴 UUID；API 投影不返回任务配置或 Shard offset。
- Validation 首个增量：新增 `/admin/validation` 和完成态迁移的独立验证 API；服务端从已保存的 Document Source/Sink 配置执行完整扫描，比较文档数、ID 集合和 `_source` 内容摘要，页面可查看并导出 JSON 报告。验证结果当前为请求级报告，不声称已持久化到 Raft。
- Audit 首个增量：新增 `/admin/audit`，使用既有分页 API 展示 actor、request ID、action、resource、outcome、状态转换和页面 SHA-256；只读，不新增审计协议或保留策略。
- Session & Permissions 页面：新增 `/admin/settings`，通过现有 `/api/v1/session` 展示服务端解析的 actor/role 和权限矩阵；明确凭据与角色由部署配置管理，当前没有账号管理 API，因此不提供虚假的用户编辑功能。
- Migration Wizard 首个修正：不再要求运维人员手写 JSON，使用结构化 ES URL、索引、批大小和 TLS/Scroll 选项生成 `type: document` 驱动配置；联邦能力默认值改为 `task-provisioning,distributed-commit`。由于迁移配置复制进 Raft，向导不收集密码/API Key，避免把明文凭据写入复制状态。
- Migration Monitor 首个增量：联邦 Orchestrator 将目标端已对账的 Task/Shard checkpoint 汇总（Shard 状态、节点、文档/字节数、耗时和吞吐）写入现有迁移进度记录；详情页用真实 checkpoint 展示进度条和 Shard 明细，不声称这是未对账的实时采样。
- Migration Detail timeline：详情页从既有分页审计流提取最近 200 条记录中的迁移相关事件，展示操作、结果、状态转换和 request ID；明确这是最近审计窗口，不宣称是无限期完整历史。
- 浏览器静态页面巡检已覆盖 Dashboard、Clusters、Workers、Migrations、Validation、Audit、Settings 和 DLQ；operator UI 静态检查已纳入 CI。当前最新 CI 仍在执行，最终结果以 GitHub Actions 为准。

### 5.2 本阶段有限交付范围与实施顺序

| 增量 | 页面 / 能力 | 完成标准 |
|---|---|---|
| 3.1.1 | Dashboard + 统一导航 | 真实任务/分片指标、联邦集群与迁移概况、SLA 告警、节点和容量；无数据时明确显示未上报 |
| 3.1.2 | Cluster Management | 集群列表/详情、注册、已记录的健康状态、能力和版本信息；主动连通性探测、编辑、下线/移除仅在具备对应 mTLS 与 Raft 安全 API 后提供 |
| 3.1.3 | Migration Wizard & Monitor | 表单式创建、Source/Target 索引和配置检查、迁移前预检查、Shard 级进度、吞吐/文档/失败统计、日志/错误、阶段时间线和控制操作 |
| 3.1.4 | Validation & Report | Source/Target 文档数量、ID/内容验证和可导出的报告；Mapping/设置差异、失败文档明细仅在后端具备真实读取/持久化数据后提供。当前验证结果为请求级报告，不冒充 Raft 持久化记录 |
| 3.1.5 | Workers & DLQ | Worker/节点状态、任务分配与容量、DLQ 筛选/查看/显式选择重放；复用现有任务和 DLQ API |
| 3.1.6 | Audit & System Administration | 审计查询、现有角色能力说明和安全配置查看；只有已有明确后端权限模型时才开放变更入口 |

各增量依序实施，完成一个就做对应真实 API 验收和浏览器操作验收；不以 mock 数据或纯静态截图作为完成依据。

### 5.3 范围外

- 不重建 Registry、Orchestrator、Raft、Auditor、Trust Store 或 CA。
- 不在 UI 中管理或明文持久化 Elasticsearch 密码/私钥；不新增凭据保险库。
- 不增加新的迁移状态、协议或自动化恢复机制。
- 不引入独立 React/Node 构建链；首版复用现有嵌入式 HTML UI 模式。

### 5.4 结束标准

- 上述 3.1.1–3.1.6 页面/能力全部交付，所有可操作控件连接真实 API；未实现的能力不得伪装成可用。验证报告需明确其持久化边界。
- 核心流程完成浏览器端验收：集群登记与查看、创建迁移、观察进度、暂停/恢复/重试、查看验证结果和处理 DLQ。
- API 认证/角色约束保持有效；敏感配置不出现在概览和列表投影中。
- 静态检查、相关 CI 和浏览器端业务验收通过；运维文档说明入口、操作和凭据边界。代码提交并推送后关闭 Phase 3.1。
