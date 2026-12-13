# Cluster A02：事件驱动的单次算力申请任务

实施基线：`cdb91d423ad2a740956b74093aa82610f5399e93`（master）。本文件描述唯一的 A02 供给执行路径。范围以[业主复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674432130)及[撤回决定](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674466694)为准。只更新 Cluster、相关测试及文档，复用基线公开契约。来源事件与恢复边界见[最终复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7677959095)。

## 1. 目标与非目标

把 Cluster 从连续全局容量收敛器变为离散算力申请任务执行器。一个 Gitea Job 的有效 queued 需求对应一个持久化申请任务；一个申请任务最多成功分配一个兼容的一次性 Runner 资源。申请等待就是等待可用算力，申请完成就是厂商确认分配成功，不是 Gitea Job 执行完成。Gitea 自己派单，Runner 自己执行，Provider 自己管理资源生命周期。申请来源 Job 与实际执行 Job 可以完全不同；只要规格匹配、分配成功、资源标识唯一，交叉领取不构成错误。不得用实际任务身份倒推、撤销或重做已完成的算力申请。

不追求异构全局最优、任务绑定、时长预测、热备、任务重试调度。接受简单贪心可能造成非最优资源利用和队列等待；不得为此重新引入全局求解器或二次容量差值协调。保持免费算力保护、实例级一次性 Runner、现有公共 Provider 基础包、Kernel 底座及原生 Gitea 执行语义。

## 2. 架构

```mermaid
flowchart TD
  G[Gitea workflow_job queued] --> W[Web webhook入口]
  W --> C[Cluster 认证与幂等入队]
  C --> S[(store_cluster 申请任务)]
  S --> E[唯一申请执行入口]
  P[Provider 权威规格/额度/并发] --> E
  E --> A[标签过滤与简单优先排序]
  A -->|无可用供给| S
  A -->|申请一个资源| P
  P -->|确认成功/拒绝/未知| E
  P --> R[原生一次性Runner]
  R <-->|原生派单与执行| G
  P --> V[Web资源状态]
  S --> V
  G -->|实际任务观测| V
```

权威归属：Gitea 拥有任务事实；Cluster 拥有申请任务和稳定资源申请身份；Provider 拥有规格、可分配性、资源准入和资源事实；Web 继续显示资源与实际执行观测；Kernel 提供现有 IPC 和存储。申请记录不是 Gitea Job 状态机，不维护全局队列镜像。

## 3. 需求入口与唯一性

1. 复用现有签名、managed-hook 标记、实例身份校验。仅有效的 `workflow_job` 且确实进入 queued 的事件产生申请。其他 webhook 可以用于实际执行记录、状态展示或必要接入确认，不触发全局容量重算，也不使已完成申请再次等待。
2. 先在目标 Gitea 版本抓取真实 queued、重投、重跑、in_progress、completed/cancelled payload，确认事件名、action、job ID、labels、run attempt 的真实语义；本设计不假设示例字段必然存在。以规范化 Gitea 实例 + 稳定 Job 执行身份为幂等键；若 Job ID 在重跑复用，则加入经证实可区分执行尝试的字段。delivery ID 仅诊断。身份或标签缺失时拒绝该 queued 事件。供给推进及恢复使用已持久化的事件，不读取来源 Job。
3. 在确认接收前将申请持久化。重复事件、并发重投、重启后重投均不得创建第二条申请或另一个资源。使用 Kernel 按键读写和唯一记录语义、单一推进者；不能使用会把完成状态覆盖回 waiting 的盲 upsert。保留足够的已完成身份记录，不能因历史分页/清理而重新执行同一次需求。
4. 取消仅依据已验签的取消事件及持久 `cancel_requested`。创建或启动授权前在锁内核对持久状态，取消先到时仍按同键去重。有预留则经 Provider 释放。启动授权后沿用原生命周期，来源的 in_progress、普通完成或其它 Runner 领取不改写申请。取消漏投时，已接受的申请仍可推进。实际领取与任务历史由独立观察链路负责。
5. Webhook 丢失时，该执行尝试需由 Gitea 重投有效签名事件后才会产生申请。启动、重连、定时恢复及人工 reconcile 只推进已持久化申请，不用 queued 列表生成需求。

## 4. 申请状态与执行流程

```mermaid
stateDiagram-v2
  [*] --> waiting
  waiting --> allocating: 持久化候选与操作身份
  allocating --> completed: 厂商确认唯一Runner供给分配
  allocating --> waiting: 本域尚未落库授权，保留身份
  allocating --> failed: Provider 确认原操作失败
  allocating --> recovering: 结果未知
  recovering --> completed: 确认同一申请成功
  recovering --> failed: Provider 明确确认原操作未启动
  waiting --> cancelled: 明确合法取消
  completed --> [*]
  failed --> [*]
  cancelled --> [*]
```

记录最小字段：request_id/幂等键、来源实例和 Job 执行身份、所需 labels、申请状态、选定 provider/spec、稳定 client_ref/operation_id、已确认 resource_id/Runner 身份（可用时）、时间及必要错误。实际 Job 信息单独观测，不能改写申请来源。优先复用现有 Allocation 持久化与动作恢复字段，避免再建第二份资源归属账本。

- 单一申请执行入口：收到 queued 持久化任务并唤醒；Provider 状态变化仅唤醒等待/未决申请，不能重复执行已完成任务。并行外部启动可用，但一个申请只能有一个推进者；等待资源不能阻塞其他兼容申请。供给读取失败且仍有等待申请时保留推进信号，由已有五秒恢复节拍重试。实例级令牌验证仍是注册权限边界。等待申请遇到连接故障、限流或 Gitea 5xx 等暂时性故障时，同样保留推进信号。令牌不匹配及明确权限错误等待配置纠正。失败本身不发唤醒。
- 读取 Provider 的权威供给（现有 get_cluster_supply）。按所有 runs-on 标签匹配 OS/arch/local/gpu 等，过滤禁用、不健康、无兼容能力、额度或共享并发不足的规格。沿用现有免费额度优先策略的简单评分（额度比例与重置紧迫性，确定性 tie-break）；无需最小费用最大流、全局目标容量或二次匹配。不得把替代规格的共享池容量相加。
- 选择一个候选，先持久化申请归属及授权，再通过现有 Provider 契约 create_resource / start_resource 完成一次供给。若 create 只是逻辑预留而非真正完成分配，不得提前标记 completed；以同一 Provider 资源、create/start 操作、Runner 目标与现有 `runner_runtime.phase=running` 确认供给，无需等待 Gitea 派单或工作流执行完成。受理、未知和成功必须区分。 同一需求的算力申请沿用一个持久身份，结果以 Provider 的权威回执和记录为准。Cluster 仅处理发出申请前的归属和授权落库。若已标记 allocating 而确定没有本域授权记录，沿用原身份退回 waiting，由已有恢复节拍推进。授权记录只在同键不存在时首次写入，已提交但回执丢失时沿用同一条记录。
- 厂商域负责最终原子准入及额度/并发保护。每个 Job 执行尝试只发起一笔算力申请。首发 create 或 start 的明确拒绝记为 Cluster 内部 failed，已有预留按原身份释放。同一需求保留 ID 和去重记录，不另选候选；实际 Gitea Job 状态仍由 Gitea 决定。同一未决操作使用原稳定身份恢复。重复 webhook 只命中持久化键。恢复只按原身份幂等重放。基线拒绝可终结未中断首发的确定失败；重启后普通错误和空查询均不能给原操作确定结论。
- 申请完成后不可因 Runner 执行其他 Job、Job 状态更新或 Provider 状态变化而重新分配。资源自然退出及回收不使申请回到 waiting；未见过 `running` 的 `exited` 无法证明已成功启动，也不能证明从未启动。保留原操作的未知结果。资源分配成功后执行失败由 Gitea/Provider 负责，不由 Cluster 自动重做供给；Gitea 新执行尝试按新身份处理。

## 5. 实施与删除范围

1. 审计当前 `src/cluster/src/{main,service,reconcile_service,capacity_solver,one_shot,allocation,management,resource_jobs,runner_matrix,web_view}.rs` 的实际调用与持久化边界。列出旧入口、必须保留的恢复/准入/状态投影机制以及删除清单。
2. 删除全局容量求解及其依赖（`ac-library-rs` 若无其他消费者）、全局目标/差值、二次启动匹配、基于全局需求消失的重复缩容、为上述逻辑而生的容量分类/规划路径和测试。可保留最小标签匹配、额度评分及显示所需的事实分类；不把旧求解器换名搬入新模块。不保留兼容调度双轨。
3. 重用 Kernel 消息、按键存储、Provider 公共契约和单一任务推进机制；保留未知操作恢复、确切归属核验、Provider 权威终态释放与清理、凭据保护、硬额度保护。不得通过删除安全边界实现代码量下降。禁止 Cluster 操作 Runner 进程、SSH、云 API 或强行绑定 Job。
4. Web、各 Provider、公共基础包、CLI 及宿主/制品链继续使用 master 基线实现。Cluster 维护现有 Web RPC 响应并复用公开 Provider 调用和已授权只读资源查询。
5. #27 与 #28 各自维护。#29 使用基线 Kernel/SDK 0.0.7 和基线 Provider 准入，联合树结果不能视为 #29 验收。
6. 通过离线切换替换旧调度状态。停接新任务、确认旧资源与未决操作安全收敛、备份，再按人工核对后的白名单清理可丢弃的 Cluster 记录。保留配置、凭据、需用历史及 Provider 权威数据。自动启动只读取新模型需要的状态，不转换旧运行时记录。本 PR 不执行清理。
7. 输出机制归约证据：新旧实际生产代码行数（不含测试、文档、生成文件）、副作用入口、求解调用次数、正常链路 API/IPC 数量、状态/模块删除清单。无机械行数目标，不新增不必要的抽象。审查重点为一次需求、一次申请、一个资源，不围绕每个事件重算全局。

## 6. 验收

- [ ] 实际 Gitea webhook 抓包确认身份、标签、重投和重跑；相同 Job 多次/并发投递、workflow_run 与状态通知只产生一条申请；两个不同 Job 各一条；重启后幂等。
- [ ] 多厂商多规格、local-only、GPU、架构等标签匹配；无容量时等待，供给恢复后推进；共享池与实际费率限制不被绕过；某个等待需求不阻塞其他兼容需求。
- [ ] 创建中反复收到 queued/in_progress/completed/Provider 通知，不重复创建；不同申请的 Runner 交叉领取（A→B、B→A）时正常完成，不修正绑定、不重复分配；实际任务状态记录准确。
- [ ] 批量并发、创建/启动明确拒绝、回执丢失、迟到响应、重启恢复；未知结果不切换候选；一次申请最多一个成功资源，释放与清理不会复活已完成申请。
- [ ] 验证忙碌任务不因普通通知被强停，记录取消、外部领取和未领取资源的实际观察与缺口。
- [ ] 无签名事件时不新增申请。来源 Job 接口不可用时照常推进已有申请，供给路径零次来源 Job GET。启动、人工协调及稳定有界 Kernel 游标只推进已有记录。完成身份不可因清理自动复活，无全局容量求解或第二执行路径。
- [ ] Rust、Provider、Web 契约与回归测试通过；使用隔离 Gitea + 原生 Runner 或可靠 fixture 验证完整链路。记录真实与模拟、失败与未执行项；不得通过跳过测试取得绿色。
- [ ] 记录 #27/#28 的独立范围、基线验证及人工切换方案，不消耗真实云额度、不开启生产测试、不部署 8796、不发版、不合并，提交复审。
