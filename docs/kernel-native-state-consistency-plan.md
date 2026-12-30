# RunnerMeld 状态一致性与 Kernel 原生能力利用实施计划

## 0. 基线、目标与硬约束

- RunnerMeld 审查基线：[master a679d0c](https://github.com/CurioForges/RunnerMeld/commit/a679d0c114f4ba7faf3f1c9ae552afde81721c77)（PR #22 已合并）；Local 常驻 Worker 专项基线：[PR #23 dea3d020](https://github.com/CurioForges/RunnerMeld/tree/dea3d020b2d5a72f2b54fe79780d51468b8c1882)。本计划独立于 #23；实施时若 #23 已合并，以最新 master 重新核验证据，不回退其功能。
- Kernel 核验基线：[CurioForges/Kernel f7ff637](https://github.com/CurioForges/Kernel/commit/f7ff63719365805319ae695eb0e83f9f8272a085)。此为源码基线，不等于现网实际二进制；先核实安装版本、Rust SDK 0.0.6 与实际 Python/Node SDK、运行实例及索引状态。
- 目标：状态所有权不变，权威读取准确、低成本、能收敛；20 个任务并发状态变更时不出现无解释的全局未知、旧状态覆盖新状态、资源凭空消失或重复占用。
- 本 PR 只提交计划，不修改业务代码、不运行生产实例或云资源。实施应先复现、再最小修改、最后实证验收。本文与现有架构设计互补，不替换架构真源。
- 禁止新建业务数据库、状态镜像、第二套调度器/求解器、第二套生命周期或额外状态同步域；禁止 Web 计算可分配容量、Cluster 操作原生执行进程；保持 Provider 10 / Cluster 7 / Web 2 处理器及原生执行语义。不得为补偿查询问题重新引入常态 Gitea 需求轮询。保留已有有界未完成义务恢复，不将其误删。
- 不改 Kernel/SDK 作为默认前提。若现有协议确实不能满足经实证的关键需求，单独给出最小通用能力提案、成本与替代方案，由用户决定；不得私自加接口或直接访问 SQLite、绕过 Kernel。任何维护命令只在隔离库或经授权的维护窗口执行。
- 不针对具体云厂商重做架构；仅修复证据明确的契约偏差。#23 的本地执行器专项不阻塞独立的 Web/Cluster 查询修正；不与 #23 并发修改相同文件而不协调。

## 1. Kernel 能力矩阵（已核源码）

| 能力 | 实际语义 | RunnerMeld 应用 |
|---|---|---|
| 跨域 StorageQuery | domain 指定目标域；写入严格限本域 | Web 和 Cluster 直接读取拥有者记录，不增加 Provider 查询 RPC 或数据库 |
| record_id / category | SQLite 原生条件；record_id 主键直取 | state/current/global/res:<id>/alloc:<id>/runner_observations 定点查；按类别约束集合 |
| filter | 顶层 JSON 精确等值，所有键 AND；每键可匹配 data 或 params；不支持通用 OR/IN、比较、嵌套路径 | 按 session_phase/state/cleanup_pending/client_ref 等实际顶层字段查询；返回后核验 data 字段和身份，不把 params 命中当业务事实 |
| 部分表达式索引 | 记录写入时登记 data/params 顶层字面键；维护时构建缺失索引；SQLite 自动维护已有索引；可择一估计高选择性的键；其余仍精确匹配 | 用实际查询计划和候选行/传输量验证，不自行建立业务索引；对已有历史执行隔离维护实验 |
| 查询完整性 | 默认 limit=500；返回 items 和实际 count；按 created_at、record_id 升序；limit 在精确过滤后应用；无通用 offset/cursor/降序/总数 | 活动集合显式完整上限并严格检查；历史不得把有限的升序样本称为最新；不虚构分页或完整性证明 |
| 事务 | 当前每次 CRUD 内部事务/连接锁；未见多记录业务写入或跨域读取快照协议 | 不把多次 await/Promise.all、Meta 最后写或 SDK 进程锁当成事务；先实验再设计最小发布/读校验 |
| Notify / Observer / QueryRuntime | 通知/运行态观察与查询分离 | 通知仅失效提示，重连/丢通知后的重新读取；域运行状态不等于资源存在 |
| 日志查询 | 有专用查询能力，与业务账本不同 | 日志单独限量，不参与业务状态推导；核实实际版本支持的日志分页能力 |

核验来源：[存储索引规范](https://github.com/CurioForges/Kernel/blob/f7ff63719365805319ae695eb0e83f9f8272a085/docs/capabilities/storage-indexes.md)、[Storage 实现](https://github.com/CurioForges/Kernel/blob/f7ff63719365805319ae695eb0e83f9f8272a085/src/services/storage.rs#L333-L414)、[SDK 契约](https://github.com/CurioForges/Kernel/blob/f7ff63719365805319ae695eb0e83f9f8272a085/docs/SDK_CONTRACT.md)、[Node SDK 声明](https://github.com/CurioForges/Kernel/blob/f7ff63719365805319ae695eb0e83f9f8272a085/sdk/nodejs/index.d.ts#L100-L103)。

索引维护命令（仅隔离库或授权维护窗口，先停止使用目标库的内核）：

```sh
atelier-kernel --config ./kernel_boot.json --rebuild-storage-indexes
```

注意：索引不是自动创建；仅升级二进制或传 filter 并不等于已建立索引。高匹配率或未完整索引字段可能仍扫描大量候选，不能承诺所有过滤为 O(1)。

## 2. 权威事实与处理器契约（保持）

Gitea 拥有任务/注册/运行观察事实；Provider 拥有计算资源、执行器实际生命周期、容量与额度；Cluster 拥有 Allocation、操作授权、归属、回收义务和 Runner 矩阵投影；Web 不拥有业务事实。

四厂商统一注册 [handlers.py](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/runnermeld_provider_base/handlers.py) 的十个处理器：

| Handler | 实施时核对 |
|---|---|
| get_config_schema / get_config | 只读；设置契约与脱敏回读一致 |
| set_config / set_enabled | 原子语义或可恢复的部分发布；禁止改变已有资源的所有权与清理义务 |
| create_resource | operation_id、spec_id、client_ref、runner_contract；同操作重试不重复预留；超时非确定失败 |
| acquire_access | 保留既有访问能力和边界，不成为 Cluster 执行入口 |
| start_resource | 先持久化授权；受理不等于注册完成、ready 不等于 Gitea busy |
| stop_resource | 精确目标、优雅停止语义；不得误停其他租约；确认停止与指令受理分离 |
| release_resource | 释放计算资源与清理注册身份是两种事实；重复、超时、迟到回执可恢复 |
| reconcile | 权威观察、发布、通知；读取失败不能伪造零占用或可分配 |

使用现有 AllocationRecord::owns、create/start/stop/release 确定性操作 ID、Gitea URL/Runner ID/名称校验、公共 ManagedRunner 和每资源锁。合法的跨域暂态（executing+starting、releasing+ready、closed+released+cleanup_pending）不要求字段名或值相同。明确区分 operation intent、accepted、confirmed、unknown、终态与清理义务。Azure 的 release_resource 覆盖、CNB reconcile 覆盖、CircleCI 额度刷新及 Local legacy 入口均纳入同一夹具，确认没有绕过受管资源身份校验。不是以四份相同实现替代适配层。

## 3. 实施工作包（先 P0 基线，再按优先级）

### K00 — 真实版本、现网问题与测试基线（前置，不写业务代码）

1. 记录实际 Kernel/SDK/RunnerMeld SHA、版本和部署域；取得隔离环境 20 任务执行时的 webhook/notify、StorageQuery、RPC、UI 查询时间线，以 allocation_id/resource_id/operation_id 关联。对现网只做获准的只读观察，不直接压测生产。
2. 用真实 Kernel 和三种 SDK 核实上表语义：501+ 行、limit、data/params 匹配、缺失 vs null、跨域离线持久读取、字段登记和索引构建前后、单次写入与多次查询竞态。记录实际 SQL 查询计划（隔离库只读诊断，不作为运行时依赖）、返回行数/字节、查询次数和 p50/p95。
3. 记录当前 Web 一次 Overview 的调用图：每在线 Provider 12 次存储查询（meta/spec/quota + 6 活动态 + 3 历史态）；Cluster 矩阵内部再读 runtime、每 Provider meta/spec/resource/quota、Allocation、观察记录及逐资源查询，并可能访问 Gitea 历史。以追踪实测替代理论总次数；不要假定所有分支都会执行。
4. 保存 0/20 活动量、100/1000/10000 历史量的基线，先构造可重复失败用例。未复现的现场 unknown 不得宣称已经定位。

### K01 [P1] Cluster 活跃账本查询利用内核过滤与索引

证据：[service.rs L375–407](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/cluster/src/service.rs#L375-L407) 已有按阶段 load_allocations_by_phases，load_open_allocations 却全量读取；[reconcile_service.rs L288–358](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/cluster/src/reconcile_service.rs#L288-L358) 完整读取所有 resource；[authority/mod.rs L23–105](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/cluster/src/authority/mod.rs#L23-L105) 目前检查未知状态、身份重复、资源/规格/池计数。

- 复用已有查询辅助函数，按实际非终态和 cleanup_pending 定向查询，按资源/Allocation 主键与 client_ref 精确补查；避免同一 reconcile/matrix 中重复取得同一记录。
- 不能仅以状态白名单过滤替换全量读取：旧逻辑会拒绝未知状态及重复身份，过滤可能静默遗漏畸形/未来状态。先证明写入边界、旧数据兼容及异常检测等价；若无法证明，保持严格全量校验路径，将低成本活动视图与完整审计分离，或提出最小 Kernel 能力改进供审查。不得为了性能放宽 fail-closed。
- 多次等值查询之间可能发生阶段迁移：验证重复/漏读，使用 K02 的一致性策略；禁止静默去重掩盖冲突。若需要活动标记，必须证明它与权威记录同一次写入且不是另一份账本，先评估现有字段足够与否。
- 查清 Provider Base 的 _load_state_locked/load_resources、admission、publication 是否仍反复扫历史；仅优化语义等价路径，保持旧资源释放及损坏数据诊断。

验收：历史增长不使活动查询返回的业务记录/传输量随历史线性增长；实际索引命中和查询延迟有证据；未知状态、非法/重复身份、外部占用和跨阶段竞态仍拒绝错误分配；清理义务不遗漏。若暂无法保留严格语义，明确残余扫描和原因，不虚报完成。

### K02 [P1] 多记录发布与读取一致性

证据：[store.py L170–198](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/runnermeld_provider_base/store.py#L170-L198) 分别写 resource/config/quota/spec/meta；[domain.py L317–400](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/runnermeld_provider_base/domain.py#L317-L400) 单资源锁与供给发布锁不等于跨记录事务。Cluster 已有计数保护，但不保证完整一致切面。

- 在每个写入边界插入并发读取，覆盖多资源并发、进程崩溃、通知丢失、Settings 修改，验证实际不一致窗口。
- 优先使用现有 Kernel 单记录原子写和严格读校验；比较最小读重试/发布边界方案，不新增状态副本。仅比较 Meta 前后相等不足以发现 Meta 尚未写时的部分发布。
- 如果采用 revision/发布标记，必须覆盖所有相关写入路径（包括独立 ManagedRunner 保存、失败、恢复、厂商覆写），证明开始/完成边界、并发写者、崩溃后恢复与兼容历史；不能只给 Meta 加时间戳或在 Web 盲目重试。
- 跨域强一致快照目前无已核实协议；只要求各权威事实可验证、明确观测时间和有限收敛，不虚构全局线性一致性。决策读取不确定时阻止新分配；已存在释放/清理继续按精确身份恢复，避免一个不可读厂商阻塞无关清理。

验收：无混合快照被作为可信容量；查询有限重试后给出具体 incomplete 原因；写中断后可恢复；正常 20 并发下的未知比例、持续时间、分配成功率有前后数据；严禁把 unknown 统一替换为 ready 或 idle。

### K03 [P1] Web 刷新顺序、事件风暴、重连

证据：[ui.mjs L406–410](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/web/ui.mjs#L406-L410)、[L1348–1358](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/web/ui.mjs#L1348-L1358)。多次 SSE invalidate 直接 loadOverview，无响应顺序保护；未在 SSE 重新连接时主动恢复。

- 单飞请求 + dirty 合并 + 最新响应保护，确保最后一次变化得到读取；设置视图单独处理，不能覆盖未提交编辑。
- 监听 SSE connected/open 以恢复断线期间错过的通知，首次连接与首次加载合并；核实 Kernel notify/observer 订阅断线或丢失时的恢复能力。通知只是失效提示，不推送/缓存业务真相。
- 区分查询失败、最后观测事实、观察过期与真实空集合；若保留最后一次页面显示，必须明确标记陈旧，不作业务决策。不要靠高频定时全量轮询解决问题。

验收：可控 A/B 请求乱序、100 次通知突发、慢查询、断线后完成任务再连接、切换页面与编辑设置；无旧响应覆盖新响应、无无限请求积压，最终与权威读取一致。

### K04 [P1] Web 资源可见性及矩阵查询隔离

证据：[kernel_bridge.mjs L163–214](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/web/kernel_bridge.mjs#L163-L214) 只查 active Provider；[L242–319](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/web/kernel_bridge.mjs#L242-L319) 将多个来源聚合；[runner_matrix.rs L183–252](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/cluster/src/runner_matrix.rs#L183-L252) 矩阵依赖完整 live supply，且再次逐资源读取和查询历史。

- 核实离线域的持久化记录仍可由 Kernel 跨域查询；用已知域、未完成 Allocation/清理义务中的 provider_id/resource_id 定向发现必须显示的资源。不能只靠在线域列表，也不能依赖猜测表名/新私有 DB。
- Offline 表示无实时供给；已持久化资源仍显示最后确认状态、时间和待清理义务。Cluster 离线也不能将已知持久义务默认为零。
- 分别标记 runtime、meta、spec、quota、resources、allocations、matrix、history 的完整性；缺 quota 行、缺观察、格式不符或超时不等于正常零值；一个源失败不让所有无关指标变为问号。避免将合法的 not_applicable 和真正 unknown 混为一谈。
- Cluster 继续拥有 Runner/slot 投影。分析能否复用同一次权威供给读取、已有资源行或更精确定向读；Web 保留直接读权威资源详情，不接管矩阵/容量算法。矩阵中独立的供给/历史故障不可随意将所有已有 Runner 事实抹掉；区分可验证身份与不可验证容量。禁止把 Web 提供的资源内容当 Cluster 决策真源。
- 核验 runner_observations 的生成、更新时间、Gitea URL 与 Runner ID/name；确认 Gitea 观察失败、尚未注册、读错资源、终态回收等待均有可定位原因。不得伪造 busy/idle。

验收：活动资源期间停止/重启厂商域、Cluster 离线、单一厂商读失败、Gitea 历史超时、缺 meta/quota/观察、真实空表；每项显示正确且不丢失可追踪义务。矩阵结果与 Allocation/Resource 对照，读取失败不能参与求解。

### K05 [P2] 历史查询与 Overview 查询负担

证据：[kernel_bridge.mjs L12–15,L181–233](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/web/kernel_bridge.mjs#L181-L233) 全量读取三个历史状态再排序取 50，且把历史可见卡片引用交给 Cluster 查 Gitea；Cluster 的 live supply 与 Web 读取交叠。

- 活动资源和回收义务优先，历史/日志为独立有界读取和明确加载路径；避免每次资源变化重新读取全部历史、日志、额度、配置等不变部分。可按通知来源选择重新查询，仍以 Kernel 权威为准，不引入服务端业务状态副本。
- 当前 StorageQuery 仅升序且无 offset/cursor/降序。如果需要真正“最近 50 条”，先明确排序语义（created_at vs updated_at），不得直接 limit=50 并谎称最新。可明确展示有界样本或由用户选择独立历史全查；若产品明确要求低成本全局最新查询，提出单独的 Kernel 通用排序/游标能力建议，不绕过 Kernel、不造一套历史索引账本。
- 核实 get_resource_jobs 中的 Gitea 读取范围及限额；历史失败只影响历史，不把控制状态降级。不得删除历史记录来掩盖查询成本。

验收：以 K00 真实数据比较每次刷新查询数、行数、字节、Gitea 调用数、p50/p95、通知突发后的总开销；活动刷新不随终态历史增长而线性传输历史。显示历史的准确性不退化；若缺 Kernel 能力，明示限制。

### K06 [P1] 四厂商公共生命周期契约与收敛

- 对四厂商受管路径使用同一套模拟适配器/真实 Kernel 消息契约测试，核对 create/start/stop/release 的输入、回执、错误码、幂等、所有权与状态变化发布；实查具体域的 override 是否保持公共契约，不复制四份生命周期。
- 注入回执丢失/重复/迟到、Provider/Cluster 重启、外部资源存在但域离线、注册成功但本地未确认、Gitea Runner 消失、释放计算完成但身份未清理等组合；核对状态、容量和清理义务。
- 核实 Cluster 现有 5 秒未完成义务恢复及未收敛重试路径（[service.rs L205–251](https://github.com/CurioForges/RunnerMeld/blob/a679d0c114f4ba7faf3f1c9ae552afde81721c77/src/cluster/src/service.rs#L205-L251)）；不误称完全没有定时恢复，不新增常态需求轮询。

验收：一条 Allocation 最多一个匹配资源和授权身份；同一容量只扣一次；未知不可视为 free；失败不能产生孤儿、误删他人身份或无限重复 create；已知义务最终收敛或给出持久、可诊断的明确阻塞原因。

### K07 [P1/P2, 依赖 #23] Local 常驻 Worker 专项

证据：[resident.py L181–212](https://github.com/CurioForges/RunnerMeld/blob/dea3d020b2d5a72f2b54fe79780d51468b8c1882/src/provider_local/resident.py#L181-L212)、[resident_worker/main.go L171–294](https://github.com/CurioForges/RunnerMeld/blob/dea3d020b2d5a72f2b54fe79780d51468b8c1882/src/provider_local/resident_worker/main.go#L171-L294)。

- 保持物理容器常驻、外部临时 Gitea 身份、每租约一次任务的模型。Cluster 不增加 Local 特例；厂商域仍通过公共处理器兑现生命周期。
- 核验原生 act_runner v0.6.1 PollOnce/Shutdown 的准确语义。当前忽略 Shutdown 返回值后 defer 标记 exited 并归还物理槽位：这是代码事实，是否提前释放需故障实测；若仍有任务存活，必须保留占用和真实状态直到有终止证据，不能强杀正常工作或影响其他租约。
- 验证 worker 内存 sync.Map 与持久 start/stop intent 随历史增长；仅在证明迟到命令不能复活身份后才归约历史，保留必要 fencing，不用盲目 TTL 清理破坏幂等。
- 验证 8796 绑定、断连/重连、命令超时与迟到回执、Worker/Local/Cluster 重启、注册与启动中断、并发满载/释放；实际原生执行器容量与 Provider 公开容量契约一致。worker phase starting 与公共 RunnerFact 的映射、未知回执、错误传播均需要契约测试；不要新增外部永久 Runner 或用物理容器在线代替租约在线。

验收：20 个轻量任务经同一常驻执行容器运行（并发按配置），Gitea 中无永久身份、每租约最多一任务、空闲无可领取任务的临时身份，物理容器仍在线；无超容量、孤儿身份、提前退出确认；重复轮次资源与内存可解释。此项须使用 #23 合并后的实际代码重新核对，不在本计划分支直接修改其实现。

## 4. 验收矩阵与实施顺序

| ID | 样本 | 通过条件 |
|---|---|---|
| C01 | 20 任务并发注册、运行、回收 | 全链路 ID 对应，容量守恒，状态可解释且最终收敛 |
| C02 | 每个 Provider 发布写入边界插入读与崩溃 | 无不一致快照被当成可用容量，恢复有证据 |
| C03 | 四类 RPC 回执丢失、重放、迟到 | 不重复分配、不误清理、可恢复 |
| C04 | 厂商/Cluster 离线且有活跃资源 | 仍显示持久义务，在线与存在分离 |
| C05 | 请求逆序、100 通知突发 | 最新有效响应胜出，刷新合并且最终读取 |
| C06 | SSE 断线时状态改变 | 重连后主动权威查询，恢复显示 |
| C07 | 100/1000/10000 历史 + 0/20 活动 | 记录索引前后查询计划、调用数、行/字节、p50/p95；活动路径不全量传输历史 |
| C08 | Worker/Local/Cluster 独立重启 | 恢复身份与占用，不重建其他租约 |
| C09 | 原生优雅退出超时 | 不提前归还物理容量，不影响其他任务 |
| C10 | 四厂商同一契约测试 | 10 处理器与公共生命周期语义一致 |
| C11 | 异常数据、阶段迁移、501+ 记录 | 不截断、不静默丢失未知状态、冲突拒绝 |
| C12 | Gitea 观察/历史故障及单源不可读 | 可用事实仍显示，未知有具体原因，控制 fail-closed |

执行顺序：K00 → K03（独立、低风险）→ K02/K01（先锁定语义再做性能优化）→ K04/K05 → K06/K07；K07 在 #23 基线稳定后独立验收。每个工作包提交证据、最小改动、回归结果与残余限制，不做大范围重构。

使用现有测试入口（依实际运行环境补齐依赖）：
```sh
cargo test --locked --manifest-path src/cluster/Cargo.toml
python -m pytest -q
node --test src/runnermeld_web/test/web.test.mjs
```
复用 tests/probe_provider_storage.py、tests/test_provider_ssot_fi.py、tests/test_a01_event_driven_capacity.py、既有 Cluster/Provider/Web 契约测试，补充真实隔离 Kernel + SDK 测试及 #23 Go worker 测试。严禁以纯 mock 取代全部真实内核实验。云厂商先用夹具/沙箱，真实云操作需另行授权。

## 5. 最终交付与关闭标准

- 提交实际版本、完整调用链、复现步骤、源码行、故障注入结果、前后查询基准及未解决项；明确区分源码事实、实测结果和推测。
- 报告所有 unknown 的实际原因与持续时间；unknown 是合理的认知状态，不以消灭标签为验收目标。
- 明确列出利用的 Kernel 能力、已存在但仍未利用的能力及原因；对每个拟新增业务机制先证明无法利用已有内核能力。
- 不要求以未经核实的性能目标换取一致性；若特定查询受当前 Kernel 能力限制，将最小通用需求单独提出，不在 RunnerMeld 重写内核。
- 所有 C01–C12 当前均未执行、未通过；计划 PR 不代表问题修复。未完成项不得勾选，不部署、不合并未验收业务修改。
