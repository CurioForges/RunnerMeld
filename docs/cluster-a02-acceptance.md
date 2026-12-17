# A02 运行契约与验收

基线为 master `cdb91d423ad2a740956b74093aa82610f5399e93`。本次归约以[业主复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674432130)、[撤回决策](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674466694)与[最终复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7677959095)为准。`1189b0b` 修正了发出前落库窗口，本轮在此基础上结束明确拒绝的原申请，并恢复被令牌服务及本域短暂存储故障阻塞的等待申请。业务机制见 [A02 计划](CLUSTER_A02_SUPPLY_TASKS_PLAN.md)。

## 入口、供给和恢复

- 签名的 `workflow_job` 必须同时满足 `action=queued`、`workflow_job.status=queued`、同实例仓库、有效正数 Job ID 及非空 labels。Cluster 在确认接收之前按规范化实例 URL 与 Job ID 创建一个持久申请。CE 28.3.0 和 EE 28.4.2 的整次及单 Job 重跑均发出新的 Job ID，`run_attempt` 保留供取证。HTTP 503 后的实际手动重投正文相同、投递 ID 更新。观察窗口未见自动重投。没有有效投递时，人工 reconcile 和重启均不会从 Gitea 队列推断新需求。
- 一个推进者按所有 runs-on 标签匹配现有公开 `get_cluster_supply`，读取规格、占用、共享池与额度。等待不阻塞后续兼容申请。排序沿用现有额度优先级及确定顺序。Provider 仍执行自身准入。完成身份保留，Provider 通知、重投及释放均不再为同一需求分配。
- Cluster 先持久化归属、授权以及稳定的 client_ref 和 operation_id，再调用原有 `CreateResource` 与 `StartResource`。精确匹配同一资源、create/start 操作和 Runner 目标的 Provider `runner_runtime.phase=running` 即确认可执行供给。可用来源包括原调用回执和既有只读权威记录查询。创建预留、注册受理、`start_authorized` 仍是中间态。
- 发出前若请求已是 `allocating`，而 Kernel 按原键确认本域没有分配授权，Cluster 保留申请 ID 退回 `waiting`，由已有恢复节拍推进。首次授权通过 Kernel 的同键唯一插入。即使授权成功回执丢失，已有记录也会保留，后续使用原 Provider 和操作身份。以上只决定 Cluster 能否发出请求；是否分配成功以 Provider 权威事实为准。
- 每个 Job 执行尝试只发起一笔供给申请。基线明确的首发 create 或 start 拒绝会持久化该申请的 Cluster 内部 `failed` 终态。已有预留仍通过原操作释放。相同需求的后续通知不会重新挑选 Provider、换操作 ID 或重发新申请，Gitea Job 状态保持独立。恢复时只允许使用原 Provider 和稳定身份；普通拒绝、超时、空查询均不证明之前没有资源或未决副作用。基线没有可在重启后查询的持久化否定回执。已授权启动若只观测到 `exited` 且未记录过 `running`，也不能证明已经执行或从未启动。该申请保留在 recovering，已证实的资源退出和释放仍按 Provider 契约结算。
- 申请只消费已验签的取消事件及持久 `cancel_requested`。授权前在锁内核对取消；已有预留经 Provider 释放，取消先到时记录同键事实。若取消漏投，申请可继续推进。启动授权后沿用原生命周期边界。若来源 Job 已被其它 Runner 领取或正常完成，已接受申请仍可供给，实际 Job 归属由 Gitea 决定。已有终态回收及 Provider 硬额度授权继续按原有身份执行。
- Kernel 0.0.7 每次按不可变创建顺序读取最多 128 条待推进申请。原生游标在等创建时间下使用记录 ID 排序，同一申请状态变化不改顺序。五秒恢复节拍读取未决操作，事件、Provider 变化或人工操作唤醒等待申请。供给快照失败且仍有等待时保留推进信号。实例级令牌比对继续区分手动配置的仓库令牌和实例令牌；配置入口仍可验证托管设置，但手动保存并授权不证明已匹配当前实例。等待申请遇到令牌 API 的临时传输错误、限流或 5xx 时，由已有节拍重试。令牌不匹配和明确权限错误不会自动重试；失败本身不发出新唤醒。人工协调最多返回 32 条申请诊断及剩余条数。

## 文件和调用归约

| 基线机制 | 最终路径 |
| --- | --- |
| 全局费用流求解、目标差值、二次匹配、批次准入及需求收缩回收 | 每条有效事件一次持久申请，并为该申请选择一个 Provider 规格 |
| 调度读取 queued、running、Runner 列表及启动前重复匹配 | 签名事件到确认供给实测 0 次 queued GET、0 次来源 Job GET。实际执行观测与历史独立保留原有接口 |
| 多次全局求解 | 0 次求解。一次选择遍历中的每个活跃 Provider 提供一份公开供给快照 |
| 批次创建、启动及需求收缩回收 | 首次成功路径 1 次 create、1 次 start。额外恢复只针对确切操作。释放及清理由 Provider 负责 |
| 既有 Web 接口 | `reconcile.capacity_plan` 保留为 `null`，其余配置、资源与实际任务接口继续使用基线契约 |

相对 master，生产改动只在 `src/cluster`。去除 Rust 的 `#[cfg(test)]` 声明及其测试项后，非空生产源码从 4,692 行减至 4,309 行。Provider 各域、公共 Provider Base、Web、CLI、宿主实现、制品链、工作流和部署脚本的最终文件差异均为零。Cluster 的删除包括 `capacity_solver.rs`、`one_shot.rs`、旧 `authority` 归约路径和 `ac-library-rs`。测试删除了旧 A01 求解用例，保留相关 A02 Cluster 与 Gitea 探针。#27 严格契约和 #28 十分钟额度准入由各自 PR 维护；本次在 master 的 Kernel/SDK 0.0.7 与基线 Provider 契约上重新验证，未采用联合树结果。

## 人工切换与回滚

1. 暂停新队列与 webhook，停止旧 Cluster 前确认它的活跃资源、授权未决操作及清理义务已安全收敛。使用 Gitea 分派、Cluster 分配和 Provider 权威记录核对；未知归属或仍执行的资源阻止切换。核销切换前尚未投递或待重投的 Job，避免旧需求经新路径重复供给。
2. 停止 Cluster 后做离线备份，保留配置、凭据引用以及需要的历史。只在核对过的清单中登记可丢弃的 `store_cluster` 旧运行时记录，例如已确认过时的 Runner/占用投影、与历史无关的已收敛 Allocation。保留 `global` 配置、所需实际 Job 历史及引用、Provider 权威表、Kernel 其它域数据，以及仍需去重的已确认申请。不要整表按名称盲删。
3. 现有仪表盘历史引用 Allocation。如果保留在线旧历史需要保留旧格式 Allocation，先保留相关原始快照并向业主确认保留形式。A02 不转换该账本。清理范围或历史保留未决时暂停切换。确认完毕后只启动一个 Cluster，检查无旧任务重供给，再恢复投递。
4. 回滚时先暂停并核对本轮新增供给与 Provider 资源，保留切换后的权威证据；使用配对的旧程序及已确认的 Cluster 快照。已成功供给的 Job 不得因恢复旧快照重新投递。本次未执行任何生产清理或切换。

## 实测及证据边界

| 检查 | 结果 |
| --- | --- |
| 原生 Gitea webhook 载荷取证 | `da6abf8` 阶段使用 stock act_runner 0.2.13 记录了真实 queued、in_progress、success、cancelled、手动重投及两种重跑。实例级 Job ID 和 labels 取自观察到的 payload。 |
| CE → Web → Kernel → Cluster → Local | 确认人工 reconcile 不补未投递的 queued 需求。首次用签名测试消息承接真实 CE queued 记录，第二次由 CE 真实系统 hook 取得 Web 202。两个 Job 各有独立申请与资源。从第二个真实签名事件到确认供给，源 Job 点接口被隔离代理封锁，实测 queued 列表和来源 Job 点查各零次。重启后 16 次并发重投，持久化请求和分配逐字节一致。 |
| CE 实际交叉分派 | 供给期间来源 Job 点接口返回 503，四个申请实际确认且零次点查。恢复真实执行观察接口后，原生队列实际分派为 Job 1 → Runner 2，Job 2 → Runner 1，Job 3 → Runner 3。三条忙碌 Job 完成并释放；四个已确认申请通过 Cluster 重启保持原归属。第四个申请完成后收到签名取消测试消息仍保持完成，其未领取 Runner 在观察时仍活动。实验结束时的夹具清理由实验控制器执行，不计为自主退出。 |
| CE 取消及故障 | 真实 queued Job 在预留后取消，将 CE 取消事实作为签名测试消息送入 Cluster，同时注入创建回执丢失。原预留释放且零 Runner 注册。 |
| 明确拒绝与原预留清理 | 基线在首发 start 拒绝且释放后换 ID 并重新 create；Kernel 夹具也复现了首发 create 拒绝时换 ID。修复后两个拒绝用例均持久化原 ID 的 failed，候选可用、重投、重启和人工协调均没有第二次 create。start 拒绝用例只释放原预留。真实 CE 与 Local 也通过了 start 拒绝和释放，原 Gitea Job 仍为 queued。 |
| 令牌接口临时故障 | 真实 Kernel、健康的 Provider 夹具及隔离 HTTP 令牌端点分别注入一次和连续三次 HTTP 503。无需新事件，使用已有节拍恢复，一次 create/start，来源 Job GET 为零。基线单次 503 后没有再次访问端点，申请仍在 waiting。 |
| Kernel 0.0.7 与 fixture Provider | 602 条申请中 waiting 和 recovering 分别超过单回包预算。真实 Kernel 游标推进到兼容队尾，预留和启动各一次；受理阶段保持 recovering，收到 `running` 后才完成。模拟落库后未发送的 create 经重启和普通拒绝，持续使用原 provider/client_ref/operation_id。模拟来源 Job 点接口返回 503，点查为零。启动授权后收到取消，已确认分配仍可完成。此用例的 Provider 运行事实为模拟。 |
| Kernel 0.0.7 供给读取故障 | Provider 夹具分别在连续一次及三次快照读取时失败。签名 queued 后仅观察账本，使用原有五秒恢复节拍进入 create/start。未发送补充事件、人工 reconcile 或 Provider 通知。另验证先到的签名取消拦住相同 Job 的后续 queued。 |
| 发出前分配授权写入失败 | 在旧版 `6318761` 实测，真实 Kernel 拒绝第二笔写入后，解除故障并等待多个节拍，申请仍留在 `allocating`，create/start 为 0/0。修复后使用相同故障夹具，不发送新事件仍能沿原 ID 恢复，最终各调用一次。失败后收到签名取消的样本保留原 ID，create/start 仍为 0/0。 |
| 分配授权已提交、成功回执丢失 | Windows 透明 IPC 夹具仅截留真实 Kernel 的成功授权回执。确认为同键授权已持久化，Provider create/start 当时为 0/0。重启及重投后仍只有一个分配身份、一次 create 和一次 start。Provider 由夹具实现，记录及 Cluster 处理器为真实运行。 |
| 首次等待推进的存储故障 | Windows 隔离 Kernel 中注入首次分配点读失败、锁内申请重读失败、首次状态写失败、回退 waiting 成功但回执异常。故障时持久状态仍为 waiting，Provider 调用为零；无需新事件或人工 reconcile，均由原节拍恢复，按原 ID 各执行一次 create/start。 |
| 基线回归 | 40 项 Rust、168 项 Python、19 项 Web 测试通过。Rust 覆盖多规格、local-only、GPU、OS/arch、共享池与无关需求。 |

使用 `tests/probe_gitea_ce.py --a02-events`、`tests/probe_cluster_ce_windows.py --a02-crossed`、`--a02-redelivery` 配合 SDK 0.0.7 Node tarball、`--withdraw-before-start --lose-create-reply`，以及 `tests/probe_cluster_ce_windows.py --a02-start-fault rejected` 和 `tests/probe_a02_kernel.py`（`--provider-rejection create|start`、`--token-failures 1|3`、`--supply-failures 0|1|3` 或 `--allocation-write-fault reject|cancel|lost-receipt|waiting-read|locked-read|waiting-write|waiting-ack`）复现。丢回执夹具使用 Windows 命名管道。真实测试均在隔离实例且只执行合成 Job。

基线的已批准 CircleCI 宿主代码在运行后等待原生退出，公共 Runner 配置未提供空闲领取期限。未实测 #493 的实际云宿主、厂商结算、生产切换或 resident worker 的退出。厂商确定性缺口按既有契约记录，不作为本轮合并门槛。实际运行宿主、已部署版本与厂商侧释放能力的结论限于上述观察范围。
