# A02 运行契约与验收

基线为 master `cdb91d423ad2a740956b74093aa82610f5399e93`。本次归约以[业主复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674432130)与[撤回决策](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7674466694)为准。业务机制见 [A02 计划](CLUSTER_A02_SUPPLY_TASKS_PLAN.md)。

## 入口、供给和恢复

- 签名的 `workflow_job` 必须同时满足 `action=queued`、`workflow_job.status=queued`、同实例仓库、有效正数 Job ID 及非空 labels。Cluster 在确认接收之前按规范化实例 URL 与 Job ID 创建一个持久申请。CE 28.3.0 和 EE 28.4.2 的整次及单 Job 重跑均发出新的 Job ID，`run_attempt` 保留供取证。HTTP 503 后的实际手动重投正文相同、投递 ID 更新。观察窗口未见自动重投。没有有效投递时，人工 reconcile 和重启均不会从 Gitea 队列推断新需求。
- 一个推进者按所有 runs-on 标签匹配现有公开 `get_cluster_supply`，读取规格、占用、共享池与额度。等待不阻塞后续兼容申请。排序沿用现有额度优先级及确定顺序。Provider 仍执行自身准入。完成身份保留，Provider 通知、重投及释放均不再为同一需求分配。
- Cluster 先持久化归属、授权以及稳定的 client_ref 和 operation_id，再调用原有 `CreateResource` 与 `StartResource`。精确匹配同一资源、create/start 操作和 Runner 目标的 Provider `runner_runtime.phase=running` 即确认可执行供给。可用来源包括原调用回执和既有只读权威记录查询。创建预留、注册受理、`start_authorized` 仍是中间态。
- 在未中断的第一次调用中，基线明确的准入拒绝可证明尚未分配。恢复时只允许使用原 Provider 和稳定身份；普通拒绝、超时、空查询均不证明之前没有资源或未决副作用。基线没有可在重启后查询的持久化否定回执。已授权启动若只观测到 `exited` 且未记录过 `running`，也不能证明已经执行或从未启动。该申请保留在 recovering，已证实的资源退出和释放仍按 Provider 契约结算。
- 只有确切取消能在持久启动授权前停止供给。已有预留经 Provider 释放；取消先到时记录同键事实。若来源 Job 已被其它 Runner 领取或正常完成，已接受申请仍可供给，实际 Job 归属由 Gitea 决定。已有终态回收及 Provider 硬额度授权继续按原有身份执行。
- Kernel 0.0.7 每次按不可变创建顺序读取最多 128 条待推进申请。原生游标在等创建时间下使用记录 ID 排序，同一申请状态变化不改顺序。高频恢复读取未决操作，事件、Provider 变化或人工操作唤醒等待申请。人工协调最多返回 32 条申请诊断及剩余条数。

## 文件和调用归约

| 基线机制 | 最终路径 |
| --- | --- |
| 全局费用流求解、目标差值、二次匹配、批次准入及需求收缩回收 | 每条有效事件一次持久申请，并为该申请选择一个 Provider 规格 |
| 调度读取 queued、running、Runner 列表及启动前重复匹配 | 签名路径实测 0 次 queued GET、2 次确切 Job GET。真实执行观察仍可独立读取 running 和 Runner 列表 |
| 多次全局求解 | 0 次求解。一次选择遍历中的每个活跃 Provider 提供一份公开供给快照 |
| 批次创建、启动及需求收缩回收 | 首次成功路径 1 次 create、1 次 start。额外恢复只针对确切操作。释放及清理由 Provider 负责 |
| 既有 Web 接口 | `reconcile.capacity_plan` 保留为 `null`，其余配置、资源与实际任务接口继续使用基线契约 |

相对 master，生产改动只在 `src/cluster`。去除 Rust 的 `#[cfg(test)]` 声明及其测试项后，非空生产源码从 4,692 行减至 4,294 行。Provider 各域、公共 Provider Base、Web、CLI、宿主实现、制品链、工作流和部署脚本的最终文件差异均为零。Cluster 的删除包括 `capacity_solver.rs`、`one_shot.rs`、旧 `authority` 归约路径和 `ac-library-rs`。测试删除了旧 A01 求解用例，保留相关 A02 Cluster 与 Gitea 探针。#27 严格契约和 #28 十分钟额度准入由各自 PR 维护；本次在 master 的 Kernel/SDK 0.0.7 与基线 Provider 契约上重新验证，未采用联合树结果。

## 人工切换与回滚

1. 暂停新队列与 webhook，停止旧 Cluster 前确认它的活跃资源、授权未决操作及清理义务已安全收敛。使用 Gitea 分派、Cluster 分配和 Provider 权威记录核对；未知归属或仍执行的资源阻止切换。核销切换前尚未投递或待重投的 Job，避免旧需求经新路径重复供给。
2. 停止 Cluster 后做离线备份，保留配置、凭据引用以及需要的历史。只在核对过的清单中登记可丢弃的 `store_cluster` 旧运行时记录，例如已确认过时的 Runner/占用投影、与历史无关的已收敛 Allocation。保留 `global` 配置、所需实际 Job 历史及引用、Provider 权威表、Kernel 其它域数据，以及仍需去重的已确认申请。不要整表按名称盲删。
3. 现有仪表盘历史引用 Allocation。如果保留在线旧历史需要保留旧格式 Allocation，先保留相关原始快照并向业主确认保留形式。A02 不转换该账本。清理范围或历史保留未决时暂停切换。确认完毕后只启动一个 Cluster，检查无旧任务重供给，再恢复投递。
4. 回滚时先暂停并核对本轮新增供给与 Provider 资源，保留切换后的权威证据；使用配对的旧程序及已确认的 Cluster 快照。已成功供给的 Job 不得因恢复旧快照重新投递。本次未执行任何生产清理或切换。

## 实测及证据边界

| 检查 | 结果 |
| --- | --- |
| 原生 Gitea webhook | 使用 stock act_runner 0.2.13。记录了真实 queued、in_progress、success、cancelled、手动重投及两种重跑。实例级 Job ID 和 labels 取自观察到的 payload。 |
| CE → Web → Kernel → Cluster → Local | 确认人工 reconcile 不补未投递的 queued 需求。首次用签名测试消息承接真实 CE queued 记录，第二次由 CE 真实系统 hook 取得 Web 202。两个 Job 各有独立申请与资源。重启后 16 次并发重投，持久化请求和分配逐字节一致。 |
| CE 实际交叉分派 | 原生队列实际分派为 Job 1 → Runner 2，Job 2 → Runner 1，Job 3 → Runner 3。三条忙碌 Job 完成并释放；四个已确认申请通过 Cluster 重启保持原归属。第四个未领取 Runner 在观察时仍活动。实验结束时的夹具清理由实验控制器执行，不计为自主退出。 |
| CE 取消及故障 | 真实 queued Job 在预留后取消，注入创建回执丢失，原预留释放且零 Runner 注册。注入明确的首发启动拒绝后，原占位资源先释放再完成一次成功供给。 |
| Kernel 0.0.7 与 fixture Provider | 602 条申请中 waiting 和 recovering 分别超过单回包预算。真实 Kernel 游标推进到兼容队尾，预留和启动各一次；受理阶段保持 recovering，收到 `running` 后才完成。模拟落库后未发送的 create 经重启和普通拒绝，持续使用原 provider/client_ref/operation_id。Gitea 点接口及 Provider 运行事实在此用例为模拟。 |
| 基线回归 | 40 项 Rust、168 项 Python、19 项 Web 测试通过。Rust 覆盖多规格、local-only、GPU、OS/arch、共享池与无关需求。 |

使用 `tests/probe_gitea_ce.py --a02-events`、`tests/probe_cluster_ce_windows.py --a02-crossed`、`--a02-redelivery` 配合 SDK 0.0.7 Node tarball、`--withdraw-before-start --lose-create-reply`，以及 `tests/probe_a02_kernel.py` 复现。真实测试均在隔离实例且只执行合成 Job。

基线的已批准 CircleCI 宿主代码在运行后等待原生退出，公共 Runner 配置未提供空闲领取期限。未实测 #493 的实际云宿主、厂商结算、生产切换或 resident worker 的退出。实际运行宿主、已部署版本与厂商侧释放能力的结论限于上述观察范围。
