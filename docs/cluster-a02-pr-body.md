## Cluster A02

将全局容量求解、目标差值与二次匹配替换为单一申请推进路径。一个经签名验证的 queued Job 执行身份持久化为一个申请，最多确认一个兼容的一次性资源。Gitea 原生派单，供给申请与实际执行记录分别维护。

本 PR 只改 Cluster、相关测试及文档。以 master `cdb91d423ad2a740956b74093aa82610f5399e93` 为基线，这轮在已归约的 `da6abf8` 上落实[最终复审](https://github.com/CurioForges/RunnerMeld/pull/29#issuecomment-7677959095)。Provider、Kernel、Web、Runner、宿主及制品链无改动，#27/#28 独立。

- 供给和恢复只使用已持久化的事件。取消依据签名事件及持久 `cancel_requested`；启动授权前可取消并由 Provider 释放已有预留，授权后沿用既有生命周期。实际执行观察及历史查询继续使用原有接口。
- 供给快照读取失败且仍有等待申请时保留推进信号，在已有五秒恢复节拍重试。结果未知的操作仍按原 Provider 和原身份恢复，按现有契约处理。Cluster 发出前若分配授权未落库，保留原 ID 回到 waiting；若授权已提交但成功回执丢失，则继续使用原记录。Provider 独立确定本次算力申请的结果。明确的首发拒绝会持久化该申请的内部失败结果并保留原身份，已有预留按原操作释放。同一需求不重新申请，Gitea Job 状态保持独立。
- `reconcile` 推进已有申请和分配，部署切换前人工核对需要保留的历史和可清理的旧 Cluster 运行时状态。

## 验收

| 验证 | 结果 |
| --- | --- |
| 隔离 CE 28.3.0、stock act_runner 0.2.13、Kernel/SDK 0.0.7 | 来源 Job 点接口被隔离代理封锁时，真实签名 queued 供给到确认有 0 次 queued 列表 GET 和 0 次来源 Job GET。实际交叉领取、带预留的取消、重启及 16 次并发重投均通过。 |
| 隔离 Kernel 与 Provider 夹具 | 一次和连续三次供给快照读取失败，均在没有新增唤醒时恢复。已验签的先到取消阻止后到 queued；启动授权后取消不撤销已确认供给。602 条申请的分页及原身份恢复通过。 |
| Kernel 存储及 IPC 故障夹具 | 复现旧版第二笔本域写入失败后无法自行推进。修复后，明确未提交与已提交但成功回执丢失均保留原身份，最终各执行一次 create/start；签名取消样本执行零次。 |
| 首发拒绝与令牌故障 | 真实 Kernel 夹具的 create/start 明确拒绝分别只调用一次 create；真实 CE 与 Local 的 start 拒绝只调用一次 start、未注册 Runner 并释放同一预留，Gitea Job 仍在队列。令牌端点一次或连续三次 503 自动恢复，期间无新事件，来源 Job GET 为零。 |
| 回归 | Rust 40、Python 168、Web 19 项通过。 |

[设计](docs/CLUSTER_A02_SUPPLY_TASKS_PLAN.md)和[验收、差异及切换说明](docs/cluster-a02-acceptance.md)包含复现方式与证据边界。厂商结果确定性沿用现有契约，独立缺口不是本轮合并门槛。未验证真实云宿主、厂商账单或生产切换。保持草稿供复审。
