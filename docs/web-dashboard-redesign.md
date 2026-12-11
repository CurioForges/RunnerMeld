# RunnerMeld 仪表盘重设计

页面顺序为 **数据分析卡 → 厂商矩阵 → 运行器矩阵 → 统一任务列表**。Web 使用 Cluster 与厂商域返回的数据。保留连接提示、页头和厂商刷新、设置导航和任务跳转。

## Web 数据与状态清单

| 区块 | 权威数据源 | 已可用字段或状态 | 边界与展示规则 |
| --- | --- | --- | --- |
| 连接与更新时间 | /api/overview，Web 汇合拥有者快照 | kernel_connected、view_status（complete / incomplete）、cluster.online、observed_at；Gitea webhook / registration 状态 | 状态未齐时标注「更新暂不完整」，不要把空数组当作零负载；保留刷新入口 |
| 顶部数据分析卡 | Cluster 的仪表盘快照，来自 active_tasks | 已有实时资源列表与四阶段事实，**没有独立汇总字段** | 首版由 Cluster 从同一批快照返回创建中、执行中、回收中的计数，按资源去重，不新增查表。Web 只画数字和分段图。缺数据时不画 0；不把当前加载的一页当全局统计 |
| 厂商状态 | 各厂商的 get_web_view → /api/overview.providers | 名称、online/enabled、status、status_reason、updated_at、规格是否可分配和原因 | 动态按返回厂商绘制，不硬编码厂商名单、规格和额度 |
| 运行器矩阵 | Cluster → cluster.matrix_slots，厂商域提供规格与共享池 | 厂商、规格、OS/架构、槽位、池、matrix_state、constrained_reason；已分配 Runner 的身份 | 分类用 Cluster 的状态：可用、受限、离线及生命周期；共享池的多个规格是替代选项，不能把矩阵格子相加当成实际并发 |
| 厂商额度与并发 | 厂商 → quota.dimensions / shared_pools / specs | 总量、已用、剩余、单位、reset_at 或 reset_date；展示用数值/单位/比例、池 limit/occupied/active/reserved、规格 capacity | 直接使用厂商域给出的额度、日期和单位。每个方块代表该规格并发上限中的一个名额。共享池里的规格互为备选，实际并发仍受池上限约束。缺少容量的规格留空 |
| 任务身份 | Cluster → active_tasks、/api/history.jobs、SSE history_task | allocation_id、job_id、name、url、runner_name、provider_id、spec_id、os、arch | 同一 allocation_id 在统一列表只出现一次；未接单时保留占位卡，不编任务名 |
| 任务阶段和结果 | Cluster 投影，结果来自 Gitea、释放事实来自厂商域 | phase：创建中 / 执行中 / 回收中 / 已释放；独立 conclusion：成功 / 失败 / 取消 / 跳过等 | 不新增「未知」生命周期；阶段胶囊未到段为灰色，当前段用动效，不靠不断切换字体；提供无障碍文字语义 |
| 时间戳 | Cluster → 任务投影 | 活动卡有 allocation_started_at（创建时间）；任务有 started_at_ms（开跑）、completed_at_ms（结束）、release_confirmed_at（确认释放） | 历史卡目前缺 allocation_started_at，补到既有 Cluster 投影、复用已经读取的 allocation，不另建查询。显示本地日期与时间；缺值留空，不用排序键或当前时间补造 |
| 执行与计算耗时 | Cluster/Gitea duration_ms；厂商 compute_usage.duration_ms | 执行耗时与厂商返回的计算用量分开 | 创建时计时可从资源创建时间开始，但应标「已等待」或「创建耗时」，执行中使用真实开始时间，结束后用权威值覆盖。厂商没有返回计算用量就不估算 |
| 分页与实时更新 | /api/history.next_cursor；/api/events SSE | dashboard、history_task、history_reload；按游标返回的历史页 | 活动和历史同一任务列表，保留首屏自动加载、滚动续页与重连恢复。不要新增轮询、全量历史查询、浏览器推算成功率 |

**本轮不做**全历史任务总数、过去 24 小时成功率、跨厂商消耗或排队时长：目前没有相应权威汇总或时间戳。分析卡首版显示实时工作负载和数据更新时间；不要硬加没有来源的趋势。

## 视觉及验收

- 厂商矩阵展示状态、配额与共享池，并提供厂商设置和刷新。卡片右下角按系统、架构和规格分组绘制一排容量方块，与底部文字同排。规格名称和容量随方块提供无障碍说明。桌面卡片同排等高，手机单列依内容自然展开。独立运行器矩阵按厂商分组展示规格、槽位和实时状态。
- 以状态变化驱动动效：首屏可以轻量入场，矩阵和任务按稳定键过渡；心跳或重复快照不重播。保留滚动位置、焦点与设置入口，尊重 prefers-reduced-motion；颜色以外也能读出状态。
- 最小数据改动只限 Cluster 已有 Web 投影的阶段计数与历史创建时间，不改调度器、厂商逻辑、历史数据库或生命周期。新旧页面所需接口和事件兼容。
- 用隔离数据验证宽屏、手机、空数据、断连/恢复、权限不足时的设置、共享池占满、每个生命周期和缺时间字段的任务卡。保留链接安全、键盘操作和可点击的重试/分页兜底。
- 跑 Web 现有测试和新增回归；如更动 Cluster 投影也跑其 Rust 测试。留桌面与手机预览，验证状态动效与 reduced motion。此 PR 不直接切换 8796，不合并。
