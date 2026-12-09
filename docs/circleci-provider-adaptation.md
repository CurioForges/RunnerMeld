# CircleCI 厂商域迁移与验收计划

基线：`c6b47f6389dbd87b7c8751b6b548a1fa335104f6`。目标是补齐免费算力聚合的最后一个现有厂商域，尤其是 macOS ARM64 原生构建能力。

## 目标与边界

- CircleCI 直接装配现有公共 ProviderDomain、ManagedRunner、公共处理器、状态发布与宿主运行时；仅实现厂商特有的额度、资源申请、观察、控制、释放及制品适配。优先复用 Azure/CNB 已验证机制，公共能力有确切缺口时才作最小补充并覆盖回归。
- 免费算力是唯一目标，不增加付费额度授权或付费资源调度。以真实厂商额度、共享并发和资源规格为准，无法确认免费准入时如实报告。
- Cluster 只求解容量并调用公共契约；Gitea 原生一次性实例级 Runner 自主接单。Web 仅渲染各域发布的数据，不添加厂商特判、硬编码价格或重置日期。无需修改 Kernel、迁移数据库、兼容旧生命周期或增加新域。
- 正常完成及取消后资源应收敛到释放，保留真实未知状态及已有恢复机制。不要求跨项目联合重启、任务续跑或跨系统事务协调。

## 实施顺序

1. 审查现有 `src/provider_circleci/{client,domain,state}.py` 及公共包。旧 client 已具备 collaborations、Insights、项目及 pipeline definition 查询、pipeline trigger、workflow 查询与取消；核对可直接保留的官方接口与字段，评估官方 SDK 是否适配实际能力。旧 state 的 last-30-days Insights、本地 UTC 月估算、固定 credits rate/软硬阈值均不是免费账期权威事实，不直接照搬。先落实官方接口、真实账期、免费余额、并发与资源规格的核对依据。
2. 确定实际可用的免费 macOS ARM64 规格及项目/pipeline 绑定，优先验证该平台；同时核实 Linux x64/ARM64、Windows x64 等现有规格，按实际免费准入发布能力，不把未验证规格写成永久不支持，也不预设虚假可用性。使用实际绑定的仓库、分支、pipeline definition，不取列表首项或写死默认分支作为事实。
3. 选择厂商原生支持的宿主控制及事实回传路径，复用公共 hosted_runtime/host_control 和现有安全凭证交付、原生 Runner 进程隔离、制品校验、优雅退出及身份清理机制。仅在确认真实接口支持后实现厂商差异。资源创建阶段只预留，启动阶段持久化稳定提交意图后申请计算资源；回执丢失时查原资源，不盲目重提。厂商域发布权威额度、规格、共享池、重置日期及实际计算占用时长（缺失则未知）。
4. 删除旧 CircleCI 独立生命周期、处理器、重复状态和额度估算路径，保留实际有用的厂商 API 适配。检查公共包的复用与净变化，不为了追求行数减少牺牲真实功能。
5. 在隔离测试环境完成真实链路后，单独滚动更新开发实例 8796 的 CircleCI 域，使用真实 Gitea Webhook 验收。保留其他域运行状态和持久数据。先做短任务，避免浪费免费 macOS 额度；调度开放以验收结果为准。

## 验收

- [ ] 官方接口与已有实现核对：明确可复用项、免费账期/余额、资源规格、并发和最小权限，实测读接口与宿主能力。
- [ ] 公共契约接入：预留、启动、观察、停止、释放及供给发布使用已有十个处理器，无第二套调度或生命周期；厂商信息由厂商域发布。
- [ ] macOS ARM64 原生真实闭环：Gitea Webhook → Cluster → CircleCI → 一次性 Runner 注册/领单 → 架构断言 → 注销/资源终态；记录真实云占用与任务时长、额度变化。
- [ ] 其他实际可用的免费规格完成对应真实短任务或明确未验收边界，不将参数测试当真机结果。
- [ ] 启动前取消、正常原生优雅退出、释放确认、提交回执丢失与身份清理使用已有机制；针对厂商差异验证，不重复所有公共层和跨项目极端测试。
- [ ] 公共机制与既有厂商相关测试通过，独立滚动部署与验收记录入 PR，确认无残留资源。
 
## 当前状态

仅建立迁移计划，未修改业务代码、未启动云资源、未验证 CircleCI 当前真实免费规格或账单接口。接口和计费语义以官方资料及实测为准，不把旧代码的常量当作已核实事实。

## 只读实测与接入边界

- 使用开发实例已有的 PAT 实测：身份、组织列表、项目、pipeline definitions、V3 资源目录均返回 200。项目属于配置的组织；现有 definition 的 config 与 checkout 都指向 `CurioForges/runner`。`circleci-project-setup` 只运行 `uname`，不是 Runner 宿主；默认分支也不能视为托管模板。托管提交应使用明确绑定的 definition 与分支，参数错误直接返回，不降级成不带参数的触发。
- [V3 资源目录](https://circleci.com/docs/api/v3/catalog.md) 支持按执行器查询硬件、镜像和 credits/min。实测 macOS `m4pro.medium` 为 6 vCPU / 28 GiB / 200 credits/min；Linux machine `medium` 与 `arm.medium` 均为 2 vCPU / 8 GiB / 10 credits/min，不能混用同名 Docker 规格；Windows `windows.medium` 为 4 vCPU / 15 GiB / 40 credits/min。目录是产品目录，不代表组织内的套餐准入、实际剩余或并发权利。
- [Free 计划与价格](https://circleci.com/pricing/) 及 [macOS 免费档默认规格公告](https://circleci.com/changelog/free-plan-default-macos-resource-class-changes-to-m4pro-medium-on-november/) 证明了产品支持，不证明目标组织的现行 plan 或余额。[官方 Insights API](https://circleci.com/docs/api/v2/) 明确说它不是账务报告。实测组织 Insights 能返回近 30 天消耗；V3 org / settings 不返回 plan、当前账期或剩余额度。[Usage API](https://circleci.com/docs/api/v3/usage.md) 提供指定日期范围的账务明细导出，不能在未验证账期和计划的情况下拿它反推余额。
- [Pipeline / Workflow API](https://circleci.com/docs/api/v2/) 可提交、观察和取消 CircleCI workflow。取消请求成功不等于算力已释放；需读取完整分页并确认同一 pipeline 的终态。Workflow 取消也不是 Runner 的原生优雅退出。宿主控制仍须使用公共签名帧，单独确认主机能安全收发控制和事实，不向流水线参数下发明文凭证。
- 此次只接入目录和显式流水线绑定客户端，未替换旧域生命周期或启动云资源。正式接入仍需证明目标组织只消费免费额度、实现复用公共宿主的 template 与事实通道，并完成真实端到端回收。

## 公共宿主试验进展

- 旧生命周期及手写额度投影已由公共 ProviderDomain 替换。CircleCI 只保留流水线提交/观察/取消和宿主传输。Mac ARM64 模板由官方编译接口实际验证：默认参数不产生工作流；明确的三项标记才生成 `m4pro.medium` 作业。此项不是云端执行。
- CircleCI 没有采用 Azure Build Properties 或 CNB Commit Annotation 作为通用接口。候选方案用已有 Gitea 的私有仓库存放加密引导与公共签名帧，不新开公网服务、不使用实例管理员令牌、不把令牌放进构建参数。模板放入受保护的宿主仓库分支后，将 `runnermeld-circleci-host` Context 锁定在该项目及该分支，排除 SSH rerun；Context 保存仅能写独立私有信箱仓的专用令牌。圈定后才做真机验收。
- 8796 已独立挂载 CircleCI 并验证真实目录，Cluster、Web、CNB、Azure 进程未重启。CircleCI 保持禁止调度，额度显示未知。尚未核实目标组织的 Free 套餐/实账余额，未消耗 CircleCI 算力。后续验证还需确认私有信箱与 CircleCI Context、模板保护分支，并跑完一次性 Runner 的真实注册、接单、停止、释放与清理。

## 免费额度对账（不依赖余额 API）

- [CircleCI Free 文档](https://circleci.com/docs/guides/plans-pricing/credits/) 给出常规月度 30,000 credits。管理员明确确认所绑定组织使用 Free 套餐后才参与调度；单独的开源额度不叠加、不触发付费池。组织账单汇总以保守口径扣除整组织消费，未尝试把混合消费猜分到不同的额度池。
- [V3 Usage API](https://circleci.com/docs/api/v3/usage.md) 以本月起始到当前 UTC 时间申请整组织导出，每个 UTC 日最多一次，先持久化请求意图；重启或轮询继续同一导出。成功且全部分片解析后原子替换账单汇总。精确按 CircleCI Job UUID 对齐已入账任务，不使用滚动 Insights。真实 PAT 成功下载 8 个 CSV 并解析出 `TOTAL_CREDITS`。
- 启动前按规格费率乘 [Free 的一小时作业上限](https://circleci.com/docs/reference/configuration-reference/#jobs) 预留；已结束且有 CircleCI 宿主起止时间时按秒估算，未入账就保留。报告包含终态同一 Job UUID 后用厂商账单替换本地估算。异常/无效/缺失账单不按零处理，过期即暂停新分配；避免月末最后一小时新分配。额度按“官方账单 + 未入账估算 + 运行预留”计算，标为估算，不能覆盖组织中其他项目尚未入账的即时消耗。Cloud 侧 Free 套餐本身是最终不产生付费的保障。
