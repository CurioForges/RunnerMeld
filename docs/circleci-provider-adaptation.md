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
 
## 只读实测与接入边界

- 使用开发实例已有的 PAT 实测：身份、组织列表、项目、pipeline definitions、V3 资源目录均返回 200。项目属于配置的组织；现有 definition 的 config 与 checkout 都指向 `CurioForges/runner`。`circleci-project-setup` 只运行 `uname`，不是 Runner 宿主；默认分支也不能视为托管模板。托管提交应使用明确绑定的 definition 与分支，参数错误直接返回，不降级成不带参数的触发。
- [V3 资源目录](https://circleci.com/docs/api/v3/catalog.md) 支持按执行器查询硬件、镜像和 credits/min。实测 macOS `m4pro.medium` 为 6 vCPU / 28 GiB / 200 credits/min；Linux machine `medium` 与 `arm.medium` 均为 2 vCPU / 8 GiB / 10 credits/min，不能混用同名 Docker 规格；Windows `windows.medium` 为 4 vCPU / 15 GiB / 40 credits/min。目录是产品目录，不代表组织内的套餐准入、实际剩余或并发权利。
- [Free 计划与价格](https://circleci.com/pricing/) 及 [macOS 免费档默认规格公告](https://circleci.com/changelog/free-plan-default-macos-resource-class-changes-to-m4pro-medium-on-november/) 证明了产品支持，不证明目标组织的现行 plan 或余额。[官方 Insights API](https://circleci.com/docs/api/v2/) 明确说它不是账务报告。实测组织 Insights 能返回近 30 天消耗；V3 org / settings 不返回 plan、当前账期或剩余额度。[Usage API](https://circleci.com/docs/api/v3/usage.md) 提供指定日期范围的账务明细导出，不能在未验证账期和计划的情况下拿它反推余额。
- [Pipeline / Workflow API](https://circleci.com/docs/api/v2/) 可提交、观察和取消 CircleCI workflow。取消请求成功不等于算力已释放；需读取完整分页并确认同一 pipeline 的终态。Workflow 取消也不是 Runner 的原生优雅退出。宿主控制仍须使用公共签名帧，单独确认主机能安全收发控制和事实，不向流水线参数下发明文凭证。
- 此次只接入目录和显式流水线绑定客户端，未替换旧域生命周期或启动云资源。正式接入仍需证明目标组织只消费免费额度、实现复用公共宿主的 template 与事实通道，并完成真实端到端回收。

## 原生 API 验证与部署边界

- 原始计划要求优先使用厂商原生宿主接口，并未要求信箱仓库。已删除私有仓库中转、附加令牌和 CircleCI Context 配置，不再将它们作为部署前置条件。厂商 PAT 和准入状态留在控制端内核，不把 PAT、Runner 注册凭证传给流水线参数。
- 使用现有 CircleCI 项目、原有 PAT 和 [官方 Pipeline / Workflow APIs](https://circleci.com/docs/api/v2/) 进行真实测试。Build #188 在排队时取消，作业未启动即到取消终态。Build #189 的 Job #177 运行在 `m4pro.medium`，实机证据 `Darwin/arm64`；从开始到停止约 41.4 秒。原生 API 取消正在运行的 workflow 后，读回 job、workflow 和 run 的取消终态。两次都未注入任何凭证，也未创建仓库。首次提交后观察接口可短暂 404，不能将其解释为未受理或自动重提。
- Job #177 能访问既有 Gitea HTTPS 地址。匿名请求版本 API 收到 403；同一入口从 HUR 匿名复测返回“只允许登录用户调用 API”，不是链路不通。这项测试不证明原生 Runner 已注册。8796 对外可达的控制入口也未验证，现有 webhook 地址是局域网地址。
- 正式路径复用公共一次性 Runner 生命周期；原生 CircleCI API 负责算力提交、观察和取消，不把“取消工作流”冒充 Runner 优雅退出。注册凭证按次从内核交给宿主的受认证通道尚未部署；没有可信通道时 CircleCI 不发布可调度规格。本次未开启 8796 自动调度、未启动原生 Gitea Runner。

## 免费额度对账（不依赖余额 API）

- [CircleCI Free 文档](https://circleci.com/docs/guides/plans-pricing/credits/) 给出常规月度 30,000 credits。管理员明确确认所绑定组织使用 Free 套餐后才参与调度；单独的开源额度不叠加、不触发付费池。组织账单汇总以保守口径扣除整组织消费，未尝试把混合消费猜分到不同的额度池。
- [V3 Usage API](https://circleci.com/docs/api/v3/usage.md) 以本月起始到当前 UTC 时间申请整组织导出，每个 UTC 日最多一次，先持久化请求意图；重启或轮询继续同一导出。成功且全部分片解析后原子替换账单汇总。精确按 CircleCI Job UUID 对齐已入账任务，不使用滚动 Insights。真实 PAT 成功下载 8 个 CSV 并解析出 `TOTAL_CREDITS`。
- 启动前按规格费率乘 [Free 的一小时作业上限](https://circleci.com/docs/reference/configuration-reference/#jobs) 预留；已结束且有 CircleCI 宿主起止时间时按秒估算，未入账就保留。报告包含终态同一 Job UUID 后用厂商账单替换本地估算。异常/无效/缺失账单不按零处理，过期即暂停新分配；避免月末最后一小时新分配。额度按“官方账单 + 未入账估算 + 运行预留”计算，标为估算，不能覆盖组织中其他项目尚未入账的即时消耗。Cloud 侧 Free 套餐本身是最终不产生付费的保障。

## 不依赖公网回调的 Context 验证

- 首选改为已绑定 CircleCI 项目的临时 Context，不新建仓库，不增加长期 PAT。流水线参数仅带 Context 名和资源指纹。原生 approval 作业先阻止计算启动；按实际 run ID、项目、分支和禁止 SSH 重跑安装策略，回读策略后才写 Secret，再批准宿主作业。
- 真机模拟：同一项目和同一个模板分支，Job #183 通过假凭据断言；Job #185 使用同一 Context 名但不同 run ID，被 CircleCI 判为 unauthorized，started_at 为空。测试只用虚拟值，不打印 Secret。删除后使用按组织和准确名称过滤的 Context 清单确认不存在。
- Context 只在作业启动时交付。运行中的任务仍靠一次性 Runner 自然收尾。取消 CircleCI workflow 不等同于 Runner 优雅退出；未核实空闲或未启动时不能用它替代优雅退出。不得绕过公共 ManagedRunner 的持久化启动许可或凭 CircleCI 作业 running 宣告 Runner 就绪。
- 当前是已验证的交付原语，尚未切换 8796，尚未使用真实注册凭据。旧回调部署不是新路径的前置条件。

- 原生审批路径：公共 ManagedRunner 先持久化 start_authorized，然后厂商适配器向仅匹配该运行的 Context 交付封装的启动参数，最后批准原生作业。固定模板宿主校验 run/workflow/commit 后复用 HostedRunner，事实走 CircleCI 已绑定原生作业的步骤输出及现有签名帧。厂商作业 running 不等于原生 Runner ready。生效的 Context 在确认注册时删除，终态再执行保底清理。首轮受控切换前无默认自动开启。
- 原生宿主模板：现有 CurioForges/runner 的 dot/circleci-native-context-host 分支，首个验证版本 c5789c2。仅正常一次性运行路径，执行中优雅退出依赖该单完成，不把取消执行当作优雅退出。

### 真实 macOS ARM64 验收

8796 仅滚动 CircleCI 厂商域，未部署回调监听；旧网关路径已撤除，Gitea 主页仍正常。使用现有宿主仓库模板 eaeeb6295b1ec14eea4811b9544650ca2f0a1e3e，已确认的 Free 额度内，Gitea [测试 #350](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/350) 的 Job #576 由原生 Runner #431 成功完成。CircleCI 原生 job #193：2026-12-09 13:01:01.868 UTC 至 13:01:35.452 UTC（33.584 秒宿主占用，112 credits 本地估算，正式账单待日对账），workflow/run 均成功终态。Runner 以准确 ID 查询已为 404；临时 Context 按组织和名称查询确认为空；资源 released / cleanup complete；测试后自动接单恢复关闭。

前两次 Mac #187、#191 分别暴露 Xcode 镜像缺 Rust、旧工具链早于标准库文件锁的 1.89 最低版本，均未注册 Runner，已回收。验证范围是注册、正常接单、自然退出和释放；不宣称已验证执行中主动优雅停止或其他架构。

### Free 规格矩阵与部署边界

| RunnerMeld 规格 | CircleCI VM | 执行环境 |
| --- | --- | --- |
| Linux x64 | `medium` | Ubuntu 24.04 x64 |
| Linux ARM64 | `arm.medium` | Ubuntu 24.04 ARM64 |
| Windows x64 | `windows.medium` | Windows Server 2022 x64 |
| macOS ARM64 | `m4pro.medium` | Xcode 16.4 / Apple Silicon |

- 以上是 PR 计划列出的四个系统/架构组合，不枚举同架构的性能档位。准入从 CircleCI 官方目录读本规格费率，共享一份 Free 账本；RunnerMeld 默认上报组织共享 3 个并发，macOS 仍只允许 1 个；可在厂商设置中调整，且不超过 [CircleCI Free 公开上限](https://circleci.com/pricing/)；活动数来自本域已管理及已预留资源，不冒充 CircleCI 全组织实时在用数。
- 一条原生审批与短期 Context 路径，按规格选择一个真实 VM。旧 HTTP/OIDC 回调、监听器、开关、旧宿主入口和依赖已经移除。无额外仓库、网关或长效凭证。
- 使用公共 Unix/Windows 运行时及同一个原生 Runner 事实格式。CircleCI 原始 VM Job 开止时间提供计算实例实际占用时长，与 Gitea 工作流执行时间及最终账单区分。
- 正常路径由一次性 Runner 执行完自行退出，再回收原生资源。审批前取消与明确硬限制另行处理，不把业务运行中主动停止列作正常交付前提。

### 四规格真实复验（2026-12-09）

| 规格 | Gitea 工作流 | CircleCI Job | 原生 Runner | VM 实际占用 |
| --- | --- | ---: | ---: | ---: |
| linux-x64 | [#351](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/351) | #195 | #432 | 45.525 秒 |
| linux-arm64 | [#352](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/352) | #197 | #433 | 38.946 秒 |
| windows-x64 | [#354](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/354) | #201 | #434 | 146.347 秒 |
| macos-arm64 | [#355](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/355) | #203 | #435 | 35.168 秒 |

四次均由真实 Gitea Webhook 驱动 Cluster，使用独立 CircleCI VM 和公共一次性 Runner。Gitea 与 CircleCI 成功终态、签名注册/运行/退出事实、按 Runner ID 查询 404、临时 Context 精确列表为空，以及资源释放与清理完成均已核对。这里的耗时是 CircleCI VM Job 占用时间，不是 Gitea 步骤耗时或最终账单。

前一次 Windows #199 因镜像默认 Rust GNU 工具链缺少 dlltool 失败，未注册 Runner。切换有校验的官方 MSVC 编译器后重验，不把首次失败记作通过。Linux 首轮暴露了 CircleCI stdout 可能把终端控制前缀与注册帧拼在同一行：现只解释来自准确原生 Job 步骤且验签成功的帧，补齐了公共清理收尾。两个历史 Linux Runner 均经签名核出 ID 并查到 404。未人工删除测试 Runner。

8796 只滚动 CircleCI 域，其他域进程未重启。测试时暂时暂停竞争厂商接单，测试后恢复，CircleCI 自动接单恢复测试前的关闭状态。四个模板已通过厂商官方编译，Python 回归 143 通过、1 跳过，另 533 个子用例通过。

CircleCI 配额卡统一按 Linux VM Medium（10 点/分钟）展示等效分钟数，向下取整。官方点数、未入账扣减、每个规格的准入和实际扣点口径不变。

### 8796 启用后的三并发实测

[Gitea #356](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/356) 验证了 linux-x64（CircleCI #205 / Runner #436）、linux-arm64（CircleCI #207 / Runner #437）、macos-arm64（CircleCI #209 / Runner #438）。Gitea 三任务执行重叠 43.0 秒，CircleCI 三个 VM 重叠 75.6 秒。三个任务和三个原生 Job 均成功，自然退出后 Runner 按 ID 查询为 404，Context 精确列表为空，厂商资源全部释放。测试结束后 CircleCI 保持启用，共享上限 3；CNB 恢复原接单与额度状态。
