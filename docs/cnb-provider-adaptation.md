# CNB 厂商域适配与验收计划

基线：`e041e88485e7a3109458dabd3d964b8345f32bc1`。本 PR 只迁移 `provider_cnb`，不移植 Azure 的厂商交互逻辑，不改 Cluster 调度、Web、Kernel、SDK 或其他厂商域。以 [Provider 基础包构建规范](provider-base-construction.md) 为契约，以 Local 为装配参考，以 Azure 的[真实闭环](azure-provider-adaptation.md)为验收参考。

## 现有代码与待核实的事实

| 项目 | 现有实现 | 本轮核实 |
| --- | --- | --- |
| 免费额度 | `CnbClient` 已调用组织级 `/-/charge/quota` 和 `/-/charge/volume` | 用授权开发组织只读验证字段、时间范围、计量单位、已用与冻结量，以及付费用量是否可能发生。组织汇总与仓库明细不能互相替代。 |
| 云原生开发 | 已有工作区启动、查询、停止、删除、访问凭据解析 | 核实真实工作区的身份、可选规格、宿主访问能力，以及停止/删除分别何时才实际释放资源。 |
| 云原生构建 | 已有触发、状态查询、取消 | 保留已验证的交互和旧资源收尾；分别核实构建额度和控制能力，不用构建取消冒充原生 Runner 优雅停止。 |
| 公共机制 | 已共用部分存储和同伴连接，域入口仍重复装配处理器和资源管理 | 直接导入公共包，不在 CNB 再保留一套生命周期。 |

资料：[CNB OpenAPI](https://docs.cnb.cool/zh/develops/openapi.html) · [云原生开发与构建的区别](https://docs.cnb.cool/zh/workspaces/workspace-vs-build.html) · [计量与额度](https://docs.cnb.cool/zh/pricing.html)。CNB 文档区分开发与构建两套用量；具体账户可用规格和剩余额度以实测为准，不用官网默认数字当账户余额。已有 API 不因换公共包而无故重写；新调用用公开契约核对。

## 实施顺序

1. **核对厂商能力。** 优先调查现有工作区路径。用授权开发环境验证只读额度、规格和访问证据；核实是否能在真实宿主安装并运行公共 `host_runtime`、绑定资源身份和传递控制指令。开发工作区与构建任务的差异先实测，再决定需要哪一个路径完成首条闭环。
2. **装配公共 ProviderDomain。** 域入口导入公共十个处理器、权威存储、供给事实和 Runner 生命周期。CNB 只负责规格/额度事实，以及资源申请、定位、宿主操作、状态观察和真实释放。保留既有资源的定位和回收路径，不新增独立状态机或调度器。
3. **只用免费容量验一单。** 复用可用开发环境和测试 Gitea，从 Gitea 真任务触发，观察 Cluster 分配、原生一次性 Runner 注册/启动、任务成功、回收完成。核实同一分配、CNB 资源和 Gitea Runner 的身份能对应，不能只看流程成功。
4. **验证失败和恢复。** 覆盖排队撤销、明确拒绝与结果未知、重启识别原资源、忙时优雅停止、终态释放和 Runner 记录清理。看真实资源和用量事实，不拿模拟测试代替真实闭环。

## 验收清单

- [ ] 利用已有组织级 API 实测免费余额与规格，区分开发与构建用量；不引入付费槽，不猜测额度。
- [ ] CNB 直接装配公共十个处理器，并继续使用统一配置注册、存储与通知。
- [ ] 记录一条真实 Gitea Job、Runner ID 和 CNB 资源 ID 的闭环证据，确认资源已实际释放。
- [ ] 关键失败用例可复现且不会重复申请、误停任务或遗留资源。
- [ ] 现有 CNB 配置与旧资源收尾兼容；凭证不进入日志或制品。

## 审查结论与复用边界

| 从哪里取 | 怎么处理 |
| --- | --- |
| [CNB 官方 Python SDK](https://cnb.cool/cnb/sdk/python-cnb) | 固定 `python-cnb==1.29.15`，直接用 `charge`、`workspace`、`build` 三组服务。工作区的启动、详情、列表、停止、删除，以及构建的启动、状态、取消都有方法；不需要保留第二套手写 HTTP 路由或为 SDK 新增服务进程。SDK 同步调用放到线程，保持现有异步接口；读可重试，写不自动重放。 |
| 原有 `client.py`、`state.py` | 保留对上层的调用签名、SSH 地址转换、配置字段与校验、真实组织额度字段映射。规格由实际仓库和厂商能力确定：配额字段能证明某一类资源的额度，不能证明分支、架构或并发。 |
| Local / Provider base | 直接复用 `ProviderDomain`、`register_handlers`、`SupplyFacts`、`ManagedRunner`、`ProviderStore`、`host_runtime` 及统一 Runner 环境。CNB 装配只提供供应事实、精确资源定位、宿主命令和释放证据，不复制公共状态机。 |
| 原有 `domain.py` | 保留 CNB 特有的工作区与构建 SN、事实读取/释放语义。旧 create 内直接申请资源、两套后台轮询、停止请求后直接宣告 stopped，不是公共生命周期应继承的实现。Azure 只参考其验收方式，不搬 Azure SDK 或邮箱协议。 |

旧库的现有凭证已通过 SDK 真实读取：工作区和构建的 CPU 额度是两个独立桶，组织用量返回已使用与可选的冻结字段。实测的单条工作区记录为 closed，详情返回 404；这不证明 SSH 能登录。Git 分支列表使用当前 token 返回 403，但组织额度和工作区列表可读，不能把这几个权限混为一谈。

三个实施重点：

- 严格免费只认 `QuotaItem.free`，不能回退到包括付费额度的 `total`。工作区按 `dev_*`，普通构建按 `ci_*`；不能用工作区的余量替构建放行。
- 旧构建提交把分支固定为 main。历史记录确有 `MIDDLEWARE_SHA … GetCommit: not found`，而失败记录未持久化 mode，不能把这些历史错误归给 Workspace。工作区 Start 的 SN 只在新建时返回；没有新 SN 的响应不证明资源归 RunnerMeld，不能接管或删除既有用户工作区。
- 计算真实可用、原生 Runner 退出、CNB 计算资源已释放是三条不同事实。先核实专用工作区的身份和 [CNB 官方 SSH 指纹](https://docs.cnb.cool/zh/workspaces/fingerprint.html)，再复用公共宿主制品；不靠工作区启动 HTTP 200 或停止请求成功来代替端到端验收。

### 首次云端试跑（只验证宿主能力）

ARM64 测试分支没有现成工作区；确认开发 CPU 总额度等于免费额度后，只提交一次。CNB 分配了新 SN，但该 SN 的构建状态进入 `error`，没有可访问的工作区或 SSH 参数。停/删返回 400；随后查到同一 SN 仍处于 `error`、完整工作区列表中没有该 SN，开发 CPU 用量未变化。此项不是释放成功流程或 Runner 验收。现有令牌读取分支和该次构建日志均返回 403，未取得启动失败的根因。下一步从测试仓库的分支和流水线日志确定有效宿主，再接入公共处理器链路。

8796 更换令牌后，分支列表和原失败流水线的历史接口均返回 HTTP 200。分支列表只有 main，单查 arm64 返回 HTTP 404（2004001）。原 SN 指向 arm64，持续时间为 0，未运行任何阶段。后续应先核实请求分支存在，再验证宿主架构，不能把 main 当作 ARM64 的隐式替代。

### Workspace 真机验证

- 以确认存在的 main 为起点新建专用临时分支，不复用或删除原有 main 工作区。使用组织开发免费额度，不触发普通构建、不打开 8796 CNB 自动调度。
- Linux x86_64 工作区提供 cnb.space SSH 入口。校验 CNB 官方 SSH 指纹后，非交互 SSH 成功。通过同一连接上传并校验公共 Linux 宿主 ZIP，实际调用公共 host_runtime prepare 成功；这不是 Gitea 原生 Runner 的端到端验收。
- 回收必须在停止受理后等待工作区列表报告 closed，才用同一条记录的 pipeline_id 删除。删除后全页核对工作区已不存在，再删除本次创建且未变更的临时分支。
- SSH 代理在验证中接受 CNB 下发的临时登录名，不要求额外 SSH 私钥；登录名按凭据处理，不进日志。宿主到 Gitea 的 DNS/TLS/HTTP 通路可达，匿名版本接口与 HUR 一样返回 403，而 HUR 带现有管理员权限的 API 为 200。仍需实际注册 Runner 并跑一单确认应用层链路。

### NPC 对照试验

- 现有令牌调用原生 NpcStart，CNB 明确返回 HTTP 403 / 10023，缺 repo-npc-start:r；未产生构建 SN。只读冒烟不需要提升到工作模式；按官方文档，原生 NPC 的 CPU 计入开发池，模型调用另计 AI Credits。
- 对照使用 BuildStart，传入 CodeBuddy 身份和 workMode=false，给 main 提交一条不调用模型的沙箱脚本。该次流水线真实成功（约 12.1 秒），构建状态未返回 NPC 身份，组织计量只观察到普通构建增加 80 核秒，开发与 AI 用量均未变化。这只能证明本次参数未获得 NPC 计费，不能推断原生 NpcStart 的实测计量。
- SDK 的 Git 分支详情实际返回 refs/heads/main，校验接受同一分支的短名或完整引用，不接受其它分支。另记录：部分构建状态响应的 labels 包含数字，SDK 1.29.15 DTO 将其声明为字符串；本次用 OpenAPI 响应核实终态与计量，不把 SDK 解析失败当作资源仍在运行。

更换含 repo-npc-start:r 的测试令牌后，原生 api@npc 以 CodeBuddy、workMode=false 真机执行成功。CNB 记录运行 5.323 秒，调用方约 10.7 秒观测到成功，npc go 阶段日志出现预期测试标记。本次完整样本的组织用量变化：开发 CPU +24 核秒、构建 CPU +0，观察窗口内未见 AI Credits 变化。另一次提前停止的原生样本也只观察到开发 CPU +8 核秒。两次已确认终态；没有部署、没有启用 8796 CNB 调度，也没有将 NPC 当作原生 Runner 入口。

### 自定义 NPC 承载一次性 Gitea Runner

- 在独立私有测试仓定义原生 api@npc 固定流水线，不调用模型。调用方不传流水线定义，CNB 从 NPC 所属仓库默认分支读取。只使用测试仓库级 Gitea 注册令牌，不传管理员令牌；未改 8796 的配置或调度。
- 默认 NPC 镜像内原生 act_runner 0.2.13 已完成 Gitea run #302 / job #518 / runner #387。公共 supervisor 在默认镜像加载时缺少 GLIBC_2.39，裸 Runner 的成功不是公共运行时验收。
- 换用 python:3.12-trixie 后，固定校验和的 Linux x64 公共 host ZIP 和 Runner 二进制通过校验；公共 host_runtime 注册、supervisor prepare、spawn、inspect 均执行，最终见证为 exited。Gitea run #304 / job #520 由唯一标签的一次性 runner #388 领单并成功；作业验证了统一环境标识和 Node、npm、jq、pip 继承，日志包含预期合成标记。NPC 成功终止；删除测试仓之前，Gitea runner #388 已返回 404，无需人工删 Runner。
- 成功样本从提交到观察到 NPC 成功约 34.4 秒，CNB 记录流水线 33.387 秒；Prepare 14.664 秒，执行阶段 18.204 秒。与 Workspace 29.1 秒到环境就绪不是同口径。计量开发池 +248 核秒，构建池 +0，AI Credits +0，未见冻结残留；本轮诊断合计 +752 开发核秒。
- Linux x64 已证实 NPC 能替代 Workspace 承载一单实际 Gitea 作业。未验 RunnerMeld/Cluster 自动调度、启动后优雅撤销、故障恢复、其他规格和长任务，未切换默认通路。Gitea 临时仓均已删除，CNB 临时仓的流水线全部终止；根组织规则拒绝通过 OpenAPI 删除该私有测试仓（HTTP 412）。

### 普通 BuildStart 承载 Linux x64 Runner 的启动实测

使用同一 CNB 私有测试仓、python:3.12-trixie 镜像、已校验的公共 host ZIP 和原生 act_runner 0.2.13。通过普通 BuildStart 的内联配置触发 api_trigger_runnermeld，不走 NPC、Workspace 或集群自动调度。先在隔离 Gitea 测试仓排好相同的轻量任务，任务验证统一环境和 Node、npm、jq、pip。

| CNB 节点 | API 接收 | 构建脚本开始 | Runner 注册与 supervisor 准备完成 | Gitea 开始执行 | 确认构建终止 | 免费构建用量 |
|---|---:|---:|---:|---:|---:|---:|
| 8 核 / 16 GiB | 0.17 s | 15.89 s | 21.52 s | 约 33.85 s | 37.31 s | 192 核秒 |
| 2 核 / 4 GiB，样本 1 | 0.19 s | 4.12 s | 9.80 s | 约 22.17 s | 24.91 s | 44 核秒 |
| 2 核 / 4 GiB，样本 2 | 0.17 s | 4.86 s | 10.78 s | 约 23.69 s | 28.03 s | 48 核秒 |

计时均自 API 提交起；开始执行来自 Gitea 秒级时间戳，终止为客户端首次观察到成功。三次分别完成 Gitea run #305/#306/#307（job #521/#522/#523），公共 supervisor 确认进程退出，且 Runner #389/#390/#391 在删除测试仓前都已返回 404。Gitea 临时仓全部删除，CNB 三个流水线均终止，无冻结残留；合计构建 +284 核秒，开发与 AI +0。未改 8796 或默认调度。

8 核普通构建本次不比之前的 8 核 NPC 样本（34.4 s 确认终止）快。2 核两次复现约 22–24 s 领单；从脚本开始到 supervisor 准备完成三次都是约 6 s，8 核与 2 核样本的差距主要发生在构建脚本开始前，未测镜像缓存与节点分配，不能断言核数决定启动速度。轻量 Linux x64 适合用普通构建作为独立免费池；未验证重载编译、ARM64 或 Cluster 自动调度。

### 普通构建双架构验证

本 PR 将普通构建作为 CNB 厂商域的新接入方向；NPC 另立厂商域。本节验证的是明确发出 bootstrap 的普通 BuildStart，未启用 8796 或宣称 Cluster 的自动生命周期已接通。

- x64 与 ARM64 使用同一源码分支和精确提交，架构由 runner.tags 指定（cnb:arch:amd64 或 cnb:arch:arm64:v8），不需要按架构复制分支。两者均用兼容 GLIBC 的 Python/Trixie 执行阶段。CNB BuildStart 返回 SN 只是接收回执，不等于 Runner 就绪；终态需存在且所有流水线均终止。修补了 Python SDK 1.29.15 无法解析真实数字 labels 的 BuildStatus 读路径，仍走官方 SDK 的鉴权 HTTP 客户端。
- ARM64 两次 2 核真机普通构建：Gitea #308（job #524，runner #392）和 #310（job #526，runner #394）。实际在 aarch64 执行，公共 supervisor 从锁定源码构建，目标 Runner 二进制按 Gitea 官方 SHA-256 验证，任务确实验证统一环境和工具。确认 CNB 终止分别 47.5、49.8 秒，免费构建池分别 86、88 核秒。首单中现场编译 supervisor 占 15.1 秒，不能把总时间当成预构建镜像启动耗时。
- 用本 PR 的渲染函数和官方 SDK 重跑 x64：Gitea #309（job #525，runner #393），约 25.5 秒确认 CNB 终止，44 构建核秒。ARM64 #310 也使用同一 BuildStart 渲染、SDK 和状态读取，另加临时编译阶段。三次注册均一次性，正常退出后 Gitea Runner 在测试仓删除之前已经返回 404，测试仓随后删除；未见冻结残留。
- 额度换算：固定规格的可用计费运行分钟 = max(0, 免费核秒 − 已用核秒 − 冻结核秒) ÷ 核数 ÷ 60。同一 CNB 构建池的 x64/ARM64 只是各规格的参考余量，不是两份可叠加额度。账本仍用厂商核秒，不把 Gitea 的纯任务执行时间当作计费时间。
- 未完成：发布固定版本的 ARM64 公共宿主包，并把普通构建接入共享 ManagedRunner 的远端控制、身份回执和优雅取消，再在真实 Cluster 验收。旧 Workspace 路径未作为此次切换的一部分启用或移除。
