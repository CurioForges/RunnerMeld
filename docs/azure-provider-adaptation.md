# Azure Pipelines 厂商域适配及真机验收规范

基线：`301fc4a2f451f77d021448b40e95e5650e3c82c5`（PR #4 合并结果）。这是厂商域适配阶段的首个实施 PR，以 Azure Pipelines 作为真实云端参考实现。设计真源：[架构设计](架构设计.md)、[Provider 基础包构建规范](provider-base-construction.md)、[基础包验收](provider-base-acceptance.md)、[逐域审查](domain-contract-audit.md)。本轮不是继续构建公共框架，也不是同时迁移所有厂商。

## 1. 范围和目标

- Azure 域直接导入 `runnermeld_provider_base`，装配同一 ProviderDomain、十个公开 Handler、ManagedRunner、SupplyFacts、权威存储和 peer_link；只保留 Azure 的真实差异代码。
- Azure 托管宿主实际运行公共 host_runtime、原生 supervisor、v2 环境和实例级 ephemeral act_runner；不得使用假适配器代替真机验收。
- Cluster 保持唯一容量求解、Allocation 和需求管理，Gitea 原生决定任务分配；Azure 不承担调度，不在 Cluster 新增 Azure 特判。
- CircleCI、CNB 不在本轮范围；Local 仅回归。Kernel/SDK 不修改。公共软件包原则上不改；若真实 Azure 证明现有抽象无法表达某项通用事实，先在 PR 提交证据、最小契约差异与回归方案，经审查再动，不以新增云端模式解决。
- 不操作现有生产任务或其他厂商资源。用户已要求真机验证，但未指定额度上限或允许付费：先核实可用隔离项目、免费额度、并发限制及可访问的测试 Gitea；单并发、最短真实工作流，按需启动与立即回收。不得启用付费并发、购买额度或绕过配额；若现有配置不足、测试可能产生费用或需扩大网络暴露/权限，先报告阻塞和所需授权。无需为测试等待用户确认非关键设计细节。

## 2. 现有源码依据与改造边界

| 现有位置 | 保留的厂商差异 | 迁移/删除 |
| --- | --- | --- |
| `src/provider_azure_pipelines/client.py` | Azure DevOps API 7.1、组织/项目/PAT、pipeline run、build get/cancel、HTTP 错误映射 | 按实际需要补齐分页、运行事实与可信控制/证据传输 |
| `state.py` | 项目/流水线/分支、vmImage、托管分钟、共享并发和 strict_free/estimated_allowed 语义 | 公共投影、准入、状态统计由基础包提供；保留 Azure 计费计算，不自行重复实现容量模型 |
| `domain.py` | Azure 实际资源获取、观察、控制、释放及配置差异 | 十套 Handler 的域内重复实现、独立生命周期/恢复/通知、旧启动脚本路径由公共包替代；已有非受管资源及授权配置的兼容范围先核实，不擅自删除或遗留未收尾资源 |
| `runnermeld_provider_base/host_runtime.py` / `packages/provider-base` | 无 Azure 业务特判；使用既有格式 2 宿主制品及公共 Runner 执行工具 | 不复制环境安装、注册、启动、supervisor 或退出判断 |

当前 Azure create_resource 会直接提交流水线；startup_script / startup_env 经旧 template parameters 传递；start_resource、stop_resource 没有完整受管执行语义。现有 client 支持运行查询和 cancel_build，但取消请求/流水线终态不是原生 Runner 优雅退出证明。当前规格含 Windows x64、Linux x64、macOS ARM64；macOS 标签及架构声明尚无真实宿主证据，不直接沿用为已支持能力。仓库树中未找到 Azure 专用宿主流水线 YAML；先检查实际已配置的隔离流水线及模板契约，不能假定可直接使用。

## 3. 实施步骤

### P0 真实厂商控制面及宿主能力调查

在实际可用的 Azure 测试项目调查：可使用的托管镜像/实际 OS 与架构、并发及分钟配额、队列与运行身份、终态、API 分页与超时语义、是否能通过受控通路将指令送到正在运行的目标宿主及取回证明。检查现有授权、流水线模板、制品下载通路、Gitea/Kernel 连接所需条件；凭据只通过受控密钥通路传递，禁止写入公开表、日志、普通 template parameter、版本库或制品。不得把 Base64 当作保密手段。明确运行中普通停止与平台强制取消区别。

先完成最低成本的真实宿主探针：启动一份隔离流水线，获取真实宿主身份和环境，测试公共 supervisor 控制往返及其可核验退出证据，确认 Azure 实际终态及占用释放。若已运行宿主没有可用的可靠控制通路，必须报告真实限制，设计最小的 Azure 传输适配；不能用取消流水线来冒充优雅停止，也不得凭空引入通用新服务、开放无鉴权公网端口、默认使用未证实可用的 SSH。记录实际验证的通路、身份绑定、重启及权限边界。

### P1 Azure 供给事实适配

- 依据实际配置、Azure 额度/构建记录、运行分钟及并发事实生成 SupplyFacts；保留当前严格免费策略，未知或不完整事实拒绝新增、已有义务仍可回收。
- 共享并发遵循 PR #4 的单池契约：`active = 本域活跃资源行 + externally_active`，reserved 独立，池外占用不猜测、不重复扣减。核实同组织/有效作用域内其他流水线的真实占用；证据不足则阻断而非宣称空闲。
- 配置变更不得破坏已有资源的定位及清理；凭据脱敏、实际规格变化及刷新失败纳入验收。
- 只对真实验证通过且公共宿主制品匹配的 OS/arch 规格声明 `capabilities.runner_lifecycle_version=1`。不因镜像名称推断架构或真实可用性。

### P2 公共域装配与真实资源生命周期

以 Local 已验参考实现和公共接口为准：Azure 的域入口只做装配；配置/规格事实及真实执行适配保留在 Azure 域。

| 阶段 | 要求 |
| --- | --- |
| create_resource | 只持久化公共逻辑预留及稳定身份，不提前提交 Azure run，不提前消耗分钟 |
| start_resource | 公共意图先落库；Azure 适配器按原资源、目标及 operation ID 提交/观测原流水线；建立可恢复的 Azure run/build 与 Allocation 关联，不能盲重发非幂等 POST |
| register / observe_registration | 使用公共宿主工具完成注册；可信受理证据独立于 Runner 身份出现；暂待与真正未知分开，重启重读原操作、不保存调用方 token |
| prepare_launch / launch | 验证目标身份与宿主制品，原启动授权落库后再启动；不得在流水线 bootstrap 阶段绕开公共授权自行 daemon |
| inspect / fence_launch | 获取绑定原资源/原操作的真实原生证据；平台 running/completed 不直接等价 Runner running/exited；无法确认时保留未知 |
| stop_resource | 普通缩容由原生 supervisor 优雅停止，不终止已经领取的任务；明确授权的 hard_limit 才允许原强停语义；只使用已验的 Azure 控制通路 |
| release_resource | 原生退出/确定未启动后释放实际 Azure 资源；Azure 取消/结束及共享槽释放分别核实，未确认继续占用；独立清理确切 Gitea 身份 |
| reconcile | 使用既有公共观察与恢复入口，厂商提供事实及实际操作；不复制公共状态机，不增加调度器或业务数据库 |

真实 Azure 提交若无服务端幂等能力，应先证明可按稳定关联重新找到原提交；查不明则沿真正未知与安全回收路径保留义务，不允许为了成功率换新 ID 重发。停止与迟到启动的竞态沿公共同资源互斥、持久化 stop 和启动 fence 语义验证。

### P3 统一宿主制品部署

使用当前公共 wheel 及按 OS/arch 构建的 format 2 宿主 ZIP、可信独立 SHA-256、原生 supervisor 和固定版本 Runner（当前参考 0.2.13）；真实宿主核对实际 OS/arch、Runner 版本及摘要、环境 v2、PATH/PYTHONPATH。Azure 仅负责如何将制品部署、发指令及接收证据，不重复生成 Runner YAML、安装公共工具或自行实现第二套启动器。制品无凭据、宿主不依赖 Atelier SDK/Kernel。流水线模板属于厂商部署差异，保持可审查、可复现；真实外部模板如不在本仓，提交脱敏版本/版本标识及部署说明。

### P4 真机分层验证与实链验收

优先 Linux x64 单一镜像、单并发、短工作流，以实际免费授权及宿主事实为准。先直接验证 Azure Provider 的资源生命周期与故障语义，再接真实 Cluster + Kernel + 隔离 Gitea + 原生 Runner 完成端到端；最后在预算许可的情况下逐个验证其他真实平台。不得以仅获取 Azure build ID、模拟 HTTP、Gitea 手工注册或本机 Runner 来声称 Azure 适配完成。

## 4. 验收矩阵

| ID | 验收场景与通过条件 |
| --- | --- |
| AZ01 | 独立 Azure 域使用同一公共十 Handler，无重复公共机制；旧非受管请求的兼容/拒绝行为有依据，无静默降级，历史资源不丢 |
| AZ02 | 真机镜像/OS/arch、版本/哈希、v2 环境、原生工具烟测；证明真实 Azure run ID 与宿主对应 |
| AZ03 | 真实额度与共享池、外部占用、额度未知、软硬限制、禁用；预算及并发边界不突破 |
| AZ04 | create 仅逻辑预留，start 才提交真实流水线；按原 operation ID 去重，真实受理与实际启动可追踪 |
| AZ05 | 真实 Gitea 签名 webhook 唤醒现有 Cluster；真实 Azure 原生 Runner 完成短任务，任务由 Gitea 分配；原 Allocation、Azure run、Runner ID、作业结果与终态一一关联 |
| AZ06 | 至少两份连续独立短任务，原生 ephemeral 每个 Runner 至多一个任务；各自完成回收，不复用、不留热备 |
| AZ07 | 真实空闲 Runner 普通缩容，以公共 supervisor 优雅退出；真实执行中任务遇优雅 stop 不被人为杀死（沿已有 T23 语义），之后正常结束并回收。平台 cancel 不得替代此项 |
| AZ08 | 首单在授权前取消不提交云任务；已受理待注册时撤销，迟到身份不再启动，云资源实际释放 |
| AZ09 | 对真实 Azure 操作注入受理/启动/释放回执丢失及重启（不人为制造重复云任务），原 ID 恢复、未知不盲重发；未确认释放继续占用；无法安全完成的组合明确标未验证 |
| AZ10 | 确切 Gitea 身份清理、实际 Azure run/build 终态、共享槽归还及额度记录；失败/超时也有收尾审计，不能只凭本地账本 closed |
| AZ11 | 保留 Local、公共包与 Cluster 的既有单测、异构回归、T23、权威供给及长账本验证；CircleCI/CNB、Kernel/SDK 不改 |
| AZ12 | 对实际拟宣称支持的平台逐项记录真机证据；未验 Windows/Linux/macOS 规格不宣称受管可用；公共库代码归约与 Azure 特有差异清晰，制品/部署方式可复现 |

真机故障注入使用测试侧丢弃已真实产生的回执或隔离进程重启，不能将实际副作用替换为假的。优先复用一次/少量真实 run 观察多个阶段；不能为了减少额度而省去关键真实控制、退出与释放证据。每个场景按实际执行、模拟、未验证、阻塞分列，不要求未经授权耗尽免费额度。若单平台全部关键门槛通过，可将其作为首个真实云参考；其他平台未验则能力关闭并单独安排，不拖成全厂商重构。

## 5. 交付与退出标准

提交 Azure 适配源码、必要可审查的流水线/制品配置、自动测试及真实隔离实验报告。报告包含固定 SHA、环境版本、脱敏组织/项目/镜像与 run ID、Allocation/operation/Runner 关联、Gitea 工作流结果、权威退出/释放证据、分钟及并发消耗、清理结果、测试命令和相对基线增删统计。保留已有生产配置与资源数据，不擅自合并或部署。PR 逐阶段回复证据；若真实控制能力不可达，立即停止扩张并提交阻塞证据及最小可选方案，不能以模拟通过关闭本轮。

**目标是第一家真正接入公共包且有云端真机证明的厂商域，不是仅改 import 或跑通模拟测试。**


### P0/P1 进展：项目构建用量不是组织免费额度

在现有流水线执行了 Azure Preview（未排队）；授权只读构建列表用于调查。实测列表有续页，且该凭证无法核实组织层可用的 Microsoft-hosted 并发与免费分钟。因此本阶段 Azure 域把旧 Build List 路径标为项目构建耗时样本（不等于计费作业分钟；是否完整未知），另报组织额度未知。旧固定 1,800 分钟仅保留为显式 estimated_allowed 策略的估算基准，在默认 strict_free 下不能放行。启动时丢弃无来源或过期的旧额度快照；更换目标或凭证也使旧样本失效；已有资源仍能查询和释放。没有新增组织额度数据源，没有修改基础包或其他域，也尚未完成 P0/P1 或真机验收。


### P0 本地宿主探针

新增 `tests/probe_azure_linux_host.py`。在 Linux x64 上用仓库现有构建入口生成格式 2 宿主 ZIP，将从可信制品发布信息独立取得的摘要作为参数。以下构建机命令中的校验值必须替换为该可信摘要，不能把云宿主从下载内容自行计算的值当校验依据：

```bash
python3 packages/provider-base/build_host.py /tmp/azure-host-artifacts --offline
PYTHONPATH=src python3 tests/probe_azure_linux_host.py \
  --archive /tmp/azure-host-artifacts/runnermeld-host-0.1.0-linux-x64.zip \
  --sha256 '<可信制品 SHA-256>'
```

探针调用既有公共制品校验和 Linux 原生 supervisor，验证未启动的进程可被阻止；对自己启动的合成子进程，验证收到优雅停止后仍能做完短任务，并最终读到退出证据。探针不联网、不注册 Gitea Runner、不接管任何已有进程。Azure run/job ID（如有）仅用于报告关联，不是鉴权或证据来源。**本地通过只验证宿主侧机制**：仍需在 Azure 真机实测远端控制、真实 Runner 退出与计算槽归还；不能据此勾选 P0/P3 或打开云端可分配能力。


### P2 第一批：公共域装配和旧资源收尾

Azure 域现在直接装配公共 ProviderDomain / register_handlers。配置写入、权威发布、公共准入、逻辑预留、操作去重及受管生命周期入口只走基础包；不再允许旧 create 直接排队 Azure 或通过普通模板参数传 Runner 注册令牌。配置显式指定流水线，不自动认领项目内第一条。保留既有非受管资源的专用收尾，不新建这类资源：只有匹配项目作用域、Build ID、Pipeline ID 且 Azure 已提供终态时才关闭；取消受理不能关账，重复请求不重发取消。未知的旧记录继续占用并可核查。

[Azure Run Pipeline API](https://learn.microsoft.com/en-us/rest/api/azure/devops/pipelines/runs/run-pipeline?view=azure-devops-rest-7.1) 将普通模板参数和可标记为秘密的运行变量分开。[微软托管作业](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/runs?view=azure-devops) 的 VM 随 job 结束而销毁，但 [Build Timeline](https://learn.microsoft.com/en-us/rest/api/azure/devops/build/timeline/get?view=azure-devops-rest-7.1) 只提供 Azure 作业记录，不证明原生 Runner 收到了优雅停止。Azure RuntimeAdapter 目前不接受宿主控制操作，发布不携带受管能力或未经核实的组织池；即使显式允许估算也不会误开放。下一批才接入可验证的异步提交关联、宿主命令和退出证据，不把旧模板当秘密通路，不以 Build cancel 冒充普通 stop。


### Azure 特有实现：排队受理、回执丢失与计算结束事实

已有凭证实测 [List Runs](https://learn.microsoft.com/en-us/rest/api/azure/devops/pipelines/runs/list?view=azure-devops-rest-7.1) 和 [Get Run](https://learn.microsoft.com/en-us/rest/api/azure/devops/pipelines/runs/get?view=azure-devops-rest-7.1)：历史列表有普通模板参数，但没携带 self 仓库的 ref/SHA；单条详情能回读它们，且可核对原模板非秘密标记。新增 RunProvisioner 在公共 start 意图之后、发请求前，同一资源行持久化确定性标记和目标（组织、项目、流水线、分支、提交、镜像）。它至多发一次 Run 请求；回执丢失后仅按标记列出候选，再用单条 Get 验证，不能用时间或相似名称匹配。缺失、重复、错位或不可读均不恢复为肯定受理，也不重发 POST。Microsoft 文档说明 List Runs 上限为 10,000，查不到不证明从未创建。

计算结束与 Runner 退出是两回事。绑定 Run 后只有 Run/Build 均终态、匹配定向 Build 且 Timeline 恰有一个已完成且有结果的 Job，才作为 Azure 计算侧结束证据；普通取消受理、Timeline 不完整和无 Job 的终态暂不释放。受管 release 只有在公共生命周期已经认定 Runner 终态后才会检查此证据。排队实现没有接到实际宿主的 register/launch，因为还没有可信的远程命令和结果通道；未向 Azure 提交任务，未放开云规格。

### 当前优先项：真实宿主和控制通路

以公共 `create_resource → start_resource → stop_resource → release_resource` 的真实 Azure 执行为准。现有流水线固定版本的 bootstrap 只读取普通模板参数，既没有映射 `System.AccessToken`，也没有安全传递 Runner 注册凭证的入口。`tests/azure_hosted_probe.yml` 是供同一定义的隔离分支使用的候选：一个 5 分钟 Linux x64 job，无 repo checkout，不连接 Gitea。第一步下载独立固定 SHA-256 的宿主制品、用公共 `host_bundle` 安装并执行 `host_runtime`；第二步仅用 Azure 作业令牌读写本 Build 的专用探针属性。探针不传任何 Runner 凭证，不接受任意命令，也不代表可信的双向生产控制通路。按 [Azure 作业令牌文档](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/access-tokens?view=azure-devops)，实际权限还取决于 job scope 和 Build Service identity；不要为探针扩大组织权限。

- 实测现有定义的 [Pipeline Preview](https://learn.microsoft.com/en-us/rest/api/azure/devops/pipelines/preview/preview?view=azure-devops-rest-7.1) 用 `yamlOverride` 展开该候选，HTTP 200，预览前后 Build ID 不变。使用的是占位制品 URL；没有部署、排队或新增云费用。WSL 上用本地归档通过了第一步的哈希、安装和 native fence/inspect 命令；租户的作业权限和制品可达性未验证。
- 审查四个边界：明确的提交拒绝不再与丢回执共用读回路径；公共 start 意图已存在但还没有写 Azure 尝试时，在停止后的纯计算释放阶段可确认未提交。已写尝试而 POST 尚未发出（与已发出却丢回执不可区分）仍是未知，不自动重发。历史 Azure 存在 `completed/canceled` 且成功读取的 Timeline 没有 Job、但仍有 `startTime` 的记录；该类事实只结清 Azure 计算，不推导原生退出或身份清理。主动撤销排队尚未接入：只允许针对已核对归属、未授权启动的原 Build，并要让撤销竞态中的宿主拿不到注册/启动许可；普通运行中 stop 仍由原生 supervisor 处理，不用平台取消代替。
- 下一次真实试验需要同一定义指向已审查的隔离源码版本、可达且固定摘要的制品，以及已核实的免费额度。若探针通过，再把可用的事实/命令通路接进同一 ManagedRunner；不要扩展另外一套状态机或把探针结果当端到端验收。
