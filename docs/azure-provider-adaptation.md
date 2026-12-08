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

### 实施范围收敛

本轮只把 Azure 厂商域的重复平台无关代码替换为公共 ProviderDomain、handler、存储和供给投影；不改现有 Azure 流水线，不新增另一套 Run 回执账本、宿主探针或远控机制。验证复用现有开发实例。现有 Azure client 的 Run/Build 排队、查询和取消调用保持原协议，已绑定 Build 的旧资源仍走同一取消和终态读取路径。

已核对基线：旧实现由 create 提交流水线，由 bootstrap 注册并执行原生 Runner；独立 start/stop handler 明确不支持，release 使用 Azure Build 取消。旧模板的注册令牌是普通模板参数，不能用它接通新受管入口。现有 API 的 Build 完成也不是原生 Runner 已优雅退出的证据。基线只用于对照，不把公共装配或开发机上的只读检查当成真实原生生命周期验收。


### Linux x64 接入进度

- 保留 Azure Run/Build API 和现有流水线定义。Provider 的公共 `start_resource` 提交固定的 YAML 版本，Azure 作业通过自身 Build 的两个固定属性接收签名指令并报告公共宿主的原生证据。控制侧在现有资源记录保留 Azure Run 回执，不新增生命周期或任务调度。
- 作业身份、控制密钥和注册凭证不进入 Runner 环境；一次性 Runner 使用无特权独立账号，不能访问 Azure 凭证、原生监督证据目录或 Docker socket。注册凭证只经 Azure secret variable 传入，不用普通模板参数；固定摘要校验宿主与原生 Runner 二进制。
- 只有带已确认原生退出或未启动事实的资源才走公共释放；Azure 取消接收不等于释放，需查到绑定 Build 的终态。提交拒绝、提交结果不明分开保存；结果不明不重发。撤销进入「未启动」后，Provider 只在官方 SDK 唯一核验到原资源、原操作和启动目标的 Build 时重新绑定并回收，不继续启动。未启动终态若成功读到无 Job 的 Timeline，可结束无 Runner 身份的清理。
- 本地公共处理器、原生监督和固定提交预览仅是前置检查。实际 Job 身份、Runner 接单和释放的证据见下文「备用 Gitea 真机验收」。仅对已验证的 Linux x64、固定宿主和权威免费单槽发布可分配供应。

### Azure DevOps 组织免费额度与 PAT

- 额度来自组织级 TaskAgent `getTaskHubLicenseDetails("build", false, true)` 由固定版本微软 Node SDK 调用，接口版本 `7.2-preview.3`。不再读取项目构建历时估算免费分钟；失败、认证拒绝或数据不完整时报告未知，不启动付费容量。
- 复用现有 Azure DevOps PAT，不另设凭证。额度请求固定发往 `https://dev.azure.com`，不跟随重定向。CurioForge 以微软官方 Node SDK 17.0.2 对照验证：`vso.entitlements` 单独、相关权限组合、勾齐界面全部 80 项自定义权限均 HTTP 401（响应体 0 字节），同期签发的 **Full access** PAT 为 HTTP 200：免费 1800 分钟、已用 225、免费并行位 1、付费并行位 0。Full access 是当前唯一实测可用的 PAT 选项；这不代表已知微软的内部授权判定。
- 查到额度不等于托管 Runner 全链路已验收，本改动不解除现有 Azure 分配屏障，也不包含凭证存储加密改造。

### 官方 SDK 运行依赖

- Azure DevOps 的额度、流水线、Build、Timeline、控制属性都经 `azure-devops-node-api@17.0.2`；Python 进程仅经本地 stdin/stdout 传参，不自行构造 HTTP 请求。PAT 与 Azure Job Bearer 不进入进程参数、日志或流水线打包。Gitea 注册及原生运行器仍由公共生命周期处理，不是 Azure DevOps API。
- 控制端需要 Node.js 20+，部署时从仓库根执行 `npm ci --prefix src/provider_azure_pipelines --omit=dev --ignore-scripts`。安装为 Python wheel 时，对已安装的 `provider_azure_pipelines` 目录执行同样的 `npm ci`。Linux 宿主的配套探针提交 [e7c8565](https://github.com/CurioForges/runner/commit/e7c856556f0979ac0c7ca80e65979c17feb0b7a9) 在启动 `host_job` 前安装同一锁定依赖。两端必须随这次变更一起切换。

### Linux x64 首次验收门槛

- 仅对已装配并锁定宿主提交、使用探针分支及 `ubuntu-24.04` 的 Linux x64 发布能力。组织需有免费托管槽、无购买槽/高级许可，剩余分钟高于保护水位且足够覆盖短任务。其他规格仍封闭。
- 官方 TaskAgent SDK 枚举组织的托管池及其分页作业请求，公开未结束请求对单槽的占用：非本域请求计为外部占用；仅按项目、流水线和已持久化的 Build ID 对本域进行去重。观察失败、不完整或遇外部占用时拒绝新分配；并发由公共共享池约束。
- 实例级 Gitea Runner 会从所有匹配标签的任务中接单，不保证取某个 Job ID。不得在同标签存在未经许可的发布任务时启动测验 Runner；应使用无其他匹配任务的可达验收 Gitea，或等业务队列腾空后使用现有短任务。Azure 额度可用不改变这条验收前提。
### Azure 流水线排队变量

- 在用于 RunnerMeld 的 Azure 流水线定义中预先声明 `RM_CONTROL_KEY` 和 `RM_REGISTER_TOKEN`，同时标记为秘密变量（`isSecret: true`）并允许排队时覆盖（`allowOverride: true`）。默认值只用无效占位符，实际值由 Provider 按本次启动提交；不要把密钥或注册凭证写进 YAML、普通模板参数或日志。
- 不需要关闭组织或项目的「限制排队时可设置的变量」策略。Azure 的 `previewRun` 即使能渲染最终 YAML，也不能证明含秘密变量的正式排队已被接受。验收以真实返回的 Run/Build ID 及后续原生 Runner 事实为准。[微软：安全使用变量和参数](https://learn.microsoft.com/en-us/azure/devops/pipelines/security/inputs?view=azure-devops)
- Azure SDK 的 Build Properties 读端返回 `{count, value}`，字符串属性仍包装为 `{$type, $value}`。控制端与宿主都解包后再校验签名；格式错误是读取失败，不等同于「属性不存在」。使用具备该修复的宿主提交 [290e155](https://github.com/CurioForges/runner/commit/290e155e78a5f7a6bab08200cc7926d188487a0d)。

### 备用 Gitea 真机验收（2026-12-08）

- 真实签名 `workflow_run`、`workflow_job` 唤醒 Cluster；Cluster 分配 Azure 免费 Linux x64 单槽并经公共 Provider Handler 提交固定宿主版本，Azure Build **75** 在 `ubuntu-24.04` 实机执行。
- Gitea run **1093** / Job **1938** 由一次性 Runner **7** 完成；Gitea API 确认成功，日志含 Linux/x86_64 检查后的 `RUNNERMELD_PR7_NATIVE_JOB_OK`。Azure Build Properties 实测收到 `registered → prepared → running → exited`，最后一条原生退出事实已校验 HMAC。
- 原生退出后公共生命周期释放宿主：Azure Build 为 `completed/canceled`（预期的宿主回收，不是 Gitea 任务失败），Provider 记录 `released`、`cleanup=complete`，Gitea 查询临时 Runner **7** 返回 404。验证期间未使用付费槽。
- 这次通过的是 Linux x64 的成功闭环，不把 Windows/macOS、其他厂商或全部异常分支记为真机通过。

逐项异常结论及未验证边界见 [Azure Provider 验收矩阵](azure-provider-acceptance-matrix.md)。
