# Gitea 接入自动化、Cluster 身份校验与 Azure 规格归约

基线：PR #7 合并提交 `4f36a79c57a567201b1388dbcb67fe798e996ad8`。沿用现行架构设计、Provider 基础包构建规范、PR #7 验收矩阵。本轮修复已部署实例暴露出的三类问题，不重写上轮已验证的公共生命周期。

## 1. Cluster：无关 Runner 不阻断管理

现象：同一 Gitea 中两个由其他系统创建的离线 Runner（#3/#4，名称 debian）同名，导致整轮快照校验失败。名称不是实例级 Runner 的全局主键。先定位实际拒绝点及所有依赖全局名称唯一的调用路径，以真实 API 响应和基线测试确认。

- 首选权威 Runner ID 与本域 Allocation 持久化归属、Gitea 实例身份核验；不以名称单独推断所有权、执行状态、离线、退出或可删除。
- 允许无关 Runner 同名；未拥有的 Runner 不进入本域控制、停止、回收和身份清理。其真实任务占用/队列事实仍应参与需要的需求计算，不能简单忽略所有外部 Runner。
- 只有相关任务缺少 ID、确切归属冲突或必要事实不完整时，按受影响对象保持未知及安全保护。不得由无关名称冲突拒绝整份合法快照。真实重复 ID、截断、缺失页等完整性错误仍拒绝；不放松权威性。
- 保持 Cluster 七个处理器和唯一容量求解、纯 webhook 事件触发的职责；不增加全局任务轮询，不接管 Runner 进程。
- 验收：隔离社区版 Gitea 保留两个无关离线同名 Runner，真实 workflow_run/job 触发公共分配、一次性 Runner 接单和释放；外部 Runner 全程未删除、未改名、未停机。补充相关 ID 冲突、无 ID 的歧义及分页完整性回归。

## 2. Azure：规格与并发分离，宿主平台差异归约

PR #7 基线的源码位置：`src/provider_azure_pipelines/domain.py` 的 `open_resource`、`fetch_azure_supply`、`_host_target_enabled`、`project` 写死 linux-x64，公共共享池成员仅 linux-x64；`host_job.py` 仅支持 Linux x64 宿主引导。PR #7 的真实验收范围是 Linux x64，而非 Azure 厂商只能提供一种规格。

- 所有真实可提供且宿主能力匹配的规格加入同一个组织级托管共享并发池。免费并发=1 表示任何规格合计同时最多运行一单，不是只允许一个规格。配置容量、镜像、OS/arch、真实支持能力与并发/分钟额度分开表达。
- Azure 只负责镜像/规格事实、真实资源申请及释放、部署对应宿主制品、通过现有 Build Properties 传送控制与证明。保留官方 Node SDK 17.0.2、现有单 PAT、组织额度、身份绑定、丢回执回收；不复制生命周期，不新增模式、SDK 服务或独立账本。
- 消除按固定 spec_id 或 ubuntu-24.04 的业务流程硬编码，按实际平台与可验证制品/引导能力进行装配。Windows/macOS 的启动引导、权限隔离、制品、原生监督控制与退出证明通过公共软件包及必要平台适配实现。宿主公共环境、注册、启动、停止归基础包；Azure 传输适配可以选择平台所需的引导入口，但不得复制处理器、状态机或环境安装器。仅因验收顺序不同不应永久封死规格；同时不能仅删除判断就谎报可用。若确有厂商不提供所需镜像/架构或公共包不支持平台，公布真实原因，提交实证和最小修订方案。
- 标准免费池支持 Linux x64、Windows x64、macOS x64（Intel），全部通过公共生命周期接入。配置 OS/架构与镜像标签，不把历史验收镜像写成白名单。验收只记录实测范围，不控制准入；Azure 拒绝时保留 HTTP 状态和错误摘要。
- 不修改 Cluster 容量算法以适配 Azure；若公共宿主工具确有平台缺口，仅按真实证据补平台通用能力，并回归 Local/现有 Azure Linux。

## 3. Gitea 自动接入：用户只配置实例地址与管理员 API Token（另有必要的可达回调地址）

依据社区版官方文档：
- [实例级 Runner 注册令牌 POST（Gitea 1.25）](https://docs.gitea.com/api/1.25/operations/admin-create-runner-registration-token/)：`POST /api/v1/admin/actions/runners/registration-token`。
- [Runner 注册及重置语义](https://docs.gitea.com/1.27/usage/actions/runner/)：令牌可重复使用，直到重置。不同版本的 GET/POST 获取、创建和重置语义必须以目标 CE 实例 Swagger 与源码/实测确认，不能将 POST 理解成必然只读，也不能默认使用已废弃接口。
- [系统 Webhook 创建](https://docs.gitea.com/api/operations/admin-create-hook/)：`POST /api/v1/admin/hooks`；结合官方 List/Get/Patch/Delete 管理专属 hook。以目标 CE 真实支持的 `config.is_system_webhook=true`、`workflow_run`、`workflow_job` 和 HMAC-SHA256 为准，核对实际请求格式与权限，不假设 Enterprise 专有能力。

### 3.1 注册令牌
- 通过既有管理员 API Token 获取实例级注册令牌，沿用现有 Cluster 权威配置与受管 Runner 契约，将获取的令牌只用于已有 Provider 启动通路；无需用户再抄写令牌，不增加 repo/org/job 级注册模式。
- 使用管理员 PAT 调用实例级令牌 API，重复获取不轮换已存在令牌。不以版本号决定准入；真实权限、资源不存在、响应格式或传输错误由实际调用返回。不使用废弃接口猜测或切换到 repo/org/job 注册。
- 迁移已有配置：保留原注册令牌、管理员 PAT、Webhook 密钥，直到新自动配置已实际可用；不要删除旧有效数据。密钥及 token 不返回明文 Web UI、日志、测试证据、公开记录或源代码。

### 3.2 System Webhook 自动管理
- Cluster 使用既有管理员 API Token，通过系统 hook API 创建并维护 RunnerMeld 自己的 Webhook，自动生成独立加密安全随机密钥（至少 32 字节随机熵），存入现有 Cluster 私有配置；不拿管理员 PAT 作为签名密钥。Web 接收原始 body 的既有验签链路不变，拒绝无效签名。
- Webhook 回调地址必须是 Gitea 实际可达的现有 Web 接收入口；本机 127.0.0.1 不是异机可达地址。不猜测公网地址、不创建公网隧道、不修改 Gitea 全局 ALLOWED_HOST_LIST、不关闭验证。自动发现可信部署地址不可行时，只要求用户提供必要的回调地址。
- 只订阅实际需要的 workflow_run / workflow_job；只操作本实例持久化且已核实归属的 hook ID。不得修改/删除其他 hook，也不能按 URL 或名称模糊认领他人配置。对现有手动 hook，保护原配置并验证是否可明确接管；无归属证据先报告，不强行覆盖或制造重复投递。
- 保存或启动时扫描完整的 System Webhook 列表。已归属的 hook 优先恢复关联或 PATCH 自身配置；确实不存在才有限补建，复用持久化标记和独立 HMAC 密钥。创建结果未知时先查证，再决定是否补建。手工及归属不明的 hook 保持原样。配置改变或 ID 替换后不沿用旧验证状态；收到真实有效签名后才标记 verified。
- 配置页由原有声明式 schema 暴露脱敏的自动获取/配置/验证状态及必要错误，正常流程隐藏手工注册令牌与签名密钥必填项。优先复用现有配置处理器与 Web 路由，不新增服务、周期轮询、全局协调器。初始化、配置变更和明确的重新配置操作可以触发自动管理；不改变纯事件驱动的容量控制。
- 管理员 PAT、实例注册 token、独立 hook secret 是三种不同凭据。使用现有 Cluster 私有存储边界；本轮不为 Azure 或 Cluster另造加密体系，不扩大到统一密钥存储重构。限制敏感值传输，保留目前的凭据配置兼容读取。

### 3.3 验收
隔离社区版 Gitea（使用项目已验版本或实际目标实例同版）仅填地址、已有管理员 token、必要回调地址：自动获取/安全复用实例注册 token → 自动建立专属系统 hook → 真实签名事件通过现有 Web/Cluster → 原生一次性 Runner 执行 → 正常回收。重复保存、重启、hook 创建回执丢失、手动旧配置迁移、错误权限、签名错误、接收端不可达均须实测或定向回归；无关 hook/runner/共享注册 token 不受影响。不因自动配置失败而绕过验签。

## 4. 执行顺序与交付

P0 锁定基线、定位真实问题和实际 CE API 语义；P1 完成 Cluster 身份校验并复跑真实事件；P2 自动注册凭据与 Webhook 接入及 UI 状态；P3 Azure 规格/平台归约、共享池和真机验证；P4 全链路与回归。分步提交，保持可测试；必要时调整两条独立工作的先后，不扩大改造边界。现有 Azure 单并发免费限制必须保留。

最终交付源码、精简架构修订、明确的验收矩阵（真实通过/模拟/未验/阻塞）与相对基线的代码增删量。原 PR #7 Linux 成功闭环、AZ07/09、Windows Local T23 保持回归。未经用户另外授权，不合并、不部署生产、不更改生产 Gitea hook 或全局 token、不消耗付费额度、不迁移 CircleCI/CNB。先完成已定义问题，不顺带重构整个系统。

## P0–P3 阶段记录

- 历史实测 Gitea CE 1.27.3 / 28.3.0、EE 28.4.2：实例级 registration-token POST 在缺失时初始化，重复请求返回同一值；同路径 GET 返回 404。这些版本是验收证据，不是运行白名单。
- 历史实测 System Webhook 可读到精确回调 URL 和归属标记，不能读回签名密钥；创建前先持久化随机标记及独立 HMAC 密钥。最终实现继续使用标记确认归属，不根据普通 URL 认领。
- 隔离验收新增 `probe_cluster_ce_windows.py --automatic-gitea-setup` 模式：Gitea 实际处理创建，再由测试网关丢弃回执；在 Cluster 重启时恢复唯一 hook，重复保存仍只有一条。CE 28.3.0 和 EE 28.4.2 的真实 workflow_run/job 经 Web 返回 202，错误签名返回 401；每个版本有两个不同的原生 Local 一次性 Runner 接单、退出并回收，两条无关同名 Runner 未被更改。两次均在独立 SQLite 与回调地址运行，没有改现网实例。该验收不代替 Azure 真机验收。
- Azure 规格由 OS/架构和镜像标签描述，共享现有免费池；老资源仍沿用已保存的提交回执和释放路径。
- 标准池 `macOS-latest` 指向 Intel，不符合 ARM64。微软公布的新 `macos-26-arm64` 属于[按量付费池](https://learn.microsoft.com/en-us/azure/devops/release-notes/2026/sprint-275-update#apple-silicon-for-macos-pipeline-agents-pay-as-you-go-preview)，旧 ARM64 免费预览[暂停开放](https://learn.microsoft.com/en-us/azure/devops/pipelines/agents/hosted#macos-15-arm64-image-limited-public-preview-paused)。未证明本组织已获旧预览资格，不提交 ARM64 作业。

- Windows 宿主能力（不是 Runner 验收）：Azure 免费 Microsoft-hosted 池 `windows-2025` [Build #88](https://dev.azure.com/CurioForge/runner/_build/results?buildId=88) 已 `Completed/Succeeded`。日志证明 x64、控制器具有管理员权限，独立普通用户在指定工作区可写、不能读取受保护文件。验收脚本：[azure-windows-host-capability.yml](../tests/fixtures/azure-windows-host-capability.yml)。#87 的首轮仅证明 x64 与控制器权限，因跨用户进程退出码不可读未验过 ACL；#88 改以子进程写入的精确 SID 证明。两次均无 Gitea 注册、未开启付费池。接下来需要将低权限启动接入同一公共 supervisor，并在真实 Azure 上验证忙碌 Runner 可优雅停止、完成任务并释放，之前不将 Windows 标为可分配。

### Windows 原生生命周期：Build #89

- 同一已固定的 [Linux/Windows 宿主模板 `d57f56a`](https://github.com/CurioForges/runner/commit/d57f56ad7daeda363e103dbe44eb3a164f2f112f) 按 `rmHost` 选择引导；确权、授权、观测和回收仍走同一公共处理器。Azure 组织只用一个免费并发池，`linux-x64` / `windows-x64` 都进入同一个池。
- [Azure #89](https://dev.azure.com/CurioForge/runner/_build/results?buildId=89)：真实 Gitea run #1099 / job #1944 / Runner #16。工作流验证为 Windows x64、非管理员、继承 `runnermeld-base-v2`，未获得控制器凭据。任务执行中收到已签名的 `graceful`（序号 4），仍完整执行并成功；同序号真实原生 `exited` 先于 Azure 结束，随后 Provider 已释放，Gitea Runner #16 返回 404。测试失败时的强制释放路径未作为这条证据。
- 当时隔离验收的模板版本为 `d57f56a`。这是历史证据，不再是 Provider 的固定分支或部署配置要求。

### 同模板 Linux 回归及 Local 双平台回归

- [Azure #90](https://dev.azure.com/CurioForge/runner/_build/results?buildId=90) 与 Windows #89 使用同一模板修订。真实 Gitea run #1100 / job #1945 / Runner #17：验证 `runnermeld-base-v2` 的 PATH 含 Bash、Git、curl、tar、Node、npm、Python、jq，Python 和 pip 正常；本次系统 pip 情形下 PYTHONPATH 保持未设置，不重算 PR #7 的非空继承证据。原生退出后，Azure 终态、Provider `released`、Gitea 404。
- Linux 和 Windows Local T23 均以新增公共 supervisor 复跑：4 个 Runner 就绪，3 个接单成功，取消第 4 个排队任务后，其空闲 Runner 分别通过 SIGTERM、Ctrl-Break 原生停止，4 份资源全部关闭。Windows 使用已校验的基础软件包缓存，避免实时下载影响并发时序。

### 多规格模板的 AZ09 提交回执回归

- [Azure #91](https://dev.azure.com/CurioForge/runner/_build/results?buildId=91)：使用同一模板的 Windows 规格，真实提交后只丢掉成功回执，再重启隔离 Provider。原操作未二次提交，最终找到同一 Build 用于撤销。Azure 终态取消、Provider released / never_started / cleanup=none；未发出注册或启动指令，没有创建 Gitea Runner。
- 未部署现网。macOS ARM64 不属于默认三规格；标准池的既有预览资格不能从公开目录推断，按量付费池一律不进入。

## 最终审查后的统一宿主

- [微软标准托管池](https://learn.microsoft.com/en-us/azure/devops/pipelines/agents/hosted?view=azure-devops#software)有上述三个默认平台。默认镜像可以替换；原来把 `macOS-latest` 标为 ARM64 的默认规格迁移成 macOS x64，保留开关和容量，不删除仍有回收义务的规格。
- [宿主模板 PR](https://github.com/CurioForges/runner/pull/5)以实际绑定仓库的默认分支为基线。Provider 通过 Azure SDK 查询 Pipeline 定义及绑定仓库，再取仓库 HEAD。按实际分支、提交 SHA 和流水线版本发送统一参数，不按开发分支或镜像名准入。预览确认展开后的单个作业明确使用标准 `Azure Pipelines` 池，不提交计算任务，也不存在按量付费回退。
- `rmHost` 传配置的 Azure 镜像标签；`rmHostPlatform` 选择统一宿主引导。提交前仍持久化原步骤身份、实际分支、SHA 与目标摘要，释放和丢回执恢复只认原 Build，不追随默认分支移动。
- Azure 实际预览对 Linux `ubuntu-24.04` / `ubuntu-26.04`、Windows `windows-2025` / `windows-2022`、macOS `macOS-26` 均展开为标准池单作业。预览不是派发或真机证据；macOS x64 已有宿主引导实现，未宣称真机通过。

## 最终审查的 Webhook 自愈回归

隔离 Gitea CE 28.3.0 真链路：错误 PAT 返回真实权限错误，未请求版本接口；首次 POST 未送达、第二次创建成功但回执丢失，恢复后仍只有一个自有 hook。重启会原位修复被停用、订阅和回调被修改的 hook；删掉自有 hook 并保存新回调地址，重复保存仍只有一个替代项，归属标记和 HMAC 密钥保持一致。两个真实签名事件获 202 并各驱动一次 Local 原生 Runner 接单、退出、回收；无关 hook 和同名 Runner 保持不变。
