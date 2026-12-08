# Azure Pipelines 厂商域适配与真实宿主验收

## 1. 任务目标与唯一基线

基线：`301fc4a2f451f77d021448b40e95e5650e3c82c5`，PR #3 公共 Provider 基础包和 PR #4 逐域契约收尾均已合并。依据 [架构设计](架构设计.md)、[基础包构建规范](provider-base-construction.md)、[基础包验收](provider-base-acceptance.md)、[逐域审查验收](domain-contract-audit.md)。

本阶段不再建设基础软件包，而是以 Azure Pipelines 作为第一个真实异构厂商适配实现。Azure 域直接导入 `runnermeld_provider_base`，使用现有 ProviderDomain、十个处理器、公共准入、持久化、生命周期、恢复、事件和统一宿主制品。证明真实 Azure 托管计算资源能够由现有 Cluster 请求，部署同一个原生 Runner、执行真实 Gitea 作业、退出并释放。不能以 mock Azure 或本机进程代替最终实链。

**范围**：仅 Azure 厂商域、其所需部署定义及测试、验收文档。Local、CircleCI、CNB 不做适配或重构；Cluster、Web、Kernel、SDK 保持现有职责和代码。若实际 Azure 验证证明公共包契约不足，先报告实证、最小通用缺口与影响，单独评审；不在适配器中绕过公共机制，不自行扩大改造范围。保留对 Local 的必要回归测试。

## 2. 源码盘点与边界

现有实现：
- `src/provider_azure_pipelines/client.py`：Azure REST 7.1，PAT 鉴权，流水线触发、run/build 查询、build cancel、构建列表。
- `src/provider_azure_pipelines/domain.py`：仍有独立十处理器、配置、准入、去重、供给发布、轮询与回收编排；旧 create_resource 提交流水线、用 templateParameters 传递启动脚本/环境；start/stop 未实现受管原生控制。不能直接复用旧状态机。
- `src/provider_azure_pipelines/state.py`：组织/项目/流水线、vmImage、托管分钟额度、strict_free / estimated_allowed、软硬限、共享池等事实。
- 公共层已有 SupplyFacts / externally_active、ReservationIdentity、RegistrationFact、RuntimeResource / RuntimeAdapter、原生 host_runtime、格式 2 宿主 ZIP 和 runnermeld-base-v2。完整异构假厂商测试和真实 Cluster 注册三路径测试是契约基线，不是 Azure 实测。

目标结构以实际代码最小化为准：薄域装配（导入 ProviderDomain、register_handlers）、Azure 适配器、现有 API client、Azure 配置/规格/额度事实。由 Azure 适配器承担厂商 API、构建身份、部署/传输、实际控制/观察及回收差异；删除已被公共层覆盖的重复编排。不引入 local/cloud 模式、按厂商 ID 分支、第二个调度器、额外业务域或账本，不把 Azure YAML 变成第二套 Runner 生命周期实现。

## 3. 实施步骤

### P0：真实环境和操作边界先核实

从现有配置/授权路径读取必要的 Azure 和 Gitea 接入信息，不在 PR、日志、命令输出或公开制品中展示密钥。核实可用的隔离 Azure 流水线、组织/项目、托管代理规格、免费/已授权额度、共享并发、网络可达性、Gitea 实例级 Runner 注册、Webhook、宿主 ZIP 与原生 Runner 获取方式。记录哪些是实际观察、哪些尚未验证。

本 PR 用户已明确进入真实机器验证阶段：允许使用已有授权且额度充足的隔离 Azure 流水线开展必要的实链测试；首次限定单个并发槽、短任务、最小可重复样本，不主动购买额度、升级付费计划、超出已授权额度或绕过 strict_free/软硬限制。没有安全的隔离目标、预算事实未知、必要网络/凭据缺失时，先记录阻塞，不猜测或对生产进行试错。每次实验记录运行 ID、开始/结束、实际消耗及释放确认，结束清查残余资源。不能用重试风暴消耗云额度。

核实旧 Azure 账本是否有活跃资源或待清理义务。不得自动丢弃旧记录、重置数据库或假装旧资源具备 v1；先确保原义务可回收再切换。若需要兼容或数据处理，提供最小有证据的迁移方案单独评审。

### P1：供给事实和薄域装配

保留 Azure 的真实 API 调用、组织/项目/流水线作用域、vmImage 映射、托管分钟计算、规格配置和错误映射。用公共 ProviderDomain 装配十个处理器与原事件连接；通过 SupplyFacts 输出额度可信度、容量、阶段、共享池及明确外部占用。

核实 Azure 查询范围、分页/续页、账户共享的实际并发和可获得的额度事实。代码中的默认额度/并发不是该账户的真实证明。保留 strict_free/estimated_allowed 与现有软硬限语义；不把部分构建列表或不可得的账户额度包装为 authoritative。不重复统计本域已绑定 build 和真正外部占用；复用 PR #4 externally_active 契约及公共单池验证。未知/不完整事实禁止新增，但不影响已有义务的核实与回收。保留配置变更后旧事实失效，慢厂商 I/O 不持有公共全局锁。外部事实刷新使用已有 reconcile/可用的事件与公共接口，不另建业务协调器。确切配置作用域变更须防止遗失既有资源及清理义务。

### P2：真实资源身份与启动授权

create_resource 只做公共逻辑预留，尚未 start 授权不提交 Azure pipeline、不注册 Runner。start_resource 经公共生命周期在持久化原操作意图后，由 Azure adapter 提交唯一受控流水线运行并建立其稳定关联（至少原资源、原 start operation ID、Azure 组织/项目/流水线/run/build 及目标 Runner）。

先验证 Azure 实际 API 是否能够可靠地重读受理并恢复关联。提交超时、丢回执、进程重启不能凭新 operation ID 盲目再提交；若平台不支持可靠幂等，采用真实可验证的原操作关联与保守未知处理，不假设 API 支持未验证字段。不能找到原受理/释放证据时持续保留义务与占用，不擅自认领其他构建。

正常受理后等待宿主身份走现有 registering / RegistrationFact；只在可信证据对应原资源和操作时返回 accepted。身份晚到后由既有 observer 推进，按原 ID 核对实例级 ephemeral Runner 的精确身份，持久化启动授权再启动。注册真正未知按现有安全分支回收。Cloud 启动不能依赖 Cluster 直接操作宿主。

### P3：统一宿主部署、原生 Runner 控制和真实证据

Azure 流水线仅作为厂商侧承载与调用公共 host_runtime 的部署入口。使用同源格式 2 宿主 ZIP、校验独立可信摘要及平台，使用已验证版本的原生 act_runner 和原生 supervisor，调用现有 runnermeld-base-v2 环境准备。不在 Azure 中复制 Runner 配置、注册、启动、停止或恢复算法。Runner 本身作为子执行过程，Gitea 原生分派任务，不做自定义任务调度。

先验证远端宿主可否通过现有基础设施获得原操作的 start/stop 授权和返回可重读证据；根据真实 API/网络能力选择最小认证控制传输。传输只是厂商差异，不是第二个状态机/服务域。控制请求和证据应绑定原资源、原操作和目标，防止串资源、重放、伪造、过期授权。Azure agent 失联、网络中断、域重启后仍能区分受理与事实。不得假设 SSH、取消构建、普通日志行或未验 API 能提供原生退出证明。若目前没有可信的控制或证据通道，优先做小规模实证并报告缺口，不制造假成功。

凭据仅走已有安全配置/私有传输（例如经实测支持的 secret variables、私有 stdin 等），不把 Gitea 注册令牌或管理 PAT 放入公开 template parameters、启动脚本、URL、明文环境清单、资源行或普通日志。宿主不需要 Atelier SDK/Kernel；不将控制面管理 PAT 交给宿主作为便捷替代。证据渠道应允许身份、退出事实和已关闭计算资源的后续核实。

### P4：普通退出、硬限制与实际回收

普通缩容沿原 stop_resource(graceful)→原生 supervisor 优雅信号→原生退出证据→release_resource。执行中的 Gitea 作业不得因为普通缩容被平台 cancel 强行截断。允许原有 T23 在途领取竞态，以原生优雅退出保护执行中任务，不增加领取屏障、排空状态机或任务重试。只有既有明确 hard_limit 授权或已证明的安全回收路径才使用相应强制能力。

Azure build cancel 请求/响应不能替代 native Runner 退出，也不能替代 Azure compute 已释放证据；已确认 Azure 终态和宿主不可继续执行才可按契约确认对应事实，不能仅凭离线/超时提前关账。等待注册时需求取消、迟到身份、丢回执、释放不明均沿原操作收敛；不再启动已撤销的 Runner。身份清理与算力释放分开，释放成功后仍可继续清理准确的迟到 Runner 记录。保证流水线在 Runner 正常退出后实际收尾，检查对应托管代理槽位与 Azure 构建状态。

## 4. 验收矩阵（AZ01–AZ12）

| 编号 | 验收要求 | 证据 |
| --- | --- | --- |
| AZ01 | Azure 薄装配，公共十处理器唯一，其他域不改 | 源码、调用链、增删统计 |
| AZ02 | 真实额度/规格/共享池及外部占用、软硬限制；未知阻断新增 | Azure 真实只读响应的脱敏证据，专项测试 |
| AZ03 | create 逻辑预留；start 前撤销无真实运行或注册 | 调用记录、Azure 查证、Allocation/资源账本 |
| AZ04 | 真 Azure 托管宿主部署同一已校验制品及原生 Runner，v2 环境烟测 | 实际 run/build ID、OS/arch、制品摘要、版本、工具验证 |
| AZ05 | 真正的 Gitea 排队需求→现有 Cluster→Azure Provider→原生 Runner→作业成功→释放 | 真实签名 Webhook、原始操作关联、作业输出、退出/释放/身份清理事实 |
| AZ06 | 第二个独立任务用另一一次性 Runner，上一任务的资源已释放 | 两个 Allocation/Runner/build ID 与最终状态 |
| AZ07 | 正常异步受理，身份晚到，Provider 重启后恢复同一真实 run，零重复提交/注册/启动 | 真实 Azure 资源配合受控回执/进程故障注入，不靠测试手工补发 start |
| AZ08 | 等待注册时撤销与真正未知结果分支，迟到结果只核实清理 | 原操作 ID、无重新启动、未确认释放仍占用、最终收敛 |
| AZ09 | 原生优雅退出和 T23 语义：空闲退出、在途领取/执行中的作业不被普通缩容杀掉 | 真宿主 supervisor 证据、真实 Gitea 作业状态、Azure 终态 |
| AZ10 | 真实释放与回执丢失/重启恢复，未释放不关账；原身份清理独立 | Azure API 证据、原释放 ID、最终无残留 |
| AZ11 | 公共包、Local 及现有 Cluster/Web 合同回归；恶意或错误身份、凭据泄漏与越权拒绝 | 单元/集成/隔离故障测试、脱敏检查 |
| AZ12 | 平台能力声明与真实验收一致，所有试验清场 | 分平台结果、运行 ID/耗时/消耗、未验证项目、资源审计 |

真实首次参考规格优先 Linux x64（已有宿主制品参考）；这是实施建议，不等同 Azure 实际支持结论。之后按账户真实可用且已授权的 Windows x64、macOS 等规格逐项验证。仅真实验收过的规格声明对应 managed runner 能力；其他规格保持未验证/不具备可分配受管能力，不能用 Linux 结果替代 Windows/macOS。若某项需要超过额度或现有设施不允许安全复现，标明未完成，不将模拟测试冒充真实结果。

故障注入允许丢弃原真实调用的回执、控制实际等待窗口、重启隔离域；不允许伪造 Azure build、Runner 退出或释放事实。针对非法身份、未知事实、配额边界等不必刻意消耗云资源的组合，用单元测试补足。真实主链、异步等待与回收、原生优雅停止及实际释放必须有真实托管宿主证据，不能只靠假件。执行时按最少真实运行数量组合测试，但不能降低门槛。

## 5. 交付、变更控制与结束标准

1. P0 实证及真实环境/授权/额度摘要；必要时先给出厂商控制传输的实验证据与选择依据。
2. Azure 适配代码、部署定义及公共制品版本锁定；实际删除的重复机制清单，与基线的业务代码增删量。
3. 逐项 AZ01–AZ12 验收报告，区分真实 Azure、真实 Gitea、模拟、未验证、阻塞。提供可复现命令、脱敏记录、原操作与资源关联、终态、消耗和清场记录。
4. 如出现公共契约缺口，先提交证据并请求最小变更范围评审；不为 Azure 绕过通用机制。其他具体厂商适配留到独立 PR。
5. 保持 Draft，完成后在本 PR 回复最终 HEAD、结果及剩余未验证范围。未获后续明确授权不合并、不部署生产，不修改现网数据。不因只完成代码或模拟测试就宣布 Azure 适配完成。

最终标准：真实 Azure 厂商域作为公共基础软件包的首个云端参考实现，能够在已验收平台上经现有 Cluster/Gitea 按需运行一次性原生 Runner，并可靠地完成真实资源回收闭环。