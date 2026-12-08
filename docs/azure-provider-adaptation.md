# Azure Pipelines 厂商域适配与真机验收规范

基线：`301fc4a2f451f77d021448b40e95e5650e3c82c5`（PR #4 合并后的 master）。本阶段按单一厂商逐家适配、逐家验收，Azure 为第一家。设计依据：[架构真源](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/docs/架构设计.md)、[基础包验收](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/docs/provider-base-acceptance.md)、[逐域审查](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/docs/domain-contract-audit.md)。本 PR 的目标不是实现另一套 Azure 运行器，而是使真实 Azure 云宿主成为现有公共 Provider 契约的一个实现。

## 1. 范围与完成门槛

- 仅适配 `src/provider_azure_pipelines`、该厂商必要的宿主部署材料、专项测试和文档。直接导入 `runnermeld_provider_base`，以 Local 的薄域装配为参考。
- CircleCI、CNB、Local、Cluster、Web、Kernel、SDK 不做顺带重构。若真实 Azure 实验发现公共契约确有缺口，先报告证据及最小公共修订方案，取得授权后才调整；不得自行增加厂商特判或第二套生命周期。
- 最终验收必须使用真实 Microsoft-hosted 云计算资源、真实 Kernel/Cluster/Web/Gitea、公共宿主制品和原生 act_runner。模拟 API、隔离假适配器、仅调用 Azure create/cancel、或 Azure Pipeline 本身执行成功均不能替代完整链路验收。
- 首选 Linux x64、Windows x64 逐一验证（先验证一个规格再扩展），macOS ARM64 仅在实际镜像、架构、公共制品、原生 supervisor 和 Runner 能力均有证据后验收；否则明确标记未验证且不发布受管能力。不要把镜像名称当架构证据。
- 本规范要求真实云验收，但不构成无上限消费授权。实际提交流水线前核对现有隔离项目、额度、计费边界与用户允许的运行规模；优先既有免费额度、单并发、短任务和最少运行次数。若缺可用凭据、隔离站点、明确额度/费用边界或宿主网络可达性，先报告并请求必要授权。禁止开启付费并发、购买额度、改生产 Gitea/流水线或跨仓库集中构建规避限制。测试结束清查所有资源和身份。

## 2. 源码调查与迁移边界

当前 [Azure domain.py](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/src/provider_azure_pipelines/domain.py) 独立实现配置、存储装配、准入、去重、异步任务、十处理器及生命周期；create_resource 直接启动 pipeline，传送 startup_script/startup_env；start/stop 尚未实现受管原生语义。旧 release 通过 Azure Build cancel/状态观测，不能证明 Runner 已优雅退出。

[client.py](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/src/provider_azure_pipelines/client.py) 已有项目范围 REST 7.1 调用、PAT 认证、run_pipeline、get_run、get_build、cancel_build、list_builds 等；保留并验证真正厂商 API 差异。当前列表调用并未提供完整分页证据，额度事实不得由截断列表伪造。 [state.py](https://github.com/CurioForges/RunnerMeld/blob/301fc4a2f451f77d021448b40e95e5650e3c82c5/src/provider_azure_pipelines/state.py) 现有 Windows/Linux/macOS 规格、分钟额度换算、组织/项目/流水线配置和共享池事实是迁移调查起点，不把旧声明当成已验证能力。

| 公共基础包（直接复用） | Azure 适配器（仅厂商差异） |
| --- | --- |
| ProviderDomain + register_handlers，十处理器 | 域装配、Azure 设置 schema/校验与规格事实 |
| Store、公开投影、准入、共享池外部占用、通知 | Azure 真实额度、并发/占用、vmImage、项目及流水线作用域 |
| 逻辑预留、稳定 operation ID、运行时编排与恢复 | Azure pipeline 提交/受理、精确 run/build 身份、厂商状态观察 |
| RegistrationFact、RuntimeResource、RuntimeAdapter | 可信受理及身份回读、远程命令投递及证据取得 |
| host_runtime、runner_environment、原生 supervisor | 公共宿主制品部署、Azure 宿主环境映射与安全传输 |
| 已有 stop/release/cleanup 语义 | 厂商计算释放及终态证明，不重复公共身份编排 |

域入口应像 Local 一样薄；迁移后旧公共生命周期路径应删除，不能靠保留两套 handler 来过渡。若旧非受管资源仍存在，先证明旧账本的安全收尾/升级边界，不抹除历史授权数据，不假装旧资源为新受管资源。既有对外配置/脱敏/错误契约保留合理兼容。

## 3. P0：真实厂商能力调查与最小探针（先于完整适配）

1. 确认隔离 Azure 组织/project/pipeline、实际可用 hosted job、免费或已授权额度、可用镜像及 OS/arch；验证项目权限、真实执行器及网络能够访问隔离 Gitea、所需可信制品和控制通路。
2. 先调查现有宿主流水线的实际源码/配置（当前仓库树未见专门 Azure YAML），不要假设可编辑、已有参数或远程控制设施。若需新增/改造隔离 YAML，版本化最小启动入口，报告实际路径及权限。
3. 最小探针证明：原 operation ID 的远端受理可重读；云宿主能够安装、校验并调用同一 host_runtime 和 supervisor；能够在 Runner 尚未注册、已注册待启动、已运行时传递受管指令并读回可信事实。明确远端命令、确认、证据的来源、授权、持久性和网络限制。
4. Azure Build cancel 是厂商强制取消路径，不等于 supervisor 的 graceful，也不能仅凭 HTTP 2xx 判定计算资源已释放。若实际平台无法在运行中投递原生优雅停止，先交付阻塞证据和最小可行控制通路方案；不以假 stop、SSH 假设、固定延时、单纯取消 pipeline 或日志文本猜测通过验收。
5. 选择足够小的厂商传输方案：优先现有可用能力及公共宿主入口。需要跨宿主通路时先说明可信命令/结果如何与资源及 operation ID 绑定，如何避免双向凭据泄露、重放和迟到启动；不得在厂商域之外自行新建中心调度服务、旁路控制面或第二数据库。不能将 Azure 服务连接、变量或日志当作自动可信证据。

## 4. P1–P4：构建真实 Azure 适配器

### P1 域装配与供给
直接装配公共 ProviderDomain，十 Handler 注册只保留一份。将 Azure 设置、规格映射、分钟计费和真实共享池占用转为公共事实。使用 PR #4 的 externally_active 严格契约区分 Provider 账本占用与真实外部占用，避免重复扣减，未知事实 fail closed。核对 Azure 列表分页、额度来源/周期/作用域及真实计费；估计值明确标识，不能凭本项目历史宣称整个组织剩余额度权威。真实平台未知或未验证规格不声明 runner_lifecycle_version=1；OS/arch 按明确配置与实际宿主证据，不从 spec_id 猜测。

### P2 预留与远端受理
create_resource 只建立公共逻辑预留，不提交真实云 job；start_resource 经过公共持久化授权后，适配器按稳定操作身份取得真实云宿主并执行注册。采用既有 registering 与 RegistrationFact 观察机制；受理与实际在线/运行分离。必须验证重启、API 超时/丢回执后能按原作用域、资源和操作 ID 找回确切 run/build；不能只靠 pipeline 名、时间窗口或模糊匹配，不能盲目重发 POST。无法证明受理走原未知路径、持有资源义务并收尾；迟到身份仅用于已撤销操作的清理，不继续启动。

### P3 公共宿主部署与执行
真实云宿主使用已构建的公共 host artifact（匹配 OS/arch、固定版本、独立可信 SHA-256），与 Local 共享 host_runtime、环境规范 runnermeld-base-v2、原生 act_runner 及 supervisor。Azure 层仅负责部署、命令传输、观察和计算资源生命周期，不另写 register/daemon/环境配置/退出逻辑。远端控制必须支持同一受管资源跨进程恢复并区分 register/prepare/launch/inspect/fence/graceful/force/cleanup；不得把脚本启动即视为 Runner 已 ready。实际身份必须由可信通路校验实例级 ephemeral、capacity=1、目标和原操作身份；Runner 完成最多一个任务后退出。

### P4 停止、释放、恢复
普通缩容通过公共 stop → 宿主 native graceful；不杀正在执行的任务。确切退出/never_started 后才进入计算释放，区分 Azure 取消请求受理、pipeline/job 真实终态、计算释放、Gitea 身份清理。hard_limit 只走原有明确授权强制路径；不可用或证据缺失维持占用和恢复义务。Provider 重启后重建同资源适配器，不重复注册、启动、创建或换 ID 重试。资源作用域与必要旧配置引用应可恢复；仍有义务时保护关键作用域配置不被替换。不得持久化调用者 registration/admin token 到公开账本、去重、YAML、制品或日志；使用现有秘密管理和厂商安全传输，所有报告脱敏。

## 5. 真机验收矩阵（P5）

先以现有单元/模拟契约测试排除低级错误，再使用隔离真实云环境。最小目标是一个实际 Azure hosted 规格完成全部核心行为；第二个 Windows/Linux 规格按已授权额度执行同等关键链路；没有真机证据的规格不得宣称支持。

| 编号 | 场景 | 必须有的权威证据 |
| --- | --- | --- |
| AZ01 | 公共域装配、真实供给 | 同一十 Handler、真实 Azure 项目/镜像/OS/arch/额度及共享池，未知禁止准入；无公共流程复制 |
| AZ02 | 只预留、未授权启动撤销 | 真实 Azure 运行列表无新增 job，原 Allocation/槽位归还；隔离环境验证 |
| AZ03 | 正常端到端 | 真实签名 Webhook→Web→Cluster→Azure Provider→真实 hosted job→公共宿主→原生 ephemeral Runner→真实 Gitea 工作流成功→Runner 退出→Azure 资源释放→Allocation 关闭及身份清理 |
| AZ04 | 连续两单 | 两个独立 Allocation、两个独立原生一次性 Runner，各自只执行一单，无复用或热备 |
| AZ05 | 等待云宿主/注册期间撤销 | 需求持续时正常异步推进，真实取消需求后无需 Runner ID 即安全回收；迟到回执不重新启动 |
| AZ06 | 优雅停止与在途任务 | 真实宿主收到原 stop ID、原生 supervisor 的可核实证据；正在运行任务不因普通缩容中断；核对空闲退出，保留 T23 允许的在途领取边界 |
| AZ07 | 释放证明 | 原生退出和 Azure job/计算终态分别确认；丢失释放回执/取消受理不能提前关闭；确认后只释放一次逻辑义务 |
| AZ08 | 重启和回执丢失 | 真实运行期间隔离 Provider/Cluster 重启，注入响应丢失而非伪造远端终态；同 operation ID 恢复，证明远端提交/注册/启动无重复 |
| AZ09 | 真正未知及安全边界 | 无法核实受理或身份、网络暂不可达时不盲重试，不丢已有资源；对照真实云事实收敛。强制停止若需单独耗额/风险授权，未验就标未验 |
| AZ10 | 制品与平台 | 真实 OS/arch、公共制品版本和独立 SHA-256、环境工具验证、脱敏 Runner/supervisor 证据；平台单独记录 |
| AZ11 | 范围及回归 | 原 10/7/2 Handler、Local 真实或已有回归及公共基础包/Cluster/Web 测试；无其他厂商适配、无 Kernel/SDK 改动 |

普通优雅停止测试使用可控短任务，不为覆盖矩阵制造大量真实云 job；可在同一隔离 run 中合并不互斥的验证，故障注入优先在控制面而非制造真实平台事故。所有真实运行记录 run/build ID、Allocation/resource/operation ID、脱敏时间线、权威事实及关闭状态，记实际使用分钟数、是否发生费用、清理清单。失败/超时/权限不足单独记录，不能用 mock 填补真实验收。禁止在正式生产运行器、真实业务任务或不可控计费环境注入故障。

## 6. 交付与收尾（P6）

- Azure 薄域装配、真实差异适配器、必要隔离流水线/部署材料、公共 host artifact 引用及版本说明。
- 真实平台控制通路的最小探针及安全性证据、按 AZ01–AZ11 的实际测试报告、各平台支持/未验证矩阵、具体阻塞和资源清理/费用记录。
- 统计基线到 HEAD 的业务源码增删，分别统计 Azure 公共机制移除、真实差异新增和测试/文档；不能以行数替代可靠性。
- 如公共包缺口确有实证，单独报告后取得授权，禁止把厂商差异反向污染基础包或 Cluster。未验收的规格继续禁止受管能力。只有真实链路完成且无未收尾资源、既定必测行为有证据时，才建议合并本阶段。保持草稿，不擅自合并、部署生产或迁移下一家。

本次提交仅建立设计及验收规范，尚未执行任何 Azure 云任务。