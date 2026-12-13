# Provider 公共基础设施全面重建：处理器契约与实施约束

状态：目标设计，待实施。本文件作为本分支设计真源。Provider 是公共算力供应基础设施，不是旧 Cluster 的内部执行部件；此次为删除旧实现、从零重建，不是修补旧 provider base。

## 范围与保留项

全面删除重写 src/runnermeld_provider_base 现有实现（旧 handler、生命周期拆分、供给镜像/通知补偿、旧账本与迁移逻辑）。各厂商域（Local、Azure、CNB、CircleCI 等实际存在的适配）按新公共基础设施契约重新接入；保留真实外部平台能力与必要的官方 SDK 使用原则，不继承旧公共执行框架。具体厂商外部 API/能力以已验证事实为准，不虚构支持。只兼容已有各 Provider 配置凭据读取；当前各域使用本域 store_provider_* 的 global/config（read_one("global")），逐厂商核对现有凭据字段、账号/组织/项目等必要归属，不能覆盖或导出明文。旧资源/操作/供给账本和历史不兼容，不迁移。其他域不在本分支重构范围；Web/Cluster 迁移另行联调。

## 公开处理器（每个厂商严格六个）

| handler / message_type | 做什么 | data / result | 保证 |
|---|---|---|---|
| get_config_schema / GetConfigSchema | 描述厂商配置 | {} / 统一 group_title, group_description, order, sections 表单 | 与真实配置能力一致，不含秘密、不要求了解厂商实现；无副作用。 |
| get_config / GetConfig | 读取权威配置 | {} / {values:脱敏配置与凭据是否配置} | 已保存配置；明确未配置与读取失败；不触发外部 API 或资源操作。 |
| set_config / SetConfig | 修改厂商配置、规格、额度限制和启用状态 | {values:patch,operation_id?:string} / {updated,values,provider_status} | 成功修改已持久化，未指定字段/空白凭据占位保持原值，约束由 Provider 负责；自主处理对资源的实际影响并通知供给变化；不依赖 Cluster 协调。 |
| request_resource / RequestResource | 接收一次性算力资源申请 | 见共同接口 | 准入/共享容量及额度权威；并发不超额；同一业务身份不重复创建；受理前持久化执行义务；自主创建、注册、启动、观察；最终结果主动通知 Cluster，受理不等于就绪。 |
| release_resource / ReleaseResource | 接收指定资源/申请的释放请求 | 见共同接口 | 指定身份且归属一致；重复释放安全；安全停止、回收计算资源和身份清理由 Provider 负责；正常不强杀执行中的 Job；真实确认释放才解除容量占用；主动通知结果。 |
| get_status / GetStatus | 统一查询权威状态 | 见共同接口 | 支持供给、额度、规格、共享池和资源定向查询；同一状态内语义一致；权威/估算/未知明确区分；不返回秘密；不推进/修复/创建任何业务。Cluster 与 Web 共用一个状态接口。 |

删除 set_enabled、get_web_view、get_cluster_supply、create_resource、acquire_access、start_resource、stop_resource、reconcile 旧公开处理器；release_resource 改为新完整回收契约，不保留旧分步控制路径。申请、释放、查询三个核心处理器以外仅有三个配置处理器，不增兼容别名或内部步骤的公开处理器。启用/禁用通过 set_config 表达，Web 状态通过 get_status，旧 UI 调用待同步迁移。

## 新公共基础设施职责

- 公共包提供统一六处理器注册、共同事实数据和必要的业务规则；厂商内部适配负责真实云/本机 API、规格、额度、资源、Runner 执行与观察。按最小必要机制重新推导模块，不预设继承旧类、旧状态机、旧目录或旧测试。
- Provider 自身独立完成容量/额度准入、计算资源创建、Runner 注册和启动、运行状态观察、原生一次性 Runner 退出、资源释放、注册身份清理。正常完成自动回收，无需 Cluster 的停止/回收推进。必要的释放指令只表达释放意图，不指定底层停止步骤。
- 同一请求保持稳定业务身份，真实的厂商副作用及不确定操作由资源所有者处理；明确拒绝/失败与已受理但尚未就绪严格区分。受理后的失败仍须自行处理已有资源。额度硬限制及资源安全规则由 Provider 执行，不能要求 Cluster 重复实现厂商内部策略。
- Provider 主动向 cluster.notify_provider_changed 提交权威业务事实，而非仅提示“有变化请全局查询”。供给状态、资源状态、已确认 Runner ID、真实释放/用量/失败等按共同接口表达。事实正确性、完整性、可交接性由 Provider 负责。无重复注册、通知覆盖、消费方补偿的旧 peer_link 模式；利用内核真实身份、回执及生命周期能力，不假设观察流无损。
- get_status 与所有配置查询纯只读。不把外部厂商操作伪装成查询或定时协调。对确实没有事件 API 的厂商，按本域真实业务需要观察相关资源/额度，禁止无理由轮询全量历史。
- 配置凭据通过内核 SDK 读取，错误显式；不直接读写内核数据库；不创建额外凭据仓库。新数据结构只从真实职责推导。

## 实施与验收

- [ ] 清除旧公共实现，按新六处理器契约重建；每个厂商实际注册结果可自描述/Schema 校验；不得残留旧公开路径、旧分步生命周期或协调器。
- [ ] 逐厂商凭据格式兼容测试，不读取/输出真实秘密至日志或测试报告；保留必要的账号/项目身份，配置空白编辑及读取失败不覆盖。
- [ ] 并发准入/共享池/额度测试；重复申请同一身份不重复创建；不同请求严格按准入决定；明确拒绝、未知外部执行结果、启动失败、退出、释放、清理均由 Provider 自行收敛并通知。
- [ ] 正常一次性 Runner 生命周期无需 Cluster 发出 start/stop/release 推进；取消未开始申请与撤回正在运行资源符合安全规则；不杀无关 Job，实际 dispatch 归 Gitea。
- [ ] get_status 权威数据一致性、定向范围、未知与估算、脱敏及无副作用；通知故障/重启仅恢复明确业务义务，不丢不同资源事实，不依赖 Cluster 五秒扫描。
- [ ] 先用契约替身独立验证，再与新 Cluster 真机联调；各厂商真实外部 API 能力及 CI 配额验收单独记录，不能用模拟结果宣称真机成功。说明尚未迁移的 Web 调用、SDK 版本、剩余风险；不自动部署/合并。

## 共同约束及跨域契约（两个重写分支共同冻结）

- 基线：master `cdb91d423ad2a740956b74093aa82610f5399e93`。不继承 PR #29 或旧 A01/A02 实现。两个分支独立开发，不互相复制旧源码。
- 谁的职责谁实现，谁的事实谁负责正确性、完整性和一致性，谁的缺陷谁修复。Cluster 管需求/选择/申请关联；Provider 管供给/准入/资源全生命周期；Gitea 管实际分配及 Job 事实；Kernel 管通信、回执、持久化基础设施、域和端口；Web 管展示和用户交互。
- 使用 Kernel 已提供能力；从内核提供的 source_domain 获取身份，按公开契约调用，不重复实现消息路由、投递账本、传输去重、端口代理、进程监护或存储分页。相信权威结果；消费方仅验证契约、身份、业务关联及合法状态转换，不重复证明生产方事实。
- 业务 RPC 使用内核的可靠业务消息与终态回执，不以可丢失观察流承载必须送达的业务事实。内核并非离线邮箱，不保证跨进程自动重放或外部副作用恰好一次；本地等待超时不等于执行失败。仅在明确失败/未知结果时按原业务身份恢复对应义务；不盲重发，不以全局扫描补偿。业务去重限于真实外部重复事件和业务申请身份，不复制内核传输去重。
- 查询是只读的，不推进任务、不修复记录、不创建订阅。未知显式表示 unknown/null 或错误（不得伪造零/成功/空集合）。完成 RPC、受理业务和业务最终成功严格分开。错误使用明确的 code/message/retryable/details；秘密不得进入公开状态、展示和日志。
- 使用实施时已验收的 Kernel 结构化处理器契约能力（当前规划目标 v0.0.9 或更新兼容版）；注册每个 handler 的 purpose、版本、message_type、params/data/result JSON Schema 及实例。版本升级/其他域迁移单独协调，不因旧 SDK 引入兼容调度器。

### 双方共同接口（v1 语义；字段是新契约的设计选择，具体类型/约束在实现前注册为 Schema）

所有调用 params={}；下列 data/result 是业务数据，不包含内核回执包装。request_id 为 Cluster 持久化分配的稳定业务申请身份；provider_id 由可信路由/发送域决定，payload 若重复提供则必须一致。resource_id 为 Provider 身份，可在尚未分配时为 null；一次请求只对应一个资源供应任务，不把来源 Job 绑定为原生 Runner 必须执行的 Job。

| 目标 / message_type | data | 成功 result 及保证 |
|---|---|---|
| provider_*.request_resource / RequestResource | request_id, spec_id, runner:{gitea_url,name,labels,mode:"ephemeral"}, 必要注册授权 | request_id, resource_id (nullable), status, accepted:true；已受理义务持久化；不等于启动完成。明确拒绝返回业务错误。重复同身份同意图不重复创建；身份冲突报错。 |
| provider_*.release_resource / ReleaseResource | request_id 或 resource_id（可同时提供，必须对应） | request_id, resource_id (nullable), status, accepted:true；确认接管回收义务而非伪称已释放。正常释放不强杀执行中的 Job。 |
| provider_*.get_status / GetStatus | 可选 scope/spec_id/resource_id/request_id；空对象提供公开供给及状态摘要 | version, provider_id, revision, observed_at, 所选 provider/specs/pools/quota/resources 等权威状态。明确未知/不可用；支持定向查询。 |
| cluster.notify_provider_changed / NotifyProviderChanged | version:1, event_type, revision, observed_at, fact；资源事件还带 request_id/resource_id | accepted:true；已按契约消费或持久化接管该事实，不表示其他后续业务已完成。重复/过时事件按真实身份与版本安全消费，不重复推进。 |

事件语义：supply_changed 携带受影响规格、共享池和额度的权威供给事实（足以选择或排除受影响申请）；resource_changed 携带对应资源/申请的真实状态及已确认 Runner 身份（若已有）；request_failed 携带明确拒绝/失败原因及是否仍占用资源；resource_released 携带资源真实释放、用量及清理状态（未知不可伪造）。Provider 负责事实完整性、顺序/版本语义、结果通知的业务交接；Cluster 不得建立第二套 Provider 状态机或周期性回读验证。需要恢复时仅针对未确认的具体义务或重启后的本域未完成任务，利用权威定向查询。禁止用按目标域覆盖待发送事件的方式丢弃不同资源的业务事实。两边在联调前共同核对最终 JSON Schema；不得一方单方面改变字段含义。外部授权参数只传必要值，避免秘密进入展示、诊断和不必要的持久记录；使用内核公开机制处理秘密，审查持久消息载荷的凭据暴露边界。

### 共同验收及切换

- 先以隔离实例/契约 fixture 证明每个域的行为；另一个域暂未迁移时可以用契约测试替身，不能把替身结果当作真实跨域验收。
- 正常运行无全局协调器、全局 dirty、固定五秒全局扫描或消费方常驻补偿。真实外部 API 无通知能力时，Provider 在本域按必要的资源范围观察；这不是 Cluster 周期性协调的理由。
- 切换前等待旧执行中的 Job 和云资源安全收敛，确认无未回收资源，再清理仅本次授权范围的旧业务状态。凭据读取必须验证但不得回显明文；不直接操作 Kernel SQLite、不删其他域记录。不自动部署/合并/切换生产。
- 两个 PR 的最终契约需联调一致；Web 的旧 webhook/reconcile 路由、状态读取及快捷启停需单独同步迁移。不得因旧调用方未迁移而恢复旧 handler 或全局协调器。单个分支独立完成不代表可独立生产上线。
