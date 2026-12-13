# Cluster 全面删除重写：处理器契约与实施约束

状态：目标设计，待实施。本文件作为本分支设计真源；旧源码仅用于确认既有凭据格式与必要的调用事实，不作为新实现模板。

## 范围与保留项

删除并从零实现 src/cluster 的业务运行代码、旧状态机、协调机制和旧测试的实现假设。只兼容已有凭据读取：内核 SDK storage_query({record_id:"global",limit:1}) 读取 store_cluster 的 category=config/record_id=global，保留 gitea_url、admin_api_token、default_registration_token、webhook_secret；已有 allow_instance_token_lookup 的授权语义不得擅自扩大。旧 webhook_callback_url 迁移到 Cluster 自有端口；若复用已有受管 Hook，只读取必要 owner/id，旧 verified 和旧诊断不继承。读取失败必须报错，不得以默认值覆盖已有秘密。旧 Allocation/Runner/请求/历史/去重/观察/迁移账本全部不兼容，不复制、不迁移；本轮建立新记录。其他域业务源码不在本分支重写范围；必要启动装配及 Cluster 专属端口可调整，跨域兼容由联调分支协调。

## 公开处理器（严格六个）

| handler / message_type | 做什么 | data / result | 保证 |
|---|---|---|---|
| get_config_schema / GetConfigSchema | 描述 Cluster 配置表单 | {} / group_title, group_description, order, sections | 与 set_config 实际支持项一致；无秘密、无副作用。 |
| get_config / GetConfig | 读取当前已保存配置 | {} / {values: 脱敏配置与凭据是否配置} | 权威、脱敏；区分不存在和读取失败；不查其他域。 |
| set_config / SetConfig | 修改配置和必要 Gitea 接入 | {values:patch, operation_id?:string} / {updated,values,接入状态} | 成功修改已持久化，未指定字段/空白占位凭据保持原值；明确外部接入结果，不伪称接入成功；仅处理配置变化实际影响，不触发全局协调。 |
| notify_provider_changed / NotifyProviderChanged | 消费 Provider 权威供给与资源事实 | 见共同接口 / {accepted:true} | 可信 source_domain；接管事实后才确认，定向推进对应申请；不重新证明权威事实，不扫描无关资源。 |
| get_web_view / GetDashboardView | 当前集群业务数据 | {} / {version:1,revision,view} | 查询纯净；视图保持当前 Web 所需 domain_id、online、gitea_url/gitea_setup、runners、matrix_slots、active_tasks、active_task_counts、runner_spec_labels 等展示语义；区分申请、资源及实际 Job，不推断实际分配，不触发订阅/恢复。未知显式。 |
| get_web_history / GetWebHistory | 分页查询已记录任务历史 | {cursor:null|string,limit?:integer} / {jobs,next_cursor} | 稳定身份/排序；默认20、上限50；使用 Kernel 原生分页，不迁移旧历史、不向权威方补查、不虚构结果。 |

get_web_view/get_web_history 只投影 Cluster 所有事实和明确来源的权威数据，不承担 Provider 状态生产。实际展示字段与现有 Web 联调，后续 Web 迁移不能成为新协调器存在的理由。

删除 reconcile、register_provider、handle_gitea_webhook、get_runner_matrix、get_resource_jobs 五个旧公开处理器，不注册兼容别名。配置更新和推送只做必要业务交接；Web 可关闭/卸载，不影响接收事件与算力业务。保留当前 Web 必须使用的展示快照/历史接口语义，新的展示推送沿既有 web.accept_view/accept_history 契约或在明确的 Web 迁移阶段收敛，不建常驻重试协调器。

## 新业务路径

1. 独立 HTTP Webhook 入口使用 Kernel 托管 ports、SDK bindings 和启动就绪握手，Cluster 自己监听内核分配的端点；Gitea 直接访问，验原始请求体 HMAC，处理合法外部事件及业务重复。端口公开地址、Hook 回调迁移、网络可达性在隔离环境验证。无 Web 中转。
2. queued 对应一个独立算力需求，持久化稳定申请身份，按匹配标签及已确定的额度利用优先策略选择 Provider/spec，再调用 get_status / request_resource。Provider 承担容量准入及完整生命周期。供给不足时保留对应等待义务，只因相关供给变化/明确异常恢复推进。不建立全局容量求解器、全局协调 Worker、全局 wake/dirty 或五秒节拍。
3. 取消事件处理对应申请；必要时调用 release_resource，不能假定取消的来源 Job 就是 Runner 实际执行的 Job，更不能由此强杀无关 Job。Gitea 真实 in_progress/completed 事件按实际 Runner/Job 关联记录；原生 Gitea 负责 dispatch。Provider 正常自动回收；Cluster 只消费结果，绝不串联 create/start/stop/release 的内部阶段。
4. 本域启动仅恢复新格式未完成业务义务；针对明确未知的申请/回执按身份向权威方定向恢复。不继承旧历史迁移、账本审计降级、重复令牌校验、全量定时扫表、厂商内部状态投影或全局通知合并。
5. 只用 Kernel SDK 按键/过滤/分页存储自身申请、真实 Job 关联和必要历史事实。查询处理器从当前记录投影，不改变业务状态。

## 实施与验收

- [ ] 删除旧执行核心及五个处理器，按上表注册六个完整 Schema；审查无等价机制回归。
- [ ] 凭据兼容测试：真实旧配置结构的脱敏 fixture；缺字段、存储错误、空白编辑均不覆盖已有凭据；不打印秘密。
- [ ] 独立 HTTP/内核端口测试：Web 不运行仍能接收签名事件；无效签名拒绝；重复 queued 和取消不产生重复申请；真实 Gitea CE 原生分配及交叉分配验证。
- [ ] 供给事件仅推进相关等待申请；资源事件按 ID 定向；明确拒绝/未知回执/重启恢复只处理原业务身份，已确认接收不静默失联。
- [ ] 空闲无全局 tick、无源 Job 队列周期查询、无常驻 Provider 资源补查；用实际 IPC/HTTP 观测验证。查询无副作用，历史分页稳定，错误不伪装为空。
- [ ] 与新 Provider 契约替身及真实实现分别验收；说明 Web 迁移要求、SDK 版本、运行测试证据、剩余风险；不得擅自合并/部署。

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
