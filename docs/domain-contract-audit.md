# RunnerMeld 第一轮逐域语义审查与调整清单

> 本页保留此前版本的验收证据。当前 A02 供给语义与可运行的验收见 [A02 运行契约](cluster-a02-acceptance.md)。历史队列缩容和求解用例只适用于相应的原始提交。

审查基线：`c4ac65faa8278959856cedcdfc9135716f238f31`（已合并的 Provider 基础包）。设计真源：[架构设计](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/docs/架构设计.md)、[基础包正式规范](https://github.com/CurioForges/RunnerMeld/pull/3#issuecomment-7488291639)、[最终验收](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/docs/provider-base-acceptance.md)。本轮独立静态审查范围限定为 Provider 基础包、Local Provider、Cluster、Web 及其相互契约，覆盖这些对象的域入口、核心状态转换、供给与存储契约、主要跨域交互；不是逐行形式化验证，不把实施方此前实测当作本轮独立测试结果。未调用真实云、未执行生产操作。以下确定缺陷与待实证边界分开；先做最小复现，再实施最小修正，不重新打开已验收的基础包整体架构。

## 1. 各域职责与当前机制

| 审查对象 | 已确认的机制及边界 | 本轮结论 |
| --- | --- | --- |
| Provider 基础库 | 单一十处理器注册、ProviderDomain、存储、peer_link、准入、预留、投影、ManagedRunner、异步受理观察、统一 host_runtime / supervisor / 环境制品 | 主体保留；A01、A02、A03 |
| Local | 薄域装配、宿主路径与资源身份映射、槽位/平台/规格事实、宿主工具调用 | 主体保留；A03、A04 |
| Cluster | 7 个处理器，单一求解入口、唯一事件 Worker、Allocation 账本、Gitea 需求观测、精确归属、待注册撤销 | 不迁回运行时控制；A01、A02、A07 |
| Web | get_info / register_settings_schema、声明式表单、HTTP/SSE、权威存储读取、域请求透传 | 保持无业务状态副本；A06 |
| 跨域 | Kernel/SDK 消息与存储；Cluster→Provider 控制；Provider→Cluster 唤醒；Web 只读/透传 | A01/A02/A06 验证真实衔接 |

**范围硬约束（用户确认）：除 Local 外，所有具体厂商域均完全排除在本轮审查、修改和验收范围之外。不得修改 Azure Pipelines、CircleCI、CNB 的源码、配置、测试或厂商契约，也不要求迁移、防护补丁或厂商专项验证。公共基础包与 Cluster 的通用契约仍属于本轮范围；异构假适配器仅用于验证公共契约，不代表任何具体厂商。A05 已撤出，保留其他编号避免历史引用混淆。**

## 2. 必须调整或明确约束的项目

### A01 [P1] 共享池外部占用的供给事实与 Cluster 校验不兼容

**证据**：
- [公共投影 publication.py L69–81](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/publication.py#L69-L81) 将适配器 `externally_active` 与本域资源行中的 active 相加，发布共享池 active。公共 admission 使用这个总数。
- [Cluster authority/mod.rs L85–103](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/cluster/src/authority/mod.rs#L85-L103) 却要求共享池 active/reserved 与该 Provider 资源行计数完全相等；[reconcile_service.rs L533–543](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/cluster/src/reconcile_service.rs#L533-L543) 的 solver pool external_occupied 又只统计未匹配 Allocation 的本域资源行。
- [异构域测试](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/tests/test_provider_base_domain.py#L36-L56) 有独立外部占用事实，但最终真实 Cluster 的注册探针使用的隔离场景不能代替这一容量维度的跨域验证。

**推导**：若共享池 limit=2、外部占用=1、本域资源行为零，base 发布 active=1，而 Cluster 从资源行得到 active=0，必然拒绝该快照。如果只放宽相等断言、不把外部占用传入 solver，则又会高估供给。既有 Local 通常没有这种事实，因此不能以 Local 回归排除问题。本项是现有基础包与 Cluster 的通用契约不一致，不是针对具体云厂商域的审查或修改要求。

**最小方向**：定义唯一、可核验且不重复计数的外部占用表达。优先保持现有本域资源行与聚合的严格核验，明确区分未被 Cluster 管理的 Provider 资源与未形成 Provider 资源行的外部厂商占用。允许最小公共数据字段修订或由真实、稳定、可追溯的权威资源记录表达，依据实测选择；禁止无身份或无证据的伪资源、按厂商 ID 分支、猜测差额为外部占用。若引入单独外部池事实，必须从 Provider 发布、Cluster 校验到 solver 统一计入，兼容旧已验证的零外部占用记录，不牺牲现有完整性保护。规格级外部占用也要明确计数边界，不能在池和规格重复扣减同一维度。

验收：使用完整异构域 + 真实 Cluster/Kernel 或实际 solver/权威读取入口组合，测试 limit=2、external=1 时仅允许再分配 1；外部占用耗尽禁止新增；本域外部资源、受管资源、预留、释放、外部变化混合不漏不重。畸形/未知/不一致事实拒绝决策；真实的已有资源释放不因此丢失。Local 零外部占用回归通过。

### A02 [P1] 多共享池成员关系：基础库允许而 Cluster 明确拒绝

[publication.py L69–81](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/publication.py#L69-L81) 对所有输入池分别发布，规格只记第一个 pool_id；[admission.py](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/admission.py) 对每个适用池校验。另一方面 [reconcile_service.rs L73–93](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/cluster/src/reconcile_service.rs#L73-L93) 明确拒绝一个规格同时属于两个池，solver 接收单一 pool_id。此是两个模块对同一有效输入的不同定义。

本轮不扩展求解器到任意交叠约束。以现有公开单池契约为准，在 base 适配器事实边界统一验证 pool ID、成员、规格映射的唯一性，错误供给不发布为可分配；不要默默取第一个池。若将来实际厂商有必须同时满足多个交叠池的需求，单独给出真实证据与契约修订计划。验收：合法单池/无池，重复池 ID、重叠成员、未知规格、非法计数与错误配置；保留现有 Cluster 拒绝错误快照测试。与 A01 共用校验，不建立第二套池模型。

### A03 [P1/P2] 公共存储严格读取并未完全实现所声明的身份/完整性保护

[store.py L79–93、L114–123](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/store.py#L79-L123) 的 load_specs / load_resources 用内部 spec_id / resource_id 作字典键，未拒绝重复身份，后者覆盖前者；同文件 [L26–62](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/store.py#L26-L62) 已有严格响应读取框架，[L73–77、L99–112](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/store.py#L73-L112) 的单条权威读取却直接取第一条，且未要求完整。Cluster 自身的权威读取已显式拒绝重复身份。

修复：在公共存储边界确保每条规范身份唯一、单记录读取不接受重复或明确截断，并核对实际 SDK 返回结构及记录 ID 可用性后检查身份对应，不能假定 SDK 会生成不存在的字段。已出现的损坏数据保持可诊断，不自动删、合并或选一个。规格与资源集合查询当前未显式给 limit（与 Cluster 的 u32::MAX 不同），需要用实际 Kernel/SDK 证实默认分页及长账本边界；这是**待实证项**，不能仅凭未传 limit 断言现有生产已经截断。若有限制，统一明确的完整查询/分页或定向查询，绝不吞掉 has_more/truncated/total 不一致。不得另建缓存或数据库。明确区分初次未初始化与真实空规格（见 A04）。

验收：构造不同存储记录共享同一业务 ID、单查询多记录、损坏/截断/读失败，不允许准入或覆盖；真正空集合正常；用真实 SDK 查询大于默认页大小的记录集，确认无误拒绝或静默丢数据。保留操作幂等、部分发布修复与历史授权数据。

### A04 [P1/P2] Local 规格设置允许删除至空，公共读回又重新生成默认规格

[Local validate_config_update L195–218](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/provider_local/state.py#L195-L218) 接受空列表、重复 spec_id，并将任意 enabled 值 bool() 转换（字符串 "false" 变 True）；[apply_spec_updates L272–319](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/provider_local/state.py#L272-L319) 会删除所有不在输入列表中的规格，重复 ID 被连续覆盖。与此同时 [ProviderStore.load_specs L79–86](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/runnermeld_provider_base/store.py#L79-L86) 在没有规格记录时返回 default_specs()；下一次 get_config 或重启/对账即可看到默认规格，甚至再次发布默认容量。未有活跃资源时删除最后一个规格即可触发逻辑矛盾。

先锁定产品契约：若允许空规格，则空集合必须可持久、重启不复活默认规格；若必须保留至少一个，写入前拒绝空列表。不要静默恢复用户已删除的规格。选择最简单且与既有 UI 一致的规则，初次启动仍正常生成默认规格。严格拒绝重复 spec_id、非布尔 enabled、非法容量（包括浮点非有限值），不能部分写入后报错。复用当前持久化及活跃/清理义务防护，不另建配置模型。核实 Local 的额度显示是否应该反映共享池上限（build_local_quota 当前用规格容量和，实际准入另受 max_concurrent_slots 限制）；若二者是不同维度，仅明确标签与文档，不能随意改变计费语义。

验收：最后规格删除或明确拒绝，readback/reconcile/重启一致；重复 ID/字符串布尔/非法容量拒绝且零副作用；保留已有资源保护；禁用全部规格不会制造可用容量。

### A06 [P1] Web 权威视图会将读取截断/失败误表现为正常状态，历史记录可能遮蔽活跃资源

[web/kernel_bridge.mjs L12–25](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/web/kernel_bridge.mjs#L12-L25) 忽略 malformed 行，[L144–159](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/web/kernel_bridge.mjs#L144-L159) 固定 limit=500 且异常返回 []/{}，不处理截断/分页；[L176–224](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/web/kernel_bridge.mjs#L176-L224) 无过滤读取所有历史 resource 和 allocation，之后才投影活跃 Runner。[L197–209、L268–280](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/web/kernel_bridge.mjs#L197-L280) 缺 meta 时默认 ready。故当查询结果截断或故障，UI 可以显示零运行器/空资源/ready，即使系统仍有活动义务。500 条历史后究竟哪部分被截断取决于实际 Kernel 排序，但没有明确完整性保证是确定事实。界面只显示最近 50 资源和 40 日志本身是合理显示策略，不是缺陷；不能在业务状态投影前把完整活动集截断。

修复：Web 仍是无副本读模型；用实际 Kernel 过滤/分页契约读取完整活跃 Allocation、关联资源以及待清理义务所需事实；历史列表单独限量，避免把全量历史送进浏览器。按数据源显示 unknown/incomplete/error 与真实 empty 的区别，缺 meta 不默认 ready；运行态离线与读取失败也不同。以用户可见的 UI 状态为验收，不改变 Cluster/Provider 控制或让 Web 接管容量计算。优先定向查询及稳定身份关联；核验现有 projectRunners 的归属匹配是否应与公开 create operation ID 一致，不展示冲突记录为运行事实。

验收：实际或 SDK 等价夹具含 501+ 历史记录和不同位置的活跃记录、跨本轮范围内的域、部分读取失败、分页截断、真实空表；活跃运行器不消失、不把未读取当关闭/ready。保留 SSE 更新、设置透传和现有 2 Handler，不添加业务缓存。测试既检查 API 返回也检查前端显示的 unknown/incomplete。

### A07 [P2] Cluster 存在失去实际业务语义的遗留设置

[reconciler.rs](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/cluster/src/reconciler.rs) 的 default_acquire_timeout_seconds 仍出现在配置结构、默认值、redacted 回读、设置 schema 和校验中。本轮检索全部 11 个 Cluster Rust 源文件，该字段没有运行时消费者（仅配置及测试）。现行 Cluster 不调用 acquire_access，而 RPC timeout 是独立机制，不能将这个设置当成生效的启动超时。allow_instance_token_lookup 则仍在 [reconcile_service.rs L636](https://github.com/CurioForges/RunnerMeld/blob/c4ac65faa8278959856cedcdfc9135716f238f31/src/cluster/src/reconcile_service.rs#L636) 使用，不得误删。建议移除无效的用户可编辑项及无用途的行为分支/测试，保持已有持久配置可读，不擅自清空旧配置，不把旧字段接入新的行为来合理化遗留项。审查相关文案，避免暗示 Cluster 注册/管理原生进程。验收：旧配置正常读回并通过新 schema，设置不再误导用户，原七处理器/签名 webhook/原生生命周期回归不变。

## 3. 实施顺序与审查关闭标准

1. A01/A02：先复现公共供给事实与 Cluster 的真实契约不一致，再做最小闭合；禁止放宽权威校验而漏计外部占用。若外部占用须扩展公开契约，先提交证据、字段及兼容规则供审查。
2. A03/A04：公共读取/Local 设置边界一起处理，固定真实 SDK 查询语义和持久化语义；不做全库迁移。
3. A06：Web 只读视图完整性和错误状态，不建立新业务副本；回归 UI 与 SSE。
4. A07：清除确认不可达的设置及误导文案，保留旧配置可读取。

逐项回复复现、最小修复、测试命令和结果，记录无法复现/不适用的项目，不因静态推断扩大改造。优先已有测试与真实隔离链路，补充本轮问题专项回归。最终回归 Local 的既有双任务、T23、重启、迟到回执及真实签名 Webhook；Cluster 7 / Provider 10 / Web 2 Handler 不变。不得改变 Kernel/SDK，不新增域/第二求解器/状态副本/数据库，不新增厂商业务模式；不部署、不操作生产、不消耗真实云额度。文档与架构真源只记录最终经证实的最小契约调整。

**审查范围说明**：本清单仅为本轮范围内的核心调用链静态审查发现，并非全仓逐行审计；原生 supervisor OS 级竞态、Kernel/SDK 内部、真实云端 API 权威性、所有 UI 渲染及所有边缘故障组合不在已验证范围。后续按域补充实证，避免把推测当确定缺陷。

## 4. 实施与核验

| 项目 | 最小调整与验收 |
| --- | --- |
| A01 | 公共池新增显式 `externally_active`。总 `active` 仍是本域活跃行加外部占用，预留仍独立核验；旧快照缺字段仅视为零，并继续拒绝不一致，不能用差额推测。Cluster 将外部占用只加入所属池；可精确归属的本域外部资源按原规则约束它的规格及池，池内不重复扣。实际 Rust 权威读取与 solver 组合测了池容量 2、外占 1 仅匹配 1 个任务、外占满池不新增、外占与本域未匹配记录各占一次、旧零值及不一致拒绝。 |
| A02 | Pool ID 唯一，每规格至多属于一个池，拒绝未知/重复成员和非法计数（含布尔、负数、空值）。异常事实不发布可分配供给，保留已有资源行用于观察和释放。Cluster 继续做独立权威核验。 |
| A03 | 公共单条查询拒绝重复、截断和不一致身份，集合拒绝重复业务身份及错位 `record_id`。实际 Kernel + Python SDK 0.0.4 的 520 行实验显示：默认仅返回 500、仅有已返回的 `count`，没有后续页提示；显式完整查询返回全部 520，定向状态过滤返回第 520 条活跃记录，注入的错误身份被拒绝。无完整页能力时不伪造分页；完整查询失败即拒绝权威读。 |
| A04 | Local 当用户删除最后一条时在写入前拒绝，并提示可改为禁用；首次启动仍初始化默认项。拒绝重复 ID、非布尔启用项、非有限或非整数容量；测试零写入、重启不复活已禁用规格、资源占用时不移除原规格。额度显示的规格容量合计与共享池限制是两个维度，未修改计费或槽位限制。 |
| A06 | Web 用等值过滤完整读取活跃 Allocation、资源及清理义务，并按原资源 ID 定向补查；历史另限量，不参加活跃计数或归属。Runner 必须同时匹配资源 ID、规格、域、客户引用和 create 操作 ID。核实 Kernel 只能按创建顺序升序返回且无 offset，现有历史表明确为限量样本，不宣称是全局最后 50 条。501 条历史的 SDK 等价夹具确认活跃记录仍可见；测试了读取失败、截断、缺 meta、真正空集合，以及实际前端渲染“读取不完整”与未知计数。 |
| A07 | 移除 Cluster 无消费者的 `default_acquire_timeout_seconds` 字段、设置项及校验；旧记录仍可反序列化，凭据和注册核验逻辑不变。 |

复现入口：`cargo test --locked --offline --manifest-path src/cluster/Cargo.toml`；`python -m pytest -q`；`node --test src/web/test/web.test.mjs`；`tests/probe_provider_storage.py`（使用隔离 Kernel、本地 SDK wheel 及临时账本）。

最终回归：Python 60 通过（371 子测试，1 个旧参考跳过），Cluster Rust 20 通过，Web Node 6 通过。Windows x64 隔离实链回归：真实签名系统 Webhook 的第二单获 HTTP 202，两个原生一次性 Runner 各自完成并收尾；T23 双域重启与丢释放回执后四笔 Allocation 关闭；首单授权前撤销与丢 create 回执通过；异步注册的正常恢复、无 Runner ID 撤销、真正未知并迟到清理三条路径均通过。没有以模拟供给或环境测试替代真实云验收。

未增加域、求解器、处理器、业务缓存；未修改 Kernel/SDK 或其他具体厂商域的源码、配置、测试。未合并、部署或使用真实云额度。
