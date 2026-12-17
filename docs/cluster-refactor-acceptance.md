# Cluster 改造计划修订与验收

> 本页保留此前版本的验收证据。当前 A02 供给语义与可运行的验收见 [A02 运行契约](cluster-a02-acceptance.md)。历史队列缩容和求解用例只适用于相应的原始提交。

设计真源：[架构设计](架构设计.md)；本轮执行基线 `ccc8d72`，保留原独立基线 `8597233`。
[PR 第三轮完整计划](https://github.com/CurioForges/RunnerMeld/pull/2#issuecomment-7485967376) 给出 P0–P5 和 A01–A12。
旧 [Windows/Linux 原生信号实验](cluster-ce-contract-check.md) 继续有效，但不算经过新 Provider 契约的验收。未跑的新链路一律标为待验。

## P0：基线调用链与契约盘点

### Cluster 七个公开处理器

| 入口（`main.rs`） | 输入 → 输出 | 路径与权威 |
| --- | --- | --- |
| `get_config_schema` | 无 → 设置 schema | `reconciler::build_settings_schema`；静态，无读写 |
| `get_config` | 无 → 脱敏 values | `management::get_config → load_config`；读 `store_cluster` |
| `set_config` | values、可选 operation_id → 更新及脱敏结果 | `management::set_config` → 业务防重/变更护栏 → 写 Cluster config/update 并唤醒 Worker |
| `reconcile` | 无 → 同一轮协调结果或请求超时 | `service::request_reconcile_result` → 唯一 Worker → 跨表读取 Provider 与 Gitea，写 Allocation |
| `register_provider` | provider_id → accepted/registered/reconcile_queued | `service::register_provider`，通知只唤醒；不是供给权威 |
| `notify_provider_changed` | provider_id、category、record_id → acknowledged/reconcile_queued | `service::notify_provider_changed`，再读对应 Provider 权威表；非大状态复制 |
| `handle_gitea_webhook` | event、raw_body、signature、delivery_id → accepted/ignored | `management::handle_gitea_webhook` 调 Cluster 签名配置后唤醒；任务权威仍是 Gitea |

### 四 Provider 基线

共同 10 个入口：get_config_schema、get_config、set_config、set_enabled、create_resource、acquire_access、start_resource、stop_resource、release_resource、reconcile。
`ProviderStore`：`global`/config、`state`/provider_meta、`current`/quota、`spec:<id>`/spec、`res:<id>`/resource、`op:<id>`/op_dedup。资源/规格先落，meta 最后；不是跨行事务。资源记录有资源、规格和厂商 ID，client_ref、provider_instance_ref、lifecycle_mode、state、时间和错误；各厂商再加自己的关联字段。active 状态为 creating/starting/ready/stopping/releasing/uncertain。各域在变更后发 StateChanged，并经现有 peer_link 向 Cluster 发登记/变更通知。没有统一 Runner 退出/身份清理证据。

| 域 | create / acquire | start / stop | release / 失败语义及本轮处置 |
| --- | --- | --- | --- |
| Local | 分配逻辑槽，ready 不代表任何进程；lease 返回 host/SSH 与目录。新规格有从 id 猜 OS/arch 问题。 | 都拒绝 | 直接标 released，无进程退出门槛；本轮让 Local 接管执行、权限和事实，先限实际本机。 |
| Azure Pipelines | Queue pipeline，保存确切 build id 与 scope；access 仅运行描述，不是 Runner 控制。 | 都拒绝 | 校验同一 build，cancel 受理后仍要确认 terminal；未知保持 uncertain。明确未适配。 |
| CircleCI | 触发 pipeline，可接受 startup 注入；access 返回 pipeline 运行/上下文描述。 | 都拒绝 | release 路径最后写 released，不能仅凭旧状态证明原生 Runner 退出；未适配，不触发外部流程。 |
| CNB | Build/workspace 流程；access 可返回 workspace SSH，非原生 Runner 状态。 | start 未实现；stop 调 workspace API，异常亦可能写 stopped。 | release 路径不能充当 Runner 退出见证；未适配，不由 Cluster 接管 SSH。 |

基线 `kernel_boot.json` 未装配 Local；已有真实 Windows probe 单独装配。先行验收仍隔离，不变更生产配置。

### 现有路径 → 目标及删除清单

| 场景/基线证据 | 迁移及事实来源 |
| --- | --- |
| 扩容：Worker → one_shot::start_one_shot_capacity → Local create/acquire、Cluster register/spawn；云由 Cluster 生成 bootstrap。 | 同一 Worker → 持久化 create → Provider 槽位 → 通用需求复核 → Provider start；只传声明式参数。 |
| 正常/异常结束：`one_shot.rs:153–260` 先按已领任务及其状态分支，Local 又靠 daemon witness。 | 不用首单或任务终态判断资源终态；采用 Provider 的独立运行时/资源事实，走唯一回收入口。 |
| 普通缩容：`one_shot.rs:265–322` 复核 Gitea exact idle 后读取 Local 能力、由 Cluster 请求/验证退出。 | 复核保留，移除运行时区分。Cluster 预写退出意图，Provider 精确停止并提供证据。 |
| 创建失败、迟到回执：`allocation.rs:200–270,439–652` 业务 create_authorized + Local 专用恢复/强关联 late slot。 | 保留授权和客户端归属，推广同一业务操作重放与资源绑定；Provider 保存执行意图与未知结果。 |
| 释放回执丢失：`allocation.rs:295–382` Cluster 检查 Local gate，然后 release。 | Provider 按确切归属保护 release；Cluster 等终态或重放同一 release id。 |
| 身份清理：`one_shot.rs:86–151` 与 `reconcile_service.rs:800–1026` 调 Gitea DELETE、读/删本机身份。 | 所属 Provider 继续同一资源的清理义务；确切 ID、名称、URL 冲突不删，未知可恢复，Gitea 自动清理可确认。 |

`provider_local` 分类：`capacity_solver.rs:97–109` 本地优先级属于全局策略，保留；`authority` 处是测试输入。生产的 `allocation.rs:95,126,133,188,296,316,535,576,594,662` 和 `one_shot.rs:33,172,209,232,282,303,481` 属执行/恢复分支，改为通用语义。移除 Cluster 的 Local gate、spawn/registration 标记、`DaemonManager`/日志通道、`--supervise-local`、runner_binary 表单、身份目录操作、bootstrap 构造；先复用 supervisor 的已验证安全机制。配置凭据保留，宿主路径改由 Local 配置。

### Kernel / SDK 不变量

当前 Rust SDK 的 `facilities.rs` 把 storage_query 和 SubscribeObserver 发往 Kernel。SDK `lib.rs` 以 message_id 接收送达/执行回执，允许本地超时后迟到回执；其测试覆盖消息乱序和晚到。该证据不意味着新 message_id 自动关联同一业务 operation_id，也不证明外部状态。保留 config 的业务去重及副作用前后的意图。Observer 是当前流的订阅：`peer_watcher` 的 stream_id/revision/generation 防旧事件和迟到回执，Provider peer_link 在全量快照切换后重建登记基线。未证明 Kernel 替业务重新登记 Web schema 或消除这些跨重启窗口，故不凭名称删除。

## P1–P5 计划及验收

- P1：版本化能力准入，复用 create/start/stop/release；Provider 公开资源行分开记录运行时、清理和计算资源状态，严格匹配 resource_id + client_ref + operation_id。外部副作用在 Provider 预写操作意图后执行。未知保占用。
- P2/P3：Local 先接管与独立验证，再移除 Cluster 执行分支；其他厂商不改。仅保留必要 Web 设置与投影。
- P4：以下所有场景在新架构须重新出证据。P5 记录相对两基线增删、调用图、状态转换、切换条件和未验风险；仍为草稿。

| 编号 | 验收场景 | 必须成立 |
|---|---|---|
| A01 | 架构静态审查/调用图 | Cluster 无进程启动/停止/监督、运行环境安装、OS 信号、身份文件处理、厂商 SDK/API 调用或 Runner 控制执行；所有变更经所属 Provider 统一契约；无 Local 专属执行路径。 |
| A02 | 两个连续任务、真实 Gitea 与原生 Runner | 不同 Allocation、Runner 及资源身份；每个 Runner 至多一单，全部回收，无复用。 |
| A03 | 无需求、需求撤销、槽位拒绝 | 不无故创建；未启动资源可安全取消，迟到创建回执沿原归属回收；无额外固定宽限期。 |
| A04 / T23 | 4 任务/4 Runner，取消一项排队任务 | 三项成功，多余空闲 Runner 通过 Provider 原生优雅退出；四份资源最终释放，无提前归还、泄漏、重复释放。 |
| A05 | 查询空闲后恰好开始执行 | Provider 原生优雅退出等待任务正常完成；普通缩容不主动强杀；记录原生超时边界。 |
| A06 | Gitea 已分配、领取响应延迟/丢失 | 保留既有真实上游复现；接受任务可能未执行，不要求消灭窗口；退出和释放事实成立后计算资源正常关账，不伪造 Gitea 任务状态。 |
| A07 | Runner/资源异常退出，Gitea 仍标记任务执行中 | Provider 提供权威退出/资源终态，Cluster 不因已领取任务而跳过资源恢复，不新增任务级重试。 |
| A08 | 重复命令、创建/停止/释放回执丢失与迟到 | 原 operation_id/归属收敛，无重复资源、误停其他 Runner、重复释放或虚假成功；区分传输与外部实际结果。 |
| A09 | Cluster 重启、Provider 重启、控制或退出证据丢失 | 分别验证业务账本与运行时执行恢复；同一资源身份；未知仍占用，有可靠证据后收敛，不凭 PID 缺失或超时释放。Provider 自身恢复能力不得转回 Cluster。 |
| A10 | 规格未知、身份冲突、能力不支持 | 不猜测 Linux/x64、不误控制、不误删、不虚报释放；未适配厂商显式阻塞且不污染通用逻辑。 |
| A11 | 既有 T08 与授权配置 | 实例级准入、错误令牌拒绝、密钥读取/脱敏/空值不覆盖、配置切换防护回归；不访问生产。 |
| A12 | 事件与容量 | 无需求不周期查询全部作业；真实通知触发唯一 Worker；共享池、外部资源占用、额度与准入变化正确；必要未决操作恢复不等于全量轮询。 |

T06 对应 A02；T16/T23 对应 A03–A06；T14–T20/T29 对应 A07–A10，保留既有故障回归并报告未覆盖项。T08 对应 A11：授权和实例令牌匹配才允许申请新容量，错误或不匹配拒绝；空值不覆盖密钥，URL 变化默认撤回授权。逐项运行结果见下文；未适配的云端单列，不借旧探针标通过。


### P2 增量验证（不计为 P4）

Windows Local Provider 已实现 `runner_contract=1`，仅在匹配本机平台、配置原生 Runner 及独立 supervisor 的规格上声明能力。Cloud 尚未接入。本步保留旧 Cluster 接入作为待删迁移桥；没有改默认启动或生产配置。

- Windows 真实 CE 1.27.3 + 原生 act_runner v0.2.13：`tests/probe_gitea_ce.py --graceful --hold-claim-response --provider-supervisor <exe> --local-provider`。以可重建的 fixture store 调用真实 Local Provider，验证确切注册、原生启动、重建 Provider 对象后同一资源 ID、重复普通停止、退出前阻止释放、可信退出后归还计算资源、等待 Gitea 下线后清理身份，无令牌进入模拟业务表。它不是实际杀掉/重启 Provider 进程或真实 Kernel 传输测试。
- 普通退出后仍有旧在线心跳时，身份清理可以待办；计算资源已释放，不等待任务或心跳。独立的原生竞态探针不是新架构 A05/A06 的完整链路。
- P3 仍须移除 Cluster 中的临时原生执行及云脚本路径，且在收到旧或未知能力声明时拒绝扩容；P4 的真链路、进程重启与回执丢失仍未验收。

## P3–P5：Windows Local 首链结果

| 编号 | 结果 | 证据与限制 |
| --- | --- | --- |
| A01 | 通过 | 静态边界测试；Cluster 不再含 daemon manager、原生信号、注册、身份文件、远端删除或启动脚本。唯一保留的 Local 特例是求解器偏好。Local 注册、启动、停止、释放通过同一 Provider 契约。 |
| A02 | 通过 | Windows 真 Kernel + Local Provider + CE 1.27.3 + act_runner v0.2.13：两单原生执行成功，Runner、Allocation、资源身份各自独立，不复用。 |
| A03 | 通过本机覆盖 | 零需求无分配；真实排队任务在已预留槽位、未授权原生启动时取消；正常和丢失创建回执两种情况均只回收一个原槽位、没有登记 Runner。Provider 单测覆盖容量拒绝。 |
| A04 / T23 | 通过 | 真实四单/四资源，取消一项排队任务，三项成功；多余 Runner 一次普通退出，四份资源关账并最终清理。无强停标记。 |
| A05 | 通过 | 真链路选择空闲后，暂缓 Provider 发信号，以新作业显式写入实验标记证明步骤已开始；再通过真实 Provider 发 Ctrl+Break，原 Runner 正常完成该单后才退出及释放。 |
| A06 | 通过约定边界 | 同一全链 race 夹具扣住已提交的 FetchTask 回复，原生 Runner 未执行该作业；收到真实退出见证后关闭计算资源时，Gitea 仍为 in_progress。身份清理仍可待办，不保证 Gitea 重排。 |
| A07 | 通过 | 在真实 Windows 链路故障注入异常 native exit，观察 Gitea 同一任务仍 in_progress 时，Cluster 已关闭相应计算资源；未新建重试。 |
| A08 | 通过已测故障 | 同一创建操作的回执丢失后从 Provider 读回确切资源；重复普通停止仍同一资源，释放回执丢失后同一归属、同一操作 ID 收敛。未穷尽丢失/延迟组合。 |
| A09 | 通过已测故障 | 实际杀死并由 Kernel 重启隔离 Cluster 和 Local Provider，原生 Runner 正常收尾、账本所有四份完成。对于监督器自身丢失、文件证据毁坏仍保留未知占用；损坏组合未穷尽。 |
| A10 | 部分验证 | 公共契约要求已知 OS/arch/版本；未适配 Provider 显式阻塞；单测拒绝身份或操作 ID 冲突，不凭 PID 或超时释放。云厂商尚未改造。 |
| A11 | 通过本机覆盖 | 真 CE 实例级 token 准入、仓库级 token 拒绝；Rust 配置/脱敏测试保留。 |
| A12 | 部分验证 | 同一 Worker、同一求解器；真实签名 fixture 唤醒，两单正常；T23 检查闲置恢复 tick 不查询作业队列；共享池、外部占用与配额优先级单测。真实 Gitea 系统 webhook 已通过 Web → Kernel → Cluster 触发第二单；三家云厂商额度适配不在本轮范围。 |

- 真实测试：`tests/probe_cluster_ce_windows.py` 默认双任务；`--t23`；`--t23 --restart-domains`（含释放回执丢失）；`--withdraw-before-start` 及 `--lose-create-reply`；`--t23 --abort-runner`；`--t23 --claim-during-stop` 及追加 `--hold-racing-claim`。均使用独立 Local supervisor、测试 Kernel 和一次性 loopback Gitea；不访问生产或消耗云额度。
- 自动回归：Cluster Rust 单测、Provider/契约/peer Python 定向测试、Web Node 测试；全量 Python 收集另受本机缺少私有 `atelier_provider_http` 限制（匿名下载为 401），不能标已通过。旧 v2 两项 E2E fixture 标明历史模式，不以其通过率计算 v3。
- 三家云 Provider 和未覆盖的 Local 故障组合不计入通过。T14–T20/T29 保留已有证据并映射 A07–A10，不能据上述结果给所有故障组合打勾。
- 迁移顺序：先停止旧版本新建工作，核对 Gitea、各 Provider、未决释放与清理全部完结，做备份，保留授权配置后启用新版本账本。拒绝旧 v2 状态继续接手，未对生产执行迁移。


### 第三轮主体归约统计（不含后续复跑补丁）

使用 `git diff --numstat --no-renames`，迁移文件分别计为增删，独立 supervisor 含 Cargo 清单及锁文件；文档变动不计入下表。行数不是通过条件。

| 范围 | 相对 ccc8d72 增 / 删 | 相对 8597233 增 / 删 |
| --- | ---: | ---: |
| Cluster | +347 / −3189 | +1399 / −5559 |
| Local Provider（含环境脚本） | +688 / −17 | +689 / −18 |
| Provider 执行辅助（监督器） | +437 / −0 | +437 / −0 |
| Web | +11 / −10 | +82 / −69 |
| 测试 | +442 / −31 | +1980 / −12 |


## Local 审查复跑入口

本轮只验 Local。Azure Pipelines、CircleCI、CNB 不参与部署或验证，生产未切换。使用同版本 Atelier Kernel 和 SDK 0.0.4、Gitea CE 1.27.3、act_runner 0.2.13；Web 需匹配的 Node SDK tarball。Windows 和 Linux x64 共用同一探针，为兼容旧调用保留文件原名。Linux 以非 root 用户运行，临时工作目录须可写；主机环境按 `运行器基础环境.md` 准备。

构建探针所需的两个本仓库二进制：

```sh
cargo build --locked --manifest-path src/cluster/Cargo.toml
cargo build --locked --manifest-path packages/provider-base/supervisor/Cargo.toml
```

公共参数：`--gitea <Gitea 二进制> --runner <act_runner 二进制> --kernel <Kernel 二进制> --cluster <Cluster 二进制> --supervisor <Local supervisor 二进制> --sdk-python <Python SDK wheel> --work-root <独立已建临时父目录> --real-local-provider-src src`。在 Windows 给二进制路径加 `.exe`。

| 运行项 | 命令（附加上述公共参数） | 通过条件 |
| --- | --- | --- |
| Gitea → Web → Kernel → Cluster → Local | `python tests/probe_cluster_ce_windows.py --sdk-node <Node SDK tarball>` | 真实 Gitea Actions 系统 hook 返回 HTTP 202；第二单没有注入合成唤醒或手动 reconcile；两单分别运行与回收。 |
| 空闲缩容 | `python tests/probe_cluster_ce_windows.py --t23` | 三单成功、一单排队撤销、四份资源关闭；闲置 Runner 使用 Windows Ctrl-Break / Linux SIGTERM，禁止硬杀兜底。 |
| 故障注入复跑 | `--t23 --restart-domains`、`--withdraw-before-start --lose-create-reply`、`--t23 --abort-runner`、`--t23 --claim-during-stop`（可加 `--hold-racing-claim`） | 对照 A03、A05–A09 的资源状态、身份与回执证据；这些故障族已在 Windows 真链运行，不把 Windows 结果外推到 Linux。 |

真实系统 hook 用 `config.is_system_webhook="true"` 创建，订阅 `workflow_job` / `workflow_run`，验证真实 Gitea 投递历史的 HTTP 响应。只在临时 Gitea 中允许回调至 `127.0.0.1/32`，不改运行中的服务配置。Web 依据 KernelBridge 回执的 `result.accepted` 区分 202（已接受）、200（已忽略），签名拒绝仍为 401。

**补验记录：** Windows x64 和 Linux x64（WSL）均以实际系统 webhook 收到 HTTP 202，并完成无合成唤醒的第二单。Linux 也跑通四份 Allocation 的 T23，普通空闲回收通过原生 SIGTERM。此证据不覆盖原生 Linux 发行业务环境或三家云厂商。定向回归：Rust 18、Python 22（历史 v2 探针跳过 1 项）、Web 5。


## 收尾审查：Local 无变化通知与慢准备

只处理 [收尾审查](https://github.com/CurioForges/RunnerMeld/pull/2#issuecomment-7487355695) 的两项。未改变其他 Provider、Cluster 容量调度模型或 Kernel/SDK。

- **已复现通知自激。** 隔离 Windows、真实 CE/Runner/Local，故意保留 Gitea 已派发但尚未执行的身份，先确认计算资源释放并关账。10 秒窗口没有外部手工 reconcile：原版读取作业队列/状态 62 次、读 Runner 63 次、release RPC 31 次、资源通知 32 次；修后分别为 4、5、3、0。每轮完整需求对账读取两类作业状态，下降与约 31→2 轮相符（非 Worker 入口直接计数）。既有 5 秒的恢复仍能重试身份清理。
- **状态/供给有实质变化才通知。** Local 比较资源与 Runner 的业务事实，排除时间戳和重复操作标记；释放只在规格、配额或供给投影确实不同时发布。凭 Provider 持久化终态恢复关账成功，Cluster 明确重新唤醒容量求解；已关账且清理未变的重放不再写入同样账本/通知。
- **已复现 Local 慢准备占住不相关操作。** 隔离 Windows 真链，另一个 Runner 已在线，第二个 Runner 的准备阶段注入 26 秒阻塞（超过 Cluster 20 秒 RPC 等待）。同样的独立 Local 配置读取，修前 27.272 秒、修后 0.026 秒。本机持久化授权、同资源操作互斥、释放证明不变；Provider 的全局锁只包短期配置/状态读取与发布，不跨注册、宿主准备、停止或 Gitea 清理。定向控制测试也验证：隔离的慢启动未返回时，其他资源停止与释放、配置读取均可继续；同一 operation_id 重放没有重复注册/启动。Cluster 仍保持单 Worker；控制面 state_lock 会等待单次 RPC，未把进程控制或并发调度迁回 Cluster。
- 复跑：现有探针加 `--t23 --claim-during-stop --hold-racing-claim --observe-pending fixed`；慢准备加 `--t23 --slow-preparation fixed`；对原提交的同样隔离二进制/源码把模式值改为 `baseline`。这是针对这两项机制的证据，不代表覆盖所有故障组合，也不改变上游 FetchTask 窗口。
