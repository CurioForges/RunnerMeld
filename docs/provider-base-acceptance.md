# Provider 基础包验收（PR #3）

> 本页保留此前版本的验收证据。当前 A02 供给语义与可运行的验收见 [A02 运行契约](cluster-a02-acceptance.md)。历史队列缩容和求解用例只适用于相应的原始提交。

- 行为基线：`90031fe17b780d4cd72ec11faf68920d290bfb62`。
- 本轮结论：**Local 参考实现及隔离异步注册契约可验收；真实云未验收**。保持草稿，不合并、不部署。
- 实测使用隔离 Gitea CE 1.27.3、act_runner 0.2.13、Atelier SDK 0.0.4，未调用真实云或生产实例。

| 门槛 | 证据与结论 |
| --- | --- |
| B01/B02 单一核心与处理器兼容 | Local 与异构完整域使用同一 `ProviderDomain`、十个真实注册回调、同一准入、投影及生命周期。Local 只提供配置、宿主/资源映射与事实；Cluster 七个处理器协议未改；本次只扩展现有缩容的待注册分支。 |
| B03 准入 | `healthy` 才能新增；`soft_limit` 即使传入 `allocatable=true` 也拒绝，`hard_limit`、`blocked` 与未知同样拒绝。完整域假件验证拒绝不落资源行、不调外部；同规格容量、共享池预留和外部占用均计数；既有任务可在软限下优雅停机。 |
| B04/B05 幂等与证据 | 预留写入后供给发布中断，按原身份修复；异步注册/启动/停止/释放丢回执测试通过；退出未知、计算未释放、身份冲突不提前关账或盲删。Windows 另通过创建回执丢失后的启动前撤销，无 Runner 注册。 |
| B06 事件与并发 | Windows 挂起 Gitea 清理 10 秒内分别观察到 2 次队列读、4 次 Runner 读、3 次 release RPC、0 次资源通知；26 秒准备期间不相关配置调用 0.028 秒。已有同资源互斥、迟到关账唤醒保持。 |
| B07/B10 环境与构建 | wheel 在隔离 venv 离线安装，`pip check` 和无 Local 安装导入通过。Windows/Linux x64 分别构建格式 2 原生 ZIP，固定摘要安装，独立 CLI 可读 supervisor 证据，v2 环境工具烟测均通过。Local 使用同一份原生配置、注册、证据、环境继承和启动实现；删除旧 `bootstrap`。其他平台未验。 |
| B08 Local 实链 | 宿主入口归约后，Windows x64 与 Linux x64 (WSL) 均以真实 Gitea 和 native act_runner 跑通双任务；第二单经真实签名 Webhook 获 Web HTTP 202，两个独立 Allocation 均关闭。T23 覆盖 Cluster/Local 双进程重启及释放回执丢失；早期阶段验证的 A05/A06/A07、慢准备和首单前撤销仍保留在历史证据中。 |
| B09/B11 异构边界 | 完整假厂商通过十个注册回调验证设置、启停、额度/规格变化和不可用、外部占用、逻辑预留与执行事实分离、访问限制、延迟注册及启停/释放丢回执、域重启、慢 I/O 不占域锁、陈旧配置结果丢弃、重复 reconcile 不通知。只实现适配事实与执行，不改 Cluster，不复制公共编排；仍不等于真实云控制已验。 |
| B12 归约 | 删除 Local 旧原生执行实现和 v2 的独立启动路径，不新增域、存储或调度器。分组增删统计见下。 |

完整 Python 测试：56 通过、1 项旧版 v2 参考用例按既有规则跳过、359 个子测试通过。先前缺失的私有 HTTP wheel 已按现有 CI 固定散列核验；本次没有以缺依赖替代测试。上一阶段 Cluster Rust 18 通过；本次结果见修复后验收。制品未公开发布。

真实云下一步（未执行）：优先 Azure，仅在单独授权后使用隔离流水线。先核实运行中的受管 stop 请求能按原 operation ID 传给 supervisor，再证明明确的原生退出和真实计算释放；现有 Azure build cancel 只能证明平台取消请求/终态，不能代替这两种证据。无需同时迁移另外两家或引入新服务。

当前宿主 ZIP SHA-256（制品摘要从可信渠道独立取得；包内摘要校验不能替代此步骤）：

| 平台 | SHA-256 |
| --- | --- |
| Windows x64 | `097f0161e143098d0d359b79bc654148b14430a048b4f481b2c55d6ed60430e5` |
| Linux x64 | `2fc01d8d6ba2569e2da2d25b6d019ab5af2b26324efea322739c619e4baced0a` |


代码提交 `8783324`，按 `git diff --numstat --find-renames` 统计；宿主 supervisor Rust 源码只移动，不计代码改动：

| 范围 | 相对合并基线 `90031fe` | 相对审查基线 `da114be` |
| --- | ---: | ---: |
| 公共包（含宿主 Python） | +1465 / -50 | +325 / -79 |
| Local 适配 | +219 / -1029 | +23 / -110 |
| 三家未迁移云域 | +6 / -6 | 0 |
| 构建 / 原生工具 | +133 / -0 | +4 / -2 |
| 测试 | +837 / -18 | +288 / -15 |
| Cluster | 0 | 0 |


## 修复前复现：异步注册与 Cluster 调用序列（基线 f548b73）

以 Windows x64 隔离实例运行真实 Cluster、Atelier Kernel 和 Gitea CE。装配真实的十个 ProviderDomain 处理器，外部注册、释放和身份查询由同一假适配器给定事实。真实提交产生 Gitea 队列需求并在隔离站点取消；探针不调用 start/stop/release 处理器、不手工补发 start。两个独立探针场景均只给一个规格槽位，便于核对原 Allocation 和 operation ID。

| 场景 | 实测 |
| --- | --- |
| 注册提交后结果真正未知（当前实现） | 任务仍排队时，真实 Cluster 看到 `registration_unknown`，就发 stop 和 release；未确认外部释放时，Allocation 保持 `releasing`、资源仍占用。重启隔离 Provider 进程后继续原释放操作；外部释放确认后 Allocation 关闭，身份待清理；迟到身份可见后只清理一次，不重新注册或启动。 |
| 正常受理，身份尚不可见（探针固定现有 `registering` 状态，不是生产修复） | Cluster 保持 `executing` 并把资源当作启动中，没有再次发 start。真实取消排队任务后连续三次真实 reconcile，已确认无匹配任务且目标容量为 0；仍未发 stop/release，原 Allocation 仍是 `executing`。探针不伪造启动或退出。 |
| Local 对照 | 真实 Local 的 create 回执丢失、首单在 start 授权前取消：未注册 Runner，原槽位已归还。 |

最小契约缺口：已获 start 授权但仍处于 **已明确受理、尚未获启动权威事实** 的 `registering` 资源，当前不满足 Cluster 普通缩容条件（既不是 `before_start`，也没有可验证的在线 Runner）。只让 Provider 在该状态继续恢复，无法知道调度方何时撤销需求；只将它映射到 `registration_unknown` 又会在需求仍持续时取消。不能把这两类事实互换。

该基线的最小建议（见下方修复结果）：复用 `registering` 与现有 stop/release 契约。Provider 只在有可重读、可信的受理凭据时持续发布 `registering`，按原操作 ID 查询并在验证准确身份后推进；真正未知保留原安全分支，不重发注册。Cluster 仅扩展现有普通缩容，允许权威需求明确减少且已验证归属的等待注册 Allocation 被选中，经原 stop/release 序列通知 Provider，不要求尚不存在的在线 Runner ID。Provider 收到并持久化撤销后，任何迟到回执只用于核实与清理，不再触发启动。无需新增 Handler、Kernel/SDK 修改、固定等待或第二协调器。此基线仅用于复现，不能作为修复验收。

复现：用相同隔离参数运行 `tests/probe_cluster_ce_windows.py --registration-contract unknown` 和 `--registration-contract accepted`；Local 对照使用 `--withdraw-before-start --lose-create-reply`。


## 修复后验收：异步注册与普通撤销（B04/B05、B09/B11）

- Provider 保留原十处理器和同资源互斥。只在适配器按原资源、目标和 start operation ID 重读到可信受理证据时保留 `registering`；既有 observer 读取后续身份事实，验证通过后先落启动授权再执行。初始未经证实的注册仍为 `registration_unknown`。不持久化调用方 token、不重发注册。
- Cluster 只扩展现有普通缩容：同一权威容量计算确认资源多余，检查 Provider 暂存的受理状态和确切归属，复用原优雅 stop/release，无需尚不存在的 Runner ID。不把正在执行的任务当作等待注册。竞态以 Provider 持久化的 stop 为界；之后的迟到身份只用于清理。

| Windows x64 隔离实链 | 结果 |
| --- | --- |
| `--registration-contract resume` | 远端接受但原回执丢失，能力需求仍在；Provider 重启并重新观测原操作后才交付身份。真实 Gitea 作业由原生 act_runner 完成，Allocation 和身份义务收敛；Cluster 只发一次 start，适配器仅提交一次注册、一次启动。 |
| `--registration-contract accepted` | 正常等待注册时取消真实 Gitea 需求，Cluster 无 Runner ID 仍发 stop/release。释放未确认继续占用；收到迟到身份仅清理一次，不启动。 |
| `--registration-contract unknown` | 没有受理证据时仍安全撤销；Provider 重启后同一资源、同一释放操作收敛，迟到身份不触发启动。 |
| `--withdraw-before-start --lose-create-reply` | Local 首单撤销，不注册 Runner，原槽位归还。 |
| `--sdk-node` | 两个 Local 作业各用独立 Runner；第二单由真实签名系统 Webhook 唤醒（HTTP 202），两笔 Allocation 都关闭。 |
| `--t23 --restart-domains` | 原生 Local / Cluster 双域重启与释放丢回执回归通过，四笔 Allocation 都关闭，空闲 Runner 经 Ctrl-Break 优雅退出。 |

Python 57 通过、359 子测试通过、1 个旧版参考跳过；Cluster Rust 19 通过（新增精确身份拒绝用例）；基础 wheel 离线构建安装、`pip check` 通过。异构供给是隔离适配器模拟，不代表真实 Azure、CircleCI、CNB 已验证。没有新增公开状态或 Handler，没有修改 Kernel/SDK。
