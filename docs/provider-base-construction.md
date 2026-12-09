# 统一 Provider 基础库：基线盘点与迁移记录

当前验收见 [Provider 基础包验收](provider-base-acceptance.md)。

规范：[PR #3 正式构建方案](https://github.com/CurioForges/RunnerMeld/pull/3#issuecomment-7488291639)。
行为基线：`90031fe17b780d4cd72ec11faf68920d290bfb62`；环境打包原型 `b056055` 是当前开发分支的前置提交，不是行为基线。

## 基线输入、权威事实和迁移边界

| 处理器 | Local 基线与失败语义 | 公共层 / 适配器 |
| --- | --- | --- |
| `get_config_schema` | 读取字段定义，不读真实配置值 | 公共入口，字段和约束由厂商提供 |
| `get_config` | 从本域配置和规格投影，读取异常为 `storage_error` | 公共存储、脱敏；厂商特有字段投影 |
| `set_config` | 合并 `values`，校验配置；活跃义务阻止更换 Runner 路径或重指向规格 | 统一存储与变更保护，厂商定义不可热切换的身份字段 |
| `set_enabled` | 布尔开关，未知规格为 `not_found`；重算新容量，不等同释放已有资源 | 公共计算，适配器提供规格及供应事实 |
| `create_resource` | `operation_id/client_ref/spec_id`；持久资源归属与预留，不注册 Runner；冲突、禁用、不支持或容量不足均不分配 | 公共准入和预写意图；适配器将预留绑定实际资源 |
| `acquire_access` | `resource_id`；受管 Runner 不暴露接入；不存在/状态不合规分别拒绝 | 公共状态和受管限制，接入形式由适配器提供 |
| `start_resource` | 核对原资源归属和生命周期契约；核对注册目标及宿主证据 | 公共授权和恢复；适配器部署并驱动宿主 |
| `stop_resource` | 验证同一资源和请求身份；停止受理不是退出证据 | 公共操作意图；适配器负责原生停止通道和返回事实 |
| `release_resource` | 要求 `operation_id/resource_id`；受管资源需要匹配契约和归属，退出证据与身份清理独立 | 公共退出门槛与关账；适配器核实实际释放、完成其资源侧清理 |
| `reconcile` | 读取权威记录和事实，刷新规格与额度；不能把未知判成终态 | 公共重读和恢复；适配器返回外部事实 |

`create/start/stop/release` 的受管请求按 SDK 信封的 `source_domain` 限制为 Cluster，不接受载荷自报身份。`runner_contract=1`、资源行与运行器/清理事实均保留。Local 的计算供给源于槽位及本域资源行；Azure、CircleCI、CNB 的供应观测、资源/构建 ID 和取消终态分别来自各自 API。现有云端控制不能证明原生 Runner 优雅退出，不视作 v1 受管实现。

适配器接口草案只定义语义：供应观测、稳定资源预留/认领、宿主执行及观察、原生停止、资源释放及清理。先从 Local 操作链抽取这些事实进出点，再用异步适配测试验证；不凭空定下完整接口，不让适配器接管十个处理器或公共状态机。

## 第一批实现与打包

- 唯一源码在 `src/runnermeld_provider_base`。四家共用的存储和同伴连接实现原样迁入，没有启用新服务，也没有更改记录格式。三家云厂商仅改公共模块的 import，不改变它们的注册、业务或云调用行为。
- Local 直接导入公共处理器装配；保留全部既有本地操作实现和受管授权。环境的 `runnermeld-base-v2` 执行定义也原样迁入；Local 用已安装或源代码包里的同一脚本执行准备。它仍能独立在宿主运行，不要求 SDK。
- 原生 supervisor、公共生命周期、供给/准入与恢复归约尚未迁完。这一步不是完整发行，也不是云验收。Cluster、Kernel、SDK 和启动域清单不变。
- 源码启动 `PYTHONPATH=src` 仍有效；`packages/provider-base` 提供独立 wheel 构建入口，通过临时目录打包唯一源码。主项目 wheel 过渡期包含同一个模块（不需要单独同装两个发行包）；分拆消费时再改为依赖独立发行包并取消主 wheel 内的模块。现有 Gitea CI 只针对私有 HTTP 依赖和客户端故障，不替代基础库的干净安装验证。

```sh
# 构建机预装 setuptools >=77 和 wheel；构建不下载依赖
python packages/provider-base/build.py dist
# 用现有 SDK 0.0.4 wheel 和基础库 wheel，在干净 Python 3.11+ 环境安装验证
python -m pip install --no-index /path/to/atelier_sdk-0.0.4-py3-none-any.whl dist/runnermeld_provider_base-0.1.0.dev0-py3-none-any.whl
python -m pip check
python -m runnermeld_provider_base.runner_environment --help
```

## 当前验证范围

- Windows x64，基线 24 个测试和 316 个子测试通过；第一批迁移后 28 个测试和 328 个子测试通过（Local、契约、环境、同伴连接及公共注册）。
- 独立 wheel 已在隔离 venv 离线安装；SDK 固定为 0.0.4。公共存储、同伴连接和十个处理器注册入口可导入，宿主环境 CLI 可运行，`pip check` 无冲突。
- Windows x64：使用真实 Gitea CE 1.27.3 / act_runner 0.2.13，两个任务使用不同的一次性 Runner，两个 Allocation 均收尾；第二单由真实系统 webhook 经 Web (HTTP 202) 触发，没有模拟唤醒。
- Linux x64 (WSL)：T23 通过，四个原生 Allocation 全部关闭，被撤销的空闲 Runner 通过 SIGTERM 退出。
- 本轮环境缺少 CI 专用的 `atelier_provider_http` wheel，跨厂商 SSOT 测试未收集，不能计为通过。以上是首批迁移的定向实链回归，不代替完整 A01–A12；异步适配及真实云仍未验证。

## 第二批：生命周期、准入与异步适配

- `runnermeld_provider_base.lifecycle.ManagedRunner` 是迁移后的唯一受管 Runner 编排：匹配资源/操作身份，先落库再注册、启动、停止或释放，按事实恢复；Local 不再保存副本。规范缓存、凭据和 Kernel 存储边界不变。
- `RuntimeAdapter` / `RuntimeResource` 是可重建的异步调用边界。逻辑资源始终持有原有 ID；算力释放、Runner 退出和 Gitea 身份清理各自确认。异步释放未确认时保留占用，重放使用同一持久 operation ID；Local 的槽位本身由权威记录归还，因此无外部释放调用。
- `provider_local.adapter` 把 native supervisor 信号与证据映射成公共事实，管理本地工作目录和进程等待。编排本身没有 PID、子进程、文件路径、厂商名或操作系统分支。通用 Runner 参数验证、Gitea 精确身份核验归入公共包。
- `admission.require_capacity` 对已投影的供给事实执行禁用、未知/阻断、规格容量和所有适用共享池的准入门槛。配额事实采集、规格投影、资源预留和实际厂商装配仍待进一步提取；本批未切换三个云厂商。
- 无主机文件的异步适配测试覆盖：注册延迟、启动回执丢失后不再次启动、停止请求丢回执后用同 ID 恢复、已退出但资源未释放时继续占用、释放回执丢失后可安全重放、身份清理晚于资源关账。定向 Python 32 个测试、336 个子测试通过；独立 wheel 构建并核对了新增公共模块，未打入 Local 适配器。
- 第二批实链：Windows x64 与 Linux x64 (WSL) 均通过普通 T23 和带 Cluster/Local 双进程重启、释放回执丢失注入的 T23；每次四个 Allocation 全部关闭。重启用的故障注入包装器捕获真实 SDK 注册回调，保留信封鉴权。
- 新版独立 wheel 已在干净环境离线安装，pip check 及生命周期、准入模块导入通过，无需安装 Local 适配器。

## 第三批：资源预留、供给投影与独立宿主制品

- `reservation.reserve_resource` 统一处理预留身份、幂等回放、准入、资源记录和供给发布。厂商提供稳定标识，不在 `create_resource` 阶段启动 Runner 或调用外部资源。资源行已落库但投影中断时，重放修复投影并沿用原资源；无变化的重放不发布。
- `publication.project_supply` 从权威资源行计算占用、预留、规格状态和共享池。适配器提供额度/阶段、池边界和运行能力等事实；没有阶段事实的规格阻断，不猜测云额度。Local 已接入；其他厂商的额度采集和控制未修改。
- supervisor 源代码原样迁到 `packages/provider-base/supervisor`，二进制名和原生信号/见证契约未改。Python wheel 保持纯 Python；宿主 ZIP 单独构建，包含同源环境准备脚本、独立校验入口、原生 supervisor、许可证和平台/哈希清单，不依赖 Kernel 或 Atelier SDK。act_runner、注册凭证和 CI 业务依赖不装入这个 ZIP；既有 v2 工具离线包仍单独分发。
- 从可信渠道取得 ZIP 和预期 SHA-256，先校验归档，再解压到受控目录。ZIP 的内部清单用于检查解压后的文件完整性，不替代可信渠道的归档校验。Unix 解包须保留 supervisor 的可执行位（例如 `unzip`）。以下命令应在要构建的原生 Windows/Linux 目标上执行：

```sh
python packages/provider-base/build_host.py dist --offline
# 解压并校验后，从独立目录运行（替换操作系统参数）
python -I /path/to/extracted/host_bundle.py
python -I /path/to/extracted/runner_environment.py prepare linux x64 /path/to/isolated-work
```

Local 继续通过现有 `runner_supervisor` 配置引用解压后的 helper；运行环境的受控执行入口不变。不把未验的 ARM64 或 macOS 当作已交付目标。

验证：35 个定向测试、333 个子测试通过。独立 wheel 在干净 venv 离线安装，pip check 和预留/供给模块导入通过。Windows x64（MSVC）与 Linux x64（WSL/glibc）宿主 ZIP 均在独立目录解压并校验、运行环境准备和 supervisor 检查通过；用 ZIP 中的原生 supervisor 实跑 T23，注入 Cluster/Local 重启与释放回执丢失后，两平台各四个 Allocation 全部收尾。Windows 另通过创建回执丢失后的启动前撤销：未注册 Runner，原槽位归还。

| 实测宿主 ZIP | SHA-256 |
| --- | --- |
| Windows x64 | 06e5528f3b0d2e93adc0ec235f96aa76f8596d3002312baa710ec5eb377ab8ce |
| Linux x64 | 463c75fbd22a5cf4f31b6d6493edcccf3c5ec9aa6ba2571558f31ba73e58fbf0 |


## PR #3 收尾：统一投影与宿主入口

- 新分配仅接受 `healthy`。`soft_limit`、`hard_limit`、`blocked` 或不完整事实均拒绝；软限本身不发停止指令，也不改变已持有资源的退出和释放。
- `SupplyFacts` 是同一投影的输入。同步适配器提供本机关联事实，异步适配器通过 `fetch_supply(config, specs)` 在启动与显式 reconcile 时采集真实供应快照（额度可信度、规格容量/阶段与共享池外部占用）。外部 I/O 不占配置/准入锁；配置/规格变更使旧请求结果失效；适配器用 `AdapterUnavailable` 表示缺少权威结果，共同投影阻断新增但保留已有资源账。无语义变化不重新发布、不唤醒 Cluster。
- 供应与执行仍是同一套处理器。可在 create 持久化 `creating` 逻辑预留并计入占用（Local 的权威本机槽位仍是 `ready`）；有确切运行证据才把逻辑预留标为 `ready`。stop/release 都不经新资源准入。
- `host_runtime.py` 统一生成原生配置，注册实例级 ephemeral Runner、验证精确身份、复用 v2 工具准备/环境继承并通过原生 supervisor 启停。Local 只映射资源工作目录、可信本机工具路径和执行通道。原 `runner_environment.py bootstrap` 独立下载/注册/启动路径无仓库运行方，已移除；`prepare` 和 `build` 保留。
- 独立宿主 ZIP 清单格式 2 包含 `host_runtime.py`、`runner.py`、`runner_environment.py`、`host_bundle.py` 与原生 supervisor；一并锁定目标平台、act_runner 参考版本（0.2.13）及文件 SHA-256。独立入口只用标准库；`register` / `spawn` 要求可信摘要与匹配版本，`register` 的目标与令牌通过私有 stdin JSON 送入（不要写入公开参数或日志）。Local 仍支持明确配置可信 Runner 路径。ZIP 不含 Runner 二进制或云凭据；宿主环境仍是 `runnermeld-base-v2`。

```sh
python -I /path/to/verified/host_runtime.py --help
python -I /path/to/verified/host_runtime.py --work /path/to/work --witness /path/to/control inspect
```

## Quota-card projection

A provider publishes its current quota using the existing quota snapshot. Web renders the
published dimensions; it does not register a separate card or select quota rows by vendor.
Each dimension can supply a user-facing label and an optional display object (converted
limit, remaining and unit; note; occupied_percent; or display-only spec_ids). The quota
record can also supply a fallback label for an empty snapshot. Presentation fields do not
replace the raw quota values used for scheduling.

Use reset_at for an existing timestamp, or reset_date (YYYY-MM-DD) when the provider
knows only a calendar date. Web formats the date as received; it does not infer a reset.
