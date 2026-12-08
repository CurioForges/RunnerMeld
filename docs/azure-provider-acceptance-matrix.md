# Azure Provider 验收矩阵

范围：PR #7，Azure Pipelines 免费 Linux x64 单并发，固定宿主版本 `290e155e78a5f7a6bab08200cc7926d188487a0d`。不将本地模拟、平台取消、真实原生退出混为一谈。以下不是对 Windows/macOS 或其他厂商的支持声明。

| 项目 | 实际证据 | 仍须验证 |
| --- | --- | --- |
| AZ01 公共装配 | 公共十 Handler 复用；自动回归验证拒绝旧 create、保留和按原作用域释放旧资源 | 无真实旧 Azure 占用记录被迁移；旧资源测试为本地 |
| AZ02 宿主 | Build 75、76 在 `ubuntu-24.04` 运行固定宿主；启动步骤查验 Linux/x86_64、ZIP 与原生 Runner 摘要；实际 Gitea 原生任务成功 | 默认宿主工具 PATH 与非空 PYTHONPATH 的真实 Gitea 任务验证见合并前核对；未强制演练 pip wheel 安装分支 |
| AZ03 额度 | 真组织账户和免费单槽，无付费授权。使用真实额度事实，在隔离环境将软／硬阈值临时提高或禁用，公共 create 均拒绝；用无所有权的第二份账本读取真实运行中的 Build 78 时，识别外部占用 1/1、拒绝新增分配 | 用未签发的试验凭证对官方接口实测 HTTP 401，投影为 unknown 且无共享池；未人为耗尽账户余额 |
| AZ04 预留和幂等 | 真实 Kernel 的公共 Handler：重复 create 返回同一资源；撤销未启动的预留不产生 Azure 提交记录。真实 start 绑定 Azure Build 75/76/77 | 提交成功但回执丢失的原 ID 恢复见 AZ09 |
| AZ05 签名事件闭环 | [Gitea #1093](https://atelier.hurcaguari.top/CurioForge/runnermeld-pr7-azure-acceptance/actions/runs/1093) → Cluster → Build 75 → Runner 7 / Job 1938，原生退出并释放 | 已通过本次 Linux x64 范围 |
| AZ06 一次性身份 | #1093 / Runner 7 / Build 75 与 [#1094](https://atelier.hurcaguari.top/CurioForge/runnermeld-pr7-azure-acceptance/actions/runs/1094) / Runner 8 / Build 76 依次执行，各自只领一单、各自释放与清理；没有复用 | 已通过本次 Linux x64 范围 |
| AZ07 优雅停止 | 空闲 Build 78 / Runner 9：公共 stop、签名 graceful 与同序号 exited、Azure 回收及身份清理均通过。忙碌 Build 84 / Runner 13：Gitea run 1096 / job 1941 执行中发布签名 graceful，任务仍成功并写出原生完成标记，同序号签名 exited 后才释放，Gitea 身份返回 404 | 空闲和执行中两种真实路径通过；早期试验的兜底取消不计作原生停止 |
| AZ08 首单撤销 | 真实公共 Handler：授权前没有 Azure 提交；Azure Build 77 已受理且未获准注册时撤销，真实 Azure 终态，未发布 launch | Build 81 真实注册 Runner 12 后，在 prepare 前撤销；最后指令仍为 register，无 launch，计算释放、身份 404 |
| AZ09 回执丢失、重启 | Build 77 丢取消回执后等到 Azure 终态才释放；Build 81 丢真实 register 写入回执后仍确认签名身份；Build 83 丢真实 Run 提交成功回执，重启 Provider 后按原操作找回同一个 Build，确认终态后释放。未再次提交、未启动或注册 Runner | 已验证提交回执丢失后的撤销与回收，不承诺自动续跑；其他故障组合不计通过 |
| AZ10 权威释放、身份清理 | 75/76 有原生退出、平台完成回收、Provider `released`、Gitea 原身份 404。77 属于真实取消分支，Azure 终态后 Provider 释放，且签名指令和事实两端都为空，`cleanup=none` | 81 的已注册未启动身份由公共流程清理。79/80 是试验兜底取消且 Azure 已终态，Runner 10/11 已确认 404（11 在精确核对归属与离线后由测试人工清理）。74 的计算已终态，但旧账本为 `cleanup=pending`，不算自动清理通过 |
| AZ11 不回归 | Python 74 通过、1 项既有跳过；Node Bridge 解析测试通过；Cluster Rust 20 通过；真实 Kernel 长账本完整读取 520 条并拒绝错标身份。相对改造基线未改 Cluster、Local、公共生命周期、Kernel 或其他厂商 | 修正试验夹具后，Windows Gitea CE 1.27.3 / act_runner 0.2.13 真机 T23 通过：4 个 Runner 在线、3 单成功、第 4 单撤销，空闲 Runner 由原生 Ctrl-Break 退出，4 笔分配全部关闭 |
| AZ12 支持边界 | 固定宿主提交及公共制品，当前只记录 Azure Linux x64 | 不宣称其他规格已验证 |

## AZ09：丢失 Azure 提交回执后的回收

- 真实试验中，Azure 接受 Build 83，故障注入仅丢弃本地收到的成功响应。故障时资源只有原操作和提交意图，没有 Build ID。强制退出并由隔离 Kernel 重启 Azure Provider 后，重发原 start 没有再次提交。公共 stop/release 找回同一 Build 83，Azure 查询确认 `Completed/Canceled` 后才释放。Build 属性无注册或启动指令，账本为 `released / cleanup=none`。
- 恢复没有独立状态机，只在已确认「未启动」的回收路径查找。匹配限定在原组织、项目、流水线、固定分支、提交及排队时间范围，再核对原资源 ID、操作 ID 和启动目标摘要。查询不完整、没有匹配、有多个匹配，或历史记录缺少提交时间及摘要时，保留未知和占用，不猜最近 Build。

## AZ07 与 Windows T23 复测夹具

- Azure 使用 [专用短工作流](../tests/fixtures/azure-busy-graceful.yml)。用同一个 start 操作只提交一次，之后读 Provider 持久状态判断 Runner 上线；接单、发布签名停止指令、任务完成、原生退出、Azure 终态和 Gitea 身份清理分别核验。不要用迟到的启动 RPC 回执挡住后续观察，也不要把平台取消当成 Runner 的原生停机。
- T23 的隔离队列闸门在未放行时返回合法空任务，而不是 503；等四个 Runner 上线才放三个接单。三个工作负载用本地测试标记控制结束，撤销第四个排队任务后才让它们收尾。复测在 Windows 的独立桌面运行，最终没有残留测试 Runner 或 supervisor。

## 合并前核对

- **历史 Build 74**：官方 SDK 实查 `Completed/Canceled`，存在 Azure Job 与已写入的注册指令，但没有签名注册事实。旧隔离账本为 `released / never_started / cleanup=pending`，未绑定 Gitea Runner ID。备用 Gitea 当前没有精确同名 Runner，8796 开发账本也没有 Build 74；保留旧记录和证据缺口，不补写 `complete`，不将其列为自动清理通过。
- **历史 Runner 11**：Gitea 精确查询为 404，仍标记为人工清理。自动身份清理的验收证据来自独立的 Build 75/76、78、81、84 等场景。
- **真实 Azure 工具环境**：[Build 85](https://dev.azure.com/CurioForge/runner/_build/results?buildId=85) 对应备用 Gitea run 1097 / job 1942 / Runner 14；没有在工作流里修改 PATH，实际执行了 Bash、Git、curl、tar、Node.js 22、npm、jq、Python 3.12.3 和 pip 24.0。默认宿主使用系统 pip，PYTHONPATH 正常为空。
- **非空 PYTHONPATH**：[Build 86](https://dev.azure.com/CurioForge/runner/_build/results?buildId=86) 对应备用 Gitea run 1098 / job 1943 / Runner 15。隔离宿主试验提交 `0531f7f` 仅在启动前放入可读测试模块；公共 HostRuntime 和 Runner 不改。工作流再次执行上述工具，并从宿主传入的非空 PYTHONPATH 导入该模块、核验来源和内容。试验改动已在宿主分支回退；本项证明继承，不把系统 pip 计为 wheel 回退安装。这两次只验证 Azure Linux x64。
  两次工作流均成功，原生退出已验证，Provider 等 Azure 确认终态后释放资源；Runner 14/15 的 Gitea 身份均确认返回 404。
