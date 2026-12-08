# Azure Provider 验收矩阵

范围：PR #7，Azure Pipelines 免费 Linux x64 单并发，固定宿主版本 `290e155e78a5f7a6bab08200cc7926d188487a0d`。不将本地模拟、平台取消、真实原生退出混为一谈。以下不是对 Windows/macOS 或其他厂商的支持声明。

| 项目 | 实际证据 | 仍须验证 |
| --- | --- | --- |
| AZ01 公共装配 | 公共十 Handler 复用；自动回归验证拒绝旧 create、保留和按原作用域释放旧资源 | 无真实旧 Azure 占用记录被迁移；旧资源测试为本地 |
| AZ02 宿主 | Build 75、76 在 `ubuntu-24.04` 运行固定宿主；启动步骤查验 Linux/x86_64、ZIP 与原生 Runner 摘要；实际 Gitea 原生任务成功 | 未独立在真实任务内遍历所有工具 PATH/PYTHONPATH |
| AZ03 额度 | 真组织账户和免费单槽，无付费授权。使用真实额度事实，在隔离环境将软／硬阈值临时提高或禁用，公共 create 均拒绝；用无所有权的第二份账本读取真实运行中的 Build 78 时，识别外部占用 1/1、拒绝新增分配 | 用未签发的试验凭证对官方接口实测 HTTP 401，投影为 unknown 且无共享池；未人为耗尽账户余额 |
| AZ04 预留和幂等 | 真实 Kernel 的公共 Handler：重复 create 返回同一资源；撤销未启动的预留不产生 Azure 提交记录。真实 start 绑定 Azure Build 75/76/77 | 提交成功但回执丢失的原 ID 恢复见 AZ09 |
| AZ05 签名事件闭环 | [Gitea #1093](https://atelier.hurcaguari.top/CurioForge/runnermeld-pr7-azure-acceptance/actions/runs/1093) → Cluster → Build 75 → Runner 7 / Job 1938，原生退出并释放 | 已通过本次 Linux x64 范围 |
| AZ06 一次性身份 | #1093 / Runner 7 / Build 75 与 [#1094](https://atelier.hurcaguari.top/CurioForge/runnermeld-pr7-azure-acceptance/actions/runs/1094) / Runner 8 / Build 76 依次执行，各自只领一单、各自释放与清理；没有复用 | 已通过本次 Linux x64 范围 |
| AZ07 优雅停止 | Build 78 / Runner 9 在线且空闲，公共 stop 写入第 4 条 HMAC graceful，宿主签名回报同序号 exited；随后 Azure 终态、Provider 释放、Runner 9 返回 404 | 忙碌试验未通过：Build 79/Gitea 1095 试验提前撤销；Build 80 宿主已运行，但测试端超时，未取得签名 graceful 指令。不能用兜底平台取消或 75/76 的自然退出充当忙碌停机证据 |
| AZ08 首单撤销 | 真实公共 Handler：授权前没有 Azure 提交；Azure Build 77 已受理且未获准注册时撤销，真实 Azure 终态，未发布 launch | Build 81 真实注册 Runner 12 后，在 prepare 前撤销；最后指令仍为 register，无 launch，计算释放、身份 404 |
| AZ09 回执丢失、重启 | 对 Build 77 执行真实取消，测试端丢弃 Azure 已返回的 `Cancelling`，同一个 release ID 在终态前一直占用，直到官方 SDK 查询 Build 77 为 `Completed/Canceled` 才释放，未重提 Build | Build 81 还丢弃实际 register 属性写入回执，原绑定 Build 的签名注册事实仍可确认；不是 Run 提交成功回执。Run 受理回执丢失、原 ID 自动恢复和真机重启未通过 |
| AZ10 权威释放、身份清理 | 75/76 有原生退出、平台完成回收、Provider `released`、Gitea 原身份 404。77 属于真实取消分支，Azure 终态后 Provider 释放，且签名指令和事实两端都为空，`cleanup=none` | 81 的已注册未启动身份由公共流程清理。79/80 是试验兜底取消且 Azure 已终态，Runner 10/11 已确认 404（11 在精确核对归属与离线后由测试人工清理）。74 的计算已终态，但旧账本为 `cleanup=pending`，不算自动清理通过 |
| AZ11 不回归 | Python 74 通过、1 项既有跳过；Node Bridge 解析测试通过；Cluster Rust 20 通过；真实 Kernel 长账本完整读取 520 条并拒绝错标身份。相对改造基线未改 Cluster、Local、公共生命周期、Kernel 或其他厂商 | 标准 Windows T23 在本机两次超时；放宽测试等待后能分配四个 Local 资源，但未观察到三个任务同时开始，仍未通过 |
| AZ12 支持边界 | 固定宿主提交及公共制品，当前只记录 Azure Linux x64 | 不宣称其他规格已验证 |

## AZ09 的已确认差距

现实现先保存已提交意图，再调用 Azure；若 HTTP 成功回执丢失，本地只留下原 operation、固定提交和 `pending`，不会再次提交，也不会把未知当成释放。新增本地回归确认重建 Provider 后仍保留同一原操作，不重提、不误释放。当前 Provider 没有查回这一 Build ID 的实现。已对真实 Build 74/75 用官方 SDK 的 `getRun` 验证：`templateParameters` 回读含 `rmResourceId`、`rmOperationId`，另外以流水线、固定分支和排队时间范围取候选，再核对提交及两项原身份参数，只读找回 Build 75。这个探针没有接入 Provider，也不证明分页完整、断线或重启恢复；不以“最近一次 Build”代替身份，不将只读可行性计作恢复通过。
