# CircleCI 厂商域：上线配置与验收

## 当前唯一方案

CircleCI 厂商域直接装配公共 ProviderDomain 和一次性 Runner 生命周期。Cluster 只分配容量；接单由 Gitea 原生 Runner 决定。CircleCI 原生 pipeline 创建 VM，原生审批和短期 Context 提供一次性启动授权，签名事实从绑定 Job 的官方日志读取。不需要额外域名、外部回调、中转仓库或额外长期令牌。

1. 只使用 CircleCI **Free** 组织。选择已有且受控的 GitHub App 项目及其宿主分支；分支内容必须来自可信的 RunnerMeld 版本。
2. 把 [唯一正式模板](../src/provider_circleci/template/context-host.yml) 放在该现有仓库的宿主分支 `.circleci/config.yml`，保留其引用的 Unix/Windows 脚本及 RunnerMeld 源文件；配置源与 checkout 源都绑定到该仓库。不要给这条受管分支配置额外自动审批。
3. 在厂商域填一个 CircleCI API Token、精确组织/项目 slug、pipeline definition、宿主仓库、分支及完整提交 SHA，确认组织为 Free。这个 Token 留在控制端。使用已有 Gitea HTTPS 地址，CircleCI VM 必须能访问该地址；不需要为 RunnerMeld 控制端另设公网入口。
4. 默认共享并发 3，可按设置修改至 Free 套餐上限；macOS 同时最多 1。规格与并发不是同一个量。只在绑定和额度观测可用时允许分配。

| 规格 | CircleCI VM | 环境 |
| --- | --- | --- |
| Linux x64 | `medium` | Ubuntu 24.04 x64 |
| Linux ARM64 | `arm.medium` | Ubuntu 24.04 ARM64 |
| Windows x64 | `windows.medium` | Windows Server 2022 x64 |
| macOS ARM64 | `m4pro.medium` | Xcode 16.4 / Apple Silicon |

指纹包含资源 ID、启动操作 ID、宿主源码提交和规格。提交回执丢失时按组织项目中的四字段精确查找，零结果或多结果都不会重提。审批前取消依赖确切原生 gate 与宿主作业状态，而不是 Context 是否已写；审批已确认或宿主已执行时不把强制取消当优雅退出。一次性 Runner 正常跑完并自然退出；只有厂商确认终态后才归还并发槽。临时 Context 和 Gitea Runner 按精确身份清理。

## 免费额度

[CircleCI 官方说明](https://circleci.com/docs/guides/plans-pricing/credits/)：Free 普通组织月池 30,000 credits，耗尽后私有任务被拦截，不会自动付费充值。不拿开源额外权益纳入此池。[官方资源目录](https://circleci.com/docs/api/v3/catalog.md)提供规格的费率，[Usage API](https://circleci.com/docs/api/v3/usage.md)提供组织消费账单，每 UTC 日请求一次。RunnerMeld 使用现有共享账本：组织已用 + 本地未出账结算 + 活动预留，按 Job UUID 去重。

新任务按自身规格预留 **1 分钟**，不是预留整整 60 分钟。审批尝试后，未结算期间使用可核对的审批时间做保守累计；终态后用厂商执行时间替换，迟到时间戳补偿走同一个结算函数，最终以同 Job UUID 的官方出账为准。预留不是执行时限或额度保证，长任务可能耗尽 Free 池，其他项目的即时消耗也未必已经出账。月底没有人为一小时停发窗口；跨 UTC 月后不沿用上月快照，等本月有效快照才放行。前端仍按 10 credits/分钟显示 Linux 等效分钟，原生记账不换单位。

## 验收记录

- [x] 已经验证四规格真实 Gitea 接单、自然退出、CircleCI VM 终态、精确 Runner 404、临时 Context 清空。
- [x] Gitea #356 验证三路真实并发，结束后共享池归零。#357 验证矩阵与任务卡使用同一 Cluster 事实，完成后进入回收。
- [x] 本地故障注入覆盖真实 client 指纹校验、丢失提交回执不重提、已写入 Context 但审批未通过时撤销、已获审批/已启动时不强制停止。
- [x] 本地覆盖低余额准入、并发预留、终态替换估算与 UTC 月界线。
- [x] 删除早期仅用于单独探测 Mac 的模板和空依赖段；保留被仍在使用的会话签名和加密代码。

### 历史实验（不再是部署要求）

曾探测 HTTPS 回调与 OIDC、单一 Mac 模板及临时控制方案，现已移除。首次正式四规格真实验收：

| 规格 | Gitea 工作流 | CircleCI Job | Runner |
| --- | --- | ---: | ---: |
| Linux x64 | [#351](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/351) | #195 | #432 |
| Linux ARM64 | [#352](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/352) | #197 | #433 |
| Windows x64 | [#354](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/354) | #201 | #434 |
| macOS ARM64 | [#355](https://git.curioforge.top/Atelier/RunnerMeld/actions/runs/355) | #203 | #435 |
