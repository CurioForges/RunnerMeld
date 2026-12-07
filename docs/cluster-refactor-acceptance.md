# Cluster 改造计划修订与验收

本页在两份原计划冲突处优先适用；独立改造基线仍为
\`8597233d3681075a457154e29313bc79b9e4af32\`。范围限于 Cluster、必要的 Web 投影和隔离测试。

| 条目 | 调整与验收依据 |
| --- | --- |
| T08 实例级准入 | 不接受组织或仓库级 Runner，也不解释多作用域。Gitea CE 1.27.3 的管理员 Runner GET 不公开作用域，注册 RPC 也不返回作用域。只有用户在目标实例设置明确开启授权时，Cluster 才在确有新容量需求时调用官方实例令牌 POST，并核对当前返回值；无权限、接口错误、令牌缺失或不匹配均不创建分配。接口在没有有效实例令牌时可能生成令牌，默认关闭，切换 URL 默认重新关闭。 |
| T06 | 取消旧 Local Runner 跨任务复用和配套排空。保留两单使用不同 Allocation、身份及槽位的正向验证。 |
| T14–T20、T29 新版恢复 | 记录创建授权再请求厂商。启动恢复读取初始日志，未授权的 intent 不发 RPC；Local 已持有槽位或授权待证实的分配以同一 client_ref/operation_id 认回并归还；云未知创建保留原归属，不重发 bootstrap。Local 进程监督器持锁、记录启动边界并持久化退出；在该边界前可阻止迟到的 supervisor 启动。若 supervisor 本身在开放领取后丢失且未写退出证明，不把 PID 缺失或超时当成证明。 |
| T16/T23 原生退出与统一回收 | Local 开放领取前可直接撤销；开放后仅缩减权威观测空闲的多余实例，以相同 Allocation 持久化优雅退出、等待可信进程退出、复用资源释放及身份清理。已知忙的不选，普通缩容不强杀。任务状态由 Gitea 管理，不作为资源释放的附加门槛。接受在途领取响应未交付时任务可能不执行，不承诺自动重排。云端尚无通用 Runner 退出控制和退出回执，不启用这一普通缩容路径。 |
| 历史运行时兼容项 | 按决策取消 RunnerRecord、旧 Allocation、旧清理记录的迁移。保留所有新版未决账本的配置切换防护，旧授权配置读取及空值不覆盖仍是必须测试的契约。 |
| 端到端 | 隔离 Windows 实核、真实 Gitea 与原生 Runner；真实 Gitea→Web 投递、Linux Cluster 原生链路、真实云 Runner 完整闭环仍需独立验收。 |

## 接口和部署边界

- [实例级接口源码](https://github.com/go-gitea/gitea/blob/146cc3eec57174711eac0e0a0c7b38670c6e3922/routers/api/v1/admin/runners.go)
  调用 [共用令牌读取/生成实现](https://github.com/go-gitea/gitea/blob/146cc3eec57174711eac0e0a0c7b38670c6e3922/routers/api/v1/shared/runners.go)。
  集成探针仅对可丢弃的环回实例执行该接口。错误回执和设置回读不打印凭据。
- Local 监督凭据属于可信本机运行时目录，与 Runner 工作目录分离；不能在任务可篡改的共享目录使用。生产宿主需保障该目录的信任边界。证明文件不使用 PID 缺失，不宣称能处理破坏运行时目录、断电导致记录丢失或任意脱离的工作进程树。
- 切换生产前：阻止新增任务，核对 Gitea 在途任务与 Runner、Provider 实际资源以及旧账本未决释放和清理，再关闭旧 Cluster/备份。保持已保存的 Cluster 令牌、管理令牌、Webhook 密钥及运行参数，并保留所有 Provider 配置。未经单独授权不做实际清理、重置或切换。
- 远端登记成功而本地身份与回执都丢失时，只保留可恢复的清理义务；等正面身份依据出现再清理，不凭注册名猜删。


## 修订 T23 的验证方法

- 可丢弃 Windows Gitea / Kernel / 原生 Runner / Local Provider：四个工作流各一项任务；将第四个原生 Runner 的领取请求暂留在测试网关（不送达 Gitea），通过 Gitea 正常取消剩余的那项排队任务。应看到三个成功，四个资源释放，第四个原生退出标记和身份清理完成，无强停标记。
- 用原生 Runner 验证两侧窗口：已经执行的任务在配置期限内完成；真实 Gitea 已派出任务但回执未送达时，保留原有故障注入。Windows 探针可选择真实 Cluster supervisor 发送信号。该验证记录上游任务行为，不把 Gitea 保证重排作为要求。
- 用独立 Kernel/Cluster fixture 验证普通退出时中止并重启 Cluster、重复对账、迟到退出、释放回执丢失和原始操作号重用；即使模拟的上游任务仍显示执行中也能关计算资源账，但不提前删忙的远端身份。

超时：Local 用 act_runner 的 3 小时 shutdown_timeout（与原生默认作业时限一致），在未收到原生进程退出证据时持续占用；普通缩容永不由 Cluster 强杀。Windows Ctrl+Break 仅发送给独立控制台里的 Runner 进程组；Linux 发 SIGTERM 给原始子进程。现有、没有启用对应信号适配的在跑 supervisor 不猜测能力，报告阻塞。显式 Provider 硬限制不是此普通缩容路径。
