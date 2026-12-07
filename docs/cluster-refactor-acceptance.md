# Cluster 改造计划修订与验收

本页在两份原计划冲突处优先适用；独立改造基线仍为
\`8597233d3681075a457154e29313bc79b9e4af32\`。范围限于 Cluster、必要的 Web 投影和隔离测试。

| 条目 | 调整与验收依据 |
| --- | --- |
| T08 实例级准入 | 不接受组织或仓库级 Runner，也不解释多作用域。Gitea CE 1.27.3 的管理员 Runner GET 不公开作用域，注册 RPC 也不返回作用域。只有用户在目标实例设置明确开启授权时，Cluster 才在确有新容量需求时调用官方实例令牌 POST，并核对当前返回值；无权限、接口错误、令牌缺失或不匹配均不创建分配。接口在没有有效实例令牌时可能生成令牌，默认关闭，切换 URL 默认重新关闭。 |
| T06 | 取消旧 Local Runner 跨任务复用和配套排空。保留两单使用不同 Allocation、身份及槽位的正向验证。 |
| T14–T20、T29 新版恢复 | 记录创建授权再请求厂商。启动恢复读取初始日志，未授权的 intent 不发 RPC；Local 已持有槽位或授权待证实的分配以同一 client_ref/operation_id 认回并归还；云未知创建保留原归属，不重发 bootstrap。Local 进程监督器持锁、记录启动边界并持久化退出；在该边界前可阻止迟到的 supervisor 启动。若 supervisor 本身在开放领取后丢失且未写退出证明，不把 PID 缺失或超时当成证明。 |
| T16/T23 首单撤销 | Local 开放领取前可收尾；已经开放后 Gitea 暂停仍不是在途领取屏障，不因一次空闲读而杀进程。T23 仍未通过。 [原生优雅退出证据](cluster-ce-contract-check.md#t23-native-graceful-shutdown-is-not-a-claim-barrier)。 |
| 历史运行时兼容项 | 按决策取消 RunnerRecord、旧 Allocation、旧清理记录的迁移。保留所有新版未决账本的配置切换防护，旧授权配置读取及空值不覆盖仍是必须测试的契约。 |
| 端到端 | 隔离 Windows 实核、真实 Gitea 与原生 Runner；真实 Gitea→Web 投递、Linux Cluster 原生链路、真实云 Runner 完整闭环仍需独立验收。 |

## 接口和部署边界

- [实例级接口源码](https://github.com/go-gitea/gitea/blob/146cc3eec57174711eac0e0a0c7b38670c6e3922/routers/api/v1/admin/runners.go)
  调用 [共用令牌读取/生成实现](https://github.com/go-gitea/gitea/blob/146cc3eec57174711eac0e0a0c7b38670c6e3922/routers/api/v1/shared/runners.go)。
  集成探针仅对可丢弃的环回实例执行该接口。错误回执和设置回读不打印凭据。
- Local 监督凭据属于可信本机运行时目录，与 Runner 工作目录分离；不能在任务可篡改的共享目录使用。生产宿主需保障该目录的信任边界。证明文件不使用 PID 缺失，不宣称能处理破坏运行时目录、断电导致记录丢失或任意脱离的工作进程树。
- 切换生产前：阻止新增任务，核对 Gitea 在途任务与 Runner、Provider 实际资源以及旧账本未决释放和清理，再关闭旧 Cluster/备份。保持已保存的 Cluster 令牌、管理令牌、Webhook 密钥及运行参数，并保留所有 Provider 配置。未经单独授权不做实际清理、重置或切换。
- 远端登记成功而本地身份与回执都丢失时，只保留可恢复的清理义务；等正面身份依据出现再清理，不凭注册名猜删。
