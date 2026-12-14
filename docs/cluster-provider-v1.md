# RunnerMeld Cluster / Provider v1

[注册声明](cluster-provider-v1.json) 是四个 handler 的 wire 定义。以 `provider` 和 `cluster` 下的 handler 名注册对应对象，直接使用其中的 `purpose`、`version`、`messages`。JSON Schema 为 Kernel v0.0.9 的 2020-12 子集。跨 Schema 重复的局部定义用于 Kernel 独立编译。所有调用的 `params` 都是 `{}`。表中的 result 对应成功终态回执的 `data`。时间字段由生产方填写 RFC 3339 时间，Kernel 将 `format` 视为注解。所有 ID 为非空、区分大小写的字符串，Runner ID 使用 Gitea 数字 ID。

| 地址 | 消息 |
| --- | --- |
| `<provider-domain>.request_resource` | `RequestResource` |
| `<provider-domain>.release_resource` | `ReleaseResource` |
| `<provider-domain>.get_status` | `GetStatus` |
| `cluster.notify_provider_changed` | `NotifyProviderChanged` |

## 身份和结果

Provider 地址是部署中配置的实际 Provider 域（如 `provider_local`、`provider_azure_pipelines`）。申请及释放仅受理来自可信 Kernel `source_domain=cluster` 的调用。Cluster 仅接收来自配置的 Provider 域的通知，并按该域关联事实。查询响应中的 `provider_id` 必须等于调用的目标域。查询属于只读公开业务事实，不授权写入。申请标识由 Cluster 持久化分配。Provider 按可信调用域及 `request_id` 归属申请，`resource_id` 在 Provider 域内唯一。Cluster 将已受理或结果未知的申请绑定原目标 Provider，待权威确认无资源义务后才能另选。来源 Job 留在 Cluster 侧，Gitea 权威决定实际 Job 与 Runner 的关联。Provider 负责准入、Runner 创建与登记、执行观察和回收。释放表达安全回收意图，执行中的 Job 正常结束后才执行会中断它的操作。

- `RequestResource` 的 `accepted:true` 表示 Provider 已持久接管供应义务。重复提交同一 ID 及同一意图返回该申请当前状态。意图按规格、Gitea 实例 URL、Runner 名、标签集合、模式及授权引用比较。标签顺序不参与比较。已受理身份的意图变化返回 `identity_conflict`。准入拒绝没有接管执行义务，收到明确拒绝后可按相关供给变化重新提交。
- `ReleaseResource` 接收至少一个 ID，两个 ID 同时出现时必须指向同一申请。冲突返回 `identity_conflict`，权威确认查无记录返回 `not_found`。`accepted:true` 表示已持久接管释放义务或已有权威释放结果。相同释放重试返回当前状态。未分配资源的已受理申请也可按申请 ID 释放，当前结果的 `resource_id` 为 null。
- `NotifyProviderChanged` 的 `accepted:true` 表示 Cluster 已消费、持久接管或者认定同一事实已被接管或超越。等待申请的推进按受影响规格或原申请 ID 定向进行。

业务拒绝使用 SDK `DomainExecutionFailed`，回执为 `execution_failed`，业务载荷按 `error_schema`。该 Schema 也定义异步失败的 `failure`。错误详情可省略各关联 ID，始终包含 `details` 对象。同步准入常用 `capacity_exhausted`、`quota_exhausted`、`disabled` 或 `authorization_unavailable`；不可读的权威记录用 `unavailable`。原因须可公开，`retryable` 说明同一业务操作在条件变化后是否可重试。Kernel/SDK 自身错误按其原有契约处理。业务调用使用可靠消息并等待终态。等待超时、断线或 `response_contract_invalid` 后按原 Provider 和原申请定向确认。查无已提交记录这一时点仍可能存在尚在途的原调用，再提交必须保持同一业务身份及意图。

## 事实及版本

- `GetStatus` 的 `{}` 返回完整规格供给摘要，`{spec_id}` 返回单个规格，申请 ID 或资源 ID 返回单个申请事实。两个资源选择 ID 必须对应。查无指定身份返回 `not_found`，记录不可读返回 `unavailable`。已知申请但运行状态未知返回 `status:"unknown"`，适用的字段仍照实返回。查询只读。摘要的 `specs:null` 表示摘要未知，`[]` 表示已知无规格。供给和资源结果的事实与通知使用相同结构。
- 一条 `supply_changed` 是一个规格的完整投影，包括它的共享池和额度；共享池或额度变化时 Provider 为每个受影响规格提交事实。规格删除使用 `status:"removed"`，完整摘要可省略已移除规格。Cluster 以当前规格事实中的 `available_slots` 作为选择依据，Provider 给出的数目已纳入适用约束，实际准入仍由 Provider 决定。共享池与额度字段说明该规格当时的约束；跨规格的池余量不可相加。0 表示已知耗尽，null slot 表示未知，`pool:null` 表示无共享池，`quotas:null` 表示额度信息未知，`quotas:[]` 表示已知无适用额度。额度 `quality:unknown` 时 `remaining` 为 null。
- 每条资源事件是该申请的完整事实。 `accepted` 表示已接管，`ready` 表示 Runner 已就绪并有已确认的 Gitea 身份，`releasing` 表示正在履行回收义务，`failed` 表示受理后供应失败，`released` 表示计算资源已确认释放。失败若仍有资源，Provider 持续承担其回收。确认释放时 `holds_capacity:false`，即便清理或计量仍未知也照实返回。 `cleanup` 表示登记身份等附属清理，`usage:null` 表示用量未知，空数组表示已知无用量条目。Runner ID 在未确认时为 null，已确认的身份随同一申请保留。 `resource_id:null` 表示尚无可报告的已分配身份。已确认的供应失败原因在 `failed` 时必填，并随同一申请保留到释放，释放后的附属清理结果从 `cleanup` 读取。
- 版本比较键仅为可信 Provider 域加 `spec_id`（供给）或加 `request_id`（资源），两个命名空间独立。Provider 在每个键上持久单调递增 `revision`，重启不中断顺序。相同键及版本的事实内容恒定。Cluster 接受更新版本，等版本或较旧版本可直接确认，均不重复推进。若同版本内容冲突则返回 `identity_conflict`。不同键无版本顺序关系。查询返回的同键事实用同一版本比较规则。摘要外层 `observed_at` 仅说明读取时间，不能据此将缺席的规格视为移除。每项事实的 `observed_at` 为生产该修订的观察时间。

## 待业主确认的授权交付

`runner.registration_ref` 是拟冻结的唯一授权字段，引用本身须可公开。解析权限归目标 Provider，引用绑定相应 Gitea 实例及申请。实现前需确认由谁配置或签发该引用、目标 Provider 如何取得注册权限。目前有两个选择。

- Provider 侧预置最小注册凭据，引用选择配对授权。可直接使用本 Schema，需明确凭据的配置和轮换归属、每个 Provider 如何取得权限。
- Cluster 持有现有凭据，经另行批准的受控交付机制让目标 Provider 使用。若机制能签发可公开的引用，可使用本 Schema。否则需业主批准变更 wire 字段及持久消息的暴露边界后再冻结。Kernel v0.0.9 公开契约提供可靠传输和可见的契约描述，未提供秘密交付保证。现有 Cluster 管理员令牌及 webhook 密钥无需进入这个协议。

[合同样例](cluster-provider-v1.fixtures.json) 补充各事件、定向查询和拒绝形状，和注册声明内的每个 `example` 一起验证。Schema 验证覆盖形状。身份、跨字段关联、版本比较、状态和供给事实由各自职责域实现并联调。
