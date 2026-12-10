# kube-node-maintenance 架构

控制器监听集群级 `NodeMaintenance` 资源，把维护请求转换为节点的禁止调度、Pod 驱逐和退出维护时的清理操作。部署和操作示例见 [README](README.md)。

## API 与准入校验

`NodeMaintenance`（简称 `nm`）的 API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`。`spec.nodeName` 必填，`spec.reason` 可选。

[校验 webhook](internal/webhook/v1beta1/nodemaintenance_webhook.go) 只处理创建和更新：

- 创建时，目标节点必须存在，且不能已有针对该节点的 `NodeMaintenance`。
- 控制平面节点和 worker 使用相同的准入规则；webhook 不检查 etcd quorum。
- 更新时，禁止修改 `spec.nodeName`。删除不经过 webhook，由控制器通过 finalizer 完成清理。

## 维护流程

[控制器](internal/controller/nodemaintenance_controller.go) 每轮根据 `NodeMaintenance` 和节点的实际状态做同步：已经符合期望的资源不再写入，某步失败时下轮从头检查，不依赖步骤执行记录。

1. 确保 `foregroundDeleteNodeMaintenance` finalizer 存在。首次使用 kubectl drain 的过滤规则获取待驱逐 Pod，写入列表并设置 `Ready=Unknown / Initializing`。新请求初始快照为 `Pending`；首次添加 finalizer 时同时标记新请求，以便首次 Status 写入失败后仍可安全重试，不把已维护过的旧请求误认为新请求。
2. 每轮用最多 10 秒申请 `node-<节点名>` Lease，持有者为 `node-maintenance`，有效期为 1 小时。若被其他持有者占用，直接返回 `RequeueAfter: 5s`，不修改节点或覆盖已有 Condition；其他 Lease API 错误由 WorkQueue 限速重试。
3. 取得 Lease 后、第一次修改节点前，将 `Pending` 快照更新为节点原始的 `Cordoned` 或 `Uncordoned`。快照持久化后才设置 `node.kubernetes.io/unschedulable` 和 `nodemaintenance.zjp2000.github.io/drain` 两个 `NoSchedule` [污点](internal/controller/taint.go)，并确保节点不可调度。旧请求没有快照时，不根据当前节点状态补写快照。
4. 使用 kubectl drain 库驱逐 Pod，每批最多 5 个、最多等待 5 分钟。跳过 DaemonSet 管理的 Pod，允许驱逐没有控制器管理或使用 `emptyDir` 的 Pod；终止宽限期沿用 Pod 配置。正常剩余批次 1 秒后继续，排空错误 5 秒后重试。
5. 确认本轮排空完成后设置 `Ready=True / MaintenanceActive`，清空待驱逐列表。此后每分钟复查 Lease 和节点，修复调度状态偏差。如果发现后来绑定的可驱逐 Pod，在驱逐前先记录列表并设置 `Ready=False / Draining`，确认排空后再恢复为 `True`。

### Lease 生命周期

每次取得 Lease 后，本轮启动一个续期 goroutine，每 10 分钟调用一次 `RequestLease`，单次请求最多 10 秒。节点维护和排空使用本轮的工作 Context。续期失败会取消该 Context，停止后续操作；若原始 Reconcile Context 仍有效，则用它写入 `Ready=Unknown / LeaseLost` 并返回错误，即使本轮同时得到了排空结果也不会标记为就绪。下一轮重新申请 Lease，从实际节点和 Pod 状态继续，不覆盖已有的调度快照。

本轮结束时会取消并等待续期 goroutine 退出。正常维护不释放 Lease，下轮申请时再次确认所有权。Context 取消不能撤回已被 API Server 接受的驱逐，也不提供严格的分布式互斥保证。

删除 `NodeMaintenance` 时不再排空。若节点仍存在，控制器必须先取得 Lease，再在续期保护下还原调度状态、清除维护污点。原本已 cordon 的节点保留 `node.kubernetes.io/unschedulable` 污点；没有快照时不改 `spec.unschedulable` 或该污点。节点已不存在时只按节点名检查遗留 Lease，不申请新 Lease。

节点清理成功且续期 goroutine 已退出后，才以 UID 和 ResourceVersion 为前置条件释放自己的 Lease；不删除其他持有者的 Lease。清理或释放失败会保留 finalizer，全部成功才移除它。删除流程由 `metadata.deletionTimestamp` 触发，不需要额外的删除状态。

### 状态字段

| 字段 | 含义 |
| --- | --- |
| `originalScheduling` | 维护前的节点调度状态：`Cordoned` 或 `Uncordoned`；`Pending` 表示等待 Lease 后采集快照。旧请求可能没有快照。 |
| `pendingEvictions` | 最后一次确认的剩余待驱逐 Pod，以 `namespace` 和 `name` 为复合键。 |
| `conditions` | 当前维护状态，目前只有 `Ready` 一个 Condition。 |

`Ready=True` 表示节点当前已达到维护目标，而非 CR 生命周期结束；`False` 表示已知尚未达到目标；`Unknown` 表示无法可靠确认。

| Reason | Ready | 含义 |
| --- | --- | --- |
| `Initializing` | Unknown | 已记录初始 Pod 清单，等待首次维护。 |
| `InitializationFailed` | Unknown | 无法获取初始 Pod 清单。 |
| `Draining` | False | 仍有 Pod，正在继续驱逐。 |
| `EvictionBlocked` | False | 驱逐被 API Server 拒绝或受阻；如 PDB 限制或 API 限流，本批结束后在 `message` 中报告 API 的具体错误。 |
| `DrainError` | False / Unknown | 排空失败；有已确认的剩余 Pod 时为 False，无法确认时为 Unknown。 |
| `MaintenanceActive` | True | 节点已经禁止调度，本轮确认没有待驱逐 Pod。 |
| `NodeNotFound` | False | 确认目标节点不存在。 |
| `ReconcileError` | Unknown | 无法完成节点同步、申请 Lease 或其他维护操作。 |
| `LeaseLost` | Unknown | Lease 续期失败，本轮剩余工作被取消。 |

Controller 只在 `DrainResult.PendingKnown=true` 时用本轮排空结果替换列表。刷新失败时保留上次的有效清单；Lease 丢失也不采用本轮未能提交的结果。只有本轮排空确认完成且列表为空才可设为 True。Status 有变化才使用原始 Reconcile Context 写入；`observedGeneration` 指明观测对应的 CR 代次，`lastTransitionTime` 只在 Condition 的 Status 改变时更新。进入就绪、节点缺失或驱逐阻塞时记录 Event，同一状态及 Reason 的重试不重复记录。

## 运行与部署

[启动入口](cmd/main.go) 初始化节点维护 Lease 客户端，并注册控制器、校验 webhook 和健康检查。节点维护 Lease 默认位于 [`pkg/lease`](pkg/lease/manager.go) 定义的 `node-coordination` 命名空间；可用 `LEASE_NAMESPACE` 覆盖。该 Lease 与控制器选主使用的 Lease 不同。

默认部署启用选主，用 cert-manager 提供 webhook 证书，并在 `:8443` 提供需要 Kubernetes 认证和授权的 HTTPS 指标端点。直接运行二进制时，选主和指标端点默认关闭。
