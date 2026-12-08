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

1. 确保 `foregroundDeleteNodeMaintenance` finalizer 存在。首次将状态初始化为 `Running`，记录节点上的 Pod 总数和初始待驱逐 Pod 数。
2. 每轮用最多 10 秒申请 `node-<节点名>` Lease，持有者为 `node-maintenance`，有效期为 1 小时。若被其他持有者占用，直接返回 `RequeueAfter: 5s`，本轮不修改节点；其他 Lease API 错误交给 WorkQueue 限速重试。
3. 取得 Lease 后、第一次修改节点前，将节点的 `spec.unschedulable` 记录为 `status.originalScheduling`。快照持久化后才确保 `node.kubernetes.io/unschedulable` 和 `nodemaintenance.zjp2000.github.io/drain` 两个 `NoSchedule` [污点](internal/controller/taint.go) 均已设置，且节点不可调度。
4. 使用 `kubectl drain` 的同一套库驱逐剩余可驱逐 Pod。跳过 DaemonSet 管理的 Pod，允许驱逐没有控制器管理或使用 `emptyDir` 的 Pod；终止宽限期沿用 Pod 配置，每次排空最多等待 30 秒。若受 PodDisruptionBudget（PDB）限制等原因未完成，记录错误并安排 5 秒后重试。
5. 首次排空完成后，标记为 `Succeeded`，进度设为 100%，清空待驱逐列表。此后每分钟复查 Lease 和节点维护状态，修复偏差，并驱逐后来绑定到节点的可驱逐 Pod。如果再次排空遇到阻塞，更新待驱逐列表和错误信息，安排 5 秒后重试。Status 有变化才写入。

### Lease 生命周期

每次取得 Lease 后，本轮启动一个续期 goroutine，每 10 分钟调用一次 `RequestLease`，单次请求最多 10 秒。节点维护和排空使用本轮的工作 Context。续期失败会取消该 Context，停止后续操作；若原始 Reconcile Context 仍有效，则用它写入 `status.lastError`，再返回错误。下一轮重新申请 Lease，从实际节点和 Pod 状态继续，不覆盖已有的调度快照。Lease 错误不再计数，也不会将维护标记为 `Failed`。

本轮结束时会取消并等待续期 goroutine 退出。正常维护不释放 Lease，下轮申请时再次确认所有权。Context 取消不能撤回已被 API Server 接受的驱逐，也不提供严格的分布式互斥保证。

删除 `NodeMaintenance` 时不再排空。若节点仍存在，控制器必须先取得 Lease，再在续期保护下还原调度状态、清除维护污点。原本已 cordon 的节点保留 `node.kubernetes.io/unschedulable` 污点；没有快照时不改 `spec.unschedulable` 或该污点。节点已不存在时只按节点名检查遗留 Lease，不申请新 Lease。

节点清理成功且续期 goroutine 已退出后，才以 UID 和 ResourceVersion 为前置条件释放自己的 Lease；不删除其他持有者的 Lease。清理或释放失败会保留 finalizer，全部成功才移除它。

### 状态字段

| 字段 | 含义 |
| --- | --- |
| `phase` | `Running` 表示首次排空仍在进行，`Succeeded` 表示首次排空完成，`Failed` 表示维护失败，例如目标节点已不存在。 |
| `originalScheduling` | `Pending` 表示尚未采集快照；`Cordoned` 和 `Uncordoned` 表示维护前的调度状态。旧请求可能没有该字段。 |
| `drainProgress` | 首次排空的进度。之后新绑定的 Pod 通过待驱逐列表报告。 |
| `pendingPods`、`pendingPodsRefs` | 剩余待驱逐 Pod 的名称，以及包含命名空间和名称的引用。 |
| `totalpods`、`evictionPods` | 维护开始时节点上的 Pod 总数和待驱逐数。 |
| `lastError`、`lastUpdate` | 最近记录的错误和状态更新时间；排空成功不清空历史错误。 |
| `errorOnLeaseCount` | 已废弃，仅为兼容旧资源保留，不再用于判断维护失败；正常维护取得 Lease 后清零。 |

## 运行与部署

[启动入口](cmd/main.go) 初始化节点维护 Lease 客户端，并注册控制器、校验 webhook 和健康检查。节点维护 Lease 默认位于 [`pkg/lease`](pkg/lease/manager.go) 定义的 `node-coordination` 命名空间；可用 `LEASE_NAMESPACE` 覆盖。该 Lease 与控制器选主使用的 Lease 不同。

默认部署启用选主，用 cert-manager 提供 webhook 证书，并在 `:8443` 提供需要 Kubernetes 认证和授权的 HTTPS 指标端点。直接运行二进制时，选主和指标端点默认关闭。
