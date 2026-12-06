# kube-node-maintenance 架构

控制器监听集群级 `NodeMaintenance` 资源，把维护请求转换为节点的禁止调度、Pod 驱逐和退出维护时的清理操作。部署和操作示例见 [README](README.md)。

## API 与准入校验

`NodeMaintenance`（简称 `nm`）的 API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`。`spec.nodeName` 必填，`spec.reason` 可选。

[校验 webhook](internal/webhook/v1beta1/nodemaintenance_webhook.go) 只处理创建和更新：

- 创建时，目标节点必须存在，且不能已有针对该节点的 `NodeMaintenance`。
- 对控制平面节点，OpenShift 集群会检查维护是否会破坏 etcd 法定人数。非 OpenShift 集群只有在 `openshift-etcd` 命名空间存在 `etcd-guard-pdb` 或 `etcd-quorum-guard` 时才启用此检查。
- 更新时，禁止修改 `spec.nodeName`。删除不经过 webhook，由控制器通过 finalizer 完成清理。

## 维护流程

[控制器](internal/controller/nodemaintenance_controller.go) 每轮根据 `NodeMaintenance` 和节点的实际状态做同步：已经符合期望的资源不再写入，某步失败时下轮从头检查，不依赖步骤执行记录。

1. 确保 `foregroundDeleteNodeMaintenance` finalizer 存在。首次将状态初始化为 `Running`，记录节点上的 Pod 总数和初始待驱逐 Pod 数。
2. 确保持有 `node-<节点名>` Lease，持有者为 `node-maintenance`，有效期为 1 小时。自己的 Lease 剩余有效期超过半小时则不写入，否则尝试申请或续期。未取得 Lease 时不执行本次排空；计入的 Lease 错误超过 3 次后，控制器清理维护状态并标记为 `Failed`。若其他持有者占用 Lease 且排空进度仍为 0，则不增加错误计数。
3. 取得 Lease 后、第一次修改节点前，将节点的 `spec.unschedulable` 记录为 `status.originalScheduling`。快照持久化后才确保 `remediation.medik8s.io/exclude-from-remediation=true` 标签、`node.kubernetes.io/unschedulable` 和 `nodemaintenance.zjp2000.github.io/drain` 两个 `NoSchedule` [污点](internal/controller/taint.go) 均已设置，且节点不可调度。
4. 使用 `kubectl drain` 的同一套库驱逐剩余可驱逐 Pod。跳过 DaemonSet 管理的 Pod，允许驱逐没有控制器管理或使用 `emptyDir` 的 Pod；终止宽限期沿用 Pod 配置，每次排空最多等待 30 秒。若受 PodDisruptionBudget（PDB）限制等原因未完成，记录错误并安排 5 秒后重试。
5. 首次排空完成后，标记为 `Succeeded`，进度设为 100%，清空待驱逐列表。此后每分钟复查 Lease 和节点维护状态，修复偏差，并驱逐后来绑定到节点的可驱逐 Pod。如果再次排空遇到阻塞，更新待驱逐列表和错误信息，安排 5 秒后重试。Status 有变化才写入。

删除 `NodeMaintenance` 时不再排空。控制器还原维护前的调度状态、清除维护污点和标签、释放自己的 Lease，全部清理完才移除 finalizer。原本已 cordon 的节点保留 `node.kubernetes.io/unschedulable` 污点；没有快照时不改 `spec.unschedulable` 或该污点。若节点已不存在，仍按节点名尝试释放 Lease；不删除其他持有者的 Lease。

### 状态字段

| 字段 | 含义 |
| --- | --- |
| `phase` | `Running` 表示首次排空仍在进行，`Succeeded` 表示首次排空完成，`Failed` 表示维护失败，例如目标节点已不存在或 Lease 错误超过阈值。 |
| `originalScheduling` | `Pending` 表示尚未采集快照；`Cordoned` 和 `Uncordoned` 表示维护前的调度状态。旧请求可能没有该字段。 |
| `drainProgress` | 首次排空的进度。之后新绑定的 Pod 通过待驱逐列表报告。 |
| `pendingPods`、`pendingPodsRefs` | 剩余待驱逐 Pod 的名称，以及包含命名空间和名称的引用。 |
| `totalpods`、`evictionPods` | 维护开始时节点上的 Pod 总数和待驱逐数。 |
| `lastError`、`lastUpdate` | 最近记录的错误和状态更新时间；排空成功不清空历史错误。 |
| `errorOnLeaseCount` | 计入的连续 Lease 错误次数，成功获取或续期后清零。 |

## 运行与部署

[启动入口](cmd/main.go) 初始化节点维护 Lease 客户端，并注册控制器、校验 webhook 和健康检查。节点维护 Lease 的命名空间由 `LEASE_NAMESPACE` 指定；[默认部署](config/default/kustomization.yaml) 将其设为控制器所在的 `kube-node-maintenance-system`。该 Lease 与控制器选主使用的 Lease 不同。

默认部署启用选主，用 cert-manager 提供 webhook 证书，并在 `:8443` 提供需要 Kubernetes 认证和授权的 HTTPS 指标端点。直接运行二进制时，选主和指标端点默认关闭。
