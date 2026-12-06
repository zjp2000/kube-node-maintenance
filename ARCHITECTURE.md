# kube-node-maintenance 架构

控制器监听集群级 `NodeMaintenance` 资源，把维护请求转换为节点的禁止调度、Pod 驱逐和退出维护时的清理操作。部署和操作示例见 [README](README.md)。

## API 与准入校验

`NodeMaintenance`（简称 `nm`）的 API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`。`spec.nodeName` 必填，`spec.reason` 可选。

[校验 webhook](internal/webhook/v1beta1/nodemaintenance_webhook.go) 只处理创建和更新：

- 创建时，目标节点必须存在，且不能已有针对该节点的 `NodeMaintenance`。
- 对控制平面节点，OpenShift 集群会检查维护是否会破坏 etcd 法定人数。非 OpenShift 集群只有在 `openshift-etcd` 命名空间存在 `etcd-guard-pdb` 或 `etcd-quorum-guard` 时才启用此检查。
- 更新时，禁止修改 `spec.nodeName`。删除不经过 webhook，由控制器通过 finalizer 完成清理。

## 维护流程

[控制器](internal/controller/nodemaintenance_controller.go) 按以下顺序处理维护请求：

1. 添加 `foregroundDeleteNodeMaintenance` finalizer，将状态初始化为 `Running`，记录节点上的 Pod 总数和初始待驱逐 Pod 数。
2. 为目标节点申请或续期 `node-<节点名>` Lease，持有者为 `node-maintenance`，有效期为 1 小时。未取得 Lease 时不执行本次排空；计入的 Lease 错误超过 3 次后，控制器执行退出维护的清理并标记为 `Failed`。若其他持有者占用 Lease 且排空进度仍为 0，则不增加错误计数。
3. 设置 `remediation.medik8s.io/exclude-from-remediation=true` 标签，添加 `node.kubernetes.io/unschedulable` 和 `nodemaintenance.zjp2000.github.io/drain` 两个 `NoSchedule` [污点](internal/controller/taint.go)，并将节点设为不可调度。
4. 使用 `kubectl drain` 的同一套库驱逐 Pod。跳过 DaemonSet 管理的 Pod，允许驱逐没有控制器管理或使用 `emptyDir` 的 Pod；终止宽限期沿用 Pod 配置，每次排空最多等待 30 秒。若受 PodDisruptionBudget（PDB）限制等原因未完成，更新状态并在 5 秒后重试。
5. 排空完成后，标记为 `Succeeded`，进度设为 100%，清空待驱逐列表。节点保持不可调度，直到退出维护。

删除 `NodeMaintenance` 时，控制器先移除维护污点并恢复调度，再释放自己的 Lease、清除排除修复标签，最后移除 finalizer。若节点已不存在，仍按节点名尝试释放 Lease；若 Lease 由其他持有者占用，则不删除它。

### 状态字段

| 字段 | 含义 |
| --- | --- |
| `phase` | `Running`：处理中；`Succeeded`：排空完成；`Failed`：维护失败，例如目标节点已不存在或 Lease 错误超过阈值。 |
| `drainProgress` | 根据初始待驱逐数与剩余待驱逐数估算的排空百分比。 |
| `pendingPods`、`pendingPodsRefs` | 剩余待驱逐 Pod 的名称，以及包含命名空间和名称的引用。 |
| `totalpods`、`evictionPods` | 维护开始时节点上的 Pod 总数和待驱逐数。 |
| `lastError`、`lastUpdate` | 最近记录的错误和状态更新时间；排空成功不清空历史错误。 |
| `errorOnLeaseCount` | 计入的连续 Lease 错误次数，成功获取或续期后清零。 |

## 运行与部署

[启动入口](cmd/main.go) 初始化节点维护 Lease 客户端，并注册控制器、校验 webhook 和健康检查。节点维护 Lease 的命名空间由 `LEASE_NAMESPACE` 指定；[默认部署](config/default/kustomization.yaml) 将其设为控制器所在的 `kube-node-maintenance-system`。该 Lease 与控制器选主使用的 Lease 不同。

默认部署启用选主，用 cert-manager 提供 webhook 证书，并在 `:8443` 提供需要 Kubernetes 认证和授权的 HTTPS 指标端点。直接运行二进制时，选主和指标端点默认关闭。
