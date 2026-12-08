# kube-node-maintenance

基于 `NodeMaintenance` 自定义资源的 Kubernetes 节点维护控制器，仅用于隔离测试集群。项目使用 Kubebuilder v4.16.0。

- **开始维护**：创建 `NodeMaintenance` 后，控制器禁止目标节点接收常规调度（cordon），并驱逐可驱逐的 Pod（drain）。
- **结束维护**：删除 `NodeMaintenance` 后，控制器撤销维护设置、恢复节点维护前的调度状态，并释放节点维护 Lease。原本已 cordon 的节点不会被 uncordon。

**只对测试 worker 节点操作。** 驱逐会丢失 `emptyDir` 中的数据，没有控制器管理的 Pod 可能不会重建。不要与上游 NMO 同时管理同一个集群。实现细节见[架构说明](ARCHITECTURE.md)。

## 开发和测试

需要 Go 1.26 或更高版本。修改 API 或 RBAC / webhook 标记后：

```sh
make generate manifests
make test
```

端到端测试需要 Docker、kind、kubectl 和 curl。它会创建并清理独立的 kind 集群，验证禁止调度、准入校验、PDB 阻止驱逐与解除后的重试，以及结束维护后恢复调度：

```sh
make test-e2e
```

冒烟测试使用 cert-manager `v1.18.2` 的官方安装清单，三个容器镜像由 kind 节点直接从华为云 SWR 拉取。也可用 `make test-e2e IMG=kube-node-maintenance:dev` 测试本地已构建的带版本标签的镜像。

## 手动部署

先在隔离测试集群安装 cert-manager，并将 `KUBECONFIG` 指向这个集群，再构建和部署镜像：

```sh
make docker-build IMG=kube-node-maintenance:dev
kind load docker-image --name <测试集群名> kube-node-maintenance:dev
make deploy IMG=kube-node-maintenance:dev
```

节点维护 Lease 使用 [`pkg/lease`](pkg/lease/manager.go) 中的默认命名空间 `node-coordination`。默认部署不设置 `LEASE_NAMESPACE`；手动运行时仍可用该变量覆盖。若旧版使用其他命名空间，升级前先结束进行中的维护，并确认共享这些 Lease 的组件使用同一个命名空间。旧 Lease 不会自动迁移。

## 开始与结束节点维护

在 [示例清单](config/samples/nodemaintenance_v1beta1_nodemaintenance.yaml) 中，将必填的 `spec.nodeName` 改为测试 worker 的名字；`spec.reason` 可选，用于记录维护原因。

控制平面节点也可申请维护，但 webhook 不检查 etcd quorum。下线控制平面节点前，请自行确认剩余 etcd 成员仍能组成多数派。

```sh
kubectl apply -k config/samples
kubectl get nm nodemaintenance-sample -o yaml
```

`nm` 是 `NodeMaintenance` 的缩写。查看 `status.phase` 和 `status.drainProgress` 判断首次排空进度；若驱逐受阻，检查 `status.lastError` 和 `status.pendingPodsRefs`。`Succeeded` 表示首次排空完成。节点仍不可调度，后来绑定到节点的可驱逐 Pod 也会在后续检查中被驱逐。

维护结束后，删除请求并确认节点恢复到维护前的调度状态：

```sh
kubectl delete nm nodemaintenance-sample
kubectl get nodes
```

升级控制器前先更新 CRD（`make install`）。如果旧版会给节点打 `remediation.medik8s.io/exclude-from-remediation=true` 标签，先用旧版结束现有维护；新版不再添加或清理该标签。旧版创建且已开始维护的请求可能没有调度快照，删除这类请求不会自动 uncordon，需要人工确认是否恢复调度。

如需卸载控制器，先确认所有维护请求都已删除且节点调度状态符合预期，再执行 `make undeploy`。
