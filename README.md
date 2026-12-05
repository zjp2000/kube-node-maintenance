# kube-node-maintenance

个人 Kubernetes 测试项目，使用 Kubebuilder v4.16.0 脚手架。第一版移植自 [medik8s/node-maintenance-operator @ c436117d](https://github.com/medik8s/node-maintenance-operator/tree/c436117df87d81dc408a5a69a987e8ae7effde60)，保留 Apache-2.0 许可证。API group、项目路径、运行入口和部署配置已适配本仓库；未移植 OLM、Scorecard 和 OpenShift 专用 TLS 配置。

## 行为

- 创建集群级 `NodeMaintenance`：获取节点维护 Lease，添加 `nodemaintenance.zjp2000.github.io/drain:NoSchedule` 污点，禁止节点接受新调度，驱逐可驱逐的 Pod，并更新维护进度。
- 删除 `NodeMaintenance`：finalizer 会清理维护污点、释放 Lease 并恢复调度。
- 校验 webhook 拒绝不存在的节点、同一节点的重复维护请求，以及修改 `spec.nodeName`。

**只在隔离的测试集群使用。** 维护会实际驱逐 Pod，包括使用 `emptyDir` 的 Pod；不要和上游 NMO 同时管理同一个集群。

## 开发和测试

需要 Go 1.26 或更高版本。修改 API 或 RBAC / webhook 标记后：

```sh
make generate manifests
make test
```

端到端测试还需要 Docker、kind、kubectl 和 curl。它会创建一个独立的 kind 集群和 kubeconfig，安装 cert-manager，验证 cordon、webhook 拒绝、PDB 阻止驱逐及解除后重试、删除维护请求后恢复调度，最后删除测试集群：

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

部署时通过 `LEASE_NAMESPACE` 将节点维护 Lease 放在 operator 自己的命名空间（默认 `kube-node-maintenance-system`）。本地运行也可用 `LEASE_NAMESPACE=kube-node-maintenance-system make run` 指定。

将 [示例](config/samples/nodemaintenance_v1beta1_nodemaintenance.yaml) 的 `spec.nodeName` 改为测试 worker 的名字，再用 `kubectl apply -k config/samples` 创建，`kubectl get nm -o yaml` 查看进度。卸载前先用 `kubectl delete -k config/samples` 删除维护请求并确认节点恢复，再执行 `make undeploy`。
