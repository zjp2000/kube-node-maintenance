# kube-node-maintenance

基于 Kubernetes Operator 模式的声明式节点维护控制器（KNM）。

通过 `NodeMaintenance` 自定义资源声明维护意图，控制器持续限制节点常规调度、驱逐符合规则的 Pod，并在维护结束后恢复节点原有的调度状态。

适用于操作系统升级、容器运行时升级、硬件检修等场景，可作为运维平台的节点维护基础组件。实际升级、重启及检修由管理员或外部系统执行。

## 核心特性

- **声明式维护**：创建 CR 开始维护，删除 CR 退出维护；支持幂等协调、自动重试及控制器重启后的恢复。
- **事件驱动**：监听 Node 和 Pod 变化，修复调度状态漂移，处理维护期间新增的驱逐目标，并通过定期复查兜底。
- **无状态异步驱逐**：复用 kubectl drain 的 Pod 过滤逻辑，通过有限并发、时间预算和 Eviction API 推进排空，不在单轮 Reconcile 中等待 Pod 彻底删除。
- **节点级 Lease 协调**：协调遵循同一协议的维护组件，续期失败时取消本轮工作。
- **可靠清理**：修改节点前持久化原始调度状态，利用 Finalizer 在 CR 删除前完成必要的清理。
- **状态可观测**：通过 Ready Condition、Pod 清单和 Kubernetes Events 展示维护进度与异常。
- **Manager 高可用**：默认三个副本，Controller 采用 Leader Election，所有就绪副本均可提供 Webhook 服务。

技术栈：Go、Kubebuilder、controller-runtime、client-go、kubectl drain、Kustomize。

## 为什么使用 Operator

`kubectl drain` 提供成熟的节点排空能力。KNM 复用其过滤逻辑，将单次排空操作扩展为持续协调的维护生命周期。

| 能力 | kubectl drain | KNM |
| --- | --- | --- |
| 管理方式 | 命令式 | 声明式 CR |
| 维护期间新增 Pod / 节点漂移 | 调用方负责检查 | 事件驱动与定期复查 |
| 失败恢复 | 调用方负责重试 | 基于实际状态重新协调 |
| 维护进度 | 命令输出 | Status 与 Events |
| 退出维护 | 调用方恢复节点 | 删除 CR，自动清理 |

单次人工排空通常直接使用 `kubectl drain` 即可；KNM 更适合需要持续维护、状态追踪及自动化集成的场景。

## 维护生命周期

```mermaid
flowchart TD
    A[创建 NodeMaintenance] --> B[持久化 Finalizer / 获取 Lease / 保存调度快照]
    B --> C[同步 Cordon 与 drain 污点]
    C --> D[观测 Pod / 异步驱逐]
    D --> E{可驱逐目标均已消失?}
    E -->|否| F[等待事件或定时重试]
    F --> C
    E -->|是| G[Ready=True]
    G -->|CR 仍存在 / 持续复查| C
    H[删除 CR] --> I[按需恢复节点调度状态]
    I --> J[释放自身 Lease / 移除 Finalizer]
```

删除请求可以发生在维护的任意阶段。图中省略异常处理和每轮 Lease 确认等细节，完整机制见 [架构设计](ARCHITECTURE.md)。

## 快速开始

> 项目尚未经过生产环境验证。请使用独立测试集群，避免影响关键组件或业务数据。

### 1. 准备环境

需要 Go 1.26+、Docker、kind、kubectl、make，以及可下载依赖与镜像的网络环境。以下命令使用 Bash。

```bash
kind create cluster --name maintenance --config=- <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
YAML
kubectl config use-context kind-maintenance
```

安装 cert-manager，为 Validating Webhook 提供 TLS 证书：

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml
for deployment in cert-manager cert-manager-webhook cert-manager-cainjector; do
  kubectl -n cert-manager rollout status deployment/$deployment --timeout=180s
done
```

### 2. 部署 Operator

```bash
git clone https://github.com/zjp2000/kube-node-maintenance.git
cd kube-node-maintenance
make docker-build IMG=kube-node-maintenance:dev
kind load docker-image --name maintenance kube-node-maintenance:dev
make deploy IMG=kube-node-maintenance:dev
kubectl -n kube-node-maintenance-system rollout status \
  deployment/kube-node-maintenance-controller-manager --timeout=180s
```

默认部署包含 CRD、RBAC、Controller Manager 和 Validating Webhook。创建维护请求前，确认 Webhook 服务、TLS 证书和 CA 注入均已就绪。

### 3. 开始维护

```bash
kubectl get nodes
kubectl get pods -A -o wide
```

选择实际存在的 worker 节点，确认维护该节点不会导致 KNM、cert-manager 等关键组件失去服务能力。

将以下内容保存为 `maintenance.yaml`，如目标节点不是 `maintenance-worker`，请同时替换两个名称，并相应调整后续命令。`NodeMaintenance` 是集群级资源，必须显式设置 `metadata.name`，且与 `spec.nodeName` 相同；创建后不能修改目标节点。同一节点名同时只能对应一个维护 CR，包括正在删除的 CR。

```yaml
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: maintenance-worker
spec:
  nodeName: maintenance-worker
  reason: Operating system upgrade
```

```bash
kubectl apply -f maintenance.yaml
kubectl get nm maintenance-worker
kubectl wait --for=condition=Ready nm/maintenance-worker --timeout=10m
```

更多示例见 [config/samples](config/samples)。

### 4. 查看维护状态

```bash
kubectl describe nm maintenance-worker
kubectl get nm maintenance-worker -o yaml
kubectl get pods -A --field-selector spec.nodeName=maintenance-worker
```

| Ready | Reason | 含义 |
| --- | --- | --- |
| True | MaintenanceActive | 最近一轮确认调度约束已设置且可驱逐目标均已消失 |
| False | Draining | 仍有待驱逐或正在终止的目标 Pod |
| False | EvictionBlocked | 本轮 Eviction 收到 HTTP 429，可能是 PDB 拒绝或 API 限流 |
| False | NodeNotFound | 目标节点不存在 |
| Unknown | ReconcileError | 协调失败、Lease 被其他组件占用等 |
| Unknown | LeaseLost | 本轮 Lease 续期失败 |

Status 中的 `pendingEvictions`、`terminatingPods`、`blockedEvictions` 分别记录待驱逐、正在终止和本轮明确收到 429 的目标 Pod。清单是最近可信的观测，可能滞后于实际状态；阻塞清单并不涵盖尚未尝试的 Pod。

**Ready=True 并不意味着节点上没有任何 Pod，也不代表维护流程已经结束。** 执行重启或检修前仍需核验节点及工作负载状态。CR 存在期间控制器会继续协调。

### 5. 结束维护

```bash
kubectl delete nm maintenance-worker --timeout=5m
kubectl get node maintenance-worker
```

控制器根据维护前的调度快照恢复节点，并清理自身维护污点及 Lease。原本已 cordon 的节点不会被自动 uncordon；没有保存快照的请求不会修改节点。

如果删除长时间未完成，请检查 CR、Node、Lease 和 Manager 日志，不要直接移除 Finalizer 绕过清理：

```bash
kubectl get nm maintenance-worker -o yaml
kubectl get node maintenance-worker -o yaml
kubectl -n node-coordination get lease node-maintenance-worker -o yaml
kubectl -n kube-node-maintenance-system logs \
  -l control-plane=controller-manager --all-containers=true --prefix --tail=100
```

## 开发与测试

| 命令 | 用途 |
| --- | --- |
| `make generate manifests` | 修改 API 类型或 markers 后生成代码与清单 |
| `make test-unit` | 单元测试，不启动 envtest |
| `make test-integration` | envtest 集成测试，自动准备所需二进制 |
| `make test-race` | 单元测试与 Go Race Detector |
| `make test` | 单元测试与 envtest，包含 fmt、vet，并生成覆盖率 |
| `make test-e2e` | 独立 kind 集群端到端测试，需要 Docker、kind、kubectl、curl |

GitHub Actions 在 push 和 pull request 时执行 `go mod tidy` 与 `make test`；Race Detector 和 E2E 暂未纳入 CI，可在本地单独执行。

```bash
go tool cover -func=cover.out
go tool cover -html=cover.out
```

测试范围及分层设计见 [架构文档](ARCHITECTURE.md#10-测试策略)。

## 配置与使用限制

- 默认部署 3 个 Manager 副本，使用软反亲和性优先跨节点调度。没有配置 Manager PDB，维护多个节点前应评估关键组件的可用性。
- 节点 Lease 默认使用 `node-coordination` 命名空间，可通过 Manager 环境变量 `LEASE_NAMESPACE` 修改；协作组件须采用一致的命名空间和协调协议。
- Cordon 与 `NoSchedule` 不提供强制隔离；直接绑定、容忍相关污点或在途调度仍可能使 Pod 进入节点。PDB 可能长期阻塞后续驱逐。
- 正常 DaemonSet Pod 和静态 Pod 的 mirror Pod 不在常规驱逐范围内。无控制器或使用 `emptyDir` 的 Pod 可能被驱逐，须评估数据丢失和无法重建的风险。
- 不提供严格分布式互斥、控制平面 quorum 校验或多节点维护编排；不应与上游 NMO 同时管理同一集群。

内部并发、超时与复查参数见 [默认运行参数](ARCHITECTURE.md#9-默认运行参数)。

卸载前先删除所有维护 CR，确认节点调度状态已恢复，再执行 `make undeploy`。仅在不再需要本次实验集群时执行 `kind delete cluster --name maintenance`。

## 架构设计

组件职责、事件驱动机制、维护生命周期、异步驱逐、Lease 协调、高可用及一致性边界见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 项目来源与许可证

项目参考并复用了 [medik8s/node-maintenance-operator](https://github.com/medik8s/node-maintenance-operator) 的相关实现，在持续协调、异步驱逐、Lease 续期保护及状态模型等方面进行了调整。

采用 [Apache License 2.0](LICENSE)，保留相关源文件中的上游版权声明。
