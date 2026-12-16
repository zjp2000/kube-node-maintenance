# kube-node-maintenance

基于 Kubernetes Operator 模式的声明式节点维护控制器。

通过 `NodeMaintenance` 自定义资源声明节点维护意图，控制器负责限制常规调度、驱逐 Pod、持续检查维护状态，并在维护结束后恢复节点原有的调度状态。

适用于操作系统升级、容器运行时升级、硬件检修等场景，可作为运维平台节点维护流程的基础组件。实际升级、重启和检修由管理员或外部系统执行。

## 核心特性

- **声明式节点维护**：创建 CR 开始维护，删除 CR 退出维护；支持幂等协调、失败重试与控制器重启后的恢复。
- **事件驱动的持续维护**：监听 Pod 和 Node 变化，发现新进入维护节点的 Pod、修复调度状态漂移，并通过周期性检查兜底。
- **无状态异步 Pod 驱逐**：复用 kubectl drain，通过 Eviction API 遵守 PodDisruptionBudget（PDB）约束，不降级为直接删除 Pod。
- **节点级 Lease 协调**：通过 Lease 协调节点维护操作，续期失败时取消本轮工作。
- **维护状态恢复**：修改节点前持久化原始调度状态，通过 Finalizer 在 CR 删除前完成节点清理。
- **状态可观测性**：通过 Ready Condition、待驱逐 Pod 清单和 Kubernetes Events 展示维护进度与异常。
- **Manager 高可用**：默认三个副本，优先分布在不同节点；Controller 通过内置 Leader Election 自动接管，所有就绪副本均提供 Webhook 服务。

技术栈：Go、Kubebuilder、controller-runtime、client-go、kubectl drain、Kustomize。

## 为什么使用 Operator

`kubectl drain` 已经提供成熟的节点排空能力。本项目复用其驱逐库，将单次排空操作扩展为持续协调的节点维护生命周期。

| 能力 | kubectl drain | kube-node-maintenance |
| --- | --- | --- |
| 管理方式 | 命令式 | 声明式 CR |
| 维护期间的变化 | 调用方负责检查 | 事件驱动协调与定期复查 |
| 失败恢复 | 调用方负责重试 | 基于实际状态重新协调 |
| 维护进度 | 命令输出 | Status 与 Events |
| 退出维护 | 调用方恢复节点 | 删除 CR，自动清理 |

对于单次人工排空，直接使用 `kubectl drain` 通常已经足够。Operator 更适合需要持续维护、状态追踪及自动化集成的场景。

## 快速开始

> 本项目尚未经过生产环境验证。请在独立测试集群的 worker 节点上操作，避免影响关键组件及业务数据。

### 1. 准备环境

需要 Go 1.26+、Docker、kind、kubectl、make，以及可下载依赖和镜像的网络环境。以下命令以 Bash 为例。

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
kubectl -n cert-manager rollout status deployment/cert-manager --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-webhook --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-cainjector --timeout=180s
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

默认部署包含 CRD、RBAC、Controller Manager 和 Validating Webhook。创建维护请求前，请确认 Webhook 及证书已就绪。

### 3. 开始维护

确认目标节点存在，且维护该节点不会导致 Operator、cert-manager 等关键组件失去服务能力：

```bash
kubectl get nodes
kubectl get pods -A -o wide
```

创建 `NodeMaintenance` 时，将 `metadata.name` 和 `spec.nodeName` 都替换为实际节点名称。请显式设置 `metadata.name`，不要依赖 `generateName`。目标节点必须在创建时存在，创建后不能修改 `spec.nodeName`。

`NodeMaintenance` 是集群级资源。在正常准入条件下，Kubernetes 按资源名称保证每个节点最多存在一个维护 CR；即使 CR 正在删除，该名称也要等到 CR 完全删除后才能复用。

```yaml
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: maintenance-worker
spec:
  nodeName: maintenance-worker
  reason: Operating system upgrade
```

将清单保存为 `maintenance.yaml`，执行：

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

`nm` 是 `NodeMaintenance` 的简称。`kubectl get nm` 展示 Ready 和 Reason：

| Ready | Reason | 含义 |
| --- | --- | --- |
| True | MaintenanceActive | 最近一次协调确认维护调度约束已设置，且可驱逐目标均已消失 |
| False | Draining | 仍有待驱逐或正在终止的目标 Pod |
| False | EvictionBlocked | 本轮 Eviction 收到 HTTP 429，可能是 PDB 拒绝或 API 限流 |
| False | NodeNotFound | 目标节点不存在 |
| Unknown | ReconcileError | 协调操作失败，或 Lease 由其他组件持有 |
| Unknown | LeaseLost | 本轮 Lease 续期失败 |

Status 中的 Pod 引用包括 namespace、name 和 UID：

- `pendingEvictions`：最近可信清单中尚未进入删除流程的驱逐目标。
- `terminatingPods`：最近可信清单中已开始删除、但仍存在的驱逐目标；不重复请求驱逐。
- `blockedEvictions`：本轮实际请求 Eviction 且收到 HTTP 429 的 Pod；未列出的 Pod 也可能是本轮未尝试。

Pod 观测失败时保留三份最近可信的清单，它们可能是历史信息。Ready 和清单是最近提交的观测，不是实时状态。

Manager 启动时创建共享 ClientSet 和无状态 DrainManager。正常协调直接读取 CR 和 Node，持久化 Finalizer、获取 Lease 并保存原始调度状态后，才用同一次 Patch 设置 Cordon 和自定义 drain 污点。Kubernetes 内置的 unschedulable 污点由 Kubernetes 自身管理。

每轮只查询一次 Pod 清单；确有待驱逐 Pod 时，再直读 CR 确认仍有效并提交有限并发的 Eviction。请求被接受不代表 Pod 已删除，由 Pod Watch 或定时复查触发下一轮确认。除首次独立保存原始调度快照外，每轮最多写一次观测 Status；无变化则不写入。

Ready=True 不是维护生命周期的终点，也不代表节点上没有任何 Pod。执行检修或重启前仍需核验节点及工作负载状态。

### 5. 结束维护

```bash
kubectl delete nm maintenance-worker --timeout=5m
kubectl get node maintenance-worker
```

如果请求已记录原始调度状态，控制器会在 Lease 保护下清除本次维护设置并恢复节点；原本已 cordon 的节点不会被自动 uncordon。如果请求还没有记录该状态（例如仍在等其他控制器释放 Lease），删除不会申请 Lease，也不会修改节点。节点不存在时也会检查遗留 Lease。LeaseManager 通过 `Acquire(ctx, node)` 获取或续期 Lease，通过 `Release(ctx, nodeName)` 只释放 KNM 自己持有的 Lease。成功后再移除 Finalizer；Finalizer Patch 冲突交给下一轮处理。删除清理不查询或驱逐 Pod、不更新观测 Status，也不会撤销 API Server 已接受的 Eviction。

若删除未完成，请检查 CR、节点、Lease 和控制器日志，不要直接移除 Finalizer 绕过清理。

## 开发与测试

```bash
make generate manifests  # 修改 API 类型或 markers 后执行
make test-unit           # 单元测试
make test-integration    # envtest 集成测试，自动准备所需二进制
make test-race           # 单元测试与 Go Race Detector
make test                # 单元测试与 envtest，生成 cover.out
make test-e2e            # 独立 kind 集群端到端测试
```

| 测试类型 | 测试内容 | 运行依赖 |
| --- | --- | --- |
| 单元测试 | 业务逻辑、异常处理、并发与超时 | Go |
| envtest | Kubernetes API、Reconcile、Watch、Cache、Webhook | Go、envtest |
| E2E | 真实驱逐、PDB、调度、并发维护、Leader 选举与故障切换、滚动重启和 Manager 自身节点维护 | Docker、kind、kubectl、curl |

查看综合测试覆盖率：

```bash
go tool cover -func=cover.out
go tool cover -html=cover.out
```

E2E 各场景共享同一个独立 kind 集群。集群包含 1 个 Control Plane、5 个 Worker，并部署 3 个 KNM Manager 副本。测试通过或失败后都会自动清理集群和临时 kubeconfig。

## 配置与使用限制

每个活跃的 `NodeMaintenance` controller 固定使用 4 个 worker，不同维护请求可以并行协调，同一个请求仍串行。worker 数不限制同时处于维护状态的节点数，请按工作负载可用性安排维护。

每轮驱逐最多并发 5 个 Eviction 请求，单请求超时为 5 秒，15 秒单轮预算覆盖 Pod 查询与过滤、驱逐前 CR 检查和 Eviction。并发上限不是整个 Operator 的全局上限，也不限制同时处于 Terminating 状态的 Pod 数量。预算不足时不保证 Pod 公平获得驱逐机会。

仍有 Pending 或 Terminating Pod、观察到阻塞、耗尽单轮预算，或竞争 Lease 时，5 秒后重新入队；已排空时 60 秒后复查。普通 API 错误交给 WorkQueue 限速重试；节点不存在时等待 Node Watch。Pod Watch 可以提前触发协调，这些间隔不是最小重试间隔。

- 节点维护 Lease 默认位于 `node-coordination` 命名空间，可通过 `LEASE_NAMESPACE` 修改。协作组件必须使用一致的协调协议和命名空间。
- Cordon 与 `NoSchedule` 污点不是强制隔离机制；直接绑定或容忍污点的 Pod 仍可能进入节点，后续由控制器通过 Eviction API 处理，PDB 可能阻止驱逐。
- 正常 DaemonSet Pod 与静态 Pod 的 mirror Pod 不在常规驱逐范围内；允许驱逐使用 `emptyDir` 或没有控制器管理的 Pod，可能导致数据丢失或工作负载无法自动重建。
- 项目不提供严格分布式互斥、控制平面 quorum 校验或多节点维护编排，不应与上游 NMO 同时管理同一集群。

卸载前先删除所有维护 CR，并确认节点调度状态已经恢复，再执行 `make undeploy`。

### 升级前清理旧维护请求

新版 v1beta1 不兼容 `metadata.name` 与 `spec.nodeName` 不一致的旧 CR：Webhook 会拒绝这类 CR 的更新，Controller 也无法按节点名将事件映射到它们。资源名称不能原地修改。

1. 部署新版前，使用旧版 Operator 正常删除这些 CR，等待 Finalizer 清理完成。不要强制移除 Finalizer。
2. 确认节点调度状态已经恢复，再部署新版 Operator 和 CRD。
3. 如仍需维护，按新命名规则重新创建 CR。

## 架构设计

核心组件、事件驱动机制、状态模型、无状态异步驱逐、Lease 协调及一致性边界见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 项目来源与许可证

项目参考并复用了 [medik8s/node-maintenance-operator](https://github.com/medik8s/node-maintenance-operator) 的相关实现，在持续协调、异步驱逐、Lease 续期保护及状态模型等方面进行了调整。

采用 [Apache License 2.0](LICENSE)，保留相关源文件中的上游版权声明。
