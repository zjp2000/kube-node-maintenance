# kube-node-maintenance

基于 Kubernetes Operator 模式的声明式节点维护控制器。

通过 `NodeMaintenance` 自定义资源声明节点维护意图，由控制器负责节点调度约束、Pod 驱逐、维护状态跟踪以及退出维护时的节点清理。项目采用 **Event-driven Continuous Node Maintenance（事件驱动的持续节点维护）**：维护请求存在期间，Pod 和 Node 的相关变化主动触发协调，同时每分钟复查一次。

> **项目定位：** 用于 Kubernetes 节点维护机制的学习、开发和隔离测试集群验证，尚未作为生产级节点维护方案验证。请只在测试 worker 节点上操作。

## 应用场景

节点操作系统或内核升级、容器运行时升级、硬件检修和故障排查等操作，通常要求先停止常规工作负载调度，再驱逐可驱逐的 Pod。该项目管理维护前后的 Kubernetes 资源状态，可作为运维平台节点维护流程的基础组件；实际升级、重启和检修仍由外部系统或管理员执行。

## 为什么使用 Operator

`kubectl drain` 已经提供成熟的节点排空能力。本项目复用其驱逐库，将单次命令操作扩展为由 Kubernetes API 管理的维护生命周期。

| 能力 | `kubectl drain`（直接执行） | kube-node-maintenance |
| --- | --- | --- |
| 操作方式 | 命令式执行 | 声明式 CR |
| 维护意图 | 由调用方管理 | 持久化在 `NodeMaintenance` 中 |
| 失败或进程重启 | 由调用方决定是否重试 | 基于实际状态重新协调 |
| 维护期间的状态变化 | 需要外部检查 | Pod / Node 事件触发协调，每分钟复查兜底 |
| 进度与诊断 | 命令输出 | Conditions、待驱逐 Pod、Events |
| 退出维护 | 调用方执行恢复操作 | 删除 CR，触发 Finalizer 清理 |

如果只是对节点执行一次人工排空，直接使用 `kubectl drain` 通常已经足够。Operator 的价值在于持续协调、状态持久化和维护流程集成。

## 核心特性

- **声明式维护与幂等协调**：基于 CR 和节点实际状态执行维护操作，支持重试及控制器重启后的恢复。
- **事件驱动的持续维护**：监听 NodeMaintenance、Pod 和 Node，及时发现新绑定的 Pod，恢复被外部修改的 cordon 和维护污点；使用 `spec.nodeName` Field Index 反向映射维护请求，独立 Predicate 过滤无关更新，经 WorkQueue 合并后统一协调，并保留一分钟周期性兜底。
- **分批 Pod 驱逐**：复用 kubectl drain 的过滤和驱逐能力，控制单批规模与超时，使用 Eviction API 遵守 PDB 约束；不支持 Eviction API 时拒绝降级为直接删除 Pod。
- **节点级 Lease 协调**：提供 Lease 申请、续期和释放机制，续期失败时取消本轮工作 Context，避免继续发起后续维护操作。
- **维护前状态持久化与清理**：首次修改节点前保存原始调度状态，删除 CR 时通过 Finalizer 清理维护污点并恢复已知的原始调度状态。
- **维护状态可观测**：通过 `Ready` Condition、`pendingEvictions` 和 Kubernetes Events 报告维护状态与驱逐异常。
- **准入校验**：通过 Validating Webhook 检查节点是否存在、是否已有维护请求，以及是否修改了目标节点。

## 架构概览

```mermaid
flowchart TB
    User[用户 / 运维平台] -->|创建 / 删除 CR| API[Kubernetes API Server]
    API -->|AdmissionReview| Webhook[Validating Webhook]
    API -->|Watch NodeMaintenance / Pod / Node| Watch[Informer / Cache]
    subgraph Operator[Controller Manager]
        Webhook
        Watch --> Filter[独立 Predicate / Field Index 映射]
        Filter --> Queue[WorkQueue]
        Queue --> RC[NodeMaintenanceReconciler]
        RC -->|一分钟兜底| Queue
        RC --> Node[节点状态与污点同步]
        RC --> DM[DrainManager]
        RC --> LM[LeaseManager]
        RC --> Status[Status / Events]
        DM --> DC[DrainClient / kubectl drain]
    end
    Node -->|Node API| API
    DC -->|Pod List / Eviction API| API
    LM -->|Lease API| API
    Status -->|Status / Event API| API
```

技术栈：Go、Kubebuilder、controller-runtime、client-go、kubectl drain、Kustomize、cert-manager。依赖版本见 [go.mod](go.mod)。

详细的 Reconcile 流程、状态模型、驱逐机制和一致性边界见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 快速开始

### 1. 准备环境

需要 Go 1.26 或更高版本、Docker、kind、kubectl、make，以及用于下载依赖和镜像的网络环境。以下操作以 Bash 和名为 `maintenance` 的独立 kind 集群为例。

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
kubectl get nodes
```

安装 cert-manager（这里使用仓库 E2E 脚本所用的版本）：

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml
kubectl -n cert-manager rollout status deployment/cert-manager --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-webhook --timeout=180s
kubectl -n cert-manager rollout status deployment/cert-manager-cainjector --timeout=180s
```

### 2. 构建并部署 Operator

```bash
git clone https://github.com/zjp2000/kube-node-maintenance.git
cd kube-node-maintenance

make docker-build IMG=kube-node-maintenance:dev
kind load docker-image --name maintenance kube-node-maintenance:dev
make deploy IMG=kube-node-maintenance:dev

kubectl -n kube-node-maintenance-system rollout status \
  deployment/kube-node-maintenance-controller-manager --timeout=180s
```

默认部署包含 CRD、RBAC、Controller Manager、Validating Webhook 和证书配置。若准入请求暂时失败，请检查 webhook、cert-manager 证书与 CA 注入是否已就绪。

### 3. 开始节点维护

先确认目标 worker 节点存在，且 Operator、cert-manager 及测试所需的其他关键组件不会因该节点维护而失去服务能力。记录目标节点原有的调度状态：

```bash
kubectl get nodes
kubectl get pods -A -o wide
kubectl get node maintenance-worker -o yaml
```

创建维护请求（将 `nodeName` 替换为实际测试 worker 名称）：

```yaml
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: worker-maintenance
spec:
  nodeName: maintenance-worker
  reason: Test operating system upgrade
```

将上述清单保存为 `maintenance.yaml`，然后执行：

```bash
kubectl apply -f maintenance.yaml
kubectl get nm
kubectl describe nm worker-maintenance
kubectl wait --for=condition=Ready nm/worker-maintenance --timeout=10m
```

`nm` 是 `NodeMaintenance` 的缩写。仓库也提供了[示例清单](config/samples/nodemaintenance_v1beta1_nodemaintenance.yaml)。

### 4. 查看维护进度

```bash
kubectl get nm worker-maintenance -o yaml
kubectl get pods -A --field-selector spec.nodeName=maintenance-worker
kubectl -n kube-node-maintenance-system logs \
  deployment/kube-node-maintenance-controller-manager
```

`kubectl get nm` 展示 `Ready` 和 `Reason` 两列：

| Ready | 含义 |
| --- | --- |
| `True` | 最近一次协调确认节点已禁止常规调度，且不存在待驱逐 Pod。维护请求仍然有效。 |
| `False` | 已知尚未达到维护目标，例如仍有 Pod 待驱逐或驱逐受阻。 |
| `Unknown` | 当前无法可靠确认维护状态，例如初始化失败或 Lease 续期失败。 |

进一步查看 `status.conditions` 中的 `reason`、`message` 和 `status.pendingEvictions`。待驱逐列表是最近一次可靠确认的剩余 Pod 集合，并不专指 PDB 阻塞的 Pod；列表为空也不一定表示维护就绪。

控制器取得节点维护 Lease 后，根据最新 Node 的 `spec.unschedulable` 记录 `status.originalScheduling`（`Cordoned` 或 `Uncordoned`）。只有快照持久化成功后，才会修改节点或驱逐 Pod。字段缺失表示本次请求尚未修改节点；快照写入后不会被覆盖。

维护就绪后，可以由管理员执行实际检修操作。`Ready=True` 表示最近一次协调确认维护调度约束已设置，且没有需要驱逐的 Pod；它不是维护生命周期的终点，也不表示节点上没有任何 Pod 或后续不会有 Pod 进入。新 Pod 被发现后，即使能够立即驱逐，也会先发布 `Ready=False / Draining` 与待驱逐清单，再执行 Eviction；重新确认排空后恢复为 `Ready=True / MaintenanceActive`。执行影响节点的操作前应再次核验节点和相关工作负载状态。

### 5. 结束维护

```bash
kubectl delete nm worker-maintenance --timeout=5m
kubectl get node maintenance-worker
kubectl get node maintenance-worker -o yaml
```

删除请求触发 Finalizer 清理。原本可调度的节点会恢复为可调度；原本已 cordon 的节点继续保持禁止调度。如果没有原始调度快照，控制器仍会处理 Lease 和 Finalizer，但不修改节点，也不移除任何污点。

若删除长时间未完成，请检查控制器日志、CR、节点和 Lease 状态，不要直接移除 Finalizer 绕过清理。

## 开发与测试

```bash
# 修改 API 类型、RBAC 或 Webhook markers 后重新生成文件
make generate manifests

# 单元测试及 envtest 测试
make test

# 在独立 kind 集群中执行端到端冒烟测试
make test-e2e
```

E2E 测试需要 Docker、kind、kubectl 和 curl，自动创建并清理测试集群，验证准入校验、维护就绪后直接绑定与容忍全部污点的 Pod、uncordon 和维护污点漂移修复、PDB 阻塞与解除后的驱逐重试、正常 DaemonSet 与真实 Static Pod 的豁免，以及退出维护后的调度恢复。事件响应断言使用短于一分钟兜底的超时，轻载环境中以十秒内观察并开始处理事件为测试目标，不构成生产 SLA。当前脚本使用 cert-manager v1.18.2，并将相关镜像地址替换为华为云 SWR 镜像地址；网络或镜像源不可用时需要相应调整。

也可使用已构建的本地镜像：

```bash
make test-e2e IMG=kube-node-maintenance:dev
```

## 项目结构

```text
api/v1beta1/          CRD API 类型与 Status 模型
cmd/                 Controller Manager 启动入口
internal/controller/ Reconcile、节点管理、驱逐、Lease 协调与 Status 同步
internal/webhook/    Validating Webhook
pkg/lease/           Lease 的底层申请、续期与读取逻辑
pkg/utils/           Kubernetes Events 等辅助功能
config/              CRD、RBAC、部署、证书与示例配置
test/e2e/            kind 端到端测试
```

## 配置与使用限制

- 节点维护 Lease 默认位于 `node-coordination` 命名空间，可通过 `LEASE_NAMESPACE` 覆盖。需要协作的组件必须采用一致的协调协议及命名空间；不要与上游 NMO 同时管理同一集群。
- 默认允许驱逐使用 `emptyDir` 或没有控制器管理的 Pod，可能造成数据丢失或工作负载不再重建；DaemonSet Pod 和静态 Pod 的 mirror Pod 不在正常驱逐范围内。
- Cordon 和 `NoSchedule` 污点不提供强制安全隔离保证；直接指定 `spec.nodeName`、Binding API 绑定、容忍全部维护污点或进入维护前已在途的调度都可能使 Pod 短暂运行。事件触发后仍通过 Eviction API 收敛，PDB 可能让这些 Pod 长时间无法驱逐。
- 事件处理与周期性检查共用 WorkQueue；正在执行的驱逐批次不能被新事件立即中断，单批超时为五分钟，因此事件驱动降低观察延迟，但不保证实时响应。
- 不监听 PDB；阻塞解除后由现有驱逐重试发现。不新增 Pod 准入拦截、NoExecute 或绕过 PDB 的 DELETE。
- Webhook 不检查控制平面节点的 etcd quorum，也不提供原子性的维护请求唯一性约束。仅在隔离测试 worker 上使用。
- 不负责实际节点升级、重启、故障修复、跨节点维护编排或生产级高可用保障。

### 升级与卸载

本次事件驱动改造不修改现有 `v1beta1` Status Schema，也不增加 RBAC 权限。对于仍使用历史 Status Schema 的版本，项目不提供数据迁移：必须先用旧控制器正常清理所有维护请求并确认节点调度状态已恢复，再停止旧控制器、更新 CRD（`make install`）并部署新控制器。不要让新旧控制器同时运行，也不要将历史 Schema 的维护请求交给新版接管。

卸载前必须确认所有维护请求均已删除、节点调度状态符合预期：

```bash
make undeploy
```

若整个 kind 集群不再需要，可直接销毁测试集群（会删除其中所有资源）：

```bash
kind delete cluster --name maintenance
```

## 项目来源与许可证

项目参考 [medik8s/node-maintenance-operator](https://github.com/medik8s/node-maintenance-operator) 的节点维护实现，并在当前代码中对控制器流程、分批驱逐、Lease 生命周期和状态模型进行了调整。

项目采用 [Apache License 2.0](LICENSE)，保留相关源文件中的上游版权声明。
