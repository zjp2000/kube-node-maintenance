# Kube Node Maintenance（KNM）

KNM 通过 Kubernetes 自定义资源管理节点维护。创建 `NodeMaintenance` 后，控制器限制常规调度，驱逐符合条件的 Pod，并在维护期间持续检查节点。删除该资源后，控制器按维护前的记录恢复调度状态。

适用于操作系统升级、运行时升级和硬件检修。升级、重启及检修由管理员或外部平台执行。

[快速开始](#快速开始) · [故障排查](#故障排查) · [开发与测试](#开发与测试) · [架构设计](ARCHITECTURE.md)

## 核心特性

- **声明式维护**。先保存调度快照再修改节点，借助 Finalizer 在删除时恢复初始调度状态。
- **持续协调**。监听 Node 和 Pod 变化，修复调度约束漂移，处理后续进入节点的 Pod。
- **异步驱逐**。复用 kubectl drain 的过滤逻辑，通过 Eviction API 尊重 PDB，限制请求并发和单轮耗时。
- **多副本部署**。默认部署三个 Manager，选举出的 Leader 负责协调，所有就绪副本提供 Webhook。节点操作另用 Lease 协调。
- **进度可查**。通过 Ready 条件、Pod 清单和 Events 区分等待终止、驱逐受阻与协调异常。

基于 Go、Kubebuilder、controller-runtime 和 client-go 开发，使用 Kustomize 部署。

## 为什么使用 KNM

单次人工排空通常用 `kubectl drain` 即可。若维护窗口持续数小时，平台还需要跟踪进度、处理新进入节点的 Pod，并在操作中断后接续工作。

| 能力 | kubectl drain | KNM |
| --- | --- | --- |
| 管理方式 | 命令式 | 声明式 CR |
| 维护期间新增 Pod / 节点漂移 | 调用方负责检查 | 事件驱动与定期复查 |
| 失败恢复 | 调用方负责重试 | 基于实际状态重新协调 |
| 维护进度 | 命令输出 | Status 与 Events |
| 退出维护 | 调用方恢复节点 | 删除 CR，自动清理 |


## 维护生命周期

```mermaid
flowchart TD
    A[创建维护资源] --> B[限制调度并检查 Pod]
    B --> C{目标 Pod 已全部消失？}
    C -->|否| D[驱逐待处理 Pod 或等待终止]
    D -->|事件或定时复查| B
    C -->|是| E[Ready=True]
    E -->|持续复查| B
    F[任一阶段删除维护资源] --> G[按需恢复调度并清理]
    G --> H[维护资源删除完成]
```

**Ready=True 表示最近一次检查通过。** 节点上仍可有 DaemonSet 和静态 Pod。重启前请再次核验工作负载和节点状态，并保留维护资源直至检修结束。

## 运行示例

以下是同一维护请求在不同时刻的示意输出。PDB 阻塞仅是可能出现的情况。

```console
$ kubectl get nm
NAME                 READY   REASON
maintenance-worker   False   Draining

$ kubectl get nm
NAME                 READY   REASON
maintenance-worker   False   EvictionBlocked

$ kubectl get nm
NAME                 READY   REASON
maintenance-worker   True    MaintenanceActive
```

当驱逐请求返回 HTTP 429 时，可从 `status` 定位相关 Pod。以下节选省略了 UID 和条件时间等字段。

```yaml
status:
  originalScheduling: Uncordoned
  pendingEvictions:
    - namespace: default
      name: api-7d8f9c-x2k9p
  blockedEvictions:
    - namespace: default
      name: api-7d8f9c-x2k9p
  conditions:
    - type: Ready
      status: "False"
      reason: EvictionBlocked
```

同一个 Pod 会同时出现在待驱逐和受阻清单中。已进入删除流程的目标记录在 `terminatingPods`，下一轮确认它消失后才从清单中移除。

## 快速开始

> 项目尚未经过生产环境验证。请使用独立测试集群，避免影响关键组件或业务数据。

### 1. 准备环境

需要 Git、Go 1.26+、Docker、kind、kubectl、make，以及可下载依赖与镜像的网络环境。以下命令使用 Bash。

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

默认部署包含 CRD、RBAC、Manager 和 Validating Webhook。下一步使用服务端 dry-run 检查准入链路。

### 3. 创建维护请求

> **先评估数据与服务风险。** KNM 可能驱逐无控制器的 Pod 和使用 `emptyDir` 的 Pod，导致工作负载无法自动重建或本地数据丢失。确认目标节点上的 KNM、cert-manager 等组件迁移后仍可提供服务。

```bash
kubectl get nodes
kubectl get pods -A -o wide
```

以下命令在同一个 Bash 会话中执行。将 `NODE` 设为测试集群中的 worker 名称。维护资源为集群级，名称必须与目标节点名一致，创建后不能更换目标。旧请求删除完成前无法为同一节点创建新请求。

```bash
NODE=maintenance-worker
cat > maintenance.yaml <<YAML
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: ${NODE}
spec:
  nodeName: ${NODE}
  reason: Operating system upgrade
YAML

kubectl create --dry-run=server -f maintenance.yaml
```

预检成功后再提交请求。使用 `create` 可避免意外更新已有维护资源。

```bash
kubectl create -f maintenance.yaml
kubectl get nm "$NODE"
kubectl wait --for=condition=Ready "nm/$NODE" --timeout=10m
```

### 4. 核验维护状态

```bash
kubectl describe nm "$NODE"
kubectl get nm "$NODE" -o yaml
kubectl get node "$NODE"
kubectl get pods -A --field-selector "spec.nodeName=$NODE"
```

等待超时只会结束本地等待，控制器仍会继续维护。可根据下方的状态表排查，或删除请求取消维护。

### 5. 退出维护

```bash
kubectl delete nm "$NODE" --timeout=5m
kubectl get node "$NODE" -o yaml
```

检查自定义 drain 污点是否已移除。原本已 cordon 的节点会保持不可调度。取消维护无法撤销已被 API Server 接受的驱逐请求。

## 故障排查

| Ready / Reason | 优先检查 |
| --- | --- |
| `True / MaintenanceActive` | 确认节点调度约束及剩余 Pod 符合检修要求 |
| `False / Draining` | 查看待驱逐和终止中清单，检查 Pod 宽限期、Finalizer 和 kubelet |
| `False / EvictionBlocked` | 对照 `kubectl get pdb -A` 检查中断预算，也可能是 API 限流 |
| `False / NodeNotFound` | 检查目标是否已删除，同名节点重建时核对 UID 和调度基线 |
| `Unknown / ReconcileError` | 查看条件消息、事件和日志，核对权限、API 连通性与 Lease 持有者 |
| `Unknown / LeaseLost` | 本轮续期失败，检查续期日志和当前 Lease，无法仅凭该状态判断是否已被接管 |

**预检失败或删除卡住时**，先看报错和资源状态。Webhook 校验创建及更新。删除请求本身不经过该校验，但移除 Finalizer 仍需更新资源。检查证书、CA 注入、Service 端点和 Manager 日志，避免直接移除 Finalizer。

```bash
NS=kube-node-maintenance-system
kubectl -n "$NS" get certificate,svc,endpointslices
kubectl get validatingwebhookconfiguration kube-node-maintenance-validating-webhook-configuration -o yaml
kubectl -n node-coordination get lease "node-$NODE" -o yaml
kubectl -n "$NS" logs -l control-plane=controller-manager --all-containers=true --prefix --tail=100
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

测试覆盖范围与 CI 入口见[测试策略](ARCHITECTURE.md#11-测试策略)。

## 使用限制与卸载

- Cordon 和 `NoSchedule` 限制常规调度。直接绑定、容忍污点或在途调度仍可能使 Pod 进入节点。PDB 可能长期阻塞驱逐。
- Manager 使用软反亲和性，未配置 PDB。KNM 不编排多节点维护，也不校验控制平面 quorum。
- 节点 Lease 默认位于 `node-coordination`，可通过 `LEASE_NAMESPACE` 修改。协作方须使用相同命名空间和协议。Lease 无法保证严格互斥，请勿与上游 NMO 同时管理同一集群。

卸载前用 `kubectl get nm` 确认所有维护请求均已完成清理，核验节点后执行 `make undeploy`。仅在不再需要本次实验集群时执行 `kind delete cluster --name maintenance`。

## 项目来源与许可证

项目参考并复用了 [medik8s/node-maintenance-operator](https://github.com/medik8s/node-maintenance-operator) 的相关实现，在持续协调、异步驱逐、Lease 续期保护及状态模型等方面进行了调整。

采用 [Apache License 2.0](LICENSE)，保留相关源文件中的上游版权声明。
