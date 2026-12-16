# 架构设计

NodeMaintenance Operator 将节点维护建模为一个持续存在的期望状态，而不是一次性的 drain 操作。只要维护 CR 存在，控制器就持续同步节点调度约束，并尽可能排空符合驱逐规则的 Pod；删除 CR 时执行清理。

部署与使用方式见 [README.md](README.md)。

## 1. 整体架构

```mermaid
flowchart TB
    User[用户 / 运维平台] -->|创建或删除 CR| API[Kubernetes API Server]
    API -->|AdmissionReview| WH
    API -->|List / Watch| Cache
    subgraph Manager[Controller Manager]
        WH[Validating Webhook]
        Cache[Informer / Cache] --> Pred[Predicate]
        Pred -->|CR 自身事件| Q[WorkQueue]
        Pred -->|Pod / Node 事件| Mapper[Event Mapper]
        Mapper -->|按节点名 Get CR| Cache
        Mapper --> Q
        Q --> RC[NodeMaintenanceReconciler]
        RC -->|定时重试 / 复查| Q
        RC --> NM[节点调度状态管理]
        RC --> DM[DrainManager]
        RC --> LM[LeaseManager]
        RC --> ST[Status / Finalizer / Events]
        DM --> DC[client-go / kubectl drain 过滤]
    end
    WH -->|APIReader / Node Get| API
    NM -->|Node Patch| API
    DC -->|Pod List / Eviction| API
    LM -->|Lease API| API
    ST -->|CR / Status / Event API| API
```

| 组件 | 职责 | 源码 |
| --- | --- | --- |
| Controller Manager | 注册 Controller、Webhook、Scheme 及运行服务 | [cmd/main.go](cmd/main.go) |
| Reconciler | 协调维护生命周期、节点状态与清理 | [nodemaintenance_controller.go](internal/controller/nodemaintenance_controller.go) |
| Watch | 事件过滤与按节点名映射维护请求 | [watch.go](internal/controller/watch.go) |
| DrainManager | 单轮异步驱逐、结果确认与错误观测 | [drain_manager.go](internal/controller/drain_manager.go) |
| Lease 协调 | 申请、续期、取消与释放 | [lease.go](internal/controller/lease.go)、[pkg/lease](pkg/lease) |
| Status 管理 | 维护前快照、观测结果与状态同步 | [status.go](internal/controller/status.go) |
| Validating Webhook | 校验名称一致、创建时目标节点存在及目标节点不可变 | [internal/webhook/v1beta1](internal/webhook/v1beta1) |

Controller 通过 Manager Cache 获取 CR 及完成事件映射；发现 CR 正在删除时，通过 APIReader 重新读取 CR。维护流程使用 client-go 直接读取目标 Node 和待驱逐 Pod，LeaseManager 使用独立的非缓存 Client。事件仅用于提示状态可能发生变化，实际维护操作以重新读取的资源状态为依据。

Webhook 校验 CREATE / UPDATE 请求，不拦截 DELETE。创建时先校验 `spec.nodeName` 非空且等于 `metadata.name`，再通过 `APIReader` 携带准入请求的 Context 直接向 API Server 查询 Node。更新时检查名称约束并禁止修改 `spec.nodeName`，不查询 Node，因此即使节点已删除，仍可更新 CR 或清理 Finalizer。

CR 的唯一性由 API Server 保证，而不是由 Webhook 查询其他 CR 保证：同一节点的并发创建使用同一资源名称，最多一个成功，其他请求返回 `AlreadyExists`。Finalizer 尚未清理时，删除中的 CR 仍占用该名称。

## 2. API 与状态模型

`NodeMaintenance` 是集群级资源，API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`，简称 `nm`。

### 2.1 Spec

| 字段 | 含义 |
| --- | --- |
| `spec.nodeName` | 目标节点，必须等于 `metadata.name`，创建后不可修改 |
| `spec.reason` | 可选的维护原因 |

### 2.2 Status

状态模型将恢复所需的持久化信息与当前观测结果分离，不使用线性 Phase 状态机。

| 字段 | 含义 |
| --- | --- |
| `originalScheduling` | 首次修改节点前持久化的调度状态：`Cordoned` 或 `Uncordoned` |
| `pendingEvictions` | 最近可信清单中尚未进入删除流程的驱逐目标 |
| `terminatingPods` | 最近可信清单中已进入删除流程但仍存在的驱逐目标 |
| `blockedEvictions` | 本轮 Eviction 被 API 拒绝且仍在待驱逐清单中的 Pod |
| `conditions` | 维护目标的观测结果，当前使用 Ready Condition |

`originalScheduling` 在单个 CR 生命周期内只采集一次。字段缺失表示本次请求尚未持久化快照，也未执行节点修改；字段非空表示节点可能已经被修改，即使控制器可能在写入快照后立即退出。

三份清单按 namespace/name/UID 稳定排序，UID 区分同名重建的 Pod。观测失败时保留最近一次可信的 Pending 和 Terminating 清单，避免将未知误判为空。Blocked 每轮重新计算；未列出的 Pod 不一定已解除阻塞，也可能是本轮没有尝试。

### 2.3 Ready Condition

Ready 描述维护目标是否在最近一次协调中得到确认，而不是任务是否永久完成。

```mermaid
stateDiagram-v2
    [*] --> Unknown: 初始化
    Unknown --> False: 确认未达到目标
    Unknown --> True: 确认排空
    False --> True: 确认排空
    True --> False: 发现待驱逐 Pod 或节点缺失
    False --> Unknown: 观测失败或 LeaseLost
    True --> Unknown: 观测失败或 LeaseLost
```

| Reason | Ready | 含义 |
| --- | --- | --- |
| Initializing | Unknown | 正在初始化维护状态 |
| Draining | False | 仍有待驱逐或正在终止的目标 Pod |
| EvictionBlocked | False | 本轮观察到仍处于 Pending 的 Pod 的 Eviction 被 API 拒绝 |
| DrainError | False / Unknown | 驱逐请求出错且目标仍处于 Pending，或 Pod List／派发前置检查失败 |
| MaintenanceActive | True | 维护调度约束已设置，且待驱逐和正在终止的目标均已消失 |
| NodeNotFound | False | 确认目标节点不存在 |
| ReconcileError | Unknown | 其他协调操作失败 |
| LeaseLost | Unknown | Lease 续期失败 |

关键状态约束：只有可靠观测才能替换待驱逐清单；Ready=True 后发现新的待驱逐 Pod，必须先发布 `False / Draining` 再驱逐；Lease 续期失败优先于本轮尚未提交的排空结果。Status 无变化时不重复写入，并通过 Status 子资源及严格字段校验持久化。

Ready=True 不代表节点完全无 Pod、Lease 当前仍归本控制器所有，或节点已实现强制隔离。

## 3. 事件驱动与 Reconcile

### 3.1 Watch 与事件映射

Controller 监听三个资源，各自使用独立 Predicate 过滤无关事件：

| 事件源 | 关注的变化 |
| --- | --- |
| NodeMaintenance | 创建、删除、Spec 代次变化、删除标记及自身 Finalizer 被移除 |
| Pod | 已绑定 Pod 的创建、删除；新旧至少一方已绑定时，关注绑定节点、UID、DeletionTimestamp、OwnerReferences、Mirror 注解是否存在及终态属性变化 |
| Node | 创建、删除、UID 变化、删除标记、cordon 与维护污点漂移 |

普通 CR Status 和 Node Status 更新不会触发协调。Pod 更新仅包含 Mirror 注解值、容器状态、Readiness、Pod IP 或无关元数据变化时，也不会触发协调。

Pod / Node 事件通过 Manager Cache 按节点名直接 Get 同名维护 CR，使用资源主键，不遍历维护请求。CR 不存在或正在删除时不入队；删除流程仍由 CR 自身事件及重试推进。缓存可能暂时查不到刚创建的 CR，但 Controller 也监听 CR 自身的 CREATE 事件。

事件处理器只负责过滤和入队，不执行驱逐或申请 Lease。Pod 是否需要驱逐仍由 kubectl drain 的过滤逻辑决定。

### 3.2 WorkQueue 与重试

`NodeMaintenance` controller 固定使用 4 个 worker，不同 CR 可以并行 Reconcile。WorkQueue 合并重复 Key，同一 CR 正在执行 Reconcile 时收到新事件，会在当前处理结束后再次协调，而非并发处理同一 Key。worker 数限制的是同时执行的 Reconcile 数，不限制同时处于维护状态的节点数。

| 场景 | 后续处理 |
| --- | --- |
| Lease 被其他有效持有者占用，或创建时返回 AlreadyExists | 5 秒后重新申请并检查持有者，不阻塞 Worker 等待 |
| Node Taints、Cordon 或 CR Finalizer Patch 冲突 | 本轮使用 `RetryOnConflict(DefaultRetry)` 有限重试；耗尽后返回 error |
| Status（含原始调度快照）更新、Lease 更新或删除冲突 | 返回 error，由下一轮 Reconcile 重新读取并判断 |
| 存在 Pending Pod（包括请求失败、被拒绝或预算耗尽） | 5 秒后推进下一轮 |
| 只剩 Terminating Pod | 10 秒后复查 |
| Pod List 或派发前置检查失败 | 5 秒后重试 |
| 维护就绪 | 1 分钟后复查 |
| 其他协调错误、Lease 续期失败 | 返回 error，WorkQueue 限速重试 |
| 非删除流程确认 Node 不存在 | 报告 NodeNotFound，不主动重试；Node Create 事件可重新触发 |

`RequeueAfter` 是延迟入队，不是最小重试间隔。Pod Watch 可以更早触发协调并重试仍处于 Pending 的 Pod，但不会取消已经运行的 Reconcile。

## 4. 节点维护生命周期

```mermaid
flowchart TD
    A[读取 NodeMaintenance] --> B{正在删除?}
    B -->|否| C[初始化并持久化 Status / 读取 Node]
    C --> P[确保 Finalizer 已持久化]
    P --> D[申请 Lease]
    D --> E{获得 Lease?}
    E -->|被占用| R[定时重试]
    E -->|是| F[续期保护 / 重新读取 Node 并校验 UID]
    F --> G[持久化原始调度状态]
    G --> H[同步 Taint 与 Cordon]
    H --> I[观测与分类 / 提交有限 Eviction / 再观测]
    I --> J{确认排空?}
    J -->|是| K[Ready=True / 定期复查]
    J -->|否| L[更新 Status / 重试]
    B -->|是| M[执行删除清理]
    R --> A
    K --> A
    L --> A
```

图中省略了 API 错误及 Node 不存在等提前返回分支。

### 4.1 进入维护

1. 初始化并持久化 Ready Condition，然后读取 Node。初始化失败或读取不到 Node 时不添加 Finalizer。
2. 使用带 ResourceVersion 的 Patch 确保 Finalizer 已持久化，成功后才申请 Lease。获得 Lease 后启动续期保护，再次读取 Node 并校验 UID，防止申请期间节点被替换。
3. 若尚未持久化 `originalScheduling`，记录最新 Node 的 `spec.unschedulable`。快照写入失败时中止本轮节点操作。
4. 同步 `node.kubernetes.io/unschedulable:NoSchedule` 和 `nodemaintenance.zjp2000.github.io/drain:NoSchedule` 污点，再设置 `spec.unschedulable=true`。
5. 在 Lease Work Context 下观测 Pod，以有限并发提交 Eviction；按实际清单更新 Status 并安排后续协调。

快照必须先于节点修改持久化，否则控制器在 cordon 后重启，可能无法区分节点原本的调度状态。
Node 和 Finalizer 的每次 Patch 尝试都通过 APIReader 直读资源，校验 UID，再根据最新内容构造带 ResourceVersion 的乐观锁 Patch。Node 操作始终使用 Lease 保护的 `workCtx`；Finalizer 还要求 Generation、Status 和删除状态满足本轮操作前提，否则返回错误，由下一轮重新判断。

### 4.2 持续维护

Ready=True 后，CR 仍然存在，控制器继续监听 Pod 与 Node 事件并定期复查。每轮重新确认 Lease、同步调度约束并检查待驱逐 Pod。

若重新发现驱逐目标，先发布 `Ready=False / Draining` 与清单，再处理可以驱逐的 Pod；该 Status 写入失败时不派发驱逐请求。再次确认排空后恢复为 True。

Cordon 与 NoSchedule 不能阻止所有 Pod 进入节点。直接指定 `spec.nodeName`、Binding API、容忍相关污点及在途调度均可能绕过常规调度约束。因此该机制提供持续维护与最终收敛尝试，而非实时、强制的安全隔离。

### 4.3 退出维护

删除带 Finalizer 的 CR 时，API Server 设置 `deletionTimestamp`。控制器重新读取 CR，只有 UID 与缓存对象一致且仍有 `foregroundDeleteNodeMaintenance` Finalizer 时才清理。

```mermaid
flowchart TD
    A[发现 deletionTimestamp / 直接读取 CR] --> B{UID 一致且存在自身 Finalizer?}
    B -->|否| Z[返回]
    B -->|是| S{OriginalScheduling 非空?}
    S -->|否| H[检查并释放自身持有的遗留 Lease]
    S -->|是| C{Node 存在?}
    C -->|否| H
    C -->|是| D[申请 Lease 并启动续期保护]
    D -->|被占用| R[保留 Finalizer / 重试]
    D -->|成功| E[按快照清理节点]
    E --> F[结束续期保护 / 完成 Status 同步]
    F --> H
    H --> I[移除自身 Finalizer]
```

节点恢复规则如下：

| 原始调度状态 | `spec.unschedulable` | 标准 unschedulable 污点 | 自定义 drain 污点 |
| --- | --- | --- | --- |
| Uncordoned | 恢复为 false | 移除 | 移除 |
| Cordoned | 保持或恢复为 true | 不主动移除 | 移除 |
| 缺失 | 不修改 | 不修改 | 不修改 |

原本可调度的节点先 uncordon，再移除对应污点，以避免节点控制器重新添加标准污点。其他非目标污点不受影响。

没有快照时，不查询或修改 Node，不申请或续期 Lease，只处理可能遗留的 KNM Lease。快照非空且 Node 存在时，先取得 Lease 才能清理；非法的非空值不会按缺失处理。Node 不存在时直接处理遗留 Lease。清理、释放或 Finalizer 更新失败时保留 CR 并重试。删除事件不会立即取消已经运行的 Reconcile。每轮派发前通过 APIReader 直读 CR，发现 UID 变化、删除或 Finalizer 丢失时停止派发；直读与提交请求之间仍有竞争窗口。已被 API Server 接受的 Eviction 不可撤回。

## 5. Pod 驱逐机制

### 5.1 无状态异步驱逐

KNM 使用无状态、有限并发的异步驱逐机制。每次 Reconcile 根据 API Server 中的实际 Pod 状态，对尚未进入终止状态的目标 Pod 发送 Eviction 请求。请求返回后不等待 Pod 彻底删除，而是通过 Pod Watch 和周期性 Reconcile 观察删除结果，持续推进节点维护流程。驱逐过程受到并发数量、单个请求超时和单轮时间预算的限制，不维护跨 Reconcile 的驱逐调度状态。

DrainManager 仅复用 kubectl drain 的 Pod 过滤：正常 DaemonSet Pod 和 mirror Pod 仍受豁免，无控制器、孤立 DaemonSet 及使用 emptyDir 的 Pod 按原规则处理。长期 Terminating 不会被按时间跳过。

| 配置 | 默认值 |
| --- | --- |
| 每轮最多并发 Eviction 请求 | 5 |
| 单次 Eviction 请求超时 | 5 秒 |
| 驱逐阶段总预算 | 15 秒，其中 3 秒预留给最终观测 |

所有 Pending Pod 均可参与本轮驱逐，不保证在预算内公平获得驱逐机会。并发上限只针对本轮 Eviction 请求，不是整个 Operator 的全局上限，也不限制同时处于 Terminating 状态的 Pod 数量。

每轮驱逐 Context 从 Lease Work Context 派生，单个请求再设超时；取消或预算耗尽时停止派发并等待已启动的请求退出。最终 Pod List 使用剩余预算；未派发请求时复用初始观测。预算仅覆盖驱逐阶段，不是整个 Reconcile 的硬性上限，也不包含跨轮的 Pod 优雅终止时间。

### 5.2 Eviction API 与 PDB

直接调用 `policy/v1` Eviction，携带 UID 前置条件，保留 Pod 的优雅终止语义。API 不可用时报告错误，不降级成 Pod DELETE，不移除 Pod Finalizer。接受请求并不代表 Pod 已删除；只有完整观测确认目标全部消失后才标记 Ready。

PDB 拒绝和 API 限流都可能返回 HTTP 429，因此不是每条 `EvictionBlocked` 都来自 PDB。本轮的拒绝和其他错误只关联到最近可信清单里仍处于 Pending、且 UID 一致的 Pod。不监听 PDB，后续由 Watch 或定时协调重试。Lease 的申请、续约与释放时机不变。

## 6. Lease 协调机制

节点维护 Lease 用于协调遵循同一协议的节点操作组件，与 Controller Manager 的 Leader Election 相互独立。Leader Election 管理 Manager 实例，节点维护 Lease 管理目标节点的协作式操作权限。

### 6.1 Lease 申请

| 参数 | 当前值 |
| --- | --- |
| 命名空间 | `node-coordination`（支持 `LEASE_NAMESPACE`） |
| 名称 | `node-<节点名>` |
| HolderIdentity | `node-maintenance` |
| 有效期 | 1 小时 |
| 申请及单次续期超时 | 10 秒 |
| 竞争重试间隔 | 5 秒 |
| 续期间隔 | 10 分钟 |

LeaseManager 根据 HolderIdentity、RenewTime 和 LeaseDurationSeconds 判断持有关系。不存在时创建，自己持有时按需续期，其他持有者过期后尝试接管；被其他有效持有者占用时返回 `AlreadyHeldError`。申请时遇到 Lease 创建竞争（`AlreadyExists`）也不视为获得 Lease；续期时遇到该错误则取消本轮工作。只有初始化 Lease Namespace 时将 `AlreadyExists` 视为成功。

### 6.2 Lease 续期与 Context 取消

```mermaid
sequenceDiagram
    participant R as Reconcile
    participant L as LeaseManager
    participant G as 续期 goroutine
    participant A as Kubernetes API
    R->>L: 申请 Lease
    L-->>R: 成功
    R->>R: 创建 workCtx
    par 维护操作
        R->>A: Node / Pod / Eviction（workCtx 或子 Context）
    and 续期保护
        loop 每 10 分钟（本轮仍在运行时）
            G->>L: RequestLease
            alt 续期失败
                G->>G: 记录错误并 cancel(workCtx)
            else 续期成功
                L-->>G: 成功
            end
        end
    end
    R->>G: cancel 并等待退出
    G-->>R: done / renewErr
    R->>R: 使用原始 Context 同步 Status
```

`runWithLeaseRenewal` 为本轮受保护操作创建 `workCtx` 并启动续期 goroutine。续期失败时取消该 Context，节点读写、Pod 查询及 Eviction 请求停止或返回错误；已经被 API Server 接受的请求无法撤销。

本轮退出时主动取消 Context 并等待 goroutine 结束，避免续期任务泄漏及错误读取竞态。续期错误优先返回，原始 Reconcile Context 有效时记录 `Unknown / LeaseLost`，后续重新申请 Lease。

原始调度快照使用 workCtx 持久化；普通观测 Status 使用原始 Reconcile Context。正常维护轮次结束时不释放 Lease，下一轮重新确认所有权；续期 goroutine 仅保护当前轮次，不跨 Reconcile 驻留。

### 6.3 Lease 释放

退出维护时，在完成必要的节点清理并停止续期后检查 Lease。Lease 不存在、没有持有者或属于其他控制器时，不删除也不接管，即使它已过期。属于 KNM 时使用 UID 和 ResourceVersion 前置条件删除，防止读取后 Lease 被替换或接管时误删；冲突时保留 Finalizer 并重试。

Lease 使用固定的 `node-maintenance` HolderIdentity，不区分 CR UID。此模型依赖同节点单一维护请求、其他控制器不复用该身份，以及多副本 KNM 通过 Leader Election 保持单活。

## 7. 一致性与设计权衡

系统通过持久化意图、幂等操作、乐观并发控制与重复观测逐步收敛，而不是对跨资源操作提供原子事务或失败回滚。

| 设计机制 | 保证与边界 |
| --- | --- |
| 原始调度快照 + Finalizer | 支持控制器重启后的清理，但不保存完整 Node 状态或外部维护意图；强制移除 Finalizer 会绕过清理 |
| Node UID 校验 | 检测申请 Lease 期间节点替换；不持久化 UID，同名节点跨轮次重建时不能保证恢复基线仍适用 |
| 乐观锁 / Lease 删除前置条件 | 避免基于过期版本覆盖或误删资源，不提供跨资源事务 |
| CR 名称约束 + API Server | 正常准入条件下，每个节点名最多对应一个维护 CR，不等于节点操作互斥 |
| Webhook APIReader | 不依赖本地 Informer Cache；Node 存在性校验与 CR 创建不是跨资源事务，Node 仍可能在校验后被删除 |
| Controller Cache Get | 按主键查找维护 CR，缓存具有最终一致性 |
| 节点 Lease | 协调遵循同一协议的组件，不约束外部操作，也不提供严格分布式互斥 |
| 事件驱动 + 定期复查 | 提高发现状态变化的效率，但受缓存、队列和当前有界驱逐轮次影响，不保证实时响应 |
| 有限并发异步驱逐 + Eviction API | 遵守 PDB；PDB 可能长期阻塞驱逐，不保证维护一定完成或应用始终可用 |

项目不负责实际节点检修、控制平面 quorum 安全、多节点维护编排或生产级强制隔离。

## 8. 测试策略

| 层级 | 验证内容 |
| --- | --- |
| 单元测试 | Predicate、事件映射、驱逐结果、Status、Lease 与 Context 取消 |
| envtest | API Server / etcd 环境中的准入与并发创建唯一性、Watch、Binding、节点漂移、状态更新及删除流程 |
| kind E2E | 真实集群中的维护生命周期、PDB 阻塞与恢复、Pod 驱逐豁免、准入校验与节点恢复 |

测试入口：`make test`、`make test-e2e`。相关代码见 [internal/controller](internal/controller)、[internal/webhook/v1beta1](internal/webhook/v1beta1) 和 [test/e2e](test/e2e)。envtest 不包含真实 kubelet 和 scheduler；现有测试不构成生产级可用性或性能认证。
