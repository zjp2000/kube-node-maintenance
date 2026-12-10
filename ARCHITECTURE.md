# kube-node-maintenance 架构设计

本文介绍 NodeMaintenance Operator 当前实现的组件职责、维护生命周期、驱逐机制、Lease 协调和状态一致性边界。部署和操作方式见 [README.md](README.md)。

## 1. 设计目标与边界

节点维护不是单纯执行一次 drain，而是一个持续存在的期望状态：维护请求存在期间，节点应保持禁止常规调度，控制器应尽可能排空符合驱逐规则的 Pod；请求删除时，应清理维护设置并恢复已知的原始调度状态。

| 设计目标 | 实现机制 |
| --- | --- |
| 声明式管理 | 集群级 NodeMaintenance CR |
| 幂等协调与恢复 | Reconcile 基于实际状态执行，关键状态持久化 |
| 尊重工作负载中断约束 | kubectl drain 库、Eviction API、PDB |
| 控制单次执行规模 | 分批驱逐、Context 超时、非阻塞重试 |
| 节点级操作协调 | Kubernetes Lease 与工作 Context |
| 可观测性 | Conditions、待驱逐 Pod 列表、Events |
| 退出维护时清理 | Finalizer、原始调度状态快照 |

非目标包括实际节点升级、重启、自动故障修复、etcd quorum 校验、多节点维护编排、严格分布式互斥与生产环境安全保证。

## 2. 整体架构

```mermaid
flowchart TB
    User[用户 / 运维系统] -->|NodeMaintenance CR| API[Kubernetes API Server]
    API -->|AdmissionReview| WH
    API -->|List / Watch| Cache
    subgraph Manager[Controller Manager]
        WH[Validating Webhook]
        Cache[Informer / Cache] --> Q[WorkQueue]
        Q --> RC[NodeMaintenanceReconciler]
        RC --> NS[Node Taint / Cordon]
        RC --> DM[DrainManager]
        RC --> LC[Lease 协调与续期]
        RC --> ST[Status / Events / Finalizer]
        DM --> DC[DrainClient + kubectl drain.Helper]
        LC --> LM[LeaseManager]
    end
    WH -->|查询 Node / CR| Cache
    NS -->|Node Patch| API
    DC -->|List / Discovery / Eviction| API
    LM -->|独立 Client / Lease API| API
    ST -->|CR / Status / Event API| API
```

### 组件职责

| 组件 | 主要职责 | 源码 |
| --- | --- | --- |
| Controller Manager | 注册 Scheme、Controller、Webhook、健康检查和指标服务 | [cmd/main.go](cmd/main.go) |
| NodeMaintenanceReconciler | 协调维护、清理和重试，组织各组件调用 | [nodemaintenance_controller.go](internal/controller/nodemaintenance_controller.go) |
| 节点管理 | 同步 `spec.unschedulable` 和维护污点 | [taint.go](internal/controller/taint.go)、Controller |
| DrainManager | 获取待驱逐 Pod、排序、分批驱逐、确认结果 | [drain_manager.go](internal/controller/drain_manager.go) |
| DrainClient | 驱逐 API discovery 的 Context 适配、禁止 DELETE 降级、捕获驱逐错误 | [drain_client.go](internal/controller/drain_client.go) |
| Lease 协调层 | 申请超时、续期 goroutine、取消和释放 | [lease.go](internal/controller/lease.go) |
| LeaseManager | 创建、读取、续期和过期 Lease 接管 | [pkg/lease/manager.go](pkg/lease/manager.go) |
| Status 管理 | 状态初始化、观察结果映射、Status 写入和 Events | [status.go](internal/controller/status.go) |
| Validating Webhook | 校验创建和更新维护请求 | [nodemaintenance_webhook.go](internal/webhook/v1beta1/nodemaintenance_webhook.go) |

Controller 直接 Watch `NodeMaintenance`，并未为 Node、Pod 或 PDB 注册专用的 Reconcile 事件源。Webhook 通过 Manager Client 查询资源；维护流程使用 client-go 直接读取目标 Node 和待驱逐 Pod，LeaseManager 使用独立的非缓存 Client。节点和 Pod 的后续变化主要通过 Reconcile 的定时检查发现。

## 3. API 与状态模型

`NodeMaintenance` 为集群级自定义资源，API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`，简称 `nm`。API 类型见 [nodemaintenance_types.go](api/v1beta1/nodemaintenance_types.go)。

### 3.1 Spec 与元数据

| 字段 | 说明 |
| --- | --- |
| `spec.nodeName` | 必填，目标节点名称；创建后不可修改 |
| `spec.reason` | 可选，维护原因，仅用于记录意图 |
| `metadata.finalizers` | `foregroundDeleteNodeMaintenance` 保证删除前执行清理 |
| `metadata.deletionTimestamp` | 标识删除流程，退出维护不需要额外的 Phase |

### 3.2 Status

当前设计不使用线性的 Phase 状态机，而将恢复所需的持久化信息与当前观测结果分离：

| 字段 | 语义 |
| --- | --- |
| `status.originalScheduling` | 首次修改节点前的调度状态快照，用于清理时恢复 |
| `status.pendingEvictions` | 最近一次可靠确认的剩余待驱逐 Pod 集合 |
| `status.conditions` | 当前维护目标的观测结果，目前使用 `Ready` Condition |

`originalScheduling` 的合法值为 `Pending`、`Cordoned` 和 `Uncordoned`；历史请求可能缺少该字段。`Pending` 表示尚未在取得 Lease 后采集快照，不代表原始节点不可调度或可调度。

`pendingEvictions` 的每个元素由 `namespace`、`name` 组成，使用复合键的 list-map 表示。它不是驱逐历史，也不是专门的 PDB 阻塞列表。`conditions` 以 `type` 为 list-map 键。

以下为 PDB 阻塞时的**示意** Status（具体错误消息、时间和 Generation 由实际运行决定）：

```yaml
status:
  originalScheduling: Uncordoned
  pendingEvictions:
    - namespace: default
      name: example-pod
  conditions:
    - type: Ready
      status: "False"
      reason: EvictionBlocked
      message: "cannot evict pod default/example-pod: Cannot evict pod as it would violate the pod's disruption budget."
      observedGeneration: 1
      lastTransitionTime: "2026-01-01T00:00:00Z"
```

### 3.3 Ready Condition

`Ready=True` 是最近一次成功协调的观测结论，不代表 CR 生命周期结束，也不是实时健康保证。`False` 表示已知尚未达到目标；`Unknown` 表示无法可靠确认。

```mermaid
stateDiagram-v2
    [*] --> Unknown: 初始化
    Unknown --> False: 确认未达到目标
    Unknown --> True: 确认排空完成
    False --> True: 确认排空完成
    True --> False: 发现待驱逐 Pod / 节点不存在
    False --> Unknown: 观测失败 / LeaseLost
    True --> Unknown: 观测失败 / LeaseLost
```

| Reason | Ready | 触发条件 |
| --- | --- | --- |
| `Initializing` | Unknown | 初始待驱逐清单已记录，尚未完成首次维护 |
| `InitializationFailed` | Unknown | 初始待驱逐清单获取失败 |
| `Draining` | False | 有已确认的剩余 Pod，未出现驱逐错误 |
| `EvictionBlocked` | False | 剩余 Pod 中存在被 Eviction API 拒绝的请求（例如 PDB、限流或其他符合条件的 4xx 错误） |
| `DrainError` | False / Unknown | 排空失败；确认仍有 Pod 时为 False，否则为 Unknown |
| `MaintenanceActive` | True | 节点隔离成功，本轮确认待驱逐集合为空 |
| `NodeNotFound` | False | 确认目标节点不存在 |
| `ReconcileError` | Unknown | 其他协调操作失败，例如 Lease API 或节点更新错误 |
| `LeaseLost` | Unknown | Lease 续期失败，取消本轮维护操作 |

Condition 的 `observedGeneration` 记录相应 CR 代次，`lastTransitionTime` 仅在 Condition Status 改变时更新。Reason 或 Message 改变不一定改变该时间。

Status 更新遵循以下规则：

- 只有 `DrainResult.PendingKnown=true` 才以本轮结果替换待驱逐列表；观测失败时保留上一轮有效清单。
- 只有本轮确认排空完成且列表为空才能将 Ready 设为 True。
- Lease 续期失败优先于本轮尚未提交的排空结果，不会据此写入新的 Ready=True。
- Lease 竞争直接返回定时重试，保留已有 Condition（首次初始化可能已写入 Status）。因此 Ready 不能被当作 Lease 当前所有权的实时证明。
- Status 发生变化才调用 Status 子资源更新，并使用严格字段校验，避免旧 CRD 静默丢弃新的状态字段。

## 4. Controller 与 Reconcile 机制

### 4.1 触发与重试

`SetupWithManager` 注册 `NodeMaintenance` 事件源。Update Predicate 允许 Generation 变化、DeletionTimestamp 变化以及本控制器 Finalizer 被移除的更新进入队列；普通 Status 更新和自身添加 Finalizer 不触发额外的即时协调，避免打乱计划中的批次重试。

| 场景 | 调度方式 |
| --- | --- |
| Lease 被其他有效持有者占用 | `RequeueAfter: 5s` |
| 一批驱逐后仍有剩余 Pod，且无错误 | `RequeueAfter: 1s` |
| 初始清单或排空失败 | `RequeueAfter: 5s` |
| 已确认维护就绪 | `RequeueAfter: 1min` |
| 其他 API 错误、Lease 续期失败、Status 更新失败 | 返回 error，由 WorkQueue 限速重试 |
| 非删除流程确认 Node 不存在 | 记录 `NodeNotFound`，本轮不主动安排重试 |

`RequeueAfter` 不会让 Worker 在重试间隔内阻塞；但单次驱逐批次仍在 Reconcile 内同步等待。上述时间为计划间隔，实际执行时间受队列、API 和控制器运行状态影响。

### 4.2 核心调用关系

```text
Reconcile
├── Get(NodeMaintenance)
├── syncFinalizer(true) / 检查删除分支
├── createDrainer
├── initMaintenanceStatus + syncStatus（非删除分支）
├── Get(Node)
├── acquireLease
├── runWithLeaseRenewal
│   ├── 重新 Get(Node)，检查 UID
│   ├── reconcileMaintenance（非删除分支）
│   │   ├── 保存原始调度快照（syncStatus）
│   │   ├── syncTaints
│   │   ├── syncCordon
│   │   └── reconcileDrain
│   │       └── DrainManager.drainNextBatch
│   └── clearNodeMaintenance（删除分支）
├── finish（应用观测结果与同步 Status）
└── finishDeletion（删除分支）
    ├── releaseLease
    └── syncFinalizer(false)
```

上图省略早返回分支：CR 不存在、删除时没有自身 Finalizer、删除时 Node 已不存在、初始化失败及 Lease 竞争等。Node 已不存在的删除分支直接尝试释放遗留 Lease 与移除 Finalizer，无需重新申请 Lease。

## 5. 节点维护生命周期

```mermaid
flowchart TD
    A[获取 NodeMaintenance] --> B{正在删除?}
    B -->|否| C[确保 Finalizer 存在并初始化 Status]
    C --> D[读取 Node]
    D --> E{取得 Lease?}
    E -->|其他持有者占用| R[定时重试]
    E -->|是| F[启动续期保护并重新读取 Node]
    F --> G[必要时持久化原始调度状态]
    G --> H[同步 Taint 与 Cordon]
    H --> I[驱逐一个批次并重新观察]
    I --> J{确认排空?}
    J -->|是| K[Ready=True / 一分钟后复查]
    J -->|否| L[更新观测状态 / 按结果重试]
    B -->|是| M[执行删除清理流程]
    R --> A
    K --> A
    L --> A
```

图中展示主要业务路径，未展开各 API 错误、Context 取消和 Node 缺失分支。

### 5.1 进入维护

1. 确保 Finalizer 存在。新请求同时记录初始化 annotation，避免首次 Status 写入失败后的重试被误判为缺失快照的历史请求。
2. 使用 drain 的过滤规则获取初始待驱逐 Pod 清单，初始化 Status。新请求的快照为 `Pending`，Ready 为 `Unknown / Initializing`。此时尚未修改节点。
3. 读取 Node 并申请节点维护 Lease。取得 Lease 后启动续期 goroutine，再次读取 Node 并比较 UID，防止在申请 Lease 期间节点已被替换。
4. 若 `originalScheduling=Pending`，根据 `node.spec.unschedulable` 保存 `Cordoned` 或 `Uncordoned`，并先成功写入 Status，再修改节点。
5. 为节点同步两个 `NoSchedule` 污点，随后确保 `spec.unschedulable=true`：
   - `node.kubernetes.io/unschedulable`
   - `nodemaintenance.zjp2000.github.io/drain`
6. 调用 DrainManager 排空一个批次，依据实际剩余清单更新 Status 并安排下一轮协调。

快照必须先于节点修改持久化，否则控制器在 cordon 后重启将无法区分节点原本是否已经被禁止调度。

两个污点和 cordon 都不会主动驱逐已存在的 Pod；实际驱逐由 Eviction API 完成。

### 5.2 持续维护

维护请求存在期间，控制器在每轮重新申请或确认 Lease，并检查节点和待驱逐 Pod。成功排空后每分钟重新协调一次，修复调度设置偏差；如发现新的可驱逐 Pod，则在本批驱逐前发布 `Ready=False / Draining`，并写入待驱逐清单。重新确认排空后恢复为 Ready=True。

这不是持续的实时监视或强隔离。节点被直接绑定 Pod、出现容忍相关污点的 Pod，或者节点状态被外部组件修改时，控制器只能在后续协调中发现并处理符合条件的变化。

### 5.3 退出维护

删除 CR 后，API Server 设置 `deletionTimestamp`。只要 Finalizer 存在，CR 不会立即消失。删除分支不再主动执行新的 drain 批次，但不能撤回已发起的驱逐；正在运行的 Reconcile 也不会仅因删除事件而立即被取消。

```mermaid
flowchart TD
    A[发现 deletionTimestamp] --> B{存在自身 Finalizer?}
    B -->|否| Z[返回]
    B -->|是| C{Node 存在?}
    C -->|否| H[检查并释放自身持有的遗留 Lease]
    C -->|是| D{取得 Lease?}
    D -->|被占用| R[保留 Finalizer / 重试]
    D -->|是| E[续期保护下恢复调度 / 清除污点]
    E --> F[取消并等待续期 goroutine 退出]
    F --> G[完成状态同步]
    G --> H
    H --> I{释放成功或无需释放?}
    I -->|否| R
    I -->|是| J[移除自身 Finalizer]
    J --> K[API Server 完成删除或等待其他 Finalizer]
```

节点清理遵循以下恢复规则：

| 原始调度状态 | `spec.unschedulable` | unschedulable 污点 | 自定义 drain 污点 |
| --- | --- | --- | --- |
| `Uncordoned` | 恢复为 false | 移除匹配污点 | 移除匹配污点 |
| `Cordoned` | 保持或恢复为 true | 不主动移除 | 移除匹配污点 |
| `Pending` 或缺失 | 不修改 | 不修改 | 移除匹配污点 |

原本可调度时，先 uncordon 再删除污点，避免节点控制器因仍处于不可调度状态而重新添加标准污点。其他非目标污点保持不变。原始快照仅记录调度开关，而不是所有污点或外部组件的操作意图。

节点存在时，即使用户已经要求删除维护 CR，也必须先获得 Lease 才清理节点；Lease 被占用或清理失败均保留 Finalizer。节点已不存在时不创建新 Lease，只检查遗留 Lease。

只有清理及 Lease 释放完成，才能移除自身 Finalizer；移除失败后仍可继续重试。若其他控制器添加了 Finalizer，本项目不会替其移除。

## 6. DrainManager：分批驱逐

### 6.1 为什么复用 kubectl drain

kubectl drain 已实现成熟的 Pod 筛选、驱逐调用、重试及 Pod 终止等待。复用它可以避免重复实现 Kubernetes 驱逐语义。本项目在其外围增加了适合控制器的分批处理、Context 适配、驱逐错误观测和结果确认，而非重新实现整个 drain 库。

| 配置 | 当前值 |
| --- | --- |
| 每批最大 Pod 数 | 5 |
| 批次 Context 超时 | 5 分钟 |
| Eviction API 错误重试延迟 | 2 秒（kubectl helper 配置） |
| `IgnoreAllDaemonSets` | true |
| `Force` | true（允许处理无控制器管理的 Pod） |
| `DeleteEmptyDirData` | true |
| `GracePeriodSeconds` | -1（沿用 Pod 配置） |

`Force` 不代表绕过 PDB；它与 kubectl drain 的 Pod 过滤规则相关。静态 Pod 的 mirror Pod 被过滤，DaemonSet Pod 被忽略。使用 `emptyDir` 或没有控制器管理的 Pod 可能丢失数据或不会自动重建。

### 6.2 单批驱逐流程

```mermaid
flowchart TD
    A[创建批次 Context] --> B[GetPodsForDeletion]
    B --> C{获取清单成功?}
    C -->|否| U[PendingKnown=false / 返回错误]
    C -->|是| D[按 namespace/name 排序]
    D --> E{清单为空?}
    E -->|是| OK[Completed=true / PendingKnown=true]
    E -->|否| F[必要时发布待驱逐状态]
    F --> G[选取前 5 个 Pod]
    G --> H[DeleteOrEvictPods]
    H --> I{父 Context 有效?}
    I -->|否| U
    I -->|是| J[使用父 Context 重新获取清单]
    J --> K{获取清单成功?}
    K -->|否| U
    K -->|是| L{剩余集合为空?}
    L -->|是| OK
    L -->|否| M[PendingKnown=true / 返回剩余 Pod 与错误]
```

确定性排序使每轮选择稳定。驱逐调用成功并不意味着所有目标 Pod 已经消失，因此以重新获取的待驱逐清单作为完成依据。即使本批出现错误，只要最终可靠确认待驱逐集合为空，仍可以认定本轮排空完成。

`DrainResult` 区分 `PendingKnown`（清单可靠性）、`PendingPods`（剩余集合）、`Completed`（确认排空）和 `Processed`（本批选中的 Pod 数，而非成功驱逐数）。

批次使用 `context.WithTimeout`，不依赖 Helper.Timeout；批次结束后使用父 Context 查询实际进度，因此 5 分钟不是整个 Reconcile 的硬性执行上限。kubectl 库的部分重试等待也不是立即可取消的。

### 6.3 Eviction API 与错误观测

DrainClient 包装 client-go 的 discovery 和 PolicyV1 / PolicyV1beta1 Eviction 客户端，主要承担三项职责：

- **Context 传播**：将 kubectl drain 对 `/api/v1` 的 Eviction API discovery 请求绑定到当前工作或批次 Context。
- **Fail-closed**：若 API Server 未发布带 group/version 的 `pods/eviction` 子资源，返回错误，不允许 kubectl helper 降级为 Pod DELETE 绕过 PDB 保护。
- **错误观测**：记录每个 Pod 最近相关的 4xx API 拒绝错误（不含 NotFound）；取消导致的错误不会覆盖已记录的拒绝原因。批次结束后，仅对仍在待驱逐清单中的 Pod 检查这些错误，并以第一个匹配错误构造 `evictionBlockedError`。

PDB 拒绝通常表现为 HTTP 429，但 429 也可能来源于 API 限流。因此 `EvictionBlocked` 不等价于“确定由 PDB 导致”，应结合 Condition Message、PDB 和 API 状态诊断。当前实现不会为每个待驱逐 Pod 在 CR 中保存独立的拒绝原因。

当部分 Pod 成功退出而其他 Pod 被 PDB 阻塞时，控制器保留最新可靠的剩余清单，后续自动重试，无需重新创建 CR。

## 7. Lease 协调机制

### 7.1 两种 Lease 的职责

| 类型 | 目的 | 作用范围 |
| --- | --- | --- |
| Controller Manager Leader Election | 协调控制器实例的领导者 | Manager / 控制器部署 |
| 节点维护 Lease | 与遵循同一协议的节点操作组件协调 | 单个目标 Node |

默认部署开启 Leader Election，节点维护 Lease 则由 Controller 自行管理。两者独立，不能相互替代。

### 7.2 Lease 参数与申请

| 参数 | 当前值 |
| --- | --- |
| 命名空间 | `node-coordination`，支持 `LEASE_NAMESPACE` 覆盖 |
| 名称 | `node-<节点名>` |
| HolderIdentity | `node-maintenance` |
| 有效期 | 1 小时 |
| 申请超时 | 10 秒 |
| 竞争重试间隔 | 5 秒 |
| 续期间隔 | 10 分钟 |
| 单次续期请求超时 | 10 秒 |

LeaseManager 使用独立的非缓存 Client，通过 Lease 资源的 HolderIdentity、RenewTime 和 LeaseDurationSeconds 判断所有权与有效期：不存在时创建；自己持有时按需续期；被其他有效持有者占用时返回 `AlreadyHeldError`；其他持有者的 Lease 过期后允许尝试接管。Lease 包含目标 Node 的 OwnerReference，创建或接管等写入受 Kubernetes API 资源版本冲突约束。

控制器收到 `AlreadyHeldError` 时直接安排 5 秒后的 Reconcile，不在 Worker 中循环等待锁。其他申请错误由 WorkQueue 限速重试。

### 7.3 续期与 Context 取消

```mermaid
sequenceDiagram
    participant R as Reconcile
    participant L as LeaseManager
    participant G as 续期 goroutine
    participant A as Kubernetes API
    R->>L: RequestLease（申请）
    L->>A: Get / Create / Update Lease
    A-->>L: 成功
    L-->>R: nil
    R->>R: 创建 workCtx
    par 维护业务逻辑
        R->>A: Node / Pod / Eviction 操作（workCtx 或子 Context）
    and 续期保护
        loop 每 10 分钟（本轮仍在执行时）
            G->>L: RequestLease（10 秒超时）
            L->>A: 读取 / 按需续期
            alt 续期失败
                G->>G: 记录错误并 cancel(workCtx)
            else 续期成功
                A-->>L: 成功
            end
        end
    end
    R->>G: cancel + 等待退出
    G-->>R: done / renewErr
    R->>R: 使用原始 Context 同步 Status
```

`runWithLeaseRenewal` 为本轮受保护的工作创建子 Context，并启动续期 goroutine。如果续期失败，goroutine 记录错误并调用 cancel；节点读写、Pod 查询和 Eviction 请求使用该 Context 或其子 Context，收到取消信号后停止或返回错误。

函数退出时取消 Context 并等待续期 goroutine 完成，确保不会遗留本轮续期任务，同时同步读取续期错误。若续期确实失败，优先返回 `leaseRenewalError`；原始 Reconcile Context 仍有效时写入 `Ready=Unknown / LeaseLost`，下一轮重新申请 Lease。

调度快照、必要的中间 Status 以及最终 Status 使用原始 Reconcile Context 写入，因此工作 Context 被取消不意味着所有状态写入立即停止。取消是协作式的，不会强制终止 goroutine，也不能撤回 API Server 已接受的请求。

正常维护轮次结束时不释放 Lease。下一轮协调重新申请或确认所有权；维护就绪后的周期复查通常远短于 10 分钟，因此续期 goroutine 主要保护较长的单轮操作，而非跨 Reconcile 长期驻留。

### 7.4 Lease 释放

删除分支完成节点清理、退出续期 goroutine 后，读取对应 Lease。如果不存在或不属于本控制器的 HolderIdentity，则无需删除；否则使用 UID 和 ResourceVersion 前置条件删除，避免读取后 Lease 已被替换或接管时误删。

Lease 协调的安全边界：HolderIdentity 是固定字符串，不是每个 CR 或进程的唯一身份；未实现 fencing token；Lease 状态变化与 Node/Pod 操作之间没有跨资源原子事务。因此它是协作式协调机制，不是严格的分布式互斥保证。

## 8. Webhook、并发与一致性

### 8.1 准入校验

Validating Webhook 注册 CREATE / UPDATE，`failurePolicy=Fail`，不拦截 DELETE：

- 创建时确认目标 Node 存在，并查询是否已有针对同一 Node 的维护 CR。
- 更新时拒绝修改 `spec.nodeName`；允许更新 `spec.reason`。
- 控制平面节点与 worker 使用相同规则，不验证 etcd quorum。

当前检查是读取后判断，且 Manager Client 可使用缓存；同时创建不同名称但目标节点相同的 CR 时存在竞态。固定 HolderIdentity 的 Lease 也不能补足 CR 级原子唯一性约束。该项目不应宣称绝对禁止重复维护请求。

### 8.2 幂等性与一致性边界

| 机制 | 作用与边界 |
| --- | --- |
| 实际状态比较 | 已满足期望的 cordon、taint 和 Status 不重复写入；失败后重新协调 |
| 原始调度快照 | 修改节点前持久化，支持重启后的恢复；不记录完整 Node 状态 |
| Node UID 二次读取 | 检测申请 Lease 期间的节点替换；不是跨整个维护生命周期的 UID 绑定 |
| Optimistic Lock | Node taint / cordon Merge Patch 附带 ResourceVersion，避免直接覆盖并发修改；冲突后重试 |
| Lease 更新版本校验 | 防止基于过期资源版本覆盖 Lease；不提供跨资源 fencing |
| Finalizer | 清理失败时保留 CR，允许重新协调；人工强制移除会绕过保障 |
| Status 严格校验 | 防止旧 CRD 静默丢弃快照；写入冲突或失败需要重试 |

所有操作并非单个事务。节点可能已 cordon 但排空尚未完成，部分 Pod 也可能已经成功驱逐而 Status 尚未更新。设计目标是依靠持久化意图、可靠观察和重试逐步收敛，而不是执行失败时回滚所有副作用。

## 9. 异常处理与恢复

| 异常场景 | 当前处理方式 |
| --- | --- |
| Controller 重启 | 重新 List/Watch CR，依据持久化状态与实际资源继续协调 |
| Lease 竞争 | 5 秒后重试；不修改节点，不覆盖已有 Condition |
| Lease 续期失败 | 取消 workCtx，等待续期退出，报告 LeaseLost 并重新协调 |
| PDB 或其他 4xx 阻塞驱逐 | 保留可靠剩余清单，报告 EvictionBlocked 并重试 |
| 批次超时 / 部分驱逐成功 | 父 Context 有效时重新获取待驱逐清单，依据实际结果决定后续操作 |
| Pod 清单刷新失败 | PendingKnown=false，保留上一次可靠清单；不凭空标记就绪 |
| Node 更新冲突 | 返回错误并在后续轮次重新获取实际状态 |
| 调度快照写入失败 | 不执行后续节点修改，重新尝试保存快照 |
| 非删除流程 Node 不存在 | Ready=False / NodeNotFound；本轮不安排主动重试 |
| 删除时 Node 不存在 | 不申请新 Lease，检查并释放自身持有的遗留 Lease |
| 删除时清理或释放失败 | 保留 Finalizer，重新协调 |
| 原始调度状态未知 | 不猜测调度开关，不主动清理标准 unschedulable 污点 |

## 10. 可观测性与运行配置

### 10.1 状态与 Events

`kubectl get nm` 通过 CRD additionalPrinterColumns 展示 Ready 与 Reason；`kubectl describe nm`、Status YAML 和 Events 提供进一步诊断信息。

Controller 在添加 Finalizer、进入就绪、确认节点缺失或驱逐阻塞、恢复节点调度以及移除 Finalizer 等场景记录 Events。Status 相关事件根据 Status 与 Reason 的变化进行筛选，避免相同状态重试持续产生相同事件。

### 10.2 运行组件

默认 Kustomize 部署启用 Leader Election、Validating Webhook 和 cert-manager 证书配置，并在 `:8443` 暴露受 Kubernetes 认证与授权保护的 HTTPS metrics 端点。metrics 证书的 cert-manager 配置、Prometheus ServiceMonitor 和网络策略不是默认启用项。

Manager 提供 `/healthz` 和 `/readyz`，后者检查 webhook server 启动状态；这些探针不表示某个 NodeMaintenance 已达到维护目标。直接运行二进制时，Leader Election 和 metrics 监听默认关闭，可通过启动参数启用。相关配置见 [cmd/main.go](cmd/main.go) 和 [config/default](config/default)。

## 11. 测试策略

- 单元测试覆盖驱逐批次、Context 取消、Lease 协调、Status 状态映射等核心逻辑，测试文件位于 [internal/controller](internal/controller)。
- envtest 测试通过 API Server 与 etcd 验证控制器及 Webhook 相关逻辑，不等同于完整 Kubernetes 集群验证。
- kind E2E 冒烟测试验证准入拒绝、节点调度隔离、PDB 阻塞、解除阻塞后驱逐就绪以及删除维护请求后的清理和调度恢复，见 [test/e2e/smoke.sh](test/e2e/smoke.sh)。

执行 `make test` 和 `make test-e2e`。现有测试用于验证核心维护路径，不构成生产环境、故障注入或规模化性能认证。

## 12. 设计权衡与已知限制

| 当前设计 | 权衡与限制 |
| --- | --- |
| 只 Watch NodeMaintenance，周期检查 Node/Pod | 事件模型简单，但状态存在观察延迟；目标节点缺失后没有主动轮询重试 |
| 每轮同步执行一个驱逐批次 | 限制工作规模，便于报告进度；长时间阻塞的批次会占用 Worker，稳定排序也可能让后续 Pod 长期等待 |
| 复用 kubectl drain 库 | 减少重复实现，但继承其部分不可立即取消的重试行为 |
| 固定的批次参数与 Lease 时长 | 实现简单，但未提供 CR 级驱逐策略或按工作负载调整并行度 |
| 固定 HolderIdentity 与读后校验 | 适合受控测试中的协作式节点协调，不保证严格互斥、原子唯一性或跨资源 fencing |
| 只持久化原始调度开关 | 状态模型简洁，但无法完整恢复外部组件维护意图、全部污点或跨生命周期节点身份 |
| 单一 Ready Condition | 直观报告维护目标，不是完整的删除进度或实时 Lease 所有权模型 |

此外，PDB 只能约束自愿中断，不能保证应用在所有情况下可用；项目允许驱逐无控制器管理的 Pod 和使用 `emptyDir` 的 Pod。控制平面节点安全、组件自保护、维护超时策略和生产级多节点并发控制仍需要外部保障或进一步设计。

## 13. 兼容性与升级边界

当前 `v1beta1` Status schema 直接变更，不向后兼容，不双写旧字段。读取 Phase 或旧错误/Pod 列表字段的脚本需要适配 Conditions 和新 Status 模型。

推荐先用旧控制器结束所有维护请求，确认节点恢复正常，再停止旧控制器、运行 `make install` 更新 CRD，最后部署新控制器。不得让新旧控制器同时运行。

必须保留活动请求时，应事先核对以下事项：

- 保留已有的 `originalScheduling`（`Pending`、`Cordoned`、`Uncordoned`）；对于缺少快照且已开始维护的历史请求，应人工确认原始调度状态。新版不会根据已经 cordon 的节点猜测原始快照。
- 若历史版本会设置 `remediation.medik8s.io/exclude-from-remediation=true` 标签，先由旧版本结束相关维护；当前控制器不再管理该标签。
- 更新 CRD 后确认已有快照未被覆盖、Ready 已初始化、pendingEvictions 按实际 Pod 清单重新建立。
- 若历史版本使用不同的 Lease 命名空间，应在变更前结束活动维护，确保所有协作组件的命名空间一致。旧 Lease 不会自动迁移。

卸载前应清理全部维护 CR 并检查节点恢复情况，避免遗留污点、禁止调度状态或无法正常处理的 Finalizer。
