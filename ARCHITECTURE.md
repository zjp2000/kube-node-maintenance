# 架构设计

KNM 将节点维护建模为持续存在的期望状态，而不是一次性的 drain 操作。只要 `NodeMaintenance` 存在，控制器就持续同步节点调度约束，并尽可能排空符合驱逐规则的 Pod；删除 CR 时执行清理。

部署与使用方式见 [README.md](README.md)。

## 1. 设计目标与整体架构

核心目标是声明式管理、事件驱动收敛、有界的单轮工作、故障恢复与可观测性。项目不负责实际检修，也不提供跨资源事务或强制节点隔离。

```mermaid
flowchart TB
    U[用户 / 运维平台] -->|创建或删除 CR| API[Kubernetes API Server]
    API -->|AdmissionReview| WH
    API -->|List / Watch| Cache
    subgraph M[Controller Manager]
        WH[Validating Webhook]
        Cache[Informer / Cache] --> Pred[Predicate]
        Pred -->|CR 事件| Q[WorkQueue]
        Pred -->|Pod / Node 事件| Mapper[Event Mapper]
        Mapper -->|按节点名 Get CR| Cache
        Mapper --> Q
        Q --> R[NodeMaintenanceReconciler]
        R -->|定时重试 / 复查| Q
        R --> N[节点调度状态管理]
        R --> D[DrainManager]
        R --> L[LeaseManager]
        R --> S[Status / Finalizer / Events]
    end
    WH -->|APIReader / Node Get| API
    R -->|APIReader / CR Get| API
    N -->|Node Get / Patch| API
    D -->|Pod List / 过滤 / Eviction| API
    L -->|Lease API| API
    S -->|CR / Status / Event API| API
```

| 组件 | 职责 | 源码 |
| --- | --- | --- |
| Manager | 组件初始化、Controller 与 Webhook 注册 | [cmd/main.go](cmd/main.go) |
| Reconciler | 维护生命周期及异常处理 | [nodemaintenance_controller.go](internal/controller/nodemaintenance_controller.go) |
| Watch | 事件过滤、按节点名映射维护请求 | [watch.go](internal/controller/watch.go) |
| Node 管理 | 调度约束同步、UID 校验与乐观锁 Patch | [node.go](internal/controller/node.go) |
| DrainManager | 单轮 Pod 观测、过滤与有限并发驱逐 | [drain_manager.go](internal/controller/drain_manager.go) |
| LeaseManager | 节点 Lease 申请、续期保护与释放 | [lease.go](internal/controller/lease.go)、[pkg/lease](pkg/lease) |
| Status / Finalizer | 持久化快照、观测状态、清理保障 | [status.go](internal/controller/status.go)、[finalizer.go](internal/controller/finalizer.go) |
| Webhook | 维护请求准入校验 | [internal/webhook/v1beta1](internal/webhook/v1beta1) |

Manager 创建一个共享 ClientSet 和无状态 DrainManager，供各协调轮次使用，保留 client-go 限流。Reconcile 对 CR 和 Node 的关键读取使用 APIReader；事件映射使用 Manager Cache。DrainManager 通过 ClientSet 查询 Pod、过滤所需的资源并提交 Eviction；LeaseManager 使用独立的非缓存 Client。

## 2. API 与状态模型

### 2.1 Spec 与准入校验

`NodeMaintenance` 是集群级资源，API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`，简称 `nm`。

| 字段 | 约束 |
| --- | --- |
| `metadata.name` | 显式设置，与目标节点名一致 |
| `spec.nodeName` | 非空，等于 `metadata.name`，创建后不可修改 |
| `spec.reason` | 可选的维护原因 |

Validating Webhook 校验 CREATE / UPDATE，不拦截 DELETE。CREATE 校验名称并通过 APIReader 使用准入请求 Context 直接查询 Node；UPDATE 校验名称及目标节点不可变，不要求 Node 仍存在。

唯一性由 API Server 的资源主键保证：正常准入条件下，同一节点的并发创建使用同一个名称，最多一个成功；删除中的 CR 在 Finalizer 清理前仍占用该名称。无需扫描其他维护请求或维护额外的 Field Index。

### 2.2 Status

状态模型将恢复所需的持久化信息与当前观测分离，不使用线性 Phase 状态机。

| 字段 | 含义 |
| --- | --- |
| `originalScheduling` | 首次修改节点前保存的调度快照：`Cordoned` / `Uncordoned` |
| `pendingEvictions` | 最近可信清单中尚未进入删除流程的驱逐目标 |
| `terminatingPods` | 已进入删除流程但仍存在的驱逐目标 |
| `blockedEvictions` | 该轮实际提交 Eviction 并收到 HTTP 429 的目标 |
| `conditions` | 维护目标的观测结果，当前使用 Ready Condition |

`originalScheduling` 在单个 CR 生命周期内只采集一次。缺失表示本次请求尚未修改节点；非空表示节点可能已经被修改，而非证明修改一定成功。

三份 Pod 清单由 namespace、name、UID 构成并稳定排序；UID 用于区分同名重建的 Pod。Pending 与 Terminating 来自驱逐前的观测，Blocked 来自同轮实际请求结果，是 Pending 的子集。未取得可信清单时保留旧清单；成功观测后以该轮数据替换旧清单。因此清单可能滞后，不能当作实时状态或持久化任务队列。

### 2.3 Ready Condition

| Reason | Ready | 含义 |
| --- | --- | --- |
| MaintenanceActive | True | 调度约束已同步，可信清单确认可驱逐目标均已消失 |
| Draining | False | 仍有待驱逐或正在终止的目标 Pod |
| EvictionBlocked | False | 本轮收到 HTTP 429，且无优先级更高的协调错误 |
| NodeNotFound | False | 确认目标节点不存在 |
| ReconcileError | Unknown | 其他协调错误、Lease 被占用、观测不可用等 |
| LeaseLost | Unknown | Lease 续期失败 |

首次协调前可能没有 Ready Condition。Condition 记录 `observedGeneration`；Ready=True 要求本轮节点约束同步、排空观测及 Lease 续期保护均正常结束。Ready 不是终态，不代表实时排空或 Lease 当前仍归 KNM 所有。

除首次单独保存快照外，普通维护轮次在结束时最多提交一次观测 Status；无变化时不写入。Status 使用子资源 Update、ResourceVersion 与严格字段校验，避免旧 CRD 静默丢弃快照。Events 记录维护开始、就绪、部分阻塞及清理等关键变化。

## 3. 事件驱动与 Reconcile

### 3.1 Watch 与 Predicate

| 事件源 | 关注的变化 |
| --- | --- |
| NodeMaintenance | 创建、删除、Generation 变化、DeletionTimestamp 变化、自身 Finalizer 被移除 |
| Pod | 已绑定 Pod 的创建/删除；新旧至少一方已绑定时，关注节点绑定、UID、DeletionTimestamp、OwnerReferences、mirror 注解是否存在、是否进入或离开终态 |
| Node | 创建、删除、UID、DeletionTimestamp、Cordon 与维护污点的变化 |

普通 CR Status、Node Status、Pod Readiness、容器状态和 Pod IP 等无关更新不触发协调。Pod 是否真正需要驱逐仍由 DrainManager 的过滤结果决定，而不是 Predicate。

Pod / Node 事件通过 Cache 按节点名直接 Get 同名 CR；Pod 更新事件可映射新旧绑定节点。不存在或正在删除的 CR 不由这些映射事件入队，删除流程由 CR 自身事件和重试推进。缓存暂时查不到新 CR 时，CR 自身创建事件也会触发协调。

### 3.2 WorkQueue 与重试

Controller 使用固定数量的 Worker。不同 Key 可以并行处理，同一 Key 在正常单 Controller 实例内串行处理；处理中再次收到事件时，WorkQueue 合并重复 Key，当前轮结束后再次协调。Worker 数限制并发 Reconcile，不限制同时处于维护状态的节点数。

| 场景 | 后续处理 |
| --- | --- |
| Lease 被其他有效持有者占用 | 正常维护记录 Unknown，按未完成维护间隔重试；删除流程保留 Finalizer 并重试 |
| Lease 创建竞争返回 AlreadyExists | 定时重试，不视为取得 Lease |
| 仍有 Pending / Terminating、收到 429 或单轮预算耗尽 | 按未完成维护间隔复查 |
| 最近一轮确认排空 | 按就绪维护间隔复查 |
| 确认 Node 不存在（正常维护） | 记录 NodeNotFound，等待 Node Watch |
| 普通 API 错误、单请求超时、续期失败、未解决的版本冲突 | 返回 error，由 WorkQueue 限速重试 |

参数见[第 9 节](#9-默认运行参数)。`RequeueAfter` 是延迟入队，不是最小重试间隔；Watch 可以提前触发下一轮，但不会中断已经运行的 Reconcile。事件处理器只做过滤与入队，不执行维护操作。

## 4. 节点维护生命周期

### 4.1 进入与持续维护

```mermaid
flowchart TD
    A[APIReader 读取 CR] --> B{正在删除?}
    B -->|是| X[执行删除清理]
    B -->|否| C[直读 Node / 确保 Finalizer]
    C --> D{申请 Lease 成功?}
    D -->|被占用| W[定时重试]
    D -->|是| F[启动续期保护 / 重读 Node 并校验 UID]
    F --> G[按需持久化原始调度状态]
    G --> H[同步 Cordon 与 drain 污点]
    H --> I[观测 Pod / 必要时提交 Eviction]
    I --> J[停止续期保护 / 更新观测 Status]
    J --> K{确认排空?}
    K -->|否| W
    K -->|是| Y[Ready=True / 定期复查]
    W --> A
    Y --> A
```

图中省略普通 API 错误、Node 不存在等提前返回分支。

正常维护顺序及关键保障：

1. 直读 CR 和目标 Node；初次协调确认 Node 存在后才添加 Finalizer。
2. 确保 `foregroundDeleteNodeMaintenance` 已持久化，再申请节点 Lease。获取后启动本轮续期保护，重新读取 Node 并校验 UID。
3. 在工作 Context 中独立保存原始 `spec.unschedulable` 状态。写入失败时不修改 Node；结果不确定时下一轮以 API Server 中的持久化结果为准。
4. 同一次乐观锁 Patch 设置 `spec.unschedulable=true` 和 `nodemaintenance.zjp2000.github.io/drain:NoSchedule` 污点，无变化则不 Patch；不主动维护 Kubernetes 内置 unschedulable 污点。
5. 观测 Pod，必要时验证 CR 仍有效并提交 Eviction。结束续期保护后，使用原始 Reconcile Context 更新观测 Status。

Ready=True 后仍继续协调。新的 Pod、节点调度状态漂移、事件遗漏等均由 Watch 和周期复查处理。维护目标是持续收敛，而非保证节点始终没有可驱逐 Pod。

### 4.2 退出维护

```mermaid
flowchart TD
    A[CR 已设置 deletionTimestamp] --> B{存在自身 Finalizer?}
    B -->|否| Z[返回]
    B -->|是| C{已保存调度快照?}
    C -->|否| H[检查并释放自身持有的 Lease]
    C -->|是| D{Node 存在?}
    D -->|否| H
    D -->|是| E{申请 Lease 成功?}
    E -->|被占用| R[保留 Finalizer / 重试]
    E -->|是| F[续期保护下重读 Node / 校验 UID / 恢复]
    F --> G[停止续期保护]
    G --> H
    H --> I[移除自身 Finalizer]
```

| 原始调度状态 | `spec.unschedulable` | 自定义 drain 污点 |
| --- | --- | --- |
| Uncordoned | 恢复为 false | 移除 |
| Cordoned | 保持或恢复为 true | 移除 |
| 缺失 | 不修改 | 不修改 |
| 非法非空值 | Node 存在并进入恢复逻辑时返回错误 | 不修改 |

只恢复原始调度状态并清理自身污点，不触碰其他污点。没有快照时无需查询 Node、申请或续期 Lease；仅检查并释放可能遗留的自身 Lease。Node 已不存在时也直接处理遗留 Lease。

恢复或续期失败时不释放 Lease，保留 Finalizer；完成必要清理、停止续期并成功释放自身 Lease 后才移除 Finalizer。删除流程不查询或驱逐 Pod，不更新观测 Status，也不会撤销已经被 API Server 接受的 Eviction。

## 5. 无状态异步驱逐

### 5.1 设计决策

| 选择 | 原因与权衡 |
| --- | --- |
| 异步驱逐 | Eviction 接受后不等待 Pod 删除，避免 Worker 被优雅终止长期占用 |
| 取消固定批次 | 允许本轮继续派发后续目标，避免固定批次造成额外阻塞 |
| 无持久化的 Pod 重试调度 | 不维护跨轮任务队列、独立冷却或重试计数，重启后从实际资源恢复 |
| 有限并发和单轮时间预算 | 限制单轮 API 请求压力和 Worker 占用时间，但不保证 Pod 获得公平的驱逐机会 |
| 每轮重新观测 | 基于 API Server 实际状态判断排空，不将请求成功当作 Pod 已删除 |

无状态指驱逐模块不保存跨轮调度状态，不代表 CR 没有持久化状态。

### 5.2 单轮工作流程

```mermaid
flowchart TD
    A[Observe: 一次逻辑 Pod List / 过滤] --> B[分类 Pending 与 Terminating]
    B --> C{存在 Pending?}
    C -->|否| H[返回观测结果]
    C -->|是| D[直读 CR / 检查 UID、删除标记、Finalizer]
    D -->|失效| X[停止驱逐 / 不提交本轮观测]
    D -->|有效| E[有限并发派发 Eviction]
    E --> F[记录 HTTP 429 / 汇总其他错误]
    F --> H
    H --> I[后续 Reconcile 重新确认 Pod 是否消失]
```

`Observe` 使用 kubectl drain 的 `GetPodsForDeletion`，一次逻辑 List 可能包含分页。过滤配置为 `Force=true`、`DeleteEmptyDirData=true`、`IgnoreAllDaemonSets=true`，不按 Terminating 时长跳过 Pod。正常 DaemonSet Pod 和 mirror Pod 受豁免；无控制器、孤立 DaemonSet、使用 emptyDir 的 Pod 按 drain 规则处理。

Pending Pod 才参与驱逐；Terminating Pod 不重复提交 Eviction。CR 验证与请求提交之间没有原子性。所有 Pending 均可参与当轮派发，不存在固定批次或跨轮冷却调度。

驱逐阶段从 Lease 工作 Context 派生单轮预算 Context，每个请求再设置独立超时。取消或预算耗尽时停止派发，并等待已启动请求退出。预算覆盖 Pod 观测、驱逐前 CR 校验和 Eviction，不是整个 Reconcile 的硬性上限，也不覆盖跨轮的 Pod 优雅终止时间。

预算耗尽通常交给后续轮次；尚无可信清单时保留历史清单并记录 Unknown，已有清单时继续按观测结果和实际错误处理。单请求自身超时仍属于操作错误。并发上限是单轮请求并发，不是整个 Operator 的全局上限，也不限制同时 Terminating 的 Pod 数量。

### 5.3 Eviction API 与 PDB

使用 `policy/v1` Eviction，并设置 Pod UID 前置条件，防止误操作同名重建的 Pod。保留优雅终止和 PDB 语义；Eviction 不可用时返回错误，不回退到直接 DELETE，不移除 Pod Finalizer。

HTTP 429 可能来自 PDB 或 API 限流，`blockedEvictions` 只记录实际收到的 429。Forbidden、Invalid、NotFound 等其他错误交给协调重试；NotFound 也可能意味着 Eviction 子资源不可用，不能直接视为 Pod 已删除。

KNM 不监听 PDB；预算恢复后由 Pod / Node Watch 或定时复查继续驱逐。排空完成必须由可信清单确认 Pending 和 Terminating 均为空，而不是根据已接受请求的数量判断。

## 6. 节点 Lease 协调

节点 Lease 协调遵循同一协议的节点维护组件，与 Manager 的 Leader Election 是两套独立机制。前者针对节点操作权限，后者针对 KNM Controller 实例的领导权。

### 6.1 申请

`LeaseManager.Acquire(ctx, node)` 使用直连 Client 操作 `node-<节点名>` Lease，HolderIdentity 固定为 `node-maintenance`，OwnerReference 指向 Node UID。命名空间、有效期与超时见[第 9 节](#9-默认运行参数)。

- Lease 不存在：创建；若发生创建竞争，返回 AlreadyExists 而不是视为成功。
- 已由自身持有：根据有效期、续期时间及配置按需更新。
- 由其他组件持有：根据 RenewTime 与 LeaseDurationSeconds 判断有效性；仍有效则返回 AlreadyHeldError，否则尝试接管。当前实现也会将缺失时间字段或 RenewTime 在未来的 Lease 判为无效，因此依赖合理的时钟同步及协议约定。

Lease Update 使用 ResourceVersion；发生冲突时交给后续协调重新判断。Lease Namespace 初始化中的 AlreadyExists 则视为成功。

### 6.2 续期保护与取消

```mermaid
sequenceDiagram
    participant R as Reconcile
    participant L as LeaseManager
    participant G as 续期 goroutine
    participant A as Kubernetes API
    R->>L: Acquire(ctx, node)
    L-->>R: 成功
    R->>R: 创建 workCtx
    par 受保护的维护工作
        R->>A: Node / 快照 / Pod / Eviction
    and 续期保护
        loop 本轮运行期间定时续期
            G->>L: Acquire(renewCtx, node)
            alt 续期失败
                G->>G: 记录错误并 cancel(workCtx)
            else 续期成功
                L-->>G: 成功
            end
        end
    end
    R->>G: cancel / 等待 goroutine 退出
    G-->>R: done / renewErr
    R->>R: 正常维护时以原始 Context 更新观测 Status
```

`runWithLeaseRenewal` 为单轮受保护操作启动续期 goroutine。续期失败时取消 workCtx，依赖 Context 传播停止派发或中断 API 请求；已经被 API Server 接受的请求不可撤销。

退出时主动取消并等待 goroutine，避免续期任务泄漏及读取续期错误的竞态。续期错误优先返回；原始 Reconcile Context 有效时，正常维护记录 `Unknown / LeaseLost` 并在下一轮重新申请。

续期 goroutine 不跨 Reconcile 驻留。正常维护轮次结束后不释放节点 Lease，下一轮重新确认所有权；长期无法协调时 Lease 可能过期。

### 6.3 释放

退出维护时，完成必要的节点清理并停止续期后调用 `Release(ctx, nodeName)`。Lease 不存在、没有持有者或属于其他组件时，不删除也不接管，即使其他组件的 Lease 已过期。

对于 KNM 持有的 Lease，使用 UID 和 ResourceVersion 前置条件删除，防止读取后 Lease 被替换或接管时误删；冲突保留 Finalizer 并重试。

固定 HolderIdentity 使新 Leader 能识别 KNM 原有 Lease，但无法区分不同 Manager 实例或 CR UID。这是协作式协调协议，不是严格的 Fencing 机制。

## 7. Manager 高可用

```mermaid
flowchart TB
    API[Kubernetes API Server] --> S[Webhook Service]
    subgraph M[Manager Deployment]
        A[Manager 1: Webhook + Leader Controller]
        B[Manager 2: Webhook + Standby]
        C[Manager 3: Webhook + Standby]
    end
    S --> A
    S --> B
    S --> C
    A -.-> L[Manager Leader Election Lease]
    B -.-> L
    C -.-> L
```

**Controller Active-Standby**：默认 Deployment 显式启用 controller-runtime Leader Election，Manager 竞争 `eb164861.zjp2000.github.io` Lease。正常情况下只有 Leader 启动 Controller Worker。Manager 二进制的 `--leader-elect` flag 本身默认关闭，部署清单显式启用。

**Webhook Active-Active**：所有实例启动 Webhook、Metrics 与健康检查服务；Readiness 使用 Webhook Server 的 StartedChecker，不依赖 Controller 是否成为 Leader。副本共享 TLS Secret，准入校验使用 APIReader，不依赖 Controller Cache。

**故障接管**：新 Leader 通过 Informer 初始 List/Watch 重新入队，从 API Server 读取 CR、Node、Pod 和 Lease 继续维护或删除清理，不迁移内存队列。节点 Lease 固定身份允许新 Leader 识别 KNM 自身的 Lease，无需等待其过期。

**部署与退出**：软反亲和性优先跨节点分布；滚动更新允许增加一个副本，不主动减少可用副本。正常退出采用优雅关停预算；丢失领导权时不等待完整预算。不主动释放 Manager Leader Lease，也不批量释放节点 Lease，备用实例通常在选举 Lease 失效后接管。

**可用性边界**：Manager 不配置 PDB，软反亲和性也不保证副本一定分布在不同节点。节点故障或多节点维护可能使所有副本同时不可用；Controller 切换期间可能短暂停顿，Webhook 可用性依赖剩余就绪副本和 TLS / Service 等基础设施。选举不能彻底排除新旧 Leader 的在途写操作重叠。

## 8. 一致性与设计权衡

KNM 通过持久化维护意图、幂等操作、乐观并发控制、协作式 Lease 和重复观测实现最终收敛，不提供跨资源原子事务、严格分布式互斥或失败回滚。

### 8.1 并发控制与冲突处理

| 操作 | 并发保护 | 冲突策略 |
| --- | --- | --- |
| Node Patch | MergeFromWithOptimisticLock、Node UID 校验 | 有限 RetryOnConflict，每次直读并重新计算；耗尽后返回 error |
| Finalizer Patch | MergeFromWithOptimisticLock | 返回 error，下一轮重新读取和判断 |
| Status Update | ResourceVersion、Strict FieldValidation | 返回 error；快照冲突时不继续修改 Node |
| Lease Update | ResourceVersion | 返回 error，重新判断持有关系；续期失败取消本轮 |
| Lease Delete | UID + ResourceVersion 前置条件 | 返回 error，保留 Finalizer |
| Pod Eviction | Pod UID 前置条件 | 不对旧对象进行盲目重试，后续重新观测 |

Node Patch 的 taint 列表会整体替换，因此必须基于最新 Node 重新计算；快照、Finalizer 等生命周期决策不通过刷新 ResourceVersion 后盲目重放旧判断。

### 8.2 保障与边界

| 机制 | 保障及限制 |
| --- | --- |
| 快照 + Finalizer | 支持重启后恢复，但仅保存初始调度状态，不保存完整 Node 或外部组件的维护意图；强制移除 Finalizer 会绕过清理 |
| Node UID 校验 | 检测单轮中的节点替换；未持久化 Node UID，跨轮同名节点重建后不能保证原始恢复基线仍适用 |
| APIReader + Cache | 关键判断使用直读，事件映射利用缓存；直读并不能让跨资源判断和后续写入原子化 |
| 双层 Lease | 分别协调 Manager 和节点操作；网络分区、进程暂停、时钟偏差及在途请求仍可能带来重叠，不提供严格 Fencing |
| Context 取消 | 限制后续工作，无法撤销 API Server 已接受的写请求 |
| 事件 + 定期复查 | 减少无效协调、修复状态漂移，不保证实时响应 |
| Cordon + NoSchedule | 限制常规调度，不阻止所有直接绑定、容忍污点或在途调度的 Pod |
| Eviction API + PDB | 保留自愿中断约束，PDB 可能长期阻塞，不能保证排空最终完成或应用始终可用 |

项目接受无状态驱逐的潜在饥饿风险及协作式 Lease 的一致性边界，不引入独立 Pod 调度器、额外任务状态或强制隔离机制。生产级多节点编排、控制平面 quorum 安全与实际检修不属于本项目职责。

## 9. 默认运行参数

| 类别 | 参数 | 默认值 | 来源 / 修改方式 |
| --- | --- | --- | --- |
| Controller | Reconcile Worker 数 | 4 | `nodemaintenance_controller.go` |
| Controller | 未完成维护 / Lease 竞争复查 | 5s | 同上 |
| Controller | 就绪维护复查 | 60s | 同上 |
| Drain | 单轮 Eviction 并发数 | 5 | `DefaultDrainConfig()` |
| Drain | 单请求超时 | 5s | 同上 |
| Drain | 单轮预算 | 15s | 同上 |
| 节点 Lease | 命名空间 | `node-coordination` | `LEASE_NAMESPACE` 环境变量 |
| 节点 Lease | 有效期 | 300s | `internal/controller/lease.go` |
| 节点 Lease | 续期间隔 | 30s | 同上 |
| 节点 Lease | 申请 / 单次续期超时 | 各 10s | 同上 |
| Manager | Leader Election 有效期 / 续约期限 / 重试间隔 | 15s / 10s / 2s | controller-runtime 默认值 |
| Manager | 部署副本数 | 3 | `config/manager/manager.yaml` |
| Manager | 滚动更新 maxSurge / maxUnavailable | 1 / 0 | 同上 |
| Manager | 优雅关闭预算 | 20s | `cmd/main.go` |
| Manager | Pod 终止宽限期 | 30s | `config/manager/manager.yaml` |

表中源码默认值不是已对外开放的运行时配置项；当前 DrainConfig 由 Manager 使用默认配置构造。节点 Lease 与 Manager 选举的时间参数不能混为一谈。

## 10. 测试策略

| 层级 | 验证内容 | 边界 |
| --- | --- | --- |
| 单元测试 | Predicate、事件映射、驱逐结果、Status、Lease、Context 取消、异常及并发处理 | 不依赖真实控制平面或 kubelet |
| envtest | 真实 API Server / etcd 下的准入、并发创建唯一性、Watch、Binding、节点漂移、状态更新及删除流程 | 不包含真实 scheduler、kubelet 等完整集群组件 |
| kind E2E | 真实集群维护生命周期、PDB、Pod 豁免与新增 Pod、并发维护、Leader 故障接管、滚动更新、Manager 自身节点维护 | 不构成生产级性能或可用性认证 |

Go 测试代码位于 [internal/controller](internal/controller)、[internal/webhook/v1beta1](internal/webhook/v1beta1)、[pkg/lease](pkg/lease) 等目录。E2E 由 [smoke.sh](test/e2e/smoke.sh) 统一编排，各模块共享同一个独立 kind 集群（1 个 control-plane、5 个 worker、3 个 KNM Manager 副本）：

| E2E 模块 | 职责 |
| --- | --- |
| `common.sh` / `setup.sh` | 公共函数、隔离 kubeconfig、集群与依赖部署、失败诊断及清理 |
| `maintenance.sh` | 基础维护、节点状态漂移及恢复 |
| `eviction.sh` | 驱逐豁免、迟绑定 Pod、PDB 与慢终止场景 |
| `webhook.sh` | 准入校验 |
| `concurrency.sh` | 并发维护 |
| `ha.sh` | Leader 选举与故障切换、滚动更新、自身节点维护及清理恢复 |

E2E 通过退出 trap 尝试清理本次测试集群与临时目录，失败时输出诊断信息，不复用或删除已有同名 kind 集群。CI 当前运行 `go mod tidy` 和 `make test`；Race Detector 与 E2E 为独立本地入口。完整执行命令见 [README.md](README.md#开发与测试)。
