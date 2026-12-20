# KNM 架构设计

维护请求存续期间，KNM 持续检查两个条件。节点必须设置调度约束，符合驱逐规则的 Pod 必须全部消失。两者同时满足时，控制器报告 `Ready=True`，并继续复查。删除请求后，控制器转入清理流程。

[部署与使用](README.md#快速开始) · [设计决策](#2-核心设计决策) · [异步驱逐](#6-异步驱逐) · [一致性边界](#9-一致性与设计权衡) · [默认参数](#10-默认运行参数)

## 1. 整体架构

```mermaid
flowchart TD
    U[用户或运维平台] --> A[Kubernetes API Server]
    A -->|准入请求| W[Validating Webhook]
    A -->|List / Watch| C[Informer / Cache]
    C --> P[事件过滤与映射]
    P --> Q[WorkQueue]
    Q --> R[NodeMaintenanceReconciler]
    R --> N[节点调度约束]
    R --> D[DrainManager]
    R --> L[LeaseManager]
    R --> S[Status 与 Finalizer]
```

图中省略各组件对 API Server 的读写。Webhook 在所有就绪副本上提供服务，只有当选 Leader 的副本运行协调循环。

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

### 数据访问方式

| 访问路径 | 用途 | 选择依据 |
| --- | --- | --- |
| Manager Cache | 将 Node、Pod 事件映射到同名 CR | 高频事件仅查询本地缓存 |
| APIReader | Webhook 查 Node，协调时读取 CR、Node | 关键决策减少对缓存新鲜度的依赖 |
| 共享 ClientSet | 列出并过滤 Pod，提交 Eviction | 复用 kubectl drain 过滤逻辑及 client-go 限流 |
| 独立非缓存 Client | 申请、续期和释放节点 Lease | 直接检查持有者及对象版本 |

## 2. 核心设计决策

| 问题 | 决策 | 取舍 |
| --- | --- | --- |
| 两个请求同时维护同一节点 | 强制 CR 与 Node 同名 | API Server 保证名称唯一，调用方不能自定义请求名 |
| 控制器重启后如何恢复 | 先持久化调度快照，再修改节点 | 多一次 Status 写入，换取可恢复的初始状态 |
| Pod 优雅退出耗时很长 | 提交 Eviction 后交由后续轮次确认 | 释放 Worker，观察到排空可能稍有延迟 |
| 大量 Pod 同时待驱逐 | 限制请求并发和单轮时间，每轮重新列举 | 无需跨轮队列或冷却计数，无法保证每个 Pod 都获得公平机会 |
| 维护期间又出现工作负载 | Watch 触发，定时复查兜底 | 降低轮询压力，仍存在事件与处理之间的时间差 |
| 协调期间失去 Lease | 取消工作 Context，停止继续派发 | 已被 API Server 接受的操作仍可能生效 |
| 多个 Manager 如何分工 | Controller 选主，Webhook 多副本同时服务 | 选主切换期间协调可能暂停，准入可由其他就绪副本处理 |

## 3. API 与状态模型

### 3.1 Spec 与准入校验

`NodeMaintenance` 是集群级资源，API 版本为 `nodemaintenance.zjp2000.github.io/v1beta1`，简称 `nm`。

| 字段 | 约束 |
| --- | --- |
| `metadata.name` | 显式设置，与目标节点名一致 |
| `spec.nodeName` | 非空，等于 `metadata.name`，创建后不可修改 |
| `spec.reason` | 可选的维护原因 |

Validating Webhook 校验 CREATE / UPDATE，不拦截 DELETE。CREATE 校验名称并通过 APIReader 使用准入请求 Context 直接查询 Node。UPDATE 校验名称及目标节点不可变，不要求 Node 仍存在。

唯一性由 API Server 的资源主键保证：正常准入条件下，同一节点的并发创建使用同一个名称，最多一个成功。删除中的 CR 在 Finalizer 清理前仍占用该名称。无需扫描其他维护请求或维护额外的 Field Index。

### 3.2 Status

状态模型将恢复所需的持久化信息与当前观测分离。

| 字段 | 含义 |
| --- | --- |
| `originalScheduling` | 首次修改节点前保存的调度快照：`Cordoned` / `Uncordoned` |
| `pendingEvictions` | 最近可信清单中尚未进入删除流程的驱逐目标 |
| `terminatingPods` | 已进入删除流程但仍存在的驱逐目标 |
| `blockedEvictions` | 该轮实际提交 Eviction 并收到 HTTP 429 的目标 |
| `conditions` | 维护目标的观测结果，当前使用 Ready Condition |

`originalScheduling` 在单个 CR 生命周期内只采集一次。缺失表示本次请求尚未修改节点。非空表示节点可能已经被修改，而非证明修改一定成功。

三份 Pod 清单由 namespace、name、UID 构成并稳定排序。UID 用于区分同名重建的 Pod。Pending 与 Terminating 来自驱逐前的观测，Blocked 来自同轮实际请求结果，是 Pending 的子集。未取得可信清单时保留旧清单。成功观测后以该轮数据替换旧清单。因此清单可能滞后，不能当作实时状态或持久化任务队列。

### 3.3 Ready 的判定

排空进度可能反复变化。例如，直接绑定的新 Pod 会使已就绪的请求再次进入 `Draining`。因此控制器用 Condition 表达最近一次观测，快照独立保存。

- 首次协调前可能没有 Ready。读取时应同时检查 `observedGeneration`、当前 `metadata.generation` 和 `deletionTimestamp`。
- 正常完成节点同步与续期保护后，只有可信清单中的 Pending 和 Terminating 都为空，才报告 `True / MaintenanceActive`。
- 仍有目标时通常报告 `False / Draining`。本轮收到 HTTP 429 且没有更高优先级错误时，报告 `False / EvictionBlocked`。
- 确认节点不存在时报告 `False / NodeNotFound`。续期失败或其他协调异常可能使结果为 `Unknown`。旧清单不能证明本轮排空。

除首次单独保存快照外，普通维护轮次在结束时最多提交一次观测 Status。无变化时不写入。Status 使用子资源 Update、ResourceVersion 与严格字段校验，避免旧 CRD 静默丢弃快照。Events 记录维护开始、就绪、部分阻塞及清理等关键变化。

## 4. 事件驱动与 Reconcile

### 4.1 Watch 与 Predicate

| 事件源 | 关注的变化 |
| --- | --- |
| NodeMaintenance | 创建、删除、Generation 变化、DeletionTimestamp 变化、自身 Finalizer 被移除 |
| Pod | 已绑定 Pod 的创建/删除。新旧至少一方已绑定时，关注节点绑定、UID、DeletionTimestamp、OwnerReferences、mirror 注解是否存在、是否进入或离开终态 |
| Node | 创建、删除、UID、DeletionTimestamp、Cordon 与维护污点的变化 |

普通 CR Status、Node Status、Pod Readiness、容器状态和 Pod IP 等无关更新不触发协调。Pod 是否真正需要驱逐仍由 DrainManager 的过滤结果决定，而不是 Predicate。

Pod / Node 事件通过 Cache 按节点名直接 Get 同名 CR。Pod 更新事件可映射新旧绑定节点。不存在或正在删除的 CR 不由这些映射事件入队，删除流程由 CR 自身事件和重试推进。缓存暂时查不到新 CR 时，CR 自身创建事件也会触发协调。

### 4.2 WorkQueue 与重试

Controller 使用固定数量的 Worker。不同 Key 可以并行处理，同一 Key 在正常单 Controller 实例内串行处理。处理中再次收到事件时，WorkQueue 合并重复 Key，当前轮结束后再次协调。Worker 数限制并发 Reconcile，不限制同时处于维护状态的节点数。

| 场景 | 后续处理 |
| --- | --- |
| Lease 被其他有效持有者占用 | 正常维护记录 Unknown，按未完成维护间隔重试。删除流程保留 Finalizer 并重试 |
| Lease 创建竞争返回 AlreadyExists | 定时重试，不视为取得 Lease |
| 仍有 Pending / Terminating、收到 429 或单轮预算耗尽 | 按未完成维护间隔复查 |
| 最近一轮确认排空 | 按就绪维护间隔复查 |
| 确认 Node 不存在（正常维护） | 记录 NodeNotFound，等待 Node Watch |
| 普通 API 错误、单请求超时、续期失败、未解决的版本冲突 | 返回 error，由 WorkQueue 限速重试 |

参数见[第 10 节](#10-默认运行参数)。`RequeueAfter` 是延迟入队，不是最小重试间隔。Watch 可以提前触发下一轮，但不会中断已经运行的 Reconcile。事件处理器只做过滤与入队，不执行维护操作。

## 5. 节点维护生命周期

### 5.1 进入与持续维护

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

**关键约束**

- 首次确认节点存在后，先写入 `foregroundDeleteNodeMaintenance`，再申请节点 Lease。
- 获取 Lease 后重读 Node 并核对 UID。首次保存快照失败时停止修改节点。写入结果不确定时，下一轮重新读取持久化状态。
- 在同一次乐观锁 Patch 中设置 `spec.unschedulable=true` 和 `nodemaintenance.zjp2000.github.io/drain:NoSchedule`，无变化时跳过。内置 unschedulable 污点由 Kubernetes 管理。
- 仅在有待驱逐目标时重新校验 CR。结束续期保护后使用原始 Reconcile Context 写观测结果。

### 5.2 退出维护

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

只恢复原始调度状态并清理自身污点，不触碰其他污点。没有快照时无需查询 Node、申请或续期 Lease。仅检查并释放可能遗留的自身 Lease。Node 已不存在时也直接处理遗留 Lease。

恢复或续期失败时不释放 Lease，保留 Finalizer。完成必要清理、停止续期并成功释放自身 Lease 后才移除 Finalizer。删除流程不查询或驱逐 Pod，不更新观测 Status，也不会撤销已经被 API Server 接受的 Eviction。

Webhook 只匹配 CREATE 和 UPDATE。移除 Finalizer 属于主资源更新，若准入服务不可用，`failurePolicy: Fail` 可能使清理停在最后一步。详见[准入配置](config/webhook/manifests.yaml)。

## 6. 异步驱逐

### 6.1 过滤与派发

`Observe` 使用 kubectl drain 的 `GetPodsForDeletion`，一次逻辑 List 可能包含分页。过滤配置为 `Force=true`、`DeleteEmptyDirData=true`、`IgnoreAllDaemonSets=true`，不按 Terminating 时长跳过 Pod。正常 DaemonSet Pod 和 mirror Pod 受豁免。无控制器、孤立 DaemonSet、使用 emptyDir 的 Pod 按 drain 规则处理。

Pending Pod 才参与驱逐。Terminating Pod 不重复提交 Eviction。CR 验证与请求提交之间没有原子性。校验发现 CR 已消失、UID 改变、正在删除或缺少自身 Finalizer 时，停止派发并放弃本轮观测。

### 6.2 请求成功后如何确认排空

下面展示一个 Pod 的成功路径。Pod 终止与控制器写 Status 可以并行，事件也可能在本轮结束前抵达。

```mermaid
sequenceDiagram
    participant R as Reconcile
    participant D as DrainManager
    participant A as API Server
    participant K as Kubelet
    R->>D: 观测目标节点
    D->>A: List Pods
    A-->>D: 返回 Pod 列表
    D-->>R: 存在 Pending 目标
    R->>A: 直读并校验 CR
    R->>D: 派发驱逐
    D->>A: Eviction 携带 Pod UID
    A-->>D: 接受请求
    par 结束本轮工作
        D-->>R: 返回观测和请求结果
        R->>A: 按本轮观测更新 Status
        Note over R: 释放 Worker
    and Pod 优雅终止
        A-->>K: 观察到删除标记
        K->>A: 完成终止并请求删除
    end
    Note over R,A: Watch 或定时复查触发后续轮次
    R->>D: 重新列举并过滤
    D-->>R: Pending 和 Terminating 均为空
    R->>A: 其他条件满足时报告 Ready=True
```

若下一轮仍能看到带删除标记的 Pod，只记录为 Terminating 并继续等待。长时间终止会推迟就绪，但不会让单个 Worker 一直等待。

### 6.3 并发与超时

驱逐阶段从 Lease 工作 Context 派生单轮预算 Context，每个请求再设置独立超时。取消或预算耗尽时停止派发，并等待已启动请求退出。预算覆盖 Pod 观测、驱逐前 CR 校验和 Eviction，不限制整个 Reconcile 的耗时，也不覆盖跨轮的 Pod 优雅终止时间。

预算耗尽通常交给后续轮次。尚无可信清单时保留历史清单并记录 Unknown，已有清单时继续按观测结果和实际错误处理。单请求自身超时仍属于操作错误。并发上限是单轮请求并发，不是整个 Operator 的全局上限，也不限制同时 Terminating 的 Pod 数量。

### 6.4 Eviction API 与 PDB

使用 `policy/v1` Eviction，并设置 Pod UID 前置条件，防止误操作同名重建的 Pod。保留优雅终止和 PDB 语义。Eviction 不可用时返回错误，不回退到直接 DELETE，不移除 Pod Finalizer。

HTTP 429 可能来自 PDB 或 API 限流，`blockedEvictions` 只记录实际收到的 429。Forbidden、Invalid、NotFound 等其他错误交给协调重试。NotFound 也可能意味着 Eviction 子资源不可用，不能直接视为 Pod 已删除。

KNM 不监听 PDB。预算恢复后由 Pod / Node Watch 或定时复查继续驱逐。排空完成必须由可信清单确认 Pending 和 Terminating 均为空，而不是根据已接受请求的数量判断。

## 7. 节点 Lease 协调

节点 Lease 协调遵循同一协议的节点维护组件，与 Manager 的 Leader Election 是两套独立机制。前者针对节点操作权限，后者针对 KNM Controller 实例的领导权。

### 7.1 申请

`LeaseManager.Acquire(ctx, node)` 使用直连 Client 操作 `node-<节点名>` Lease，HolderIdentity 固定为 `node-maintenance`，OwnerReference 指向 Node UID。命名空间、有效期与超时见[第 10 节](#10-默认运行参数)。

- Lease 不存在：创建。若发生创建竞争，返回 AlreadyExists 而不是视为成功。
- 已由自身持有：根据有效期、续期时间及配置按需更新。
- 由其他组件持有：根据 RenewTime 与 LeaseDurationSeconds 判断有效性。仍有效则返回 AlreadyHeldError，否则尝试接管。当前实现也会将缺失时间字段或 RenewTime 在未来的 Lease 判为无效，因此依赖合理的时钟同步及协议约定。

Lease Update 使用 ResourceVersion。发生冲突时交给后续协调重新判断。Lease Namespace 初始化中的 AlreadyExists 则视为成功。

### 7.2 续期保护与取消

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

`runWithLeaseRenewal` 为单轮受保护操作启动续期 goroutine。续期失败时取消 workCtx，依赖 Context 传播停止派发或中断 API 请求。已经被 API Server 接受的请求不可撤销。

退出时主动取消并等待 goroutine，避免续期任务泄漏及读取续期错误的竞态。续期错误优先返回。原始 Reconcile Context 有效时，正常维护记录 `Unknown / LeaseLost` 并在下一轮重新申请。

30 秒的续期定时器仅在单轮受保护工作期间运行。若该段工作几秒内结束，定时器不会触发。等待下一次 60 秒就绪复查期间，没有后台 goroutine 持续续期。正常维护轮次结束后不释放节点 Lease，下一轮重新确认所有权。长期无法协调时 Lease 可能过期。

### 7.3 释放

退出维护时，完成必要的节点清理并停止续期后调用 `Release(ctx, nodeName)`。Lease 不存在、没有持有者或属于其他组件时，不删除也不接管，即使其他组件的 Lease 已过期。

对于 KNM 持有的 Lease，使用 UID 和 ResourceVersion 前置条件删除，防止读取后 Lease 被替换或接管时误删。冲突保留 Finalizer 并重试。

固定 HolderIdentity 使新 Leader 能识别 KNM 原有 Lease，但无法区分不同 Manager 实例或 CR UID。这是协作式协调协议，不是严格的 Fencing 机制。

## 8. Manager 高可用

| 服务 | 默认部署行为 |
| --- | --- |
| Controller | 三个副本竞争 `eb164861.zjp2000.github.io` Lease，Leader 运行 Worker。二进制默认关闭 `--leader-elect`，部署清单显式开启 |
| Webhook | 各副本共享 TLS Secret，Readiness 使用 Webhook Server 的 StartedChecker，准入读取通过 APIReader 完成 |
| 滚动更新 | 软反亲和性优先分散副本，允许增加一个副本，计划内不可用数为零。未配置 Manager PDB |

**故障接管**。新 Leader 通过 Informer 初始 List/Watch 重新入队，从 API Server 读取 CR、Node、Pod 和 Lease 接续维护或清理。内存队列无需迁移，固定持有者身份允许新 Leader 识别 KNM 的节点 Lease。

**退出与可用性**。正常退出使用优雅关闭预算，丢失领导权时不等待完整预算。Manager 不主动释放选举 Lease，也不批量释放节点 Lease。切换期间协调可能暂停。软反亲和性无法保证跨节点分布，Webhook 可用性还取决于就绪副本、Service 和证书。

## 9. 一致性与设计权衡

KNM 通过持久化维护意图、幂等操作、乐观并发控制、协作式 Lease 和重复观测实现最终收敛，不提供跨资源原子事务、严格分布式互斥或失败回滚。

### 9.1 并发控制与冲突处理

| 操作 | 并发保护 | 冲突策略 |
| --- | --- | --- |
| Node Patch | MergeFromWithOptimisticLock、Node UID 校验 | 有限 RetryOnConflict，每次直读并重新计算。耗尽后返回 error |
| Finalizer Patch | MergeFromWithOptimisticLock | 返回 error，下一轮重新读取和判断 |
| Status Update | ResourceVersion、Strict FieldValidation | 返回 error。快照冲突时不继续修改 Node |
| Lease Update | ResourceVersion | 返回 error，重新判断持有关系。续期失败取消本轮 |
| Lease Delete | UID + ResourceVersion 前置条件 | 返回 error，保留 Finalizer |
| Pod Eviction | Pod UID 前置条件 | 不对旧对象进行盲目重试，后续重新观测 |

Node Patch 的 taint 列表会整体替换，因此必须基于最新 Node 重新计算。快照、Finalizer 等生命周期决策不通过刷新 ResourceVersion 后盲目重放旧判断。

### 9.2 保障与边界

| 机制 | 保障及限制 |
| --- | --- |
| 快照 + Finalizer | 支持重启后恢复，但仅保存初始调度状态，不保存完整 Node 或外部组件的维护意图。强制移除 Finalizer 会绕过清理 |
| Node UID 校验 | 检测单轮中的节点替换。未持久化 Node UID，跨轮同名节点重建后不能保证原始恢复基线仍适用 |
| APIReader + Cache | 关键判断使用直读，事件映射利用缓存。直读并不能让跨资源判断和后续写入原子化 |
| 双层 Lease | 分别协调 Manager 和节点操作。网络分区、进程暂停、时钟偏差及在途请求仍可能带来重叠，不提供严格 Fencing |
| Context 取消 | 限制后续工作，无法撤销 API Server 已接受的写请求 |
| 事件 + 定期复查 | 减少无效协调、修复状态漂移，不保证实时响应 |
| Cordon + NoSchedule | 限制常规调度，不阻止所有直接绑定、容忍污点或在途调度的 Pod |
| Eviction API + PDB | 保留自愿中断约束，PDB 可能长期阻塞，不能保证排空最终完成或应用始终可用 |

## 10. 默认运行参数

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

表中源码默认值不是已对外开放的运行时配置项。当前 DrainConfig 由 Manager 使用默认配置构造。节点 Lease 与 Manager 选举的时间参数不能混为一谈。

## 11. 测试策略

| 层级 | 验证内容 | 边界 |
| --- | --- | --- |
| 单元测试 | Predicate、事件映射、驱逐结果、Status、Lease、Context 取消、异常及并发处理 | 不依赖真实控制平面或 kubelet |
| envtest | 真实 API Server / etcd 下的准入、并发创建唯一性、Watch、Binding、节点漂移、状态更新及删除流程 | 不包含真实 scheduler、kubelet 等完整集群组件 |
| kind E2E | 真实集群维护生命周期、PDB、Pod 豁免与新增 Pod、并发维护、Leader 故障接管、滚动更新、Manager 自身节点维护 | 不构成生产级性能或可用性认证 |

[E2E 入口](test/e2e/smoke.sh) 在独立 kind 集群中运行，使用一个控制平面、五个 worker 和三个 Manager 副本。[环境准备脚本](test/e2e/setup.sh) 将 cert-manager 镜像地址改写到 `swr.cn-north-4.myhuaweicloud.com/ddn-k8s/quay.io/jetstack/`。运行前请确认该镜像源可访问且符合本地使用要求。脚本不复用已有同名集群，失败时输出诊断并尝试清理本次环境。

GitHub Actions 在 push 和 pull request 时执行 `go mod tidy` 与 `make test`。Race Detector 和 kind E2E 通过独立目标在本地运行。命令见 [README 开发与测试](README.md#开发与测试)。
