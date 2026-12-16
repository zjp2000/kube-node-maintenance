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
    RC -->|APIReader / CR Get| API
    NM -->|APIReader / Node Get + Patch| API
    DC -->|Pod List / Eviction| API
    LM -->|Lease API| API
    ST -->|CR / Status / Event API| API
```

| 组件 | 职责 | 源码 |
| --- | --- | --- |
| Controller Manager | 注册 Controller、Webhook、Scheme 及运行服务 | [cmd/main.go](cmd/main.go) |
| Reconciler | 协调维护生命周期、节点状态与清理 | [nodemaintenance_controller.go](internal/controller/nodemaintenance_controller.go) |
| Watch | 事件过滤与按节点名映射维护请求 | [watch.go](internal/controller/watch.go) |
| DrainManager | 单次 Pod 观测、有限并发 Eviction 与拒绝记录 | [drain_manager.go](internal/controller/drain_manager.go) |
| Lease 协调 | 申请、续期、取消与释放 | [lease.go](internal/controller/lease.go)、[pkg/lease](pkg/lease) |
| Status 管理 | 维护前快照、观测结果与状态同步 | [status.go](internal/controller/status.go) |
| Validating Webhook | 校验名称一致、创建时目标节点存在及目标节点不可变 | [internal/webhook/v1beta1](internal/webhook/v1beta1) |

Manager 启动时创建一个 ClientSet 和一个无状态 DrainManager，供所有协调轮次共享，保留 client-go 限流。Reconcile 入口和 Node 查询使用 APIReader 直读；只有事件映射使用 Manager Cache。DrainManager 的 ClientSet 仅用于 Pod 查询、过滤所需的资源查询和 Eviction。LeaseManager 使用独立的非缓存 Client。

Webhook 校验 CREATE / UPDATE 请求，不拦截 DELETE。创建时先校验 `spec.nodeName` 非空且等于 `metadata.name`，再通过 `APIReader` 携带准入请求的 Context 直接向 API Server 查询 Node。更新时检查名称约束并禁止修改 `spec.nodeName`，不查询 Node，因此即使节点已删除，仍可更新 CR 或清理 Finalizer。

CR 的唯一性由 API Server 保证，而不是由 Webhook 查询其他 CR 保证：同一节点的并发创建使用同一资源名称，最多一个成功，其他请求返回 `AlreadyExists`。Finalizer 尚未清理时，删除中的 CR 仍占用该名称。

### 1.1 Manager 高可用

- **Controller Active-Standby**：Deployment 默认运行三个 Manager，显式启用 controller-runtime 的 Lease 选举。各实例竞争同一个 `eb164861.zjp2000.github.io` Lease，保留 15 秒有效期、10 秒续约期限和 2 秒重试间隔。正常情况下仅 Leader 启动 4 个 Reconcile worker。
- **Webhook Active-Active**：所有实例都启动 Webhook、Metrics 和健康检查服务。就绪检查只依赖 Webhook Server 是否已启动，Standby 也可加入 Service；副本共享 TLS Secret，校验使用 APIReader 直读，不依赖 Controller Cache。
- **故障恢复**：Manager Lease 协调 KNM 实例，节点维护 Lease 协调使用同一协议的不同维护组件。新 Leader 通过 Informer 初始 List/Watch 重新入队，从 API Server 读取 CR、Node、Pod 和 Lease 继续维护或删除清理；不迁移内存队列。节点 Lease 使用固定的 `node-maintenance` HolderIdentity，新 Leader 可识别为 KNM 已持有并按需续期，不必等待 Lease 过期。
- **退出与滚动更新**：滚动更新允许增加一个 Pod，且不主动减少可用副本；Controller 切换期间仍可能短暂停顿。正常退出时 Manager 有 20 秒关停预算，Pod 终止宽限期为 30 秒；丢失领导权时不等待完整的关停预算。退出不主动释放 Manager Lease，由备用实例在 Lease 超时后接管，也不批量释放节点 Lease。
- **可用性边界**：软反亲和性优先跨节点调度，但允许同节点部署。Manager 不配置 PDB；若副本集中在故障或维护节点上，或同时维护多个承载副本的节点，所有实例仍可能同时不可用。
- **一致性边界**：两类 Lease 都不提供严格 Fencing。固定节点 Lease 持有者无法区分新旧 Leader；网络分区、进程暂停或在途请求可能造成写操作重叠。Context 取消、幂等协调和 API 并发前置条件降低风险，但不能撤销 API Server 已接受的请求。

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
| `blockedEvictions` | 本轮实际提交 Eviction 并收到 HTTP 429 的 Pod |
| `conditions` | 维护目标的观测结果，当前使用 Ready Condition |

`originalScheduling` 在单个 CR 生命周期内只采集一次。字段缺失表示本次请求尚未持久化快照，也未执行节点修改；字段非空表示节点可能已经被修改，即使控制器可能在写入快照后立即退出。

三份清单按 namespace/name/UID 稳定排序，UID 区分同名重建的 Pod。观测失败时保留最近一次可信的 Pending、Terminating 和 Blocked 清单，因此它们可能是历史信息。取得可信清单后，Blocked 仅记录本轮实际观察到的阻塞；未列出的 Pod 可能没有被尝试。

### 2.3 Ready Condition

Ready 描述维护目标是否在最近一次协调中得到确认，而不是任务是否永久完成。

| Reason | Ready | 含义 |
| --- | --- | --- |
| Draining | False | 仍有待驱逐或正在终止的目标 Pod |
| EvictionBlocked | False | 本轮 Eviction 收到 HTTP 429（PDB 拒绝或 API 限流等） |
| MaintenanceActive | True | 维护调度约束已设置，且待驱逐和正在终止的目标均已消失 |
| NodeNotFound | False | 确认目标节点不存在 |
| ReconcileError | Unknown | 其他协调操作失败，或 Lease 由其他组件持有 |
| LeaseLost | Unknown | Lease 续期失败 |

首次协调前可以没有 Ready Condition。每轮结束后统一提交观测，接受本轮执行期间 Ready 暂时滞后。只有可信清单确认排空、节点约束同步成功且 Lease 续期保护正常结束，才设置 Ready=True。除首次独立持久化快照外，每轮最多一次观测写入，无变化时零次；使用 Status 子资源、ResourceVersion 与严格字段校验。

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
| Node Patch 冲突 | 直读最新 Node 并重新计算，有限重试耗尽后返回 error |
| Finalizer、Status 或 Lease 更新冲突，以及 Lease 删除冲突 | 直接返回 error，交给下一轮重新读取并判断 |
| 仍有 Pending 或 Terminating Pod、收到 429、耗尽单轮预算 | 5 秒后复查 |
| Pod List 或驱逐前 CR 检查返回普通错误、Eviction 非预期错误 | 返回 error，WorkQueue 限速重试 |
| 维护就绪 | 1 分钟后复查 |
| 其他协调错误、Lease 续期失败 | 返回 error，WorkQueue 限速重试 |
| 非删除流程确认 Node 不存在 | 报告 NodeNotFound，不主动重试；Node Create 事件可重新触发 |

`RequeueAfter` 是延迟入队，不是最小重试间隔。Pod Watch 可以更早触发协调并重试仍处于 Pending 的 Pod，但不会取消已经运行的 Reconcile。

## 4. 节点维护生命周期

```mermaid
flowchart TD
    A[读取 NodeMaintenance] --> B{正在删除?}
    B -->|否| C[直接读取 Node]
    C --> P[确保 Finalizer 已持久化]
    P --> D[申请 Lease]
    D --> E{获得 Lease?}
    E -->|被占用| R[标记 Unknown 并定时重试]
    E -->|是| F[续期保护 / 重新读取 Node 并校验 UID]
    F --> G[持久化原始调度状态]
    G --> H[同一次 Patch 同步 Cordon 与 drain 污点]
    H --> I[查询一次 Pod / 必要时检查 CR 并提交 Eviction]
    I --> O[结束续期保护并统一更新观测 Status]
    O --> J{确认排空?}
    J -->|是| K[Ready=True / 定期复查]
    J -->|否| L[重试]
    B -->|是| M[执行删除清理]
    R --> A
    K --> A
    L --> A
```

图中省略了 API 错误及 Node 不存在等提前返回分支。

### 4.1 进入维护

1. Reconcile 用 APIReader 直读 CR，未进入删除时直读目标 Node。读取不到 Node 时不添加 Finalizer。
2. 确保 Finalizer 已持久化再获取 Lease。获得 Lease 后启动续期保护，重读 Node 并校验 UID。
3. 若尚无 `originalScheduling`，独立保存最新 Node 的原始调度状态。快照写入失败时不修改 Node；响应不确定时，下一轮以 API Server 的持久化结果为准。
4. 从最新 Node 计算并在同一次乐观锁 Patch 设置 `spec.unschedulable=true` 和 `nodemaintenance.zjp2000.github.io/drain:NoSchedule`，没有实际变化时不 Patch。遇到冲突重新查询 Node、校验 UID 并计算。
5. 在 Lease 保护下观测 Pod；有 Pending Pod 时直读 CR 验证仍有效，再提交 Eviction。结束续期保护后统一更新观测 Status。

Finalizer 基于本轮获取的 CR 及其 ResourceVersion 进行乐观锁 Patch。发生冲突时不局部重试，不刷新 ResourceVersion 后提交旧判断；WorkQueue 会限速重试。Node 操作使用 Lease 保护的工作 Context。

### 4.2 持续维护

Ready=True 后，CR 仍然存在，控制器继续监听 Pod 与 Node 事件并定期复查。每轮重新确认 Lease、同步调度约束并检查待驱逐 Pod。

发现新的驱逐目标后继续异步驱逐，观测 Status 在轮末更新。即使本轮所有请求均被接受，也要等下一轮的清单确认 Pod 已消失。

Cordon 与 NoSchedule 不能阻止所有 Pod 进入节点。直接指定 `spec.nodeName`、Binding API、容忍相关污点及在途调度均可能绕过常规调度约束。因此该机制提供持续维护与最终收敛尝试，而非实时、强制的安全隔离。

### 4.3 退出维护

删除带 Finalizer 的 CR 时，API Server 设置 `deletionTimestamp`。只有 Reconcile 直读的 CR 仍有 `foregroundDeleteNodeMaintenance` Finalizer 时才执行清理。

```mermaid
flowchart TD
    A[发现 deletionTimestamp / 直接读取 CR] --> B{存在自身 Finalizer?}
    B -->|否| Z[返回]
    B -->|是| S{OriginalScheduling 非空?}
    S -->|否| H[检查并释放自身持有的遗留 Lease]
    S -->|是| C{Node 存在?}
    C -->|否| H
    C -->|是| D[申请 Lease 并启动续期保护]
    D -->|被占用| R[保留 Finalizer / 重试]
    D -->|成功| E[重读并校验 Node UID / 按快照恢复]
    E --> F[结束续期保护]
    F --> H
    H --> I[移除自身 Finalizer]
```

节点恢复规则如下：

| 原始调度状态 | `spec.unschedulable` | 自定义 drain 污点 |
| --- | --- | --- |
| Uncordoned | 恢复为 false | 移除 |
| Cordoned | 保持或恢复为 true | 移除 |
| 缺失 | 不修改 | 不修改 |
| 非法 | 返回错误 | 不修改 |

不触碰其他污点。内置 `node.kubernetes.io/unschedulable:NoSchedule` 由 Kubernetes 节点控制器维护，KNM 不主动添加、移除或迁移清理。

没有快照时，不查询或修改 Node，不申请或续期 Lease，只处理可能遗留的 KNM Lease。快照非空且 Node 存在时，先取得 Lease 才能清理；非法的非空值不会按缺失处理。Node 不存在时直接处理遗留 Lease。节点恢复或续期失败时不释放 Lease；续期保护正常结束并释放自身 Lease 后才移除 Finalizer。删除流程不查询 Pod、不驱逐、不更新 Status。删除事件不会立即取消已经运行的 Reconcile；已经接受的 Eviction 不可撤回。

## 5. Pod 驱逐机制

### 5.1 无状态异步驱逐

`Observe` 每轮仅执行一次逻辑上的 Pod List（可能有分页），过滤并区分 Pending 和 Terminating。存在 Pending 时，Controller 直读 CR 验证存在、UID 一致、未删除且仍含自身 Finalizer，才调用 `Evict`。CR 失效时不驱逐、不提交观测 Status；验证和 Eviction 之间不提供原子性。Terminating Pod 不重复驱逐，最终删除由下一轮观测确认。

DrainManager 仅复用 kubectl drain 的 Pod 过滤：正常 DaemonSet Pod 和 mirror Pod 仍受豁免，无控制器、孤立 DaemonSet 及使用 emptyDir 的 Pod 按原规则处理。长期 Terminating 不会被按时间跳过。

| 配置 | 默认值 |
| --- | --- |
| 每轮最多并发 Eviction 请求 | 5 |
| 单次 Eviction 请求超时 | 5 秒 |
| 驱逐阶段总预算 | 15 秒，覆盖 Pod 观测、驱逐前 CR 检查与 Eviction |

所有 Pending Pod 均可参与本轮驱逐，不保证在预算内公平获得驱逐机会。并发上限只针对本轮 Eviction 请求，不是整个 Operator 的全局上限，也不限制同时处于 Terminating 状态的 Pod 数量。

每轮驱逐 Context 从 Lease Work Context 派生，单个请求再设超时；取消或预算耗尽时停止派发并等待已启动的请求退出。单轮预算耗尽交给下一轮；若尚无可信清单，保留上一次清单并记录 Ready=Unknown。单请求超时是操作错误，父 Context 取消则终止本轮。预算不是整个 Reconcile 的硬性上限，也不包含跨轮的 Pod 优雅终止时间。

### 5.2 Eviction API 与 PDB

直接调用 `policy/v1` Eviction，携带 UID 前置条件，保留 Pod 的优雅终止语义。API 不可用时报告错误，不降级成 Pod DELETE，不移除 Pod Finalizer。接受请求并不代表 Pod 已删除；只有完整观测确认目标全部消失后才标记 Ready。

PDB 拒绝和 API 限流都可能返回 HTTP 429，因此不是每条 `EvictionBlocked` 都来自 PDB。Blocked 仅记录本轮实际收到的 429。Forbidden、Invalid、NotFound 等作为操作错误；NotFound 可能是 Eviction 子资源不可用，下轮用 Pod List 确认 Pod 是否已消失。不监听 PDB，后续由 Pod/Node Watch 或定时协调重试。

## 6. Lease 协调机制

节点维护 Lease 用于协调遵循同一协议的节点操作组件，与 Controller Manager 的 Leader Election 相互独立。Leader Election 管理 Manager 实例，节点维护 Lease 管理目标节点的协作式操作权限。

### 6.1 Lease 申请

| 参数 | 当前值 |
| --- | --- |
| 命名空间 | `node-coordination`（支持 `LEASE_NAMESPACE`） |
| 名称 | `node-<节点名>` |
| HolderIdentity | `node-maintenance` |
| 有效期 | 5 分钟 |
| 申请及单次续期超时 | 10 秒 |
| 竞争重试间隔 | 5 秒 |
| 续期间隔 | 30 秒 |

LeaseManager 初始化时固定有效期。`Acquire(ctx, node)` 仅管理 Node Lease，OwnerReference 使用 Node UID。根据 HolderIdentity、RenewTime 和 LeaseDurationSeconds 判断持有关系。不存在时创建，自己持有时按需续期（有效期配置变化时，下次申请即更新），其他持有者过期后尝试接管；被其他有效持有者占用时返回 `AlreadyHeldError`。申请时遇到 Lease 创建竞争（`AlreadyExists`）也不视为获得 Lease；续期时遇到该错误则取消本轮工作。只有初始化 Lease Namespace 时将 `AlreadyExists` 视为成功。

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
        loop 每 30 秒（本轮仍在运行时）
            G->>L: Acquire(ctx, node)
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

本轮退出时主动取消 Context 并等待 goroutine 结束，避免续期任务泄漏及错误读取竞态。续期错误优先返回，正常维护中原始 Reconcile Context 有效时记录 `Unknown / LeaseLost`，后续重新申请 Lease。

原始调度快照使用 workCtx 持久化；普通观测 Status 使用原始 Reconcile Context。正常维护轮次结束时不释放 Lease，下一轮重新确认所有权；续期 goroutine 仅保护当前轮次，不跨 Reconcile 驻留。

### 6.3 Lease 释放

退出维护时，在完成必要的节点清理并停止续期后调用 `Release(ctx, nodeName)`，即使同名 Node 已不存在也能检查 Lease。Lease 不存在、没有持有者或属于其他控制器时，不删除也不接管，即使它已过期。属于 KNM 时使用 UID 和 ResourceVersion 前置条件删除，防止读取后 Lease 被替换或接管时误删；冲突时保留 Finalizer 并重试。

Lease 使用固定的 `node-maintenance` HolderIdentity，不区分 CR UID 或 Manager 实例。此模型依赖同节点单一维护请求、其他控制器不复用该身份，以及 KNM 正常情况下由 Leader 协调。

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
| kind E2E | 真实集群中的维护生命周期、PDB 阻塞与恢复、Pod 驱逐豁免、准入校验与节点恢复，以及 Manager 副本分布、滚动更新、Leader 自驱逐和维护/删除故障恢复 |

测试入口：`make test`、`make test-e2e`。相关代码见 [internal/controller](internal/controller)、[internal/webhook/v1beta1](internal/webhook/v1beta1) 和 [test/e2e](test/e2e)。envtest 不包含真实 kubelet 和 scheduler；现有测试不构成生产级可用性或性能认证。
