# Kubernetes 调度器架构深度分析

> 基于 Kubernetes 源码的调度系统全面解析，面向字节跳动 AML-Data 后端编排调度工程师岗位面试准备。

---

## 一、Kubernetes 整体架构概览

```mermaid
graph TB
    subgraph ControlPlane["控制面 Control Plane"]
        API["API Server<br/>集群网关 / etcd 前端"]
        ETCD["etcd<br/>分布式键值存储"]
        SCHED["kube-scheduler<br/>调度器"]
        CM["kube-controller-manager<br/>控制器管理器"]
    end

    subgraph WorkerNode["工作节点 Worker Node"]
        KL["kubelet<br/>节点代理"]
        KP["kube-proxy<br/>网络代理"]
        CRI["Container Runtime<br/>容器运行时 (containerd/CRI-O)"]
        POD["Pod"]
    end

    API <-->|"Watch/List"| SCHED
    API <-->|"Read/Write"| ETCD
    API <-->|"Watch/Update"| CM
    API <-->|"Watch/Report"| KL
    SCHED -->|"Bind Pod → Node"| API
    KL -->|"CRI gRPC"| CRI
    CRI --> POD
    KL --> KP

    style ControlPlane fill:#e8f4fd,stroke:#3498db,color:#2c3e50
    style WorkerNode fill:#eafaf1,stroke:#27ae60,color:#2c3e50
    style SCHED fill:#f9e0e0,stroke:#e74c3c,color:#c0392b
```

---

## 二、调度器核心架构

### 2.1 核心组件关系图

```mermaid
graph LR
    subgraph Scheduler["kube-scheduler 进程"]
        direction TB
        SQ["SchedulingQueue<br/>三级调度队列"]
        SC["Scheduler Cache<br/>节点/Pod 缓存"]
        FW["Scheduling Framework<br/>插件框架"]
        PR["Profiles<br/>调度配置集"]
        EXT["Extenders<br/>HTTP 扩展器"]
        AD["API Dispatcher<br/>异步 API 调度"]
    end

    INF["Informers<br/>资源监听器"]
    APIS["API Server"]

    INF -->|"Pod/Node/PV 事件"| SQ
    INF -->|"状态同步"| SC
    SQ -->|"NextPod()"| FW
    SC -->|"Snapshot"| FW
    FW -->|"Bind 请求"| APIS
    FW <-->|"扩展调用"| EXT
    FW -->|"异步 API"| AD
    AD --> APIS
    PR -->|"插件配置"| FW

    style Scheduler fill:#eaf2f8,stroke:#2980b9,color:#2c3e50
    style FW fill:#fadbd8,stroke:#e74c3c,color:#c0392b
```

### 2.2 关键源码文件

| 文件路径 | 代码行数 | 职责 |
|---------|---------|------|
| `pkg/scheduler/scheduler.go` | ~685 | Scheduler 主结构体与初始化 |
| `pkg/scheduler/schedule_one.go` | ~1335 | 完整调度流程实现 |
| `pkg/scheduler/framework/runtime/framework.go` | ~2269 | 插件框架运行时 |
| `pkg/scheduler/backend/cache/cache.go` | - | 内存缓存实现 |
| `pkg/scheduler/backend/queue/scheduling_queue.go` | - | 三级调度队列 |
| `pkg/scheduler/framework/types.go` | - | 框架类型与事件处理 |
| `cmd/kube-scheduler/app/` | - | 调度器应用启动 |

### 2.3 Scheduler 核心结构体

```go
// pkg/scheduler/scheduler.go
type Scheduler struct {
    Cache                    internalcache.Cache       // 节点/Pod 内存缓存
    Extenders                []fwk.Extender            // HTTP 扩展器列表
    NextPod                  func() *QueuedPodInfo     // 从队列获取下一个 Pod
    FailureHandler           FailureHandlerFn          // 调度失败处理
    SchedulePod              func() (ScheduleResult, error) // 调度逻辑入口
    SchedulingQueue          internalqueue.SchedulingQueue  // 调度队列
    APIDispatcher            *apidispatcher.APIDispatcher   // 异步 API
    Profiles                 profile.Map               // 多调度器配置
    nodeInfoSnapshot         *internalcache.Snapshot   // 节点信息快照
    percentageOfNodesToScore int32                     // 评分节点百分比
}
```

---

## 三、调度队列 (SchedulingQueue) —— 三级队列模型

```mermaid
graph TB
    subgraph Queue["SchedulingQueue 三级队列"]
        AQ["activeQ<br/>就绪队列<br/>(heap, 按优先级排序)"]
        BQ["backoffQ<br/>退避队列<br/>(指数退避等待)"]
        UQ["unschedulablePods<br/>不可调度队列<br/>(最多等待 5 分钟)"]
    end

    NEW["新 Pod 到达"] -->|"Add()"| AQ
    AQ -->|"Pop()"| SCHED["调度循环"]
    SCHED -->|"调度失败"| BQ
    BQ -->|"退避时间到"| AQ
    SCHED -->|"持续不可调度"| UQ
    UQ -->|"集群事件触发<br/>MoveAllToActiveOrBackoffQueue()"| AQ
    UQ -->|"超过 5 分钟"| BQ

    style AQ fill:#d5f5e3,stroke:#27ae60,color:#1e8449
    style BQ fill:#fef9e7,stroke:#f39c12,color:#7d6608
    style UQ fill:#fdedec,stroke:#e74c3c,color:#c0392b
```

**核心接口方法:**

```go
type SchedulingQueue interface {
    Add(ctx, pod)                                    // 入队
    Pop(logger) (*QueuedPodInfo, error)              // 阻塞出队
    Done(types.UID)                                  // 标记完成
    Activate(logger, pods)                           // 移入就绪队列
    AddUnschedulableIfNotPresent(logger, pod, cycle) // 移入不可调度队列
    SchedulingCycle() int64                          // 当前调度周期
    MoveAllToActiveOrBackoffQueue(logger, event, oldObj, newObj) // 事件触发重调度
}
```

**QueueSort 插件** 决定 Pod 在 activeQ 中的排序优先级，默认按 `PriorityClass` 排序。

---

## 四、缓存系统 (Cache) —— 双层缓存架构

```mermaid
graph LR
    subgraph CacheSystem["双层缓存"]
        L1["Layer 1: CacheImpl<br/>实时内存缓存<br/>(RWMutex 保护)"]
        L2["Layer 2: Snapshot<br/>调度周期快照<br/>(一致性视图)"]
    end

    EVENTS["集群事件<br/>(Informer)"] -->|"AddNode/UpdatePod/..."| L1
    L1 -->|"UpdateSnapshot()"| L2
    L2 -->|"只读访问"| FW["Filter/Score 插件"]

    style L1 fill:#d6eaf8,stroke:#2e86c1,color:#1a5276
    style L2 fill:#e8daef,stroke:#8e44ad,color:#6c3483
```

### Pod 状态机

```mermaid
stateDiagram-v2
    [*] --> Initial: Pod 创建
    Initial --> Assumed: assume() 调度假定
    Assumed --> Added: kubelet 确认绑定
    Assumed --> Initial: forget() 绑定失败回滚
    Added --> Updated: 状态更新
    Updated --> Added: 持续更新
    Added --> Deleted: Pod 删除
    Updated --> Deleted: Pod 删除
```

**关键设计 —— Assume 模式：**
- 调度器在选定节点后立即在缓存中"假定" Pod 已被调度（不等绑定完成）
- 绑定异步执行，成功后 `Assumed → Added`
- 绑定失败则 `forget()`，解除假定状态并重新入队
- **目的：** 提高调度吞吐量，避免串行等待绑定

---

## 五、调度框架 (Scheduling Framework) —— 插件化架构

### 5.1 扩展点 (Extension Points) 全景图

```mermaid
graph TB
    subgraph SchedulingCycle["调度周期 (同步, 串行)"]
        PE["PreEnqueue<br/>入队前过滤"]
        QS["QueueSort<br/>队列排序"]
        PF["PreFilter<br/>预过滤"]
        F["Filter<br/>节点过滤<br/>(并行, 每节点)"]
        POF["PostFilter<br/>后过滤/抢占"]
        PS["PreScore<br/>预评分"]
        S["Score<br/>节点评分<br/>(并行, 每节点)"]
        N["Normalize Score<br/>评分归一化"]
        R["Reserve<br/>资源预留"]
        P["Permit<br/>准入控制<br/>(可等待)"]
    end

    subgraph BindingCycle["绑定周期 (异步, 并行 goroutine)"]
        PBP["PreBind Preflight<br/>绑定前预检"]
        WP["WaitOnPermit<br/>等待准入完成"]
        PB["PreBind<br/>绑定前处理"]
        B["Bind<br/>执行绑定"]
        POB["PostBind<br/>绑定后清理"]
    end

    PE --> QS --> PF --> F --> POF --> PS --> S --> N --> R --> P
    P --> PBP --> WP --> PB --> B --> POB

    F -.- |"失败"| POF
    R -.- |"失败"| UR["Unreserve<br/>回滚预留"]
    B -.- |"失败"| UR

    style SchedulingCycle fill:#fdf2e9,stroke:#e67e22,color:#784212
    style BindingCycle fill:#eafaf1,stroke:#27ae60,color:#1e8449
    style F fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style S fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style B fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 5.2 各扩展点详解

| 扩展点 | 执行方式 | 输入 | 输出 | 典型插件 |
|--------|---------|------|------|---------|
| **PreEnqueue** | 串行 | Pod | 允许/拒绝 | DynamicResources |
| **QueueSort** | 比较器 | 两个 Pod | 优先级排序 | PrioritySort |
| **PreFilter** | 串行 | Pod | 状态 + CycleState | NodeResources, InterPodAffinity |
| **Filter** | **并行(每节点)** | Pod + Node | 可行/不可行 | NodeName, NodePorts, NodeAffinity, Taint/Toleration |
| **PostFilter** | 串行 | Pod + 不可行节点 | 抢占决策 | DefaultPreemption |
| **PreScore** | 串行 | Pod + 可行节点列表 | CycleState | InterPodAffinity |
| **Score** | **并行(每节点)** | Pod + Node | 0-100 分 | NodeAffinity, ImageLocality, NodeResources |
| **Reserve** | 串行 | Pod + Node | 预留确认 | DynamicResources, VolumeBinding |
| **Permit** | 串行(可阻塞) | Pod | 允许/拒绝/等待 | GangScheduling |
| **PreBind** | 串行 | Pod + Node | 绑定前准备 | VolumeBinding, DynamicResources |
| **Bind** | 串行(首个成功即停) | Pod + Node | 绑定结果 | DefaultBinder |
| **PostBind** | 串行 | Pod + Node | 通知 | - |

### 5.3 Framework 核心实现

```go
// pkg/scheduler/framework/runtime/framework.go
type frameworkImpl struct {
    preEnqueuePlugins   []fwk.PreEnqueuePlugin
    queueSortPlugins    []fwk.QueueSortPlugin
    preFilterPlugins    []fwk.PreFilterPlugin
    filterPlugins       []fwk.FilterPlugin
    postFilterPlugins   []fwk.PostFilterPlugin
    preScorePlugins     []fwk.PreScorePlugin
    scorePlugins        []fwk.ScorePlugin
    reservePlugins      []fwk.ReservePlugin
    preBindPlugins      []fwk.PreBindPlugin
    bindPlugins         []fwk.BindPlugin
    postBindPlugins     []fwk.PostBindPlugin
    permitPlugins       []fwk.PermitPlugin

    registry            Registry              // 插件注册中心
    snapshotSharedLister fwk.SharedLister     // 快照共享
    waitingPods         *waitingPodsMap        // 等待 Permit 的 Pod
    parallelizer        fwk.Parallelizer       // 并行执行器
    apiDispatcher       *apidispatcher.APIDispatcher
}
```

---

## 六、完整调度流程——ScheduleOne()

```mermaid
sequenceDiagram
    participant Q as SchedulingQueue
    participant S as Scheduler
    participant C as Cache
    participant F as Framework
    participant E as Extenders
    participant API as API Server

    rect rgb(232, 244, 253)
    Note over S: 调度循环 (同步)
    Q->>S: Pop() 获取待调度 Pod
    S->>C: UpdateSnapshot() 获取最新节点快照
    S->>F: RunPreFilterPlugins(pod)
    F-->>S: CycleState + 状态

    loop 每个节点 (并行)
        S->>F: RunFilterPlugins(pod, node)
        F-->>S: 可行/不可行
    end

    S->>E: findNodesThatPassExtenders()
    E-->>S: 过滤后的可行节点

    alt 无可行节点
        S->>F: RunPostFilterPlugins() → 抢占
        F-->>S: 抢占结果 (驱逐 victim pods)
    end

    S->>F: RunPreScorePlugins(pod, feasibleNodes)

    loop 每个可行节点 (并行)
        S->>F: RunScorePlugins(pod, node) → 0-100
    end

    Note over S: 选择最高分节点

    S->>C: assume(pod, selectedNode)
    S->>F: RunReservePlugins(pod, node)
    S->>F: RunPermitPlugins(pod, node)
    end

    rect rgb(234, 250, 241)
    Note over S: 绑定周期 (异步 goroutine)
    S->>F: WaitOnPermit(pod)
    S->>F: RunPreBindPlugins(pod, node)
    S->>F: RunBindPlugins(pod, node)
    F->>API: Bind(pod, node)
    API-->>F: 绑定结果

    alt 绑定成功
        S->>F: RunPostBindPlugins(pod, node)
    else 绑定失败
        S->>F: RunReservePluginsUnreserve()
        S->>C: forget(pod)
        S->>Q: 重新入队 (backoff)
    end
    end
```

### 调度算法核心流程 (代码层面)

```
ScheduleOne()
├── scheduleOnePod() / scheduleOnePodGroup()
│
├── schedulingCycle()
│   ├── UpdateSnapshot()                    ← 刷新缓存快照
│   ├── schedulingAlgorithm()
│   │   ├── findNodesThatFitPod()
│   │   │   ├── RunPreFilterPlugins()       ← 预过滤
│   │   │   ├── findNodesThatPassFilters()  ← 并行过滤
│   │   │   │   └── RunFilterPlugins()      ← 每节点
│   │   │   └── findNodesThatPassExtenders() ← HTTP 扩展过滤
│   │   └── prioritizeNodes()
│   │       ├── RunPreScorePlugins()        ← 预评分
│   │       ├── RunScorePlugins()           ← 并行评分
│   │       └── Extender scoring            ← 扩展评分
│   │
│   └── prepareForBindingCycle()
│       ├── assumeAndReserve()
│       │   ├── assume()                    ← 缓存假定
│       │   └── RunReservePluginsReserve()  ← 资源预留
│       └── RunPermitPlugins()              ← 准入控制
│
└── bindingCycle() [async goroutine]
    ├── WaitOnPermit()                      ← 等待准入
    ├── RunPreBindPlugins()                 ← 绑定前准备
    ├── bind() → RunBindPlugins()           ← 执行绑定
    └── RunPostBindPlugins()                ← 绑定后清理
```

---

## 七、内置插件体系

### 7.1 插件分类

```mermaid
graph TB
    subgraph FilterPlugins["过滤类插件"]
        NName["NodeName<br/>节点名匹配"]
        NPorts["NodePorts<br/>端口可用性"]
        NUn["NodeUnschedulable<br/>不可调度标记"]
        NA["NodeAffinity<br/>节点亲和性"]
        TA["TaintToleration<br/>污点容忍"]
        NR["NodeResources<br/>CPU/Memory/扩展资源"]
        IPA["InterPodAffinity<br/>Pod 间亲和"]
        PTS["PodTopologySpread<br/>拓扑分布"]
        NVL["NodeVolumeLimits<br/>卷挂载限制"]
        VB["VolumeBinding<br/>存储卷绑定"]
        DR["DynamicResources<br/>动态资源"]
    end

    subgraph ScorePlugins["评分类插件"]
        NA2["NodeAffinity<br/>亲和性评分"]
        IPA2["InterPodAffinity<br/>Pod 间亲和评分"]
        IL["ImageLocality<br/>镜像本地性"]
        NR2["NodeResources<br/>资源均衡评分"]
        PTS2["PodTopologySpread<br/>拓扑均匀评分"]
    end

    subgraph SpecialPlugins["特殊插件"]
        DB["DefaultBinder<br/>标准绑定"]
        DP["DefaultPreemption<br/>抢占策略"]
        GS["GangScheduling<br/>Pod 组调度"]
        DR2["DynamicResources<br/>DRA 资源分配"]
    end

    style FilterPlugins fill:#fdedec,stroke:#e74c3c,color:#943126
    style ScorePlugins fill:#d6eaf8,stroke:#2980b9,color:#1a5276
    style SpecialPlugins fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 7.2 核心插件功能说明

| 插件名 | 扩展点 | 功能说明 | 面试要点 |
|--------|--------|---------|---------|
| **NodeResources** | Filter + Score | 检查节点 CPU/Memory/扩展资源是否满足 Pod 请求 | `Fit` vs `MostAllocated` vs `LeastAllocated` 评分策略 |
| **NodeAffinity** | Filter + Score | 基于标签的节点亲和/反亲和调度 | `requiredDuringScheduling` vs `preferredDuringScheduling` |
| **InterPodAffinity** | PreFilter + Filter + PreScore + Score | Pod 间亲和性与反亲和性 | 拓扑域 (topologyKey) 概念 |
| **PodTopologySpread** | PreFilter + Filter + PreScore + Score | 跨拓扑域的 Pod 均匀分布 | `maxSkew`, `whenUnsatisfiable` |
| **TaintToleration** | Filter + Score | 污点与容忍调度 | NoSchedule / PreferNoSchedule / NoExecute |
| **DefaultPreemption** | PostFilter | 抢占逻辑：驱逐低优先级 Pod 释放资源 | PDB (Pod Disruption Budget) 保护 |
| **VolumeBinding** | PreFilter + Filter + Reserve + PreBind | PV/PVC 绑定感知调度 | 延迟绑定 (WaitForFirstConsumer) |
| **DynamicResources** | 全链路 | DRA 动态资源分配 (GPU 等) | ResourceClaim / DeviceClass |
| **GangScheduling** | Permit | Pod 组原子调度 | 分布式训练场景 all-or-nothing |

---

## 八、并发模型与性能优化

### 8.1 并发架构

```mermaid
graph TB
    subgraph MainLoop["主调度循环 (单 goroutine)"]
        SO["ScheduleOne()"]
    end

    subgraph Parallel["并行执行"]
        F1["Filter Node 1"]
        F2["Filter Node 2"]
        FN["Filter Node N"]
        S1["Score Node 1"]
        S2["Score Node 2"]
        SN["Score Node N"]
    end

    subgraph Binding["绑定 goroutine (并行)"]
        B1["Bind Pod A"]
        B2["Bind Pod B"]
        BN["Bind Pod N"]
    end

    subgraph Background["后台 goroutine"]
        BG1["backoffQ 定时器"]
        BG2["unschedulable 超时"]
        BG3["Metrics 采集"]
    end

    SO --> F1 & F2 & FN
    SO --> S1 & S2 & SN
    SO --> B1 & B2 & BN

    style MainLoop fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style Parallel fill:#d6eaf8,stroke:#2980b9,color:#1a5276
    style Binding fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 8.2 性能优化策略

| 优化策略 | 实现方式 | 效果 |
|---------|---------|------|
| **percentageOfNodesToScore** | 只对部分节点评分 (默认 50%) | 大集群评分加速 |
| **Assume 模式** | 调度与绑定分离 | 调度吞吐量翻倍 |
| **并行过滤/评分** | 默认 16 个 worker 线程 | 节点级并行处理 |
| **事件驱动重调度** | QueueingHints 避免无效重调度 | 减少不必要的调度周期 |
| **快照隔离** | 每周期创建一致性快照 | 避免读锁竞争 |
| **异步绑定** | 绑定在独立 goroutine | 主循环不被阻塞 |
| **批量 API 调用** | APIDispatcher 批量请求 | 减少 API Server 压力 |

---

## 九、抢占 (Preemption) 机制

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant PF as PostFilter (DefaultPreemption)
    participant C as Cache
    participant API as API Server

    Note over S: Pod P 调度失败 (所有节点不可行)
    S->>PF: RunPostFilterPlugins(pod P)

    PF->>PF: 1. 筛选候选节点
    Note over PF: 模拟驱逐低优先级 Pod<br/>检查是否能腾出资源

    PF->>PF: 2. 选择最优抢占节点
    Note over PF: 优先：<br/>- 违反 PDB 最少<br/>- 被驱逐 Pod 最高优先级最低<br/>- 被驱逐实际数量最少

    PF->>API: 3. 设置 Pod P 的 nominatedNodeName
    PF->>API: 4. 删除 victim Pods (优雅终止)

    Note over S: 下一周期重新调度 Pod P<br/>到 nominated 节点
```

### 抢占关键概念

- **优先级 (PriorityClass):** 每个 Pod 可配置优先级，高优先级 Pod 可以抢占低优先级 Pod
- **PDB (Pod Disruption Budget):** 保护可用性，限制可同时驱逐的 Pod 数量
- **NominatedNode:** 抢占后标记 Pod 的预期节点，但不保证绑定
- **优雅终止:** 被抢占 Pod 有 `terminationGracePeriodSeconds` 进行清理

---

## 十、多调度器与 Scheduler Profile

```mermaid
graph TB
    subgraph Profiles["调度器进程"]
        P1["Profile: default-scheduler<br/>标准配置"]
        P2["Profile: gpu-scheduler<br/>GPU 优化配置"]
        P3["Profile: batch-scheduler<br/>批处理优化"]
    end

    POD1["Pod A<br/>schedulerName: default-scheduler"] --> P1
    POD2["Pod B<br/>schedulerName: gpu-scheduler"] --> P2
    POD3["Pod C<br/>schedulerName: batch-scheduler"] --> P3

    style Profiles fill:#fdf2e9,stroke:#e67e22,color:#784212
```

- 同一个 kube-scheduler 进程可以运行多个 Profile
- 每个 Profile 有独立的插件配置和参数
- Pod 通过 `spec.schedulerName` 选择调度器 Profile
- 支持部署多个独立的 kube-scheduler 实例

---

## 十一、Extender (外部扩展器)

```mermaid
graph LR
    SCHED["Scheduler"] -->|"HTTP POST"| EXT["Extender Server"]
    EXT -->|"过滤/评分结果"| SCHED

    subgraph ExtenderAPI["Extender API"]
        FE["Filter Endpoint<br/>/filter"]
        SE["Score Endpoint<br/>/prioritize"]
        BE["Bind Endpoint<br/>/bind"]
        PE["Preempt Endpoint<br/>/preempt"]
    end

    style ExtenderAPI fill:#fef9e7,stroke:#f39c12,color:#7d6608
```

- **Extender** 是旧的扩展机制，通过 HTTP Webhook 与外部服务通信
- 支持自定义 Filter、Score、Bind、Preempt 逻辑
- **局限：** 每次调度都有网络开销，性能不如内置插件
- **推荐：** 新功能优先使用 Scheduling Framework 插件

---

## 十二、与字节 Godel Scheduler 的对比

| 特性 | Kubernetes Scheduler | Godel Scheduler (字节) |
|------|---------------------|----------------------|
| **调度模型** | 单调度器 + 多 Profile | 两级调度 (Scheduler + Dispatcher) |
| **队列模型** | 三级队列 (active/backoff/unschedulable) | 多队列 + 优先级分区 |
| **扩展机制** | Scheduling Framework (插件) | 插件 + 策略引擎 |
| **Gang Scheduling** | 社区版较新支持 | 深度原生支持 |
| **资源混部** | 基本支持 | 在离线混部、弹性调度 |
| **多集群** | 依赖外部工具 (Karmada/Federation) | 内置跨集群调度 |
| **关注场景** | 通用容器编排 | ML 训练/推理 + 在线服务 |

---

## 十三、面试考点总结

### 高频考点

#### 1. 调度流程
- **Q:** 描述一个 Pod 从创建到运行的完整调度流程。
- **A:** 可以按**控制面**和**数据面/节点侧**两段来记。控制面负责“看见 Pod、选节点、写回绑定结果”，数据面负责“在目标节点真正把 Pod 跑起来”。完整链路是：Pod 创建 → API Server 准入并写入 etcd → scheduler informer 监听到未调度 Pod → activeQ 入队 → Pop → PreFilter → Filter → PostFilter(必要时抢占) → Score → 选出节点 → AssumePod → Reserve / Permit → [异步] PreBind → Bind(回写 API Server 的 `spec.nodeName`)；之后目标节点 kubelet watch 到已绑定 Pod，执行 SyncPod，完成卷挂载、sandbox 创建、网络配置、镜像拉取、容器创建与启动，最后上报 PodStatus，Pod 进入 Running。

```mermaid
flowchart TD
    subgraph CP[Control Plane]
        direction TB

        subgraph API[API Server]
            A1[Receive Pod creation request]
            A2[Admission and validation]
            A3[Persist to etcd\nPod: Pending]
            A4[Update spec.nodeName]
            A5[Update PodStatus / PodScheduled]
        end

        subgraph SCHED[kube-scheduler]
            S1[Informer watches unscheduled Pods]
            S2[Enqueue into SchedulingQueue activeQ]
            S3[Pop Pod from queue]
            S4[UpdateSnapshot]
            S5[PreFilter]
            S6[Filter]
            S7[PostFilter / Preemption]
            S8[Score]
            S9[Select target node]
            S10[AssumePod]
            S11[Reserve]
            S12[Permit]
            S13[PreBind]
            S14[Bind]
        end
    end

    subgraph DP[Data Plane / Node Side]
        direction TB

        subgraph KLET[kubelet]
            K1[Watch bound Pod]
            K2[SyncPod]
            K3[Prepare cgroups / volumes / secrets / configmaps]
            K4[Report PodStatus]
        end

        subgraph RT[CRI + CNI]
            R1[RunPodSandbox]
            R2[Configure Pod networking]
            R3[Pull images]
            R4[CreateContainer]
            R5[StartContainer]
        end
    end

    A1 --> A2 --> A3
    A3 --> S1 --> S2 --> S3 --> S4 --> S5 --> S6
    S6 --> D1{Any feasible nodes?}
    D1 -- No --> S7
    S7 --> D2{Retry possible after preemption?}
    D2 -- Yes --> S2
    D2 -- No --> U1[Move to unschedulable / backoff queue]
    D1 -- Yes --> S8 --> S9 --> S10 --> S11 --> S12
    S12 --> D3{Permit approved?}
    D3 -- No --> U2[Unreserve / ForgetPod / requeue]
    U2 --> S2
    D3 -- Yes --> S13 --> S14 --> A4 --> A5
    A5 --> K1 --> K2 --> K3 --> R1 --> R2 --> R3 --> R4 --> R5 --> K4 --> P1[Pod Running]

    style CP fill:#eef7ff,stroke:#4a90e2,color:#1f3b57
    style DP fill:#eefaf1,stroke:#34a853,color:#1f4d2f
    style API fill:#f8fbff,stroke:#4a90e2,color:#1f3b57
    style SCHED fill:#fff7e8,stroke:#f5a623,color:#6b4b16
    style KLET fill:#f8fff8,stroke:#34a853,color:#1f4d2f
    style RT fill:#fffaf2,stroke:#f2994a,color:#6a4213
    style P1 fill:#e8f7e8,stroke:#34a853,color:#1f4d2f
    style U1 fill:#fdecec,stroke:#d93025,color:#8a1c1c
    style U2 fill:#fdecec,stroke:#d93025,color:#8a1c1c
```

补一句最容易答错的点：**调度完成**发生在控制面的 `Bind` 结束时，**Pod 真正运行**发生在数据面的 `kubelet + CRI/CNI` 把 sandbox 和业务容器启动起来之后。

再补一张更容易回答“谁在什么阶段负责什么事”的职责边界图：

```mermaid
flowchart LR
    subgraph CMPTS[Pod Lifecycle Responsibility Boundaries]
        direction LR
        P0[Workload / Pod intent submitted]
        P1[Pod object created]
        P2[Pod selected for scheduling]
        P3[Pod bound to a node]
        P4[Pod sandbox and containers started]
        P5[Pod Running / Ready]
    end

    P0 --> P1 --> P2 --> P3 --> P4 --> P5

    subgraph APIS[API Server]
        direction TB
        A1[Accept requests]
        A2[Admission / validation]
        A3[Persist objects in etcd]
        A4[Expose watch / list stream]
        A5[Store binding and status updates]
    end

    subgraph CM[kube-controller-manager]
        direction TB
        C1[Create Pods from Deployment / Job / StatefulSet]
        C2[Maintain desired replicas and owner relationships]
        C3[Update node-related conditions and taints via controllers]
        C4[Coordinate attach / detach and other controller-side reconciliation]
    end

    subgraph SCH[kube-scheduler]
        direction TB
        S1[Watch unscheduled Pods]
        S2[Queue + PreFilter / Filter / Score]
        S3[Assume / Reserve / Permit / PreBind]
        S4[Bind Pod to Node]
    end

    subgraph KLT[kubelet]
        direction TB
        K1[Watch Pods assigned to this node]
        K2[SyncPod]
        K3[Mount volumes / prepare cgroups / invoke CRI and CNI]
        K4[Report PodStatus]
    end

    P0 -. controller creates Pod for higher-level workload .-> C1
    C1 --> P1

    P0 --> A1 --> A2 --> A3 --> P1
    A4 --> S1
    P1 --> S1 --> S2 --> S3 --> S4 --> A5 --> P3

    P3 --> K1 --> K2 --> K3 --> K4 --> A5 --> P4 --> P5

    C2 -. indirect lifecycle influence .-> P1
    C3 -. affects schedulability .-> S2
    C4 -. affects bind / startup readiness .-> K3

    style CMPTS fill:#ffffff,stroke:#c9d1d9,color:#1f2937
    style APIS fill:#eef7ff,stroke:#4a90e2,color:#1f3b57
    style CM fill:#fff4e8,stroke:#f2994a,color:#6a4213
    style SCH fill:#fff7e8,stroke:#f5a623,color:#6b4b16
    style KLT fill:#eefaf1,stroke:#34a853,color:#1f4d2f
    style P5 fill:#e8f7e8,stroke:#34a853,color:#1f4d2f
```

这张图想表达的核心是：`API Server` 是统一状态入口和存储中枢，`scheduler` 只负责“选节点并绑定”，`kubelet` 负责“在节点上真正把 Pod 跑起来”，而 `kube-controller-manager` 更多是在创建 Pod 和维护外围条件上**间接影响**这条主链路。

#### 2. 调度框架
- **Q:** Scheduling Framework 的设计思想是什么？相比 Extender 有何优势？
- **A:** 基于**扩展点 (Extension Point)** 的插件化架构。内部插件：零序列化开销、可访问缓存、在同一进程内；Extender：HTTP 调用、有网络开销、无法访问调度器内部状态。Framework 更灵活(12+ 扩展点)，更高性能，更易测试。

#### 3. 缓存一致性
- **Q:** Scheduler Cache 的 Assume 机制是如何保证一致性的？
- **A:** Assume 机制将调度与绑定解耦。调度完设置假定状态并立即更新缓存；绑定成功后由 Informer 事件确认 → 状态变为 Added；绑定失败则 forget() 回滚缓存。每个调度周期使用 Snapshot 做一致性视图。Informer 最终一致性保证缓存与 etcd 同步。

#### 4. 抢占机制
- **Q:** K8s 调度器的抢占机制如何工作？如何选择被驱逐的 Pod？
- **A:** PostFilter 扩展点触发 → 枚举候选节点 → 模拟驱逐低优先级 Pod → 检查资源是否满足 → 选择最优节点(PDB 违反最少、被驱逐 Pod 最高优先级最低、数量最少) → 设置 nominatedNodeName → 优雅删除 victim Pods。

#### 5. 性能优化
- **Q:** 大规模集群(10000+ 节点)下如何优化调度性能？
- **A:**
  - `percentageOfNodesToScore`：只对部分节点评分
  - 并行 Filter/Score (16 worker)
  - Assume + 异步绑定
  - Snapshot 隔离避免锁竞争
  - 事件驱动的 QueueingHints 减少无效重调度
  - APIDispatcher 批量 API 调用

### 深度考点

#### 6. Gang Scheduling
- **Q:** 如何实现分布式训练任务的 All-or-Nothing 调度？
- **A:** 通过 **Permit** 扩展点实现 Gang Scheduling。当 PodGroup 中部分 Pod 到达时，Permit 返回 Wait，直到同组所有 Pod 都通过 Filter/Score；全部就绪后一起 Allow 进入绑定。如果超时或部分失败，全部 Reject 回队列。K8s 社区版内置了 GangScheduling 插件。

#### 7. 资源混部
- **Q:** 如何实现在线服务与离线训练的资源混部？
- **A:**
  - **优先级抢占：** 在线服务高优先级，资源不足时可抢占离线任务
  - **Extended Resources：** 自定义资源类型(如 GPU 显存)
  - **DRA (Dynamic Resource Allocation)：** 动态分配 GPU 等异构资源
  - **QoS 分级：** Guaranteed > Burstable > BestEffort
  - **节点压力驱逐：** 资源紧张时按 QoS 反序驱逐
  - 字节 Godel：超卖 + 弹性资源池 + 基于负载的动态调整

#### 8. 多集群调度
- **Q:** 多机房/多地域/多云场景如何做调度适配？
- **A:**
  - **Karmada / ClusterFederation：** 上层策略决定 Pod 分发到哪个集群
  - **调度器内部：** 通过 NodeAffinity / TopologySpread 约束地域分布
  - **字节方案：** Godel Dispatcher 层做跨集群资源视图，Scheduler 层做集群内调度
  - 考虑因素：数据亲和性、网络延迟、资源价格、容灾

#### 9. AutoScaling
- **Q:** 如何实现基于不同模型负载的自动扩缩容？
- **A:**
  - **HPA (Horizontal Pod Autoscaler)：** 基于 CPU/Memory/自定义 Metrics
  - **VPA (Vertical Pod Autoscaler)：** 动态调整 Pod 资源请求
  - **Cluster Autoscaler：** 节点级别自动扩缩容
  - **KEDA：** 事件驱动的扩缩容 (队列深度/请求数)
  - **自定义方案：** 基于训练进度/推理延迟的模型感知 AutoScaling

### 场景题

#### 10. 设计题
- **Q:** 设计一个支持大规模 GPU 训练的调度系统，需要考虑哪些问题？
- **A 要点：**
  - 资源建模：GPU 型号/显存/拓扑 (NVLink/NVSwitch)
  - Gang Scheduling：all-or-nothing 保证训练一致性
  - 拓扑感知：同机同卡调度优化网络通信
  - 弹性训练：允许 worker 动态增减
  - 故障容错：checkpoint + 自动恢复
  - 资源碎片优化：装箱问题 (bin-packing) vs 均匀分布
  - 队列管理：公平共享 + 优先级 + 配额

---

## 十四、面试常见问题集

### 基础题

1. **K8s 调度器的核心职责是什么？与其他组件如何交互？**
2. **解释 Scheduling Framework 的 12 个扩展点。**
3. **三级调度队列 (activeQ / backoffQ / unschedulablePods) 各自的作用？**
4. **Filter 和 Score 的并行机制是如何实现的？**
5. **NodeAffinity vs InterPodAffinity vs PodTopologySpread 的区别？**

### 进阶题

6. **解释 Assume-Bind 分离模型及其对吞吐量的影响。**
7. **Scheduler Extender vs Scheduling Framework Plugin 的优劣对比。**
8. **如何实现自定义调度插件？写一个简单的 Filter 插件。**
9. **QueueingHints 是什么？如何避免不必要的重调度？**
10. **Scheduler Cache 的 Snapshot 机制如何保证一致性？**

### 高级题 (匹配 JD)

11. **如何设计一个支持在离线混部的调度策略？资源利用率如何优化？**
12. **K8s 调度器与 Godel Scheduler 的架构差异？各自适用场景？**
13. **在推荐/广告系统中，如何针对不同模型做负载建模和资源优化？**
14. **Multi-Cluster/多地域调度的一致性挑战和解决方案？**
15. **GPU 拓扑感知调度的实现方案？如何利用 DRA 管理 GPU 资源？**
16. **如何设计一个弹性、鲁棒的分布式训练 Runtime？Checkpoint 与故障恢复策略？**
17. **描述超大规模 Embedding 训练的调度挑战和解决方案。**
18. **推荐系统在线推理场景中，如何做流量调度和服务编排？**

---

## 附录：关键术语对照

| 英文术语 | 中文 | 含义 |
|---------|------|------|
| Scheduling Framework | 调度框架 | 插件化调度架构 |
| Extension Point | 扩展点 | 调度流程中的插件插入点 |
| Preemption | 抢占 | 高优先级 Pod 驱逐低优先级 Pod |
| PDB | Pod 干扰预算 | 保护服务可用性的驱逐限制 |
| DRA | 动态资源分配 | GPU 等异构资源的动态管理 |
| Gang Scheduling | 成组调度 | All-or-Nothing 原子调度 |
| Topology Spread | 拓扑分布 | 跨故障域均匀分布 Pod |
| Bin Packing | 装箱 | 尽量紧凑放置提高利用率 |
| Node Affinity | 节点亲和性 | 基于标签选择目标节点 |
| Taint/Toleration | 污点/容忍 | 条件性排斥机制 |
| QoS | 服务质量 | Guaranteed/Burstable/BestEffort |
| Informer | 资源监听器 | Watch API Server 的客户端 |
