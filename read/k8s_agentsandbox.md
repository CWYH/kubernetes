# Kubernetes Agent Sandbox 调度架构深度分析

> 基于 Kubernetes 源码的 Pod Sandbox、DRA（动态资源分配）及 Agent 调度系统全面解析。
> 面向字节跳动 AML-Data 后端编排调度工程师岗位面试准备。

---

## 一、概念澄清：什么是 Agent Sandbox？

在 Kubernetes 语境下，"Agent Sandbox" 涉及以下几个紧密相关的概念：

| 概念 | 位置 | 说明 |
|------|------|------|
| **Pod Sandbox** | kubelet → CRI | 容器运行时为 Pod 创建的隔离环境（网络命名空间、cgroup 等） |
| **DRA (Dynamic Resource Allocation)** | Scheduler + kubelet | 动态分配 GPU/ASIC 等异构资源的新框架 |
| **kubelet (节点代理 Agent)** | 每个节点运行 | 负责 Pod 生命周期管理、资源准备的节点级 Agent |
| **Device Plugin / DRA Plugin** | kubelet 插件 | 管理特定硬件设备的 gRPC 插件 |

```mermaid
graph TB
    subgraph Concepts["Agent Sandbox 概念层次"]
        PS["Pod Sandbox<br/>容器运行时隔离环境"]
        DRA["DRA<br/>动态资源分配框架"]
        KL["kubelet Agent<br/>节点级调度代理"]
        DP["Device/DRA Plugin<br/>设备管理插件"]
    end

    KL -->|"管理"| PS
    KL -->|"调用"| DRA
    DRA -->|"通过"| DP
    DP -->|"配置设备到"| PS

    style Concepts fill:#eaf2f8,stroke:#2980b9,color:#2c3e50
    style PS fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style DRA fill:#d6eaf8,stroke:#2980b9,color:#1a5276
```

---

## 二、Pod Sandbox 架构

### 2.1 Pod Sandbox 创建流程

```mermaid
sequenceDiagram
    participant API as API Server
    participant KL as kubelet
    participant CM as Container Manager
    participant KR as KubeRuntime Manager
    participant CRI as Container Runtime (containerd)

    API->>KL: Watch: Pod 绑定到本节点
    KL->>KL: syncPod() 同步 Pod 状态
    KL->>CM: PrepareResources(pod)
    Note over CM: DRA + Device Plugin 资源准备

    KL->>KR: SyncPod(pod)
    KR->>KR: createPodSandbox()
    KR->>KR: generatePodSandboxConfig()
    Note over KR: DNS / 网络 / 安全上下文 / cgroup

    KR->>CRI: RunPodSandbox(config)
    CRI-->>KR: sandboxID
    Note over CRI: 创建网络命名空间<br/>设置 cgroup<br/>初始化 pause 容器

    loop 每个容器
        KR->>KR: generateContainerConfig()
        KR->>CM: GetResources(pod, container)
        CM-->>KR: CDIDevices + Devices + Mounts
        KR->>CRI: CreateContainer(sandboxID, config)
        KR->>CRI: StartContainer(containerID)
    end
```

### 2.2 Pod Sandbox 核心代码

**文件：** `pkg/kubelet/kuberuntime/kuberuntime_sandbox.go`

```
createPodSandbox()
├── generatePodSandboxConfig()
│   ├── 基础配置: metadata, hostname, logDirectory
│   ├── DNS 配置: nameservers, search domains
│   ├── 端口映射: hostPort → containerPort
│   ├── applySandboxResources()  ← 平台特定资源
│   ├── generatePodSandboxLinuxConfig()
│   │   ├── SecurityContext (SELinux, AppArmor, Seccomp)
│   │   ├── NamespaceOptions (PID/IPC/Network 命名空间)
│   │   ├── Sysctls
│   │   └── CgroupParent
│   └── generatePodSandboxWindowsConfig() [Windows]
│       ├── GMSACredentialSpec
│       └── HostProcess 配置
│
└── runtimeService.RunPodSandbox(config)
    └── CRI gRPC 调用 → containerd/CRI-O
```

### 2.3 Sandbox Config 结构

```go
// CRI API: PodSandboxConfig
type PodSandboxConfig struct {
    Metadata       *PodSandboxMetadata    // Pod 名称/UID/命名空间
    Hostname       string                 // 主机名
    LogDirectory   string                 // 日志目录
    DnsConfig      *DNSConfig            // DNS 配置
    PortMappings   []*PortMapping        // 端口映射
    Labels         map[string]string     // 标签
    Annotations    map[string]string     // 注解
    Linux          *LinuxPodSandboxConfig // Linux 特有配置
    Windows        *WindowsPodSandboxConfig // Windows 特有配置
}
```

---

## 三、DRA (Dynamic Resource Allocation) 架构

### 3.1 DRA 全景架构图

```mermaid
graph TB
    subgraph ControlPlane["控制面"]
        API["API Server"]
        SCHED["kube-scheduler<br/>DynamicResources Plugin"]
        RC["ResourceClaim Controller"]
    end

    subgraph Node["Worker 节点"]
        KL["kubelet"]
        CM["Container Manager"]
        DM["DRA Manager"]
        DP["DRA Plugin (gRPC)<br/>e.g. NVIDIA GPU Plugin"]
        CRI["Container Runtime"]
        HW["硬件设备<br/>GPU / ASIC / FPGA"]
    end

    subgraph Resources["API 资源对象"]
        DCL["DeviceClass<br/>设备类型定义"]
        RS["ResourceSlice<br/>可用设备清单"]
        RCL["ResourceClaim<br/>资源请求"]
        AR["AllocationResult<br/>分配结果"]
    end

    SCHED -->|"读取"| RS
    SCHED -->|"读取/更新"| RCL
    SCHED -->|"参考"| DCL
    SCHED -->|"写入"| AR

    API <--> SCHED
    API <--> KL
    API <--> RC

    KL --> CM --> DM
    DM -->|"gRPC"| DP
    DP --> HW
    DM -->|"CDI Devices"| CRI

    style ControlPlane fill:#e8f4fd,stroke:#3498db,color:#2c3e50
    style Node fill:#eafaf1,stroke:#27ae60,color:#2c3e50
    style Resources fill:#fef9e7,stroke:#f39c12,color:#7d6608
    style SCHED fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style DM fill:#d6eaf8,stroke:#2980b9,color:#1a5276
```

### 3.2 DRA 核心 API 资源

```mermaid
classDiagram
    class DeviceClass {
        +string name
        +DeviceSelector[] selectors
        +DeviceConfiguration config
        +string suitableNodes
    }

    class ResourceSlice {
        +string driver
        +ResourcePool pool
        +string nodeName
        +Device[] devices
        +CounterSet[] sharedCounters
    }

    class Device {
        +string name
        +map attributes
        +map capacity
        +DeviceTaint[] taints
        +bool bindsToNode
    }

    class ResourceClaim {
        +string name
        +ResourceClaimSpec spec
        +AllocationResult allocation
        +ReservedFor[] reservedFor
    }

    class AllocationResult {
        +DeviceAllocationResult[] devices
        +NodeSelector nodeSelector
    }

    ResourceSlice --> Device : contains
    ResourceClaim --> AllocationResult : has
    DeviceClass --> ResourceClaim : referenced by
    ResourceSlice --> DeviceClass : categorized by
```

### 3.3 DRA 资源模型

| 资源对象 | 作用域 | 说明 |
|---------|-------|------|
| **DeviceClass** | 集群级 | 定义设备类型（如 "nvidia-gpu"），包含选择器和配置 |
| **ResourceSlice** | 节点级 | DRA Plugin 上报的设备清单（可用 GPU 列表等） |
| **ResourceClaim** | 命名空间级 | 用户的资源请求（"我需要 2 个 A100 GPU"） |
| **AllocationResult** | 嵌入 Claim | 调度器分配的具体设备和节点约束 |

---

## 四、DRA 调度流程详解

### 4.1 DynamicResources 调度插件

**文件：** `pkg/scheduler/framework/plugins/dynamicresources/`

该插件实现了 **全链路** 扩展点：

```mermaid
graph TB
    subgraph DRAPlugin["DynamicResources Plugin 扩展点"]
        PE["PreEnqueue<br/>检查 ResourceClaim 是否存在且有效"]
        PF["PreFilter<br/>加载 Claims + 初始化 Allocator"]
        F["Filter<br/>检查节点是否有设备容量"]
        POF["PostFilter<br/>释放已分配的 Claims"]
        S["Score<br/>设备分配效率评分"]
        R["Reserve<br/>通过 Controller 分配 Claims"]
        PB["PreBind<br/>将 AllocationResult 发布到 API"]
    end

    PE --> PF --> F --> POF
    F --> S --> R --> PB

    style DRAPlugin fill:#eaf2f8,stroke:#2980b9,color:#2c3e50
    style F fill:#fadbd8,stroke:#e74c3c,color:#c0392b
    style R fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 4.2 完整 DRA 调度时序

```mermaid
sequenceDiagram
    participant User as 用户
    participant API as API Server
    participant SCHED as Scheduler
    participant DRP as DynamicResources Plugin
    participant KL as kubelet
    participant DM as DRA Manager
    participant Plugin as DRA Plugin (gRPC)

    rect rgb(232, 244, 253)
    Note over User,API: 1. 资源声明阶段
    User->>API: 创建 ResourceClaim
    User->>API: 创建 Pod (引用 ResourceClaim)
    end

    rect rgb(232, 218, 239)
    Note over SCHED,DRP: 2. 调度阶段
    SCHED->>DRP: PreEnqueue: 验证 Claim 存在
    SCHED->>DRP: PreFilter: 加载 Claims + Allocator
    Note over DRP: 读取 ResourceSlice<br/>构建设备拓扑

    loop 每个候选节点
        SCHED->>DRP: Filter: 节点设备容量检查
        Note over DRP: 检查 ResourceSlice<br/>模拟设备分配
    end

    SCHED->>DRP: Score: 评估分配效率
    SCHED->>DRP: Reserve: 分配设备
    Note over DRP: 写入 AllocationResult<br/>包含具体设备 ID

    SCHED->>DRP: PreBind: 发布到 API Server
    DRP->>API: 更新 ResourceClaim.status.allocation
    end

    rect rgb(234, 250, 241)
    Note over KL,Plugin: 3. 节点准备阶段
    KL->>API: Watch: 发现 Pod 绑定到本节点
    KL->>DM: PrepareResources(pod)

    DM->>API: 获取 ResourceClaim 的 AllocationResult
    DM->>Plugin: NodePrepareResources(claims)
    Note over Plugin: 初始化硬件<br/>设置设备环境<br/>返回 CDI Device IDs

    Plugin-->>DM: CDI Device IDs
    DM-->>KL: Resources (CDIDevices)

    KL->>KL: createPodSandbox()
    KL->>KL: createContainer(CDIDevices)
    Note over KL: 容器配置中注入<br/>CDI 设备引用
    end

    rect rgb(253, 237, 236)
    Note over KL,Plugin: 4. 清理阶段
    KL->>DM: UnprepareResources(pod)
    DM->>Plugin: NodeUnprepareResources(claims)
    Note over Plugin: 释放硬件设备
    end
```

### 4.3 DRA Manager 核心结构

**文件：** `pkg/kubelet/cm/dra/manager.go`

```go
type Manager struct {
    draPlugins      *draplugin.DRAPluginManager  // 设备插件管理
    cache           *claimInfoCache              // Claim 信息缓存
    reconcilePeriod time.Duration                // 60s 对账周期
    activePods      ActivePodsFunc               // 活跃 Pod 查询
    kubeClient      clientset.Interface          // API 客户端
    healthInfoCache *healthInfoCache             // 设备健康缓存
    update          chan resourceupdates.Update   // 健康更新通道
}
```

**主要方法:**

| 方法 | 作用 | 调用时机 |
|------|------|---------|
| `PrepareResources(pod)` | 调用插件准备设备 | Pod 启动时 |
| `UnprepareResources(pod)` | 调用插件释放设备 | Pod 终止时 |
| `GetResources(pod, container)` | 返回容器的 CDI 设备 | 容器创建时 |
| `reconcileLoop()` | 周期性对账，清理过期资源 | 后台运行 |

### 4.4 ClaimInfo 状态管理

**文件：** `pkg/kubelet/cm/dra/claiminfo.go`

```go
type ClaimInfo struct {
    state.ClaimInfoState  // 嵌入持久化状态
    prepared bool         // 是否已准备完成
}

type ClaimInfoState struct {
    ClaimUID    types.UID
    ClaimName   string
    Namespace   string
    PodUIDs     sets.Set[string]                // 引用此 Claim 的 Pod
    DriverState map[string]DriverState          // 每个驱动的分配状态
}

type DriverState struct {
    Devices []Device                            // 分配到的设备列表
}

type Device struct {
    PoolName     string                         // 设备池名
    DeviceName   string                         // 设备名
    CDIDeviceIDs []string                       // CDI 设备标识符
    RequestNames []string                       // 对应的请求名
}
```

---

## 五、DRA Plugin 通信协议

### 5.1 gRPC 接口

**文件：** `pkg/kubelet/cm/dra/plugin/dra_plugin.go`

```mermaid
graph LR
    subgraph DRAManager["DRA Manager (kubelet)"]
        M["Manager"]
    end

    subgraph DRAPlugin["DRA Plugin (独立进程)"]
        P["Plugin Server"]
    end

    M -->|"NodePrepareResources()"| P
    M -->|"NodeUnprepareResources()"| P
    P -->|"NodeWatchResources()<br/>(Health Stream)"| M

    style DRAManager fill:#d6eaf8,stroke:#2980b9,color:#1a5276
    style DRAPlugin fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 5.2 RPC 详解

```go
// 准备资源 (Pod 启动时)
NodePrepareResources(ctx, Request{
    Claims: []*Claim{
        {
            UID:                claimUID,
            Name:               claimName,
            Namespace:          namespace,
            AllocationResult:   allocationResult,  // 调度器分配的结果
        },
    },
}) → Response{
    Claims: map[claimUID]*ResultPerClaim{
        Devices: []*Device{
            {
                PoolName:     "gpu-pool-0",
                DeviceName:   "gpu-0",
                CDIDeviceIDs: ["nvidia.com/gpu=0"],  // CDI 标识
            },
        },
    },
}

// 释放资源 (Pod 终止时)
NodeUnprepareResources(ctx, Request{Claims: []*Claim{...}})
    → Response{Claims: map[claimUID]*ResultPerClaim{}}

// 健康监控 (持续流)
NodeWatchResources() → Stream of health updates
```

---

## 六、Container Manager 集成架构

### 6.1 资源获取流程

**文件：** `pkg/kubelet/cm/container_manager_linux.go`

```mermaid
graph TB
    subgraph CM["Container Manager"]
        GR["GetResources(pod, container)"]
        DRA["DRA Manager<br/>GetResources()"]
        DM["Device Manager<br/>GetDeviceRunContainerOptions()"]
    end

    GR --> DRA
    GR --> DM

    DRA -->|"CDI Devices"| MERGE["合并结果"]
    DM -->|"Devices + Mounts + Envs + CDI"| MERGE

    MERGE --> CONFIG["ContainerConfig<br/>{Devices, CDIDevices, Mounts, Envs}"]
    CONFIG --> CRI["CRI: CreateContainer()"]

    style CM fill:#eaf2f8,stroke:#2980b9,color:#2c3e50
    style MERGE fill:#fadbd8,stroke:#e74c3c,color:#c0392b
```

```go
func (cm *containerManagerImpl) GetResources(ctx, pod, container) (*RunContainerOptions, error) {
    opts := &RunContainerOptions{}

    // Step 1: DRA 资源 (GPU 等动态资源)
    if DynamicResourceAllocation enabled {
        resOpts, _ := cm.draManager.GetResources(pod, container)
        opts.CDIDevices = append(opts.CDIDevices, resOpts.CDIDevices...)
    }

    // Step 2: Device Plugin 资源 (传统设备)
    devOpts, _ := cm.deviceManager.GetDeviceRunContainerOptions(...)
    opts.Devices = append(opts.Devices, devOpts.Devices...)
    opts.Mounts = append(opts.Mounts, devOpts.Mounts...)
    opts.Envs = append(opts.Envs, devOpts.Envs...)
    opts.CDIDevices = append(opts.CDIDevices, devOpts.CDIDevices...)

    return opts, nil
}
```

### 6.2 设备健康监控

```mermaid
graph LR
    DP["DRA Plugin"] -->|"NodeWatchResources()<br/>gRPC Stream"| DM["DRA Manager"]
    DM -->|"更新"| HC["Health Info Cache"]
    HC -->|"通知"| KL["kubelet"]
    KL -->|"UpdateAllocatedResourcesStatus()"| API["API Server"]
    API -->|"ResourceClaim.status"| SCHED["Scheduler<br/>(感知设备健康)"]

    style DP fill:#d5f5e3,stroke:#27ae60,color:#1e8449
    style HC fill:#fef9e7,stroke:#f39c12,color:#7d6608
```

**健康状态模型：**

```go
type DeviceHealth struct {
    PoolName    string
    DeviceName  string
    Health      DeviceHealthStatus  // Healthy / Unhealthy / Unknown
    LastUpdated time.Time
    Message     string              // 可选的详细信息
}
```

---

## 七、Structured Allocator（结构化分配器）

**文件：** `staging/src/k8s.io/dynamic-resource-allocation/structured/allocator.go`

```mermaid
graph TB
    subgraph Allocator["Structured Allocator"]
        I["接口: Allocate(node, claims)"]
        S["stable 实现<br/>最稳定"]
        IC["incubating 实现<br/>中等特性"]
        E["experimental 实现<br/>最新特性"]
    end

    RS["ResourceSlice<br/>(设备清单)"] --> I
    RCL["ResourceClaim<br/>(资源请求)"] --> I
    I --> AR["AllocationResult<br/>(分配结果)"]

    I --> S & IC & E

    style Allocator fill:#eaf2f8,stroke:#2980b9,color:#2c3e50
    style I fill:#fadbd8,stroke:#e74c3c,color:#c0392b
```

分配器负责根据 ResourceSlice 中的可用设备和 ResourceClaim 中的请求，计算最优的设备分配方案。支持：
- 设备属性匹配 (型号、显存等)
- 共享计数器 (多个 Claim 共享设备容量)
- 设备拓扑感知 (NVLink 连接等)
- 节点亲和性约束

---

## 八、DRA vs Device Plugin 对比

```mermaid
graph LR
    subgraph Old["Device Plugin (旧)"]
        O1["固定数量设备"]
        O2["简单计数分配"]
        O3["节点级管理"]
        O4["Extended Resource"]
    end

    subgraph New["DRA (新)"]
        N1["结构化设备模型"]
        N2["属性/约束感知分配"]
        N3["调度器级全局优化"]
        N4["ResourceClaim API"]
        N5["设备健康感知"]
        N6["设备共享"]
    end

    style Old fill:#fdedec,stroke:#e74c3c,color:#943126
    style New fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

| 维度 | Device Plugin (旧) | DRA (新) |
|------|-------------------|----------|
| **资源模型** | 整数计数 (如 `nvidia.com/gpu: 2`) | 结构化设备 (属性/容量/约束) |
| **分配粒度** | 节点级, kubelet 本地分配 | 集群级, 调度器全局分配 |
| **设备选择** | 无法选择特定设备 | 支持属性选择器 (型号/显存) |
| **调度感知** | 只知道数量 | 完整设备拓扑信息 |
| **共享** | 不支持 | 支持多 Pod 共享设备 |
| **健康监控** | 基础 | 实时 gRPC 流 + 状态更新 |
| **适用场景** | 简单设备 (如单种 GPU) | 复杂异构硬件 (多种 GPU/ASIC) |
| **API** | Extended Resource | ResourceClaim / DeviceClass / ResourceSlice |

---

## 九、ML 训练场景中的 DRA 应用

### 9.1 大规模 GPU 训练调度

```mermaid
graph TB
    subgraph Training["分布式训练任务"]
        JOB["TrainingJob<br/>需要 8 x A100 GPU"]
        W1["Worker 0<br/>Claim: 1x A100"]
        W2["Worker 1<br/>Claim: 1x A100"]
        WN["Worker 7<br/>Claim: 1x A100"]
    end

    subgraph Scheduler["调度器"]
        GS["GangScheduling Plugin<br/>All-or-Nothing"]
        DR["DynamicResources Plugin<br/>GPU 分配"]
        TS["TopologySpread/Affinity<br/>拓扑亲和"]
    end

    subgraph Nodes["集群节点"]
        N1["Node 1<br/>4x A100 (NVLink)"]
        N2["Node 2<br/>4x A100 (NVLink)"]
        N3["Node 3<br/>8x A100 (NVSwitch)"]
    end

    JOB --> W1 & W2 & WN
    W1 & W2 & WN --> GS
    GS --> DR
    DR --> TS
    TS --> N1 & N2 & N3

    style Training fill:#fdedec,stroke:#e74c3c,color:#943126
    style Scheduler fill:#d6eaf8,stroke:#2980b9,color:#1a5276
    style Nodes fill:#d5f5e3,stroke:#27ae60,color:#1e8449
```

### 9.2 关键挑战与解决方案

| 挑战 | 解决方案 | K8s 实现 |
|------|---------|---------|
| GPU 型号选择 | DeviceClass 属性选择器 | `DeviceClass.selectors` |
| 拓扑感知调度 | ResourceSlice 设备属性 + 评分 | DynamicResources Score |
| All-or-Nothing | GangScheduling + Permit 扩展点 | Permit 等待机制 |
| 弹性训练 | ResourceClaim 动态创建/释放 | Claim 热插拔 |
| 故障恢复 | 健康监控 + 自动重调度 | NodeWatchResources Stream |
| 资源碎片 | Allocator 全局优化 | Structured Allocator |

---

## 十、面试考点总结

### 高频考点

#### 1. Pod Sandbox 生命周期
- **Q:** 描述 Pod Sandbox 的创建流程。Sandbox 和 Container 的关系是什么？
- **A:** kubelet 收到 Pod 绑定事件 → Container Manager 准备资源 (DRA/Device Plugin) → KubeRuntime 调用 `createPodSandbox()` 生成 Sandbox 配置 (网络、DNS、安全上下文、cgroup) → CRI `RunPodSandbox()` 创建隔离环境 (pause 容器 + 网络命名空间) → 在 Sandbox 内逐个创建 Init Containers → 创建并启动业务 Containers。Sandbox 是 Pod 内所有容器的共享环境，提供网络栈、IPC、UTS 命名空间。

#### 2. DRA 核心概念
- **Q:** 解释 DRA 的核心 API 对象及其关系。
- **A:**
  - **DeviceClass:** 集群级，定义设备类型和属性 (如 "nvidia-a100")
  - **ResourceSlice:** 节点级，DRA Plugin 上报的可用设备清单
  - **ResourceClaim:** 命名空间级，用户的资源请求
  - **AllocationResult:** 调度器写入 Claim 的分配结果
  - 流程：用户创建 Claim → 调度器读取 Slices + Classes 做分配决策 → 写入 AllocationResult → kubelet 根据结果调用 Plugin 准备设备

#### 3. DRA vs Device Plugin
- **Q:** DRA 相比 Device Plugin 有哪些改进？为什么需要 DRA？
- **A:** Device Plugin 只支持整数计数资源模型，kubelet 本地分配，无法感知设备属性和拓扑。DRA 提供结构化设备模型、调度器级全局分配、属性选择器、设备共享、健康监控。在 ML 训练场景中，需要选择特定 GPU 型号、考虑 NVLink 拓扑、支持弹性分配，这些 Device Plugin 无法满足。

#### 4. CDI (Container Device Interface)
- **Q:** CDI 在 DRA 中的作用是什么？
- **A:** CDI 是容器运行时使用的标准化设备标识格式 (如 `nvidia.com/gpu=0`)。DRA Plugin 在 `NodePrepareResources` 时返回 CDI Device ID → DRA Manager 缓存 → 容器创建时注入 ContainerConfig → 容器运行时根据 CDI 规范挂载设备文件、设置设备节点、注入环境变量。CDI 解耦了设备管理与容器运行时。

### 深度考点

#### 5. 调度器与 kubelet 的协作
- **Q:** DRA 场景下调度器和 kubelet 如何协作完成资源分配？
- **A:** 调度器 DynamicResources 插件在 Filter 阶段读取 ResourceSlice 检查节点容量 → Score 评估分配效率 → Reserve 阶段通过 Allocator 计算分配方案 → PreBind 将 AllocationResult 写入 API Server。kubelet Watch 到 Pod 绑定后 → DRA Manager 读取 AllocationResult → 调用 DRA Plugin `NodePrepareResources()` 准备设备 → 返回 CDI IDs → 注入容器配置。分配在调度器(集群级)，准备在 kubelet(节点级)。

#### 6. 设备健康管理
- **Q:** DRA 如何处理设备故障？
- **A:** DRA Plugin 通过 `NodeWatchResources()` gRPC 流持续上报设备健康状态。DRA Manager 维护 healthInfoCache → 状态变化时通知 kubelet → kubelet 更新 ResourceClaim 状态到 API Server。调度器可感知不健康设备，在 Filter 阶段排除。上层控制器可根据健康状态触发 Pod 迁移/重调度。

#### 7. 面向 ML 的调度优化
- **Q:** 如何设计一个面向超大规模推荐模型训练的调度系统？
- **A 要点：**
  - **资源建模:** 用 DRA ResourceSlice 描述 GPU 完整属性 (型号/显存/拓扑/互联)
  - **Gang Scheduling:** Permit 阶段 all-or-nothing，避免资源死锁
  - **拓扑感知:** 优先调度到同 NVSwitch 域的 GPU，减少通信开销
  - **弹性训练:** ResourceClaim 支持动态增减 worker
  - **故障恢复:** 健康监控 + checkpoint + 自动重调度
  - **混部:** 训练任务低优先级, 可被在线推理抢占
  - **资源碎片:** Structured Allocator 全局最优分配

### 场景题

#### 8. 推荐系统在线推理
- **Q:** 推荐系统在线推理场景中，超大规模 Embedding 的部署和调度有哪些挑战？
- **A 要点：**
  - Embedding 表可能数百 GB，需分片到多节点的 GPU/内存
  - 调度需要考虑 Embedding shard 的数据亲和性
  - 在线训练场景需要 GPU 共享 (推理 + 在线更新)
  - DRA 共享机制支持多个服务共享同一设备
  - 滚动更新时需保证模型版本一致性
  - AutoScaling 需基于推理延迟而非 CPU 利用率

#### 9. 多云/多集群调度
- **Q:** 多机房、多云场景下的设备资源调度有什么特殊考虑？
- **A 要点：**
  - 各集群设备类型可能不同 (A100 vs H100 vs TPU)
  - 需要上层调度器感知各集群的 ResourceSlice 汇总
  - 数据传输延迟影响训练效率，需数据亲和调度
  - 跨集群 Gang Scheduling 更复杂 (分布式共识)
  - 成本优化：选择最便宜的可用资源
  - 容灾：跨机房 checkpoint 复制

---

## 十一、面试常见问题集

### 基础题

1. **什么是 Pod Sandbox？它提供了哪些隔离能力？**
2. **CRI (Container Runtime Interface) 的主要 Sandbox 相关接口有哪些？**
3. **DRA 的四个核心 API 对象是什么？各自的作用域和生命周期？**
4. **CDI Device ID 的格式和用途是什么？**
5. **DRA Plugin 需要实现哪些 gRPC 接口？**

### 进阶题

6. **DRA 调度插件 (DynamicResources) 在调度框架的哪些扩展点上有实现？每个扩展点做了什么？**
7. **DRA Manager 的 reconcileLoop 的作用是什么？如何处理过期资源？**
8. **Structured Allocator 的三个实现级别 (stable/incubating/experimental) 有什么区别？**
9. **设备健康状态如何从 Plugin 传播到调度器？**
10. **如何在 DRA 中实现设备共享 (多 Pod 共享同一 GPU)？**

### 高级题 (匹配 JD)

11. **如何利用 DRA 实现 GPU 拓扑感知调度？需要在 ResourceSlice 中添加哪些设备属性？**
12. **字节 Godel 调度器在 GPU 管理方面与标准 K8s DRA 有何异同？**
13. **设计一个支持弹性训练 (elastic training) 的 ResourceClaim 生命周期管理方案。**
14. **在线推理场景中，如何实现 GPU 资源的自动并行和 AutoScaling？**
15. **如何实现不同优先级服务对 GPU 资源的抢占/驱逐功能？**
16. **多集群场景下，如何统一管理和调度异构 GPU 资源？**
17. **推荐模型训练中，如何对不同模型的 GPU 负载进行建模分析，实现资源请求自动优化？**
18. **描述从用户提交一个需要 GPU 的 Pod 到容器拿到 GPU 设备的完整链路。**

---

## 附录：关键术语对照

| 英文术语 | 中文 | 含义 |
|---------|------|------|
| Pod Sandbox | Pod 沙箱 | 容器运行时创建的 Pod 隔离环境 |
| DRA | 动态资源分配 | Dynamic Resource Allocation |
| CDI | 容器设备接口 | Container Device Interface 标准 |
| ResourceSlice | 资源切片 | 节点可用设备清单 |
| ResourceClaim | 资源声明 | 用户的设备资源请求 |
| DeviceClass | 设备类 | 设备类型定义 |
| AllocationResult | 分配结果 | 调度器的设备分配决策 |
| Device Plugin | 设备插件 | 旧的设备管理框架 |
| NVLink/NVSwitch | 英伟达互联 | GPU 间高速通信技术 |
| Structured Allocator | 结构化分配器 | DRA 的设备分配算法引擎 |
| Reconcile | 对账 | 定期检查并修复状态一致性 |
| Checkpoint | 检查点 | 持久化状态存储，用于恢复 |
