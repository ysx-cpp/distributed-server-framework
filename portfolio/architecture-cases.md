# NimbusCluster 架构设计与取舍

[English](../en/portfolio/architecture-cases.md)

## 1. 共享内存与 TCP 通信

**问题**

业务服务需要在域内及跨域交换消息。共享内存要求参与进程能够访问同一 IPC 环境。

**设计**

同域点对点消息使用共享内存队列。跨域消息先发送到本地 Router，再经 TCP 到目标域 Router 并投递给目标服务。广播限于本域。

**适用范围与取舍**

业务处理器通过统一接口发送消息，部署拓扑决定传输路径。共享内存要求进程共享 IPC 环境，跨域通信需要经过 Router 和网络转发。

**实现依据**

`TransportSelector` 选择路径，`FrameworkTransport` 集成传输。现有场景包括 `FrameworkTransportLoopbackTest.SameDomainSendDeliversPackage` 和 `FrameworkTransportMeshTest.ThreeNodeChainLoopback`，位于 `src/tests/test_frameworktransport.cpp`。

## 2. 服务发现与路由发布

**问题**

实例启停会改变路由视图，多个 Router 需要协调发布权。

**设计**

服务通过租约向 etcd 注册并上报健康信息。Router 结合实例视图与配置拓扑，由协调后的发布者通过代际标识写入共享路由表。业务进程读取本地视图。

**适用范围与取舍**

消息发送无需逐条访问 etcd。路由可用性取决于实例视图的新鲜度及有效快照，路由变更需要经过发布流程才能在本域可见。

**实现依据**

`EtcdRegistrar`、`EtcdRouteInformer`、`RouteReconciler` 和 `PriorityLeaderLease` 分别承担注册、观察、协调及发布权管理。相关场景为 `RouteTableWriterTest.WriteFullRequiresOwnFenceToken` 和 `PriorityLeaderLeaseTest.ConcurrentClaimOnlyOneWinner`，分别位于 `src/tests/test_routetablewriter.cpp` 和 `src/tests/test_leaderlease.cpp`。

## 3. 异步消息处理

**问题**

跨服务请求需要关联响应，并处理超时和取消。

**设计**

传输接口提供直接发送、按类型发送、域内广播和异步请求。追踪请求使用请求标识取消。消息处理与 RPC 回复回调在业务 I/O 上下文执行，生命周期管理可停止新入站并统计在途工作。

**适用范围与取舍**

业务服务使用一致的异步消息接口。调用方需要处理超时和取消结果，取消在途请求不会撤销远端已执行的工作。

**实现依据**

`ITransport` 和 `FrameworkTransport` 提供相关接口。`FrameworkTransportRpcTest.CancelRequestByIdCancelsOnlyThatPending`、`FrameworkTransportRpcTest.LateReplyAfterTimeoutHasNoSideEffect` 和 `ThreadAffinityTest.RpcReplyCallbackRunsOnBusinessIoContext` 位于 `src/tests/test_frameworktransport.cpp`。

## 4. 服务职责与部署域

**问题**

连接管理、游戏业务、场景、战斗和持久化有不同职责，部署时需要明确进程间关系。

**设计**

Gateway 管理连接，Login 处理认证，Logic 处理玩家业务，Scenes 与 Battle 承担场景及战斗工作。Global 处理全局协调，DBAgent 提供数据访问，Payment 管理订单。部署域组合共享 IPC 资源的进程与 Router。

**适用范围与取舍**

服务职责与部署组合分别表达。同域进程需要共享 IPC 资源，这会约束部署位置；跨域 Router 需要网络互通。

**实现依据**

服务位于 `src/`，部署配置位于 `docker/` 和 `k8s/`。生命周期场景 `P1LifecycleTest.DrainDeadlineExceededStillDeactivatesAndRecordsError` 位于 `src/tests/test_lifecycle.cpp`。

以上场景为源码中的测试定义。性能数据见[性能报告](../performance/performance-report.md)。


