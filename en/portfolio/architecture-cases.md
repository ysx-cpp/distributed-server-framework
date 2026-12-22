# NimbusCluster | Architecture Design and Trade-offs

[中文](../../portfolio/architecture-cases.md)

These cases describe the design of the C++17 game server framework and the implementation components behind it. The test references identify existing scenarios in the source tree. They do not report a test run or benchmark result.

## 1. Shared-memory and TCP communication

**Challenge**

Game services exchange messages within a deployment group and across groups. Local IPC resources are accessible only to processes sharing the relevant environment.

**Design**

The transport selects a path by domain. Within a domain, point-to-point messages use shared-memory queues. Across domains, the sender passes the message to its local Router, which forwards it over TCP to the destination domain. The destination Router delivers it locally. Publish/subscribe broadcasts stay within a domain.

**Scope and trade-offs**

Business handlers use a common transport interface while deployment topology determines the path. Shared-memory communication requires a shared local IPC environment. Cross-domain delivery adds Router and network forwarding.

**Implementation evidence**

`TransportSelector` selects the transport kind. `FrameworkTransport` integrates messaging with the node runtime. `FrameworkTransportLoopbackTest.SameDomainSendDeliversPackage` and `FrameworkTransportMeshTest.ThreeNodeChainLoopback` are examples of existing messaging scenarios in `src/tests/test_frameworktransport.cpp`.

## 2. Service discovery and route publication

**Challenge**

Instance membership changes as services start and stop. Message delivery needs a local routing view, and multiple Routers must coordinate publication of that view.

**Design**

Services register with etcd using leases and publish health information. A Router combines the observed instances with the configured topology. Router leadership coordinates the publisher, and a generation fence guards writes to the shared route table. Business processes read the published local view.

**Scope and trade-offs**

Discovery updates and message delivery follow separate paths. A sender can consult local routing information without querying etcd for each message. Route availability depends on the freshness of the instance view and a valid published snapshot. Changes become visible after publication.

**Implementation evidence**

`EtcdRegistrar`, `EtcdRouteInformer`, `RouteReconciler` and `PriorityLeaderLease` cover registration, observation, reconciliation and publisher coordination. `RouteTableWriterTest.WriteFullRequiresOwnFenceToken` and `PriorityLeaderLeaseTest.ConcurrentClaimOnlyOneWinner` identify relevant scenarios in `src/tests/test_routetablewriter.cpp` and `src/tests/test_leaderlease.cpp`.

## 3. Asynchronous message handling

**Challenge**

Business operations may wait for a response from another service. The caller needs to correlate replies and finish the operation when a response arrives, times out or is canceled.

**Design**

The transport interface provides direct sends, sends by service type, domain broadcasts and asynchronous requests. Tracked requests use a request identifier for cancellation. Message handling and RPC reply callbacks use the business I/O context, while lifecycle support can stop new ingress and count in-flight work.

**Scope and trade-offs**

Services share a consistent way to express request/reply and lifecycle handling. Callers handle timeout and cancellation outcomes. Cancellation applies to tracked pending requests and does not undo work already performed by a remote service.

**Implementation evidence**

`ITransport` and `FrameworkTransport` expose the messaging operations. `FrameworkTransportRpcTest.CancelRequestByIdCancelsOnlyThatPending`, `FrameworkTransportRpcTest.LateReplyAfterTimeoutHasNoSideEffect` and `ThreadAffinityTest.RpcReplyCallbackRunsOnBusinessIoContext` identify related scenarios in `src/tests/test_frameworktransport.cpp`.

## 4. Service responsibilities and deployment domains

**Challenge**

Client connections, gameplay, scene state, battle processing and persistence have different responsibilities. Their processes also need a clear way to communicate when grouped into separate deployment domains.

**Design**

Gateway manages client connections, Login handles authentication, Logic handles player business operations, and Scenes and Battle handle their respective workloads. Global coordinates shared game functions, DBAgent provides database access, and Payment handles orders and provider notifications. A domain groups processes that share IPC resources and a Router.

**Scope and trade-offs**

Service responsibilities can be composed into deployment groups. The Compose and Kubernetes configurations show these groupings. Shared IPC resources constrain placement within a domain, and cross-domain Routers must be reachable over the network.

**Implementation evidence**

The service implementations are organized under `src/`, with deployment definitions under `docker/` and `k8s/`. `P1LifecycleTest.DrainDeadlineExceededStillDeactivatesAndRecordsError` in `src/tests/test_lifecycle.cpp` identifies a lifecycle scenario relevant to service shutdown.

## Performance evidence

The architecture supports separate local and cross-domain paths. No current throughput or latency figure is presented here. Comparable measurements require the message size, process layout, hardware, build configuration and sampling method to be recorded with the results.

