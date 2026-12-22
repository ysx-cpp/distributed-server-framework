# NimbusCluster | Distributed Game Server Framework

[中文](../../portfolio/README.md)

NimbusCluster is a C++17 game server framework that separates client access, gameplay, scene management, battle coordination, payments and persistence into cooperating services. Its core design combines local shared-memory communication with TCP forwarding across deployment domains.

![NimbusCluster architecture and communication paths](../../portfolio/architecture.png)

[Editable architecture diagram](../../portfolio/architecture.svg)

## The engineering challenge

Game services need to exchange frequent messages while remaining deployable in separate groups. NimbusCluster organizes processes into domains that share local IPC resources. A Router in each domain connects those groups, while etcd supplies the instance information used to maintain local routing tables.

## Design overview

| Design | Implementation |
|---|---|
| Shared memory and TCP | Local messages use shared-memory queues. Cross-domain messages travel through Routers over TCP, behind a common transport interface. |
| Separate discovery and delivery | Routers turn etcd instance views and configured topology into local routing tables. Message delivery reads local routing information. |
| Coordinated route publication | Router leadership and generation fencing constrain writes to the shared route table. Business processes read the published view. |
| Asynchronous messaging | Point-to-point delivery, domain broadcasts and request/reply share an interface with request tracking, timeout and cancellation support. |
| Service domains | Processes that share IPC resources can be grouped together. Service responsibilities remain explicit across Gateway, Login, Logic, Scenes, Global, Battle, DBAgent and Payment. |

## Project scope

- TCP and WebSocket client connections, HTTP login and payment callbacks.
- Protocol Buffers for service messages, Boost.Asio for asynchronous I/O, Redis for session and hot data, and MySQL for persistent data.
- Docker Compose and Kubernetes Kustomize deployment configurations.
- Domain-local publish/subscribe and routed cross-domain point-to-point messages. Shared memory is local to the environment that hosts the participating processes.

## Implementation evidence

The [design case studies](architecture-cases.md) connect each design choice to implementation components and existing test scenarios. Test names identify scenarios in the source tree and do not establish a passing run or a performance result.

## Further reading

- [Design case studies](architecture-cases.md)
- [Performance report](../performance/performance-report.md)
- [Architecture guide](../architecture/architecture_design.md)
- [Deployment guide](../deployment/deployment.md)


