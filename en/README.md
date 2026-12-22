# NimbusCluster Distributed Game Server Framework

[中文](../README.md)

NimbusCluster is a C++17 game server framework comprising independent services for client access, authentication, routing, gameplay, scenes, battles, payments and data access.

![Architecture](../portfolio/architecture.png)

## Design overview

- Select shared memory within a domain and TCP through Routers across domains.
- Separate etcd discovery from message delivery using local route tables.
- Coordinate route publication with leases and generation fencing.
- Provide a common interface for direct messages, broadcasts and asynchronous requests.
- Group processes by deployment domain and service responsibility.

## Services

| Service | Responsibility |
|---|---|
| Gateway | TCP and WebSocket connections, heartbeat and session mapping |
| Login | Registration, authentication and sessions |
| Router | Local route publication and cross-domain forwarding |
| Logic | Session validation and player business operations |
| Scenes | Scene and room state |
| Global | Statistics, rankings, broadcasts and battle matchmaking |
| Battle | Battle instances, rules, settlement and reports |
| DBAgent | MySQL data access |
| Payment | Orders, provider callbacks and payment notifications |

## Technology

C++17, Boost.Asio, Protocol Buffers, shared-memory IPC, etcd, Redis, MySQL, Docker Compose, Kubernetes, Kustomize and HAProxy.

## Documentation

- [Architecture](architecture/architecture_design.md)
- [Design cases](portfolio/architecture-cases.md)
- [Performance report](performance/performance-report.md)
- [Deployment](deployment/deployment.md)
- [Kubernetes](deployment/kubernetes.md)
- [Ubuntu environment](deployment/ubuntu_docker_setup.md)
- [GitLab CI/CD](devops/gitlab-ci-cd.md)


