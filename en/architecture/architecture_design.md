# NimbusCluster Architecture

[中文](../../architecture/architecture_design.md)

## Overview

Independent processes handle client connections, authentication, gameplay, scenes, battles, payments and database access. A Router maintains local routing information and forwards messages between domains.

![Architecture](../../portfolio/architecture.png)

## Services

| Service | Responsibility |
|---|---|
| Gateway | Client connections and session mapping |
| Login | Registration, authentication and sessions |
| Router | Route publication and cross-domain forwarding |
| Logic | Player data and business processing |
| Scenes | Scene and room operations |
| Global | Statistics, rankings, broadcasts and matchmaking |
| Battle | Battle execution, settlement and reports |
| DBAgent | MySQL access |
| Payment | Orders and provider notifications |

## Communication

Protocol Buffers encode service messages. Same-domain point-to-point traffic uses shared-memory queues. Cross-domain messages pass through the local Router, travel over TCP to the destination Router and are delivered locally. Broadcasts use domain-local publish/subscribe.

The transport interface supports asynchronous requests, request identifiers, timeouts and cancellation. Cancellation does not undo remote work.

## Discovery and routing

Services register with etcd using leases and health information. Routers combine observed instances with configured topology. A coordinated publisher writes the local shared-memory route table with a generation fence. Business processes read that table for message routing.

## Data and lifecycle

Redis serves sessions and hot data. DBAgent provides access to MySQL. Payment handles orders and validated notifications. Services load local configuration and topology, initialize dependencies and messaging, and run their event loops.

## Deployment

Compose and Kubernetes configurations group processes that share IPC resources. Kubernetes uses memory-backed volumes for /dev/shm. Routers require network connectivity between domains.

## Design and limits

[Design cases](../portfolio/architecture-cases.md) explain the choices and implementation evidence. Shared memory requires a common local environment. Broadcasts remain within the domain. Capacity depends on workload and configuration. Payment operations vary by provider.

[Performance report](../performance/performance-report.md) · [Deployment](../deployment/deployment.md)

