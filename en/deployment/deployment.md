# Deployment Guide

[中文](../../deployment/deployment.md)

## Deployment models

Docker Compose groups business services, Routers, etcd, Redis, MySQL and HAProxy on container hosts. Kubernetes uses Kustomize to manage workloads, data services and entry points.

## Dependencies

- Linux container environment with sufficient shared memory.
- etcd for registration and instance observation.
- Redis for sessions and hot data.
- MySQL for persistent data.
- HAProxy for client entry and forwarding.

## Discovery and networking

Services register with etcd. Routers publish local route tables from instance state and topology. Processes in one domain must share IPC resources. Routers in different domains need TCP connectivity.

Expose only required client and payment callback endpoints. Keep database and internal service endpoints within the cluster. Manage credentials and transport encryption according to the deployment environment.

## Resources and persistence

Size shared memory for queues and route tables. Plan persistent storage and backups for etcd, Redis and MySQL, along with space for logs and crash dumps.

## Related guides

- [Kubernetes](kubernetes.md)
- [Ubuntu](ubuntu_docker_setup.md)
- [Architecture](../architecture/architecture_design.md)

