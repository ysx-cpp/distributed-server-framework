# Kubernetes Deployment

[中文](../../deployment/kubernetes.md)

## Model

Login, Global, Server, Battle and Payment workloads run their respective services and Router within each Pod. Server also groups Gateway, Logic, Scenes and DBAgent. Local communication uses shared memory; Routers forward cross-domain messages over TCP.

etcd supplies instance registration and observation. Redis and MySQL provide data services. HAProxy and the Payment callback endpoint provide external entry points.

## Resources

Kustomize base resources and environment overlays describe the workloads. Production deployments require environment-specific images, configuration and Secrets. Memory-backed volumes provide /dev/shm within business Pods.

## Requirements

- Kubernetes support for Deployments, StatefulSets, Services and persistent volumes.
- Cluster DNS and network connectivity for service discovery and routing.
- Persistent storage and backups for data services.
- Resource limits that account for shared memory and process usage.

## Automatic scaling

The base manifests define an autoscaling/v2 HorizontalPodAutoscaler for HAProxy. It targets 60% average CPU utilization with 1 to 2 replicas and a 300-second scale-down stabilization window. Resource metrics and CPU requests are required to calculate utilization.

This policy covers the entry layer. Business Pods contain fixed service identities and shared-memory domains. Scaling them requires coordinated topology, instance identity and route configuration to avoid duplicate identities. Available node resources and traffic distribution also affect scaling.

## Deployment sequence

Prepare the cluster, image access, configuration, Secrets and storage. Apply the appropriate overlay and verify workload readiness. Service names and ports must match the configured topology.

[Deployment guide](deployment.md) · [Architecture](../architecture/architecture_design.md)

