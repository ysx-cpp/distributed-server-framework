# Ubuntu Container Environment

[中文](../../deployment/ubuntu_docker_setup.md)

## Runtime

Prepare Docker Engine and the Compose plugin with controlled access to container management. The host needs access to image registries and dependency networks.

## Shared memory

Allocate /dev/shm according to service count, queue configuration and message load. Include shared memory in container resource planning. Kubernetes Pods use memory-backed emptyDir volumes for the same purpose.

## Logs and diagnostics

Provide controlled storage for logs and crash dumps. Set retention and capacity limits and restrict access to sensitive dump contents.

## Environment checks

Confirm runtime availability, shared-memory allocation, persistent volumes and network connectivity. Ensure etcd, Redis and MySQL are available before starting dependent services.

[Deployment guide](deployment.md)

