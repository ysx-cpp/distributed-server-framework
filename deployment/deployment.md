# 部署指南

本文概述 NimbusCluster 的容器部署形态、运行依赖与环境要求。具体服务参数以随项目提供的配置和部署清单为准。

## 部署形态

项目提供两种容器部署方式：

| 方式 | 适用场景 | 组成 |
|---|---|---|
| Docker Compose | 单机或容器主机部署 | 按服务域组合业务服务、Router、Redis、MySQL、etcd 与 HAProxy。 |
| Kubernetes | Kubernetes 集群部署 | 通过 Kustomize 管理服务、数据组件、etcd 与入口资源。仓库提供适用于 k3s 的配置。 |

业务进程及其 Router 在同一部署域内协同运行。共享内存用于域内服务间通信，跨域消息由 Router 通过 TCP 转发。Gateway 与 Login 经 HAProxy 提供客户端接入；Payment 提供支付回调 HTTP 入口。

## 运行依赖

- 支持 Docker Compose 或 Kubernetes 的 Linux 容器环境。
- etcd 集群，用于服务实例注册、租约及实例状态观察。
- Redis，用于会话和热数据等业务场景。
- MySQL，用于持久化业务数据。
- HAProxy，用于客户端流量入口和服务转发。
- 足够的容器共享内存容量，以满足各域队列、广播及路由表的配置需求。

## 服务发现与路由

服务实例从本地配置读取自身参数及集群拓扑，并通过 etcd 注册。Router 根据实例状态和拓扑维护本域共享内存路由表，业务进程通过该路由表发送消息。运行环境需确保 etcd endpoints、实例身份、服务拓扑、Router 地址和服务监听地址保持一致。

生产环境应为 etcd 配置适当的访问控制和传输加密，并按最小权限原则配置服务凭据。密钥和证书应由部署环境安全管理，不应写入公开配置或镜像。

## 网络与入口

外部流量应只开放所需的客户端和回调入口，内部服务及数据库端口仅供集群内部访问。项目示例中 HAProxy 提供客户端 TCP、HTTP 登录和 WebSocket 入口；支付服务具有独立的 HTTP 回调入口。部署时应结合实际网络边界、域名和 TLS 终止位置配置入口。

业务服务间通信要求同一域进程能够访问共同的共享内存资源；跨域 Router 之间则需通过网络互通。Kubernetes 中使用 Pod 内存卷承载 `/dev/shm`，无需通过共享宿主机 IPC namespace 实现域内通信。

## 持久化与资源

Redis、MySQL 和 etcd 的数据应配置持久化存储及相应备份策略。共享内存容量根据服务实例数、队列配置和消息负载评估，并纳入容器或 Pod 的资源限制规划。运行环境还应为服务日志、崩溃转储和数据卷预留空间。

## 相关文档

- [Kubernetes 部署](kubernetes.md)
- [Ubuntu 容器环境](ubuntu_docker_setup.md)
- [架构设计](../architecture/architecture_design.md)
