# Kubernetes 部署

NimbusCluster 提供 Kubernetes 资源和 Kustomize 配置，并包含适用于 k3s 的部署入口。部署清单涵盖业务服务、etcd、Redis、MySQL 和 HAProxy。

## 部署模型

集群中的业务工作负载按服务域组织。Login、Global、Server、Battle 和 Payment 工作负载在各自 Pod 内启动 Router 及对应业务进程；Server 等工作负载还包含同域 DBAgent、Gateway、Logic 或 Scenes 进程。Router 与业务进程通过 Pod 内共享内存通信，跨域消息由 Router 经 TCP 转发。

etcd 以集群资源部署，供服务实例注册及 Router 获取实例视图。Redis 和 MySQL 由集群内服务提供。HAProxy 提供客户端接入，支付回调通过 Payment 服务入口接收。数据库和内部业务服务应限制在集群内部访问。

## 资源与配置

Kustomize 的基础资源定义位于 `k8s/base/`，环境差异由 overlays 管理。仓库包含开发和生产配置；生产部署应使用生产 overlay，并为所需 Secret、镜像和外部依赖提供正式环境配置。

各业务 Pod 使用内存型卷提供 `/dev/shm`，以支持同域进程共享队列和路由表。共享内存需求须与 Pod 内存限制共同评估。Router 与业务进程在同一 Pod 内运行，因此不需要为域内通信共享宿主机 IPC namespace。

服务地址和集群拓扑由随服务提供的配置加载。部署清单中的 Kubernetes Service 名称、服务端口和配置拓扑必须相互匹配。对外仅发布经批准的客户端入口及支付回调入口。

## 环境要求

- 可运行 StatefulSet、Deployment、Service、PersistentVolumeClaim 和 Kustomize 资源的 Kubernetes 集群。
- 集群内 DNS、网络策略及存储配置满足服务发现、数据访问和跨域 Router 通信需求。
- 为 etcd、Redis 和 MySQL 配置适当的持久化、备份及访问控制。
- 为服务凭据和渠道密钥配置环境专用 Secret；生产环境不使用开发占位凭据。
- 为共享内存、服务进程和数据库设置匹配的资源请求与限制。

## 自动扩缩容

基础清单为 HAProxy Deployment 配置了 HorizontalPodAutoscaler（autoscaling/v2）。副本范围为 1 至 2，CPU 平均利用率目标为 60%，缩容稳定窗口为 300 秒。集群需提供资源指标 API，且容器需设置 CPU request，控制器才能计算利用率。

该策略覆盖入口层。业务 Pod 包含固定服务实例标识和共享内存域，扩展前需评估拓扑、实例编号和路由配置，避免重复身份。扩容效果还受节点资源及入口流量分布影响。

## 部署流程概述

部署前准备集群、镜像仓库访问权限、环境配置、Secret 和持久化存储。随后应用对应 Kustomize overlay，并确认基础设施及业务工作负载就绪。镜像构建与交付由 CI/CD 流程负责；Kubernetes 负责按集群资源定义调度和运行服务。

部署及销毁入口和实际资源清单位于仓库 `k8s/` 目录。具体参数应以当前清单和目标集群策略为准。

## 相关文档

- [部署指南](deployment.md)
- [架构设计](../architecture/architecture_design.md)
