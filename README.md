# NimbusCluster 分布式游戏服务器框架

NimbusCluster 是一套基于 C++17 的分布式游戏服务器框架。系统将客户端接入、身份认证、消息路由、业务逻辑、场景管理、战斗、支付与数据访问部署为独立服务，支持按职责组合和扩展服务实例。

![NimbusCluster 架构全景图](portfolio/architecture-zh.png)

英文作品集提供架构图、设计案例和作品展示文案，详见 [English portfolio](en/README.md)。

## 服务组成

| 服务 | 职责 |
|---|---|
| Gateway | 提供客户端 TCP 与 WebSocket 长连接、心跳及会话映射。 |
| Login | 提供账号注册、登录认证和会话创建，并集成 Google、Facebook、Apple OAuth 登录。 |
| Router | 在同一部署域内维护服务路由，并承接跨域消息转发。 |
| Logic | 处理会话校验、玩家在线数据和核心业务消息。 |
| Scenes | 管理场景、地图、房间及大厅相关消息与状态。 |
| Global | 提供跨服协调能力，包括在线统计、排行榜、广播和战斗匹配。 |
| Battle | 承载战斗实例、规则执行、结算和战报处理。 |
| DBAgent | 汇聚业务数据库访问，连接 MySQL 并提供账号及玩家数据读写。 |
| Payment | 管理支付订单、渠道下单、回调校验及支付结果通知。 |

## 架构与通信

服务间消息使用 Protocol Buffers 编码，通过统一传输接口发送。相同部署域内的服务使用共享内存队列进行点对点通信，并通过发布订阅通道进行域内广播；跨域消息先到本地 Router，再由 Router 通过 TCP 转发至目标域。客户端可通过 TCP 或 WebSocket 接入，HTTP 用于登录及支付回调等接口。

服务实例向 etcd 注册并维护租约及健康信息。Router 读取实例视图并维护本域共享内存路由表；业务服务从本地路由表选择目标实例，消息发送热路径不查询 etcd。Redis 用于会话及热数据等场景，MySQL 用于持久化数据。

## 设计概述

- 按部署域选择通信路径，同域使用共享内存，跨域通过 Router 经 TCP 转发。
- 将 etcd 服务发现与消息发送路径分离，由 Router 发布本域共享路由表。
- 通过租约和代际标识协调路由表发布，业务进程只读本地路由视图。
- 统一点对点、广播和异步请求响应接口，支持请求关联、超时与取消。
- 按职责组合服务进程，明确域内共享内存与跨域网络通信的边界。

具体机制与实现依据见[架构案例](portfolio/architecture-cases.md)。

## 已实现能力

- 进程化服务架构，支持多个服务类型及同类型多实例部署。
- 统一的服务间消息传输、请求响应和域内广播能力。
- TCP 与 WebSocket 客户端接入，以及 OAuth 第三方登录集成。
- 场景、全局协调和战斗相关业务服务。
- 多渠道支付下单与通知处理。各支付渠道支持的操作以实际接入范围为准；渠道查单和退款能力并非通用支持项。
- Docker Compose 与 Kubernetes（Kustomize）部署配置。

## 技术栈

| 领域 | 技术 |
|---|---|
| 开发语言 | C++17 |
| 异步网络 | Boost.Asio |
| 消息与接口 | Protocol Buffers、gRPC |
| 同机服务间通信 | 自研共享内存队列与发布订阅模块 |
| 服务发现与路由 | etcd、Router、共享内存路由表 |
| 数据存储 | Redis、MySQL |
| 容器与编排 | Docker、Docker Compose、Kubernetes、Kustomize |
| 客户端入口 | HAProxy |

## 文档导航

- [架构设计](architecture/architecture_design.md)：服务职责、通信机制、服务发现、数据流与部署模型。
- [部署指南](deployment/deployment.md)：部署形态、运行依赖与环境要求。
- [Kubernetes 部署](deployment/kubernetes.md)：Kustomize 资源结构及 Kubernetes 部署模型。
- [Ubuntu 容器环境](deployment/ubuntu_docker_setup.md)：Docker 与共享内存相关的主机准备事项。
- [GitLab CI/CD](devops/gitlab-ci-cd.md)：持续集成、镜像交付和部署流水线说明。

- [性能报告](performance/performance-report.md)
- [English](en/README.md)


