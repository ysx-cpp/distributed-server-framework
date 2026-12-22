# NimbusCluster 分布式游戏服务器框架

[English](../en/portfolio/README.md)

NimbusCluster 是基于 C++17 的分布式游戏服务器框架，包含接入、业务、场景、战斗、支付和数据访问服务。

![架构图](architecture-zh.png)

[可编辑架构图](architecture-zh.svg)

## 设计概述

| 设计 | 实现方式 |
|---|---|
| 共享内存与 TCP | 同域使用共享内存队列，跨域由 Router 经 TCP 转发。 |
| 服务发现与投递分离 | Router 将 etcd 实例视图与拓扑转换为本地路由表。 |
| 路由发布协调 | 租约和代际标识约束共享路由表写入。 |
| 异步消息 | 统一接口支持点对点、广播、请求关联、超时与取消。 |
| 服务域 | 按职责组合共享 IPC 资源的进程，跨域通过 Router 互联。 |

## 项目范围

支持 TCP、WebSocket 接入，HTTP 登录和支付回调。服务消息使用 Protocol Buffers，异步 I/O 使用 Boost.Asio。Redis 存储会话及热数据，MySQL 持久化业务数据。提供 Compose 和 Kubernetes 配置。

## 技术资料

- [架构案例](architecture-cases.md)
- [架构设计](../architecture/architecture_design.md)
- [性能报告](../performance/performance-report.md)
- [部署指南](../deployment/deployment.md)


