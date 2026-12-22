# NimbusCluster 架构设计

本文介绍 NimbusCluster 的服务组成、通信方式、路由与数据流。内容描述仓库当前提供的实现和部署模型。

## 1. 总体架构

NimbusCluster 由多个独立进程组成。客户端连接由 Gateway 接入，Login 负责身份认证，业务请求由 Logic、Scenes、Global 和 Battle 等服务处理；DBAgent 汇聚数据库访问，Payment 处理支付订单及渠道通知。Router 为服务间通信提供域内路由与跨域转发。

```text
客户端 ── TCP / WebSocket ──> HAProxy ──> Gateway
客户端 ── HTTP ──> 登录入口 ──> Login
支付渠道 ── HTTP ──> Payment

Gateway ── 服务间消息传输 ──> Logic / Scenes / Global / Battle
业务服务 ── 数据访问消息 ──> DBAgent ──> MySQL
业务服务 ── 会话与热数据 ──> Redis

             etcd ── 实例视图 ──> Router ──> 本域共享内存路由表
```

系统以 `domain_id` 表示服务部署域，以服务类型和实例编号标识具体服务实例。各服务可在同一域内部署多个实例。Router 与业务进程共同部署在服务域内，Router 负责接收跨域转发流量并维护该域的路由表。

## 2. 服务职责

| 服务 | 主要职责 |
|---|---|
| Gateway | 维护客户端 TCP、WebSocket 连接，处理心跳和连接与会话映射。 |
| Login | 处理注册、登录、OAuth 身份认证和会话创建。 |
| Router | 解析服务路由、转发跨域消息，并维护本域路由表。 |
| Logic | 执行会话校验、玩家数据管理和核心业务处理。 |
| Scenes | 处理场景、地图、房间及大厅相关功能。 |
| Global | 处理全局统计、排行榜、全服广播、匹配队列及战斗实例分配。 |
| Battle | 管理战斗实例和规则，并处理战斗结算与战报。 |
| DBAgent | 提供业务服务使用的 MySQL 数据访问能力。 |
| Payment | 管理支付订单、渠道下单和支付回调通知。 |

## 3. 通信模型

### 3.1 服务间消息

业务消息以 Protocol Buffers 表示，经统一传输接口发送。传输层依据目标实例所在域选择路径：同域点对点通信使用共享内存 Push-Pull 队列，跨域通信将消息发送到本地 Router，再通过 TCP 转发至目标域 Router 并投递给目标服务。域内广播通过共享内存发布订阅通道完成，不自动扩展为跨域广播。

请求响应支持关联请求标识、异步回调、超时和取消。消息处理器依据命令类型完成解码、处理前后钩子和业务分发。客户端连接使用 TCP 或 WebSocket；HTTP 服务承载登录及支付回调等请求。

## 4. 服务发现与路由

服务实例通过 `EtcdRegistrar` 向 etcd 注册，并使用租约维护实例在线状态及健康信息。Router 的 `EtcdRouteInformer` 获取实例视图，结合配置的服务拓扑生成可用路由。Router 实例通过 `PriorityLeaderLease` 协调路由表发布者；发布端写入共享内存路由表，业务进程读取本域路由表进行选路。

etcd 是实例注册与观察的数据来源，共享内存路由表供本域消息热路径使用。业务消息发送不逐条查询 etcd。路由状态变化时，Router 根据新的实例视图更新路由表；无法确认有效路由时，发送方按传输接口返回失败状态。

## 5. 数据流与存储

典型客户端业务链路为：

```text
客户端 → HAProxy → Gateway → Logic / Scenes / Global / Battle → DBAgent → MySQL
                                  ↕                         ↕
                                Router                    Redis
```

Login 使用 OAuth 提供商认证并创建会话。Gateway 将已建立连接关联到玩家会话，并将业务消息转交相应服务。Logic、Scenes、Global 和 Battle 按各自职责处理业务；需要持久化数据时，经 DBAgent 访问 MySQL。Redis 用于会话、账号索引及其他热数据场景。Payment 管理订单状态，并在渠道通知通过校验后向业务服务发送发货通知。

## 6. 配置与服务生命周期

服务使用本地 `localconf.pbtxt` 配置本实例参数，并加载集群 `topology.pbtxt` 描述的服务拓扑；`serverconf.pbtxt` 可提供本地拓扑覆盖。进程启动时加载配置、初始化日志与依赖连接、注册服务实例、初始化传输及消息处理组件，随后运行 Boost.Asio 事件循环。服务退出时停止接收新工作并释放连接与注册资源。

配置文件和字段应以 `config/` 中的现行示例及对应 Protobuf 定义为准。部署环境需要保证服务拓扑、实例编号、监听地址和端口相互匹配。

## 7. 部署模型

项目提供 Docker Compose 与 Kubernetes Kustomize 配置。每个业务部署域包含该域的 Router 及相应业务进程；共享内存用于同域进程通信，因此同一域的相关进程必须处于可共享该域 IPC 资源的运行环境中。不同域通过 Router 的 TCP 转发互联。

Kubernetes 配置使用 Pod 内共享内存卷承载同域 IPC 数据。对外入口由 HAProxy 暴露；数据库、etcd 和内部业务端口按集群内部服务方式连接。具体资源和环境要求见[部署指南](../deployment/deployment.md)与[Kubernetes 部署](../deployment/kubernetes.md)。

## 8. 功能边界

- 传输层提供同机共享内存通信和跨域 TCP 转发，不支持跨主机共享内存。
- 域内发布订阅不提供内置的跨域广播语义。
- 第三方登录目前集成 Google、Facebook 和 Apple 提供商；具体认证行为受各提供商配置及协议约束。
- 支付服务提供订单创建、通知验证及订单结果处理。查单、退款等操作并非所有渠道均已实现，不能视为各渠道的统一能力。
- 共享内存容量、服务实例数及消息负载需依据部署规模配置；容器和 Pod 必须为共享内存提供足够容量。
