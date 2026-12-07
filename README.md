# 分布式游戏服务器框架

分布式游戏服务器框架是一个基于 C++ 的分布式游戏服务器集群框架。项目采用进程化微服务架构，将玩家接入、登录认证、消息路由、业务逻辑、场景管理、战斗协调、战斗引擎与数据库访问拆分为独立节点，便于按服务职责扩展和部署。

![架构全景图](architecture/panoramic_architecture_diagram.png)

## 架构设计概述

**能力定位**：`ipc::middleware` 提供本机共享内存数据面，`common` 提供节点运行时与应用通信层。两者均为本项目自研子集，不引入外部中间件运行时，也不宣称完整实现或端到端免复制。详细能力边界与差距见 [架构设计 §4.8](architecture/architecture_design.md#48-能力边界与实现范围)。

> **命名对应（2026-12-06 更新）**：底层 IPC 库已由旧称 `ipc::framework` / `libipc_framework.a` / `src/thirdparty/ipc/framework/` 更名为 `ipc_middleware`（命名空间 `ipc::middleware`、CMake target `ipc_middleware`、源码目录 `src/thirdparty/ipc/middleware/`）。下文仍出现的 `NIMBUS_IPC_FRAMEWORK_*` 环境变量、`FrameworkTransport`、`frameworktransport.*` 文件名、`framework_epoch` / `framework_ready` 及 `NIMBUS_IPC_BACKEND=framework` 取值是代码中沿用的真实标识符，分别对应 `ipc_middleware` 的配置入口与业务适配层；专题目录 `ipc-framework/` 保留原名，其内容即 `ipc_middleware` 接入与演进文档；`FrameworkCMTransport` 为 `[废弃]` 历史标识符，目标态不存在。

### 服务节点

| 节点 | 目录 | 主要职责 |
|------|------|----------|
| Router | `src/router/` | **控制面执行者 + 转发面** `[修改]`：`PriorityLeaderLease` 按静态顺位选主（自动接管、恢复不抢占），唯一 leader 判定健康、reconcile（拓扑 × 在线实例）并提交 SHM fence 后写本域 SHM；`EtcdRouteInformer` 监听实例前缀，跨 Domain TCP 转发，同 Domain SHM 兜底；本容器业务进程只读该 SHM 路由表 |
| Gateway | `src/gateway/` | 玩家 TCP / WebSocket 长连接、心跳检测、uid↔session 连接映射、CS 下行消息拦截器 |
| Login | `src/login/` | HTTP 注册/登录、OAuth 2.0 认证（Google/Facebook/Apple）、会话与 token 创建 |
| Logic | `src/logic/` | 会话验证、玩家在线数据管理、核心业务逻辑、GM 命令、OnBefore 中打开用户共享内存 |
| Scenes | `src/scenes/` | 场景、地图、房间/大厅相关状态与同步逻辑、gRPC 预留跨语言接口 |
| Global | `src/global/` | **全局协调（Leader-Follower）**：在线统计、排行榜、全服广播、战斗匹配队列、Battle 实例分配；Leader 由 `RouteLookupLeader(GLOBAL)` 取 SHM 路由表中 `instance_id` 最小健康实例确定 |
| DBAgent | `src/dbagent/` | MySQL 统一访问入口、账号/用户/第三方账号读写、动态建表（基于 protobuf field options） |
| Battle | `src/battle/` | 战斗引擎实例：BattleInstance + BattleRule、结算（SettleManager）、战报（StatsManager）、battlerpc.proto |
| Payment | `src/payment/` | **支付服务**：订单状态机（OrderManager）、渠道注册（Google/Paddle/XorPay/Mock）、订单存储（RedisOrderStore）、发货通知到 Logic、HTTP 回调入口 |

### 通信与数据流

客户端登录后通过 `Gateway` 建立 TCP 或 WebSocket 长连接，业务消息统一经 **`FrameworkTransport`**（`ITransport` 的唯一实现）收发：`TransportSelector` 按 `DomainId == domain_id` 决策，同域经自研 `ipc::middleware` 的 `ShmTransport` 直投 `svc_<server_id>`；跨域时业务进程仍 SHM 投本机 Router，Router 经 middleware `TcpTransport` 转发到目标 domain Router 后再本地投递。广播走 `bcast_<domain_id>_<server_type>` Pub-Sub，限本 domain。各服务启动时从本地配置（`localconf.pbtxt`）加载本机信息与 `topology.pbtxt` 全集群拓扑（ConfigManage 合并）；`[修改]` 目标态统一经 `EtcdRegistrar`（lease 自注册 + 健康字段刷新）上报在线实例；Router 经 `EtcdRouteInformer` 读取实例视图，按静态顺位选主并判定健康、reconcile，只有唯一 leader 提交 SHM fence 后写本域 SHM，业务进程只读 SHM。`[废弃]` `cm` 注册和观察者通知为遗留实现，实施时移除，不作为并行回退。`Logic` 负责会话与业务处理，需要持久化时通过 `DBAgent` 访问 MySQL，并通过 Redis 缓存会话、账号索引。`Global` 作为全局协调层处理匹配、排行榜与全服广播，`Battle` 作为战斗引擎实例执行具体战斗逻辑，`Payment` 负责订单支付与发货触发。

Logic / Scenes / Battle 预留跨语言 gRPC 接口（Python / Go 活动服接入）。

典型链路：

```text
Client -> HAProxy -> Gateway/Login/Payment -> FrameworkTransport -> Logic/Scenes/Global/Battle -> DBAgent -> MySQL/Redis
                                      ↑ Router 转发面（跨 Domain middleware TCP；同 Domain middleware SHM）
```

### 启动模型

所有业务节点（Gateway / Login / Logic / Scenes / Global / DBAgent / Battle / Payment）共享同一启动骨架：加载本地配置（`localconf.pbtxt` + `topology.pbtxt`）→ 初始化日志 + Redis → `EtcdRegistrar` lease 自注册并刷新 ready/健康字段 → 打开本机 Router 维护的 SHM 路由表 → 构造 Service（继承 INode，内部通过 `MakeFrameworkTransport` 创建 `FrameworkTransport` + `MessageHandler`）→ 启动 Boost.Asio 事件循环。`[废弃]` 遗留 `InitCMTransport()` / CM 注册链路实施时移除。

**Router（每 Domain ×2，domain=0 除外）** 是控制面执行者 + 转发面 + SHM 写表节点 `[修改]`：服务注册/Lease 心跳由 etcd 承担；`PriorityLeaderLease` 按静态顺位选主（故障自动接管、恢复不抢占），唯一 leader 判定健康并用 `RouteReconciler` 将「静态拓扑 × 在线实例」展开为路由条目，提交 SHM fence 后由 `RouteTableShmWriter::WriteFull` 写入本域 SHM 路由表，本容器业务进程只读。

### 核心能力

- **FrameworkTransport + INode 中介者**：业务层通过统一 `ITransport` 接口与底层通信解耦；`TransportSelector` 按 Domain 选路，同域 SHM 直投 `svc_<server_id>`，跨域 SHM 投本机 Router 后由 Router 经 middleware TCP 转发到目标 domain；业务 Handler 与 RPC pending 回调在同一业务 io 上串行执行，纯解码可在其他线程完成但不得触碰业务状态
- **etcd + Router 控制面（唯一目标方案）** `[修改]`：业务实例 `EtcdRegistrar` lease 自注册并刷新健康字段；Router 按静态顺位选主（`PriorityLeaderLease`，自动接管、恢复不抢占），唯一 leader 判定健康、`EtcdRouteInformer` 读实例前缀后增量 reconcile，提交 SHM fence 后写本域 SHM；业务进程只读 SHM、不在热路径查 etcd。`[废弃]` `ControlPlaneDecider`、`ControlDecision`、`/nimbus/config/control/route-policy`、`RouterObserver`、`FrameworkCMTransport` 及 Redis `router:servers`/`router:version` 均不是目标态概念，`cm` + Redis 路径实施时移除，不设并行回退
- **MessageHandler 6 步流水线**：pkg 空检查 → request_id 回包匹配 → cmd 查表 → Protobuf 反序列化 → OnBefore 钩子 → 业务 handler → OnAfter 钩子
- **战斗引擎**：BattleEngine / BattleInstance / BattleRule / SettleManager / StatsManager 完整战斗生命周期
- **支付服务**：OrderManager 订单状态机 + ProviderRegistry 渠道路由（Google/Paddle/XorPay/Mock）+ RedisOrderStore 存储 + 发货通知 Logic
- **WebSocket 接入**：Gateway 同时支持 TCP 和 WebSocket 客户端
- **OAuth 2.0 认证**：Google / Facebook / Apple 三大提供商（授权码模式 + JWT 验证 + JWKS 验签）
- **容器化部署** `[修改]`：Docker Compose 编排 + Kubernetes（Kustomize）部署，etcd 集群承担唯一服务发现/注册/Lease/健康/Watch/一致性存储，Router 承担选主、健康判定、reconcile 与 fence 写表

更完整的架构细节见 [architecture/architecture_design.md](architecture/architecture_design.md)。

## 技术栈

| 层级 | 技术 |
|------|------|
| 语言标准 | C++17 |
| 构建系统 | CMake |
| 异步 IO | Boost.Asio |
| 消息协议 | Protobuf |
| 跨语言 RPC | gRPC（Logic / Scenes / Battle / Global 预留跨语言接口） |
| 进程间通信 | 自研 `ipc::middleware`：Push-Pull SHM（`svc_<server_id>`）+ Pub-Sub 广播（`bcast_<domain_id>_<type>`）+ 跨域 middleware `TcpTransport` |
| 服务发现 `[修改]` | etcd（EtcdClient + EtcdRegistrar + EtcdRouteInformer，唯一注册/Lease/健康/Watch/存储）+ Router（`PriorityLeaderLease` 选主、健康判定、reconcile、fence 写表）；`[废弃]` 遗留 `cm` 双实现实施时移除 |
| 配置 | 本地 `localconf.pbtxt` + 全集群 `topology.pbtxt`（ConfigManage 合并） |
| 缓存 | Redis / redis-plus-plus |
| 持久化 | MySQL 8.0 / mysql-connector-cpp |
| 日志 | Google glog |
| 容器化 `[修改]` | Docker / Docker Compose（etcd 集群作唯一服务发现/注册/Lease/健康/Watch/存储，Router 作控制面执行者） |
| 负载均衡 | HAProxy |
| 第三方认证 | OAuth 2.0（Google / Facebook / Apple） |
| 支付渠道 | Google Play / Paddle / XorPay / Mock（ProviderRegistry） |
| 编排 | Kubernetes + Kustomize（`k8s/base` + `k8s/scripts`） |

## 快速开始

### 本地构建

```bash
mkdir -p build
cd build
cmake ..
cmake --build .
```

Release 构建：

```bash
mkdir -p build
cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build .
```

### Docker 启停

开发环境（直接调用 Compose）：

```bash
cd docker
bash docker-compose-up.sh
bash docker-compose-down.sh
```

生产环境（Pull GHCR 镜像）：

```bash
cd docker
NIMBUS_IMAGE=ghcr.io/<org>/nimbuscluster:<tag> sh docker-compose-prod-up.sh
sh docker-compose-prod-down.sh
```

部署环境、依赖安装、端口和脚本关系见 [deployment/deployment.md](deployment/deployment.md)。

## 文档索引

### 阅读路径建议

- **第一次接触本项目**：先读本文（README），再读 [架构设计](architecture/architecture_design.md)
- **准备搭本机开发环境**：读 [部署指南](deployment/deployment.md)，以及 [Ubuntu Docker 安装](deployment/ubuntu_docker_setup.md)
- **准备部署到生产或 Kubernetes**：先读 [部署指南](deployment/deployment.md)，再读 [Kubernetes 部署](deployment/kubernetes.md)
- **了解 CI/CD 流水线**：读 [GitLab CI/CD](devops/gitlab-ci-cd.md)

### 架构设计

| 文档 | 重点 |
|------|------|
| [architecture/architecture_design.md](architecture/architecture_design.md) | 服务节点职责、通信与发现、生命周期、部署模型、节点模型、通信契约，以及 `ipc::middleware` 数据面与自研节点运行时的设计边界 |

### 部署运维

| 文档 | 重点 |
|------|------|
| [deployment/deployment.md](deployment/deployment.md) | 本地构建、Docker Compose 启停（开发 + 生产）、端口与配置、服务启动顺序 |
| [deployment/kubernetes.md](deployment/kubernetes.md) | Kubernetes + Kustomize 部署：base 与 overlays dev/prod 结构、部署/销毁脚本 |
| [deployment/ubuntu_docker_setup.md](deployment/ubuntu_docker_setup.md) | Ubuntu 上 Docker / Docker Compose / 内核配置（shm_size、core_pattern、ipcmk）一次性安装 |

### 工程流程

| 文档 | 重点 |
|------|------|
| [devops/gitlab-ci-cd.md](devops/gitlab-ci-cd.md) | GitLab CI 4-stage 流水线：build → test → image → deploy |




