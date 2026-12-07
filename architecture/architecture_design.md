# 分布式游戏服务器集群 —— 架构设计

> **版本**：v2.0
> **目标读者与适用范围**：面向后端开发、运维部署、架构评审与新成员入职；覆盖节点职责、数据面通信、控制面数据流、存储与部署约束。

本文档定义 NimbusCluster 分布式游戏服务器集群的架构、节点职责、通信机制、生命周期、服务发现、数据存储、部署和兼容性约束。核心设计由 **节点生命周期 + 显式通信语义 + 自研 `ipc::middleware` 本机共享内存数据面 + Router 跨 DomainId 转发面 + etcd + Router 控制面** 组成。

> **命名约定**：底层 IPC 库为 `ipc_middleware`（命名空间 `ipc::middleware`、CMake target `ipc_middleware`、源码目录 `src/thirdparty/ipc/middleware/`）。`NIMBUS_IPC_FRAMEWORK_*` 环境变量、`FrameworkTransport`、`frameworktransport.*` 文件名、`framework_epoch` / `framework_ready` 及 `NIMBUS_IPC_BACKEND=framework` 取值对应 `ipc_middleware` 的配置入口与业务适配层。

## 目录

1. [项目定位与约束](#1-项目定位与约束)
2. [架构全景](#2-架构全景)
3. [服务节点详解](#3-服务节点详解)
4. [通信架构](#4-通信架构)
5. [服务发现与路由表分发](#5-服务发现与路由表分发)
   - [5.1 总体架构](#51-总体架构)
   - [5.2 实例注册与健康 schema](#52-实例注册与健康-schema)
   - [5.3 健康刷新与新鲜度判定](#53-健康刷新与新鲜度判定)
   - [5.4 Router 选主与运行期监控](#54-router-选主与运行期监控)
   - [5.5 Reconcile 与 SHM 写入门禁](#55-reconcile-与-shm-写入门禁)
   - [5.6 消费者读取与段替换感知](#56-消费者读取与段替换感知)
   - [5.7 权限、审计与故障降级](#57-权限审计与故障降级)
6. [核心流程](#6-核心流程)
7. [数据存储设计](#7-数据存储设计)
8. [关键设计模式](#8-关键设计模式)
9. [部署架构](#9-部署架构)
10. [节点运行模型与通信契约](#10-节点运行模型与通信契约)

---

## 1. 项目定位与约束

### 1.1 项目定位

NimbusCluster 是一个 **进程化微服务** 的 C++17 游戏服务器集群。框架将典型 MOBA / MMORPG 所需的能力拆分为 **9 种服务节点类型**（`CLUSTER_MANAGER=9` wire number 保留，禁止复用），通过 `server_id` 高 16 位（DomainId）区分物理容器。同域（`DomainId == domain_id`）经自研 `ipc::middleware` 的 Push-Pull SHM 直投 `svc_<server_id>`，广播走 Pub-Sub `bcast_<domain_id>_<server_type>`；跨域时业务进程仍以 SHM 投递本机 Router，Router 经 middleware `TcpTransport` 转发到目标 DomainId Router 后本地投递。

**路由表分发**采用 **etcd + Router 控制面 → Router SHM** 架构：etcd 是实例注册、Lease、健康状态与 Watch 的权威来源；业务实例经 `EtcdRegistrar` 自注册（schema v1）并周期刷新健康字段；Router 内的 `EtcdRouteInformer` 以固定读点做全量快照、以 Watch 批次做增量更新，`RouteReconciler` 将**本域**静态拓扑与在线实例视图求交生成路由条目；由同域唯一 leader（`PriorityLeaderLease`）通过 `ShmPublisher` 先提交 SHM fence（`publisher_generation`），再以 `WriteFull` 原子发布完整快照。业务进程只读本机 SHM，不在发送热路径访问 etcd。健康判定规则由 Router 在本地以单调时钟确定性计算，不存在独立的控制决策服务或决策 key。

业务层通过 **INode 中介者 + FrameworkTransport + MessageHandler** 三件套与底层通信完全解耦，业务服务开发者只需注册 cmd 处理器，无需关心底层走 SHM 还是 TCP。

**能力定位**：`ipc::middleware` 提供本机 SHM 数据面（端点、段、缓冲区句柄、背压、链路质量段头），`common` 提供节点运行时与应用通信层（节点上下文、事件循环、阶段式启停、链路契约）。**控制面由 etcd 与 Router 协同承担**：etcd 负责服务发现/注册/Lease/健康/Watch/一致性存储，Router 负责选主、健康判定、路由计算与本地 SHM 写表。

### 1.2 主要技术约束

| 约束 | 说明 |
|------|------|
| C++17 单体仓库 | 所有服务共用一份 CMake 顶层，减少构建复杂度 |
| Boost.Asio 单线程 io_context | 每个服务实例 1 个 io_context，多实例并行，避免共享状态 |
| Protobuf + gRPC | 统一消息编码；gRPC 仅用于跨语言接口预留，内部 RPC 走 SHM/TCP |
| middleware 服务命名 | 点对点 `svc_<server_id>`、广播 `bcast_<domain_id>_<server_type>`；SHM 段名 `fw_d<domain_id>_<service>` / `d<domain_id>_<service>` |
| Redis + MySQL | Redis 做热数据与排行榜存储，MySQL 做持久化存储；路由表权威源为 etcd + 本地 SHM |
| 9 种服务节点定义集 | Router / Gateway / Login / DBAgent / Logic / Scenes / Global / Battle / Payment，由 `protocol::ServerType` 枚举统一管理（`PAYMENT = 10`；`CLUSTER_MANAGER = 9` 与 `clustermanager` 配置字段号 10 为保留位，禁止复用）。扩展节点类型须同步更新 proto 枚举、路由契约（`ResolveDstByType` 分支）、SHM 池预算与新节点的构建 / 部署清单 |
| ServerID 编码规则 | `uint32_t server_id = ((domain_id << 16) & 0xFFFF0000) \| ((type << 8) & 0x0000FF00) \| (instance_id & 0x000000FF)`；例：DomainId 2 + Logic(5) + instance_id 0 = 0x00020500 |

`instance_id` 是 **DomainId 内、服务类型内** 的实例编号，不同服务类型可复用同一 instance_id（例如 `domain_id=2` 下 Logic 0 与 Gateway 0 并存）。每类实例按 1~2 个部署，8 位空间上限 255；扩容时先在同 domain_id 内增加 instance_id（不改 proto），超过 255 时须扩展 ServerID 编码并同步更新 `RouteLookupOwner` / `SelectLeader` 的解码逻辑。新增服务类型或跨域部署须按 4.6 的池预算重新核算 ring 数。

### 1.3 通信架构概览

| 场景 | 协议/通道 | 说明 |
|------|-----------|------|
| 客户端 → Gateway | TCP / WebSocket | HAProxy 前置 TCP 负载均衡；Login 走 HTTP 重定向登录 |
| 服务 → 服务（同域） | **`FrameworkTransport` → middleware `ShmTransport`**（Push-Pull，`svc_<server_id>`） | `TransportSelector` 判定 `route.domain_id == effective_domain_id_` 后直投目标进程 SHM ring，不经应用层中转 |
| 服务 → 服务（跨域） | **SHM 投本机 Router → middleware `TcpTransport` → 目标 domain_id Router → SHM** | `FrameworkTransport::DoSend` 将投递目标换为 `RouteLookupLocalRouter()`，内层 `Package.dst` 保持最终目标，业务无感 |
| 广播 | `BroadcastPublisher` Pub-Sub（`bcast_<domain_id>_<server_type>`） | 限本 domain_id；无订阅者返回成功并丢弃；不做跨域广播 |
| Gateway → Logic → DBAgent | SHM（同 DomainId） | 典型热路径，经 middleware SHM 直投 |
| 服务实例注册 | **`EtcdRegistrar` lease 自注册 + schema v1 健康字段周期刷新** | LeaseGrant → 条件化 Put（比较 key 当前 lease 归属）→ KeepAlive；`health_code` 变化时脏标记刷新，同时无条件周期写回 `health_updated_at_unix_ms`；优雅退出先置 `deleting=true` 再撤销 lease。Router 仅写自身注册 key 与自身 candidate/claim key |
| 路由表分发 | **`EtcdRouteInformer`（固定读点 + Watch 批次）→ `RouteReconciler`（本域拓扑 × 在线实例 × 本地单调时钟）→ `PriorityLeaderLease` 选主 → `ShmPublisher` fence + `WriteFull`** | 健康判定在 Router 内确定性完成；generation 以 claim `create_revision` 为 token，先 fence 再全量同步；`snapshot_valid=0` 时读侧 fail-closed；消费者通过 `RouteLookupByType` / `RouteLookupLeader` 乐观锁读取，并按名称重开段检测段替换 |
| Login → DBAgent | SHM（同 DomainId）或经 Router TCP（跨 DomainId） | OAuth 三提供商账号校验 |
| Global → Battle | `FrameworkTransport`（跨 DomainId 经本机 Router） | 战斗匹配分配、结算通知 |
| 客户端 → Payment | HTTP（商家回调 + 查询） | 支持 Google Play / Paddle / XorPay / Mock 渠道通知 |
| Logic → Payment | SHM 或经 Router TCP（跨 DomainId） | 创建订单、查询状态、通知发货 |

---

## 2. 架构全景

### 2.1 架构全景图

```mermaid
graph TD
    subgraph "客户端"
        C[Game Client]
    end

    subgraph "DomainId 2（server 容器）"
        RA[Router-2 转发面]
        GWA[Gateway 0/1]
        LOGA[Logic 0/1]
        SCA[Scenes 0/1]
        DBA1[DBAgent 0/1]
        RA -. "SHM RouteTable" .-> GWA
        RA -. "SHM RouteTable" .-> LOGA
        RA -. "SHM RouteTable" .-> SCA
        RA -. "SHM RouteTable" .-> DBA1
    end

    subgraph "DomainId 4（battle 容器）"
        RB[Router-4 转发面]
        BATB[Battle 0/1]
        DBA2[DBAgent 0/1]
        RB -. "SHM RouteTable" .-> BATB
        RB -. "SHM RouteTable" .-> DBA2
    end

    subgraph "DomainId 6（payment 容器）"
        RP[Router-6 转发面]
        PAY[Payment 0/1]
        DBA6[DBAgent]
        RP -. "SHM RouteTable" .-> PAY
        RP -. "SHM RouteTable" .-> DBA6
    end

    subgraph "控制面（etcd + 静态拓扑/manifest）"
        ETCD[(etcd ×3<br/>注册/Lease/健康/Watch)]
        TOPO[静态拓扑 serverconf<br/>跨域 Router 端点唯一来源]
        MAN[topology manifest<br/>SHA-256 摘要 + 单调 epoch]
        REDIS[Redis<br/>业务热数据/排行榜]
        TOPO -. "本域条目 + 跨域端点" .-> RA
        TOPO -.-> RB
        TOPO -.-> RP
        MAN -. "候选顺位/选举校验" .-> RA
        MAN -.-> RB
        MAN -.-> RP
    end

    subgraph "独立容器"
        LG[Login ×2]
        GL[Global ×2]
    end

    subgraph "全局组件"
        HAPROXY[HAProxy TCP/HTTP 负载均衡]
        MYSQL[(MySQL 8.0)]
    end

    C -- "HTTP Login" --> HAPROXY
    C -- "TCP/WebSocket" --> HAPROXY
    HAPROXY --> LG
    HAPROXY --> GWA

    GWA ==>|"SHM 同 DomainId"| LOGA
    LOGA ==>|"SHM"| SCA
    LOGA ==>|"SHM"| DBA1
    GWA -- "跨 DomainId TCP" --> RA
    RA -- "TCP" --> RB
    RB -- "TCP" --> RP
    ETCD -. "GetPrefix(固定读点) + Watch(批次)" .-> RA
    ETCD -.-> RB
    ETCD -.-> RP
    RA -- "自身注册/candidate/claim" --> ETCD
    RB -- "自身注册/candidate/claim" --> ETCD
    RP -- "自身注册/candidate/claim" --> ETCD
    RB -- "SHM" --> BATB
    BATB ==>|"SHM"| DBA2
    DBA1 --> MYSQL
    DBA2 --> MYSQL
    GL --> REDIS
    GWA --> REDIS
```

> 控制面为 **etcd + Router**：实例经 `EtcdRegistrar` 自注册并周期刷新 schema v1 健康字段；同域 Router 依据静态顺位与 manifest 选出唯一 leader，只有 leader 在 fence commit 后写本域 SHM；standby 参与选主但不写表、不置 ready。静态拓扑是跨域 Router 端点的唯一来源，不来自 etcd。业务进程只读 SHM，数据面不查 etcd。

### 2.2 服务节点一览表

| # | 服务类型 | Proto 枚举 | 目录 | 二进制 | 部署 | 核心职责 |
|---|---------|-----------|------|--------|------|---------|
| 1 | **Router** | `ROUTER = 1` | `router` | 每 DomainId ×2（domain_id=0 除外） | 各业务容器 | **控制面执行者 + 转发面**：`PriorityLeaderLease` 静态顺位选主（自动接管、恢复不抢占）→ `EtcdRouteInformer` 固定读点全量 + Watch 批次 → `RouteReconciler` 本域拓扑 × 在线实例 × 本地单调时钟健康判定 → `ShmPublisher` fence + `WriteFull` 写本域 SHM；仅 leader 写表并置 ready，standby 不写表、不 ready；跨 DomainId TCP 转发；业务进程只读该 SHM |
| 2 | Gateway | `GATEWAY = 2` | `gateway` | server 容器 ×2 | server | 玩家 TCP/WebSocket 接入、心跳、uid↔session 映射、CS 下行拦截器 |
| 3 | Login | `LOGIN = 3` | `login` | login 容器 ×2 | login | HTTP 注册/登录、OAuth 2.0（Google/Facebook/Apple）、token/session 分发 |
| 4 | DBAgent | `DB_AGENT = 4` | `dbagent` | server ×2 + battle ×2 + global ×2 + login ×2 + payment ×2 | 各业务容器 | MySQL 访问代理、动态建表、读写 RPC |
| 5 | Logic | `LOGIC = 5` | `logic` | server 容器 ×2 | server | 玩家状态、会话验证、核心业务、GM 命令 |
| 6 | Scenes | `SCENES = 6` | `scenes` | server 容器 ×2 | server | 场景/地图/房间、位置同步 |
| 7 | Global | `GLOBAL = 7` | `global` | global 容器 ×2 | global | **全局协调**：在线统计、排行榜、全服广播、战斗匹配队列；Leader 顺位选举（`instance_id` 最小者，经 `RouteLookupLeader`） |
| 8 | Battle | `BATTLE = 8` | `battle` | battle 容器 ×2 | battle | 战斗引擎：BattleInstance、BattleRule、SettleManager、StatsManager |
| 9 | **Payment** | `PAYMENT = 10` | `payment` | payment 容器 ×2 | payment 容器 | **支付服务**：桥接装配（transport → ProviderRegistry → OrderStore/OrderManager → PaymentHandler/PaymentHttpHandler）、订单状态机、渠道适配（Google/Paddle/XorPay/Mock）、Redis 存储、发货通知 Logic、HTTP 回调入口 |

### 2.3 部署拓扑

单台主机的典型部署：

```text
控制面基础组件（独立部署，非业务域节点）
├── etcd                  ×3  (唯一服务发现/注册/Lease/健康/Watch/一致性存储源)
├── topology manifest       (管理员发布，含 SHA-256 摘要与单调 epoch)
└── Redis                   (业务热数据/排行榜)

Host 1（login 容器，domain_id=1）
├── Router         ×2   (静态顺位 leader/standby：仅 leader fence 后写表)
├── Login          ×2
└── DBAgent        ×2

Host 2（server 容器，domain_id=2）
├── Router         ×2   (同上)
├── DBAgent        ×2
├── Gateway        ×2
├── Scenes         ×2
└── Logic          ×2

Host 3（global 容器，domain_id=3）
├── Router         ×2   (同上)
├── Global         ×2
└── DBAgent        ×2

Host 4（battle 容器，domain_id=4）
├── Router         ×2   (同上)
├── DBAgent        ×2
└── Battle         ×2

Host 5（payment 容器，domain_id=6）
├── Router         ×2   (同上)
├── Payment        ×2
└── DBAgent        ×2

全局组件：HAProxy（TCP/HTTP 负载均衡）、MySQL 8.0（持久化）
```

domain_id=0 不部署节点；`CLUSTER_MANAGER=9` wire number 保留、禁止复用。Router 在每个业务容器中维护本域 SHM 路由表，同容器内所有业务进程通过 `ServiceBase::RouteLookupByType` / `RouteLookupLeader` 以乐观锁读取，并按名称重开段检测段替换。候选 Router 与本域业务读者必须映射同一具名 SHM 段，部署/启动校验失败时 fail-closed。

---

## 3. 服务节点详解

### 3.1 控制面组件（etcd + Router 内组件）

控制面不设独立节点，由外部权威存储（etcd + 静态拓扑 + topology manifest）与 Router 进程内组件共同组成。

| 组件 | 位置 | 输入 → 输出 | 线程 | 失败行为 |
|---|---|---|---|---|
| `Registrar` | 所有业务进程与 Router | 本机身份 + 本地健康 → **仅本进程自身**的 etcd 实例条目 | 自有线程（保活 + 刷新） | 退避重注册；写失败告警；不得写其他实例 key |
| `PriorityLeaderLease` | 每个 Router 候选 | 静态顺位 + 自有 candidate/claim key + election lease → 唯一有效 claim 的 `create_revision` | 自有线程 | 租约丢失、claim/manifest/candidate 状态不确定或多 claim → 发布侧 fail-closed；恢复的高顺位候选不抢占 |
| `EtcdRouteInformer` | Router | etcd 本域前缀 → 实例视图 + 本地单调观测时刻 + source revision | Watch/relist 线程 + 过期调度器 | 退避重连；compacted 立即重列；到期主动 reconcile |
| `RouteReconciler` | Router | 本域静态拓扑 + 实例视图 + 当前时刻 → 路由条目快照（纯函数） | Informer 线程内调用 | 无外部副作用，便于单测注入 |
| `ShmPublisher` | Router | 路由条目快照 + source revision + publisher generation → 本域 SHM 表 | Informer 线程内调用 | fencing/revision 拒绝时丢弃并告警；写失败保留上次成功快照 |

**职责边界**：etcd 只做注册、Lease、健康状态、线性一致读写与 Watch，不做路由选择、不做 SHM 写表；Router 消费实例视图、确定性计算路由、写本域 SHM，并通过 `Registrar` 发布**自身** Router 注册状态（leader 置 ready，standby 保持不 ready），不得写或修改其他实例的注册/健康状态；业务进程只读 SHM，不在热路径查 etcd。

**配置前提**：生产环境 `leader_election_enabled` 必须为 true，否则 Router 启动失败；同域 Router 与业务读者须映射同一具名 SHM 段，启动自检不通过时 fail-closed。静态拓扑是跨域 Router host/port 的唯一来源，不由 etcd 下发。

### 3.2 Router（控制面执行者 + 转发面，每 DomainId ×2，domain_id=0 除外）

Router 在每个业务容器中承担双重职责：跨 DomainId TCP 转发 + 本域 SHM 路由表维护。每 DomainId 部署 **2 个候选实例**（`router <domain_id> <instance_id>` 启动，instance_id 1 端口 = instance_id 0 + 100），静态顺位 instance_id 0 优先于 1：

- **仅 leader 写表**：两个候选共享同一 SHM 段，但只有持有唯一有效 leader-claim 的 Router 才启动 informer、提交 fence 并写表；standby 不启动 informer、不写表、不置 ready。primary 故障后 standby 自动接管；恢复的高顺位 Router 不抢占当前 leader。
- **fence commit 生效**：claim key 的 `create_revision` 作为 `publisher_generation`。新 leader 必须先以 `FenceGeneration(token)` 提升 generation 并将 `snapshot_valid=0`，再启动全量同步；fence commit 前的在途旧写与旧快照读取属于已知切换窗口，fence commit 后旧 generation 写入一律拒绝。
- **跨进程写锁身份**：`writer_pid` 之外记录 Linux boot ID 与 `/proc/<pid>/stat` starttime，三者一致才视为同一存活 owner；身份不可验证时 fail-closed，不得仅凭 `kill(pid,0)` 清锁。
- **只读侧**：消费者读偶数版本、奇数重试；`snapshot_valid=0` 时清除缓存并 fail-closed；按名称重开段比对 `segment_instance_id` 以发现段替换。

| 维度 | 职责 |
|------|------|
| **转发面** | 接收本 DomainId 业务进程通过 SHM 投递的跨 DomainId 消息，解析 `msg.head.dst`，TCP 转发到目标 DomainId 的 Router |
| **路由表来源** | `PriorityLeaderLease` 取得唯一 claim → 校验 topology manifest 与三路 Watch → `FenceGeneration(token)` → `EtcdRouteInformer` 固定读点 `GetPrefix` + Watch 批次 → `RouteReconciler`（本域静态拓扑 × 在线实例 × 本地单调健康判定）→ `ShmPublisher::WriteFull` |
| **SHM 写入（双闸）** | 第一闸 generation fencing（拒绝旧代次）；第二闸 source revision（拒绝旧视图覆盖新视图）；同一写锁临界区提交条目、revision 与 `snapshot_valid` |
| **脏状态恢复** | 表头 `version` 为奇数或 owner 身份不可验证时不得偷锁；由当前 leader 在安全取得写锁后重建快照，超预算时 fail-closed 并告警 |
| **RouterAccess** | TCP Server：接收本 DomainId 业务进程的注册连接（绑定 `server_id → connection`）与跨 Domain 转发包；非注册/非通知包走 `transport.Forward` |
| **自身注册** | 通过 `Registrar` 发布**自身** Router 实例条目（绑定自身注册 lease）；leader 在完成 fence/全量同步后置 ready，standby 保持不 ready，不进入可用集合 |

**Router 子模块隔离与降级**：Router 进程内显式区分 `RouteTableWriter`（写表）与 `Forwarder`（跨域转发）两个子模块，各自独立指标与降级行为：

| 子模块 | 故障表现 | 降级行为 | 独立指标 |
|---|---|---|---|
| `RouteTableWriter` / `ShmPublisher` | 未获唯一 claim / fence 冲突 / SHM attach 失败 / version 持续奇数 / owner 身份不可验证 | 发布侧 fail-closed：保留上一版有效快照继续服务读取，写入失败告警，不停止转发；`snapshot_valid=0` 时读侧 fail-closed | 写失败次数、持锁等待时长、fence 拒绝次数、`router_fence_pending_total` |
| `Forwarder` | 目标 domain_id Router TCP 不可达 | 丢弃并计数（无跨 domain_id 重试），本域 SHM 直投不受影响 | 转发失败数、按目标 domain_id 的 RTT、连接重建次数 |

两者不互相阻塞：写表失败时仍可使用已有路由快照转发；转发失败时路由表仍正常更新。任一子模块不健康不得判定 Router 为 Ready（readiness 要求两者均可用）。

#### SHM 路由表结构（Router 写入，消费者只读）

```cpp
// src/common/cache/routetable.h —— layout 2，表头总长 128 字节
static constexpr uint32_t kMaxRouteEntries = 256;
static constexpr uint64_t kRouteTableMagic = 0x4E424D535F52544CULL;
static constexpr uint32_t kRouteTableLayoutVersion = 2;
inline std::string RouteTableShmName(uint32_t domain_id) {
    return "nimbus_route_table_d" + std::to_string(domain_id);
}

#pragma pack(push, 1)
struct RouteTableHeader {                              // 128 bytes（static_assert）
    uint64_t magic = kRouteTableMagic;
    ipc::shm::ShmAtomic<uint64_t> version{0};          // 奇数=写入中，偶数=一致
    uint32_t capacity = kMaxRouteEntries;
    uint32_t entry_count = 0;
    uint64_t last_full_update_ms = 0;                  // 启用：快照写入时刻
    ipc::shm::ShmAtomic<uint32_t> writer_pid{0};       // 持锁 writer PID
    uint32_t layout_version = kRouteTableLayoutVersion;
    int64_t  last_source_revision = 0;                 // etcd 源 revision 栅栏
    uint64_t publisher_generation = 0;                 // 当前 leader claim 的 create_revision
    uint8_t  segment_instance_id[16] = {};             // 每次建/重建段生成，用于检测段替换
    uint32_t snapshot_valid = 0;                       // 0=新任期尚无完整快照，读侧 fail-closed
    uint8_t  writer_boot_id[16] = {};                  // Linux boot ID
    uint64_t writer_start_ticks = 0;                   // /proc/<pid>/stat starttime
    uint8_t  reserved[28] = {};
};
#pragma pack(pop)
```

`RouteEntryShm` 由 `src/thirdparty/protos/pbfile/routetable.proto` 经 `proto2shm.py` 生成，字段为 `server_id / server_type / host[64] / port / domain / instance_id / healthy / ipc_backend[16] / framework_epoch / domain_id`。其中 `domain` 是部署域编号；`domain_id` 是 IPC 可见性边界标签，由 `IpcBackendConfig::EffectiveDomainId(item.domain())` 计算，并由 Reconciler 写入**条目所属实例的域映射**，不是写者本机值。后三项用于链路级能力协商，`CMRouteResolverAdapter::CanSend()` 校验收发端 backend/epoch 一致，未知能力拒绝投递。

段名按 domain_id 隔离。**段创建/重建权限**：所有 Router 可 attach 兼容的现有段；若段缺失或布局不兼容，只有唯一 effective claim 的 leader 可创建/替换具名段——新段先以 `publisher_generation=0`、`snapshot_valid=0`、新 `segment_instance_id` 初始化，再由该 leader 调用 `FenceGeneration(token)` 提交 fence，之后才可全量同步。standby 不得自行销毁或初始化共享段。旧段重建前，读侧须按名称重开段并比对 `segment_instance_id`；布局版本升级时须先停旧业务进程与旧 Router，再由唯一 leader 重建共享段后启动业务进程。

#### 路由表可见域与跨 DomainId 读取

`nimbus_route_table_d<domain_id>` 由**对应 domain_id 的 leader Router 写入**，条目集合为 **本域静态拓扑 ∩ 本域在线 etcd 实例** 的展开结果，**只包含本域条目**。跨域目标（如 Global Leader）的解析不依赖本表包含外域条目，而是依赖静态拓扑提供的跨域 Router 端点：

- **写入侧**：`EtcdRouteInformer` 按本域前缀 Get/Watch，拓扑来源为按域过滤的 `HostConfigMgr::GetByTypeInDomain`；Reconciler 把 `domain_id` 写为条目所属实例的域映射。外域条目不得写入本域表。
- **读取侧**：同一容器内的业务进程只 attach **本 domain_id 的那张表**；`RouteLookupByType` / `RouteLookupLeader` 返回本域目标。跨域请求由 `FrameworkTransport::DoSend` 改投本机 Router（依赖 `RouteLookupLocalRouter` 从表内取本域 Router 条目）后转发。
- **选路侧**：`TransportSelector` 比较目标条目的 `domain_id` 与本地 `effective_domain_id_`，不等时改投本机 Router，内层 `Package.dst` 保留最终目标；下一跳由 Router 的 `LookupRouterByDomain()` 决定，目标域 Router 的 host/port 来自静态拓扑。
- **一致性边界**：`snapshot_valid=1` 表示该表已有 leader 发布的完整快照；fence 后置 0 时读侧 fail-closed。读侧按轮询周期重新按名称打开段并比对 `segment_instance_id`，检测 unlink/recreate。各域快照在任期内由唯一 leader 串行提交；切换窗口内的短暂不一致由接收方 `IsLeader()` 二次校验和请求侧重试兜底（见 3.9）。

```mermaid
sequenceDiagram
    participant L as Logic(domain_id=2)
    participant T as 本容器 SHM 路由表 r2
    participant R2 as Router(domain_id=2)
    participant R3 as Router(domain_id=3)
    participant G as Global(domain_id=3)

    L->>T: RouteLookupLeader(GLOBAL)
    T-->>L: instance_id 最小健康实例（domain_id=3）
    L->>L: 目标 domain_id(3) != effective_domain_id_(2)，改投本机 Router
    L->>R2: 同域 SHM svc_<router_2>（内层 dst 保持最终目标）
    R2->>R2: LookupRouterByDomain(3)
    R2->>R3: middleware TcpTransport
    R3->>G: 同域 SHM 直投
    G->>G: IsLeader() 二次校验
    alt 仍是 Leader
        G-->>L: 正常处理
    else 已退位
        G-->>L: RESULT_NOT_LEADER（请求侧重试，见 3.9）
    end
```

### 3.3 Gateway

Gateway 是玩家接入网关，同时支持 **TCP** 和 **WebSocket** 两种客户端接入方式。

| 项 | 内容 |
|----|------|
| 继承 | `GatewayService : public ServiceBase` |
| ITransport | `FrameworkTransport`（`MakeFrameworkTransport`，同域 SHM 直投 + 跨域经本机 Router） |
| IMessageHandler | `GatewayHandler`（继承 `MessageHandler`） |
| 客户端接入 | `ClientAccess`（TCP 长连接）+ `WebSocketAccess`（WebSocket，独立 IClientAccess 实现） |
| 职责 | uid↔session 映射、心跳超时踢人、CS 下行拦截（GM 命令过滤） |
| CS 下行 | GatewayHandler 直接调用 `SendToClient`，经过 GatewayService 的 ClientAccess/WebSocketAccess 下发 |

### 3.4 Login

Login 提供 HTTP 登录注册 + OAuth 2.0 第三方认证。

| 项 | 内容 |
|----|------|
| 继承 | `LoginService : public ServiceBase` |
| ITransport | `FrameworkTransport` |
| IMessageHandler | `LoginHandler` |
| HTTP | 内嵌 HttpServer，路由 `/register`、`/login`、`/oauth/google`、`/oauth/facebook`、`/oauth/apple` |
| OAuth | 授权码模式 + JWT 验证；id_token 验签（JWKS endpoint） |
| 数据持久化 | 经 `FrameworkTransport` → SHM → DBAgent |
| Token | 签发 JWT access_token + Redis 中 session 记录 |

### 3.5 DBAgent

DBAgent 是 MySQL 统一访问代理，业务服务 **绝不应** 直接持有 mysql-connector 连接。

| 项 | 内容 |
|----|------|
| 继承 | `DBAgentService : public ServiceBase` |
| ITransport | `FrameworkTransport` |
| IMessageHandler | `DBAgentHandler` |
| MySQL | 每实例一个连接池；动态建表（从 protobuf Descriptor 读取表结构，`GenerateCreateTableSQL` 自动生成 DDL） |
| 数据表 | protobuf message 名即表名；DBAgent 启动时自动 `CREATE TABLE IF NOT EXISTS`（`CreateTable` 方法） |
| 请求分发 | 按 cmd 分发到 DB 请求处理器；写操作串行化保证单请求完整性 |

### 3.6 Logic

Logic 是业务核心。

| 项 | 内容 |
|----|------|
| 继承 | `LogicService : public ServiceBase` |
| ITransport | `FrameworkTransport` |
| IMessageHandler | `LogicHandler` |
| 玩家数据 | Redis 热数据 + DBAgent 持久化 |
| OnBefore 钩子 | `LogicHandler::OnBefore` 中打开玩家共享内存块（`UserInfoWrap::ShmUserInfo`，`SharedMemory<DBUserInfo>`），为同进程同 domain_id 跨 Logic 实例共享 |
| GM 命令 | cmd 表中注册 GM 命令处理器，支持在线 GM 指令下发 |
| CS 路径 | Gateway → `FrameworkTransport`(SHM) → LogicHandler → OnMessage → 业务处理 → `FrameworkTransport.Send`(SHM) → Gateway → ClientAccess |

### 3.7 Battle

Battle 是独立战斗服务，承担完整的战斗引擎职责。

| 项 | 内容 |
|----|------|
| 继承 | `BattleService : public ServiceBase` |
| ITransport | `FrameworkTransport` |
| IMessageHandler | `BattleHandler` |
| 核心组件 | `BattleEngine`（工厂 + 注册表）、`BattleInstance`（单场战斗状态）、`BattleRule`（胜负判定规则）、`SettleManager`（结算分发）、`StatsManager`（战报统计） |
| BattleEngine | `CreateBattle(SSBattleInitReq)` → 生成 `battle_id`（`next_battle_id_++`）→ 注册到 map；`OnTick()` 推进所有活跃 BattleInstance；`HandleAction(SSBattleActionReq)` 处理玩家操作 |
| 跨语言接口 | `battlerpc.proto` 预留 gRPC 接口，供 Python / Go 活动服调用 |
| 容器 | 独立 `docker/battle/docker-compose.yml`；启动脚本 `start_battle.sh`：router×2 + dbagent×2 + battle×2 |
| 与 Logic 协作 | 战斗开始由 Logic → Global（匹配分配）→ Battle 发起；结算结果 Battle → Global → Logic |

### 3.8 Scenes

| 项 | 内容 |
|----|------|
| 继承 | `ScenesService : public ServiceBase` |
| ITransport | `FrameworkTransport` |
| IMessageHandler | `ScenesHandler` |
| 职责 | 场景、地图、房间/大厅、位置广播；gRPC 预留 Scenes 跨语言接口 |

### 3.9 Global —— 固定顺位 Leader 选举

Global 是集群的 **全局协调层**，负责在线统计、排行榜、全服广播、战斗匹配队列。Global 采用 **Leader-Follower 多实例部署**，**Leader 由 SHM 路由表中的 `instance_id` 最小者担任**——纯确定性计算，无需分布式锁、无需选举动作、无需 host_id/rank 配置。

#### 核心职责

| 项 | 内容 |
|----|------|
| 继承 | `GlobalService : public ServiceBase` |
| ITransport | `FrameworkTransport`（同域 SHM + 跨域经本机 Router） |
| IMessageHandler | `GlobalHandler` |
| 在线统计 | 各 Logic 实例上报在线人数，Global 汇总 |
| 排行榜 | `HandleRankingUpdate` / `HandleGetRanking` |
| 全服广播 | `HandleBroadcastRequest` / `HandleGetBroadcast` |
| GM 命令 | `HandleGmCommand` |
| 战斗匹配队列 | `HandleMatchRequest` / `HandleBattleInitRsp`（匹配队列管理 + Battle 实例分配） |
| Battle 结果通知 | `HandleBattleInitRsp`（接收 Battle 初始化响应，回 `SS_MATCH_NOTIFY` 给 Logic） |

#### Leader 选举：固定顺位计算（`instance_id` 最小者）

**Leader 不是"选"出来的，而是"算"出来的。** 所有进程（Global 自身、Logic、Scenes、Gateway）通过 `INode::RouteLookupLeader(server_type)` 从 SHM 路由表读取同类型所有健康实例，取 `instance_id` 最小者为 Leader：

```cpp
// ServiceBase::RouteLookupLeader（src/common/foundation/servicebase.cpp:494）
uint32_t ServiceBase::RouteLookupLeader(uint32_t server_type) const
{
    auto* hdr = route_table_header_;
    if (!hdr)
    {
        const_cast<ServiceBase*>(this)->OpenRouteTableShm();
        hdr = route_table_header_;
        if (!hdr) return 0;
    }

    for (int retry = 0; retry < 3; ++retry)
    {
        uint64_t v1 = hdr->version.load(std::memory_order_acquire);
        if (v1 & 1) continue;               // 奇数：写入中，重试

        uint32_t count = SafeEntryCount(hdr);
        const auto* entries = GetEntriesPtr(hdr);
        // 仅从健康实例中按 instance_id 升序选 Leader（全集群唯一）
        uint32_t const leader_id =
            nimbus::common::router::SelectLeader(entries, count, server_type);

        uint64_t v2 = hdr->version.load(std::memory_order_acquire);
        if (v1 == v2) return leader_id;     // 版本稳定，数据一致
    }
    return 0;
}
```

#### Global 自身 Leader 判断

```cpp
// GlobalService（src/global/globalservice.cpp）
bool GlobalService::IsLeader() const
{
    uint32_t leader_id = RouteLookupLeader(kGlobalServerType);
    return (leader_id == server_id());
}

void GlobalService::UpdateLeaderState()
{
    bool is_leader = IsLeader();
    if (is_leader && !was_leader_) {
        // BECOME LEADER：执行接管逻辑
    } else if (!is_leader && was_leader_) {
        // LOST LEADER：执行退让逻辑
    }
    was_leader_ = is_leader;
}

int GlobalService::OnTick()
{
    UpdateLeaderState();  // 每 tick 检查 Leader 状态
    return 0;
}
```

#### 消息路由

**发送方（Logic/Scenes → Global）**：类型路由解析由 `ServiceBase::ResolveDstByType()` 承担，`FrameworkTransport::SendToType` 调用它得到目标 `server_id`；`GLOBAL` 使用 Leader 顺位，`LOGIC` 使用 uid 分片 owner，其余类型按同 domain_id 健康优先：

```cpp
// src/common/foundation/servicebase.cpp:616 ResolveDstByType
if (server_type == protocol::ServerType::GLOBAL)
{
    dst = RouteLookupLeader(server_type);   // 路由表 Leader 顺位，全集群唯一
    via = "leader";
}
else if (server_type == protocol::ServerType::LOGIC)
{
    const uint32_t shard_index = utils::GetShardIndexFromUid(uid);
    uint32_t owner = RouteLookupOwner(server_type, shard_index);
    // owner 健康则钉 owner；否则同机/跨机健康替补
}
// 其他无状态类型：同 domain_id 健康优先 → 跨 domain_id 健康兜底
```

**接收方（Global Follower 拒绝请求）**：`GlobalHandler::OnBefore` 检查 Leader 状态，非 Leader 回复 `RESULT_NOT_LEADER`：

```cpp
bool GlobalHandler::OnBefore(UserId uid, const ipc::PackagePtr& pkg)
{
    auto* global_service = dynamic_cast<GlobalService*>(&node_);
    if (!global_service->IsLeader())
    {
        ReplyFail(pkg->cmd(), uid, pkg->src(), protocol::RESULT_NOT_LEADER, pkg->request_id());
        return false;  // 阻止业务 handler 执行
    }
    return true;
}
```

#### 故障切换

```
Global-1 (instance_id=0, Leader) 宕机或业务健康恶化
  │
  ├─ health_code 变为 UNHEALTHY，或健康周期写回停止
  ├─ EtcdRegistrar 将新 health_code/health_updated_at_unix_ms 写入 etcd；或 lease 到期条目消失
  ├─ Router EtcdRouteInformer 收到批次（或本地单调时钟过期调度）
  │     └─ 观测时刻不再推进 → RouteReconciler 判 healthy=false
  │     └─ ShmPublisher WriteFull → SHM 更新：Global-1 healthy=0
  │
  ├─ Logic 下次 SendToType(GLOBAL) → RouteLookupLeader
  │     └─ 读 SHM → [Global-1 healthy=0, Global-2 healthy=1]
  │     └─ instance_id 最小 → Global-2 (instance_id=1) 成为新 Leader
  │
  └─ Global-2 自身 OnTick → UpdateLeaderState()
        └─ IsLeader() = true → BECOME LEADER
```

**切换延迟**：健康周期写回停止后，Router 以本地 `steady_clock` 判定 `health_stale_ms`（默认 15s）到期即触发 reconcile；端到端摘流目标为 P99 ≤ 20s（含读侧轮询传播）。Router 重启/接管另有独立 SLO（选主 lease TTL + 检测 + fence/锁等待 + 读侧重 attach + 全量同步 + 健康刷新等待），不承诺「重启无感」。

**切换期请求语义**：Follower 在 `OnBefore` 返回 `RESULT_NOT_LEADER` 时不做任何状态变更。请求方收到该错误后必须重试，重试策略由业务层定义（建议指数退避 + 有限次数，覆盖切换窗口），且必须携带业务幂等键；`AsyncRequestTracked` 的 3s 超时不自动重试。各 domain_id 路由表最终一致，切换窗口内短暂出现多个消费者认知不一致属允许行为，由目标端 `IsLeader()` 二次校验兜底。Global 的状态快照（7.2 `global:state_snapshot:{version}`）用于新 Leader 恢复，不用于请求重放。

#### Global 与 Battle 的职责分工

| 服务 | 职责 | 说明 |
|------|------|------|
| **Global（全局协调）** | 匹配队列、排行榜、全服广播、Battle 实例分配 | 决策"谁和谁打"以及"在哪台 Battle 上打"；Leader-Follower 保证协调层高可用 |
| **Battle（战斗引擎）** | 执行具体战斗逻辑 | BattleInstance + BattleRule + SettleManager + StatsManager |

### 3.10 Payment（支付服务，×2）

Payment 是独立于业务逻辑的支付服务（`PAYMENT = 10`，独立 domain_id=6 容器），以 **Bridge** 桥接模式装配各支付组件：

```text
transport(ServiceBase) → ProviderRegistry → OrderStore/OrderManager → PaymentHandler/PaymentHttpHandler
```

| 维度 | 职责 |
|------|------|
| **OrderManager（订单状态机）** | 核心状态机（CREATED / PENDING / CONFIRMED / DELIVERED / FAILED / REFUNDED 等），管理订单生命周期 |
| **ProviderRegistry（渠道路由）** | 按渠道类型注册并路由到具体 Provider：Google、Paddle、XorPay、Mock |
| **渠道适配** | Google：Play Billing 验签（OAuth 兑换 code→token）+ 权限校验；Paddle：salt + `{{paddle_signature}}` HMAC 验签；XorPay：XorPay 回调校验；Mock：单元测试/联调用，跳过外部依赖 |
| **OrderStore（订单存储）** | `RedisOrderStore`：订单以 hash 存 Redis，支持 `order_prefix + key` 定位；Mock 内存实现 |
| **发货通知** | 校验通过后先生成订单号，再向 Logic 服务发送发货/入账指令（走 LogicHandler 渠道） |
| **HTTP 回调入口** | `PaymentHttpHandler` 接收各渠道异步回调（Google/Paddle/XorPay），校验签名后入库并触发发货 |
| **与 Logic 的交互** | Logic 负责创建订单请求、发货路由（`PaymentProto` 消息 + `route` 字段） |

---

## 4. 通信架构

### 4.1 通信分层

```mermaid
flowchart TD
    A[业务 Service / MessageHandler] --> B[ITransport = FrameworkTransport]
    B --> C{TransportSelector · kAuto}
    C -->|同域 domain_id 相同| D[middleware ShmTransport → svc_server_id]
    C -->|跨域 domain_id 不同| E[SHM 投本机 Router]
    E --> F[Router middleware TcpTransport]
    F --> G[目标 domain_id Router]
    G --> D
    B --> H[BroadcastPublisher → bcast_domain_type]
    H --> I[本 domain_id 内 Pub-Sub 广播]
    B --> J[EtcdRegistrar · 注册/健康]
    J --> K[etcd 实例前缀 + /nimbus/control/]
    K --> M[EtcdRouteInformer → RouteReconciler]
    M --> N[PriorityLeaderLease 选主 → ShmPublisher fence/WriteFull → SHM]
    K -. "Watch 批次" .-> M
```

`ITransport` 是业务与传输实现之间的唯一接口，工厂 `MakeFrameworkTransport()` 是数据面的唯一构造入口。路由表仅用于目标解析、健康过滤与能力协商；`ipc::middleware` 负责本机端点与共享内存样本，etcd 负责服务发现/注册/Lease/健康/Watch/一致性存储，Router 负责选主、健康判定、路由计算与 SHM 写表，职责分离且不进入业务热路径。

### 4.2 通信模式与消息契约

| 模式 | 用途 | 本机承载 | 跨 DomainId 承载 |
|---|---|---|---|
| Push-Pull 单播 | 定向命令、查询、回包 | middleware `Publisher` / `Subscriber`，`svc_<server_id>` SHM ring | SHM 投本机 Router → middleware `TcpTransport` → 目标 Router |
| Pub-Sub 广播 | 可广播事件、状态通知 | `BroadcastPublisher` / `BroadcastSubscriber`，`bcast_<domain_id>_<server_type>` | 不支持；业务按 domain_id 逐目标单播 |
| RPC 请求响应 | 同步语义的异步请求 | `AsyncRequestTracked` + pending map + `request_id` + 超时/取消 | 同域/跨域对业务透明，request_id 在发送端维护 |
| 客户端下行 | 服务端向玩家连接发送 | `ITransport::SendToClient` → `INode::SendToClient` → Gateway ClientAccess/WebSocketAccess | Gateway 外部连接 |

`Send / SendToType / Broadcast / AsyncRequest / AsyncRequestTracked` 构成发送主接口，`OnPackage` 将解码后的包交给业务 Handler，`ReplyToSender / PublishToType / BroadcastType` 为 Sink 便捷方法。`request_id` 由发送端生成（`pid << 32 | counter`）、超时默认 3s；重复回复、已取消请求的迟到回复均直接丢弃，不产生业务副作用。广播不承担唯一目标确认，无订阅者返回成功并丢弃。

**`request_id` 唯一性边界**：`request_id` 由 `pid << 32 | counter` 生成，`counter` 单调递增，回绕或 PID 复用可能复用旧 id。业务不得假设 `request_id` 全局永久唯一；**写操作**必须自带幂等键（如 `order_id` / `battle_id` / `uid+seq`），不能仅依赖 `request_id` 去重。

### 4.3 ipc::middleware 数据面

`ipc::middleware` 是自研 IPC 框架层（`src/thirdparty/ipc/middleware/`），向上提供 `Node / Service / Publisher / Subscriber / BroadcastPublisher / BroadcastSubscriber / Chunk / TransportSelector / IRouteResolver` 等原语，向下复用本库的 `shm/`（共享内存队列与 Pub-Sub）与 `net/`（Boost.Asio TCP）。`FrameworkTransport` 是它在业务侧的适配器，不向 Handler 暴露 middleware 内部类型。

**进程级 `Node`** 持有 `io_context`、可选的 TCP 监听与 `Service` 工厂，并注入 `IRouteResolver` 驱动 `TransportSelector`；其生命周期必须长于其创建的 Service/Publisher/Subscriber。**逻辑端点 `Service`** 持有 `ServiceConfig`，按 `ChannelMode` 创建 Push-Pull 或 Pub-Sub 端点；每个 Service 仅允许一个 Subscriber，可有多个 Publisher（MPSC）。

**SHM 实际机制**：`ShmTransport` 包装 `ShmQueueBase`，底层为 `ShmQueue<SpscDescriptorRing>` / `ShmQueue<MpscDescriptorRing>`。点对点 ring 名 `fw_d<domain_id>_<service>`，pool domain_id `0x80000000 | domain_id`；descriptor（32B）与 payload 分离，payload 池采用 `{4096,512,64}` 三级 slab，并用 generation 字段防 ABA。广播走 `shm::PublishStream`，段名 `d<domain_id>_<service>`，pool domain_id `0x40000000 | ServiceId`。`Chunk` 为共享内存借用句柄，由 RAII 释放；边界转换存在复制，端到端非免复制。

**DomainId 与选路**：`Domain` 是共享内存可见性边界，`IpcBackendConfig::EffectiveDomainId(local_domain_id)` 默认取 `domain`（可用 `NIMBUS_IPC_FRAMEWORK_DOMAIN_ID` 覆盖）。`TransportSelector::kAuto` 规则：未解析到路由时回落本地 SHM（单机闭环）；解析到路由且 `entry.domain_id == local_domain_id || kAnyDomain` 时走本地 SHM；异 DomainId 且有 endpoint 时走 TCP。`FrameworkTransport::DoSend` 以 `cross_domain = (route.domain_id != effective_domain_id_)` 区分：业务进程跨区时把投递目标换为 `RouteLookupLocalRouter()`（仍同域 SHM），Router 侧换为目标 domain_id Router（异域 → TCP）；内层 `Package.dst` 始终保留最终目标。

### 4.4 FrameworkTransport 与 Router 跨域转发

`FrameworkTransport` 承担数据面全部职责：

- **发送**：`Send` / `SendToType` 经 `ResolveDstByType()` 得到目标后调用 `DoSend`；`Broadcast` 编码 `Package` 后走本地 Pub-Sub。
- **请求响应**：`AsyncRequest` 转调 `AsyncRequestTracked`，建立 `Pending` + 3s 超时定时器；`CancelRequest` 摘除 pending、取消定时器并以空回调通知一次；`HandlePackage` 先按 `request_id` 命中 pending，否则经 `OnPackage` 进入业务 Handler。
- **优雅停止**：`QuiesceIngress()` 置 `accepting_=false`、停止两个 Subscriber 并取消全部 pending；`InFlightCount()` 返回在途 Handler 数与 pending 数之和，`ServiceBase::Drain` 以此判断可安全退出。
- **路由刷新**：`RefreshRoutesFromShm()` 每 500ms 比对 SHM 路由表版本，增量刷新 `CMRouteResolverAdapter` 快照；`CanSend()` 校验收发端 `ipc_backend` / `framework_epoch`，未知能力拒绝投递。

Router 与业务进程统一使用 `FrameworkTransport`，额外承担跨 DomainId TCP 转发网关。跨机消息只包含 Protobuf 网络 envelope，不含共享内存地址、句柄或本机 ABI 数据。

**控制面接入**：`EtcdRegistrar` 通过 `EtcdClient` 的 gRPC 直连完成注册、Lease 保活与健康字段刷新；Router 通过 `EtcdRouteInformer` 消费本域实例前缀。拓扑 manifest、candidate 与 leader-claim key 位于 `/nimbus/control/` 前缀，与实例注册前缀隔离。

### 4.5 线程模型与串行执行约束

> **执行约束**：会修改业务状态的回调统一在同一业务事件循环上串行执行；纯解码可在其他线程完成，但不得触碰业务状态。框架 IO 与业务 IO 不共享执行线程。

| 执行器 | 负责 | 禁止 |
|---|---|---|
| 业务 `io_context`（`node_.io_context()`） | `ServiceBase::Run`、`MessageHandler::OnMessage`、`AsyncRequest` 的 timer 与回调 | 不执行 middleware TCP 连接/心跳回调 |
| middleware `Node.io_context`（`io_threads=1`） | `TcpTransport` 的 connect / heartbeat / reconnect | 不执行业务 Handler |
| SHM `Subscriber::Start` 接收线程 | 取 `Chunk`、解码 `PackageHead`、dispatch 到业务 io | 不直接调用业务 Handler |
| 业务 TimerWheel | 业务超时/重试 | 不承载 RPC pending timer，避免双时钟语义 |

Handler 与 RPC pending 回调在同一业务 io 上串行执行，视为互斥执行域；纯解码可重入，但不得触碰 Handler 状态。`FrameworkTransport::io_context()` 始终返回业务 io；框架 io 仅通过 `FrameworkIoContext()` 暴露用于诊断，与业务 io 地址必然不同，且不得用于投递业务 Handler。Router 内的 claim/manifest/candidate Watch 回调、租约状态变化与 SHM 发布门禁在**同一角色状态机中串行化**，避免已处理冲突后仍有排队快照落表。

### 4.6 QoS 与端点兼容契约

> **兼容契约**：`QosConfig` 提供容量、等待策略与载荷上限；这三项声明写入 SHM 段头并在 attach 时逐项比对，链路语义由 adapter 在配置期校验。

`QosConfig` 默认值：`ring_capacity=1024`、`pool_total_bytes=8MB`、三级 slab `{4096,512,64}`、`algorithm=MPSC`、`backpressure=BLOCK`、`wait_policy`、`max_payload_bytes=64KB`。默认值仅适用于小规模单域配置，**生产部署必须按容器预算重算**（见下方算例）。`RingQos{backpressure, max_payload, wait_policy}` 已写入 Mpsc/Spsc/PubSub 三种段头，attach 侧按 version → capacity → layout_hash → backpressure → payload → wait 优先级判定；不兼容时返回 `kQosMismatch`（middleware 侧错误码 18，业务层统一映射为 `TransportError`）。

**生产池预算**：定义"并发档位"为同一 ring 上允许同时在途的 Chunk 数上限，按 1:1 保守等于 `ring_capacity`。server 容器 domain_id=2 的同域 Push-Pull 端点为 Gateway×2 + Logic×2 + Scenes×2 + DBAgent×2 + Router×2 = 10 个 ring。生产配置须收紧 payload 档位与 ring 深度，不得沿用 middleware 默认值：

| 参数 | middleware 默认值 | server 容器（512m） | battle 容器（256m） |
|---|---|---|---|
| `ring_capacity` | 1024 | 256 | 128 |
| `max_payload_bytes` | 64KB | 4KB | 4KB |
| slab 档位 | `{4096,512,64}` | `{4096,512,64}` | `{4096,512,64}` |
| 同域 ring 数 | — | 10 | 6（Router×2 + DBAgent×2 + Battle×2） |
| ring 预算合计 | 640MB | 256 × 4KB × 10 = 10MB | 128 × 4KB × 6 = 3MB |
| slab 冗余系数 | — | 2（descriptor 与 payload 双份） | 2 |
| 含 20% 余量的池上限 | — | 24MB → 取 **32MB** | 7.2MB → 取 **16MB** |

超过 4KB 的载荷不进入同域 ring，改走框架 TCP 通道或业务侧分片；Pub-Sub 广播段按 ServiceId 使用独立池（`0x40000000 | ServiceId`），另行预算，不计入上表。`pool_total_bytes` 是按 domain_id 建的池上限，不是每个 Service 各一份。

**池与 ring 约束**：pool 段按 **domain_id** 共享（`FrameworkDomain(domain_id)`，`fw_d<domain_id>_<service>` 使用同一池），ring 按 service 独立。同 domain_id 内所有进程的 pool 参数必须一致，启动期由 `ProbePool()` 比对，不一致则 FATAL；可独立调整的是每条链路的 `ring_capacity` 与等待策略，不是池容量。收发两端的 `ChannelMode` 必须一致，启动期由 `ProbeChannelMode()` 比对，不匹配即返回 `kQosMismatch` 并 FATAL。

### 4.7 错误、背压与可观测性

middleware `ErrorCode` 不泄漏到业务层，统一映射为 `TransportError`（含 `kRouteNotFound`、`kPayloadTooLarge`、`kQueueFull`、`kPoolExhausted`、`kTimeout`、`kQosMismatch` 等）。每条通道使用有限容量；满载时依背压策略拒绝或阻塞并记录计数，不允许无界内存增长。关键指标按六维标签记录发送/接收数、P50/P95/P99、队列积压、丢弃/拒绝、request timeout、端点重建与样本持有时长，另有 Pub-Sub 专有的 `drop_count` / `overrun` / `reclaim` 与 `fw_io_thread_alive` 独立探活。

### 4.8 广播通道语义与业务兜底

广播为尽力而为、易失，无订阅者返回成功并丢弃、不保留历史、不等待确认：

| 参数 | 取值 | 说明 |
|---|---|---|
| 历史样本 | 不缓存 | 订阅者加入前发送的消息不可获取 |
| 持久性 | 易失 | 订阅者加入前的消息不可获得 |
| 可靠性 | 尽力而为 | 队列满按 `backpressure` 拒绝或阻塞，不做重传 |
| 确认 | 无 | 广播不承担唯一目标确认 |

需要状态型全服通知的业务不得只依赖广播：Global 的全服广播同时写入 Redis `global:state_snapshot:{version}`（7.2），订阅方错过广播后通过快照版本号追赶；新增广播类型必须在业务侧定义类似的持久兜底，否则禁止上线。

## 5. 服务发现与路由表分发

服务发现与路由表分发采用 **etcd + Router 控制面**：所有业务进程只读本域 SHM 路由表，不查 etcd。

| 角色 | 职责 | 关键组件 |
|------|---------|---------|
| **etcd** | 实例注册与 Lease、健康状态、线性一致读写与 Watch 的权威来源；不参与路由选择、不写 SHM | `EtcdClient` / `EtcdRegistrar` / `EtcdRouteInformer` |
| **静态拓扑 + topology manifest** | 本域条目声明与跨域 Router 端点的唯一来源；manifest 绑定候选名单、顺位、SHM namespace 与时序参数，仅管理员可写 | `HostConfigMgr::GetByTypeInDomain` / 管理员发布 |
| **Router（仅 leader）** | 选主、健康判定、路由计算、fencing 与 SHM 写表；自身注册、不写其他实例；standby 不写表、不 ready | `PriorityLeaderLease` / `RouteReconciler` / `ShmPublisher` |
| **业务进程** | 发布自身 ready / deleting / 健康字段；Lease 保活；只读 SHM | `EtcdRegistrar` / `ServiceBase::RouteLookup*` |

`EtcdRegistrar` / `EtcdRouteInformer` / `RouteReconciler` 均位于 `src/common/discovery/`。

### 5.1 总体架构

```text
业务实例（所有进程，含 Router 自身）
  │  EtcdRegistrar：LeaseGrant → 条件化 Put（校验当前 lease 所有者）→ KeepAlive
  │  值变化刷新 health_code；无条件周期写回 health_updated_at_unix_ms
  │  key = /nimbus/discovery/instances/<domain>/<type>/<instance_id>
  ▼
etcd（唯一权威：实例视图 + schema v1 健康/能力字段）
  │  GetPrefix(先取固定读点 R，所有分页指定 revision=R) + Watch(R+1，逐批次回调)
  ▼
Router 候选（每 domain ×2，共享同一具名 SHM 段）
  ├─ PriorityLeaderLease：静态顺位 + election lease + candidate/claim key
  │    三路 Watch：claim 前缀 / 精确 manifest key / 自有 candidate key
  ├─ 唯一 claim 持有者先 FenceGeneration(create_revision)，snapshot_valid=0
  ├─ EtcdRouteInformer：本域实例视图 + 单调观测时刻 + source revision
  ├─ RouteReconciler：本域静态拓扑 ∩ 在线实例 → healthy 布尔 → 条目快照
  └─ ShmPublisher：generation 闸 + revision 闸 → WriteFull → 本域 SHM
        │
        ▼
业务进程（同容器）：乐观锁读 SHM；snapshot_valid=0 时 fail-closed；
                   按名称重开段比对 segment_instance_id
```

**核心不变量**：① 任一时刻至多一个有效 leader-claim；② 只有 claim 持有者能写 SHM；③ fence commit 是 generation 生效点，旧代次写入一律拒绝；④ 业务进程的热路径不访问 etcd；⑤ 事实来源单一：健康由实例自报，判定由 Router 本地单调时钟完成，不存在第二个决策 key。

### 5.2 实例注册与健康 schema

注册 value 采用 schema v1 字段（`InstanceInfo` 位于 `src/common/discovery/instanceinfo.h`）：

| 字段 | 类型 | 含义 | 生产者 |
|---|---|---|---|
| `name` / `ip` / `domain` / `server_type` / `instance_id` / `ready` / `deleting` / `version` | 既有 | 身份、地址（`ip` 为 JSON 键名）、部署域、生命周期 | 实例 |
| `health_schema_version` | uint32 | 健康字段语义版本 | 实例 |
| `health_code` | uint32 | `0=OK`、`1=DEGRADED`、`2=UNHEALTHY` | 实例 |
| `health_updated_at_unix_ms` | uint64 | 最近一次健康刷新时刻（UTC 毫秒），仅作变化标识 | 实例 |
| `ipc_backend` | string | 本机 IPC 后端标识（`legacy` / `framework`） | 实例 |
| `framework_epoch` | uint32 | 链路能力代次 | 实例 |

**注册所有权**：创建时以 `version(key)==0` 比较后 Put 并绑定本进程 lease；刷新时同时比较 `LEASE(key)==owned_lease_id` 与观测到的 `mod_revision`。lease 不匹配或 key 不存在即视为 ownership loss，不得覆盖重试；仅 mod revision 竞争可在确认 lease 仍归属本进程后有限重试。同身份双进程不得互相覆盖。

**优雅退出**：先置 `deleting=true` 并写回 etcd → 若为 leader 则删除自有 claim → revoke 自身 election lease 与注册 lease。写入失败时由 lease 到期自动摘流（容忍 ≤ TTL，默认 10s）。

### 5.3 健康刷新与新鲜度判定

两条刷新路径职责独立，不得混用：

| 路径 | 触发 | 写入 | 失败语义 |
|---|---|---|---|
| 值变化刷新（脏标记） | `health_code` **变化** | 新 `health_code` + 新 `health_updated_at_unix_ms` | 保留脏标记待重试；不产生新观测 |
| 无条件周期写回（定时器） | 固定周期到（与 `health_code` 是否变化无关） | **仅更新** `health_updated_at_unix_ms` | 保留上次时间戳，不得写 0；Router 侧自然过期摘流 |

`health_refresh_interval_ms=5000`、`health_stale_ms=15000`。周期写回与脏标记刷新相互独立，值变化不改变周期写回节拍。

**新鲜度基准**是 Router 本地 `steady_clock`，不依赖实例自报的墙上时钟：

```text
fresh   = 存在 observed_at_mono && (now_mono - observed_at_mono) <= health_stale_ms
healthy = ready && !deleting && !pod_ip.empty()
       && health_code == 0 && fresh
```

- 只有 Watch PUT 中 `health_updated_at_unix_ms` 的**值发生变化**才重置 `observed_at_mono`；单次伪造未来时间戳不能延长存活。
- 全量 `GetPrefix` 不产生新的观测时刻：已有实例保留本地 `observed_at_mono`，新实例标为未观测并等待下一次健康刷新，按 fail-closed 处理。
- Informer 独立按 `observed_at_mono + health_stale_ms` 计算到期点并主动 reconcile，不依赖 Watch 事件，也不依赖 `relist_interval_ms`（后者须定时器化作为兜底）。
- `DEGRADED` 与 `UNHEALTHY` 均映射为 `healthy=false`；SHM 不设权重字段。


### 5.4 Router 选主与运行期监控

**静态顺位与不抢占**：候选顺序来自全局静态拓扑中的稳定配置身份（`instance_id` 0 优先于 1）。每个 Router 仅持有自有 candidate key 与 leader-claim key，均绑定独立 election lease：

- 无有效 claim，且自有 candidate lease 归属本进程、所有已配置 claim key 均不存在、所有更高顺位 candidate key 均不存在时，才可用单个 compare-and-put Txn 创建**自己的** claim。
- claim 一经创建不得被其他候选替换或删除；高顺位 Router 恢复不抢占现存 leader。claim `create_revision` 即 `publisher_generation`。
- 多个 claim 同时存在时所有 Router 执行**发布侧 fail-closed**（停止新 SHM 写入），但已有有效快照可继续被读，直到新 fence 将其置 invalid。

**topology manifest**：管理员发布 `/nimbus/control/topology/<domain>`，字段含 `schema_version, topology_epoch, domain, shm_namespace, election_policy_version, lease_ttl_ms, keepalive_interval_ms, rpc_deadline_ms, candidates[(priority, instance_id)]`，以固定顺序规范化编码后取 SHA-256 摘要；`topology_epoch` 来自 etcd 外部权威源，单调递增且不得复用。Router 在发布 candidate 前须线性一致读取并校验本地摘要完全匹配；manifest 缺失/损坏/摘要不符时不得竞选。拓扑变更须停全部同域 Router 后整体切换，禁止滚动修改。

**状态机**：`INELIGIBLE → CANDIDATE → CLAIMING → FENCING → SYNCING → LEADER`，任一状态可转入 `SUSPENDED`。claim 创建成功后须：以单个线性一致读取得共同读点 R → 分别从 R+1 启动 claim 前缀、精确 manifest key、自有 candidate key 三路 Watch 并等待 created 确认 → 线性一致复查 manifest、candidate、claim 唯一性与 lease 归属 → 确认无误后才提交 SHM fence。Txn 返回超时/断连视为**结果未知**，保持 `SUSPENDED`，线性一致复核后方可恢复，绝不假设已提交。

**运行期监控**：关键 Watch 断流、compaction、无法从上次 revision 连续恢复、manifest/candidate 变化或出现冲突时，立即关闭 SHM 写门禁并转入 `SUSPENDED`；从共同读点 R+1 重建三路 Watch 并复核完成后才可恢复发布。默认 TTL 10s、KeepAlive 2s、RPC deadline 1s，连续 4s 未获成功续租确认即停止发布。claim 与 manifest Watch 回调、租约状态变化与 SHM 写入在同一角色状态机中串行化。

**两种 fail-closed 的区别**：*发布侧 fail-closed* 指关闭 SHM 写门禁；*读侧 fail-closed* 指 `snapshot_valid=0` 或段无效时拒绝读取并清除缓存。claim 冲突时要求前者，不自动触发后者。

### 5.5 Reconcile 与 SHM 写入门禁

**批次边界**：一个 etcd Watch 响应中的事件先完整应用到本地视图，再作为一致视图 reconcile 一次；合并窗口（建议 50~100ms）内可合并更多批次，只做一次 reconcile 与一次全表写。禁止把同一 revision 的部分事件当作完整快照发布。

**source revision**：全量快照先单独取读点 R，所有分页统一指定 `revision=R`，避免跨页撕裂；Watch 起点为 `snapshot_revision + 1`。事件 `mod_revision` 仅作诊断，不作为栅栏依据。compacted 时放弃本次快照并重新取读点。

**两道闸门**（在持有跨进程写锁的同一临界区内判定与提交）：

| 闸门 | 判定 | 处理 |
|---|---|---|
| generation fencing | `incoming_generation == 0` | 拒绝并告警（0 保留为未初始化） |
| | `< 表头 publisher_generation` | 拒绝（旧代次写者回写） |
| | `> 表头 publisher_generation` | 普通 `WriteFull` 拒绝；只有 `FenceGeneration` 可推进，且必须同时置 `snapshot_valid=0` |
| | 相等 | 进入 revision 闸 |
| source revision | `> last_source_revision` | 接受，条目与 revision 同一临界区提交；首次完整快照同时置 `snapshot_valid=1` |
| | 相等且内容相同 | 幂等跳过 |
| | 相等但内容变化 | 允许**当前持 token 的写者**串行提交（如本地单调时钟导致实例过期），revision 不变 |
| | `< last_source_revision` | 丢弃并告警（旧视图不得覆盖新视图） |

**写前容量校验**：`WriteFull` 须先校验条目数（单域上限 256），超限整体拒绝且不破坏原表；不得采用「先清空全表再逐条写」导致截断。`writer_pid` CAS 与奇偶 version 只保证互斥与读一致性，**不参与新旧仲裁**。

**fence commit**：lease 到期与 SHM 写入不可原子提交。新 leader 必须先提升 `publisher_generation`、清 `snapshot_valid`、清空有效 `entry_count` 并重置 source revision，再启动 informer/全量同步；fence commit 前旧 writer 仍可能完成写入，构成切换窗口。段重建时 token 不从表头重新分配，仍须由当前 claim 持有者经 `FenceGeneration` 提交。

### 5.6 消费者读取与段替换感知

- 每次取得一致快照时必须在同一 seqlock 校验内检查 `snapshot_valid==1`；为 0 或版本读取不稳定时清除缓存并 fail-closed，不得继续用旧本地缓存。
- 读偶数版本、奇数重试；`load(acquire) × 2 + compare` 保证读到稳定版本。
- **按名称重开段**：只检查旧映射无法发现 unlink/recreate（旧进程仍读原 inode）。读侧须按轮询周期重新按具名对象打开，比较 `segment_instance_id` 与 `layout_version`；ID 变化时切换映射、丢弃旧快照，新表通过完整性检查前 fail-closed。
- 布局版本升级约束：先停旧业务进程与两台旧 Router → 升 Router 并由唯一 leader 创建/重建 SHM → 再启动新业务进程。
- 旧 SHM 写锁 owner 身份用 PID + Linux boot ID + starttime 三者联合判断；身份缺失或不可验证时 fail-closed、告警，不得仅凭 `kill(pid,0)` 清锁。

### 5.7 权限、审计与故障降级

| 角色 | 权限 |
|---|---|
| `nimbus-instance-<domain>-<type>-<id>` | 只读写**自身**实例 key，不得读写其他实例 key |
| `nimbus-router-<domain>-<id>` | 实例前缀只读，但可读写自身 Router 注册 key（绑定自身注册 lease）；仅可写自身 candidate/claim key；可读本域全部 candidate/claim key 与 manifest；不得写 manifest 或其他实例 key |
| `nimbus-admin` | 运维专用，不随业务进程分发；唯一可写 manifest |

传输强制 TLS（建议 mTLS），明文仅允许开发环境显式开启；token 过期须可重新认证。审计覆盖实例注册写入、candidate/claim 创建/删除/lease 变更及 generation 递增；多 claim、越权写入或 digest 不符计入 `leader_election_violation_total` 并执行发布侧 fail-closed。RBAC 限定可写路径；claim 唯一性由 Txn 比较条件与多 claim 冲突检测保障，发现冲突即执行发布侧 fail-closed。

**故障降级要点**：健康观测超时写 `healthy=false` 并摘流；etcd 断连保留最后有效 SHM 表并告警，重连后全量 relist 且不虚增健康新鲜度；SHM 写失败保留上次成功快照；claim/manifest/candidate 状态不确定或多 claim 时停止发布；Router 冷启动须等待首次健康刷新，期间本域 v1 实例按不新鲜处理；全部 claim 失效时告警 `router_all_down`，无自动恢复上界；etcd 快照恢复/集群替换须隔离旧进程、清理 key/lease、发布新 epoch 并重建 SHM incarnation，防止 generation 回退。

## 6. 核心流程

### 6.1 登录流程

```mermaid
sequenceDiagram
    participant Client
    participant HAProxy
    participant Login
    participant DBAgent
    participant Redis
    participant MySQL

    Client->>Login: HTTP /login (user/password or OAuth code)
    Login->>DBAgent: FrameworkTransport SHM → RPC 查询账号
    DBAgent->>MySQL: SELECT user_accounts
    MySQL-->>DBAgent: account row
    alt 账号存在 + 密码匹配
        DBAgent-->>Login: account info
        Login->>Redis: SET session:{token} → {uid, expire}
        Login-->>Client: HTTP 200 + {token, uid}
    else OAuth provider (Google/Facebook/Apple)
        Client->>Login: OAuth code
        Login->>Login: 验证 id_token(JWT+JWKS)
        Login->>DBAgent: 查询账号（通过 provider + provider_user_id）
        DBAgent->>MySQL: SELECT user_accounts（动态建表）
        MySQL-->>DBAgent: account row
        alt 已关联
            Login->>Redis: SET session:{token}
            Login-->>Client: HTTP 200 + {token, uid}
        else 首次授权
            Login->>DBAgent: INSERT user_accounts
            DBAgent->>MySQL: INSERT
            Login->>Redis: SET session:{token}
            Login-->>Client: HTTP 200 + {token, uid}
        end
    else 认证失败
        Login-->>Client: HTTP 401
    end
```

### 6.2 游戏消息流程

```mermaid
sequenceDiagram
    participant Client
    participant Gateway
    participant FT as FrameworkTransport
    participant Logic
    participant Redis
    participant MySQL

    Client->>Gateway: TCP/WebSocket + cmd=XXXXX + body
    Gateway->>Gateway: ClientAccess 收包，校验 session token
    Gateway->>FT: OnPackage → node_.GetHandler().OnMessage()
    FT->>Logic: 分发到 cmd=XXXXX callback
    Logic->>Redis: GET/SET 玩家热数据
    alt 需要持久化
        Logic->>FT: SendToType(kServerTypeDBAgent, ...)
        FT->>FT: ResolveDstByType → TransportSelector 同域 → ShmTransport
        FT->>DBAgent: SHM 直投 svc_dbagent
        DBAgent->>MySQL: UPDATE/INSERT
    end
    Logic->>FT: Send → 同域 SHM 回投 Gateway
    FT->>Gateway: SHM 直投 svc_gateway
    Gateway->>Gateway: GatewayHandler 下行处理 → SendToClient
    Gateway->>Client: TCP/WebSocket 下发
```

### 6.3 跨 DomainId 通信流程

```mermaid
sequenceDiagram
    participant SvcA as Gateway (DomainId A)
    participant FTA as FrameworkTransport(A)
    participant RouterA as Router-A
    participant RouterB as Router-B
    participant FTB as FrameworkTransport(B)
    participant SvcB as Logic (DomainId B)

    SvcA->>FTA: Send(cmd, uid, dst_server_id_B, body)
    FTA->>FTA: TransportSelector kAuto: route.domain_id != effective_domain_id_
    FTA->>FTA: DoSend 投递目标换为 RouteLookupLocalRouter()
    FTA->>RouterA: 本地 SHM 投递（内层 dst 保留 server_id_B）
    RouterA->>RouterA: 解析 dst → LookupRouterByDomain(B)
    RouterA->>RouterB: middleware TcpTransport 转发
    RouterB->>FTB: 解析内层 dst → 同域 SHM
    FTB->>SvcB: SHM 直投 svc_logic_B
    SvcB->>SvcB: OnPackage → Handler.OnMessage → cmd callback
```

### 6.4 服务发现与路由表分发流程（etcd + Router）

```mermaid
sequenceDiagram
    participant Svc as 业务服务(含 Router 自身)
    participant ETCD as etcd
    participant MAN as topology manifest(管理员)
    participant Lead as Router leader
    participant Sb as Router standby
    participant Consumer as 消费者(Logic/Scenes等)

    Svc->>ETCD: EtcdRegistrar 条件化 Put(lease) + schema v1 健康/能力字段
    Svc->>Svc: KeepAlive + 值变化刷新 + 无条件周期写回 health_updated_at_unix_ms
    MAN->>ETCD: 发布 topology_epoch/候选顺位/digest
    Lead->>ETCD: 线性一致校验 manifest → 发布 candidate
    Lead->>ETCD: 无有效 claim 且高顺位 candidate 缺失 → Txn 创建自有 claim
    Lead->>Lead: 三路 Watch(claim/manifest/own candidate) R+1 + 唯一性复核
    Lead->>Lead: FenceGeneration(claim.create_revision)，snapshot_valid=0
    Sb->>Sb: 保持候选，不启动 informer、不写表、不 ready
    Lead->>ETCD: GetPrefix(固定读点 R) + Watch(R+1，逐批次)
    Lead->>Lead: RouteReconciler(本域拓扑 ∩ 在线实例 × 单调健康)
    Lead->>Lead: ShmPublisher 双闸 → WriteFull → snapshot_valid=1
    Note over Consumer,Lead: fence 后读者 fail-closed 至首次有效快照
    Consumer->>Consumer: RouteLookupByType(server_type)
    Consumer->>Consumer: 乐观锁读 SHM (v1==v2, 偶数, snapshot_valid=1)
    Consumer-->>Consumer: 返回本域健康实例列表
```

### 6.5 Battle 战斗流程

```mermaid
sequenceDiagram
    participant Client
    participant Gateway
    participant Logic
    participant Global
    participant Battle
    participant BattleEngine

    Client->>Gateway: CS_StartBattle
    Gateway->>Logic: FrameworkTransport SHM
    Logic->>Global: SendToType(GLOBAL, SS_MATCH_REQUEST)
    Note over Global: RouteLookupLeader 选 Global Leader
    Global->>Global: HandleMatchRequestImpl<br/>查询 battle_server_id<br/>记录 pending_matches_[uid]
    Global->>Battle: Send(SS_BATTLE_INIT, battle_req)
    Battle->>BattleEngine: CreateBattle(req)<br/>next_battle_id_++ 生成真实 battle_id
    BattleEngine-->>Battle: battle_id
    Battle->>Global: Reply(SS_BATTLE_INIT_RSP, battle_id)
    Global->>Global: HandleBattleInitRsp<br/>从 pending_matches_ 取回上下文<br/>用真实 battle_id 构造 SSMatchNotify
    Global->>Logic: Send(SS_MATCH_NOTIFY, {battle_id, battle_server_id})
    Logic->>Gateway: 转发 CS_BATTLE_INIT_RSP{battle_id}
    Gateway->>Client: 下发 battle_id

    loop 玩家持续操作
        Client->>Gateway: CS_BATTLE_ACTION
        Gateway->>Logic: SHM
        Logic->>Battle: SendToType(BATTLE, SS_BATTLE_ACTION_REQ)
        Battle->>BattleEngine: HandleAction(req)
        BattleEngine->>BattleEngine: 执行 action / 胜负判定
    end

    BattleEngine->>Battle: 胜负已分 → SettleManager
    Battle->>Global: Send(SS_BATTLE_SETTLE)
    Global->>Logic: 通知结算结果
    Logic->>Logic: 更新玩家数据 / 积分
    Logic->>DBAgent: 持久化
```

**Battle 分配关键约束**：
- Global 必须等待 `SS_BATTLE_INIT_RSP` 返回真实 `battle_id` 后，才发送 `SS_MATCH_NOTIFY` 给 Logic
- `SS_MATCH_NOTIFY` 使用 Battle 返回的真实 `battle_id`，而非 uid
- `gateway_id` 必须设置为玩家实际所在 Gateway 的 server_id（从 UserInfo SHM 获取），确保客户端能收到战斗推送

---

## 7. 数据存储设计

### 7.1 MySQL（8.0）

| 表 | 说明 |
|----|------|
| `user_accounts` | 主账号：user_id, username/email, password_hash, salt, created_at |
| `user_profiles` | 玩家资料：user_id → 昵称、头像、创建时间 |
| `user_heroes` | 玩家已拥有英雄列表 |
| `user_items` | 玩家背包/道具 |
| `battle_history` | 战报记录：battle_id, player_ids, winner, scores, duration |
| `global_state` | **Global 主从兜底 checkpoint**：Leader 周期性持久化 match_queue / match_state；Follower 恢复的最后兜底 |

动态建表机制：DBAgent 启动时扫描 protobuf Descriptor，从 `GenerateCreateTableSQL` 自动生成 DDL，若 MySQL 中不存在则自动 `CREATE TABLE IF NOT EXISTS`（`CreateTable` 方法）。表名由 protobuf message 名决定。

### 7.2 Redis

| Key 模式 | 用途 |
|----------|------|
| `session:{token}` | Login 写入，Logic 验证，TTL 默认 24h |
| `player:{uid}` | 玩家热数据（JSON），Logic 读写 |
| `leaderboard:{game_mode}` | `ZSET`，Global/Battle 更新，排行榜查询 |
| `payment:order:{order_id}` | **Payment 订单**（Hash，`RedisOrderStore` 写入）：渠道、金额、状态（订单状态机）、回调数据；支持 `order_prefix + key` 定位 |
| `global:state_snapshot:{version}` | **Global 状态周期快照**（Hash，带递增 version 字段用于乐观锁校验）；新 Leader 接管时取最高版本快照 |

### 7.2b 服务发现存储（etcd + Router）

etcd 中使用三类前缀，彼此隔离：

| 前缀 | 内容 | 写入者 | 读取者 |
|---|---|---|---|
| `/nimbus/discovery/instances/<domain>/<type>/<id>` | schema v1 InstanceInfo（身份、ready/deleting、健康、能力字段） | 各实例自身（绑定自身注册 lease） | 本域 Router（只读其他实例）、运维 |
| `/nimbus/control/candidates/<domain>/<id>` | Router 候选存活 key（manifest epoch/digest） | 对应 Router 自身（绑定 election lease） | 同域 Router |
| `/nimbus/control/leader-claims/<domain>/<id>` | leader-claim key，其 `create_revision` 为 `publisher_generation` | 对应 Router 自身（Txn 条件化创建，不得覆写） | 同域 Router |
| `/nimbus/control/topology/<domain>` | topology manifest（候选顺位、SHM namespace、时序参数、SHA-256 摘要） | 仅管理员 | 所有 Router（只读并校验） |

Router `EtcdRouteInformer` 以固定读点分页 + Watch 批次消费实例前缀，source revision 取响应 `header().revision()`；认证通过 `discovery_cfg.user/password`，TLS 通过 `ca_file/cert_file/key_file` 强制启用。数据面不查 etcd，控制面不可用时沿用最后有效 SHM 表。

### 7.3 共享内存与路由表

- 同机业务消息由 `ipc::middleware` 的 `ShmTransport` → `ShmQueueBase` → `ShmQueue<DescriptorRing>` 承载；Push-Pull 端点 `svc_<server_id>`（段名 `fw_d<domain_id>_<service>`），Pub-Sub 端点 `bcast_<domain_id>_<server_type>`（段名 `d<domain_id>_<service>`）；ring 容量与 payload 上限由 `QosConfig` 定义
- 路由表 SHM：`nimbus_route_table_d<domain_id>`（`src/common/cache/routetable.h` 的 `RouteTableShmName(domain_id)`；256 条上限；由本域唯一有效 leader 创建/重建，同容器业务进程只读；表头 layout 2 含 `last_source_revision / publisher_generation / segment_instance_id / snapshot_valid / writer_boot_id / writer_start_ticks`。standby 不得销毁或初始化共享段；段重建须先 fence，读侧按名称重开段比对 `segment_instance_id`）
- 共享内存池按用途隔离：Push-Pull 池 domain_id `0x80000000 | domain_id`（同域所有 Service 共用一个池），Pub-Sub 池 domain_id `0x40000000 | ServiceId`（段名 `d<domain_id>_<service>`）；同池内容量参数必须一致
- 生产 Docker Compose 设置 `shm_size: 512m`，Battle 容器 `shm_size: 256m`；具体 `ring_capacity` / `max_payload_bytes` / `pool_total_bytes` 取值按 4.6 的池预算算例配置，不得沿用 middleware 默认值。
- **一个容器 = 一台主机**：同机通信节点共享受限 IPC namespace 与相同的 domain_id 配置；跨机不共享 SHM，一律经 Router/TCP

---

## 8. 关键设计模式

### 8.1 INode 中介者模式（核心抽象）

所有业务 Service 继承 `ServiceBase`（继承 `INode`），提供统一访问点：

```cpp
class INode
{
public:
    virtual ~INode() = default;
    virtual bool Init(const protoconf::ServerItem& cfg) = 0;
    virtual int  OnTick() { return 0; }
    virtual ITransport&      GetTransport() const = 0;
    virtual IMessageHandler& GetHandler()   const = 0;
    constexpr uint32_t server_id() const { return server_id_; }
    boost::asio::io_context& io_context() { return io_context_; }

    // SHM 路由表查询（不可用时返回 0，无静态配置兜底）
    virtual uint32_t RouteLookupByType(uint32_t server_type) const { return 0; }
    virtual uint32_t RouteLookupLocalRouter() const { return 0; }
    virtual uint32_t RouteLookupLeader(uint32_t server_type) const { return 0; }
    virtual uint32_t RouteLookupPreferred(uint32_t server_type, uint64_t uid) const { return 0; }
    virtual bool RouteIsHealthy(uint32_t server_id) const { return false; }
    virtual uint32_t RouteLookupOwner(uint32_t server_type, uint32_t shard_index) const { return 0; }
};
```

好处：
- `FrameworkTransport` / `MessageHandler` 全部通过 `node_` 拿到 server_id、io_context、handler 与路由查询，**消除所有重复状态**
- 业务 Service（GatewayService / BattleService / LoginService ...）只需在 `Init()` 中通过 `MakeFrameworkTransport` 创建 transport_ + handler_ 并双向注入
- Router 作为集群转发面，同样纳入 ServiceBase 体系

### 8.2 ITransport —— Facade + Strategy + Adapter

| 模式 | 体现代码 |
|------|---------|
| Facade | `ITransport` 提供 `Send / SendToType / Broadcast / AsyncRequest / AsyncRequestTracked / OnPackage / SendToClient / QuiesceIngress` 统一接口；Sink 便捷方法提供默认实现 |
| Strategy | `TransportSelector` 依 `RouteEntry.domain_id` 与 `effective_domain_id_` 在 `kLocalShm` / `kNetwork` 间决策，对业务透明 |
| Adapter | `FrameworkTransport` 把 middleware 的 `Node / Service / Chunk / ErrorCode` 适配为业务侧 Protobuf 包与 `TransportError` |
| Factory | `MakeFrameworkTransport` 是数据面唯一构造入口 |

选路决策下移到 `FrameworkTransport::DoSend()`：业务进程跨域时投本机 Router，Router 侧按目标 domain_id 走 TCP；`ServiceBase::ResolveDstByType()` 负责 GLOBAL Leader、LOGIC owner 等类型级目标解析。

### 8.3 IMessageHandler —— 6 步流水线 + 注册表

```cpp
class IMessageHandler
{
public:
    virtual int OnMessage(const PackagePtr& pkg) = 0;
    virtual void RegisterHandler(uint16_t cmd, CmdCallback cb) = 0;
    virtual bool OnBefore(UserId uid, const PackagePtr& pkg) { return true; }
    virtual void OnAfter(int ret, const PackagePtr& pkg) {}
};
```

MessageHandler::OnMessage 内部 6 步流水线：

1. **pkg 空检查**
2. **request_id 匹配**：若 `pkg->request_id() != 0`，由 `ITransport` pending map 完成请求回调并返回（回包不进入业务 cmd handler）
3. **cmd 查表**：`handlers_.find(cmd)`
4. **ParseFromArray**：反序列化 Payload
5. **OnBefore()** → 虚钩子（LogicHandler 打开玩家 SHM；GlobalHandler 检查 Leader）
6. **业务 handler** → 调用 callback → **OnAfter()** → 虚钩子

### 8.4 Singleton 体系

框架中大量使用 Singleton，这些是**进程级**单例，在 `Init()` 阶段创建，生命周期覆盖整个进程：

| 单例 | 职责 |
|------|------|
| `ApplicationSingle` | 主事件循环管理，Run() 阻塞 |
| `ConfigManageSingle` | 本地 + 远程配置加载 |
| `RedisWrapSingle` | Redis 连接池（redis-plus-plus） |
| `LogManageSingle` | glog 初始化 |

### 8.5 Adapter —— FrameworkTransport 封装 ipc::middleware

`FrameworkTransport` 是 middleware 与 `ITransport` 之间的 Adapter：持有进程级 `fw::Node`，按 `svc_<server_id>` / `bcast_<domain_id>_<type>` 创建 `Service` 与端点，把 middleware 的 `Chunk`、`FrameHeader`、`ErrorCode` 转换为业务侧 Protobuf 包与 `TransportError`。控制面不经由 `ITransport` 适配：`EtcdRegistrar` 通过 `EtcdClient`（gRPC 直连 etcd v3）注册保活，`EtcdRouteInformer` 消费实例视图。

RPC 状态机由 adapter 维护：`Sending → Waiting → {Delivered, Failed, Timeout, Canceled}`；`request_id` 进程内单调递增并混入 pid，超时默认 3s，取消与超时均以空回调通知一次，迟到回复直接丢弃。adapter 不向 Handler 暴露任何 middleware 类型。

### 8.6 Bridge —— Service（GatewayService / BattleService / LoginService / PaymentService）

`ServiceBase` 作为所有业务 Service 的基类，提供通用基础设施：

- **服务发现注册**（`etcd_registrar_`）：`EtcdRegistrar` 统一 lease 自注册（注册所有权须比较当前 lease），刷新 `ready` / `deleting` / schema v1 健康与能力字段；`health_code` 变化走脏标记刷新，并独立定时无条件写回 `health_updated_at_unix_ms`。业务进程只读本域 SHM 路由表，不查 etcd。
- **SHM 路由表查询**：`RouteLookupByType()` / `RouteLookupLeader()` / `RouteLookupOwner()` 等，只读访问同容器 Router 维护的共享内存路由表；
- **生命周期**：持有 `NodeLifecycle`，注册 Configure / Activate / Quiesce / Drain / Cleanup 钩子，ready 与健康变化由 `EtcdRegistrar::SetReady` / `SetHealth` 外发，Router 依据健康字段更新 SHM 路由表；`Drain` 以 `InFlightCount()` 判断在途归零。

各业务 Service 继承 `ServiceBase` 后，在自身 `Init()` 中通过 `MakeFrameworkTransport(*this)` 创建数据面 transport 并装配 `IMessageHandler`。Service 层作为 **Bridge**：连接业务层与通信基础设施层。

---

## 9. 部署架构

### 9.1 容器化部署结构

| 文件 | 用途 |
|------|------|
| `docker/container/db/redis/docker-compose.yml` | 独立 Redis（3 节点：1 master + 2 slave，生产） |
| `docker/container/db/mysql/docker-compose.yml` | 独立 MySQL（生产） |
| `docker/container/etcd/docker-compose.yml` | **etcd ×3**（唯一服务发现/注册/Lease 心跳/Watch/一致性存储源） |
| `docker/global/docker-compose.yml` | **Global ×2 + Router ×2**（domain_id 3，匹配、队列、协调） |
| `docker/login/docker-compose.yml` | **Login ×2 + Router ×2 + DBAgent ×2**（domain_id 1） |
| `docker/server/docker-compose.yml` | **DBAgent×2 + Gateway×2 + Scenes×2 + Logic×2 + Router ×2**（domain_id 2） |
| `docker/battle/docker-compose.yml` | **DBAgent×2 + Battle×2 + Router ×2**（domain_id 4） |
| `docker/payment/docker-compose.yml` | **Payment ×2 + Router ×2 + DBAgent**（domain_id 6，宿主映射 `30061:16001` 作为公网回调入口） |
| `docker/container/haproxy/docker-compose.yml` | HAProxy 前置 |

> 部署模型为「一个容器 = 一台主机（一个 domain_id）」，业务容器各自带 Router、独立 IPC namespace；`NEVER use ipc: host`。生产 binary 由 `docker/builder/` 构建镜像（`NIMBUS_IMAGE`）发布到 GHCR，业务容器以 `command: start_<svc>.sh` 拉起。

### 9.2 启动顺序（生产）

严格按以下顺序启动（`docker/docker-compose-up.sh`）：

1. **Redis → MySQL → etcd**（基础依赖，各自依赖 `healthy` check；etcd 开启 auth/TLS 并建立三类最小权限角色）
2. **topology manifest 发布**（管理员写入候选顺位、SHM namespace、时序参数与 SHA-256 摘要；`topology_epoch` 单调递增）
3. **Global**（domain_id 3；Router 候选先启动，leader 完成 fence/全量同步后才置 ready，业务进程随后启动）
4. **Login**（domain_id 1）
5. **Server**（domain_id 2，DBAgent 必须先于 Gateway/Scenes/Logic 启动，避免 SHM Pool 竞争）
6. **Battle**（domain_id 4，DBAgent 同样先启动）
7. **Payment**（domain_id 6，订单/回调）
8. **HAProxy**（最后，前置负载均衡）

> domain_id=0 不部署节点；`CLUSTER_MANAGER=9` wire number 保留、禁止复用。dbagent 须先于同 domain_id 业务启动，避免 SHM Pool 竞争。**顺序升级约束**：布局版本升级时先停旧业务进程与两台旧 Router → 升 Router 并由唯一 leader 创建/重建 SHM → 再启动新业务进程。

### 9.3 开发 vs 生产

| 维度 | 开发 | 生产 |
|------|------|------|
| 命令 | `bash docker-compose-up.sh` / `docker-compose-down.sh` | `NIMBUS_IMAGE=... sh docker-compose-prod-up.sh` / `sh docker-compose-prod-down.sh` |
| 镜像 | 本地 `build/` 编译 + volume mount 进容器 | `docker pull` GHCR 镜像 |
| 数据库 | server compose 内嵌 Redis + MySQL 容器 | container/db 独立 Redis + MySQL |
| 服务发现 | etcd 单节点/小集群 + Router 选主（按环境规模配置） | etcd 集群 + TLS/RBAC + topology manifest + Router 选主/fencing |
| HAProxy | ❌ 未启用 | ✅ 启用 |
| shm_size | 512m（server）/ 256m（battle） | 同开发 |

### 9.4 关键部署约束

- 每个 DomainId 对应一个主机部署故障域；同机通信节点共享受限的 IPC namespace，且 `EffectiveDomain` 必须与 domain_id 一致（默认取 domain_id，仅 `NIMBUS_IPC_FRAMEWORK_DOMAIN_ID` 可显式覆盖；跨容器部署必须显式配置唯一 domain_id）。
- `ipc::middleware` 的 SHM 仅用于同域进程通信；跨 DomainId 一律经 Router/TCP，不共享 SHM 地址或句柄。
- `/dev/shm` 容量覆盖同 domain_id 共享池预算，并预留 20% 余量；容器和 Pod 的 shm 配置不得低于该值。
- 配置 startup、readiness、liveness 探针；readiness 仅在节点 Active、Service/端点就绪且依赖满足后成功。
- 优雅终止先撤销 ready 并停止接收新请求，再在 deadline 内 drain（`QuiesceIngress` + `InFlightCount`）、关闭 middleware Service/端点并撤销服务发现注册。
- `domain_id` 字段标识部署故障域：domain_id=0 不部署节点；domain_id=1 为 login；domain_id=2 为 server；domain_id=3 为 global；domain_id=4 为 battle；domain_id=6 为 payment；domain_id=5、7 等用于扩展部署。
- Server ID 编码：`(domain_id << 16) | (type << 8) | instance_id`，不同 DomainId 的实例标识互不冲突。

---

## 10. 节点运行模型与通信契约

NimbusCluster 以节点自治、显式通信契约、发现与数据面分离、托管生命周期和可组合部署为设计原则。节点 API 使用 C++17、Boost.Asio 与 Protobuf；本机共享内存由自研 `ipc::middleware` 承载，跨 DomainId 由 middleware TCP Router 承载。

### 10.1 分层逻辑

| 层级 | 组件 | 职责与边界 |
|---|---|---|
| 接入层 | HAProxy、Gateway、Login、Payment HTTP | 终止外部 TCP/WebSocket/HTTP，完成认证、连接管理和外部回调；不直接访问业务数据库 |
| 节点运行时层 | `NodeContext`、`NodeLifecycle`、`HealthState` | 管理节点身份、配置、资源、激活/停用、readiness 和有序关闭；不承载业务路由规则 |
| 应用通信层 | `INode`、`ITransport`、`MessageHandler` | 以统一接口表达单播、广播与请求响应；完成 cmd 分发、request_id 匹配、反序列化及业务处理 |
| 本机数据面 | `FrameworkTransport` → `ipc::middleware` 的 `ShmTransport / Service / Publisher / Subscriber / BroadcastPublisher / Chunk` | 同域 SHM Push-Pull 直投 `svc_<server_id>`；Pub-Sub 广播 `bcast_<domain_id>_<server_type>` 限本 domain_id |
| 跨 DomainId 数据面 | `TransportSelector`、Router、middleware `TcpTransport` | 业务进程 SHM 投本机 Router，Router 转发到目标 DomainId Router；不将 SHM 对象跨机传输 |
| 控制面 | etcd（注册/Lease/健康/Watch/存储）+ 静态拓扑 + topology manifest + Router 内 `PriorityLeaderLease` / `EtcdRouteInformer` / `RouteReconciler` / `ShmPublisher` | 实例自报健康，Router 本地单调时钟判定并确定性计算路由；leader 先 fence 再写 SHM；不存在独立控制节点或决策 key；控制面不进入消息热路径 |
| 数据持久层 | Redis、DBAgent、MySQL | Redis 提供缓存/会话/排行榜；业务通过 DBAgent 访问 MySQL |
| 部署与可观测层 | Docker、Kubernetes、日志/指标/追踪 | 声明 DomainId、服务副本、资源限制、探针、终止期限及六维链路指标 |

### 10.2 节点模型与通信语义

每个可执行服务是一个独立节点，身份由 `service_type + domain_id + instance_id` 唯一确定。节点有稳定逻辑服务名与运行时地址；容器/PID/IP 不作为持久身份。Router 是 DomainId 控制面执行节点（选主、健康判定、路由计算、fence 写表）与跨域转发节点；同域两个候选共享 SHM 段，仅唯一 leader 写表并置 ready，standby 不写表、不 ready。其余服务按业务职责运行。

| 语义 | Nimbus 接口与承载 | 交付约束 |
|---|---|---|---|
| 单向业务事件 | `ITransport::Broadcast` / `SendToType` → `bcast_<domain_id>_<type>` Pub-Sub 或 `svc_<server_id>` Push-Pull | 限本 domain_id 广播；不用于需要唯一目标确认的命令；慢订阅者按 ring 容量与背压策略处理 |
| 定向命令/查询 | `ITransport::Send` / `SendToType` / `AsyncRequest` / `AsyncRequestTracked` → `svc_<server_id>`；跨 DomainId 经 Router/TCP envelope | `request_id`、deadline、取消、错误码和幂等键由业务协议/adapter 管理；重复或迟到回复直接丢弃 |
| 长任务 | 由上述请求响应与广播组合实现，无独立传输原语 | 必须提供任务 ID、进度/结果、取消语义和超时；战斗/匹配按业务协议实现，不设独立消息中间件 |
| 控制信号 | `EtcdRegistrar` 的注册/Lease 保活/健康刷新；Router 的 candidate/claim 与三路 Watch；控制面不进入业务数据热路径 | Lease TTL 默认 10s、KeepAlive 2s、RPC deadline 1s；4s 未获成功续租确认即停止发布；Txn 结果未知时按 fail-closed 复核；不把控制消息当作持久事件日志 |

**跨语言接入边界**：Logic / Scenes / Battle 的 gRPC 接口（`battlerpc.proto` 等）是**业务侧入口**，不绕过 `ITransport` 直连内部数据面。外部 Python / Go 调用进入 gRPC Server 后，由对应 Service 的适配层构造 `Package` 并调用 `ITransport::Send` / `AsyncRequestTracked`，后续 SHM / TCP 选路与内部节点完全一致；跨语言调用方不感知 `Chunk` / `QosConfig` / middleware 段名，响应由 pending 回调映射回 gRPC 状态。

QoS 契约由 `QosConfig`（`ring_capacity` / `wait_policy` / `backpressure` / `max_payload_bytes`）与段头 `RingQos` 共同表达，attach 时逐项比对；`ipc_backend` / `framework_epoch` / `domain_id` 参与能力协商，未知能力拒绝投递。未被 middleware 直接支持的策略由 adapter 在配置期校验并实施，不静默降级。

### 10.3 生命周期管理

节点生命周期由自研 `NodeLifecycle`（`src/common/lifecycle/nodelifecycle.h`）管理，状态流固定为：

```text
Unconfigured → Inactive → Active → Finalized
       └──────────────→ ErrorProcessing → Finalized
```

- `Configure`：读取并校验配置、节点身份及链路能力；初始化日志、指标和 middleware Node。
- `Activate`：创建 `svc_<server_id>` / `bcast_<domain_id>_<type>` Service 与端点，初始化 Handler 和 Router 路由视图；控制面注册为 not-ready，业务依赖就绪后置 ready 并进入 Active。
- `Deactivate`：先撤销 ready 并停止接收新业务，再在 deadline 内调用 `Drain`（`QuiesceIngress` + `InFlightCount`）等待在途请求归零。
- `Cleanup`：关闭端点和 Service，释放 Node、线程、连接和配置资源；按资源获取逆序回滚，重复调用安全。
- `Shutdown`：先置 `deleting=true` 并写回 etcd → 若为 leader 则删除自有 claim → revoke 自身 election lease 与注册 lease；写入失败时由 lease 到期兜底摘流。
- `ErrorProcessing`：记录失败阶段与错误码，按资源获取的逆序回滚；不发布 ready 状态。

`ServiceBase` 注册了 `SetReadyPublisher` / `SetHealthPublisher`（通过 `EtcdRegistrar::SetReady` / `SetHealth` 刷新 etcd 注册 value）、`SetDrainHook` 与 `SetQuiesceHook`。`HealthState` 把 Readiness（可接收业务）与 Liveness（event loop 最近 tick 仍在推进）分离；健康探针不以 TCP 端口可连接替代业务 readiness。 健康刷新停止或 `health_code` 非 OK 后，Router 以本地单调时钟判定过期并在 `health_stale_ms` 后更新 SHM 摘除节点；Router 自身须在取得唯一 claim、完成 fence 与首次全量同步后才置 ready，不进入可用集合前 standby 保持不 ready。

### 10.4 服务发现与交互关系

```mermaid
sequenceDiagram
    participant N as 业务 Node
    participant E as etcd（注册/Lease/健康/Watch）
    participant M as topology manifest
    participant R as Router leader
    participant I as 本机 middleware Service/端点
    participant P as 本机 Publisher
    participant S as 目标 Subscriber
    N->>I: 创建或打开 svc_/bcast_ Service 与端点
    N->>E: EtcdRegistrar 注册身份、not-ready、schema v1 健康/能力字段
    N->>N: Activate 并检查传输/业务依赖
    N->>E: SetReady/SetHealth + 周期写回 health_updated_at_unix_ms
    M->>R: 候选顺位/SHM namespace/digest 校验
    R->>E: candidate → 唯一 claim(create_revision)
    R->>E: 三路 Watch(claim/manifest/own candidate) R+1 复核
    R->>R: FenceGeneration → RouteReconciler → WriteFull(snapshot_valid=1)
    P->>S: 同域 SHM 直投 svc_server_id
    P->>R: 跨域请求改投本机 Router
    R-->>S: middleware TCP 转发至目标 DomainId Router/节点
```

middleware 的 `MakeServiceId`（FNV-1a 32 位）把逻辑端点名映射为本机 Service；端点按 `svc_<server_id>` / `bcast_<domain_id>_<server_type>` 命名，段名 `fw_d<domain_id>_<service>` / `d<domain_id>_<service>`。这是一种**本机端点约定**，不是全局发现中心；etcd 承担集群节点发现/注册/Lease/健康/一致性存储，Router 承担选主、健康判定、路由计算与 SHM 写表，二者协同但不互相替代，也不用于跨 DomainId 网络寻址。

### 10.5 ipc::middleware 核心组件与 API 适配

`ipc::middleware` 是 `ITransport` 的底层实现，不向业务 Handler 暴露第三方类型。节点内一个 `fw::Node` 持有多个 `Service` 句柄；服务实例按 `ChannelMode` 创建 Push-Pull 的 `Publisher` / `Subscriber` 或 Pub-Sub 的 `BroadcastPublisher` / `BroadcastSubscriber`。共享内存样本由 `Chunk`（RAII 借用句柄）管理，处理结束后释放。

业务侧实际接口（`src/common/transport/itransport.h`）：

```cpp
class ITransport {
public:
    // 纯虚
    virtual bool Init(const protoconf::ServerItem& cfg) = 0;
    virtual int Send(uint16_t cmd, UserId uid, uint32_t dst_server_id,
                     const google::protobuf::Message&, int result, uint64_t request_id = 0) = 0;
    virtual int SendToType(uint16_t cmd, UserId uid, uint32_t server_type,
                           const google::protobuf::Message&, int result = 0, uint64_t request_id = 0) = 0;
    virtual int Broadcast(uint16_t cmd, UserId uid, uint32_t server_type,
                          const google::protobuf::Message&) = 0;
    virtual int AsyncRequest(uint16_t cmd, UserId uid, uint32_t server_type,
                             const google::protobuf::Message&, ReplyCallback cb) = 0;
    virtual int OnPackage(const ipc::PackagePtr&) = 0;
    virtual boost::asio::io_context& io_context() = 0;
    virtual uint32_t server_id() const = 0;

    // 默认虚（基类提供安全默认实现）
    // SendRegister / SendRawToCM / SendToClient / AsyncRequestTracked / CancelRequest /
    // QuiesceIngress / InFlightCount / OnHttpMsg / LocalCapability /
    // ReplyToSender / PublishToType / BroadcastType
};
```

本机单播适配流程：`ShmTransport` 从 ring 取 `Chunk` → 解码 `PackageHead` 与 Protobuf body → 按 `request_id` 命中 pending 或 dispatch 到业务 io → `MessageHandler::OnMessage` → 样本 RAII 释放。广播流程由 `BroadcastPublisher` 发布到 `bcast_<domain_id>_<type>` Pub-Sub 段，无订阅者返回成功并丢弃。底层 `ErrorCode` 统一映射为 `TransportError`，不泄漏到业务层。

Protobuf 仍是业务 schema 与网络序列化格式；跨机 envelope 保持 Protobuf wire schema，由 codec 在 SHM 与 TCP 之间转换，不要求远端共享内存 ABI 一致。共享内存 payload 池采用固定 slab 档位，不承诺端到端序列化零拷贝。端点兼容由 `QosConfig` 段头校验与 `ipc_backend` / `framework_epoch` / `domain_id` 能力协商共同保证，不兼容时拒绝投递，不尝试盲目 reinterpret。

### 10.6 性能约束与验收指标

- 本机 IPC 热路径只执行 ring 取 `Chunk`、定长字段写入、发布/接收、边界校验与 Handler 调用；禁止同步日志和无界阻塞。
- 共享内存池按 **domain_id** 共享、ring 按 service 独立；预算必须满足 `pool_size ≥ Σ(ring_capacity × max_payload × 并发档位)` 并预留 20% 运维余量，"并发档位"定义为 ring 上同时在途 Chunk 数上限（保守取 `ring_capacity`）。容器 tmpfs/共享内存上限不得低于配置总和；4.6 给出了 server（512m）与 battle（256m）容器的具体可行参数组合，**middleware 默认值不得直接用于生产**。
- 本机 IPC 性能门槛分两层报告：
  - **raw ring 微基准**：不含 Protobuf 序列化，仅测 descriptor ring + Chunk 借还；作为 middleware 自身开销基线。
  - **端到端基准**：包含同等序列化语义的 Protobuf 编解码，与"同硬件、同等序列化语义的 SHM 直投基线"比较，吞吐下降不超过 5%、P99 延迟恶化不超过 10%。
  目标消息尺寸 128B/1KB/4KB 分别报告吞吐和 P50/P95/P99。验收目标为 100K msg/s/进程（128B，至少 1 publisher/1 subscriber），具体服务容量按负载测试结果配置。
- 跨 DomainId TCP 单独设定时延与吞吐基线，不与本机 IPC SLO 混算。性能报告记录 CPU、上下文切换、丢弃/拒绝、池耗尽、队列积压、样本持有时间及恢复时间，并附六维链路指标与 `fw_io_thread_alive` 探活结果。

部署版本必须随版本化基准报告记录硬件、编译选项、middleware 版本、配置和测量结果。

### 10.7 兼容性与版本治理

1. middleware 版本、编译器 ABI 和目标平台写入依赖锁定文件；升级需重建全部节点并通过跨进程兼容测试。路由表 `layout_version` 与 SHM 段头 `RingQos` 版本参与布局兼容判断，不匹配即拒绝 attach 或重建段。
2. 业务 envelope 使用 Protobuf wire schema；`request_id`、`deadline`、错误码与幂等键由协议字段承载。共享内存 payload 使用固定 slab 档位，不写入进程私有指针或动态容器。
3. 同一 `svc_<server_id>` / `bcast_<domain_id>_<type>` 端点的收发两端必须兼容 `ChannelMode`、`max_payload_bytes`、`ring_capacity` 下限与等待策略；启动期由 `ProbeChannelMode()` 比对，不匹配返回 `kQosMismatch`。
4. 链路级能力协商字段 `ipc_backend` / `framework_epoch` / `domain_id` 由实例通过 `EtcdRegistrar` 写入注册 value，经 `RouteReconciler` 进入 SHM 路由表，由 `CMRouteResolverAdapter::CanSend()` 校验收发端一致，未知能力拒绝投递；`domain_id` 取**条目所属实例**的 `EffectiveDomainId(item.domain())`，不是写者本机值。Reconciler 只输出本域条目，拓扑过滤用 `GetByTypeInDomain`。滚动升级期间按能力标签隔离，避免新旧进程共读同一布局。
5. 业务 `ITransport` 接口提供稳定的发送、请求响应和客户端下行入口；节点升级采用停机、资源释放、再启动的顺序，避免不同 IPC 实现并行占用同一通信端点。
6. 路由表 `layout_version` 引入 SHM fence 与写锁身份字段；布局升级时须先停旧业务进程与旧 Router → 升 Router 并由唯一 leader 重建 SHM → 再启动业务进程。wire number（如 `CLUSTER_MANAGER=9`）永久保留、禁止复用。

### 10.8 部署说明

每个容器显式配置 domain_id（`EffectiveDomain` 默认等于 domain_id，跨容器部署必须显式覆盖）、共享内存/tmpfs 容量、文件权限、节点名、service 上限、ring 深度与 payload 档位。所有需要同域通信的容器必须共享相同 IPC namespace 与一致的 domain_id / 池参数；Kubernetes 使用经过验证的共享 IPC 部署方式并设置 shm volume。跨主机不共享 SHM，必须使用 Router/TCP。部署探针分别映射 Liveness、Readiness 和 startup 状态；终止宽限期覆盖停止接收、drain、关闭 Service 和撤销注册。

