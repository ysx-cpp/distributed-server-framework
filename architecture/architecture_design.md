# 分布式游戏服务器集群 —— 架构设计

本文档定义 NimbusCluster 分布式游戏服务器集群的目标架构、节点职责、通信机制、生命周期、服务发现、数据存储、部署和兼容性约束。核心设计由 **节点生命周期 + 显式通信语义 + 自研 `ipc::framework` 本机共享内存数据面 + Router 跨 DomainId 转发面** 组成。

## 目录

1. [项目定位与约束](#1-项目定位与约束)
2. [架构全景](#2-架构全景)
3. [服务节点详解](#3-服务节点详解)
4. [通信架构](#4-通信架构)
5. [服务发现与路由表分发](#5-服务发现与路由表分发)
6. [核心流程](#6-核心流程)
7. [数据存储设计](#7-数据存储设计)
8. [关键设计模式](#8-关键设计模式)
9. [部署架构](#9-部署架构)
10. [节点运行模型与通信契约](#10-节点运行模型与通信契约)

---

## 1. 项目定位与约束

### 1.1 项目定位

NimbusCluster 是一个 **进程化微服务** 的 C++17 游戏服务器集群。框架将典型 MOBA / MMORPG 所需的能力拆分为 **10 种服务节点类型**，通过 `server_id` 高 16 位（DomainId）区分物理容器。同域（`DomainId == domain_id`）经自研 `ipc::framework` 的 Push-Pull SHM 直投 `svc_<server_id>`，广播走 Pub-Sub `bcast_<domain_id>_<server_type>`；跨域时业务进程仍以 SHM 投递本机 Router，Router 经 framework `TcpTransport` 转发到目标 DomainId Router 后本地投递。

**路由表分发**采用双模式服务发现 → Router SHM 架构。`discovery.mode=etcd` 时：业务实例经 `EtcdRegistrar` lease 自注册，Router 由 `EtcdRouteInformer` 同步（GetPrefix 全量快照 → Watch 事件）+ `RouteReconciler` 展开路由，经奇偶协议写本机 SHM 路由表。`discovery.mode=cm`/空时：CM（ClusterManager）将注册信息写入 Redis（HSET + INCR 全局版本号），经观察者模式 TCP 通知各 DomainId Router（RouterObserver），Router 同样以奇偶协议更新 SHM。两种模式下消费者均通过 atomic 版本号乐观锁读取 SHM 路由表。

业务层通过 **INode 中介者 + FrameworkTransport + MessageHandler** 三件套与底层通信完全解耦，业务服务开发者只需注册 cmd 处理器，无需关心底层走 SHM 还是 TCP。

**能力定位**：`ipc::framework` 提供本机 SHM 数据面（端点、段、缓冲区句柄、背压、链路质量段头），`common` 提供节点运行时与应用通信层（节点上下文、事件循环、阶段式启停、链路契约）。两者均为本项目自研实现，不引入外部中间件运行时；控制面由 etcd / CM 承担。能力边界与差距见 4.8。

### 1.2 主要技术约束

| 约束 | 说明 |
|------|------|
| C++17 单体仓库 | 所有服务共用一份 CMake 顶层，减少构建复杂度 |
| Boost.Asio 单线程 io_context | 每个服务实例 1 个 io_context，多实例并行，避免共享状态 |
| Protobuf + gRPC | 统一消息编码；gRPC 仅用于跨语言接口预留，内部 RPC 走 SHM/TCP |
| framework 服务命名 | 点对点 `svc_<server_id>`、广播 `bcast_<domain_id>_<server_type>`；SHM 段名 `fw_d<domain_id>_<service>` / `d<domain_id>_<service>` |
| Redis + MySQL | Redis 做热数据/排行榜/路由表存储，MySQL 做持久化存储 |
| 10 种服务节点当前定义集 | Router / Gateway / Login / DBAgent / Logic / Scenes / Global / Battle / ClusterManager / Payment，由 `protocol::ServerType` 枚举统一管理（`PAYMENT = 10`，`clustermanager` 配置字段号 10 对应 `type: 9`）。**新增类型不是硬约束**：需同步更新 proto 枚举、路由契约（`ResolveDstByType` 分支）、SHM 池预算与新节点的构建 / 部署清单 |
| ServerID 编码规则 | `uint32_t server_id = ((domain_id << 16) & 0xFFFF0000) \| ((type << 8) & 0x0000FF00) \| (instance_id & 0x000000FF)`；例：DomainId 2 + Logic(5) + instance_id 0 = 0x00020500 |

`instance_id` 是 **DomainId 内、服务类型内** 的实例编号，不同服务类型可复用同一 instance_id（例如 `domain_id=2` 下 Logic 0 与 Gateway 0 并存）。当前每类实例数为 1~2，8 位空间上限 255。扩容路径：先在同 domain_id 内增加 instance_id（不改 proto），超过 255 时需扩展 ServerID 编码（例如压缩 type 位宽或引入 slot 字段），并同步更新 `RouteLookupOwner` / `SelectLeader` 的解码逻辑。新增服务类型或跨域部署需在 4.6 的池预算算例中重新核算 ring 数。

### 1.3 通信架构概览

| 场景 | 协议/通道 | 说明 |
|------|-----------|------|
| 客户端 → Gateway | TCP / WebSocket | HAProxy 前置 TCP 负载均衡；Login 走 HTTP 重定向登录 |
| 服务 → 服务（同域） | **`FrameworkTransport` → framework `ShmTransport`**（Push-Pull，`svc_<server_id>`） | `TransportSelector` 判定 `route.domain_id == effective_domain_id_` 后直投目标进程 SHM ring，不经应用层中转 |
| 服务 → 服务（跨域） | **SHM 投本机 Router → framework `TcpTransport` → 目标 domain_id Router → SHM** | `FrameworkTransport::DoSend` 将投递目标换为 `RouteLookupLocalRouter()`，内层 `Package.dst` 保持最终目标，业务无感 |
| 广播 | `BroadcastPublisher` Pub-Sub（`bcast_<domain_id>_<server_type>`） | 限本 domain_id；无订阅者返回成功并丢弃；不做跨域广播 |
| Gateway → Logic → DBAgent | SHM（同 DomainId） | 典型热路径，经 framework SHM 直投 |
| 服务实例注册 | **`FrameworkCMTransport`（framework `TcpTransport` → `RouterRegister`）或 etcd（`EtcdRegistrar` lease 自注册）** | `discovery.mode=etcd` 时实例经 lease 保活上报，宕机自动摘除；`cm` 时经 CM 注册，ACK 指数退避重试 |
| 路由表分发 | **etcd 模式：Router 的 `EtcdRouteInformer` 监听 etcd → `RouteReconciler`（拓扑×在线实例）→ SHM 奇偶协议写入；cm 模式：CM（Redis HSET+INCR）→ 观察者 TCP 通知 → Router → SHM** | 两种模式都写同一张本机 SHM 路由表；消费者通过 `RouteLookupByType` / `RouteLookupLeader` 乐观锁读取 |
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

    subgraph "控制面（domain_id=0 + 发现后端）"
        CM1[ClusterManager ×4]
        ETCD[(etcd ×3)]
        REDIS[Redis]
        CM1 --> REDIS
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
    ETCD -. "EtcdRouteInformer" .-> RA
    ETCD -. "EtcdRouteInformer" .-> RB
    ETCD -. "EtcdRouteInformer" .-> RP
    RB -- "SHM" --> BATB
    BATB ==>|"SHM"| DBA2
    DBA1 --> MYSQL
    DBA2 --> MYSQL
    GL --> REDIS
    GWA --> REDIS
```

> 上图简化为业务链路；`discovery.mode` 决定控制面（etcd 模式：实例经 `EtcdRegistrar` 自注册、Router 经 `EtcdRouteInformer`；CM 模式：实例注册到 CM、CM 观察者通知 Router）。

### 2.2 服务节点一览表

| # | 服务类型 | Proto 枚举 | 目录 | 二进制 | 部署 | 核心职责 |
|---|---------|-----------|------|--------|------|---------|
| 0 | **ClusterManager** | `CLUSTER_MANAGER = 9` | `clustermanager` | 独立进程 ×4 | CM 容器 | **控制面（CM 模式）**：服务注册、心跳检测、Redis 路由表持久化（HSET+INCR version）、观察者通知（TCP 推送 RouteTableChange）；`discovery.mode=etcd` 时被跳过，发现由 etcd 承担；直接继承 TcpServer，不使用 ITransport 抽象 |
| 1 | **Router** | `ROUTER = 1` | `router` | 每 DomainId ×2（domain_id=0 除外） | 各业务容器 | **转发面 + SHM 路由表维护**：按 `discovery.mode` 从 etcd（EtcdRouteInformer）或 CM（RouterObserver 观察者通知）获取实例 → RouteReconciler（拓扑×在线实例）→ SHM 奇偶协议写路由表；跨 DomainId TCP 转发；本容器业务进程只读该 SHM；与业务进程统一使用 `FrameworkTransport`，额外承担跨 DomainId TCP 转发网关 |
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
Host 1（clustermanager 容器，domain_id=0）
├── ClusterManager  ×4   (cm 0..3，CM 模式控制面；etcd 模式下被跳过)

Host 2（login 容器，domain_id=1）
├── etcd           ×3  (发现后端，独立平台组件)
├── Redis          (路由表持久化 / 热数据)
├── Router         ×2   (instance_id0/1 双活：转发 + CAS 互斥写表)
├── Login          ×2
└── DBAgent        ×2

Host 3（server 容器，domain_id=2）
├── Router         ×2   (instance_id0/1 双活：转发 + CAS 互斥写表)
├── DBAgent        ×2
├── Gateway        ×2
├── Scenes         ×2
└── Logic          ×2

Host 4（global 容器，domain_id=3）
├── Router         ×2   (instance_id0/1 双活：转发 + CAS 互斥写表)
├── Global         ×2
└── DBAgent        ×2

Host 5（battle 容器，domain_id=4）
├── Router         ×2   (instance_id0/1 双活：转发 + CAS 互斥写表)
├── DBAgent        ×2
└── Battle         ×2

Host 6（payment 容器，domain_id=6）
├── Router         ×2   (instance_id0/1 双活：转发 + CAS 互斥写表)
├── Payment        ×2
└── DBAgent        ×2

全局组件：HAProxy（TCP/HTTP 负载均衡）、MySQL 8.0（持久化）
```

Router 在每个业务容器中维护本机 SHM 路由表，同容器内所有业务进程通过 `ServiceBase::RouteLookupByType` / `RouteLookupLeader` 以乐观锁读取。`discovery` 配置（`discovery.mode=etcd/cm`）决定控制面来源。

---

## 3. 服务节点详解

### 3.1 ClusterManager（CM，控制面，×4，CM 模式）

ClusterManager 是集群在 **CM 模式下的唯一控制面**，负责服务注册、心跳检测、Redis 路由表持久化、观察者通知；`discovery.mode=etcd` 时 CM 被跳过，其职责由 etcd（`EtcdRegistrar` 自注册 + Router 侧 `EtcdRouteInformer`）承担。CM 不转发任何业务数据包。

#### 核心职责

| 维度 | 职责 |
|------|------|
| **服务注册** | 业务进程 TCP 连接 CM 后发送 `RouterRegister{host, port}`，CM 从 `package->src()` 获取 `server_id`，推导 `server_type`/`domain_id`/`instance_id`，存入 `clients_` 内存表 |
| **Redis 持久化** | `redis.HSetRouteEntry(pb_entry)` + `version = redis.IncrRouteVersion()`，保证多 CM 实例幂等（HSET 覆盖写同一 key） |
| **心跳检测** | CM 通过层级时间轮（TimerWheel）管理心跳超时（15s 超时，3s 探测间隔）；超时标记 `healthy=false`，触发 Redis 更新 + 观察者通知 |
| **观察者通知** | CM 维护 `observers_`（所有 DomainId 的 Router 连接），注册变更时通过 TCP 推送 `RouteTableChange{event_type, server_id, ..., version}` |
| **全量同步** | Router 启动注册为观察者或 SHM 脏状态检测时，CM 回复 `RouteTableFullSync`（含当前所有注册条目和版本号） |
| **启动恢复** | CM 启动时 `HGetAllRouteEntries` 从 Redis 全量恢复 `clients_` 内存表 |

#### CM → Router 通知流程

```text
CM 收到注册（OnRegister）：
  1. clients_[server_id] = entry                 // 内存表
  2. redis.HSetRouteEntry(pb_entry)              // Redis 持久化
  3. version = redis.IncrRouteVersion()          // 全局递增版本号
  4. NotifyObservers("register", entry, version) // TCP 推送所有 Router

CM 检测断线（OnDisconnect）：
  1. entry = clients_[server_id]                  // 保存
  2. clients_.erase(server_id)                    // 清理内存
  3. redis.HDelRouteEntry(server_id)             // 清理 Redis
  4. version = redis.IncrRouteVersion()
  5. NotifyObservers("unregister", entry, version)
```

#### 幂等性保障（两层模型）

| 层 | 职责 | 机制 | 效果 |
|----|------|------|------|
| CM → Redis | 多 CM 同时写不冲突 | `HSET` 覆盖写 + `INCR` 原子递增 | 全局有序 |
| Router 去重 | 过滤 4 个 CM 重复通知 | `notify_version > last_applied` 比较 | 1 次注册仅 1 次 SHM 更新 |

### 3.2 Router（转发面 + SHM 路由表维护，每 DomainId ×2，domain_id=0 除外）

Router 在每个业务容器中承担双重职责：跨 DomainId TCP 转发 + 本机 SHM 路由表维护。每 DomainId 部署 **2 个实例**（双活写表，`router <domain_id> <instance_id>` 启动，instance_id 1 端口 = instance_id 0 + 100）：

- **两实例均写表（双活）**：`RouteTableShmWriter` 的每个写操作由 SHM `version` 的 **CAS 互斥**保护——`BeginWrite()` 将偶数 version 用 `compare_exchange` 置脏（奇数），失败/遇奇则自旋；任意时刻至多一个 writer 位于脏区间，因此两个 Router 进程可并发写同一张 DomainId 表而不撕裂、不破坏奇偶校验。任一实例故障，另一实例继续独立写表（故障转移）。
- **残留脏自愈**：writer 崩溃在脏区间会使 version 停于奇数、`writer_pid` 保留已死进程 PID；`BeginWrite()` 通过 `ProcessIsAlive()` 判定 owner 已死后以 CAS 接管 `writer_pid`，直接在奇数区间继续写入并交由 `EndWrite()` 复位为偶数，化解读写死锁（见 5.4）。
- **只读侧不变**：消费者读偶数版本、奇数重试；双实例写表不改变既有乐观锁读协议。

| 维度 | 职责 |
|------|------|
| **转发面** | 接收本 DomainId 业务进程通过 SHM 投递的跨 DomainId 消息，解析 `msg.head.dst`，TCP 转发到目标 DomainId 的 Router |
| **路由表来源（etcd 模式）** | `EtcdRouteInformer` 起步 `GetPrefix` 全量快照，随后 Watch 增量事件；经 `RouteReconciler`（静态拓扑 × 在线 etcd 实例 → 路由条目）收敛后写 SHM |
| **路由表来源（CM 模式）** | 连接所有 4 个 CM 实例作为观察者，接收 `RouteTableChange` 通知；版本去重（`notify_version > last_applied`）后增量/全量更新 SHM |
| **SHM 写入（奇偶协议）** | `version++(奇数) → 修改数据 → version++(偶数)`；消费者读到奇数版本时重试，防止读到半写数据 |
| **脏状态恢复** | `OnTick()` 检测 SHM version 持续奇数超过阈值 → CM 模式 `SendRawToCM(FULL_SYNC_REQ)` 全量重建；etcd 模式重新 `GetPrefix` 全量快照 |
| **RouterAccess** | TCP Server：接收本 DomainId 业务进程注册连接（绑定 `server_id → connection`）和 CM 观察者通知；非注册/非通知包走 `transport.Forward` |

**Router 子模块隔离与降级**：Router 进程内显式区分 `RouteTableWriter`（写表）与 `Forwarder`（跨域转发）两个子模块，各自独立指标与降级行为：

| 子模块 | 故障表现 | 降级行为 | 独立指标 |
|---|---|---|---|
| `RouteTableWriter` | CAS 抢锁失败 / SHM attach 失败 / version 持续奇数 | 保留上一版快照继续服务读取；写入失败告警，不停止转发 | 写失败次数、持锁等待时长、脏区间时长 |
| `Forwarder` | 目标 domain_id Router TCP 不可达 | 丢弃并计数（无跨 domain_id 重试），本域 SHM 直投不受影响 | 转发失败数、按目标 domain_id 的 RTT、连接重建次数 |

两者不互相阻塞：写表失败时仍可使用已有路由快照转发；转发失败时路由表仍正常更新。任一子模块不健康不得判定 Router 为 Ready（readiness 要求两者均可用）。

#### SHM 路由表结构（Router 写入，消费者只读）

```cpp
// src/common/cache/routetable.h
static constexpr uint32_t kMaxRouteEntries = 256;
static constexpr uint64_t kRouteTableMagic = 0x4E424D535F52544CULL;
static constexpr uint32_t kRouteTableLayoutVersion = 1;
inline std::string RouteTableShmName(uint32_t domain_id) {
    return "nimbus_route_table_d" + std::to_string(domain_id);
}

#pragma pack(push, 1)
struct RouteTableHeader {                              // 128 bytes
    uint64_t magic = kRouteTableMagic;
    ipc::shm::ShmAtomic<uint64_t> version{0};          // 奇数=写入中，偶数=一致
    uint32_t capacity = kMaxRouteEntries;
    uint32_t entry_count = 0;
    uint64_t last_full_update_ms = 0;
    ipc::shm::ShmAtomic<uint32_t> writer_pid{0};       // 持锁 writer PID（崩溃接管）
    uint32_t layout_version = 0;                       // = kRouteTableLayoutVersion
    uint8_t reserved[88] = {};
};
#pragma pack(pop)
```

`RouteEntryShm` 由 `src/thirdparty/protos/pbfile/routetable.proto` 经 `proto2shm.py` 生成，字段为 `server_id / server_type / host[64] / port / domain / instance_id / healthy / ipc_backend[16] / framework_epoch / domain_id`；其中 `domain` 是部署域编号（配置字段统一采用 domain_id 词根），`domain_id` 是 SHM 可见性边界标签，二者默认 1:1 对齐，由 `IpcBackendConfig::EffectiveDomainId()` 计算。后三项用于链路级能力协商，`CMRouteResolverAdapter::CanSend()` 校验收发端 backend/epoch 一致，未知能力拒绝投递。段名按 domain_id 隔离，Router 重启 `open_or_create` 保留既有段，`magic + layout_version` 不匹配才删除重建。

#### 路由表可见域与跨 DomainId 读取

`nimbus_route_table_d<domain_id>` 由**对应 domain_id 的 Router 写入**，条目集合为 **全集群静态拓扑 × 在线实例的交集**，而不是只包含本 domain_id 实例。跨 domain_id 目标（如 Global Leader）之所以可解析，依据就是这一点：

- **写入侧**：无论 etcd 模式（Watch 事件广播到所有 DomainId Router）还是 CM 模式（观察者通知广播到所有 Router），控制面变更都推送给每个 domain_id 的 Router，由各自写入本 domain_id 的表；因此每张表都包含全集群条目。
- **读取侧**：同一容器内的业务进程只 attach **本 domain_id 的那张表**；`RouteLookupByType` / `RouteLookupLeader` 返回的目标可能属于其他 domain_id。
- **选路侧**：`TransportSelector` 比较目标条目的 `domain_id` 与本地 `effective_domain_id_`，不等时由 `FrameworkTransport::DoSend` 改投本机 Router，内层 `Package.dst` 保留最终目标；下一跳由 Router 的 `LookupRouterByDomain()` 决定。
- **一致性边界**：各 domain_id 的表是**最终一致**的（etcd Watch 或 CM 通知到达时间不同），Leader 选举基于各消费者本地快照，切换窗口内短暂不一致是允许的，由接收方 `IsLeader()` 二次校验和请求侧重试兜底（见 3.9）。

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
    R2->>R3: framework TcpTransport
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

**发送方（Logic/Scenes → Global）**：类型路由解析已上移到 `ServiceBase::ResolveDstByType()`，`FrameworkTransport::SendToType` 调用它得到目标 `server_id`；`GLOBAL` 使用 Leader 顺位，`LOGIC` 使用 uid 分片 owner，其余类型按同 domain_id 健康优先：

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
Global-1 (instance_id=0, Leader) 宕机
  │
  ├─ CM 心跳超时（15s）→ healthy=false
  ├─ CM HSetRouteEntry + IncrRouteVersion → NotifyObservers("health_change")
  ├─ Router-3 收到通知 → SHM 更新：Global-1 healthy=0
  │
  ├─ Logic 下次 SendToType(GLOBAL) → RouteLookupLeader
  │     └─ 读 SHM → [Global-1 healthy=0, Global-2 healthy=1]
  │     └─ instance_id 最小 → Global-2 (instance_id=1) 成为新 Leader
  │
  └─ Global-2 自身 OnTick → UpdateLeaderState()
        └─ IsLeader() = true → BECOME LEADER
```

**切换延迟**：CM 心跳超时（15s；etcd 模式由 lease TTL 决定，生产取值需写入配置基线）+ Router SHM 更新（毫秒级）+ 消费者下次读取（即时）+ Global 自身检测（下一个 OnTick）。总延迟主要由控制面故障检测时间决定。

**切换期请求语义**：Follower 在 `OnBefore` 返回 `RESULT_NOT_LEADER` 时不做任何状态变更。请求方收到该错误后必须重试，重试策略由业务层定义（建议指数退避 + 有限次数，覆盖切换窗口），且必须携带业务幂等键；`AsyncRequestTracked` 的 3s 超时不自动重试。etcd 模式各 domain_id 路由表最终一致，切换窗口内短暂出现多个消费者认知不一致属允许行为，由目标端 `IsLeader()` 二次校验兜底。Global 的状态快照（7.2 `global:state_snapshot:{version}`）用于新 Leader 恢复，不用于请求重放。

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
    C -->|同域 domain_id 相同| D[framework ShmTransport → svc_server_id]
    C -->|跨域 domain_id 不同| E[SHM 投本机 Router]
    E --> F[Router framework TcpTransport]
    F --> G[目标 domain_id Router]
    G --> D
    B --> H[BroadcastPublisher → bcast_domain_type]
    H --> I[本 domain_id 内 Pub-Sub 广播]
    B --> J[FrameworkCMTransport · 控制面]
    J --> K[ClusterManager TCP 注册/心跳]
```

`ITransport` 是业务与传输实现之间的唯一接口，工厂 `MakeFrameworkTransport()` / `MakeFrameworkCMTransport()` 分别创建数据面与控制面实例（无旧实现回落分支）。路由表仅用于目标解析、健康过滤与能力协商；`ipc::framework` 负责本机端点与共享内存样本，etcd/CM 负责集群节点注册与 DomainId 路由，两者职责分离。

### 4.2 通信模式与消息契约

| 模式 | 用途 | 本机承载 | 跨 DomainId 承载 |
|---|---|---|---|
| Push-Pull 单播 | 定向命令、查询、回包 | framework `Publisher` / `Subscriber`，`svc_<server_id>` SHM ring | SHM 投本机 Router → framework `TcpTransport` → 目标 Router |
| Pub-Sub 广播 | 可广播事件、状态通知 | `BroadcastPublisher` / `BroadcastSubscriber`，`bcast_<domain_id>_<server_type>` | 不支持；业务按 domain_id 逐目标单播 |
| RPC 请求响应 | 同步语义的异步请求 | `AsyncRequestTracked` + pending map + `request_id` + 超时/取消 | 同域/跨域对业务透明，request_id 在发送端维护 |
| 客户端下行 | 服务端向玩家连接发送 | `ITransport::SendToClient` → `INode::SendToClient` → Gateway ClientAccess/WebSocketAccess | Gateway 外部连接 |

`Send / SendToType / Broadcast / AsyncRequest / AsyncRequestTracked` 构成发送主接口，`OnPackage` 将解码后的包交给业务 Handler，`ReplyToSender / PublishToType / BroadcastType` 为 Sink 便捷方法。`request_id` 由发送端生成（`pid << 32 | counter`）、超时默认 3s；重复回复、已取消请求的迟到回复均直接丢弃，不产生业务副作用。广播不承担唯一目标确认，无订阅者返回成功并丢弃。

**`request_id` 唯一性边界**：低 32 位 `counter` 在当前实现中单调递增，回绕后可能复用同一 pid 下的旧 id；同一宿主机 PID 复用（进程重启后取得旧 PID）也可能与残留 pending 冲突。3s 超时窗口内冲突概率极低，但业务不得假设 `request_id` 全局永久唯一。路线图：混入进程启动 epoch 或单调时钟低位，并在回绕时主动清空 pending map。当前版本要求业务侧对**写操作**自带幂等键（如 `order_id` / `battle_id` / `uid+seq`），不能仅依赖 `request_id` 去重。

### 4.3 ipc::framework 数据面

`ipc::framework` 是自研 IPC 框架层（`src/thirdparty/ipc/framework/`），向上提供 `Node / Service / Publisher / Subscriber / BroadcastPublisher / BroadcastSubscriber / Chunk / TransportSelector / IRouteResolver` 等原语，向下复用本库的 `shm/`（共享内存队列与 Pub-Sub）与 `net/`（Boost.Asio TCP）。`FrameworkTransport` 是它在业务侧的适配器，不向 Handler 暴露 framework 内部类型。

**进程级 `Node`** 持有 `io_context`、可选的 TCP 监听与 `Service` 工厂，并注入 `IRouteResolver` 驱动 `TransportSelector`；其生命周期必须长于其创建的 Service/Publisher/Subscriber。**逻辑端点 `Service`** 持有 `ServiceConfig`，按 `ChannelMode` 创建 Push-Pull 或 Pub-Sub 端点；每个 Service 仅允许一个 Subscriber，可有多个 Publisher（MPSC）。

**SHM 实际机制**（非第三方 IPC binding）：`ShmTransport` 包装 `ShmQueueBase`，底层为 `ShmQueue<SpscDescriptorRing>` / `ShmQueue<MpscDescriptorRing>`。点对点 ring 名 `fw_d<domain_id>_<service>`，pool domain_id `0x80000000 | domain_id`；descriptor（32B）与 payload 分离，payload 池采用 `{4096,512,64}` 三级 slab，并用 generation 字段防 ABA。广播走 `shm::PublishStream`，段名 `d<domain_id>_<service>`，pool domain_id `0x40000000 | ServiceId`。`Chunk` 为共享内存借用句柄，由 RAII 释放；边界转换仍可能复制，因此不宣称端到端零拷贝。

**DomainId 与选路**：`Domain` 是共享内存可见性边界，`IpcBackendConfig::EffectiveDomainId(local_domain_id)` 默认取 `domain`（可用 `NIMBUS_IPC_FRAMEWORK_DOMAIN_ID` 覆盖）。`TransportSelector::kAuto` 规则：未解析到路由时回落本地 SHM（单机闭环）；解析到路由且 `entry.domain_id == local_domain_id || kAnyDomain` 时走本地 SHM；异 DomainId 且有 endpoint 时走 TCP。`FrameworkTransport::DoSend` 以 `cross_domain = (route.domain_id != effective_domain_id_)` 区分：业务进程跨区时把投递目标换为 `RouteLookupLocalRouter()`（仍同域 SHM），Router 侧换为目标 domain_id Router（异域 → TCP）；内层 `Package.dst` 始终保留最终目标。

### 4.4 FrameworkTransport 与 Router 跨域转发

`FrameworkTransport` 承担数据面全部职责：

- **发送**：`Send` / `SendToType` 经 `ResolveDstByType()` 得到目标后调用 `DoSend`；`Broadcast` 编码 `Package` 后走本地 Pub-Sub。
- **请求响应**：`AsyncRequest` 转调 `AsyncRequestTracked`，建立 `Pending` + 3s 超时定时器；`CancelRequest` 摘除 pending、取消定时器并以空回调通知一次；`HandlePackage` 先按 `request_id` 命中 pending，否则经 `OnPackage` 进入业务 Handler。
- **优雅停止**：`QuiesceIngress()` 置 `accepting_=false`、停止两个 Subscriber 并取消全部 pending；`InFlightCount()` 返回在途 Handler 数与 pending 数之和，`ServiceBase::Drain` 以此判断可安全退出。
- **路由刷新**：`RefreshRoutesFromShm()` 每 500ms 比对 SHM 路由表版本，增量刷新 `CMRouteResolverAdapter` 快照；`CanSend()` 校验收发端 `ipc_backend` / `framework_epoch`，未知能力拒绝投递。

Router 与业务进程统一使用 `FrameworkTransport`，额外承担跨 DomainId TCP 转发网关。跨机消息只包含 Protobuf 网络 envelope，不含共享内存地址、句柄或本机 ABI 数据。

`FrameworkCMTransport` 是控制面适配器：启动时建立独立 `Node`，通过 framework `TcpTransport` 连接各 CM，首次连接与每次重连均发送 `RouterRegister{server_id, ipc_backend, framework_epoch, domain_id}`；注册 ACK 按 1s→8s 指数退避重试（最多 5 次），心跳由底层 `ipc::net::Connection` 提供。

### 4.5 线程模型与串行执行约束

> **执行约束**：会修改业务状态的回调统一在同一业务事件循环上串行执行；纯解码可在其他线程完成，但不得触碰业务状态。框架 IO 与业务 IO 不共享执行线程，也不引入外部中间件抽象。

| 执行器 | 负责 | 禁止 |
|---|---|---|
| 业务 `io_context`（`node_.io_context()`） | `ServiceBase::Run`、`MessageHandler::OnMessage`、`AsyncRequest` 的 timer 与回调 | 不执行 framework TCP 连接/心跳回调 |
| framework `Node.io_context`（`io_threads=1`） | `TcpTransport` 的 connect / heartbeat / reconnect | 不执行业务 Handler |
| SHM `Subscriber::Start` 接收线程 | 取 `Chunk`、解码 `PackageHead`、dispatch 到业务 io | 不直接调用业务 Handler |
| 业务 TimerWheel | 业务超时/重试 | 不承载 RPC pending timer，避免双时钟语义 |

Handler 与 RPC pending 回调在同一业务 io 上串行执行，视为互斥执行域；纯解码可重入，但不得触碰 Handler 状态。`FrameworkTransport::io_context()` 始终返回业务 io；框架 io 仅通过 `FrameworkIoContext()` / `FrameworkCMTransport::FrameworkIoContext()` 暴露用于诊断，两者地址必然不同，且不得用于投递业务 Handler。

### 4.6 QoS 与端点兼容契约

> **兼容契约**：`QosConfig` 提供容量、等待策略与载荷上限；这三项声明写入 SHM 段头并在 attach 时逐项比对，链路语义仍由 adapter 在配置期校验。不依赖外部中间件的发现或抽象层。

`QosConfig` 默认值：`ring_capacity=1024`、`pool_total_bytes=8MB`、三级 slab `{4096,512,64}`、`algorithm=MPSC`、`backpressure=BLOCK`、`wait_policy`、`max_payload_bytes=64KB`。默认值仅适用于小规模单域配置，**生产部署必须按容器预算重算**（见下方算例）。`RingQos{backpressure, max_payload, wait_policy}` 已写入 Mpsc/Spsc/PubSub 三种段头，attach 侧按 version → capacity → layout_hash → backpressure → payload → wait 优先级判定；不兼容时返回 `kQosMismatch`（framework 侧错误码 18，业务层统一映射为 `TransportError`）。

**池预算算例（生产配置）**：定义"并发档位"为同一 ring 上允许同时在途的 Chunk 数上限，按 1:1 保守等于 `ring_capacity`。server 容器 domain_id=2 的同域 Push-Pull 端点为 Gateway×2 + Logic×2 + Scenes×2 + DBAgent×2 + Router×2 = 10 个 ring；若沿用默认 `ring_capacity=1024`、`max_payload_bytes=64KB`，单 ring 即 64MB，10 个 ring 合计 640MB，加 20% 余量为 768MB，**超过容器 `shm_size: 512m`，默认值不可直接用于生产**。可行配置需同时收紧 payload 档位与 ring 深度：

| 参数 | framework 默认值 | server 容器（512m） | battle 容器（256m） |
|---|---|---|---|
| `ring_capacity` | 1024 | 256 | 128 |
| `max_payload_bytes` | 64KB | 4KB | 4KB |
| slab 档位 | `{4096,512,64}` | `{4096,512,64}` | `{4096,512,64}` |
| 同域 ring 数 | — | 10 | 6（Router×2 + DBAgent×2 + Battle×2） |
| ring 预算合计 | 640MB | 256 × 4KB × 10 = 10MB | 128 × 4KB × 6 = 3MB |
| slab 冗余系数 | — | 2（descriptor 与 payload 双份） | 2 |
| 含 20% 余量的池上限 | — | 24MB → 取 **32MB** | 7.2MB → 取 **16MB** |

超过 4KB 的载荷不进入同域 ring，改走框架 TCP 通道或业务侧分片；Pub-Sub 广播段按 ServiceId 使用独立池（`0x40000000 | ServiceId`），另行预算，不计入上表。`pool_total_bytes` 是按 domain_id 建的池上限，不是每个 Service 各一份。

**真实约束不可美化**：pool 段按 **domain_id** 共享（`FrameworkDomain(domain_id)`，`fw_d<domain_id>_<service>` 使用同一池），ring 按 service 独立。同 domain_id 内所有进程的 pool 参数必须一致，启动期由 `ProbePool()` 比对，不一致则 FATAL；可独立调整的是每条链路的 `ring_capacity` 与等待策略，不是池容量。跨模式误配（一端 Push-Pull、一端 Pub-Sub）仍会落到两个互不相交的段上而静默零投递，此项为已知缺口，不宣称已闭环；整改方案（启动期 `ProbeChannelMode()` fail-fast）见 4.8。

### 4.7 错误、背压与可观测性

framework `ErrorCode` 不泄漏到业务层，统一映射为 `TransportError`（含 `kRouteNotFound`、`kPayloadTooLarge`、`kQueueFull`、`kPoolExhausted`、`kTimeout`、`kQosMismatch` 等）。每条通道使用有限容量；满载时依背压策略拒绝或阻塞并记录计数，不允许无界内存增长。关键指标按六维标签记录发送/接收数、P50/P95/P99、队列积压、丢弃/拒绝、request timeout、端点重建与样本持有时长，另有 Pub-Sub 专有的 `drop_count` / `overrun` / `reclaim` 与 `fw_io_thread_alive` 独立探活。

### 4.8 能力边界与实现范围

> 本节列出本项目当前实现范围与未覆盖能力。设计目标是：`ipc::framework` 提供本机 SHM 数据面，`common` 提供节点运行时与应用通信层；两者均为自研子集，不引入外部中间件运行时，也不宣称完整实现。

| 能力 | 当前实现 | 边界 / 路线图 |
|---|---|---|
| 本机数据面 | `ShmTransport` + `Chunk` RAII + descriptor ring + slab | 边界仍有 Protobuf 编解码，非端到端免复制；`BLOCK` 背压不保证无等待 |
| 服务发现 | etcd / CM 控制面 + 本机 FNV-1a 端名 | 不提供内建无代理发现；路线图：framework 内建端点公告 |
| 服务类型 | Push-Pull 单播 + Pub-Sub 广播 + `AsyncRequestTracked` | 无独立长任务原语；跨模式误配未闭环（下详） |
| 通道质量契约 | `QosConfig` 容量 / 等待策略 / 载荷上限 3 项 + 段头校验 | 维度有限，按业务需要逐步补齐 |
| 节点运行时 | `INode` / `ITransport` / `MessageHandler` / `NodeLifecycle` | 单事件循环串行执行，尚未提供多线程可重入编排 |
| 跨语言 | gRPC 预留接口（见 10.2） | 尚未形成统一跨语言通信契约 |

**跨模式误配整改方案**：当前 Push-Pull / Pub-Sub 误配会落到两个互不相交的段并静默零投递（4.6）。整改方案是在 Service 创建与 attach 路径增加 `ProbeChannelMode()`，与现有 `ProbePool()` 同级：启动期比对收发两端 `ChannelMode` 与段名前缀，不匹配即返回 `kQosMismatch` 并 FATAL，不进入静默运行。**状态：方案已定义，代码尚未落地，当前版本仍需配置期人工保证两端模式一致。**

**广播通道质量与业务兜底**：当前广播为尽力而为、易失，无订阅者返回成功并丢弃、不保留历史、不等待确认：

| 参数 | 当前取值 | 说明 |
|---|---|---|
| 历史样本 | 不缓存 | 订阅者加入前发送的消息不可获取 |
| 持久性 | 易失 | 订阅者加入前的消息不可获得 |
| 可靠性 | 尽力而为 | 队列满按 `backpressure` 拒绝或阻塞，不做重传 |
| 确认 | 无 | 广播不承担唯一目标确认 |

需要状态型全服通知的业务不得只依赖广播：Global 的全服广播同时写入 Redis `global:state_snapshot:{version}`（7.2），订阅方错过广播后通过快照版本号追赶；新增广播类型必须在业务侧定义类似的持久兜底，否则禁止上线。

## 5. 服务发现与路由表分发

服务发现由 `discovery_cfg.mode`（`localconf.pbtxt` 中的 `discovery.mode`）全局门控，两种模式写同一张本机 SHM 路由表，消费者侧完全一致（`RouteLookupByType` / `RouteLookupLeader`）：

| 模式 | `discovery.mode` | 注册方 | Router 侧 | 权威存储 |
|------|------------------|--------|-----------|---------|
| **etcd（生产推荐）** | `etcd` | 业务实例 `EtcdRegistrar` lease 自注册（宕机自动摘除） | `EtcdRouteInformer`：GetPrefix 全量快照 + Watch 增量 → RouteReconciler（静态拓扑×在线实例）→ SHM | etcd（按 `watch_prefix` 分前缀的 InstanceInfo 键值对） |
| **CM（兼容）** | `cm`/空 | 业务实例 TCP 连 CM 发 `RouterRegister` | `RouterObserver`：收 CM 观察者通知 → 增量/全量更新 SHM | CM `clients_` 内存表 + Redis 持久化 |

`EtcdRegistrar` / `EtcdRouteInformer` 均位于 `src/common/discovery/`；自此之后的 5.1→5.7 小节详细描述 CM 模式控制面的数据流，etcd 模式的对应实现见 5.8。

### 5.1 总体架构（CM 模式）

路由表分发采用 **CM 控制面 → Redis 持久化 → 观察者通知 → Router SHM 奇偶协议 → 消费者乐观锁读取** 的分层架构：

```
服务注册/反注册/健康变化
  │
  ▼
CM（控制面，×4）
  ├─ clients_ 内存表（server_id → RouterEntry）
  ├─ Redis HSetRouteEntry / HDelRouteEntry
  ├─ Redis IncrRouteVersion（全局单调递增版本号）
  └─ NotifyObservers(RouteTableChange{version})
         │
         ▼ TCP 通知
各 DomainId 的 Router
  ├─ 版本去重：notify_version > last_applied
  ├─ 增量更新 SHM（register/unregister/health_change）
  │   或全量重建 SHM（FullSync）
  ├─ SHM 奇偶协议：version++(奇) → 写入 → version++(偶)
  └─ last_applied = notify_version
         │
         ▼ SHM 路由表（同容器只读）
消费者（Logic/Scenes/Gateway/Battle/Global）
  └─ ServiceBase::RouteLookupByType / RouteLookupLeader
     乐观锁读取（load(acquire) × 2 + compare，奇数重试）
```

### 5.2 注册协议

服务通过 `SS_MSG_CMD_ROUTER_REGISTER` 向 CM 上报：

| 字段 | 类型 | 来源 | 说明 |
|------|------|------|------|
| `server_id` | uint32 | `PackageHead.src` | 服务唯一标识 |
| `host` | string | `RouterRegister.host` | 服务监听地址 |
| `port` | uint32 | `RouterRegister.port` | 服务监听端口 |
| `ipc_backend` | string | `RouterRegister.ipc_backend` | IPC 后端标识，链路级能力协商用 |
| `framework_epoch` | uint32 | `RouterRegister.framework_epoch` | framework ABI / 布局版本，能力协商用 |
| `domain_id` | string | `RouterRegister.domain_id` | SHM 可见性边界标签，由 `EffectiveDomainId()` 计算；与部署域编号 `domain` 默认 1:1 对齐 |

**CM 派生字段**（从 server_id 解码）：

| 字段 | 推导方式 |
|------|---------|
| `server_type` | `(server_id >> 8) & 0xFF` |
| `domain` | `server_id >> 16`（部署域编号，与 SHM 可见性边界标签 `domain_id` 区分） |
| `instance_id` | `server_id & 0xFF` |

CM 将上述字段写入 Redis 与内存表，并经观察者通知下发给各 DomainId Router，最终落入 `RouteEntryShm` 的对应字段。

### 5.3 观察者协议

Router 连接 CM 后发送 `SS_MSG_CMD_ROUTER_OBSERVER_REGISTER`，CM 将其加入 `observers_` 列表。注册变更时 CM 推送：

```protobuf
message RouteTableChange {
    string event_type = 1;   // "register" / "unregister" / "health_change"
    uint32 server_id = 2;
    uint32 server_type = 3;
    string host = 4;
    uint32 port = 5;
    uint32 domain = 6;   // 部署域编号，与 RouteEntryShm 字段一致
    uint32 instance_id = 7;
    bool healthy = 8;
    uint64 version = 9;     // Redis 全局版本号（Router 去重用）
}
```

### 5.4 Router SHM 更新（奇偶协议）

Router 收到通知后，通过 `RouteTableShmWriter::BeginWrite()` / `EndWrite()` 保证 SHM 写入的原子性与多 writer 互斥。每 DomainId 的 2 个 Router 均可写同一张表，写操作先 CAS 抢占 `writer_pid`，再把偶数 `version` CAS 为奇数；`ApplyIncrementalUpdate` 只在持锁区间内改数据：

```cpp
// src/common/cache/routetablewriter.cpp（伪代码，保留真实控制流与内存序）
bool BeginWrite(RouteTableHeader* hdr) {
    uint32_t self = getpid();
    uint32_t owner = 0;
    if (!hdr->writer_pid.compare_exchange_strong(owner, self)) {
        if (ProcessIsAlive(owner)) return false;   // 另一 writer 正常持锁，退避重试
        // owner 已崩溃：CAS 接管，避免永久停在脏区间
        if (!hdr->writer_pid.compare_exchange_strong(owner, self)) return false;
    }
    // 已持有 writer_pid；若 version 仍为偶数则 CAS 置奇（发布"写入中"）
    uint64_t v = hdr->version.load(std::memory_order_acquire);
    if ((v & 1) == 0) {
        hdr->version.compare_exchange_strong(v, v + 1, std::memory_order_acq_rel);
    }
    // v 为奇数且 writer_pid 已被接管：视为原 writer 崩溃残留，继续写入
    return true;
}

void ApplyIncrementalUpdate(RouteTableHeader* hdr, const RouteEntryShm& entry,
                            const std::string& event_type) {
    if (!BeginWrite(hdr)) { RetryLater(); return; }   // 竞争失败，退避重试
    if (event_type == "unregister") {
        // swap-pop 删除条目（持锁区间内）
    } else {  // register / health_change
        // 新增或更新条目（持锁区间内）
    }
    EndWrite(hdr);   // version.fetch_add(1, release) 变偶；writer_pid.store(0, release)
}
```

**内存序契约**：所有条目写入必须发生在奇数区间内；`EndWrite` 以 release 语义发布偶数 version，消费者以 acquire 读取（5.5），保证读到偶数版本时条目数据已经可见。奇数 version 仅表示"写入中"，消费者不得读取。

**版本去重**：`notify_version <= last_applied` 时跳过，防止 4 个 CM 重复通知导致多次 SHM 更新。

### 5.5 消费者乐观锁读取

消费者通过 `ServiceBase::RouteLookupByType` / `RouteLookupLeader` 读取 SHM 路由表：

```cpp
for (int retry = 0; retry < 3; ++retry)
{
    uint64_t v1 = hdr->version.load(acquire);
    if (v1 & 1) continue;  // 奇数：脏状态，重试

    // 读取 entries...

    uint64_t v2 = hdr->version.load(acquire);
    if (v1 == v2) return result;  // 版本稳定，数据一致
}
return 0;  // 重试失败，返回 0（调用方降级到静态配置）
```

### 5.6 脏状态检测与全量恢复

Router 的 `OnTick()` 周期性检测 SHM version 是否持续为奇数（写入中崩溃）：

```
RouterService::OnTick:
  每 kDirtyDetectIntervalTicks 次 tick:
    if (RouterObserver::IsShmDirty()):   // version % 2 == 1
      dirty_detect_count_++
      if (dirty_detect_count_ >= kDirtyDetectThreshold):
        SendFullSyncReq()                 // SendRawToCM(FULL_SYNC_REQ)
        dirty_detect_count_ = 0

CM::OnFullSyncReq:
  验证请求者为已注册观察者
  SendFullSync(RouteTableFullSync{entries, version})

RouterObserver::OnRouteTableFullSync:
  WriteFullTable(entries)   // 全量重建 SHM
  last_applied = sync.version
```

### 5.7 幂等性保障（四层模型）

| 层 | 职责 | 组件 | 机制 | 效果 |
|----|------|------|------|------|
| **第 1 层：CM 全局幂等** | 多 CM 多主机同时写不冲突 | CM → Redis | `HSET` 覆盖写同一 server_id + `INCR` 原子递增 | 全局有序、数据一致 |
| **第 2 层：Router 去重幂等** | 过滤 4 个 CM 的重复通知 | Router | `notify_version > last_applied` 比较 | 1 次注册仅 1 次 SHM 更新 |
| 第 3 层：SHM 写入幂等 | 单次 SHM 写不产生脏数据 | Router → SHM | 奇偶协议：奇数=写入中，偶数=稳定 | 崩溃后消费者不读脏数据 |
| 第 4 层：SHM 读取幂等 | 消费者读一致性 | 消费者 → SHM | `load(acquire) × 2 + compare`，奇数重试 | 版本稳定才消费 |

### 5.8 服务发现（etcd 模式）

当 `discovery.mode=etcd` 时，控制面由 etcd 承担，CM 与 CM 观察者全链路跳过：

```text
业务实例（EtcdRegistrar，src/common/discovery/etcdregistrar.[h|cpp]）
  LeaseGrant(lease_ttl_sec) → PutIfAbsent(key, InstanceInfo, lease) → LeaseKeepAliveLoop
  宕机：lease 过期 → etcd 自动删除条目（无需显式注销）
  优雅退出：LeaseRevoke 主动摘除
        │  key = <watch_prefix><domain_id>/<server_type>/<instance_id>（前缀默认以 / 结尾，
        │      如 /nimbus/discovery/instances/2/5/0）
        ▼
etcd（权威存储，按 watch_prefix 隔离）
        │
        ▼
Router 侧 EtcdRouteInformer（src/common/discovery/etcdrouteinformer）
  起步 GetPrefix(watch_prefix)：全量快照 → InstanceInfo 解码
  常驻 Watch：增量 PUT/DELETE 事件（支持 fake 事件源便于单测）
        │
        ▼
RouteReconciler（拓扑 × 在线实例 → 路由条目展开）
  - 已定义于 topology.pbtxt 且 etcd 中有在线实例的 → 生成路由条目
  - 仅在 etcd 注册但拓扑未声明 → 忽略（防御性）
  - 仅在拓扑声明但实例下线 → 标记不可达
        │
        ▼
SHM 路由表（奇偶协议写入，消费者乐观锁读取，与 CM 模式一致）
```

关键组件（均位于 `src/common/discovery/`）：

| 组件 | 职责 |
|------|------|
| `EtcdRegistrar` | 业务实例自注册：LeaseGrant → PutIfAbsent → LeaseKeepAliveLoop；异常时自动重挂 |
| `EtcdRouteInformer` | Router 侧事件源：自有线程循环，GetPrefix 全量快照 + Watch 增量事件 → Reconcile → 写 SHM |
| `IEtcdSource` | 抽象事件源接口，生产实现（gRPC 真实 etcd）与测试 Fake 可替换 |
| `RouteReconciler` | 静态拓扑 × 在线实例 → 路由条目展开（etcd 与拓扑取交集） |
| `InstanceInfo` | 实例注册条目结构（domain_id/type/instance_id/name/pod_ip/ready/version），key 编解码 |

`ServiceBase::InitCMTransport()` 读 `discovery_cfg.mode=="etcd"` 时创建 `EtcdRegistrar` 并跳过 CM transport、改读本机 Router SHM 路由表；Router 侧 `etcd_mode_=(mode=="etcd")` 决定走 `EtcdRouteInformer` 还是 `RouterObserver`。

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
    RouterA->>RouterB: framework TcpTransport 转发
    RouterB->>FTB: 解析内层 dst → 同域 SHM
    FTB->>SvcB: SHM 直投 svc_logic_B
    SvcB->>SvcB: OnPackage → Handler.OnMessage → cmd callback
```

### 6.4 服务发现与路由表分发流程

```mermaid
sequenceDiagram
    participant Svc as 业务服务
    participant CM as ClusterManager
    participant Redis
    participant Router as Router(本容器)
    participant Consumer as 消费者(Logic/Scenes等)

    Svc->>CM: FrameworkCMTransport TCP 注册 RouterRegister{server_id, ipc_backend, framework_epoch, domain_id}
    CM->>CM: clients_[server_id] = entry
    CM->>Redis: HSetRouteEntry(server_id, json)
    CM->>Redis: IncrRouteVersion → version=1024
    CM->>Router: NotifyObservers RouteTableChange{version=1024}
    Router->>Router: 版本去重: 1024 > last_applied?
    Router->>Router: ApplyIncrementalUpdate (奇偶协议)
    Router->>Router: last_applied = 1024

    Note over Consumer,Router: 消费者后续查询
    Consumer->>Consumer: RouteLookupByType(server_type)
    Consumer->>Router: 乐观锁读 SHM (v1==v2, 偶数)
    Consumer-->>Consumer: 返回健康实例列表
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
| `router:servers` | **CM 模式下的在线服务注册表 + 健康权威源**（Hash: server_id → JSON）；Router 通过观察者通知 + 全量同步获取；etcd 模式下由 etcd 承担 |
| `router:version` | **CM 模式的全局单调递增版本号**（Int，INCR）；CM 每次注册变更 INCR，Router 用于去重；etcd 模式下版本由 etcd Watch 事件驱动 |
| `payment:order:{order_id}` | **Payment 订单**（Hash，`RedisOrderStore` 写入）：渠道、金额、状态（订单状态机）、回调数据；支持 `order_prefix + key` 定位 |
| `global:state_snapshot:{version}` | **Global 状态周期快照**（Hash，带递增 version 字段用于乐观锁校验）；新 Leader 接管时取最高版本快照 |

### 7.2b 服务发现存储（etcd 模式）

`discovery_cfg.watch_prefix` 为前缀、以 InstanceInfo 序列化为 value 的键值对（`EtcdRegistrar` 注册 / 天然 lease 过期摘除），Router `EtcdRouteInformer` 通过 GetPrefix + Watch 读取；验证（auth）通过 `discovery_cfg.user/password`、TLS 通过 `ca_file/cert_file/key_file` 配置。

### 7.3 共享内存与路由表

- 同机业务消息由 `ipc::framework` 的 `ShmTransport` → `ShmQueueBase` → `ShmQueue<DescriptorRing>` 承载；Push-Pull 端点 `svc_<server_id>`（段名 `fw_d<domain_id>_<service>`），Pub-Sub 端点 `bcast_<domain_id>_<server_type>`（段名 `d<domain_id>_<service>`）；ring 容量与 payload 上限由 `QosConfig` 定义
- 路由表 SHM：`nimbus_route_table_d<domain_id>`（`src/common/cache/routetable.h` 的 `RouteTableShmName(domain_id)`；256 条上限；由各 DomainId Router 创建，同容器业务进程只读；Router 重启时 `open_or_create` 保留既有段，`magic + layout_version` 校验失败才删除重建，已 attach 进程不中断）
- 共享内存池按用途隔离：Push-Pull 池 domain_id `0x80000000 | domain_id`（同域所有 Service 共用一个池），Pub-Sub 池 domain_id `0x40000000 | ServiceId`（段名 `d<domain_id>_<service>`）；同池内容量参数必须一致
- 生产 Docker Compose 设置 `shm_size: 512m`，Battle 容器 `shm_size: 256m`；具体 `ring_capacity` / `max_payload_bytes` / `pool_total_bytes` 取值按 4.6 的池预算算例配置，不得沿用 framework 默认值。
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
| Adapter | `FrameworkTransport` 把 framework 的 `Node / Service / Chunk / ErrorCode` 适配为业务侧 Protobuf 包与 `TransportError` |
| Factory | `MakeFrameworkTransport` / `MakeFrameworkCMTransport` 是唯一构造入口，无 backend 回落分支 |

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

### 8.5 Adapter —— FrameworkTransport 封装 ipc::framework

`FrameworkTransport` 是 framework 与 `ITransport` 之间的 Adapter：持有进程级 `fw::Node`，按 `svc_<server_id>` / `bcast_<domain_id>_<type>` 创建 `Service` 与端点，把 framework 的 `Chunk`、`FrameHeader`、`ErrorCode` 转换为业务侧 Protobuf 包与 `TransportError`。控制面的 `FrameworkCMTransport` 同样以 framework `TcpTransport` 适配 CM 注册/心跳。

RPC 状态机由 adapter 维护：`Sending → Waiting → {Delivered, Failed, Timeout, Canceled}`；`request_id` 进程内单调递增并混入 pid，超时默认 3s，取消与超时均以空回调通知一次，迟到回复直接丢弃。adapter 不向 Handler 暴露任何 framework 类型。

### 8.6 Bridge —— Service（GatewayService / BattleService / LoginService / PaymentService）

`ServiceBase` 作为所有业务 Service 的基类，提供通用基础设施：

- **控制面传输**（`cm_transport_`）：`InitCMTransport()` 在 `discovery.mode=cm` 时创建 `FrameworkCMTransport`（framework `TcpTransport`）负责向 CM 注册与心跳；`discovery.mode=etcd` 时改为创建 `etcd_registrar_`（`EtcdRegistrar` lease 自注册），跳过 CM transport、直读本机 SHM 路由表；
- **SHM 路由表查询**：`RouteLookupByType()` / `RouteLookupLeader()` / `RouteLookupOwner()` 等，只读访问同容器 Router 维护的共享内存路由表；
- **生命周期**：持有 `NodeLifecycle`，注册 Configure / Activate / Quiesce / Drain / Cleanup 钩子，ready 变化由 `EtcdRegistrar::SetReady` 外发（CM 模式为 no-op），`Drain` 以 `InFlightCount()` 判断在途归零。

各业务 Service 继承 `ServiceBase` 后，在自身 `Init()` 中通过 `MakeFrameworkTransport(*this)` 创建数据面 transport 并装配 `IMessageHandler`。Service 层作为 **Bridge**：连接"业务层"和"通信基础设施层"，双方独立演进。

---

## 9. 部署架构

### 9.1 容器化部署结构

| 文件 | 用途 |
|------|------|
| `docker/container/db/redis/docker-compose.yml` | 独立 Redis（3 节点：1 master + 2 slave，生产） |
| `docker/container/db/mysql/docker-compose.yml` | 独立 MySQL（生产） |
| `docker/container/etcd/docker-compose.yml` | **etcd ×3**（发现后端，`discovery.mode=etcd`） |
| `docker/clustermanager/docker-compose.yml` | **ClusterManager ×4**（CM 模式控制面） |
| `docker/global/docker-compose.yml` | **Global ×2 + Router ×2**（domain_id 3，匹配、队列、协调） |
| `docker/login/docker-compose.yml` | **Login ×2 + Router ×2 + DBAgent ×2**（domain_id 1） |
| `docker/server/docker-compose.yml` | **DBAgent×2 + Gateway×2 + Scenes×2 + Logic×2 + Router ×2**（domain_id 2） |
| `docker/battle/docker-compose.yml` | **DBAgent×2 + Battle×2 + Router ×2**（domain_id 4） |
| `docker/payment/docker-compose.yml` | **Payment ×2 + Router ×2 + DBAgent**（domain_id 6，宿主映射 `30061:16001` 作为公网回调入口） |
| `docker/container/haproxy/docker-compose.yml` | HAProxy 前置 |

> 部署模型为「一个容器 = 一台主机（一个 domain_id）」，业务容器各自带 Router、独立 IPC namespace；`NEVER use ipc: host`。生产 binary 由 `docker/builder/` 构建镜像（`NIMBUS_IMAGE`）发布到 GHCR，业务容器以 `command: start_<svc>.sh` 拉起。

### 9.2 启动顺序（生产）

严格按以下顺序启动（`docker/docker-compose-up.sh`）：

1. **Redis → MySQL → etcd**（基础依赖，各自依赖 `healthy` check；etcd 是 etcd 发现后端）
2. **ClusterManager**（CM 模式控制面；etcd 模式下仅保留、发现由 etcd 承担）
3. **Global**（domain_id 3，转发面 Router 先于业务建 SHM 路由表）
4. **Login**（domain_id 1）
5. **Server**（domain_id 2，DBAgent 必须先于 Gateway/Scenes/Logic 启动，避免 SHM Pool 竞争）
6. **Battle**（domain_id 4，DBAgent 同样先启动）
7. **Payment**（domain_id 6，订单/回调）
8. **HAProxy**（最后，前置负载均衡）

> domain_id 0（clustermanager）不部署 Router（`topology.pbtxt` 注释明确）；dbagent 须先于同 domain_id 业务启动，避免 SHM Pool 竞争。

### 9.3 开发 vs 生产

| 维度 | 开发 | 生产 |
|------|------|------|
| 命令 | `bash docker-compose-up.sh` / `docker-compose-down.sh` | `NIMBUS_IMAGE=... sh docker-compose-prod-up.sh` / `sh docker-compose-prod-down.sh` |
| 镜像 | 本地 `build/` 编译 + volume mount 进容器 | `docker pull` GHCR 镜像 |
| 数据库 | server compose 内嵌 Redis + MySQL 容器 | container/db 独立 Redis + MySQL |
| 服务发现 | 默认 CM/本地 | etcd 集群（`discovery.mode=etcd`） |
| HAProxy | ❌ 未启用 | ✅ 启用 |
| shm_size | 512m（server）/ 256m（battle） | 同开发 |

### 9.4 关键部署约束

- 每个 DomainId 对应一个主机部署故障域；同机通信节点共享受限的 IPC namespace，且 `EffectiveDomain` 必须与 domain_id 一致（默认取 domain_id，仅 `NIMBUS_IPC_FRAMEWORK_DOMAIN_ID` 可显式覆盖；跨容器部署必须显式配置唯一 domain_id）。
- `ipc::framework` 的 SHM 仅用于同域进程通信；跨 DomainId 一律经 Router/TCP，不共享 SHM 地址或句柄。
- `/dev/shm` 容量覆盖同 domain_id 共享池预算，并预留 20% 余量；容器和 Pod 的 shm 配置不得低于该值。
- 配置 startup、readiness、liveness 探针；readiness 仅在节点 Active、Service/端点就绪且依赖满足后成功。
- 优雅终止先撤销 ready 并停止接收新请求，再在 deadline 内 drain（`QuiesceIngress` + `InFlightCount`）、关闭 framework Service/端点并撤销服务发现注册。
- `domain_id` 字段标识部署故障域：domain_id=0 为 CM；domain_id=1 为 login；domain_id=2 为 server；domain_id=3 为 global；domain_id=4 为 battle；domain_id=6 为 payment；domain_id=5、7 等用于扩展部署。
- Server ID 编码：`(domain_id << 16) | (type << 8) | instance_id`，不同 DomainId 的实例标识互不冲突。

---

## 10. 节点运行模型与通信契约

NimbusCluster 以节点自治、显式通信契约、发现与数据面分离、托管生命周期和可组合部署为设计原则。节点 API 使用 C++17、Boost.Asio 与 Protobuf；本机共享内存由自研 `ipc::framework` 承载，跨 DomainId 由 framework TCP Router 承载。

### 10.1 分层逻辑

| 层级 | 组件 | 职责与边界 |
|---|---|---|
| 接入层 | HAProxy、Gateway、Login、Payment HTTP | 终止外部 TCP/WebSocket/HTTP，完成认证、连接管理和外部回调；不直接访问业务数据库 |
| 节点运行时层 | `NodeContext`、`NodeLifecycle`、`HealthState` | 管理节点身份、配置、资源、激活/停用、readiness 和有序关闭；不承载业务路由规则 |
| 应用通信层 | `INode`、`ITransport`、`MessageHandler` | 以统一接口表达单播、广播与请求响应；完成 cmd 分发、request_id 匹配、反序列化及业务处理 |
| 本机数据面 | `FrameworkTransport` → `ipc::framework` 的 `ShmTransport / Service / Publisher / Subscriber / BroadcastPublisher / Chunk` | 同域 SHM Push-Pull 直投 `svc_<server_id>`；Pub-Sub 广播 `bcast_<domain_id>_<server_type>` 限本 domain_id |
| 跨 DomainId 数据面 | `TransportSelector`、Router、framework `TcpTransport` | 业务进程 SHM 投本机 Router，Router 转发到目标 DomainId Router；不将 SHM 对象跨机传输 |
| 控制面 | etcd 或 ClusterManager、`FrameworkCMTransport`、`RouteReconciler`、路由快照 | 节点注册、租约/心跳、健康状态、拓扑匹配和路由更新；控制面不进入消息热路径 |
| 数据持久层 | Redis、DBAgent、MySQL | Redis 提供缓存/会话/排行榜；业务通过 DBAgent 访问 MySQL |
| 部署与可观测层 | Docker、Kubernetes、日志/指标/追踪 | 声明 DomainId、服务副本、资源限制、探针、终止期限及六维链路指标 |

### 10.2 节点模型与通信语义

每个可执行服务是一个独立节点，身份由 `service_type + domain_id + instance_id` 唯一确定。节点有稳定逻辑服务名与运行时地址；容器/PID/IP 不作为持久身份。Router 是 DomainId 数据转发节点，ClusterManager 是 CM 发现模式下的控制面节点，其余服务按业务职责运行。

| 语义 | Nimbus 接口与承载 | 交付约束 |
|---|---|---|---|
| 单向业务事件 | `ITransport::Broadcast` / `SendToType` → `bcast_<domain_id>_<type>` Pub-Sub 或 `svc_<server_id>` Push-Pull | 限本 domain_id 广播；不用于需要唯一目标确认的命令；慢订阅者按 ring 容量与背压策略处理 |
| 定向命令/查询 | `ITransport::Send` / `SendToType` / `AsyncRequest` / `AsyncRequestTracked` → `svc_<server_id>`；跨 DomainId 经 Router/TCP envelope | `request_id`、deadline、取消、错误码和幂等键由业务协议/adapter 管理；重复或迟到回复直接丢弃 |
| 长任务 | 由上述请求响应与广播组合实现，无独立传输原语 | 必须提供任务 ID、进度/结果、取消语义和超时；当前战斗/匹配按业务协议实现，不虚构独立消息中间件 |
| 控制信号 | `FrameworkCMTransport` 的注册/ACK/心跳；控制面不进入业务数据热路径 | 注册 ACK 指数退避重试；心跳超时由 `ipc::net` 判定；不把控制消息当作持久事件日志 |

**跨语言接入边界**：Logic / Scenes / Battle 的 gRPC 接口（`battlerpc.proto` 等）是**业务侧入口**，不绕过 `ITransport` 直连内部数据面。外部 Python / Go 调用进入 gRPC Server 后，由对应 Service 的适配层构造 `Package` 并调用 `ITransport::Send` / `AsyncRequestTracked`，后续 SHM / TCP 选路与内部节点完全一致；跨语言调用方不感知 `Chunk` / `QosConfig` / framework 段名，响应由 pending 回调映射回 gRPC 状态。该适配层目前为接口预留、尚未实现，不得在文档中视为已可用的跨语言数据面。

QoS 契约由 `QosConfig`（`ring_capacity` / `wait_policy` / `backpressure` / `max_payload_bytes`）与段头 `RingQos` 共同表达，attach 时逐项比对；`ipc_backend` / `framework_epoch` / `domain_id` 参与能力协商，未知能力拒绝投递。未被 framework 直接支持的策略由 adapter 在配置期校验并实施，不静默降级。

### 10.3 生命周期管理

节点生命周期由自研 `NodeLifecycle`（`src/common/lifecycle/nodelifecycle.h`）管理，状态流固定为：

```text
Unconfigured → Inactive → Active → Finalized
       └──────────────→ ErrorProcessing → Finalized
```

- `Configure`：读取并校验配置、节点身份及链路能力；初始化日志、指标和 framework Node。
- `Activate`：创建 `svc_<server_id>` / `bcast_<domain_id>_<type>` Service 与端点，初始化 Handler 和 Router 路由视图；控制面注册为 not-ready，业务依赖就绪后置 ready 并进入 Active。
- `Deactivate`：先撤销 ready 并停止接收新业务，再在 deadline 内调用 `Drain`（`QuiesceIngress` + `InFlightCount`）等待在途请求归零。
- `Cleanup`：关闭端点和 Service，释放 Node、线程、连接和配置资源；按资源获取逆序回滚，重复调用安全。
- `Shutdown`：撤销 etcd lease 或 CM 注册，完成进程级退出。
- `ErrorProcessing`：记录失败阶段与错误码，按资源获取的逆序回滚；不发布 ready 状态。

`ServiceBase` 注册了 `SetReadyPublisher`（etcd 模式刷新 `EtcdRegistrar::SetReady`，CM 模式 no-op）、`SetDrainHook` 与 `SetQuiesceHook`。`HealthState` 把 Readiness（可接收业务）与 Liveness（event loop 最近 tick 仍在推进）分离；健康探针不以 TCP 端口可连接替代业务 readiness。etcd lease 失效或 CM 心跳超时后，Router 将节点从可用路由集中摘除。

### 10.4 服务发现与交互关系

```mermaid
sequenceDiagram
    participant N as 业务 Node
    participant D as etcd / ClusterManager
    participant R as DomainId Router
    participant I as 本机 framework Service/端点
    participant P as 本机 Publisher
    participant S as 目标 Subscriber
    N->>I: 创建或打开 svc_/bcast_ Service 与端点
    N->>D: 注册身份、backend/epoch/domain_id、not-ready
    N->>N: Activate 并检查传输/业务依赖
    N->>D: 标记 ready
    D-->>R: 注册/健康变更
    R->>R: Reconcile 拓扑与健康实例，更新 SHM 路由快照
    P->>S: 同域 SHM 直投 svc_server_id
    P->>R: 跨域请求改投本机 Router
    R-->>S: framework TCP 转发至目标 DomainId Router/节点
```

framework 的 `MakeServiceId`（FNV-1a 32 位）把逻辑端点名映射为本机 Service；端点按 `svc_<server_id>` / `bcast_<domain_id>_<server_type>` 命名，段名 `fw_d<domain_id>_<service>` / `d<domain_id>_<service>`。这是一种**本机端点约定**，不是全局发现中心；etcd/CM 负责集群节点发现与 DomainId 路由。两种发现域职责不同，不互相替代，也不用于跨 DomainId 网络寻址。

### 10.5 ipc::framework 核心组件与 API 适配

`ipc::framework` 是 `ITransport` 的底层实现，不向业务 Handler 暴露第三方类型。节点内一个 `fw::Node` 持有多个 `Service` 句柄；服务实例按 `ChannelMode` 创建 Push-Pull 的 `Publisher` / `Subscriber` 或 Pub-Sub 的 `BroadcastPublisher` / `BroadcastSubscriber`。共享内存样本由 `Chunk`（RAII 借用句柄）管理，处理结束后释放。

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
- 共享内存池按 **domain_id** 共享、ring 按 service 独立；预算必须满足 `pool_size ≥ Σ(ring_capacity × max_payload × 并发档位)` 并预留 20% 运维余量，"并发档位"定义为 ring 上同时在途 Chunk 数上限（保守取 `ring_capacity`）。容器 tmpfs/共享内存上限不得低于配置总和；4.6 给出了 server（512m）与 battle（256m）容器的具体可行参数组合，**framework 默认值不得直接用于生产**。
- 本机 IPC 性能门槛分两层报告，避免基线定义歧义：
  - **raw ring 微基准**：不含 Protobuf 序列化，仅测 descriptor ring + Chunk 借还；作为 framework 自身开销基线。
  - **端到端基准**：包含同等序列化语义的 Protobuf 编解码，与"同硬件、同等序列化语义的 SHM 直投基线"比较，吞吐下降不超过 5%、P99 延迟恶化不超过 10%。
  目标消息尺寸 128B/1KB/4KB 分别报告吞吐和 P50/P95/P99。首发验收目标为 100K msg/s/进程（128B，至少 1 publisher/1 subscriber），具体服务容量按负载测试结果配置。
- 跨 DomainId TCP 单独设定时延与吞吐基线，不与本机 IPC SLO 混算。性能报告记录 CPU、上下文切换、丢弃/拒绝、池耗尽、队列积压、样本持有时间及恢复时间，并附六维链路指标与 `fw_io_thread_alive` 探活结果。

上述值是开发验收阈值，不是未测量的现状声明。跨域送达为代码级成立，尚无端到端运行时集群验证；部署版本必须随版本化基准报告记录硬件、编译选项、framework 版本、配置和测量结果。

### 10.7 兼容性与版本治理

1. framework 版本、编译器 ABI 和目标平台写入依赖锁定文件；升级需重建全部节点并通过跨进程兼容测试。路由表 `layout_version` 与 SHM 段头 `RingQos` 版本参与布局兼容判断，不匹配即拒绝 attach 或重建段。
2. 业务 envelope 使用 Protobuf wire schema；`request_id`、`deadline`、错误码与幂等键由协议字段承载。共享内存 payload 使用固定 slab 档位，不写入进程私有指针或动态容器。
3. 同一 `svc_<server_id>` / `bcast_<domain_id>_<type>` 端点的收发两端必须兼容通道模式、`max_payload_bytes`、`ring_capacity` 下限与等待策略；不兼容返回 `kQosMismatch`。跨模式误配（一端 Push-Pull、一端 Pub-Sub）仍是已知缺口，不宣称已闭环。
4. 链路级能力协商由 `RouterRegister` 上报 `ipc_backend` / `framework_epoch` / `domain_id`，经 CM 写入 SHM 路由表；`CMRouteResolverAdapter::CanSend()` 校验收发端一致，未知能力拒绝投递。滚动升级期间按能力标签隔离，避免新旧进程共读同一布局。
5. 业务 `ITransport` 接口提供稳定的发送、请求响应和客户端下行入口；节点升级采用停机、资源释放、再启动的顺序，避免不同 IPC 实现并行占用同一通信端点。

### 10.8 部署说明

每个容器显式配置 domain_id（`EffectiveDomain` 默认等于 domain_id，跨容器部署必须显式覆盖）、共享内存/tmpfs 容量、文件权限、节点名、service 上限、ring 深度与 payload 档位。所有需要同域通信的容器必须共享相同 IPC namespace 与一致的 domain_id / 池参数；Kubernetes 使用经过验证的共享 IPC 部署方式并设置 shm volume。跨主机不共享 SHM，必须使用 Router/TCP。部署探针分别映射 Liveness、Readiness 和 startup 状态；终止宽限期覆盖停止接收、drain、关闭 Service 和撤销注册。








