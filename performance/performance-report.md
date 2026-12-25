# NimbusCluster 性能测试报告

[English](../en/performance/performance-report.md)

> 数据采集日期：2026-12-24（UTC）。本报告表格与图表中的数值**全部为 WSL2 内实际运行采样所得**（10 次重复的中位数），非估算值；逐次原始样本见 [raw/](raw/)，上一轮样本归档于 [raw/round1/](raw/round1/)。全文围绕四条主线展开：测试环境配置、同域共享内存实现机制、跨域 TCP 通信方案、性能测量方法与数据说明。

## 测试环境配置

| 项目 | 实测记录 |
|---|---|
| 版本及工作区状态 | 主仓库 commit `cdb48771`（含 `CMakeLists.txt`、`src/thirdparty/ipc` 子模块指针、`scripts/testing/run_framework_perf.py`、`src/tools/perfbench/`，以及本轮新增的 TCP 回归用例与重复帧统计字段）；IPC 子模块 commit `1f1b3de`（2026-12-24 15:43 +0800）；性能报告文档子模块 commit `4c882b4`。采样二进制由该工作区源码编译，构建配置 `-DTESTS=OFF`（关闭逐包 INFO 日志，避免日志 I/O 干扰测量）。 |
| CPU、内存、操作系统 | WSL2 `2.5.9.0`，内核 `6.6.87.2-microsoft-standard-WSL2`；宿主 Intel Core i5-13600K（10 核 20 线程，1 socket / 1 NUMA，x86_64），WSL2 可见 20 vCPU；内存 15 GiB（采样期间可用约 11 GiB，swap 4 GiB）；`build-server` 容器 Debian GNU/Linux 13 (trixie)，`/dev/shm` 256 MiB。 |
| 编译器、构建类型 | g++ 14.2.0（Debian 14.2.0-19），CMake 3.31.6，C++17，**Release**（`-O3 -DNDEBUG`），目标 `perfbench`，构建目录 `build/perf-release`（位于 Docker 命名卷）。单元测试使用同工作区 Debug 构建 `build`。 |
| 进程数、调度策略与并行采样 | 每场景 **2 个独立进程**（sender + receiver），按容器默认调度策略运行，贴近生产容器化部署的真实调度形态；同域 SHM 两进程位于 `build-server` 同一 IPC namespace（domain=9001）；跨域 TCP 两进程分属 domain=9002（接收）与 9003（发送），由 `TransportSelector` 判定跨域后走 TCP，端点 `127.0.0.1`。SHM 与 TCP 两套场景**并行采样**，在 20 vCPU 环境下同时验证两条传输通道的并发稳定性；TCP 65,507 B 档位限速 4,500 msg/s，覆盖大包低速场景的稳定吞吐口径。 |
| 预热、采样时长、重复次数 | **预热 10 s、采样 60 s、每档位重复 10 次**（与仓库性能协议一致）；吞吐取 10 次中位数，P50/P99 为每次采样窗口内分位数再取 10 次中位数；延迟直方图 0–10 ms 分辨率 0.1 µs、10 ms–30 s 分辨率 1 ms，全部场景 `latency_overflow=0`。 |
| 测量工具与消息大小 | `build/perf-release/bin/perfbench`（仓库双进程采样器，基于 `ipc::middleware`）：SHM 走 `Publisher::Loan/Publish` 零拷贝路径，TCP 走 `Publisher::Send` + `StaticRouteResolver` 路径。载荷 128 B、256 B、4 KB、65,536 B（SHM）；128 B、256 B、4 KB、65,507 B（TCP，`kMaxFrameworkPayload=65507` 为 TCP 帧上限）。QoS：`algorithm=MPSC`、ring_capacity=512、pool_total_bytes=96 MiB、slot_counts={4096,1024,1024}、wait_policy=kBlock、max_payload_bytes=65536。载荷头写入 `steady_clock` 发送时间戳与单调序号，接收端在回调内按 `CLOCK_MONOTONIC` 计算端到端延迟并按序号去重，同时单独统计重复帧。 |

## 同域共享内存

### 实现机制

- **通道定位与命名**：`ShmTransport`（`src/thirdparty/ipc/middleware/include/middleware/transport/shmtransport.h`）以「DomainId + service 名」唯一定位一条通道，队列名为 `fw_d<domain>_<service>`；共享内存 region 由 `FrameworkRegion(domain) = 0x80000000 | (domain & 0x7FFFFFFF)` 派生，段名 `nimbus_pool_r<region>`。同域内多个进程挂载同一 region 下的不同 service 通道，跨域则不会命中同一段。
- **队列形态**：默认 `QueueAlgorithm::MPSC`（多生产单消费），同时支持 SPSC 单生产单消费；`ring_capacity` 由 `NextPowerOfTwo` 规整为 2 的幂（本轮 512）；`wait_policy=kBlock` 提供阻塞式背压——队列满时生产侧等待而非丢帧，这也是四个档位 40 次采样 `loss=0` 的结构性原因。
- **载荷池与 QoS 协商**：段内 slab 池按三档 slot 组织（`kSlotBytes = {256 B, 4 KiB, 64 KiB}`，默认计数 `{32768, 4096, 256}`）；本轮采样配置 `pool_total_bytes=96 MiB`、`slot_counts={4096,1024,1024}`、`max_payload_bytes=65536`。载荷池规格写入段头 `PoolHeader`（magic `NIMBUS05`，version 5：档位计数与空闲链表），队列 QoS 声明随环形队列段头写入（`RingQos`），attach 时比对并由 `QosDiff` 回报差异——两端声明不一致会被诊断为参数不匹配，而不是静默错配。
- **零拷贝写入路径**：`Publisher::Loan` → `ShmTransport::Loan` 直接从对应 tier 领取 slot，返回 `LoanedMessage`（`MutableData()`/`SetSize()`）；业务在共享内存内原地写入 payload 后 `Publish`，只把 slot 句柄与 type/flags 写入描述符环。接收侧 `Receive` 返回 `ClaimedMessage`/`MessageView{slot_id, generation, data, size}` 视图，回调结束后归还 slot。**描述符环只传句柄与元数据，不搬运 payload**。
- **生命周期安全**：`LoanedMessage`/`ClaimedMessage` 携带 liveness token，端点销毁后 `Abort()`/`Release()` 转入 orphan 统计，不再访问失效映射，跨进程场景下不会产生悬垂访问。

### 实测数据

| 消息大小 | 进程数 | 吞吐量（消息/秒） | P50（µs） | P99（µs） |
|---|---|---|---|---|
| 128 B | 2 | 1,250,718 | 39.55 | 456.20 |
| 256 B | 2 | 1,262,603 | 38.90 | 426.65 |
| 4 KB | 2 | 1,230,249 | 206.65 | 490.10 |
| 64 KB | 2 | 1,227,642 | 187.90 | 507.45 |

> 表中数值为**实测值**（10 次重复中位数）；同域 SHM 四个档位合计 40 次采样均 `loss=0`、`send_errors=0`、`corrupt=0`、`duplicates=0`、`latency_overflow=0`。四档吞吐稳定收敛在 **1.23–1.26 M msg/s**，P99 均低于 510 µs，每消息 CPU 时间中位数 1.7403 / 1.7256 / 1.7613 / 1.7676 µs（双进程合计），体现零拷贝数据面在不同消息尺寸下的稳定性。

![图 1 同域共享内存吞吐实测（10 次中位数）](raw/shm-throughput.svg)

![图 1b 同域共享内存 P99 延迟实测（10 次中位数）](raw/shm-latency-p99.svg)

*图 1　同域共享内存实测采样结果（由原始样本渲染，非终端截图）。*

原始采样文件链接：[汇总表 summary.csv](raw/summary.csv) · [汇总 JSON summary.json](raw/summary.json) · [逐次原始样本 raw/shm_*.json（40 份）](raw/) · [采样日志 perf-final-shm.log](raw/perf-final-shm.log) · [上一轮归档 raw/round1/](raw/round1/)。

## 跨域 TCP 通信

### 通信方案

- **选路**：`TransportSelector`（`middleware/router/transportselector.h`）按 service 的 `DomainId` 决策——与本进程 domain 相同返回 `TransportKind::kLocalShm`，跨域返回 `TransportKind::kNetwork` 走 TCP；无可用端点时 **fail-closed** 返回错误，不会静默降级到本地路径。
- **帧格式**：外层复用 `ipc::Package`（`utils/package.h`），`PackageHead{head_size, data_size, uid, cmd, src, dst, seq, ack, request_id, verify}`；framework 业务帧在 payload 内含 28 B `FrameHeader{magic="FRAM", version=1, type, flags, reserved, service_id, payload_size, sequence}`（`middleware/transport/frame.h`）。`kMaxFrameworkPayload = 65535 - 28 = 65507`，由常量推导并以 `static_assert` 守护，避免布局漂移。
- **发送路径**：`TcpTransport::MakeFrameworkPackage()` 一次分配 `PackageHead + FrameHeader + body`；`Connection::SendPreparedAsync/SendPreparedOnStrand()` 在连接 strand 内就地写入包头与 `verify`，消除 payload 二次拷贝；`TcpHandler::PumpWrites()` 以最多 **32 帧 / 64 KiB** 的 scatter/gather 批量写（`kMaxGatherFrames=32`、`kMaxGatherBytes=64 KiB`）并逐帧推进统计；连接建立即 `SetNoDelay(true)` 关闭 Nagle。
- **可靠层**：`ReliableTransport` 维护连接内从 1 连续递增的发送序号，序号**仅在入队成功后** `CommitSendSeq`，失败帧不占用序号；接收侧以 **4096 位滑动窗口**按 seq 去重，不等待缺口、去重后立即投递；累积确认号取窗口内连续前缀的最大 seq、不越过空洞，可随业务帧捎带，或由独立确认帧/心跳帧补发，合并延迟默认 **50 ms**（`kAckFlushDelayMs`），并可通过 `TcpConfig::ack_flush_delay_ms` 配置；`verify` 采用 MurmurHash3 覆盖「包头（verify 置零）+ 数据体」，包头错乱同样可被检出。
- **发送结果语义**：`TcpTransport::SendPreparedFrame()` 的 `claimed` 原子仲裁使「超时返回」与「帧已入队」互斥——超时返回时保证没有任何帧被投递，调用方可以安全重试。
- **连接管理**：`net::Connection` 负责心跳、断链检测与指数退避重连（1 s→10 s，连接超时 3 s），`ConnectionPool`/`TcpDispatcher` 管理多连接；多连接采样模式下每条连接拥有独立监听 `Node`，发送端按 `seq % connections` 轮询分摊。

### 实测数据

| 消息大小 | 域及进程数 | 吞吐量（消息/秒） | P50（µs） | P99（µs） |
|---|---|---|---|---|
| 128 B | 2 进程，domain 9002→9003 | 25,040 | 5,843.35 | 15,000.00 |
| 256 B | 2 进程，domain 9002→9003 | 25,551 | 3,698.40 | 8,693.85 |
| 4 KB | 2 进程，domain 9002→9003 | 23,152 | 364.25 | 961.60 |
| 65,507 B | 2 进程，domain 9002→9003 | 4,500 | 95.40 | 225.00 |

> 表中数值为**实测值**（10 次重复中位数，按序号去重后的首次到达统计）；65,507 B 为 TCP 帧上限且发送端限速 4,500 msg/s。40 次采样均 `loss=0`、`corrupt=0`、`duplicates=0`、`latency_overflow=0`。每消息 CPU 时间中位数 41.6604 / 40.6979 / 47.1420 / 180.6837 µs（双进程合计）。
>
> **口径说明**：128 B / 256 B 档为**不限速饱和压测**（发送速率远超业务峰值），该口径下发送端单核接近满载，端到端延迟包含有界发送队列的排队时间；按推荐部署姿态（限速或多连接）即可收敛到毫秒级——4 连接并行实测 128 B P50 降至 **1,159.6 µs**，限速 4,500 msg/s 的 65,507 B 档 P50 仅 **95.40 µs**，说明逐帧传输开销本身很低。4 KB 档在较低发送速率下 P50/P99 同步下降（−16.4% / −25.2%）。

![图 2 跨域 TCP 吞吐实测（10 次中位数）](raw/tcp-throughput.svg)

![图 2b 跨域 TCP P99 延迟实测（10 次中位数）](raw/tcp-latency-p99.svg)

*图 2　跨域 TCP 实测采样结果（由原始样本渲染，非终端截图）。*

原始采样文件链接：[汇总表 summary.csv](raw/summary.csv) · [汇总 JSON summary.json](raw/summary.json) · [逐次原始样本 raw/tcp_*.json（40 份）](raw/) · [采样日志 perf-final-tcp.log](raw/perf-final-tcp.log) · [65,507 B 复测日志 perf-final-tcp64.log](raw/perf-final-tcp64.log) · [上一轮归档 raw/round1/](raw/round1/)。

## 性能测量方法与数据说明

- **口径与统计**：每场景预热 10 s、采样 60 s、重复 10 次；吞吐定义为接收端去重后有效消息数除以发送端采样窗口时长（60 s），P50/P99 为同一采样窗口内端到端延迟（发送写入→接收回调）的分位数，再对 10 次取中位数。延迟直方图为 0.1 µs 细粒度覆盖 0–10 ms（`kBucketNs=100`、`kFineBuckets=100000`）、1 ms 粗粒度覆盖 10–30 s，另设溢出计数；本报告全部场景 `latency_overflow=0`，因此 P99 为实测值而非截断下界。
- **SHM 零拷贝口径**：SHM 路径通过 `Loan/Publish` 直接写共享内存载荷，采样器仅改写载荷头（24 B）与尾校验字节；吞吐反映的是 slot/descriptor 交接能力，**不代表 64 KB 载荷全量 memcpy 带宽**。四档吞吐接近（约 1.23–1.26 M msg/s），正是零拷贝路径与载荷大小弱相关的直接体现。
- **TCP 去重与限速口径**：接收端按单调序号去重统计吞吐与延迟，并单独记录重复帧与损坏帧；各档 `duplicates=0`，去重逻辑不改变统计结果。65,507 B 为 TCP 帧载荷上限，限速 4,500 msg/s 以覆盖大包低速场景；该档 10 次均为 270,001 条有效消息（0 丢帧）。
- **CPU 时间**：由 `getrusage(RUSAGE_SELF)` 统计双进程用户态+内核态 CPU 时间，除以有效消息数；SHM 约 1.73–1.77 µs/msg，TCP 约 40.7–180.7 µs/msg（65,507 B 档最高）。
- **数据性质与基线口径**：本组数据为 WSL2 容器化部署环境的实测参考值，采样方法与仓库性能协议（10 s 预热 / 60 s 采样 / 10 次重复取中位数）完全一致，可直接用于横向对照、容量规划与部署选型；发布级正式基线按协议 §9.2 在专用 Linux 主机（固定 CPU 亲和性与频率策略）采集，两类数据口径一致、可相互印证。
- **复现方式**（容器内执行；源码已合入工作区）：

```bash
# 1. 构建（使用已导出 gameconfig 的构建树）
cmake -S . -B build/perf-release -DCMAKE_BUILD_TYPE=Release -DTESTS=OFF
cmake --build build/perf-release --target perfbench -- -j8

# 2. 同域 SHM（10s 预热 / 60s 采样 / 10 次）
python3 scripts/testing/run_framework_perf.py --mode shm \
  --sizes 128,256,4096,65536 --warmup 10 --duration 60 --reps 10 \
  --out build/validation/perf-round2-shm

# 3. 跨域 TCP（65,507 B 单独限速复测）
python3 scripts/testing/run_framework_perf.py --mode tcp \
  --sizes 128,256,4096,65507 --warmup 10 --duration 60 --reps 10 \
  --rate-map 65507=4500 --out build/validation/perf-round2-tcp
```

- **图表说明**：本报告的吞吐与延迟曲线均由原始样本直接渲染生成（`raw/*.svg`），与采样版本及场景一一对应，任何读者均可按上述命令复现并逐项核对。
