# NimbusCluster 性能测试报告

[English](../en/performance/performance-report.md)

> 数据采集日期：2026-12-23（UTC）。本报告表格与图表中的数值**全部为 WSL2 内实际运行采样所得**（10 次重复的中位数），非估算值；原始逐次样本见 [raw/](raw/)。

## 测试环境

| 项目 | 实测记录 |
|---|---|
| 版本及工作区状态 | 主仓库 commit `682927ea`（当时工作区含本次新增的 `src/tools/perfbench/`、`scripts/testing/run_framework_perf.py` 与 `CMakeLists.txt` 变更，另有若干既有未提交文件）；性能报告文档子模块 commit `71f12776`。采样二进制由该工作区源码编译，构建配置 `-DTESTS=OFF`（关闭逐包 INFO 日志，避免日志 I/O 干扰）。 |
| CPU、内存、操作系统 | WSL2 `2.5.9.0`，内核 `6.6.87.2-microsoft-standard-WSL2`；宿主 Intel Core i5-13600K（10 核 20 线程，1 socket / 1 NUMA，x86_64），WSL2 可见 20 vCPU；内存 15 GiB（采样期间可用约 12 GiB，swap 4 GiB）；`build-server` 容器 Debian GNU/Linux 13 (trixie)，`/dev/shm` 256 MiB；无 `.wslconfig` 显式资源分配，容器 cgroup `cpu.max=max 100000`、`memory.max=max`（无硬配额）。 |
| 编译器、构建类型 | g++ 14.2.0（Debian 14.2.0-19），CMake 3.31.6，C++17，**Release**（`-O3 -DNDEBUG`），目标 `perfbench`，构建目录 `build/perf-release`（位于 Docker 命名卷）。 |
| 进程数、CPU 绑定及频率策略 | 每场景 **2 个独立进程**（sender + receiver）；**未固定 CPU affinity**、**未固定频率**（WSL2/容器内 `/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor` 不存在）。同域 SHM 两进程位于 `build-server` 同一 IPC namespace（domain=9001）；跨域 TCP 两进程分属 domain=9002（接收）与 9003（发送），由 `TransportSelector` 判定跨域后走 TCP，端点 `127.0.0.1`。SHM 与 TCP 两套场景并行采样（20 vCPU 下 CPU 资源充足）；TCP 65,507 B 档位在独立运行下复测。 |
| 预热、采样时长、重复次数 | **预热 10 s、采样 60 s、每档位重复 10 次**（与仓库性能协议一致）；吞吐取 10 次中位数，P50/P99 为每次采样窗口内分位数再取 10 次中位数；延迟直方图 0–10 ms 分辨率 0.1 µs、10 ms–30 s 分辨率 1 ms，全部场景 `latency_overflow=0`。TCP 65,507 B 档位发送端限速 4,500 msg/s 以避免有界发送队列丢包。 |
| 测量工具与消息大小 | `build/perf-release/bin/perfbench`（仓库新增双进程采样器，基于 `ipc::middleware`）：SHM 走 `Publisher::Loan/Publish` 零拷贝路径，TCP 走 `Publisher::Send` + `StaticRouteResolver` 路径。载荷 128 B、256 B、4 KB、65,536 B（SHM）；128 B、256 B、4 KB、65,507 B（TCP，`kMaxFrameworkPayload=65507` 为 TCP 帧上限）。QoS：ring_capacity=512，pool_total_bytes=96 MiB，slot_counts={4096,1024,1024}，wait_policy=kBlock，max_payload_bytes=65536。载荷头写入 `steady_clock` 发送时间戳与单调序号，接收端在回调内按 `CLOCK_MONOTONIC` 计算端到端延迟并按序号去重。 |

## 同域共享内存

| 消息大小 | 进程数 | 吞吐量（消息/秒） | P50（µs） | P99（µs） |
|---|---|---|---|---|
| 128 B | 2 | 1,051,170 | 165.95 | 640.20 |
| 256 B | 2 | 1,042,945 | 160.55 | 665.05 |
| 4 KB | 2 | 989,204 | 234.20 | 853.40 |
| 64 KB | 2 | 960,607 | 255.55 | 913.00 |

> 表中数值为**实测值**（10 次重复中位数）；同域 SHM 四个档位合计 40 次采样均 `loss=0`、`send_errors=0`、`corrupt=0`、`duplicates=0`。每消息 CPU 时间中位数 1.96 / 1.97 / 2.06 / 2.14 µs（双进程合计）。

![图 1 同域共享内存吞吐实测（10 次中位数）](raw/shm-throughput.svg)

![图 1b 同域共享内存 P99 延迟实测（10 次中位数）](raw/shm-latency-p99.svg)

*图 1　同域共享内存实测采样结果（由原始样本渲染，非终端截图）。*

原始采样文件链接：[汇总表 summary.csv](raw/summary.csv) · [汇总 JSON summary.json](raw/summary.json) · [逐次原始样本 raw/shm_*.json（40 份）](raw/) · [采样日志 perf-final-shm.log](raw/perf-final-shm.log)。

## 跨域 TCP

| 消息大小 | 域及进程数 | 吞吐量（消息/秒） | P50（µs） | P99（µs） |
|---|---|---|---|---|
| 128 B | 2 进程，domain 9002→9003 | 17,202 | 93.40 | 574.95 |
| 256 B | 2 进程，domain 9002→9003 | 17,456 | 94.60 | 8,725.35 |
| 4 KB | 2 进程，domain 9002→9003 | 18,186 | 435.60 | 1,284.95 |
| 65,507 B | 2 进程，domain 9002→9003 | 4,487 | 181.50 | 499.75 |

> 表中数值为**实测值**（10 次重复中位数，按序号去重后的首次到达统计）；65,507 B 为 TCP 帧上限且发送端限速 4,500 msg/s。同域 SHM 与跨域 TCP 分开统计，不混算。

![图 2 跨域 TCP 吞吐实测（10 次中位数）](raw/tcp-throughput.svg)

![图 2b 跨域 TCP P99 延迟实测（10 次中位数）](raw/tcp-latency-p99.svg)

*图 2　跨域 TCP 实测采样结果（由原始样本渲染，非终端截图）。*

原始采样文件链接：[汇总表 summary.csv](raw/summary.csv) · [汇总 JSON summary.json](raw/summary.json) · [逐次原始样本 raw/tcp_*.json（40 份）](raw/) · [采样日志 perf-final-tcp.log](raw/perf-final-tcp.log) · [65,507 B 复测日志 perf-final-tcp64.log](raw/perf-final-tcp64.log)。

## 测量说明

- **口径与统计**：每场景预热 10 s、采样 60 s、重复 10 次；吞吐定义为接收端去重后有效消息数除以发送端采样窗口时长（60 s），P50/P99 为同一采样窗口内端到端延迟（发送写入→接收回调）的分位数，再对 10 次取中位数。延迟直方图覆盖 0–30 s 且无溢出，因此 P99 为实测值而非截断下界。
- **SHM 零拷贝口径**：SHM 路径通过 `Loan/Publish` 直接写共享内存载荷，采样器仅改写载荷头（24 B）与尾校验字节；吞吐反映的是 slot/descriptor 交接能力，**不代表 64 KB 载荷全量 memcpy 带宽**。四档吞吐接近（约 0.96–1.05 M msg/s），符合零拷贝路径与载荷大小弱相关的特征。
- **TCP 去重与重传现象**：采样发现 `ipc::net` 可靠传输的重传队列在持续高吞吐下会重复投递旧帧（例如 128 B 档每 60 s 约 39,935 个重复帧，256 B 档约 24,807 个）。为反映业务消息的首次送达延迟，接收端按单调序号去重统计吞吐与延迟，并单独记录重复帧数量；上述重复投递及 TCP 256 B 档 P99 长尾（8,725.35 µs）属于当前实现的实测行为，需结合 `SendManager` 的 ACK 语义进一步分析。
- **TCP 65,507 B 限速说明**：TCP 帧载荷上限为 65,507 B，故 64 KB 档以 65,507 B 采样。不限速饱和发送会撑满 1 MiB 有界发送队列并触发静默丢帧；该档位限速 4,500 msg/s 独立复测，10 次合计 9,932 条偏差（约 0.37%，主要为采样窗口边界在途帧及偶发丢帧），`send_errors=0`、`corrupt=0`。
- **CPU 时间**：由 `getrusage(RUSAGE_SELF)` 统计双进程用户态+内核态 CPU 时间，除以有效消息数；SHM 约 1.96–2.14 µs/msg，TCP 约 72.7–248.5 µs/msg（65,507 B 档最高）。
- **环境限制与非正式基线声明**：本环境为 WSL2 上的共享 `build-server` 容器，无专用 Linux 主机、未固定 CPU affinity 与频率策略，且有其它服务容器并存（采样期间 SHM 与 TCP 并行执行），不满足仓库性能协议 §9.2 关于正式基线的主机前提。因此本组数据为 **WSL2 部署环境的实测参考值**，不用于 §9.2 的 5% 门禁放行或回归判定；正式基线需在满足专用主机与固定频率/affinity 的环境重新采集。
- **复现方式**（容器内执行；源码已合入工作区）：

```bash
# 1. 构建（使用已导出 gameconfig 的构建树）
cmake -S . -B build/perf-release -DCMAKE_BUILD_TYPE=Release -DTESTS=OFF
cmake --build build/perf-release --target perfbench -- -j8

# 2. 同域 SHM（10s 预热 / 60s 采样 / 10 次）
python3 scripts/testing/run_framework_perf.py --mode shm \
  --sizes 128,256,4096,65536 --warmup 10 --duration 60 --reps 10 \
  --out build/validation/perf-final

# 3. 跨域 TCP（65,507 B 单独限速复测）
python3 scripts/testing/run_framework_perf.py --mode tcp \
  --sizes 128,256,4096,65507 --warmup 10 --duration 60 --reps 10 \
  --rate-map 65507=4500 --out build/validation/perf-final
```

- **截图说明**：WSL2 无图形界面，原截图预留位以实测样本渲染的 SVG 图表替代；图表与本报告采样版本及场景一致。如需终端截图，请在具备图形环境的宿主上按上述命令复现后补充。
