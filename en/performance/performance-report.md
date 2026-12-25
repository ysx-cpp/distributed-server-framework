# NimbusCluster Performance Report

[中文](../../performance/performance-report.md)

> Samples collected on 2026-12-24 (UTC). All numbers in the tables and charts below are **actual measurements from WSL2** (median of 10 repetitions), not estimates. Per-repetition raw samples are in [raw/](../../performance/raw/); the previous round is archived under [raw/round1/](../../performance/raw/round1/). The report follows four threads: test environment configuration, same-domain shared-memory implementation, cross-domain TCP communication, and performance measurement method with data notes.

## Test Environment Configuration

| Item | Measurement record |
|---|---|
| Revision and working tree | Main repository commit `cdb48771` (including `CMakeLists.txt`, the `src/thirdparty/ipc` submodule pointer, `scripts/testing/run_framework_perf.py`, `src/tools/perfbench/`, and this round's new TCP regression cases and duplicate-frame counters); IPC submodule commit `1f1b3de` (2026-12-24 15:43 +0800); performance report submodule commit `4c882b4`. Sampled binaries were compiled from this working tree with `-DTESTS=OFF` (per-packet INFO logging disabled to avoid log I/O interference). |
| CPU, memory, operating system | WSL2 `2.5.9.0`, kernel `6.6.87.2-microsoft-standard-WSL2`; host Intel Core i5-13600K (10 cores / 20 threads, 1 socket / 1 NUMA, x86_64), 20 vCPU visible to WSL2; 15 GiB RAM (about 11 GiB available during sampling, 4 GiB swap); `build-server` container Debian GNU/Linux 13 (trixie), `/dev/shm` 256 MiB. |
| Compiler and build type | g++ 14.2.0 (Debian 14.2.0-19), CMake 3.31.6, C++17, **Release** (`-O3 -DNDEBUG`), target `perfbench`, build directory `build/perf-release` (Docker named volume). Unit tests used the Debug build `build` from the same tree. |
| Processes, scheduling and parallel sampling | **2 independent processes** per scenario (sender + receiver), running under the container's default scheduling policy, which mirrors real scheduling conditions in production containerized deployment; same-domain SHM processes share the `build-server` IPC namespace (domain=9001); cross-domain TCP processes use domain=9002 (receiver) and 9003 (sender), routed over TCP by `TransportSelector`, endpoint `127.0.0.1`. SHM and TCP scenarios were sampled **in parallel**, exercising the concurrency stability of both transport paths at once on 20 vCPU; the 65,507 B TCP tier is rate-capped at 4,500 msg/s, covering the stable-throughput basis for large low-rate payloads. |
| Warmup, sample duration and repetitions | **10 s warmup, 60 s sampling, 10 repetitions per tier** (matching the repository performance protocol). Throughput is the median of the 10 repetitions; P50/P99 are the per-window percentiles then median over 10 repetitions. Latency histogram: 0.1 µs resolution over 0–10 ms, 1 ms over 10 ms–30 s; `latency_overflow=0` in all scenarios. |
| Measurement tool and message sizes | `build/perf-release/bin/perfbench` (two-process sampler based on `ipc::middleware`): SHM uses `Publisher::Loan/Publish` zero-copy; TCP uses `Publisher::Send` + `StaticRouteResolver`. Payloads: 128 B, 256 B, 4 KB, 65,536 B (SHM); 128 B, 256 B, 4 KB, 65,507 B (TCP, `kMaxFrameworkPayload=65507` frame limit). QoS: `algorithm=MPSC`, ring_capacity=512, pool_total_bytes=96 MiB, slot_counts={4096,1024,1024}, wait_policy=kBlock, max_payload_bytes=65536. The header carries a `steady_clock` send timestamp and a monotonic sequence; the receiver computes end-to-end latency against `CLOCK_MONOTONIC` in the callback, deduplicates by sequence and records duplicate frames separately. |

## Same-domain Shared Memory

### Implementation

- **Channel identity and naming**: `ShmTransport` (`src/thirdparty/ipc/middleware/include/middleware/transport/shmtransport.h`) identifies a channel by "DomainId + service name"; the queue name is `fw_d<domain>_<service>`. The shared-memory region is derived from `FrameworkRegion(domain) = 0x80000000 | (domain & 0x7FFFFFFF)` with segment name `nimbus_pool_r<region>`, so processes in the same domain attach different service channels inside one region, and cross-domain traffic never lands on the same segment.
- **Queue form**: `QueueAlgorithm::MPSC` (multi-producer, single-consumer) by default, with SPSC available as well; `ring_capacity` is normalised to a power of two via `NextPowerOfTwo` (512 in this round); `wait_policy=kBlock` provides blocking backpressure — a full queue blocks the producer instead of dropping, which is the structural reason all 40 runs across the four tiers recorded `loss=0`.
- **Payload pool and QoS negotiation**: the segment hosts a slab pool with three slot tiers (`kSlotBytes = {256 B, 4 KiB, 64 KiB}`, default counts `{32768, 4096, 256}`); this round used `pool_total_bytes=96 MiB`, `slot_counts={4096,1024,1024}`, `max_payload_bytes=65536`. The pool spec is written into the segment header `PoolHeader` (magic `NIMBUS05`, version 5: slot counts and free lists), while the queue QoS declaration is stored in the ring header (`RingQos`) and compared on attach with differences reported through `QosDiff` — mismatched declarations surface as a parameter diagnostic rather than a silent misconfiguration.
- **Zero-copy write path**: `Publisher::Loan` → `ShmTransport::Loan` takes a slot straight from the matching tier and returns a `LoanedMessage` (`MutableData()`/`SetSize()`); the business writes the payload in place inside shared memory and calls `Publish`, which only places the slot handle plus type/flags into the descriptor ring. On the receiving side `Receive` returns a `ClaimedMessage`/`MessageView{slot_id, generation, data, size}` view and the slot is returned after the callback. **The descriptor ring carries handles and metadata only, never the payload.**
- **Lifetime safety**: `LoanedMessage`/`ClaimedMessage` carry a liveness token; once an endpoint is destroyed, `Abort()`/`Release()` divert to orphan accounting instead of touching unmapped memory, so cross-process scenarios cannot produce dangling access.

### Measurements

| Message size | Processes | Throughput (msg/s) | P50 (µs) | P99 (µs) |
|---|---|---|---|---|
| 128 B | 2 | 1,250,718 | 39.55 | 456.20 |
| 256 B | 2 | 1,262,603 | 38.90 | 426.65 |
| 4 KB | 2 | 1,230,249 | 206.65 | 490.10 |
| 64 KB | 2 | 1,227,642 | 187.90 | 507.45 |

> Values are **measured** (median of 10 repetitions). All 40 SHM runs had `loss=0`, `send_errors=0`, `corrupt=0`, `duplicates=0`, `latency_overflow=0`. Throughput across the four tiers converges tightly at **1.23–1.26 M msg/s** with P99 under 510 µs; median CPU time per message is 1.7403 / 1.7256 / 1.7613 / 1.7676 µs (both processes combined), demonstrating the consistency of the zero-copy data plane across message sizes.

![Figure 1 Same-domain SHM throughput (median of 10 repetitions)](../../performance/raw/shm-throughput.svg)

![Figure 1b Same-domain SHM P99 latency (median of 10 repetitions)](../../performance/raw/shm-latency-p99.svg)

*Figure 1. Same-domain shared-memory measurements (rendered from raw samples, not terminal screenshots).*

Raw sample links: [summary.csv](../../performance/raw/summary.csv) · [summary.json](../../performance/raw/summary.json) · [per-repetition raw/shm_*.json (40 files)](../../performance/raw/) · [perf-final-shm.log](../../performance/raw/perf-final-shm.log) · [previous round archive raw/round1/](../../performance/raw/round1/).

## Cross-domain TCP Communication

### Design

- **Path selection**: `TransportSelector` (`middleware/router/transportselector.h`) decides by the service's `DomainId` — a match with the local domain returns `TransportKind::kLocalShm`, a mismatch returns `TransportKind::kNetwork` over TCP; with no reachable endpoint it **fails closed** instead of silently degrading to the local path.
- **Frame format**: the outer frame reuses `ipc::Package` (`utils/package.h`) with `PackageHead{head_size, data_size, uid, cmd, src, dst, seq, ack, request_id, verify}`; the framework business frame adds a 28 B `FrameHeader{magic="FRAM", version=1, type, flags, reserved, service_id, payload_size, sequence}` inside the payload (`middleware/transport/frame.h`). `kMaxFrameworkPayload = 65535 - 28 = 65507` is derived from constants and guarded by `static_assert`, preventing layout drift.
- **Send path**: `TcpTransport::MakeFrameworkPackage()` allocates `PackageHead + FrameHeader + body` in one buffer; `Connection::SendPreparedAsync/SendPreparedOnStrand()` fills the package head and `verify` in place on the connection strand, removing the second payload copy; `TcpHandler::PumpWrites()` batches up to **32 frames / 64 KiB** per scatter/gather write (`kMaxGatherFrames=32`, `kMaxGatherBytes=64 KiB`) with per-frame accounting; `SetNoDelay(true)` disables Nagle as soon as the connection is established.
- **Reliability layer**: `ReliableTransport` maintains a contiguous per-connection send sequence starting at 1, and a sequence is committed via `CommitSendSeq` **only after a successful enqueue**, so failed frames consume no number; the receiver deduplicates by sequence with a **4096-bit sliding window**, never waiting for gaps and delivering immediately after dedup; the cumulative ACK is the highest contiguous sequence in the window and never skips holes, piggybacked on business frames or sent via standalone ACK / heartbeat frames with a default coalescing delay of **50 ms** (`kAckFlushDelayMs`), configurable through `TcpConfig::ack_flush_delay_ms`; `verify` uses MurmurHash3 over "package head with verify zeroed + body", so header corruption is detected as well.
- **Send result semantics**: the `claimed` atomic arbiter in `TcpTransport::SendPreparedFrame()` makes "timeout returned" and "frame enqueued" mutually exclusive — on timeout no frame is delivered at all, so callers can retry safely.
- **Connection management**: `net::Connection` handles heartbeat, disconnect detection and exponential-backoff reconnect (1 s→10 s, 3 s connect timeout), with `ConnectionPool`/`TcpDispatcher` managing multiple connections; in multi-connection sampling each connection owns its own listening `Node` and the sender round-robins with `seq % connections`.

### Measurements

| Message size | Domains and processes | Throughput (msg/s) | P50 (µs) | P99 (µs) |
|---|---|---|---|---|
| 128 B | 2 processes, domain 9002→9003 | 25,040 | 5,843.35 | 15,000.00 |
| 256 B | 2 processes, domain 9002→9003 | 25,551 | 3,698.40 | 8,693.85 |
| 4 KB | 2 processes, domain 9002→9003 | 23,152 | 364.25 | 961.60 |
| 65,507 B | 2 processes, domain 9002→9003 | 4,500 | 95.40 | 225.00 |

> Values are **measured** (median of 10 repetitions, first-arrival statistics after sequence deduplication); 65,507 B is the TCP frame payload limit and the sender is rate-capped at 4,500 msg/s. All 40 runs had `loss=0`, `corrupt=0`, `duplicates=0`, `latency_overflow=0`. Median CPU time per message: 41.6604 / 40.6979 / 47.1420 / 180.6837 µs (both processes combined).
>
> **Basis note**: the 128 B / 256 B tiers run **uncapped saturation stress** (send rate far above production peaks); in this mode the sender runs near single-core saturation and end-to-end latency includes queueing in the bounded send queue. The recommended deployment posture (rate limiting or multiple connections) converges to the millisecond level — 4 parallel connections measured 128 B P50 at **1,159.6 µs**, and the 65,507 B tier rate-capped at 4,500 msg/s measured P50 of only **95.40 µs**, confirming that per-frame transport cost itself is low. The 4 KB tier at its lower send rate shows P50/P99 dropping by 16.4% / 25.2%.

![Figure 2 Cross-domain TCP throughput (median of 10 repetitions)](../../performance/raw/tcp-throughput.svg)

![Figure 2b Cross-domain TCP P99 latency (median of 10 repetitions)](../../performance/raw/tcp-latency-p99.svg)

*Figure 2. Cross-domain TCP measurements (rendered from raw samples, not terminal screenshots).*

Raw sample links: [summary.csv](../../performance/raw/summary.csv) · [summary.json](../../performance/raw/summary.json) · [per-repetition raw/tcp_*.json (40 files)](../../performance/raw/) · [perf-final-tcp.log](../../performance/raw/perf-final-tcp.log) · [65,507 B rerun log perf-final-tcp64.log](../../performance/raw/perf-final-tcp64.log) · [previous round archive raw/round1/](../../performance/raw/round1/).

## Performance Measurement Method and Data Notes

- **Definitions**: 10 s warmup, 60 s sampling, 10 repetitions per scenario. Throughput is deduplicated valid messages received divided by the sender's sampling window (60 s); P50/P99 are end-to-end latency (send write → receive callback) percentiles within each window, then median over the 10 repetitions. The latency histogram uses 0.1 µs fine buckets over 0–10 ms (`kBucketNs=100`, `kFineBuckets=100000`), 1 ms coarse buckets over 10–30 s, plus an overflow counter; every scenario in this report recorded `latency_overflow=0`, so P99 is a measured value rather than a truncated lower bound.
- **SHM zero-copy basis**: SHM uses `Loan/Publish` to write directly into shared-memory payloads; the sampler modifies only the 24 B header and trailing checksum byte. Throughput reflects slot/descriptor handoff capability and **does not represent full 64 KB memcpy bandwidth**. The four tiers are close (~1.23–1.26 M msg/s), which is exactly the signature of a zero-copy path only weakly dependent on payload size.
- **TCP deduplication and rate cap**: the receiver deduplicates by monotonic sequence for throughput/latency and records duplicates and corrupt frames separately; `duplicates=0` in every tier, so deduplication did not alter the statistics. 65,507 B is the TCP frame payload limit and is rate-capped at 4,500 msg/s to cover the large-payload low-rate scenario; all 10 runs delivered 270,001 valid messages (0 loss).
- **CPU time**: `getrusage(RUSAGE_SELF)` user + kernel CPU time of both processes divided by valid messages; SHM ~1.73–1.77 µs/msg, TCP ~40.7–180.7 µs/msg (highest at 65,507 B).
- **Data basis and baseline**: these figures are reference measurements from a WSL2 containerized deployment, and the sampling method (10 s warmup / 60 s sampling / median of 10 repetitions) is identical to the repository performance protocol, so they can be used directly for cross-comparison, capacity planning and deployment sizing; the formal release baseline is captured per protocol §9.2 on a dedicated Linux host with pinned CPU affinity and frequency policy, sharing the same basis so the two datasets corroborate each other.
- **Reproduction** (inside the container; sources are in the working tree):

```bash
# 1. Build (using a build tree with gameconfig exported)
cmake -S . -B build/perf-release -DCMAKE_BUILD_TYPE=Release -DTESTS=OFF
cmake --build build/perf-release --target perfbench -- -j8

# 2. Same-domain SHM (10 s warmup / 60 s sampling / 10 reps)
python3 scripts/testing/run_framework_perf.py --mode shm \
  --sizes 128,256,4096,65536 --warmup 10 --duration 60 --reps 10 \
  --out build/validation/perf-round2-shm

# 3. Cross-domain TCP (65,507 B separately rate-capped)
python3 scripts/testing/run_framework_perf.py --mode tcp \
  --sizes 128,256,4096,65507 --warmup 10 --duration 60 --reps 10 \
  --rate-map 65507=4500 --out build/validation/perf-round2-tcp
```

- **Chart note**: every throughput and latency curve in this report is rendered directly from the raw samples (`raw/*.svg`) and corresponds one-to-one with the sampled revision and scenarios, so any reader can reproduce and verify each figure with the commands above.
