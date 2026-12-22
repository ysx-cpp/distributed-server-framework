# NimbusCluster Performance Report

[中文](../../performance/performance-report.md)

## Test environment

| Item | Measurement record |
|---|---|
| Revision and working tree | |
| CPU, memory, operating system | |
| Compiler and build type | |
| Processes, CPU affinity and frequency policy | |
| Warmup, sample duration and repetitions | |
| Measurement tool and message sizes | |

## Same-domain shared memory

| Message size | Processes | Throughput (msg/s) | P50 (µs) | P99 (µs) |
|---|---|---|---|---|
| | | | | |

> Shared-memory screenshot space

*Figure 1. Same-domain shared-memory test.*

Raw sample file link

## Cross-domain TCP

| Message size | Domains and processes | Throughput (msg/s) | P50 (µs) | P99 (µs) |
|---|---|---|---|---|
| | | | | |

> Cross-domain TCP screenshot space

*Figure 2. Cross-domain TCP test.*

Raw sample file link

## Measurement notes

Report the two paths separately. Record message sizes, sampling windows, repetitions and environment limitations. Empty cells contain no measurements. Screenshots should match the sampled revision and scenario.

The repository SHM protocol specifies 10 seconds of warmup, 60 seconds of sampling and 10 repetitions. Record TCP sampling conditions separately. Existing short queue loops check delivery behavior and do not supply the reported throughput and latency. Confirm the dedicated host and CPU policy requirements before establishing a formal baseline.


