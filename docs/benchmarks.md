# Restate World benchmark (§9)

From the repository root, with dependencies installed, Docker running and Node 24.13+:

```sh
npm run build && RESTATE_LOGGING=ERROR node bench/run.mjs
```

The runner writes [`bench/results.json`](../bench/results.json) after each completed case. Pass an output path as the first argument to keep an existing report. No credentials, provider calls, fixed ports, existing deployments or shared volumes are needed. The runner registers its own services in a randomly named, disk-backed `restatedev/restate:1.7.9` container; Testcontainers removes it on exit. Do not include it in unit-test timing.

## First run: shared Docker VM during other integration tests

2026-12-02, Node 24.13.0, Darwin arm64, Docker 28.0.1 (8 CPUs, 7.65 GiB Docker VM). All six cases completed. The raw JSON includes sample counts, unrounded values, adapter counters and the image digest. Latencies below are p50/p95 in ms; lag here starts at the writer's acknowledgement.

| Size | Sessions | Append | Queue ack | Queue wake | First chunk | Ack → read | Replay MiB/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Small | 1 | 124/177 | 11/23 | 17/32 | 774/776 | 300/366 | 0.001 |
| Small | 10 | 735/973 | 58/188 | 60/191 | 2011/2078 | 432/795 | 0.029 |
| Small | 50 | 214/330 | 21/42 | 21/43 | 412/895 | 484/780 | 0.068 |
| Large | 1 | 183/192 | 4/12 | 6/14 | 195/360 | 133/295 | 1.937 |
| Large | 10 | 435/650 | 19/51 | 20/52 | 330/430 | 301/464 | 3.912 |
| Large | 50 | 2113/3864 | 73/341 | 79/342 | 3206/4558 | 2040/2899 | 4.949 |

| Size | Sessions | Ingress calls | Request bytes | Response bytes | Node peak MiB | Restate lifetime peak MiB | Disk growth MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| Small | 1 | 46 | 5,603 | 6,959 | 104 | 959 | 0 |
| Small | 10 | 460 | 56,030 | 69,590 | 143 | 962 | 0 |
| Small | 50 | 2,225 | 280,075 | 344,339 | 245 | 970 | 0 |
| Large | 1 | 61 | 2,451,419 | 1,401,711 | 222 | 1,003 | 0 |
| Large | 10 | 610 | 24,514,190 | 14,017,140 | 345 | 1,366 | 0 |
| Large | 50 | 3,152 | 122,571,052 | 70,090,596 | 349 | 1,900 | 904.6 |

**The proposed sub-500 ms p95 target was not met across the matrix.** Even the lower bound (ack → read) exceeded 500 ms for small/10, small/50 and large/50. The upper bound (write start → read) was below 500 ms only for large/1. The two remaining cases straddled the target. The unusually slow small/10 compared with small/50 is not evidence of improved scalability: other tests were running on the same VM. The zero-growth cases had no net change in allocated blocks at the sampling points; they do not indicate zero write cost.

## Second run: no other containers at startup

After the broader integration tests completed, `docker ps` was empty at startup and again after cleanup. The command was `npm run build && RESTATE_LOGGING=ERROR node bench/run.mjs bench/results-idle.json`. Same machine, fresh deployment; CPU isolation was not enforced. [Raw second-run results](../bench/results-idle.json) retain invocation, byte, memory and disk counters separately from the first run. Latencies are p50/p95 in ms.

| Size | Sessions | Append | Queue ack | Queue wake | First chunk | Ack → read | Replay MiB/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Small | 1 | 33/38 | 4/5 | 8/12 | 157/159 | 114/118 | 0.017 |
| Small | 10 | 63/73 | 5/12 | 8/14 | 226/253 | 152/175 | 0.077 |
| Small | 50 | 144/218 | 13/25 | 14/27 | 307/364 | 222/267 | 0.191 |
| Large | 1 | 77/88 | 2/4 | 2/9 | 134/134 | 92/121 | 5.028 |
| Large | 10 | 239/309 | 11/37 | 14/38 | 216/256 | 150/318 | 10.159 |
| Large | 50 | 1025/1295 | 38/93 | 44/121 | 662/1040 | 380/598 | 21.663 |

The upper-bound p95 (write start → read) was under 500 ms in five cases. Large/50 still exceeded the target even using the lower bound: 598 ms from ack versus 897 ms from write start. That case made 3,087 ingress calls, grew allocated disk by 868.7 MiB, and saw Node reach 422.1 MiB sampled RSS and Restate reach 2,078.8 MiB lifetime peak RSS. The difference between runs shows why this workload needs a controlled host for reproducible comparisons.

## Workload and measurement

- The six cases run in order: small and large × 1, 10 and 50 concurrent sessions. Sessions start together, with sequential appends and queue sends inside each. Small: 3 × 256-byte event detail strings and 3 × 256-byte chunks per session. Large: 4 × 288 KiB event detail strings and 4 × 64 KiB chunks per session (over 1 MiB of event history; each event exercises fragmentation). Event details are randomized hex, stream bytes randomized binary; the logical payload sizes exclude envelope overhead. Each case uses fresh session keys in one progressively warmed deployment.
- Append measures `events.create` through acknowledgement including staging, excluding `run_created`. Queue measures direct durable send through acknowledgement and separately through wake callback entry (after envelope decode); the callback returns 204, without agent computation. This measures the queue transport, not lookup of an existing transactional wake receipt.
- Two live readers per session start on an empty stream. Writers start after 30 ms, send ordered chunks, then close. First chunk measures reader open to first data, including that deliberate head start. Delivery lag reports write start → read and `max(0, read − writer acknowledgement)`. Commit is not directly timestamped: those are upper and lower bounds respectively, not two names for the same metric. Percentiles are nearest-rank across individual operations/readers, not means of session percentiles.
- Two fresh readers per session then replay concurrently from index zero through EOF. Throughput is aggregate **delivered** MiB divided by wall time for all reconnects, counting both readers. Both live and replay reads verify chunk contents, order and final count. This is full replay, not a network failure simulation.
- `invocations` counts HTTP requests to this container's ingress; this includes polling and all fragments and excludes service discovery, admin calls and SDK↔server protocol traffic. Node's undici diagnostics count raw request/response **body** bytes, not headers or RocksDB writes. `adapterMetrics` additionally reports sample count and sum for each adapter metric, including poll count, delivery attempts and logical payload bytes.
- Node RSS (driver + service endpoint in one process) is sampled every 50 ms; Restate `VmHWM` is a lifetime peak from `/proc/1/status`, not a per-case delta. Disk is allocated KiB (`du -sk /restate-data`) before/after each case, expressed in bytes in JSON. Journaling, preallocation, compression and compaction can decouple allocated growth from ingress bytes or even produce negative deltas.

## Limitations

These are two experimental runs on a shared development Docker VM, not a production SLA, leak test, soak test or capacity plan. Other local tests can compete for CPU, memory and disk, but their deployments and state are isolated. The first rows have very small sample counts; repeats with dedicated hardware, steady state, randomized case order and longer histories are needed before changing polling or sizing a deployment. The benchmark does not run a model or Postgres World; no comparative performance claim is made. A positive replay rate does not imply the suggested 500 ms active-reader delivery target was met.
