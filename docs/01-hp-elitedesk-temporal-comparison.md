# #1 Flower on an HP EliteDesk G2 and Temporal’s published MySQL benchmark

HP EliteDesk benchmarks · **#1 Published comparison** · [#2 Standalone and Galera](02-hp-elitedesk-mariadb-galera.md) · [#3 Galera tuning](03-hp-elitedesk-galera-tuning.md)

On 28 December 2026, Flower measured **1,790 committed Transitions/s** on
an HP EliteDesk 800 G2 Desktop Mini. The database and all four executors
shared four CPU cores.
That rate is **32.6% above** the final 1,350 State Transitions/s reported in
Temporal’s 2023 scaling exercise. The two systems count different events and
ran different workloads. The percentage compares published rates. It cannot
establish how much faster either engine would run the same application.

## What Temporal measured

Rob Holland reported the result in
[Scaling Temporal: The basics](https://temporal.io/blog/scaling-temporal-the-basics)
(Temporal, 23 May 2023).

> We’ve taken a cluster configured to the development default settings and scaled it from 150 to 1,350 State Transitions/second.

The often-cited 1,200/s was an intermediate result after scaling History.
Further changes to polling and Worker replicas brought the rate to 1,350/s.
The MySQL instance alone had four CPU cores and 32 GB of RAM. Temporal
services ran in separate Kubernetes pods. The exercise targeted a MySQL CPU
budget and latency objectives. It did not establish a ceiling for Temporal.

Temporal uses persistence writes to represent durable state changes. Flower
counts a Transition when a Flow step’s result commits. An acquisition can
write a checkpoint without adding a Transition. One unit of work in either
system can therefore produce a different number of counted events.

## What Flower measured

Each trial started with 20,000 Flows submitted in advance and due together.
The clock started at the due time, excluding submission. We counted committed
Transitions in the first 30 seconds so the healthy and fault runs covered the
same interval. Each row shows the median of three trials with C1a enabled.

| Workload | Healthy Flower Transitions/s | Difference from Temporal’s 1,350/s |
|---|---:|---:|
| Healthy | 1,790.3 | +32.6% |
| First 50 Flows refused checkout | 1,679.1 | +24.4% |
| First 90 Flows refused checkout | 1,547.3 | +14.6% |

The three healthy rates were 1,820.0, 1,790.3 and 1,762.1/s. The headline
comparison uses the unrounded median, (1,790.267 ÷ 1,350 − 1) × 100.
Over the full healthy backlog the median was 1,826.8 Transitions/s, or
about 609 completed Flows/s. Each run completed 60,000 Transitions and
80,000 checkpoints across 20,000 Flows.

The fault runs rejected connection checkout immediately for the first 50 or
90 Flow IDs for 30 seconds. Their rates exclude those IDs. Temporal’s post
does not report an equivalent fault test. The useful comparison for failure
handling is within Flower. With 90 IDs affected, sizing batches from eligible
rows while the failure count was zero raised throughput from 1,377 to
1,547/s. It also increased median recovery time from 1.20 to 2.07 seconds.
Throughput remained 13.1% below the healthy control after excluding the same
90 IDs from both arms.

## HP EliteDesk 800 G2 Desktop Mini configuration

| Component | REL-03e setting |
|---|---|
| Host | Intel Core i5-6500 at 3.20 GHz, four physical cores, 7.6 GiB RAM visible to Linux |
| Storage | Micron 2200 256 GB M.2 NVMe SSD with TLC NAND ([MTFDHBA256TCK-1AS1AABHA](https://www.digikey.com/en/products/detail/micron-technology-inc/MTFDHBA256TCK-1AS1AABHA/10320942)), ext4 for Podman storage |
| JVM | One fresh Temurin 17.0.21.1+2 JVM per trial, 512 MiB maximum heap, assertions enabled |
| Database | MariaDB 11.4.5 in rootless Podman on loopback, 128 MiB buffer pool, flush on commit, `sync_binlog=1` |
| Executors | Four in the same JVM, each with 200 slots, 20 connections and up to five concurrent acquisitions |
| Adaptive pick-up | Interleaved partition, shuffled pages of 100, offset −0.5, peer hints on, one-second polls, no creator notifications |
| Persistence | Prepared statements reused per connection, first checkpoint written during acquisition when possible, final save merged with the last step’s save |

The two checkpoint optimizations save a separate initial transaction and
a separate final checkpoint. The matched trials isolated the effect of
batch sizing within Flower. They did not isolate the effect of checkpoint
optimizations or explain the difference between engines.

## Evidence and limits

See [REL-03e, section 12](rel-03c-analysis.md) and the
[benchmark harness](../src/test/java/com/flower/cluster/ClusterBenchmarkIT.java).
The measured build used the C1a working tree on top of `560dfe0`. C1a was
subsequently committed as `66e3563`. Local evidence under
`build/benchmark/*-rel03e/` includes `methods.md`, `candidate.diff`,
`source.sha256`, `runs.csv`, `pairs.csv`, `medians.csv` and the individual
trial logs. The 30-second counters used a temporary measurement probe.
The host inventory is in `build/benchmark/*-calibration/host`. These
build artifacts are local and excluded from Git.

## Planned head-to-head benchmark

We plan to benchmark Flower and Temporal side by side in the medium to long
term. This work falls outside the current release and has no scheduled date.

We’ll give both engines the same total CPU, memory and storage budget,
equivalent durable steps and the same arrival pattern. We’ll compare completed
workflows per second at a shared latency target, verify recovery and count
each engine’s internal transitions separately.
