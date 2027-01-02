# Task — Identify what limits Flower throughput

**Status** — Controlled comparisons and Galera peak sweep complete, 1 January 2027. The [standalone and Galera measurements](02-hp-elitedesk-mariadb-galera.md) are the baseline. Production settings remain unchanged.

## Galera peak sweep

**Benchmark decision** — Use `wsrep_slave_threads=24` on each member of this three-node cluster for future comparisons. At 550 requested Flows/s, moving from 16 to 24 appliers reduced first-step p99 from 2,811 to 2,059 ms. At 600 Flows/s, increasing from 24 to 64 added less than 0.5% to median throughput.

**The highest median was 1,585.8 committed Transitions/s (528.6 Flows/s).** At 600 requested Flows/s, median throughput varied by less than 1% across 24, 32, 48 and 64 appliers per member. Their ranges overlapped. The fastest individual trial reached 1,593.3 Transitions/s and left 3,284 eligible Flows waiting at cutoff. These are overloaded throughput measurements.

**500 Flows/s is a candidate operating rate for longer testing.** The three two-minute runs at 64 appliers each delivered 498.5–499.3 Flows/s. All three saw a late queue surge. The single matched run at 24 appliers delivered 499.2 Flows/s with lower latency. Repeat that setting across placements over longer windows before choosing an operational rate.

| Offer duration (s) | Requested Flows/s | Appliers per member | Runs | Created/s | Completed/s | Transitions/s | First-step p99 (ms) | Queued at cutoff | Micron pause (s) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 45 | 300 | 4 | 3 | 300.0 | 299.5 | 898.5 | 1128.0 | 7 | 8.17 |
| 45 | 350 | 4 | 3 | 349.9 | 348.9 | 1046.8 | 588.0 | 14 | 10.35 |
| 45 | 350 | 8 | 3 | 349.9 | 349.1 | 1047.3 | 281.7 | 7 | 0.67 |
| 45 | 400 | 4 | 3 | 399.7 | 379.1 | 1137.2 | 2741.7 | 1008 | 33.66 |
| 45 | 400 | 8 | 3 | 399.9 | 399.1 | 1197.3 | 403.6 | 12 | 1.06 |
| 45 | 450 | 4 | 3 | 448.2 | 376.4 | 1129.2 | 8739.1 | 3772 | 38.09 |
| 45 | 450 | 8 | 3 | 449.7 | 447.8 | 1343.5 | 623.9 | 41 | 15.95 |
| 45 | 500 | 4 | 3 | 450.5 | 377.2 | 1131.6 | 10305.2 | 4313 | 42.35 |
| 45 | 500 | 8 | 3 | 499.6 | 454.4 | 1363.3 | 4818.0 | 2353 | 29.47 |
| 45 | 550 | 8 | 3 | 549.5 | 453.5 | 1360.5 | 9455.4 | 4926 | 32.45 |
| 45 | 550 | 12 | 3 | 549.6 | 496.0 | 1488.1 | 4966.6 | 2644 | 25.84 |
| 45 | 550 | 16 | 3 | 549.7 | 518.9 | 1556.8 | 2810.6 | 1462 | 21.69 |
| 45 | 550 | 24 | 3 | 549.5 | 525.2 | 1575.6 | 2059.3 | 1072 | 15.14 |
| 45 | 600 | 24 | 3 | 599.5 | 526.2 | 1578.6 | 6251.1 | 3365 | 16.50 |
| 45 | 600 | 32 | 3 | 596.8 | 524.7 | 1574.2 | 6399.6 | 3645 | 12.09 |
| 45 | 600 | 48 | 3 | 599.6 | 527.7 | 1583.1 | 6126.6 | 3486 | 2.60 |
| 45 | 600 | 64 | 3 | 597.9 | 528.6 | 1585.8 | 5962.2 | 3284 | 0.82 |
| 120 | 500 | 24 | 1 | 500.0 | 499.2 | 1497.7 | 636.5 | 19 | 8.17 |
| 120 | 500 | 64 | 3 | 499.9 | 498.8 | 1496.3 | 1571.9 | 84 | 2.97 |

The first four-applier 300/s trial fell behind, with 852 waiting at cutoff. The other two ended with seven and five. At 600/s, one 32-applier trial and one 64-applier trial dropped to 477.4 and 476.0 Flows/s respectively, both with the extra executor connected to the Intel member. All are retained. Median throughput alone hides that variability.

### Two-minute queue history at 500 Flows/s

Waiting counts are sampled every 100 ms. Each time column is the median of the samples in that 30-second interval. The last column is the instantaneous count at submission cutoff.

| Appliers | Extra executor endpoint | 0–30 s | 30–60 s | 60–90 s | 90–120 s | Peak | Cutoff |
|---:|---|---:|---:|---:|---:|---:|---:|
| 64 | Micron | 28 | 27 | 29 | 224 | 641 | 24 |
| 64 | Intel | 21 | 21 | 20 | 446 | 893 | 84 |
| 64 | WD | 29 | 27 | 30 | 415 | 911 | 85 |
| 24 | Intel | 22 | 23 | 22 | 24.5 | 330 | 19 |

On the Intel placement, first-step p99 was 636.5 ms at 24 appliers and 1,571.9 ms at 64. Each placement was tested once at 64, with an additional single run at 24 on Intel. The cause of the late surges remains open.

### Method and evidence

The sweep used a fresh disposable three-member cluster, the fixed endpoint pools, transaction guards, server settings and immediate workload described below. The variable under test was `wsrep_slave_threads`. Every member reported the requested setting before each run. The 550/s and 600/s sweeps also verified live applier counts. The driver created Flows across all members. The extra executor rotated by repeat. Rates and settings were varied in blocks, with order rotated within each block. Two warm-ups were excluded. Each reported cell is an independent median.

All 55 measured trials reconciled 1,360,500 Flows, 4,081,500 committed Transitions and 5,442,000 checkpoints with zero repeated steps. The local archive `build/benchmark/galera-peak-20270101/` includes `trials.csv`, `members.csv`, queue samples, reports, settings snapshots and checksums. Trial names encode repeat, applier count, requested rate and duration. Repeat 0 denotes warm-up.

## Results

**Galera was limited by apply concurrency at 300 offered Flows/s.** With four appliers on each member, all three placements delivered at least 299 Flows/s. The median queue at submission cutoff fell from 1,858 to 8. The earlier plateau around 218 Flows/s therefore does not represent a fixed cost of consensus.

| Appliers per member | Created/s | Completed/s | Transitions/s | First-step p99 | Queued at cutoff | Micron member flow-control pause |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 247.2 | 218.2 | 654.6 | 7,971.9 ms | 1,858 | 52.447 s |
| 2 | 299.7 | 276.5 | 829.6 | 4,116.7 ms | 1,150 | 38.880 s |
| 4 | 300.0 | 299.4 | 898.2 | 200.4 ms | 8 | 0.077 s |

**Standalone throughput was strongly sensitive to database CPU capacity.** At 1,000 offered Flows/s, the four-CPU setting kept the database host 94% busy with less than 1% I/O wait. Mean device flush time changed little across quotas. CPU profiling is the next priority. The sweep cannot rule out storage costs or predict scaling above four CPUs.

| MariaDB CPU quota | Created/s | Completed/s | Transitions/s | First-step p99 | Host CPU busy | Mean device flush |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 986.2 | 404.4 | 1,213.3 | 65,030 ms | 50.3% | 0.363 ms |
| 3 | 999.4 | 599.1 | 1,797.4 | 29,815 ms | 76.3% | 0.363 ms |
| 4 | 999.9 | 727.4 | 2,182.1 | 16,680 ms | 94.3% | 0.366 ms |

Each cell is the median of three trials after a separate warm-up per topology. Treatment order rotated across repeats. The standalone container used CPU time quotas with a 100 ms period on the same four logical CPUs. The two lower quotas caused throttling. Four had zero throttled periods. Host statistics cover the middle 60% of two-second samples. Flow-control pause is the change in `wsrep_flow_control_paused_ns` over the whole trial including setup and drain.

The driver used the archived Flower benchmark from revision `337c676`. All 198 class checksums matched. The actual workload ran in a fresh JVM per trial against disposable MariaDB 11.4.5 databases with a 128 MiB buffer pool, binary logging off and `innodb_flush_log_at_trx_commit=1`. The three Galera drives were Micron, Intel and WD, with NVMe APST disabled. Each standalone trial submitted 45,000 Flows and each Galera trial 13,500. All 526,500 Flows reconciled to 1,579,500 Transitions and 2,106,000 checkpoints with no repeated steps.

The 45-second offered workloads included drain in measured throughput. The local evidence for this first comparison is in `build/benchmark/t0-20270101/`. In `trials.csv`, g and s identify topology, the first digit identifies repeat and the last digit identifies the setting. Exclude repeat 0 and pilot 99.

## What needs explaining

| System | Observed throughput | What is still unknown |
|---|---|---|
| Standalone MariaDB on Micron | 735–738 Flows/s, about 2,210 committed Transitions/s, at 800–1,000 offered | How much capacity depends on CPU, durable commits and client concurrency? |
| Three-member Galera | Kept up at 200 Flows/s. Delivered 216–218 Flows/s at 300 offered, about 650 Transitions/s | Where does the queue start growing? What limits the slowest member? |

The standalone database host spent roughly 94–95% of CPU time in user and system work during sustained portions of the three 1,000/s trials. I/O wait was about 1%. Check CPU first. Storage stalls can overlap CPU work. Earlier Galera runs on different drives showed a receive backlog and flow control. Recheck both on the current hardware.

## First controlled comparisons

- Use the same three-step immediate Flower workload, four executors, prepared statements, interleaved pick-up, 16 concurrent submissions, and a separate driver. Record requested and achieved submissions separately. Retain the original durability settings. Use disposable database volumes.
- **Standalone** — Hold host, SSD, workload and database configuration constant. Offer 1,000 Flows/s. Compare full CPU with three and two CPUs available to MariaDB. Record the mechanism and actual limits. With quotas, track throttling because it can introduce extra pauses.
- **Galera** — Offer 300 Flows/s to the same three members. Compare one, two and four applier threads per member. Hold transaction placement matched within each repeat and rotate the extra executor across repeats. Verify actual values and cluster health before measuring.
- Warm up separately. Rotate treatment order, collect at least three matched repeats per setting and retain failed trials. Avoid running fault injection or unrelated benchmarks at the same time.

## Measurements and follow-up

1. Keep completed Flows/s, committed Transitions/s, first-step p50/p99, queue at cutoff, drain time and correctness checks. Include trial durations, versions and effective settings.
2. Sample driver and member CPU, runnable queue, I/O wait, device flush count and duration, disk busy time and database log waits. Compare time spent acquiring a connection and committing if available. Treat unavailable counters as missing.
3. For Galera also record receive queues, flow-control pauses and messages, apply concurrency, certification failures and brute-force aborts. Look for the same member repeatedly setting the pace. Separate time waiting for replication from time spent applying writes.
4. If throughput tracks CPU, profile the hot work and confirm with faster hardware or more available CPU. If extra appliers improve throughput, check whether queue depth and flushes per write set fall. If neither helps, isolate driver saturation, connection limits, contention, storage latency and network round trips individually.
5. Recheck the sustainable rate in longer runs near the knee of each curve. Require stable backlog and report latency. Verify every Flow, Transition and checkpoint before recommending a change.

Deliver a table of matched results and explicit limits on the conclusions. Reducing a resource and observing a slowdown proves sensitivity to that resource. It cannot by itself quantify the benefit of upgrading it.
