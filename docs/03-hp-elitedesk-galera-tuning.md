# #3 Tuning Galera for Flower on three HP EliteDesk Desktop Minis

HP EliteDesk benchmarks · [#1 Published comparison](01-hp-elitedesk-temporal-comparison.md) · [#2 Standalone and Galera](02-hp-elitedesk-mariadb-galera.md) · **#3 Galera tuning**

At 300 requested Flows/s, increasing Galera from one to four applier threads
per member raised Flower throughput from **655 to 898 committed Transitions/s**.
The bigger change was how long Flows waited to start. First-step p99 fell
from **7.97 seconds to 200 milliseconds**. We used the same three database
machines, the same four Flower executors and the same submission policy.

We then increased the offered load. Throughput leveled off around **1,580
Transitions/s** with 24 or more appliers per member. We chose **24** for
future benchmarks on this cluster. The most useful result for capacity
planning came from a two-minute run at that setting. Flower completed
499.2 Flows/s at 500 offered, with first-step p99 of 637 ms.

## Why the first benchmark fell behind

In [part 2](02-hp-elitedesk-mariadb-galera.md), Galera kept up at 200 Flows/s
and fell behind at 300. Each member accepted writes, but it also had to
apply the writes replicated from its peers. With one applier, independent
writes queued behind one another. A member falling behind could ask the
whole cluster to pause replication through Galera flow control.

To test that explanation, we changed `wsrep_slave_threads` on all three
members and repeated the same 300 Flows/s workload. The Micron member
recorded over 52 seconds of flow-control pauses with one applier and
77 milliseconds with four. The median queue of eligible Flows waiting
for their first step fell from 1,858 to eight.

| Appliers per member | Completed Flows/s | Transitions/s | First-step p99 | Queued at cutoff | Micron pause time |
|---:|---:|---:|---:|---:|---:|
| 1 | 218.2 | 654.6 | 7,972 ms | 1,858 | 52.447 s |
| 2 | 276.5 | 829.6 | 4,117 ms | 1,150 | 38.880 s |
| 4 | 299.4 | 898.2 | 200 ms | 8 | 0.077 s |

The driver submitted 13,500 Flows per trial. At 300/s that takes 45 seconds
if the database keeps up. With one applier the driver managed only 247.2
submissions/s, and the cluster still had work to finish afterward. Pause
time covers the whole trial, including startup and drain.

## Where throughput leveled off

We started a fresh cluster for the higher rates. Each row below is the
median of three runs. Compare rows with the same requested rate to see
the effect of changing the number of appliers. Each Flow ran three short
steps, so a workload offering 400 Flows/s could supply at most 1,200
committed Transitions/s.

| Requested Flows/s | Appliers per member | Created/s | Completed/s | Transitions/s | First-step p99 | Queued at cutoff |
|---:|---:|---:|---:|---:|---:|---:|
| 300 | 4 | 300.0 | 299.5 | 898.5 | 1,128 ms | 7 |
| 350 | 4 | 349.9 | 348.9 | 1,046.8 | 588 ms | 14 |
| 350 | 8 | 349.9 | 349.1 | 1,047.3 | 282 ms | 7 |
| 400 | 4 | 399.7 | 379.1 | 1,137.2 | 2,742 ms | 1,008 |
| 400 | 8 | 399.9 | 399.1 | 1,197.3 | 404 ms | 12 |
| 450 | 4 | 448.2 | 376.4 | 1,129.2 | 8,739 ms | 3,772 |
| 450 | 8 | 449.7 | 447.8 | 1,343.5 | 624 ms | 41 |
| 500 | 4 | 450.5 | 377.2 | 1,131.6 | 10,305 ms | 4,313 |
| 500 | 8 | 499.6 | 454.4 | 1,363.3 | 4,818 ms | 2,353 |
| 550 | 8 | 549.5 | 453.5 | 1,360.5 | 9,455 ms | 4,926 |
| 550 | 12 | 549.6 | 496.0 | 1,488.1 | 4,967 ms | 2,644 |
| 550 | 16 | 549.7 | 518.9 | 1,556.8 | 2,811 ms | 1,462 |
| 550 | **24** | 549.5 | 525.2 | **1,575.6** | **2,059 ms** | 1,072 |
| 600 | **24** | 599.5 | 526.2 | **1,578.6** | 6,251 ms | 3,365 |
| 600 | 32 | 596.8 | 524.7 | 1,574.2 | 6,400 ms | 3,645 |
| 600 | 48 | 599.6 | 527.7 | 1,583.1 | 6,127 ms | 3,486 |
| 600 | 64 | 597.9 | 528.6 | 1,585.8 | 5,962 ms | 3,284 |

The fresh cluster reproduced the earlier 300/s throughput, but latency
varied. The three first-step p99 values were 5,245, 1,128 and 191 ms.
We kept all three runs. The first left 852 Flows waiting at cutoff.

### Why we chose 24

At 550 offered, going from 16 to 24 appliers improved throughput by 1.2%
and reduced first-step p99 by 27%. At 600 offered, going from 24 to 64
added just 7.2 Transitions/s, less than 0.5%. Flow-control pause time on
the Micron member still fell from 16.50 to 0.82 seconds. By this point
removing most of the remaining pauses bought little additional throughput.
The experiment leaves the next bottleneck open.

The fastest individual run reached **1,593.3 Transitions/s** with 64
appliers. It also left 3,284 Flows queued. The slowest run at that setting
and load delivered 1,428.0 Transitions/s. The spread between runs was much
larger than the difference between the 24- and 64-applier medians.

## Can the cluster sustain 500 Flows/s?

We offered 60,000 Flows over two minutes per run. With four executors and
three members, one member served two executors. We rotated that assignment
with 64 appliers, then repeated the Intel placement with 24.

| Appliers | Member serving two executors | Completed Flows/s | Transitions/s | First-step p99 | Peak queue | Queue at cutoff |
|---:|---|---:|---:|---:|---:|---:|
| 64 | Micron | 499.3 | 1,497.9 | 1,172 ms | 641 | 24 |
| 64 | Intel | 498.8 | 1,496.3 | 1,572 ms | 893 | 84 |
| 64 | WD | 498.5 | 1,495.6 | 1,627 ms | 911 | 85 |
| **24** | **Intel** | **499.2** | **1,497.7** | **637 ms** | **330** | **19** |

The two Intel runs finished at nearly the same rate. Their queue histories
tell a different story. With 64 appliers the median queue rose from 20 in
the third 30-second interval to 446 in the last. With 24 appliers those
medians were 22 and 24.5. All three 64-applier runs saw a late surge.

**500 Flows/s is a promising target for a longer test.** We have only one
two-minute observation at 24 appliers. The next check is to repeat it
across all placements and watch whether the queue keeps returning to its
earlier level.

## Hardware and method

The driver was an HP EliteDesk 800 G2 Desktop Mini with an Intel Core
i5-6500 and a BIWIN NVMe SSD. The database members were HP EliteDesk 705
G3 Desktop Minis with AMD PRO A12-8870E processors. The driver SSD changed
from the UMIS used in part 2. It stayed the same throughout both experiments
reported here.

| Component | Configuration |
|---|---|
| Database | MariaDB 11.4.5, Galera 26.4.21, three writable members, rootless Podman with host networking |
| Member storage | Micron 2200, Intel SSDPEKKF256G8L and WD PC SN720, NVMe APST disabled on all three |
| Durability | InnoDB flush at transaction commit set to 1, binary logging off, 128 MiB buffer pool per member |
| Driver | Fresh JDK 17 JVM per trial, four executors, 16 submissions in flight at most |
| Placement | Submissions rotated by Flow index across all three members. Each executor used a fixed member pool. |
| Pick-up | Interleaved, shuffled pages of 100, adaptive offset −0.5, one-second polls, peer hints and notification of all executors |
| Execution | 200 slots, 20 connections and up to five acquisitions in parallel per executor, prepared statement reuse and transaction guards enabled |

We verified the configured applier count on each member before measuring.
At 550 and 600 Flows/s we also checked the number of live applier threads.
To reproduce the chosen setting for a running benchmark, execute both
statements on **each member**.

```sql
SET GLOBAL wsrep_slave_threads = 24;
SHOW GLOBAL STATUS LIKE 'wsrep_applier_thread_count';
```

Each short trial submitted a fixed number of Flows equal to 45 seconds at
the requested rate. Throughput includes submission and drain through the
last save. First-step p99 measures the wait from eligibility until the
first step starts. The queue counts eligible Flows still waiting for that
step when submissions ended. We sampled it every 100 ms. For repeated
trials, each column reports its own median.

The peak sweep covered **55 measured trials** after excluding two warm-ups.
All 1,360,500 Flows reconciled to 4,081,500 committed Transitions and
5,442,000 checkpoints, with zero repeated steps. The initial nine-trial
300/s comparison is separate.

The [investigation notes](throughput-bottlenecks.md) include the standalone
CPU comparison and interval counts. The local archives under
`build/benchmark/t0-20270101/` and `build/benchmark/galera-peak-20270101/`
contain trial reports, database counters, queue samples and checksums.
