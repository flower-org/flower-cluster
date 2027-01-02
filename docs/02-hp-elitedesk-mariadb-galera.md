# #2 Flower on HP EliteDesk Desktop Minis with standalone MariaDB and three-member Galera

HP EliteDesk benchmarks · [#1 Published comparison](01-hp-elitedesk-temporal-comparison.md) · **#2 Standalone and Galera** · [#3 Galera tuning](03-hp-elitedesk-galera-tuning.md)

On 1 January 2027, Flower reached **2,214 committed Transitions/s** with
standalone MariaDB. At 800, 900 and 1,000 requested Flows/s, the system
finished 735–738 Flows/s. Raising the submission rate across those three
tests increased first-step p99 latency from 3.9 to 16.0 seconds.

At **200 requested Flows/s**, standalone MariaDB and both Galera configurations
delivered about 599 Transitions/s. The difference was how long Flows waited
to start. First-step p99 was 28 ms on standalone, 251 ms on Galera with
interleaved pick-up and 139 ms on Galera with contiguous pick-up.

At **300 requested Flows/s**, standalone still kept up. Galera finished
215.6 Flows/s with interleaved pick-up and 217.7 with contiguous pick-up.
Contiguous reduced the median queue at the end of submissions by 38% and
the time until the last step started by 34%. It had lower first-step p99
in all nine pairs at this rate.

## How to read the results

Each Flow was due immediately and ran three steps. Each committed step
result counted as one Transition. Acquisition also wrote a checkpoint,
giving three Transitions and four checkpoints per completed Flow.

Each trial submitted a fixed number of Flows equal to 45 seconds at the
requested rate. The creator could have 16 submissions in flight. At the
300/s Galera setting it actually created 243.3 Flows/s interleaved and
235.8 contiguous. Submitting all 13,500 Flows therefore took longer than
45 seconds. Throughput includes that time and the time to finish the queue.

Each cell is the median of the trial values for that configuration. Latency
cells use the median of the individual trial percentiles. There were three
trials per cell except at 300/s, where standalone had one trial and Galera
had nine per partition. A dash means the configuration was not measured.
Warm-ups are excluded.

## 1. Throughput

Committed Transitions per second, measured from the first submission until
every Flow was confirmed finished.

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 299.6 | 299.6 | 299.6 |
| 200 | 599.1 | 598.6 | 598.7 |
| 300 | 898.4 | 646.8 | 653.2 |
| 600 | 1,797.1 | — | — |
| 700 | 2,093.9 | — | — |
| 800 | 2,213.7 | — | — |
| 900 | 2,206.3 | — | — |
| 1,000 | 2,207.2 | — | — |

## 2. First-step latency, p50 (ms)

Both latency tables measure the time from eligibility to the first execution
of step A. At 700/s on standalone, half the Flows in the median trial
started within about 91 ms. At 800/s that figure rose to 2.55 seconds.

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 5.4 | 11.6 | 11.5 |
| 200 | 5.2 | 59.6 | 18.3 |
| 300 | 6.3 | 4,502.1 | 2,792.0 |
| 600 | 25.0 | — | — |
| 700 | 91.3 | — | — |
| 800 | 2,553.4 | — | — |
| 900 | 6,161.3 | — | — |
| 1,000 | 9,630.3 | — | — |

## 3. First-step latency, p99 (ms)

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 9.6 | 45.1 | 43.0 |
| 200 | 28.1 | 251.4 | 139.2 |
| 300 | 152.0 | 7,812.5 | 5,046.9 |
| 600 | 587.9 | — | — |
| 700 | 766.4 | — | — |
| 800 | 3,891.8 | — | — |
| 900 | 9,966.4 | — | — |
| 1,000 | 15,965.4 | — | — |

## 4. Backlog at submission cutoff (Flows)

The cutoff is the instant submissions ended. The backlog counts eligible
Flows still waiting for step A. Flows already running are excluded.

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 1 | 2 | 2 |
| 200 | 1 | 3 | 5 |
| 300 | 2 | 1,812 | 1,126 |
| 600 | 15 | — | — |
| 700 | 62 | — | — |
| 800 | 3,060 | — | — |
| 900 | 8,215 | — | — |
| 1,000 | 13,263 | — | — |

## 5. Peak sampled backlog (Flows)

For each trial we took the largest queue observed at 100 ms intervals.
The exact cutoff can fall between samples. At 1,000/s the sampled peak
therefore falls slightly below the cutoff count.

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 4 | 9 | 9 |
| 200 | 15 | 37 | 22 |
| 300 | 62 | 1,812 | 1,132 |
| 600 | 383 | — | — |
| 700 | 534 | — | — |
| 800 | 3,070 | — | — |
| 900 | 8,216 | — | — |
| 1,000 | 13,259 | — | — |

## 6. Time from submission cutoff to the last step starting (ms)

This clock stops when the last Flow begins step C. The throughput clock
continues through the final save and completion check.

| Requested Flows/s | Standalone MariaDB | Galera interleaved | Galera contiguous |
|---:|---:|---:|---:|
| 100 | 13.1 | 26.7 | 30.4 |
| 200 | 15.6 | 45.9 | 37.3 |
| 300 | 16.1 | 6,861.0 | 4,537.9 |
| 600 | 36.5 | — | — |
| 700 | 97.7 | — | — |
| 800 | 3,735.9 | — | — |
| 900 | 10,014.9 | — | — |
| 1,000 | 16,090.5 | — | — |

## Hardware and configuration

The creator and all four Flower executors ran together on a dedicated
HP EliteDesk 800 G2 Desktop Mini with an Intel Core i5-6500 and a UMIS
NVMe SSD. The databases ran on separate HP EliteDesk 705 G3 Desktop Minis
with AMD PRO A12-8870E processors. The standalone server also served as
the first member in the Galera trials.

| Component | Configuration |
|---|---|
| Standalone | MariaDB 11.4.5 in rootless Podman, Micron 2200 NVMe, replication off, interleaved pick-up |
| Galera | Three writable MariaDB 11.4.5 members in rootless Podman, one applier per member |
| Galera storage and network | Micron 2200 with onboard Ethernet, Intel SSDPEKKF256G8L with USB Ethernet, WD PC SN720 with onboard Ethernet |
| NVMe power management | APST disabled on all four machines |
| Runtime | Fresh JDK 17 JVM per trial, assertions enabled |
| Executors | 200 slots, 20 connections and up to five concurrent acquisitions per executor |
| Adaptive pick-up | Shuffled pages of 100, offset −0.5, one-second polls, peer hints on, every submission notified all four executors |
| Persistence | Prepared statements reused per connection, first checkpoint written during acquisition when possible, final save merged with the last step’s save |

Galera submissions rotated across all three members by Flow index. Each
executor kept a fixed connection pool pointing to one member. We rotated
which member served two executors across pairs. The other two members
served one executor each.

The partition setting controls which candidates an executor tries first.
Interleaved gives each executor every fourth position on a page. Contiguous
gives it a consecutive block. Both allow an executor to try other positions.

## Evidence and limits

Across **52 measured trials**, all **918,000 Flows** finished with
2,754,000 committed Transitions and 3,672,000 checkpoints. Observer
cross-checks and acquisition batch counts reconciled. The reports recorded
no repeated steps, executor membership losses, failed acquisitions or
unknown acquisition outcomes.

These short trials put the onset of sustained queue growth between 700 and
800 requested Flows/s on standalone and between 200 and 300 on Galera.
They do not establish long-run capacity or an exact Galera peak. Galera
trial order varied with executor placement, and the two partitions achieved
different submission rates under overload. The results alone do not justify
changing the default partition.

The [benchmark harness](../src/test/java/com/flower/cluster/ClusterBenchmarkIT.java)
ran at Flower Cluster revision `337c676`, parent `6b623b3`. See the
[benchmark settings](benchmark.md) for workload options. Local artifacts
under `build/benchmark/` are excluded from Git. The following directories
contain the trial reports, settings, revision records and samples used here.

- `galera-100-20270101` and `galera-200-20270101` contain the matched lower-rate comparisons.
- `preview-20270101` supplies the standalone Micron trial at 300/s (`s51-300`).
- `galera-nic-replay-20270101` supplies the nine completed Galera pairs at 300/s.
- `standalone-600-700-20270101` and `standalone-800-900-20270101` cover the five higher standalone rates.
