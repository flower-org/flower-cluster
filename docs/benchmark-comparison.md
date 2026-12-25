# Capacity 50 comparison on the NVMe SSD

Both builds use the updated benchmark with seeder pools closed after shutdown, 2,000 Flows,
four executors, 20 connections each, a page size of 20, 105 seconds of seeding lead time
and 250 ms heartbeats. Times are seconds from due to the first run of the last step.
Only successful runs appear below. Each row is one observation. The original fenced MariaDB
comparison overlapped other test activity and should be repeated before attributing any difference
to the code. The unfenced build includes the F-Locker direct insert. See the
[benchmark notes](benchmark.md) for the original baseline, hardware and measurement limits.

| Database | Version | Flows/s | p50 | p90 | p99 | Last | Replays | Pickers losing membership |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| MariaDB | Fenced | 19.0 | 50.85 | 90.61 | 104.17 | 105.12 | 58 | 4 |
| MariaDB | Unfenced + direct insert | 41.6 | 24.38 | 43.28 | 47.66 | 48.11 | 0 | 0 |
| MySQL | Fenced | 26.5 | 36.44 | 68.39 | 74.70 | 75.38 | 4 | 3 |
| MySQL | Unfenced + direct insert | 32.7 | 28.53 | 54.48 | 60.78 | 61.25 | 0 | 0 |
| Percona | Fenced | 25.4 | 39.05 | 70.57 | 77.61 | 78.67 | 9 | 4 |
| Percona | Unfenced + direct insert | 30.2 | 30.75 | 59.22 | 65.67 | 66.14 | 141 | 4 |

## Open questions

These results favour the unfenced build, but don't settle it yet:

- **Percona's unfenced run lost membership anyway.** All four pickers still lost membership, and 141 steps were
  replayed after lost ownership, against 9 with the fence. Removing the node fence was meant to stop heartbeats
  queuing behind acquisitions, which is what happened on MySQL. On Galera something else still delays heartbeats
  or deletes nodes: possibly the host saturating against the 5 s expiry, possibly the pick-up race that timed out
  in the race tests. This needs an explanation before the unfenced build is approved.
- **Each row is one run.** Repeat each build, alternating them on the same host, before putting a size on the
  difference.
- **MariaDB has no clean comparison.** The fenced run overlapped other test activity, and there's no unfenced run.
- **Only capacity 50 is compared.** Capacities 10 and 200, and a run with Ephemra's default timings
  (`FLOWER_BENCHMARK_EPHEMRA_DEFAULTS`), are still to do; `benchmark-baseline.csv` holds only fenced runs.

# Randomized order and conditional acquisition, 25 December 2026

Three versions of flower-cluster, each adding to the one before: the original (`30a5e39`), which tried a page's
candidates in due order; `shuffle` (`99fae61`), which tries them in random order; and `shuffle+conditional`
(`1807ab8`), which also locks a Flow with one conditional `UPDATE`. MariaDB 11.4.5 on the shared host, four
executors, capacity 200, pages of 20, two of each executor's connections kept for heartbeats, Ephemra's default
timings, observers on. No step was repeated and no executor lost its node in any trial below.

Per-trial figures are in [benchmark-acquisition.csv](benchmark-acquisition.csv), in the order the trials ran. An
attempt that didn't get its Flow counts as not acquired, whatever its reported reason: the conditional version
reports a Flow already finished as `TAKEN_BY_ANOTHER`, where the others report `NOT_RUNNING`.

## 2,000 Flows, original against shuffle

| Trial | Version | Connections | Flows/s | p95 s | p99 s | Attempts per win | Mean acquisition body ms | Lock waits | Lock wait s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A201 | original | 20 | 27.9 | 66.8 | 70.8 | 3.55 | 317 | 2774 | 351.0 |
| B201 | shuffle | 20 | 33.0 | 57.3 | 59.8 | 3.72 | 266 | 3517 | 371.7 |
| B202 | shuffle | 20 | 22.4 | 86.1 | 88.4 | 3.70 | 396 | 3463 | 565.5 |
| A202 | original | 20 | 25.9 | 73.8 | 76.3 | 3.60 | 344 | 3213 | 452.4 |
| A203 | original | 20 | 19.2 | 100.7 | 103.1 | 3.62 | 452 | 3154 | 591.9 |
| B203 | shuffle | 20 | 22.4 | 84.3 | 88.1 | 3.74 | 392 | 3741 | 608.5 |

The host slowed down during these trials, and another MariaDB server started during B203. Shuffle finished sooner in
two of the three pairs. The spread within each version is larger than the difference between them. Shuffle had more
attempts and more lock waits in every trial than the original had in any.

## 150 Flows, all three versions

| Trial | Version | Connections | Flows/s | p95 s | p99 s | Attempts per win | Mean acquisition body ms | Lock waits | Lock wait s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A203 | original | 20 | 14.4 | 9.1 | 9.2 | 4.00 | 595 | 385 | 102.1 |
| B203 | shuffle | 20 | 17.7 | 7.4 | 7.8 | 3.92 | 457 | 326 | 65.7 |
| D203 | shuffle+conditional | 20 | 18.9 | 6.8 | 7.1 | 3.78 | 322 | 198 | 14.1 |
| B201 | shuffle | 20 | 24.5 | 5.6 | 5.8 | 4.00 | 341 | 370 | 54.7 |
| D201 | shuffle+conditional | 20 | 35.7 | 3.7 | 3.8 | 3.75 | 165 | 173 | 6.8 |
| D1821 | shuffle+conditional | 182 | 20.1 | 5.5 | 5.9 | 3.05 | 1034 | 121 | 41.0 |
| B1821 | shuffle | 182 | 19.7 | 6.7 | 7.6 | 3.68 | 1674 | 360 | 316.1 |
| A1821 | original | 182 | 21.8 | 6.2 | 6.4 | 3.24 | 1440 | 272 | 161.1 |
| A1822 | original | 182 | 20.1 | 6.7 | 7.1 | 2.73 | 1890 | 215 | 120.1 |
| B1822 | shuffle | 182 | 8.8 | 11.7 | 12.2 | 3.49 | 2532 | 308 | 345.9 |
| D1822 | shuffle+conditional | 182 | 21.5 | 6.4 | 6.6 | 3.73 | 1094 | 184 | 66.7 |
| B1823 | shuffle | 182 | 21.6 | 5.8 | 6.4 | 3.15 | 1523 | 251 | 196.2 |
| D1823 | shuffle+conditional | 182 | 20.2 | 6.9 | 7.0 | 3.35 | 1096 | 160 | 64.4 |
| A1823 | original | 182 | 17.6 | 7.3 | 8.0 | 3.37 | 2270 | 303 | 331.9 |

The first three trials (A203, B203 and D203) ran before the others, under a higher host load. Two trials with the
original, just before them, failed and have no results: one lost its database connection, the other timed out on a
benchmark assertion. B1822's 8.8 Flows/s came as the host's load rose. It's kept.

## What they show

- **The conditional UPDATE does what it was meant to.** Against shuffle alone, the total lock wait fell by 88% and
  79% in the two pairs at 20 connections, and by 80% between the medians at 182. The mean acquisition body fell by
  52%, 30% and 35%.
- **Its effect on throughput isn't settled.** At 20 connections it was faster in both pairs, by 46% and by 7%. At 182
  the medians, 19.7 and 20.2 Flows/s, are the same within the spread.
- **Shuffling shows no consistent benefit.** With 2,000 Flows, attempts rose slightly, lock waits rose, and
  throughput changed either way. With 150 it did better than the original in the one pair at 20 connections, and at
  182 the medians have more lock waits and the same throughput. That doesn't support the thundering herd
  hypothesis. A likely reason, not tested: each executor starts a whole page's acquisitions without waiting, so
  they overlap whatever their order.
- **More connections didn't help.** With `shuffle+conditional`, 182 connections gave 20.1 to 21.5 Flows/s, 20 gave
  18.9 and 35.7. Saves waited less for a connection, but the mean body of their transactions was 650 to 831 ms,
  against 256 and 464.

## Limits

- 150 Flows drain in 4 to 17 seconds, less than one executor's capacity each: a burst, not a sustained rate.
  Don't compare their Flows/s with the 2,000-Flow trials'.
- 20 connections has two pairs, 182 has three trials a version, on a host doing other work.
- The conditional UPDATE wasn't measured without the shuffle here; the next section does.
- MySQL and Galera passed the integration tests, but weren't benchmarked.

# Conditional acquisition with and without the shuffle, 25 December 2026

The conditional `UPDATE` alone, trying a page's candidates in due order, against the same with the shuffle
(`1807ab8`). 2,000 Flows, four executors, 20 connections each, on the same MariaDB and settings as above. One warm-up
trial, not counted, then three pairs in alternating order. No step was repeated and no executor lost its node.

| Trial | Version | Flows/s | p95 s | p99 s | Attempts per win | Mean acquisition body ms | Lock waits | Lock wait s |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| C20w | conditional, warm-up | 26.8 | 67.5 | 71.9 | 3.13 | 240 | 1004 | 57.5 |
| C201 | conditional | 34.1 | 53.8 | 57.0 | 3.09 | 190 | 1064 | 46.3 |
| D201 | shuffle+conditional | 36.7 | 50.5 | 53.5 | 3.35 | 173 | 1415 | 58.3 |
| D202 | shuffle+conditional | 32.1 | 59.6 | 61.3 | 3.27 | 205 | 1292 | 59.5 |
| C202 | conditional | 37.2 | 50.1 | 52.5 | 3.17 | 179 | 1147 | 50.6 |
| C203 | conditional | 37.7 | 49.6 | 52.1 | 3.00 | 178 | 1033 | 42.2 |
| D203 | shuffle+conditional | 36.2 | 52.1 | 54.3 | 3.32 | 180 | 1290 | 54.9 |

- **The shuffle made contention worse.** It had more attempts and more lock waits in every pair: medians of 6,641
  attempts against 6,176, and 1,292 lock waits against 1,064, for 58.3 s of waiting against 46.3 s.
- **It wasn't faster.** The medians are 36.2 Flows/s with it and 37.2 without. It won the first pair and lost the
  other two, so the difference in throughput is within the noise.
- **Decision: configurable.** This is one workload, a burst of Flows all due at once; others may favour either order.
  `ClusterExecutor.builder(...).shufflePickUpPage(false)` tries a page's Flows in due order. The default stays `true`,
  random order. `FLOWER_BENCHMARK_SHUFFLE` compares the two with one build.

The host had other work during the trials. MySQL and Galera weren't benchmarked.
