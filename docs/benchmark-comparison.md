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