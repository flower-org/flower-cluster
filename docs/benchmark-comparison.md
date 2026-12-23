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
| MySQL | Fenced | 26.5 | 36.44 | 68.39 | 74.70 | 75.38 | 4 | 3 |
| MySQL | Unfenced + direct insert | 32.7 | 28.53 | 54.48 | 60.78 | 61.25 | 0 | 0 |
| Percona | Unfenced + direct insert | 30.2 | 30.75 | 59.22 | 65.67 | 66.14 | 141 | 4 |
