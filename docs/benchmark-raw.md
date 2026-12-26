# The raw database benchmark

`RawDatabaseBenchmarkIT` sends the transactions of `ClusterBenchmarkIT`'s Flows straight to the database, without the
Flower executor. It answers two questions: how many of those transactions a second this server, client and host can
do together, and what stops them. Flower's own throughput is then a percentage of that.

## What it sends

For each completed Flow, in the guarded transactions Flower uses:

| Transaction | Prepared statements | Round trips |
|---|---:|---:|
| Acquisition that wins | 3 | 12 |
| Two intermediate saves | 3 each | 12 each |
| Final save, deleting the Flow's resource | 7 | 20 |
| Each acquisition that loses, rolled back | 2 | 10 |

`MySqlFlowStore` and `MySqlFLockerEngine` build the statements. Three differences are kept, for comparison with earlier
results. These saves read the Flow's row first, as Flower's did until FIX-04: its saves now send one prepared statement
less, two round trips. And the final save deletes the resource with F-Locker's generic `deleteResource`, as Flower's did
until FIX-03: it now takes one statement instead of five, eight round trips less. And an acquisition reads the lock's row
first, as F-Locker did until FIX-06: two round trips. Tables, indexes and
foreign keys come from the modules' own schemas, connection settings from `TestDatabases`, and checkpoints from one
`BenchFlow` run in memory before anything is measured. Left out: the executor, polling, scheduling, serialization,
heartbeats, and Flower's observers. A small observer of its own times each transaction.

In a lost acquisition the guard sends `ROLLBACK` twice, so the server's `Com_rollback` is twice the number of
transactions rolled back.

**Checked against Flower's reports:** for the 2,000-Flow run D201 the mix predicts 41,402 prepared executions, and the
server counted 42,105. The other 1.7% are polls, sweeps and heartbeats.

## Workloads

- `independent`: each Flow acquired by the only worker to try. No losses.
- `mixed`: also `FLOWER_RAW_LOSSES` lost acquisitions per Flow, of rows owned already that no other worker touches.
- `contended`: the same number of attempts, but at the Flow itself, by several workers at about the same time.
  The report gives the mix measured. At concurrency 1 the attempts follow each other, so nothing contends.

Each worker has one transaction in flight and a connection to itself, and starts the next as soon as one ends.

## Run it

Create a schema for it alone. It **drops its tables**, and refuses to run in `FLOWER_MYSQL_DATABASE`'s schema, or in
one that has any table it didn't create:

```sql
CREATE DATABASE flower_raw;
GRANT ALL ON flower_raw.* TO 'flower'@'%';
```

The server needs `max_connections` of at least 259 for 256 in flight. Run from the Poplavok root:

```sh
export FLOWER_MYSQL_HOST=127.0.0.1 FLOWER_MYSQL_PORT=3306
export FLOWER_RAW_STORAGE=ram        # or durable: where the server's data directory is
FLOWER_RAW_BENCHMARK=quick gradle :flower-cluster:test --rerun \
  --tests com.flower.cluster.RawDatabaseBenchmarkIT
```

`quick` sweeps every concurrency once, 11 s a trial and setup. `confirm` does that, then repeats the levels around
each workload's plateau, and 72, three times in alternating order, 40 s a trial and setup. Only `confirm` gives
results to quote, or to compare Flower with.

To compare, run `ClusterBenchmarkIT` on the same server, storage and host, and pass its reports:

```sh
FLOWER_RAW_BENCHMARK=confirm FLOWER_RAW_COMPARE=/path/to/reports gradle :flower-cluster:test --rerun \
  --tests com.flower.cluster.RawDatabaseBenchmarkIT
```

| Variable | Default | |
|---|---|---|
| `FLOWER_RAW_BENCHMARK` | | `quick` or `confirm`; unset, it's skipped |
| `FLOWER_RAW_STORAGE` | | `ram` or `durable`; required. A label: it can't be checked |
| `FLOWER_RAW_DATABASE` | `flower_raw` | its schema |
| `FLOWER_RAW_LOSSES` | 2.32 | lost acquisitions per win, by default the median of the [2,000-Flow runs](benchmark-comparison.md) that tried a page in random order, the executor's default. For due order, set 2.09 |
| `FLOWER_RAW_CONCURRENCY` | 1 to 256 | transactions in flight, separated by commas |
| `FLOWER_RAW_WORKLOADS` | all three | separated by commas |
| `FLOWER_RAW_EXECUTORS` | 4 | how many executors' locks the workers share |
| `FLOWER_RAW_WARMUP_SECONDS`, `FLOWER_RAW_SECONDS` | 3, 8 | the sweep's trials |
| `FLOWER_RAW_CONFIRM_WARMUP_SECONDS`, `FLOWER_RAW_CONFIRM_SECONDS` | 10, 30 | the repeated trials |
| `FLOWER_RAW_COMPARE` | | `ClusterBenchmarkIT` reports or directories, separated by colons |
| `FLOWER_RAW_SERVER_PID` | | the server's process on this host. Unset, every `mariadbd` and `mysqld` counts as the server: set it if there are several |
| `FLOWER_RAW_DISK` | the busiest | the data directory's device, e.g. `nvme0n1` |

## What it writes

In `flower-cluster/build/benchmark/raw-<storage>-<time>/`:

- `trials.csv`: every trial, failed ones with why, written as each ends
- `curves.html`: the sweep's throughput and latency by concurrency, and a table
- `report.md`: the server's settings, idle round trips, and for each workload the peak, the smallest concurrency with
  95% of it, the first bottleneck, and the comparison with Flower

A trial fails, and counts for nothing, if a transaction fails for good, if the Flows' final versions, generations,
owners or leftover resources are wrong, or if the server's own counts of statements, commits and rollbacks aren't
exactly the ones the transactions should have sent. So **nothing else may use the server** meanwhile. The counts can't
be compared in a trial with deadlocks, which are retried as Flower does. If the seeded Flows run out, the trial is
recorded as failed and run again with more.

If a trial still failed in the end, **the test fails**, after writing everything: the report and the curves say
INCOMPLETE and list what's missing. What did succeed stays usable, but no ceiling is claimed for that workload.

## Read it with care

- The report names a bottleneck by thresholds on what was measured during the trials: event loop, port forwarding,
  host CPU, connection pool, row locks, commits. It's where to look first, not proof.
- It calls the result the server's ceiling only if all of these hold, and otherwise says why not:
  - the peak repeated, and no trial of the workload is missing
  - two higher levels succeeded, none failed, and no level of the sweep beat the confirmed peak by more than 5% or
    differs by more than 20% from its own repeated trials
  - at the peak and at the smallest concurrency with 95% of it, something was at its limit, and all of it belongs to
    the server
  - in the trials at those two levels and past the peak, the host's CPU use was measured, and unrelated work used at
    most 20% of it. Figures that are missing count against a ceiling, never as zero
- Flower is compared only with trials whose **measured** lost acquisitions per win are within 10% of its own. A short
  trial with slow transactions can drift from the ratio configured.
- The idle round trips are a reference, not a part of the trials' latency: they're measured before them, with one
  connection. A prepared statement should take about two plain ones. If it takes 40 ms more, suspect a delayed TCP
  acknowledgement, and compare with a connection that bypasses the container's port forwarding.
- Host figures come from `/proc`, so they only mean something on the server's own host. A percentile is within about
  3% of the exact one. On `ram` the disk columns show the host's other work, not the database's.

## Runs so far

**First quick run, 25 December 2026.** MariaDB 11.4.5 on RAM, 2.09 lost acquisitions per win, one trial a level: 28 of 30
succeeded. The two that failed, `mixed` and `contended` at 256, lost a connection or timed out waiting for one.

| Workload | Highest committed transactions/s | In flight |
|---|---:|---:|
| `independent` | 202 | 4 |
| `mixed` | 156 | 4 |
| `contended` | 148 | 2 |

Its report took idle round trips for the bottleneck, and connections were still being opened while 256 in flight were
measured. Both are fixed since.

**Second quick run, the same day**, with those fixes, on the same server settings and mix: 30 of 30 succeeded.

| Workload | Highest committed transactions/s | In flight |
|---|---:|---:|
| `independent` | 220 | 256 |
| `mixed` | 160 | 16 |
| `contended` | 165 | 16 |

**Neither shows MariaDB's ceiling.** Each level had one trial of 8 s, no bottleneck was identified, and in the second
run unrelated work used 3.6 to 6.8 of the host's 8 cores, the server about 0.2 to 0.4. Throughput followed the host's
other work as much as concurrency. The idle probe found no 40 ms stall in either. A `confirm` run on a quiet host is
still to do.
