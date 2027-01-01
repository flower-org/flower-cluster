# Picking up 2,000 Flows at once

This benchmark measures how quickly four executors run persistent Flows that other code submitted. Each executor
competes for ownership, starts a Flow, runs its steps `a`, `b` and `c`, and persists the result. The steps do almost
no application work.

**The workload changed in December 2026,** when `ClusterFlowCreator` separated creating a Flow from running it.
Every result below predates that. In those runs temporary executors had run step `a` and released the Flows
before the measurement. The new workload does more per Flow, so **its Flows/s do not compare with the older ones**:

| Per Flow, in the measured window | Until December 2026 | Now |
| --- | ---: | ---: |
| Acquisition | One of an existing resource | One that creates the resource |
| Committed checkpoints | 3 | 5 |
| Committed Transitions | 2 | 3 |
| Commits, submission excluded | 4 | 6 |
| Estimated round trips, no lost claims, submission excluded | 62 | 90, or 70 since FIX-05 |

**The orphan sweep interval changed as well,** from one second to the executor's 60-second default. The report
gives it. Runs whose report doesn't swept every second, including the first ones of the new workload.

Run the baseline again before comparing anything with it. The [transaction inventory](transactions.md#from-flows-per-second-to-database-transactions-per-second)
derives both costs. The [raw benchmark](benchmark-raw.md) keeps the older mix.

## Workloads and measures

See [Choosing pick-up settings](pickup-tuning.md) for the live submission baseline, backlog sweep and proposed tuning tool.

| `FLOWER_BENCHMARK_WORKLOAD` | What happens | What it shows |
| --- | --- | --- |
| `backlog` (default) | Every Flow is submitted before any executor starts, due together `FLOWER_BENCHMARK_LEAD_SECONDS` later. | The executors' throughput alone, at full contention. Creation is measured separately, on an otherwise idle database. |
| `immediate` | Executors are running and idle. The Flows are submitted, due at once. | Response, and throughput with creation competing for the same database. |

For `immediate`, `FLOWER_BENCHMARK_NOTIFY` chooses whom a submission notifies: `one` executor in turn (the
default), `fixed`, always the same executor, bench-0, `all`, or `off`, when executors only poll. With `fixed` the other
executors learn of work only by polling or from their peers' hints. The notifier calls executors of the same JVM directly, so it has
no transport delay. `FLOWER_BENCHMARK_POLL_MILLIS` sets the poll interval. With the benchmark's usual
100 ms, polling alone already responds within about 100 ms. Compare at the 1,000 ms the executor defaults to as well.
A backlog has no submission notifications when a Flow becomes due.

Set `FLOWER_BENCHMARK_ADAPTIVE_OFFSET=-0.5` to use [adaptive pick-up](pickup-tuning.md) with a local peer group.
It defaults to five outstanding claims and, for immediate submissions, notifying all executors. Override the limit
with `FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY`. Leave `FLOWER_BENCHMARK_REFRESH_AFTER` unset.
`FLOWER_BENCHMARK_NOTIFY` only selects the creator's behavior. Peer hints during draining are independent.
Use page 100, four executors, 50 slots and 20 connections each, 1,000 ms polling and 3,000 immediate
submissions without a rate limit for the workload in the adaptive sweep. Observer reports retain the overall
candidate counts and split page latency and returned rows by FIRST, NEXT and REFRESH.

`FLOWER_BENCHMARK_RANK_ROTATION=r`, from 0 (the default) to the executor count less one, gives bench-i rank
(i + r) mod the executor count in the local group, and so its preferred segment. Nothing else changes: identities,
pools, start order, notification recipients and per-executor counts stay by bench-i. It needs
`FLOWER_BENCHMARK_ADAPTIVE_OFFSET`. Each executor's report line gives its rank as the group sees it.

`FLOWER_BENCHMARK_PARTITION` chooses which of a read's candidates each adaptive executor prefers. It's an experiment for [REL-01](rel-01-design.md#10-interleaved-partitioning-architects-proposal) and needs `FLOWER_BENCHMARK_ADAPTIVE_OFFSET`.
- `contiguous`, the default, is adaptive pick-up v1's slice.
- `interleaved` takes the positions `rank`, `rank + count`, … of the page as read, before shuffling.

Either way the executor shuffles its preferred candidates, then the rest, and pages from the read's last row. The report names the partitioning, and gives each executor's fallback attempts in the window: its attempts on candidates it didn't prefer.

`FLOWER_BENCHMARK_PEER_HINTS=0` turns off the hints executors send each other while draining. The group then only
ranks them. It's independent of `FLOWER_BENCHMARK_NOTIFY`, which is the creator's. The report's `notifications`
line counts submission notifications and the requests they made.

Each executor's report also has a `pick-up:` line: its first successful acquisition, in ms after the window's start
(the first submission, or when the backlog was due); its attempts, wins and losses; its empty candidate reads; and the
submission notifications and peer wake-ups it received. Only the received counts are there with
`FLOWER_BENCHMARK_OBSERVERS=0`. Peer wake-ups are counted by the benchmark's own delivery of the local group's hints,
which mirrors `LocalPickUpGroup`, as the executor doesn't report hints it receives. Both are counted over the observers' window, and a
`peer wake-ups received in the window` line cross-checks their total against the recipients the observers saw sent:
equal but for hints under way as the window opened or closed.

With adaptive pick-up the observer report adds:

| Statistic | Counts |
|---|---|
| `candidate-page-empty\|KIND` | Reads that returned no rows |
| `pickup-signal\|HINT_SENT` and `pickup-hint-recipients` | Peer broadcasts, and the individual wake-up requests they made. A broadcast that found no eligible peer counts with zero recipients. With `FLOWER_BENCHMARK_PEER_HINTS=0` there are none, nor any skipped |
| `pickup-signal\|HINT_SKIPPED_NO_WIN`, `\|HINT_SKIPPED_INTERVAL` | Hints held back for lack of progress or by the 100 ms cooldown |
| `pickup-signal\|HINT_FAILED` | Hints whose delivery threw |
| `pickup-signal\|RESUME_PENDING`, `\|RESUME_REQUESTED` | Rounds that found the executor full, and requests made as capacity returned. Requests coalesce with others pending, so the second is not a count of rounds |
| `pickup-batch\|KIND\|WON` or `\|NONE` | Batches after a read of each kind, with or without an acquisition |
| `pickup-batch-attempted\|KIND`, `-acquired\|KIND`, `-lost\|KIND` | Their attempts, wins and losses |

Every batch has its own read: adaptive pick-up has no cursor budget, so no batch is drained from an earlier read.
Results recorded before the budget was [retired](pickup-tuning.md#cursor-budget-retired) may show a `DRAIN` kind:
batches taken from the last read once the budget was spent, without another query.

`FLOWER_BENCHMARK_WORKLOAD=burst` submits like `immediate`, but in bursts on a fixed schedule:
`FLOWER_BENCHMARK_BURST_SIZE` Flows (100) every `FLOWER_BENCHMARK_BURST_INTERVAL_MILLIS` (2,000), measured from the
first. A burst starts at its scheduled time whatever earlier bursts left, and is late only if submitting the one before
took longer than the interval. It can't be combined with `FLOWER_BENCHMARK_SUBMIT_RATE`. The report adds a summary:
how late the latest burst was, how many bursts were run by one, two, three or four executors, burst drain percentiles,
how much earlier bursts left waiting, and, over bursts every executor took part in, when the last of them joined. `cluster-benchmark-<stamp>-bursts.csv` has one row per burst:

| Column | Meaning |
|---|---|
| `late_ms` | From its scheduled time to its first `create()` |
| `submit_ms` | From its first `create()` to its last acknowledgement |
| `waiting_at_start`, `unfinished_at_start` | Earlier bursts' Flows that hadn't started, or finished, as it started |
| `executors` | Executors that ran its Flows, attributed when each execution starts |
| `unattributed` | Its Flows not attributed to an executor: should be zero |
| `first_step_p50_ms`, `first_step_p99_ms` | `create()` to step a's first run |
| `drain_ms` | From its first `create()` until its last Flow ran step c |
| `joined_ms_i` | From its first `create()` to bench-i's first step a of one of its Flows; empty if bench-i ran none |

`FLOWER_BENCHMARK_SUBMIT_CONCURRENCY` (16) bounds the submissions outstanding, and
`FLOWER_BENCHMARK_SUBMIT_RATE` the submissions started per second. Without a rate, submission outruns execution and
the latencies of `immediate` mostly measure the queue. Set a rate well below the completed Flows/s to measure
response. The creators use connections of their own, that many for each member, besides the executors'.

The report has, each on its own line:

- **creation**, Flows/s, and the latency of each `create()` until its acknowledgement;
- **create() to step a's first run**, for `immediate`;
- **eligible to step a's first run**, and to step c's. A Flow is eligible once it's due, or for `immediate` once its
  submission is acknowledged. An executor may start it a moment earlier, which counts as zero;
- **waiting Flows**: eligible Flows that hadn't run step a as the submissions ended, and how long the oldest of them
  had waited; the longest wait until then and in all; and how long after the submissions ended the last step a and
  the last step c first ran. For `backlog` the submissions end before the window, so every Flow is waiting at its
  start. `cluster-benchmark-<stamp>-waiting.csv` samples every 100 ms from the window's start: `ms`, `waiting` and
  `oldest_ms`. A Flow passed over while others keep arriving shows as a growing `oldest_ms`, which the final counts
  would hide;
- **successful acquisitions**, and from the observers those tried and lost;
- **finished Flows, committed Transitions and committed checkpoints** per second. A submission is no checkpoint. A
  Flow's first and last checkpoints have no Transition;
- **notifications** sent, pick-ups they requested, and rounds run: many requests share a round;
- **database transactions and statements** over the window. For `backlog`, also over the submissions alone: expect one
  `INSERT` a Flow and no F-Locker or Ephemra statement. For `immediate`, the window's counts include the
  submissions. MariaDB doesn't digest prepared executions, so there check the server-wide prepared executions and the
  rows by table.

## Executor death

`ExecutorDeathBenchmarkIT` measures one executor's abrupt death under load, for [REL-01](rel-01-design.md#executor-loss--recovery-checks-and-next-validation). It needs `FLOWER_MYSQL_HOST` and `FLOWER_BENCHMARK`, and uses its own tables, prefixed `cluster_death_`.

How a run goes:
- **Processes.** The victim, `bench-<FLOWER_BENCHMARK_DEAD_RANK>`, runs in a JVM of its own (`DeathVictim`). The three survivors run in the test's JVM.
- **Ranking.** Each executor ranks the members of its own Ephemra snapshot by executor ID (`OwnerRankedPeers`). That fixes which rank dies; membership itself is Ephemra's.
- **No hints.** No executor sends peer hints, and submissions send no notifications.
- **Agreement first.** The Flows are submitted only once every executor agrees on four members and on its own rank. They're all due together, `FLOWER_BENCHMARK_LEAD_SECONDS` (30) later, and the agreement is checked again at the due time.
- **The kill.** After `FLOWER_BENCHMARK_KILL_AFTER` (1,000) distinct Flows have been seen to start, the victim gets SIGKILL. Its death is confirmed when the process exits.
- **Replacement.** Once every survivor's snapshot has dropped the victim, a replacement with the same executor ID starts in the test's JVM.
- **The end.** The run ends when every Flow is FINISHED. It then checks that every Flow ended at the expected version and that no F-Locker resource is left.

Timing:
- Everything is timed on the test JVM's monotonic clock.
- The victim's events are timed as its stdout lines arrive.
- Lines it wrote just before the kill may be lost, so its counts are lower bounds.

What the report gives:
- **Agreement and the kill:** how long the agreement took; at the kill, the observed starts (overshoot included), the victim's last reported state and last successful heartbeat, survivors' outstanding acquisitions, the backlog, and the Flows the victim owned.
- **Membership:** for each survivor, when its snapshot dropped the victim, and separately its first read without it; the same for the replacement joining.
- **Neglected Flows:** the dead rank's rows in each survivor's first adaptive read after the death, taken in SQL order and under that survivor's view, deduplicated.
  - **Excluded:** Flows anyone had acquired by the death, since a read under way at the death may still list them, and Flows the victim owned. Both are counted.
  - **Waiting:** for the rest, the accumulated waiting from the death to their acquisition, the longest wait, and how many are still not acquired at 1, 3, 5 and 7 s.
  - **Timing source:** acquisitions are timed by `ACQUIRED` observer events. Execution starts and first steps are reported separately.
- **Recovery:** when the victim's owned Flows were acquired again and when they resumed, and replays, split between owned and other Flows.
- **Per phase** (due → death → converged → rejoined → finished): starts and lost claims for each executor, JVM CPU, backlog, and wall-clock bounds for aligning external CPU samples.

The CSV files give each Flow, each snapshot change and each phase.

Settings and defaults are those of the partition benchmark: `FLOWER_BENCHMARK_PARTITION`, `_FLOWS` (5,000), `_EXECUTORS` (4), `_CAPACITY` (200), `_PAGE` (100), `_POOL` (20), `_ACQUISITION_CONCURRENCY` (5), `_ADAPTIVE_OFFSET` (−0.5), `_POLL_MILLIS` (1,000) and `_SHUFFLE` (1). Ephemra uses its default timings.

## Prepared statement cache

Five pairs of runs per Vert.x version in December 2026. Each pair compared the cache off and on with the same
code. FIX-02 ran off first in each pair. On 5.2.5 the order alternated, starting with off. Each version's ten runs
were in one session. The two versions were measured at different times, so the comparison between them is
indicative only.

Standalone MariaDB 11.4.5 and the executors shared one machine (Core i7-8550U, eight logical CPUs, Temurin
17.0.21.1+2, `-Xmx512m`). MariaDB ran in Podman with its data on a 1,400 MiB tmpfs, a 128 MiB InnoDB buffer pool,
`innodb_flush_log_at_trx_commit=1`, 820 connections allowed, binary logging and Performance Schema off.
Galera wasn't benchmarked for this comparison.

Each run had a backlog of 2,000 Flows due together after 16 s, submitted 16 at a time without a rate limit or
notifications. Four executors, capacity 50 each, had 20 connections each, two reserved for heartbeats. Page 20,
shuffle on, unrestricted acquisition, no refresh, 100 ms polls, 60 s orphan sweeps, 3 s heartbeats, 10 s expiry
and observers on. No step ran again.

| Median of five runs | 4.5.38 off (FIX-02) | 4.5.38 on | 5.2.5 off | 5.2.5 on |
| --- | ---: | ---: | ---: | ---: |
| Finished Flows/s | 178.0 | 230.6 | 207.4 | 246.4 |
| Finished Flows/s, range | 170.0–190.8 | 221.2–240.8 | 204.7–209.3 | 239.2–250.2 |
| Committed Transitions/s | 534.1 | 691.9 | 622.3 | 739.1 |
| Prepared executions | 49,878 | 49,651 | 49,696 | 49,297 |
| Statements prepared | 49,878 | 915 | 49,696 | 915 |
| Checkpoint connection wait, p99 | 134.2 ms | 100.7 ms | 100.7 ms | 100.7 ms |

The cache won every pair, by 18.5% to 35.3% on 4.5.38 and 15.1% to 21.8% on 5.2.5. On 5.2.5 it raised median
throughput by **18.8%**. Across those ten runs the executors lost 26,008 acquisition attempts to one another for
20,000 finished Flows. That's 1.30 losses per win, a lead for the
[acquisition experiments in Performance.md](../../Performance.md#3-run-the-experiments-in-order).

Turn it on in production: see
[flower-persistence-mysql's README](../../flower-persistence-mysql/README.md#connections). The benchmark still leaves
it off unless `FLOWER_BENCHMARK_CACHE_STATEMENTS=1`, so results compare with earlier ones.

## Pick-up from a large backlog

FIX-14 made each pick-up query read a page of the waiting Flows rather than all of
them. Medians of three alternating pairs with 24,000 Flows, all due at once:

| Measure | Before | FIX-14 | Change |
|---|---:|---:|---:|
| Finished Flows/s | 305.3 | 407.4 | +33.4% |
| Committed Transitions/s | 915.8 | 1,222.1 | +33.4% |
| MariaDB CPU per Flow, ms | 12.988 | 8.851 | −31.9% |
| Candidate query p50, ms | 58.7 | 29.4 | −49.9% |
| Candidate query p99, ms | 134.2 | 117.4 | −12.5% |
| Acquisitions lost to another executor | 32,671 | 23,560 | −27.9% |

The pairs gained 37.8%, 31.1% and 30.5%. MariaDB's CPU per Flow no longer grows with
the backlog: over the first 6,000 Flows it fell from 15.63 to 8.36 ms, over the last
6,000 from 9.99 to 9.16 ms. Every Flow finished, and no step ran twice.

Four executors with capacity 50 and 20 connections each, page size 20, shuffle on,
refresh and notifications off, polling every 100 ms, the statement cache on, a fresh
JVM per run. MariaDB 11.4.5 ran in memory (tmpfs) with a 128 MiB buffer pool, so the
figures leave out the cost of a disk. A run lasts about a minute. Don't compare them
with those of 2,000 Flows, where the JVM's warm-up takes much of the time.

## Fewer statements per Flow

FIX-03 finishes a Flow with two prepared statements instead of six, and FIX-06 claims
one with two instead of three, or loses it with one instead of two. Medians of three
alternating pairs, with the workload and settings of the previous section:

| Measure | Before | FIX-03 and FIX-06 | Change |
|---|---:|---:|---:|
| Finished Flows/s | 414.9 | 461.0 | +11.1% |
| Committed Transitions/s | 1,245 | 1,383 | +11.1% |
| MariaDB CPU per Flow, ms | 8.921 | 8.039 | −9.9% |
| Executor CPU per Flow, ms | 6.990 | 6.294 | −10.0% |
| Acquisitions lost to another executor | 22,986 | 21,375 | −7.0% |

The pairs gained 11.1%, 0.7% and 10.9%. Other programs used more CPU during the second
pair's FIX-06 run than during the other five, and no run was left out. Three pairs give
limited precision, but CPU per Flow fell as well. Every Flow finished, and no step ran
twice.

## Observer trials on the SSD, December 2026

These are preliminary results. The full observer comparison was paused after the Galera cluster
lost its primary component. The [earlier comparison](benchmark-comparison.md) covers node fencing.
The primary measure is committed Flow Transitions per second. Each of the 2,000 Flows contributes
two Transitions and three checkpoints after it becomes due. The third checkpoint records completion.
The acquisition transaction is separate. A picker can try to acquire a Flow and lose the race, so
database transactions per second can rise while fewer Flows finish.

### MariaDB with 180 main connections per picker

At capacity 200, four pickers each received 180 main connections and two dedicated to membership.
MariaDB reached 729 simultaneous connections against a scratch server limit of 820. It finished
the backlog in 76.83 s at **52.1 committed Transitions/s**, 26.0 Flows/s and 145.5 server-wide
database transactions/s. No steps replayed. Two abandoned heartbeats eventually succeeded. No
picker lost its node. The four pickers acquired 425, 310, 918 and 347 Flows.

With 20 shared connections at the same capacity, the observed run delivered 55.4 Transitions/s.
Moving to 180+2 cut mean save checkout from 506 to 29 ms, but mean save body time grew from
339 to 1,024 ms. Mean acquisition body time rose from 352 to 2,052 ms. Body time includes session
setup, SQL round trips and waiting inside the transaction. It does not isolate database lock time.
Both pool size and heartbeat isolation changed in this comparison.

### How to read the observer data

- Database TPS comes from Performance Schema across the server. It includes rolled-back attempts
  and autocommit work. Each member has its own database snapshot interval, which starts about
  500 ms before the due time. Keep Galera members separate because applied work can appear on both.
- The throughput window starts at the common due time and ends at the poll confirming all final
  versions. The latency percentiles end earlier, at each Flow's first run of step `c`. They include
  time waiting in the backlog. They do not measure the latency of one SQL operation.
- Observers run only on the four competing executors. They start after the initial snapshots and
  stop after the ending snapshots and up to five seconds for write callbacks to catch up. That wait
  is outside the throughput window. Heartbeat counts can differ at the edges of these intervals.
- Means below use nanosecond sums divided by sample counts. The histogram reports approximate
  upper bounds. In this harness negative heartbeat validity is clipped to zero. The transaction
  commit histogram includes zeros for attempts that ended before the commit phase. Neither series
  can establish the size of a missed deadline or the latency of successful commits alone.
- Since December 2026 each run also writes `cluster-benchmark-<stamp>-heartbeats.csv`: every executor's
  heartbeat attempts, the abandoned ones' completions, the Ephemra store's statements, attempts to
  establish a node and losses, one row each, in milliseconds since the window's start on the monotonic
  clock, and as `at_epoch_ms` on the wall clock, to line up with external samples such as `wsrep_*`
  counters; the report gives the window's start in epoch milliseconds. The aggregates above are
  unchanged. A row's time is when its observer callback ran. A heartbeat's `start_ms` is its send,
  derived as its decision less the validity it used; `decision_lag_ms` is the time from its completion
  to its decision. Matching a statement to its attempt by `start_ms` is approximate: within one
  executor, take the attempt sent closest before the statement's start, not the next by order, as an
  abandoned attempt keeps running and its statement can end after the next attempt's. The two starts
  differ by the hand-off to the pool and callback overhead. Rows are kept in memory and written after
  the run; an abandoned operation that ends after the window isn't there. An abandoned operation's
  completion has `matched`: `MATCHED` if it updated the node's row, `UNMATCHED` if it ran but matched
  none, `UNAVAILABLE` if it failed; its `outcome`, `SUCCEEDED` or `FAILED`, says only whether it ran.
  The counts add `abandoned-heartbeat-matched|<matched>[|AFTER_DEADLINE]`. Runs before this have no
  `matched` column, and can't tell whether an abandoned heartbeat that succeeded updated its node's
  row. `MATCHED` is the database's side only. Since abandoned successes renew the instance, `matched`
  reads `MATCHED|RENEWED` for one that did, and the counts add `abandoned-heartbeat-renewed`. One
  handled after the deadline, or once the instance was lost, renews nothing. `AFTER_DEADLINE` is
  against the deadline that stood at its send, `RENEWED` against the one when it completed, which an
  earlier abandoned success may have moved: a row can show both.

## Capacity 200 with production and stress timings

**Keep production timings for throughput comparisons.** On two Percona XtraDB Cluster 8.4.13 members
on the SSD host described below, the four pickers kept their original memberships with Ephemra's
defaults. Under stress timings all four gave up membership repeatedly. Both runs used the current
acquisition path without the Ephemra node fence, 20 shared connections per picker and pages of 20.

| Timing profile | Heartbeat / expiry | Seconds to confirmed finish | Committed Transitions/s | Acquisitions | Replayed steps | Local ABANDON events |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Production | 3 s / 10 s | 72.08 | 55.5 | 2,000 | 0 | 0 |
| Stress | 250 ms / 5 s | 76.39 | 52.4 | 2,555 | 394 | 40 |

Each run committed 4,000 Transitions and 6,000 checkpoints after the Flows became due. Both members
confirmed all 2,000 Flows and the reference Flow at version 5 with no resources left. The production
pickers acquired 495, 492, 504 and 509 Flows. Picker logs show 517 missed heartbeat deadlines and
530 withheld heartbeats under stress, compared with zero of either under production timings.

These are single trials. The timing profiles also change sweep cadence and the local safety margin.
The older results below timed the last step's first run. This comparison waits for the database to
confirm every final checkpoint.

### Where heartbeats waited

Two additional stress trials used a temporary build that timed connection checkout and the subsequent
heartbeat query separately. Each picker had 20 connections in total. The split reserved two for
establishment and heartbeats, leaving 18 for Flow work and sweeps.

| Pool | Heartbeat calls | Checkout over 250 ms | Query over 250 ms | Local ABANDON events | Replayed steps | Transitions/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | 651 | 470 | 6 | 44 | 311 | 46.9 |
| Split | 976 | 0 | 31 | 2 | 4 | 48.6 |

Median checkout fell from 464 ms to 0.06 ms. Both remaining losses were on the same member.
Their longest heartbeat queries took 4.12 s each after checkout, exceeding the stress profile's
4 s local validity. Query timing includes client scheduling and the server round trip. It cannot
identify a row lock as the cause. Ephemra's combined heartbeat and establishment counters recorded
528 abandoned and 617 withheld operations with the shared pool, versus 31 and 56 with the split.

Reserve connection capacity when checkout delays threaten membership. Keep monitoring query latency
as well. The diagnostic runs used 85 s and 120 s of seeding lead respectively. An earlier split trial
timed out during seeding and produced no measurement.

### Dedicated pool in the standard benchmark

With `FLOWER_BENCHMARK_AGGRESSIVE=1`, `FLOWER_BENCHMARK_CAPACITY=200` and
`FLOWER_BENCHMARK_HEARTBEAT_POOL=2`, each picker used 18 main connections and two for Ephemra
establishment and heartbeats. On the same two-member Percona setup, the 2,000 Flows finished in
83.34 s at **48.0 committed Transitions/s** and 72.0 checkpoints/s. The pickers acquired 525, 511,
464 and 500 Flows. No picker lost membership and no step ran twice. Both members had zero resources
left and all records at version 5.

Picker logs still showed 40 missed heartbeat deadlines and 30 withheld heartbeats. The earlier
instrumented split run had two membership losses at similar throughput. Treat the dedicated pool
as protection against connection starvation. Slow queries can still exhaust the local loss budget.

## First comparison after removing the node fence

See the [same-harness comparison](benchmark-comparison.md) for individual SSD runs.

With the updated seeder on both builds, the fenced MySQL run reached 26.5 Flows/s and the
unfenced build with direct inserts reached 32.7 Flows/s, **23% higher**. The last step ran after
75.38 s and 61.25 s respectively. The fenced run had four repeated steps and three pickers
lost membership. The updated run had neither. These are single runs, and the variation between
the two fenced measurements below is a reason to repeat them before forecasting capacity.

On MySQL 8.4.11 at capacity 50, the updated build processed **32.7 Flows/s** versus 29.8 in the
original baseline. The last step ran after 61.25 s versus 67.11 s. Both runs had zero repeated steps
and zero local membership losses. The new pickers acquired 473, 496, 533 and 498 Flows. All 2,001
records including the reference reached version 5. The new run peaked at 82 connections.

This comparison includes the direct insert in F-Locker and the seeder pool fix. It cannot isolate
the benefit of removing the node fence. Even in the new run, picker heartbeats missed the 250 ms
deadline 336 times. Check membership under load before scaling up.

## SSD baseline with the Ephemra node fence

**Start with a pick-up capacity of 10 per executor for this workload.** Among the three settings,
it drained the backlog fastest on each database and avoided membership losses and replays. Each cell
represents one run, so treat small speed differences cautiously. Raising capacity to 200 made every
database slower and every executor lost membership at least once. A workload with longer steps or
substantial application I/O needs its own measurement.

Times are in seconds from the scheduled due time. Losses count local `ABANDON` events for the four
pickers. Replays count extra step executions. The [baseline CSV](benchmark-baseline.csv) includes
per-executor acquisitions, heartbeat timeouts, seeding times and Galera counters.

| Database | Capacity | Flows/s | Saves/s¹ | p50 | p90 | p99 | Last | Replays | Losses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| MariaDB | 10 | 33.4 | 100.3 | 29.43 | 53.86 | 59.27 | 59.80 | 0 | 0 |
| MariaDB | 50 | 31.5 | 94.5 | 30.95 | 57.17 | 62.95 | 63.49 | 3 | 1 |
| MariaDB | 200 | 21.2 | 63.6 | 45.06 | 84.16 | 93.69 | 94.29 | 668 | 67 |
| MySQL | 10 | 30.8 | 92.3 | 32.49 | 58.59 | 64.41 | 64.99 | 0 | 0 |
| MySQL | 50 | 29.8 | 89.4 | 33.30 | 60.35 | 66.60 | 67.11 | 0 | 0 |
| MySQL | 200 | 22.3 | 67.0 | 41.30 | 78.47 | 88.68 | 89.59 | 768 | 67 |
| Percona | 10 | 24.3 | 73.0 | 41.08 | 74.80 | 81.47 | 82.19 | 0 | 0 |
| Percona | 50 | 23.6 | 70.8 | 41.07 | 75.48 | 83.85 | 84.75 | 21 | 28 |
| Percona | 200 | 19.6 | 58.7 | 56.07 | 93.46 | 101.63 | 102.28 | 341 | 66 |

¹ Estimated using only the three saves remaining per Flow at the due time. See [measurement details](#what-the-older-numbers-mean).

### How work was distributed

Executors poll independently, in due time and Flow key order. Each one can attempt up to
`maxRunning - reservations.size()` new acquisitions in a round. A picker can lose a race and try
again in a later round. There is no round robin, minimum share or balancing by estimated CPU cost.
Direct starts bypass the pick-up limit.

At capacity 10, the four MariaDB pickers acquired 517, 538, 480 and 465 Flows. At capacity 50 on
MySQL, the counts were 463, 476, 648 and 413. Neither run had replays. Faster pickers can keep doing
more work. Compare completion latency and the oldest due Flow alongside acquisition counts. In runs
with membership loss, acquisitions can include repeated ownership of the same Flow.

### What happened at capacity 50

All three SSD runs passed their correctness checks. **On Percona, all four executors lost membership
and 21 steps ran again.** The summary flags an executor if its final node differs from its starting
node. Counting the `ABANDON` events in the test log revealed 28 losses across those four executors
(6, 8, 8 and 6). MariaDB logged one loss and three repeated steps. MySQL logged neither.

The distinction matters for application code. The final checkpoint can be right even when a step
runs again. For example, if a step sends a payment request and loses ownership before saving, the
next owner may repeat the request. Use a stable idempotency key for the logical payment across retries.

### Where acquisitions wait

Each executor can start several acquisitions in one poll. Each acquisition updates `fence_count` on
that executor's Ephemra node before locking a Flow resource and reading the Flow row. The transaction
keeps the node row locked through commit. Other acquisitions by that executor queue behind it, even
for unrelated Flows. Heartbeats update the same row and use the same pool.

During pick-up, I sampled `information_schema.INNODB_TRX` roughly every four seconds. At capacity 50,
822 of 895 MySQL lock-wait observations were node fence updates and 54 were heartbeat updates. On
Percona, those counts were 925 and 88 out of 1,039 across both members. A long wait can appear in
multiple samples. These counts describe which statements were waiting, not the number of distinct
blocked transactions. Sampling began after the first MariaDB run.

The logs show heartbeats missing their 250 ms deadline. Once two abandoned operations were still
outstanding, Ephemra withheld further attempts. With a five-second expiry and a one-second safety
margin, a picker has four seconds of local validity from its last successful heartbeat's send time.
The lock samples explain why a busy executor can struggle to renew. They cannot separate time spent
waiting for a connection from time spent waiting for the row on any particular missed heartbeat.

### What the foreign key already protects

A separate probe omitted the Ephemra node fence on a two-member Percona 8.4.13 cluster with Galera
4.29. It used the real `GuardedTransactions.run`, F-Locker schema and F-Locker methods, with simplified
node, mapping and Flow tables. It exercised the cleanup sequence through `unlockAll`, mapping removal,
lock deletion and node deletion. Both transactions reached the commit barrier before either proceeded.
Each case ran three times with each member in the acquiring role.

| Competing operation | Committed first | Loser received 1213 | Both members had expected ownership |
| --- | --- | ---: | ---: |
| Create and acquire | Acquisition | 6/6 | 6/6 |
| Create and acquire | Cleanup | 6/6 | 6/6 |
| Pick up existing Flow | Acquisition | 6/6 | 6/6 |
| Pick up existing Flow | Cleanup | 6/6 | 6/6 |

When acquisition committed first, the lock and ownership survived the losing cleanup attempt. When
cleanup committed first, creation rolled back entirely or the existing Flow remained unowned.
This supports an experiment in the full executor. The probe did not exercise voter decisions, retries,
or dispatch of application steps. The baseline above uses the original node fence.

### How to validate removal of the acquisition fence

**Test whether normal creation and pick-up can safely rely on F-Locker's foreign key.**
In the same transaction that acquires ownership, F-Locker checks the executor's lock and writes
`resource.lock_id`, which references that lock. Both node cleanup paths call `unlockAll`, remove the
executor mapping and delete the lock in one transaction. A successful cleanup must leave no
resource referencing that lock. A failed cleanup must roll back, including the node deletion when
a voter performs it.

1. Add end-to-end races for normal creation and pick-up versus voter deletion and voluntary loss.
   Test both commit orders on different Galera members. Also test transactions that begin after
   cleanup, and a queued acquisition from an old instance after rejoin. Use the real guarded paths.
2. In an experimental branch, omit only the node fence from `ClusterStoreHook.create` and
   `ClusterExecutor.acquire`. Preserve the local node checks, acquisition transaction, foreign keys
   and guarded commit. Keep the first-write failure case separate because it creates no resource.
   Leave Ephemra's public fence and F-Locker's generation checks on saves, releases and final
   deletes intact. A foreign key cannot distinguish two ownership periods of the same lock.
3. Verify the loser never starts work from a failed acquisition. When acquisition wins first,
   require eventual release by cleanup and reject late saves. Check both members for orphaned rows,
   leaked reservations and incorrect versions. Rerun the crash, partition, shutdown and unknown
   commit tests. Check that proxy markers still hold the intended transactions after the SQL changes.
4. Compare the original and experimental versions on the same host with the same settings.
   Alternate at least three trials each at capacities 10, 50 and 200. Compare throughput, p99,
   heartbeat timeouts, membership losses and replays. Include a workload with longer steps too.

If that change fails the safety checks or leaves substantial queueing, test a separate limit of
1, 2 or 4 concurrent acquisitions per executor. Refill slots as transactions settle. Keep
`maxRunning` as the budget for executions. A smaller page alone does not enforce this limit,
since one poll can request more pages before earlier acquisitions finish.

## What the older numbers mean

For the results on this page, all from before the workload changed:

- **Flows/s** divides 2,000 by the time from the common due time to the last Flow's first run of `c`.
  The clock stops before that Flow's last two saves. The test separately waits for every final commit.
- **p50, p90 and p99** include time spent waiting in the backlog. A high p99 here can mean a Flow waited
  for its turn. It says little about how long one SQL statement or one running step takes.
- **Saves/s** in the table uses three saves per Flow over the same interval. The benchmark prints five,
  counting two saves made during seeding. The table estimates the rate for work remaining when the Flows
  became due. Neither rate measures the exact interval between database commits.

| When | Committed checkpoints | Store version |
| --- | --- | --- |
| Before the due time | Before the Flow, after step `a` | 2 |
| During recovery | After `b`, after `c`, after the Flow | 5 |

One extra reference Flow runs uninterrupted. Its final version supplies the expected save count.
The database should contain 2,001 finished records at version 5 and no outstanding resources. The
benchmark counts repeated step executions separately. A correct final version alone cannot rule out a replay.

## Test machine and setup

| Component | Configuration |
| --- | --- |
| CPU | Intel Core i7-8550U, 1.80 GHz nominal, 4 cores, 8 logical CPUs available to Java |
| Memory | 15.4 GiB visible to Linux, no JVM cgroup memory limit |
| SSD | Intel SSDPEKKF256G8L, 238.5 GiB NVMe, ext4 over LVM and LUKS |
| Runtime | Linux 6.12.117+deb13-amd64, Temurin 17.0.21.1+2, Gradle 8.14.8 |
| Clients | Four executors in one test JVM, TCP over IPv4 loopback |
| Topology | One measured workload at a time. Both Percona members share the host and SSD, two executors per member. |

All executors and database processes compete for the same CPU, memory and storage. Galera replication
uses loopback too. A production deployment with separate machines will have different network latency,
CPU contention and storage queues. Treat these numbers as measurements of this setup.

The observer matrix used Debian 13.8 on this host, 96 MiB of InnoDB buffer pool per server and
Performance Schema enabled. The data directories lived on the NVMe filesystem under the home
directory. The temporary reports used `/tmp` on tmpfs. The general query log was off.
MariaDB 11.4.5 had binary logging off. MySQL 8.4.13 and Percona 8.4.13 used binary logging.
All used `innodb_flush_log_at_trx_commit=1`. The first 180+2 MariaDB trial ran between MySQL
trials with the MySQL server idle.

The matrix used 20 connections per picker, pages of 20 candidates, a 100 ms poll interval, a
one-second sweep and a 120 s seeding lead. Twenty temporary executors each seeded 100 Flows
in batches of ten. The separate pool sweep changes the connection budget.

### Historical SSD baseline settings

The earlier baseline used 250 ms heartbeats and a five-second expiry threshold.

| Database | InnoDB buffer pool per server | Binary log | Configuration |
| --- | ---: | --- | --- |
| MariaDB 11.4.5 | 128 MiB | Off | Standalone |
| MySQL 8.4.11 | 128 MiB | On | Standalone, `sync_binlog=1` |
| Percona XtraDB Cluster 8.4.13 | 64 MiB | On | Galera 4.29, strict mode ENFORCING, `sync_binlog=1` |

All servers used `innodb_flush_log_at_trx_commit=1`. Both Percona members reported Primary, Synced
and ready in a cluster of size two before the test. The different binary logging, buffer sizes and
replication work matter when comparing products. Compare capacities within one configuration first.

### Memory-backed comparison

The preliminary MariaDB run at capacity 50 used a 7.7 GiB `tmpfs` and a 65-second seeding lead.
It reached 31.7 Flows/s, with p50 of 32.61 s, p99 of 62.45 s and no replays. The SSD run reached
31.5 Flows/s. These single observations are close, but the membership outcomes differed. They do
not establish how a different workload or a durable, replicated deployment will perform.

## Connection sizing

The original standalone MariaDB run with `max_connections=151` failed during seeding. The client reported a
closed connection and the test log contained server error 1040, “Too many connections”. Raising the
scratch server limit to 600 allowed the test to proceed. The four pickers alone account for at most
80 connections, but that figure misses the peak.

In the original benchmark, each seeder got its own pool. Stopping a seeder shut down its executor
while its pool remained in the benchmark’s list until final cleanup. Idle connections can live for 30 seconds. A fast seed can overlap
many pools, so the connection peak depends on seeding speed. The first successful MariaDB run on
`tmpfs` reached 281 connections.

The updated benchmark closes each seeder's pool as soon as its executor shuts down. Check
`Max_used_connections` on each server when changing the pool size or executor count.
Use a dedicated scratch instance with headroom or lower `FLOWER_BENCHMARK_POOL` and record the change.
The four MariaDB observer trials completed with `max_connections=151` after the seeder fix.
The temporary increase to 600 applied to the server. The benchmark still budgets 20 client
connections per picker. Reserving two for node creation and heartbeats leaves 18 for other work.
That split isolates membership traffic from the main pool's queue. A slow database can still delay both.

## Membership timing

The benchmark defaults to Ephemra's 3 s heartbeat, 10 s expiry threshold and 3 s safety margin,
giving 7 s of local validity. Stress mode uses 250 ms, 5 s and 1 s respectively, leaving
4 s of local validity. A local withdrawal is distinct from voters deleting a node. Increasing
timeouts may hide queueing while increasing crash recovery time. Test these settings separately.

## Galera networking for the three-host lab

**Use `podman run --network=host` on all three MariaDB Galera members** for benchmark and soak runs on these dedicated machines. Keep one member per machine, omit port publishing (`-p`), and configure each member's listen and advertised addresses for its own LAN interface. Keep the host firewall in place. Restrict replication and state transfer to the peers and SQL to the intended clients. [Podman's host mode](https://docs.podman.io/en/v5.4.2/markdown/podman-run.1.html#network-mode-net) shares the host network namespace and exposes local services to the container. This recommendation is specific to the trusted lab.

On 1 January 2027 we repeated [Galera issue #701](https://github.com/mariadb-corporation/galera/issues/701) on three separate hosts with MariaDB 11.4.5 and rootless Podman 5.4.2. Each trial stopped the third member cleanly, committed 100 individual 2 KiB inserts on the writer, and restarted the third member on its existing volume.

| Network during rejoin | Synced | Connection reset (104) |
|---|---:|---:|
| All three on host networking | 3/3 | 0/3 |
| All three on `pasta`, no extra peer mappings | 0/3 | 3/3 |

We could not reproduce the reset with host networking in these trials. After each failure, switching only the returning member to host networking restored sync on the same volume with no further application writes. One additional unchanged `pasta` retry failed and is excluded from the table. The trials ran sequentially and recovery changed the remaining transfer range. The results support the workaround but do not identify which component reset the connection.

After a restart, check **every member** before admitting benchmark traffic. Run the following query locally on each member.

```sql
SHOW GLOBAL STATUS WHERE Variable_name IN (
  'wsrep_cluster_status', 'wsrep_cluster_size', 'wsrep_local_state_comment',
  'wsrep_connected', 'wsrep_ready', 'wsrep_cluster_state_uuid'
);
```

Require `Primary`, size `3`, `Synced`, both flags `ON` and the same cluster state UUID on all three. A joiner can still answer SQL after incremental state transfer (IST) fails. If its log says `Receiving IST failed, node restart required`, save the donor and joiner logs plus these status values before restarting the affected member. Keep the healthy Primary component running.

## Database endpoints (SOAK-02)

The benchmark and the soak share one endpoint list, `BenchmarkEndpoints`, described in
[the soak's docs](soak.md#endpoints-soak-02): `FLOWER_DB_ENDPOINTS=host:port,...` for any number of members, or the
legacy `FLOWER_MYSQL_HOST` and `FLOWER_GALERA_HOST_2`. Malformed, duplicate or ambiguous lists are refused before
anything connects. The report records the endpoints without credentials.

- **Submissions:** Flow `i` goes through endpoint `i mod N`, by a creator of its own with
  `FLOWER_BENCHMARK_SUBMIT_CONCURRENCY` connections. The concurrency limit stays global. The benchmark has no
  retries: a failed submission fails the run. Legacy one- and two-member runs submit exactly as before.
- **Executors:** executor `i` connects to endpoint `(i + FLOWER_DB_EXECUTOR_OFFSET) mod N`, offset 0 by default, as
  before. With four executors on three members, offsets 0, 1 and 2 rotate the extra executor (2+1+1).
  `FLOWER_BENCHMARK_EXECUTORS=6` puts two on each.
- **On endpoint 0:** the tables, the reference Flow and its executor, the invalid records and the counts. With
  scheduled Flows, it first waits until every submitted Flow is visible there, every 100 ms for at most 30 s, since
  on Galera another member's may not be applied yet: the invalid records' update and the window's version baseline
  need them all. The wait, if any, is printed.
- **Reported per endpoint:**
  - executors placed, with members that have none flagged;
  - the creator side: Flows submitted through it;
  - the executor side: Flows first started by its executors, and, with observers, final saves committed;
  - certification failures and brute-force aborts on Galera, and connections refused at the limit, all over the
    window;
  - the database activity, as before.

## Reproduce the run

Use the same benchmark source on both revisions when comparing the acquisition change. The benchmark
uses Ephemra's default timings, those production uses: measure throughput with them. Set
`FLOWER_BENCHMARK_AGGRESSIVE=1` for a stress run with the timings above, 250 ms heartbeats and a 5 s
expiry. Only `1` turns it on. Set `FLOWER_BENCHMARK_HEARTBEAT_POOL` to reserve that many of each
competing executor's `FLOWER_BENCHMARK_POOL` connections for its heartbeats, in a pool of their own;
the default, `0`, shares one pool. The historical SSD baseline and first node-fence comparison used
aggressive timings before they became opt-in.

The competing executors report to counting observers, every module's, by default: the report adds
what they counted over the same window, together and per executor, with each executor's `health()`
at the window's end, and a CSV of every count next to the report. Two cross-checks compare them with
the database: committed checkpoints against committed `UPDATE` and `FINAL` writes, and the executors'
acquisition counters against `ACQUIRED` acquisitions. Set `FLOWER_BENCHMARK_OBSERVERS=0` to run
without observers, as every run before them did. Compare the two for the observers' cost; with
observers, numbers aren't strictly comparable with older runs. The creators are never observed.

Set `FLOWER_BENCHMARK_SHUFFLE=1` for the competing executors to try each pick-up page's Flows in random
order, or `0` for due order. Unset, they use the executor's default, random. Each report says which it
used, so the two can be compared with one build. Earlier reports don't say: due order up to `30a5e39`,
random from `99fae61`.

Set `FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY` to limit how many acquisitions each competing executor has
outstanding at once (`maxConcurrentAcquisitions`), e.g. `1` for one at a time. Unset, there's no limit, the
executor's default and what every earlier run had. Each report says which, and the most any executor had
outstanding at once since it started; the benchmark fails if that's over the limit.

A limit changes one more thing: an acquisition that didn't get its Flow gives its capacity back within the round.
Without a limit, a round stops once it has tried as many Flows as it had capacity for. To tell the two effects
apart, also run with the limit equal to `FLOWER_BENCHMARK_CAPACITY`: it restricts nothing further, so it differs
from an unset one mostly in that.

Set `FLOWER_BENCHMARK_REFRESH_AFTER` as well for each executor to read a page again once that many of its candidates
were tried (`refreshCandidatesAfter`). It needs an acquisition limit, and does nothing unless `FLOWER_BENCHMARK_PAGE`
is larger. Each report says which. Among the observers' counts, `candidate-query` is how many candidate queries ran,
those reading a page again included, `candidate-query-latency` how long each took, the wait for a connection
included, and `candidate-query-returned` the rows returned: compare their cost with the losses saved.

`FLOWER_BENCHMARK_MERGE_LAST_SAVE=1`, the default as in `ClusterExecutor`, makes each Flow's final save in place of
its last step's (`mergeLastStepSave`, FIX-12); `0` makes both. Each report says which. A merged Flow commits four
checkpoints rather than five, and still three Transitions: compare Transitions/s or Flows/s, not checkpoints/s. The
report cross-checks the Transitions derived from the checkpoints with those the writes report.

`FLOWER_BENCHMARK_FIRST_CHECKPOINT=1`, the default as in `ClusterExecutor`, has each acquisition of a submitted Flow
write its `BEFORE_FLOW` checkpoint (`firstCheckpointInAcquisition`, FIX-12C); `0` leaves it to the Flow's own save.
Each report says which, and how many acquisitions wrote one. That checkpoint is still committed and counted, one
transaction less: the checkpoint cross-check adds the acquisitions that wrote one (`acquisition-first-checkpoint`) to
the committed UPDATE and FINAL writes, both when the observers' window waits to catch up and in the report. Compare
Transitions/s or Flows/s, and commits per Flow.

Set `FLOWER_BENCHMARK_CACHE_STATEMENTS=1` for each connection of the competing executors to keep its prepared
statements and reuse them, or `0`, the default, to prepare each anew for every execution, as every earlier run did.
Their heartbeat connections follow the setting too. The creators' never cache, so submission stays comparable. Each
report says which, and for each member how many statements were prepared next to how many were executed. A connection
prepares each statement on first use, also inside the measured window, so a cached run starts partly cold. Its share
of prepares shows how much. Leave the cache off when measuring a change to the SQL.

Run from the Poplavok root against a scratch database. The test drops and recreates tables with the
`cluster_bench_` prefix. Configure `FLOWER_MYSQL_DATABASE`, `FLOWER_MYSQL_USER` and
`FLOWER_MYSQL_PASSWORD` if they differ from the test defaults. Set `FLOWER_MYSQL_PORT` for the first
server. For Percona, also set `FLOWER_GALERA_HOST_2` and `FLOWER_GALERA_PORT_2` to a different,
synchronized member. Unset both variables for a standalone server. For any number of members, set
`FLOWER_DB_ENDPOINTS` instead (see [Database endpoints](#database-endpoints-soak-02)).

```sh
export FLOWER_MYSQL_HOST=127.0.0.1 FLOWER_BENCHMARK=1
export FLOWER_BENCHMARK_FLOWS=2000 FLOWER_BENCHMARK_EXECUTORS=4
export FLOWER_BENCHMARK_PAGE=20 FLOWER_BENCHMARK_POOL=20
export FLOWER_BENCHMARK_LEAD_SECONDS=120
for capacity in 50 10 200
do
  FLOWER_BENCHMARK_CAPACITY="$capacity" gradle :flower-cluster:test --rerun \
    --tests com.flower.cluster.ClusterBenchmarkIT || break
done
```

For the effect of notifications, submit to running executors at a rate they sustain, with and without:

```sh
export FLOWER_BENCHMARK_WORKLOAD=immediate FLOWER_BENCHMARK_CAPACITY=50
export FLOWER_BENCHMARK_SUBMIT_RATE=50 FLOWER_BENCHMARK_POLL_MILLIS=1000
for notify in off one all
do
  FLOWER_BENCHMARK_NOTIFY="$notify" gradle :flower-cluster:test --rerun \
    --tests com.flower.cluster.ClusterBenchmarkIT || break
done
```

Check that one test ran with zero skips. The benchmark writes timestamped reports under
`flower-cluster/build/benchmark/`. Label each report with the database product and ports. Both
Percona members can appear as `127.0.0.1` in the output. The first counter belongs to the first
configured member. The counts combine certification failures and brute-force aborts across the
whole server, so keep unrelated traffic off the cluster.
