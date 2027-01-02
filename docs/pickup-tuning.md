# Choosing pick-up settings

## Using adaptive pick-up

This is opt-in. With no adaptive setting, unrestricted, limited and fixed-refresh configurations keep their existing behavior. To share hints in one JVM, create a group per queue of compatible Flow types.

```java
LocalPickUpGroup group = new LocalPickUpGroup();
// Pass the same group to each builder before building and starting the executors.
builder.adaptivePickUp(group);  // offset −0.5, five outstanding claims per executor
// After starting the workers, publish the group in stable order.
group.setExecutors(List.of(first, second));
creatorBuilder.notifier(group);
```

Call `setExecutors` again when the roster changes. The group skips instances that are no longer current. For local ranking without peer broadcasts, use `builder.adaptivePickUp(group::position)`. Submission notifications are configured separately. Use `builder.adaptivePickUp(group, 0.0).maxConcurrentAcquisitions(4)` to change the offset and limit. A fixed `refreshCandidatesAfter` setting cannot be combined with adaptive mode.

Across JVMs, `PickUpPeers.EPHEMRA` ranks the current instance among all node IDs in the last voter snapshot. It is a restricted implementation: it counts instances serving other Flow types, and stale instances until they are deleted, which shrinks batches. A missing snapshot, including on every non-voter, gives a single participant, which tries up to 67 of 100 rows from the front. Use it only for voting executors serving the same Flow types. Use `LocalPickUpGroup` for benchmarks. Explicit acquisition groups, counting the executors that compete for the same work whether or not they vote, are a separate task. For mixed groups supply a nonblocking `PickUpPeers` that returns a position among eligible executors. The Ephemra adapter does not deliver network notifications. A custom transport can implement `notifyOthers` and call `requestPickUp()` at the receiver.

Each page uses one position for both segment order and batch size. With shuffling off, the preferred segment still goes first, with SQL order preserved within it and the remainder. The cursor always uses the original SQL order. A worker waits for all outstanding attempts before refreshing, then reads again from the same cursor, with no limit on attempts per cursor and nothing remembered from earlier reads: see [the cursor budget, retired](#cursor-budget-retired). It reads the page after only once a batch got through its whole read. A round that acquired something and ended at capacity requests another round as capacity returns, even without an observer. So does any round that finds the executor full. A worker can drain the queue alone.

The first measurements below used a scratch build. The port uses a membership view instead of hard-coded ranks, and guards against repeated hints on unclaimable pages. That guard was not part of the scratch build. Measurements from [the integrated build](#integrated-adaptive-pick-up-27-december-2026) on used the port. With `FLOWER_BENCHMARK_ADAPTIVE_OFFSET` set, the benchmark notifies all executors on submission by default, so set `FLOWER_BENCHMARK_NOTIFY` explicitly in control runs. A nonempty read can notify peers at most every 100 ms. Another notification requires a local win since the last one, a poll round, or a round whose first page was empty. The database still decides ownership.

### Partition, failure backoff and invalid records

Each executor prefers every `count`-th row of the page, from the one at its rank: `PickUpPartition.INTERLEAVED`, the default. `builder.pickUpPartition(PickUpPartition.CONTIGUOUS)` keeps adaptive pick-up v1's contiguous slice. Contiguous slices lose about half as many claims and were slightly faster on healthy work. Interleaving spreads work more evenly, keeps every executor productive when failing Flows are concentrated in one slice, and when an executor dies leaves one row of its share waiting rather than a quarter of a page. The [REL-01 design](rel-01-design.md#implementation-28-december-2026) gives the figures.

An adaptive executor counts a batch as failing when it acquires nothing and at least one attempt ends in `FAILED`, `CONFLICT` or `OUTCOME_UNKNOWN`. The first failure adds no delay. At a count of two the executor waits 10 ms before reading again. Each further failing batch doubles the delay up to the smaller of the poll interval and one second. A win resets the count. Batches lost only to other executors leave it unchanged. Polls and requests during a wait are answered after it.

A Flow whose stored record can't be used, such as one saved at a checkpoint name this version doesn't know, fails the same way at every attempt. An adaptive executor tries it once and then skips it for `unresumableBackoff`, 5 minutes by default, as it skips a Flow it couldn't resume, and while that round still reads its page, even if the deferral expires sooner. A page full of such records is passed, and the Flows behind it are picked up. Each executor finds each one for itself, at the cost of one attempt. A repaired record waits out its deferral. Acquisition events give each `FAILED` outcome a class: `INFRASTRUCTURE`, `INVALID_RECORD` or `UNCLASSIFIED`.

Each executor tracks failures separately for each Flow. After two `FAILED` acquisitions of that Flow classified as `INFRASTRUCTURE` or `UNCLASSIFIED`, the executor skips it for 2 seconds. A further such failure defers it again while the streak lasts. Acquiring the Flow, losing it to another executor or finding it no longer running clears the streak. An invalid record clears the streak and uses the longer deferral above. A conflict, unknown outcome or lost lock leaves the streak unchanged. The streak expires after 10 seconds without a failure. An attempt started within that interval still counts if it fails later. `ClusterObserver.onFlowDeferred` reports each 2-second deferral.

Until a batch wins, the round keeps skipping these Flows while it still reads their page. A win lets it reconsider those whose deferral has ended. At round end the executor schedules a pick-up request for the earliest expiry among the Flows it still skips under this 2-second rule. If one has already expired, it requests pick-up promptly. One timer can cover several Flows. The request can arrive before the next poll. Actual acquisition still depends on membership, capacity, failure backoff and candidate selection.

When the current membership's failing-batch count is zero, the executor sizes an adaptive batch from the rows it would try. It excludes deferred Flows, other rows skipped this round and Flows reserved or running here. This reduces competition for the few eligible rows on a mostly deferred page. A positive count restores full-page sizing to keep a failing page from taking longer to pass. A win resets the count. Passing a page skipped entirely for invalid or unresumable records restores the count on entry to that page if its failing batches involved only invalid records. A win on the page resets that baseline to zero.

**Known limitation.** In the [HP EliteDesk benchmark](01-hp-elitedesk-temporal-comparison.md), the first 90 of 20,000 Flows repeatedly failed acquisition for 30 seconds. They occupied 90 of the first page's 100 positions. With interleaving, healthy throughput was 1,547 Transitions per second, 13.1% below the healthy control after excluding those same 90 IDs from both runs. The failing rows stay at the front of every page, so each read offers only the few rows behind them, and executors read more often. With contiguous slices, single executors stalled for up to 20.5 seconds in that benchmark, against under 345 ms interleaved. Keeping deferred Flows out of the page entirely is designed but deferred until after this release: see the [C2 design](c2-design.md) and the [REL-03c analysis](rel-03c-analysis.md#12-rel-03e-c1a-validated-on-big50-28-december-2026).

## Live submissions

For live traffic use running executors and a 1,000 ms fallback poll. The adaptive in-process benchmark profile wakes all eligible executors by default. Use the existing one-recipient profile below as the control. The executor already defaults to a 1,000 ms poll. The benchmark still defaults to a backlog and 100 ms polling.

```sh
export FLOWER_BENCHMARK_WORKLOAD=immediate FLOWER_BENCHMARK_NOTIFY=one
export FLOWER_BENCHMARK_POLL_MILLIS=1000 FLOWER_BENCHMARK_SUBMIT_RATE=50
export FLOWER_BENCHMARK_EXECUTORS=4 FLOWER_BENCHMARK_CAPACITY=50 FLOWER_BENCHMARK_POOL=20
export FLOWER_BENCHMARK_PAGE=100 FLOWER_BENCHMARK_SHUFFLE=1
```

Use the [benchmark setup](benchmark.md) with an isolated test database. Start at 50 submissions/s only if all configurations can sustain it. Use a lower common rate if a queue grows. Compare 100 ms polling alone, 1,000 ms polling alone and 1,000 ms with one notification. Keep the same rate, number of executors and acquisition settings. Compare p50 and p99 from create to first step and from acknowledgement to first step. Measure idle reads separately. Under bursts also report queue drain time.

The benchmark already calls `requestPickUp()` in rotation. Concurrent hints coalesce. A full or inactive executor can drop the request. The in-process test excludes transport and discovery delays. Test [UDP delivery and discovery](transaction-fixes.md#udp-notifications) separately, including a stale peer, packet loss, delayed work and slower polling. No hint is generated when a scheduled Flow becomes due. With four idle executors, 100 ms, 1 s and 5 s intervals imply about 40, 4 and 0.8 poll opportunities per second respectively.

### Bursts after idle

Use a burst test alongside steady arrivals. `FLOWER_BENCHMARK_WORKLOAD=burst` submits on a fixed schedule: see the [benchmark setup](benchmark.md). Keep total work, average offered load and creator concurrency equal. For example, submit 3,000 Flows over a 60-second schedule.

| Arrival pattern | Flows released together | Interval | Mean offered Flows/s |
|---|---:|---:|---:|
| Steady | 1 | 20 ms | 50 |
| Small bursts | 10 | 200 ms | 50 |
| Medium bursts | 100 | 2 s | 50 |
| Large bursts | 500 | 10 s | 50 |

Start with idle executors. Vary the initial phase relative to polling and replay the same schedule for every policy. Record actual submission and commit times so a slow creator cannot hide the burst. Compare polling, one recipient, all recipients and bounded gossip. [Results](#short-bursts-after-idle-27-december-2026). For four known executors, use the existing in-process `all` mode as a direct fan-out control. Hold acquisition settings fixed across delivery policies: adaptive pick-up with k = −0.5 and five simultaneous claims.

Measure time to first start on each executor, how quickly available workers join, p50/p99 time to first step, peak backlog, time to finish each burst and work left at the next burst. Track redundant reads, stale claims and CPU per Flow. Judge the extra work against the reduction in burst latency. A few redundant claims on an otherwise idle cluster may be inexpensive. Repeat with irregular arrival times or a representative recorded arrival trace when available.

### Should executors forward hints?

For adaptive benchmarks, `FLOWER_BENCHMARK_NOTIFY=all` controls the initial fan-out from the creator. A local peer group separately issues hints during draining. UDP remains a follow-up. Keep polling as a fallback.

When adaptive sizing counts all eligible executors in E, aim to wake all of them. In process, call each executor directly. Across processes, try sending to one executor which immediately forwards to all other known eligible peers in one hop while beginning its own pickup. Forwarded hints terminate there. Count distinct recipients, workers starting pickup and workers acquiring Flows separately. Delivery and available capacity remain uncertain, so maintain polling and allow an active executor to drain the backlog alone.

Compare notifying one, direct fan-out, immediate peer forwarding and a single redirect from a busy executor. On receipt of a fresh hint, schedule local pickup and enqueue UDP forwarding in parallel. Neither waits for the other's result or an acknowledgement. Use a short-lived hint ID, a bounded duplicate cache, a hop limit and rate limits. Coalesce repeated requests. Measure peer arrival skew and duplicate packets as well as p99 improvement, extra discovery reads and failed claims.

### Drain a burst without a polling delay

Treat a wake-up as a request to drain available work. A limited round already replaces completed attempts immediately within its window. Test continuing across round boundaries while work remains. Forward a fresh hint once in parallel with pickup. Local progress must remain independent of peer delivery.

Prefer the local segment first. If it is empty, try other segments before concluding the queue is dry. While fresh reads still show work, test periodically sending a new hint to involve peers that missed earlier packets. Coalesce sends, use a cooldown with jitter and stop on exhaustion. Receiving a hint alone cannot justify generating another. Compare one initial fan-out with ongoing bounded gossip. Count packets, redundant queries and the delay before idle peers join.

* While there is capacity and evidence of work, schedule the next batch or round immediately. Keep rounds single-file per executor and yield between rounds.
* If full, remember the pending drain and resume when capacity returns. Coalesce simultaneous completions. Avoid repeatedly querying while full.
* Stop on exhaustion. Preserve hints that race with the last empty read. Bound consecutive rounds without a win and back off on contention or errors. A page of stale keys must never create a busy loop. Stop on shutdown or loss of the current node.
* Compare drain time and inter-round gaps with polling alone and with one ordinary requested round. Include bursts exceeding total capacity, a miss by all but one peer, concurrent arrivals and a long-lived locked front page. Measure candidate reads, pool waits, fairness and idle CPU after the burst.

### Preferred slices of a page

Adaptive sizing alone cannot prevent overlap. If four executors see the same 100 keys and independently sample 29 without replacement, the expected distinct count is 100 × (1 − 0.71⁴), about 75 of 116 attempts. A one-row page gives everyone the same key. This illustration assumes simultaneous reads and independent shuffles.

Try sorting eligible executors by a shared stable ID. Give rank i (zero based) the half-open interval from floor(i × F / E) to floor((i + 1) × F / E) in the SQL order of due time and Flow key. Assign preferences before any local shuffle. Preserve the SQL cursor. With 100 rows and four executors, prefer rows 0–24, 25–49, 50–74 and 75–99. Use zero offset for an exact division control. Compare against a shuffled batch at the same offset and concurrency.

Slices only express preference. Independent reads can shift as claims commit, and workers may see different membership. An executor must still try work outside its slice when it has capacity, including when its slice is empty or it is the only peer notified. Keep the database fence. Test synchronized and staggered wake-ups, uneven capacity, changing membership and fewer rows than peers. Measure coverage, stale claims and time to drain the tail.

## Backlog and acquisition policy

Use a backlog to measure recovery and throughput with work already waiting. Keep this workload separate from the live response test. A limit of one means one outstanding acquisition per executor, each with its own transaction and checkout. Execution of already acquired Flows continues. Treat these choices separately.

1. Sweep fixed `maxConcurrentAcquisitions` with refresh off. Compare with the unset control. Limited rounds reuse capacity from lost claims immediately. Unrestricted rounds do so on the next round.
2. Hold concurrency fixed and vary refresh. `refreshCandidatesAfter` counts attempts started. It is independent of elapsed time.
3. Compare a fixed refresh threshold with adaptive sizing under the same concurrency cap. Include four and unrestricted controls. Rerun controls within each comparison.

### A round boundary may improve work distribution

The unrestricted path (`pickUpAtOnce`) spends the round's free slots once, then waits for outstanding claims to settle. A fast loss leaves its slot unused until another round. The fixed path (`pickUpWithin` and `AcquisitionWindow`) can immediately replace that loss from the same page. That distinction can matter even when both have the same peak concurrency.

The pause in replacements may give peers time to acquire work. The next round also gets a fresher page. Measure distribution directly using each executor's wins, the busiest-to-quietest gap and the split over short intervals. A low fraction of wins can simply mean attempts against already finished Flows. Compare an explicit limit of 50 with unrestricted at 50 running slots, then isolate the effect of re-reading a page from the effect of pausing. Record actual peak claims, time between rounds, attempts per round and the age of candidates. Check whether continuous draining weakens this effect.

For an experimental batch, let F be the visible page size, E the number of eligible live executors including this one, and R the remaining capacity. Try at most `min(R, F, ceil(F / (max(1, E) - offset)))` eligible candidates. The original trial used **+0.5**. The opt-in implementation uses **−0.5** after the offset comparison below. Call the tunable offset k. Keep k below 1 so the denominator stays positive for one executor. Negative values deliberately reduce the batch size. With four executors and room for 50, a full page of 100 gives 29 attempts before reconsidering the page. A separate limit of four would allow only four outstanding at once. The cursor budget and attempted-key memory were later [retired](#cursor-budget-retired) for adaptive pick-up. The earlier scratch trial used a known E of four and allowed the full batch concurrently. It did not test live membership estimates, the best offset or serial batches.

For a separate sensitivity test sweep k through −0.5, 0 and +0.5 with the same participant count, concurrency and page policy. Disable the proposed minimum batch size for this test. With E = 4 and F = 100 the respective batches are 23, 25 and 29. Even with disjoint choices, four batches of 23 leave at least eight rows for another iteration. Check whether smaller batches improve responsiveness enough to justify extra reads. A single visible candidate still gets one attempt at negative k.

Test the prediction that immediate iteration with preferred slices and negative k defers contention to the tail. For each batch record attempts, distinct keys, competing attempts and wins, with the page size and peer arrival times. Compare early batches against the last partially filled page. Include a shuffled control and staggered reads.

Use `offset = 0` as the simplest control. The ceiling already guarantees at least one attempt for positive F and R. With four executors and sufficient capacity, pages of 100, 20 and 1 produce 25, 5 and 1 attempts at zero versus 29, 6 and 1 at 0.5. Test whether extra attempts reduce the time to drain a burst enough to justify duplicate claims. Neither formula guarantees coverage when executors sample independently.

Test a stale E of three with only one participant. Given 100 visible free Flows, sufficient capacity, no arrivals and successful claims, recomputing after each batch at offset 0.5 leaves 60, 36, 21, 12, 7, 4, 2, 1 and finally 0. Compare actual reads and drain time with E corrected to one. Test capacity limits separately. Flows still locked by lost nodes must await release or cleanup.

### Minimum batch size

Test a floor of **10 attempts per batch** before refreshing. Keep the number of simultaneous claims independent. At concurrency one, all ten can run serially. With positive F and R, use

    min(R, F, max(minBatch, ceil(F / (max(1, E) - offset))))

Stop earlier if eligible candidates run out. Respect shutdown and membership loss. With the same stale count of three and offset 0.5, a floor of 10 reduces nine ideal batches to six, leaving 60, 36, 21, 11, 1 and 0. With four active executors and 20 visible Flows it also raises the attempts per worker from 6 to 10, potentially duplicating work.

Compare no floor, a fixed floor of 10 and a conditional floor after a refresh suggests peers are making little progress. For the conditional variant, compare previously visible unclaimed keys across reads after accounting for local wins. Treat that signal as a heuristic because pages shift. Hold concurrency and offset constant. Measure reads, stale claims, save waits and time to finish the last few Flows with healthy peers and stale membership.

### Cursor budget retired

**Historical behavior, adaptive v1.** The algorithm and retry measurements below describe the 27 December build. The current release adds [failure backoff and deferral](#partition-failure-backoff-and-invalid-records), so the immediate retry rules below no longer apply to persistent failures.

Adaptive v1 used no cursor budget, no memory of attempted keys across reads and no draining of a stale read.

1. Read the candidates from the database.
2. Order the page: this executor's preferred segment first, the segment and the rest each shuffled if shuffling is on.
3. Try the adaptive batch, `min(R, F, ceil(F / (E − k)))`, within the limit on simultaneous claims.
4. Wait for the batch to settle.
5. Read again from the same cursor, and repeat until capacity is full or there's no eligible work.

Each read is authoritative: a Flow whose acquisition failed is eligible again, at once, whenever a later read returns it. Whether a batch actually selects it depends, like any candidate, on where it falls in the segments and on the shuffle. The reference case is rank 0 of three, k = −0.5, five claims and shuffling off, where ✓ is a win and ✗ a loss:

```
LOAD     [01 02 03 | 04 05 06 | 07 08 09]   ATTEMPT [01 02 03]  ✓ ✓ ✓
RELOAD   [11 12 13 | 14 15 16 | 17 18 19]   ATTEMPT [11 12 13]  ✓ ✓ ✗
RELOAD   [13 16 20 | 21 22 23 | 24 25 26]   ATTEMPT [13 16 20]
RELOAD   [22 30 31 | 32 33 34 | 35 36 37]   ATTEMPT [22 30 31]
```

Flow 13 is attempted again at the third read because it falls in rank 0's segment. Had it fallen in another executor's segment, rank 0 would leave it to that executor, unless its batch spilled over. How many were tried at one cursor doesn't matter. `PickUpTest.adaptiveReferenceExampleTriesALostFlowAgain` reproduces this case, and fails if attempted-key suppression is restored. A one-Flow variant, `LOAD [13]`, `ATTEMPT [13]` ✗, `RELOAD [13]`, is `adaptiveReadsAgainAfterABatchThatUsedUpItsRead`, and against a database `ClusterExecutorIT.adaptivePickUpReadsAgainAfterTheOnlyFlowsAcquisitionFailed`.

**When the round moves on or ends.**
- A batch that attempted at least one acquisition is followed by a read at the same cursor, even if it used up its read. A single Flow whose acquisition failed is therefore read and tried again in the same round, not at the next poll or notification.
- A read with no candidates ends the round.
- A read whose every candidate was skipped locally, without an attempt, is followed by the page after it if the read was full; otherwise it ends the round. Skipped candidates include Flows reserved here and those in the unresumable backoff. A read of such Flows is never read again in a loop.
- The round also ends at capacity, at shutdown and when membership is lost.

**What stays.** Batch sizes, segment order and shuffling, the limit of five claims, settling, gossip, notifications, resumption at capacity, local reservations, the unresumable-Flow backoff, ownership fencing, and the stops at shutdown and membership loss. Non-adaptive pick-up with `refreshCandidatesAfter` keeps FIX-09's budget and its memory of attempted keys unchanged. Adaptive pick-up remembers nothing across reads, so `peakRemembered` stays zero.

**Persistent acquisition failures.** If a claim fails and the Flow remains available, the next read can return it again. Selection depends on the preferred segment and shuffle. While claims keep failing and reads succeed, the executor can repeat one query per batch as fast as the database answers. There is no retry delay or attempt limit. Peer hints are held back after a hint without a subsequent win. Shutdown, membership loss and full capacity still end the round. Unit tests cover 20 reads retrying the same three Flows, stopping during retries and Flows leaving and returning. See the [measured cost](#persistent-failures-27-december-2026).

**Measured once.** One screening of this algorithm is [recorded below](#simplified-algorithm-27-december-2026). Earlier budget experiments used FIX-09's built-in rule, called A below, or the strategies screened against it.

#### Budget screening, 27 December 2026

Before the decision, a 12-run screening compared three behaviors after a cursor's budget was spent:

- **A**, the built-in rule, tried the rest of the last read in batches without a query.
- **B** skipped the rest and read the page after it.
- **C** read the page once more, then drained that read.

Setup: four executors in one JVM, 20 connections each, shuffled pages of 100, five claims, k = −0.5, 1 s polls and peer hints. Capacity was 200 per executor with 5,000 Flows, or 1,000 with 10,000. Workloads were immediate arrivals with notify-all, or a fixed backlog without notifications. MariaDB 11.4.5 ran in Podman. There was one trial per cell, each in a fresh JVM with fresh tables.

All 90,000 Flows finished, with 270,000 committed Transitions and 360,000 checkpoints. There were no replays, membership losses, unknown outcomes or discarded connections. The artifacts are in `build/benchmark/fix10b-budget/` (`report.md`, `details.csv`, `checks.csv`).

Column notes:
- **Gap** is the difference between the most and fewest wins of any executor.
- **Lost per win** counts unsuccessful claims per acquisition.
- **Start** runs from eligibility to step a.
- **Fallbacks** counts cursors whose budget was spent with rows of the last read untried.

| Run | Workload | Slots | Gap | Lost per win | Transitions/s | Start p99 s | Max s | Fallbacks | Untried rows |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1A | immediate | 200 | 267 | 0.51 | 316.1 | 31.17 | 31.76 | 32 | 2,459 |
| 1B | immediate | 200 | 115 | 0.21 | 312.4 | 28.77 | 29.38 | 44 | 3,423 |
| 1C | immediate | 200 | 92 | 0.48 | 292.4 | 32.51 | 33.05 | 29 | 2,187 |
| 2A | backlog | 200 | 300 | 0.49 | 350.6 | 42.28 | 42.71 | 33 | 2,564 |
| 2B | backlog | 200 | 126 | 0.14 | 364.5 | 40.58 | 41.08 | 35 | 2,682 |
| 2C | backlog | 200 | 64 | 0.44 | 342.8 | 43.05 | 43.57 | 28 | 2,137 |
| 3A | immediate | 1,000 | 174 | 0.63 | 299.1 | 66.70 | 67.78 | 82 | 6,314 |
| 3B | immediate | 1,000 | 378 | 0.27 | 311.7 | 60.26 | 63.97 | 105 | 8,034 |
| 3C | immediate | 1,000 | 259 | 0.54 | 301.6 | 64.41 | 65.41 | 74 | 5,652 |
| 4A | backlog | 1,000 | 121 | 0.64 | 335.2 | 88.54 | 89.36 | 84 | 6,450 |
| 4B | backlog | 1,000 | 460 | 0.24 | 365.7 | 81.19 | 81.91 | 102 | 7,858 |
| 4C | backlog | 1,000 | 83 | 0.58 | 328.2 | 90.32 | 91.29 | 72 | 5,486 |

The runs executed in the order 1A, 1B, 1C, 2B, 2C, 2A, 3C, 3A, 3B, 4A, 4C, 4B.

What it showed:
- **The budget was spent in every run**, 720 times in all, unlike the earlier runs in this file, which made no `DRAIN` attempts.
- **Draining a stale read won little.** A's and C's drained batches won 4,920 of 31,637 attempts. C's first batch after its fresh read won 4,029 of 4,474.
- **B lost the fewest claims in every cell.** It had the highest throughput in three of four cells and the shortest maximum wait in all four. However, in 3B the oldest waiting eligibility timestamp stayed at about 19.58 s from 54.0 s to 83.1 s, while 3,468 others started. Skipping can pass work over.
- **C split work most evenly in three of four cells**, with fewer lost claims than A in all four. A was faster than C in three.

Limitations:
- There was one trial per cell, on a shared host, so repeatability isn't established.
- Runs went in the order listed, so order effects aren't controlled.
- The waiting samples are 100 ms groups by reconstructed eligibility time. They can't identify an individual skipped Flow.
- In 2C, the individual acquisition events total 7,199 attempts against 7,184 in the batch reports. All 5,000 wins agree; the 15 missing are losses. That run's batch totals are provisional. A possible cause is the observer window closing before a final losing batch settled, which is unverified.

**Why the budget was retired.** The screening compared ways of leaving a cursor once a count was reached. The intended algorithm has no such count. A fresh read is authoritative, and draining a stale read mostly lost. The budget, A/B/C, their package-private setting, `FLOWER_BENCHMARK_BUDGET_STRATEGY`, the `BUDGET_SPENT` signal, and the `afterBudget` and `DRAIN` batch figures were removed. Attempted-key memory was removed from adaptive pick-up too. Each `PickUpBatch` now has its own read. The waiting-Flow timeline added for the screening stays.

#### Simplified algorithm, 27 December 2026

S below is the algorithm above, measured with the screening's settings in a later session: four executors, shuffled pages of 100, five claims, k = −0.5, 1 s polls and peer hints, on MariaDB 11.4.5. There was one pass per cell. Runs 1 and 3 are immediate arrivals with notify-all; runs 2 and 4 are fixed backlogs without notifications. Capacity was 200 per executor with 5,000 Flows for runs 1 and 2, and 1,000 with 10,000 Flows for runs 3 and 4. The artifacts are in `build/benchmark/fix10b-simplified/`.

| Run | Wins by executor | Gap | Moves | Lost claims | Won % | Reads | Transitions/s | Start p50 s | Start p99 s | DB CPU ms/Flow | JVM CPU ms/Flow |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1S | 1,227 / 1,210 / 1,247 / 1,316 | 106 | 66 | 688 | 87.90 | 285 | 335.7 | 14.15 | 26.87 | 4.70 | 10.81 |
| 2S | 1,244 / 1,168 / 1,252 / 1,336 | 168 | 88 | 743 | 87.06 | 284 | 360.2 | 20.22 | 41.12 | 4.30 | 8.70 |
| 3S | 2,409 / 2,365 / 2,563 / 2,663 | 298 | 226 | 1,077 | 90.28 | 514 | 326.3 | 31.01 | 53.09 | 4.83 | 8.48 |
| 4S | 2,374 / 2,391 / 2,579 / 2,656 | 282 | 235 | 1,049 | 90.51 | 502 | 385.0 | 38.26 | 77.01 | 4.10 | 6.05 |

Summed over the same four cells:

| Behavior | Lost claims | Candidate reads | Moves |
|---|---:|---:|---:|
| A | 17,745 | 1,443 | 573 |
| B | 6,785 | 1,765 | 757 |
| C | 15,787 | 1,462 | 327 |
| S | 3,557 | 1,585 | 615 |

What it showed:
- **Fewer lost claims and higher throughput than A and C in every cell.** Against C, S made 123 more candidate reads and 12,230 fewer unsuccessful acquisition transactions. B was faster than S in one cell, the backlog at capacity 200: 364.5 against 360.2.
- **Nothing was passed over for long.** The longest stretch with an unchanged oldest eligibility time after submissions ended was 1.8 s, with 231 other starts, in 3S. In 3B it was 29.1 s with 3,468. That's no upper bound on waiting.
- **Distribution is the weak point.** C had the smaller gap in all four cells.
  - Executor 3 led every run, with 26.3% to 26.7% of the wins, and lost only 44 to 71 claims a run, a win rate of 94.9% to 98.4%.
  - Executors 0 and 1 lost 194 to 452 claims a run, winning 80.3% to 86.5%.
  - Ranks stayed fixed, so this is the seat as much as the executor. An earlier [rank rotation](#rank-rotation-27-december-2026) also found seat effects.
- **Correctness.** All 30,000 Flows finished, with 90,000 Transitions and 120,000 checkpoints. There were no replays, membership losses, abandoned heartbeats, unknown outcomes, discarded connections or failed acquisitions, and every batch counter reconciled with the acquisition events.

**Decision: v1 is frozen.** The seat advantage is accepted. Any rule that gives executors different parts of the page gives one seat the part where new Flows arrive. Here it was small: shares of 23.8% to 26.6% in these runs, an observation rather than a guaranteed bound. `maxRunning` caps how many Flows one executor runs at once, not how uneven the shares get over a run. The cost that matters, lost claims, is already low. There's no further tuning of the algorithm: no key-based classes, rank rotation, changes to segment rounding or fallback shuffling, thresholds or delays. The planned persistent-failure run is informational only.

Limitations:
- A, B and C come from a different session. With one pass per cell, small differences in throughput aren't conclusive.
- S removed both the budget and attempted-key memory at once, so these runs can't attribute the gain to either.
- These runs did not inject acquisition failures. The separate experiment below measures their cost.

#### Persistent failures, 27 December 2026

**Acquisition happens before execution.** In this experiment, checkout failed before the executor could claim the Flow or run a step. The Flow stayed `SUBMITTED` and eligible for pick-up. If an unhandled application exception occurs during execution and the failure is saved, the Flow becomes `FAILED`. That status is terminal. Candidate queries select only `SUBMITTED` and `RUNNING` Flows. If the failure cannot be saved, recovery may resume from the last committed checkpoint.

This experiment is informational. Adaptive v1 stays frozen. The two matched pairs ran on MariaDB 11.4.5 in the order 1H, 1F, 2F, 2H. H is the healthy control and F injects acquisition failures. Four executors each had 200 slots, 20 connections and five concurrent claims. We used k = −0.5, shuffled pages of 100, one-second polls and peer hints. All 5,000 Flows were due together, with no creator notifications.

In F, every acquisition of the first 50 Flows failed at the pool checkout, without sending SQL, for the first 30 s after the due time. Those 50 sat near the front of the backlog. The healthy figures exclude them in both arms. The artifacts are in `build/benchmark/fix10b-persistent/`.

The first 30 s, averaged over each pair:

| | Candidate reads | Attempts | Healthy Transitions/s | DB CPU s | JVM CPU s |
|---|---:|---:|---:|---:|---:|
| Healthy | 200 | 4,225.5 | 365.30 | 15.28 | 37.73 |
| Acquisition failures | 4,340 | 99,480.5 | 337.05 (−7.7%) | 23.98 | 40.38 |

What it showed:
- **Two executors spent almost the entire window retrying acquisitions.** The 50 affected Flows occupied roughly the first two preferred segments, about 25 rows each. Ranks 0 and 1 each made about 47,000 to 49,000 attempts. Together they started zero healthy Flows in 1F and one in 2F during the 30 seconds. Together, ranks 2 and 3 started 3,301 healthy Flows in 1F and 3,466 in 2F.
- **Recovery was quick.** Every affected Flow finished within 2.22 s (1F) and 2.02 s (2F) of the failures stopping.
- **Correctness held.** All 20,000 Flows finished, with 60,000 Transitions and 80,000 checkpoints, after 191,783 injected acquisition failures. There were no replays, membership losses, abandoned heartbeats, unknown outcomes or discarded connections, and the batch counts reconciled.

Limitations:
- Two pairs on a shared host.
- The failures were instant checkout failures concentrated at the front of the backlog. This run doesn't estimate how often failures happen in production, or what network timeouts or lock waits would cost.

The separate reliability follow-up covers repeated acquisition failures that can occupy an executor while healthy work waits.

## Proposed local tuning tool

Build on the existing benchmark. Record CPU model, cores, RAM, storage and mount type, database version, durability, pool size, executor count, JVM settings and workload. Use a dedicated test database and produce a reproducible configuration with raw runs. Rotate settings over repeated blocks, flag host interference, verify completions, flag losses and replays, and report both throughput and latency. Let operators set targets for sustained throughput, p99 pickup and checkout waits. Show the smallest limit meeting those targets and the throughput cost against the fastest setting. If none qualifies, show the tradeoff. Confirm the selected values with another run on the target deployment. Do not change deployment settings automatically.

## Fixed-limit sweep on MariaDB, 27 December 2026

The workload was 3,000 three-step Flows becoming due together. Four executors in one JVM shared a host with MariaDB 11.4.5 in Podman 5.4.2. Each executor had 50 running slots, 20 shared connections, shuffled pages of 100, a 100 ms poll and no notifications or refresh. Both FIX-12 optimizations, the packed guard and statement caching were enabled. The base was flower-cluster 983bf11 with temporary observer labels for page reads.

* Intel Core i7-8550U, 4 cores and 8 threads, 15.39 GiB usable RAM, Linux 6.12.117, JDK 17, 512 MiB JVM heap.
* Intel SSDPEKKF256G8L 256 GB NVMe, encrypted partition, LVM, ext4 and a direct bind mount for the database. InnoDB buffer pool 128 MiB. Flush at commit and sync_binlog both set to 1.
* Three rotated passes on fresh tables and JVMs. Limit 7 was requested later and ran three times after the rotated passes. The shared host had to be over 80% idle for four seconds before launch. Load could still vary within each run.

Each column shows the median of three trials. Rates cover the full window from eligibility to confirmed completion. One win means one Flow acquired. Each win produced three committed Transitions. Gap is the difference in Flow counts between the busiest and quietest executors. Wait is mean checkout for checkpoint saves. Update is the full observed mean intermediate write time. Times are milliseconds. DB CPU is milliseconds per completed Flow.

| Limit | Attempts/s | Wins/s | Win % | Transitions/s | Gap | Wait | Update | DB CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 230.9 | 92.9 | 40.5 | 278.8 | 27 | 0.411 | 21.2 | 5.24 |
| 3 | 234.3 | 92.5 | 39.7 | 277.5 | 48 | 0.823 | 60.5 | 5.27 |
| 4 | 237.4 | 96.7 | 40.7 | 290.2 | 73 | 0.814 | 73.0 | 5.10 |
| 7 | 261.0 | 111.9 | 43.2 | 335.6 | 129 | 4.194 | 94.7 | 4.34 |
| 10 | 228.9 | 99.8 | 44.6 | 299.4 | 231 | 27.050 | 142.1 | 4.94 |
| 15 | 204.1 | 105.5 | 52.1 | 316.4 | 226 | 65.830 | 178.8 | 4.84 |
| 20 | 201.5 | 107.0 | 51.4 | 320.9 | 163 | 95.661 | 216.0 | 4.65 |
| 29 | 200.9 | 107.6 | 53.1 | 322.6 | 233 | 111.256 | 224.2 | 4.65 |
| 45 | 201.1 | 108.7 | 54.6 | 325.9 | 236 | 124.932 | 237.3 | 4.55 |
| Unset | 158.4 | 114.7 | 72.4 | 344.1 | 12 | 119.971 | 270.3 | 4.51 |

All 90,000 Flows finished with 270,000 committed Transitions and 360,000 checkpoints. No replays, lost memberships, unknown outcomes or discarded connections were recorded.

Unrestricted led on median throughput and evenness of the work split. It made about 19 attempts per round that read candidates, compared with 76 at limit 7. Unrestricted recorded zero claims against finished Flows in every run. Serial acquisition had the shortest checkpoint writes. Distribution and win rate are separate measures.

Limit 7 reached 97.5% of unrestricted throughput with much shorter mean save waits, but its median per-run p99 save checkout bucket was 83.9 ms. Its three runs came last. Estimated CPU activity outside the database and benchmark JVM averaged 2.88 logical cores during those runs versus 3.42 across the first 26. The final rotated run at 20 also saw lower outside activity. Repeat 7 in rotation with controls before choosing a default. None of these measurements tested adaptive sizing, notifications or gossip.

## Adaptive batches with in-process peer notifications, 27 December 2026

This scratch experiment varied **only k** across three rotated passes. It ran on the same MariaDB host as the fixed sweep. A creator submitted 3,000 immediate Flows with 16 submissions in flight to four running executors. Each had 50 slots, 20 shared connections and a limit of four outstanding claims. The timer includes submission and final drain. The workload creates a sustained burst, so time to first step includes time in the queue.

Each worker preferred its quarter of a page of up to 100 rows in SQL order. Each shuffled its own segment and the remaining keys separately. The executor ranks and count were known. A batch attempted up to `min(R, F, ceil(F / (4 − k)))`, waited for outstanding claims and refreshed when candidates remained within the FIX-09 budget. There was no floor of ten. A productive round that used its capacity requested another as space became available. The fallback poll was one second.

Each confirmed submission requested pickup on all four executors. A fresh nonempty page also let the reader wake its three peers, at most once per 100 ms per sender. Receivers coalesced requests. All calls were in process. This tested neither UDP nor changing membership. The instrumented build checked the preferred slice on each read and recorded attempts and peer requests. A 500-Flow validation run is excluded.

### Throughput and latency

These are medians of three trials. Lost attempts count all unsuccessful claims per 1,000 wins. Claim time includes checkout and covers successful acquisitions. Save wait is checkout alone. The earlier controls used a preloaded backlog with no notifications and 100 ms polling. Compare k values within the live rows. A live fixed-refresh control is needed to quantify any gain over that policy.

| Workload | Policy | Win % | Lost per 1,000 | Wins/s | Transitions/s | Claim mean ms | Save wait ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Backlog | 4, refresh off | 40.74 | 1454 | 96.7 | 290.2 | 81.5 | 0.814 |
| Backlog | 7, refresh off | 43.25 | 1312 | 111.9 | 335.6 | 106.8 | 4.194 |
| Backlog | Unrestricted | 72.41 | 381 | 114.7 | 344.1 | 288.6 | 119.971 |
| Backlog | 4, refresh after 5 | 87.67 | 141 | 109.7 | 329.1 | 116.3 | 0.793 |
| Live | 4, k = −0.5 | 87.64 | 141 | 100.7 | 302.0 | 125.1 | 1.132 |
| Live | 4, k = 0 | 85.23 | 173 | 99.0 | 297.1 | 124.9 | 1.182 |
| Live | 4, k = +0.5 | 81.74 | 223 | 98.3 | 294.9 | 124.7 | 1.158 |

### Live workload detail

Gap is the difference in win counts between busiest and quietest workers. Start p99 is seconds from create to first step. CPU is milliseconds per Flow for the database and the whole benchmark JVM. A broadcast requests three peer pickups. Early and late count the percentage of attempts on a previously attempted key in the first and last quarter of elapsed time. A duplicate may still win.

| k | Gap | Reads | Broadcasts | Drain s | Start p99 s | DB CPU | JVM CPU | Early % | Late % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| -0.5 | 79.0 | 227.0 | 217.0 | 29.8 | 18.726 | 5.04 | 14.413 | 8.83 | 12.55 |
| 0.0 | 75.0 | 224.0 | 216.0 | 30.3 | 19.26 | 5.087 | 14.537 | 11.28 | 14.81 |
| 0.5 | 74.0 | 219.0 | 206.0 | 30.52 | 19.319 | 5.07 | 14.743 | 12.58 | 21.2 |

**Finding.** At −0.5, a cap of 23 attempts per full page before refreshing gave the highest median win rate and throughput. Compared with zero, the median was 32 fewer losses per 1,000 wins, with three extra candidate reads per 3,000 Flows. It beat zero on both win rate and throughput in two of three passes. The median throughput difference was 1.6%. CPU differences were small. A higher win rate does not guarantee higher throughput, since winning claims per second also depend on attempts per second. The results support taking −0.5 into a matched comparison with fixed refresh after five. They do not establish a production default or isolate the value of gossip.

The early duplicate share was lower at −0.5, but contention occurred throughout the burst. All 27,000 Flows completed with 81,000 committed Transitions, 108,000 checkpoints and no observed replays, membership losses, discarded connections or unknown outcomes.

## Concurrent claims with adaptive batches, 27 December 2026

We held k at −0.5 and varied only the per-executor limit on simultaneous claims. The immediate workload, preferred slices, continuous draining and in-process fan-out above stayed the same. Each batch can try up to 23 candidates, fewer on short pages or when there are fewer free slots. Each claim uses its own guarded transaction. Two preliminary k = 0 runs are excluded.

Three rotated passes started at 15, 5 and 7 respectively. Each limit appeared once in each third of the order. Times and rates are medians of three run values. Gap is the busiest executor's win count minus the quietest one's. Wasted claims are per 1,000 wins. Claim and update are mean times in ms for successful acquisitions and intermediate checkpoint writes. Wait is the mean connection checkout for saves, already included in the observed write time.

| Limit | Win % | Wasted | Wins/s | Transitions/s | Gap | Claim ms | Wait ms | Update ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 86.58 | 155 | 97.5 | 292.5 | 88 | 129.3 | 1.08 | 109.8 |
| 5 | 88.21 | 134 | 101.8 | 305.5 | 84 | 147.0 | 1.31 | 125.4 |
| 7 | 87.23 | 146 | 99.2 | 297.6 | 83 | 190.8 | 5.84 | 163.9 |
| 10 | 90.50 | 105 | 102.9 | 308.6 | 42 | 226.4 | 30.53 | 195.6 |
| 15 | 91.32 | 95 | 102.2 | 306.7 | 42 | 265.5 | 70.49 | 238.6 |
| 20 | 94.04 | 63 | 103.4 | 310.2 | 28 | 309.5 | 102.14 | 273.0 |

The creator keeps 16 submissions in flight. Slower submission spreads arrivals out and shortens the queue seen by later create calls. Compare create-to-first-step p99 with the time to submit the burst and the time to confirm all Flows finished. Save checkout and update p99 are histogram bucket upper bounds. CPU is milliseconds per Flow.

| Limit | Submit all s | Start p99 s | Finish all s | Save wait p99 ms | Update p99 ms | DB CPU | JVM CPU |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | 11.10 | 19.49 | 30.77 | 5.24 | 335.54 | 5.21 | 15.11 |
| 5 | 11.83 | 17.66 | 29.46 | 20.97 | 335.54 | 5.03 | 14.88 |
| 7 | 13.70 | 16.19 | 30.24 | 117.44 | 402.65 | 5.17 | 15.82 |
| 10 | 14.30 | 14.73 | 29.17 | 167.77 | 469.76 | 5.04 | 15.36 |
| 15 | 14.72 | 14.33 | 29.35 | 268.44 | 536.87 | 5.15 | 15.97 |
| 20 | 14.85 | 14.00 | 29.01 | 335.54 | 671.09 | 5.10 | 15.37 |

**Recommendation for this workload.** Start with five concurrent claims per executor when checkpoint latency matters. Five delivered 98.5% of the best median throughput, with 1.31 ms mean save checkout versus 102.14 ms at 20. Five had the lowest median database and JVM CPU per Flow, although the CPU differences were small. Four had the shortest mean checkpoint writes. Twenty had the best win rate, most even work split and shortest create-to-first-step p99, with slower submissions. A fixed arrival schedule would help separate creator backpressure from pickup latency.

The traces show why lowering concurrency can increase duplicate attempts. Among batches planning 23 attempts, positions 20–23 started a median 479 ms after the batch began at limit 5 versus 178 ms at 20. The median percentage of those attempts targeting a key already tried in the run was 21.5% at 5 and 9.0% at 20. These observations are consistent with later candidates going stale. They do not establish a unique cause.

All 54,000 Flows finished, with 162,000 committed Transitions and 216,000 checkpoints. No replays, membership losses, abandoned heartbeats, unknown transaction outcomes or discarded connections were observed. These results cover a single MariaDB instance on the shared host and an experimental in-process implementation.

## Integrated adaptive pick-up, 27 December 2026

This run checked whether the integrated, opt-in implementation reproduces the scratch results above, and varied only peer gossip (`FLOWER_BENCHMARK_PEER_HINTS`). Artifacts: `build/benchmark/fix10b-integrated/` holds `report.md`, `details.csv` with per-run metrics, and `m/` with raw reports and observer CSVs. These files are local, not committed.

The setup matched the concurrency sweep: MariaDB 11.4.5 in Podman on the same host, an SSD bind mount, a 128 MiB buffer pool, flush at commit and `sync_binlog` set to 1. Each run started a fresh JVM after a four-second sample above 80% idle, with other applications present. Each submitted 3,000 immediate three-step Flows to four executors with 50 slots, 20 shared connections, shuffled pages of 100, k = −0.5, five simultaneous claims and a one-second poll. Every submission notified all four executors, 12,000 requests a run. Three pairs ran in the order 1 on, 1 off, 2 off, 2 on, 3 on, 3 off. The scratch column is the limit-5 row of the concurrency sweep, from another session.

| Median of three | Scratch | Gossip on | Gossip off |
|---|---:|---:|---:|
| Transitions/s | 305.5 | 301.7 | 292.6 |
| Flows/s | 101.8 | 100.6 | 97.5 |
| Win % | 88.21 | 87.08 | 88.92 |
| Wasted claims per 1,000 wins | 134 | 148 | 125 |
| Claim ms, mean | 147.0 | 147.7 | 154.4 |
| Save checkout ms, mean | 1.31 | 1.26 | 1.27 |
| Update ms, mean | 125.4 | 123.9 | 131.0 |
| Start p99 s | 17.66 | 18.22 | 18.66 |
| DB CPU ms/Flow | 5.03 | 5.11 | 5.16 |
| JVM CPU ms/Flow | 14.88 | 14.48 | 15.16 |

The integrated build shows no clear regression against the scratch prototype: throughput is 1.2% lower and the win rate 1.1 points lower with gossip on, within the spread between runs.

| Pair | Gossip on, Transitions/s | Gossip off, Transitions/s | Difference |
|---|---:|---:|---:|
| 1 | 318.9 | 292.6 | +9.0% |
| 2 | 298.3 | 283.2 | +5.3% |
| 3 | 301.7 | 306.7 | −1.6% |

Gossip won two of three pairs and added 137 lost claims over 9,000 wins. The gossip-off run of pair 2 recorded a 743 ms maximum heartbeat query, against 82–176 ms in the other runs, which suggests host interference in one of the two winning pairs. Every submission already woke all four executors, so hints mostly repeated a wake-up that had already arrived. This run does not establish whether gossip helps.

Counters are totals over three runs.

| Counter | Gossip on | Gossip off |
|---|---:|---:|
| Broadcasts (`HINT_SENT`) | 672 | 0 |
| Peer wake-up requests | 2,016 | 0 |
| Held back without a win | 9 | 0 |
| Held back by the 100 ms cooldown | 9 | 0 |
| Capacity-triggered requests (`RESUME_REQUESTED`) | 213 | 214 |
| FIRST batches | 237 | 229 |
| REFRESH batches | 470 | 458 |
| NEXT and DRAIN batches | 0 | 0 |
| Empty reads | 17 | 14 |

Each broadcast reached the three other executors. Hints were rarely held back while work remained. Capacity-triggered requests differed by under 1% between arms; FIRST batches differed by 3.5% and REFRESH batches by 2.6%. Requests coalesce, so `RESUME_REQUESTED` is an upper bound on the rounds they started. No round moved to a second page, and the fallback made no attempts: zero `DRAIN` batches don't show that a cursor budget was never reached.

All 18,000 Flows completed with 54,000 committed Transitions and 72,000 checkpoints. There were no replays, membership losses, abandoned heartbeats, discarded connections, unknown outcomes or failed acquisitions. Batch attempts and wins reconciled with acquisition events in every run.

**Decision.** Keep five simultaneous claims and k = −0.5 as the preferred adaptive configuration. Adaptive pick-up stays opt-in, and the implementation is unchanged.

### Next: does gossip propagate work?

With round-robin notification (`FLOWER_BENCHMARK_NOTIFY=one`), 3,000 submissions still reach each of four executors about 750 times, so rotation alone wakes every executor. A fixed single recipient leaves the other three to polling or gossip.

| Arm | Creator notifies | Gossip | Poll |
|---|---|---|---:|
| A | All | Off | 1 s |
| B | One, round-robin | Off | 1 s |
| C | One, round-robin | On | 1 s |
| D | One, fixed | Off | 1 s |
| E | One, fixed | On | 1 s |

D against E isolates gossip's ability to bring sleeping executors into the work. B against C shows what remains when rotation already spreads the wake-ups, and A is the current reference. Keep all other settings as above, rotate arm order across blocks and record per-executor time to first acquisition alongside throughput, losses, start p99, checkout waits and CPU. Arms D and E use `FLOWER_BENCHMARK_NOTIFY=fixed`, which notifies bench-0 on every submission. Set `FLOWER_BENCHMARK_PEER_HINTS` to `0` or `1` per arm, and use k = −0.5, five simultaneous claims and `FLOWER_BENCHMARK_POLL_MILLIS=1000` throughout. Each executor's `pick-up:` line reports its first acquisition after the window's start, attempts, wins and losses, empty reads, and the submission notifications and peer wake-ups it received. Together these separate propagation speed, distribution of work and contention.

The large-capacity comparison of strategies A, B and C after a spent cursor budget is [recorded with the budget's retirement](#budget-screening-27-december-2026).

### Gossip and notification recipients, 27 December 2026

Artifacts: `build/benchmark/fix10b-gossip/` holds `report.md`, `details.csv` with per-run and per-executor columns, and `m/` with raw reports. These files are local, not committed. The setup was the integrated run's above: MariaDB 11.4.5 in Podman on the same host, 3,000 immediate three-step Flows with 16 submissions in flight, four executors with 50 slots and 20 connections each, shuffled pages of 100, k = −0.5, five simultaneous claims and a one-second poll. Each run used a fresh JVM. Pre-run CPU idle ranged from 81.3% to 86.9%. The passes ran in the orders ABCDE, EDCBA and CDEAB.

"All active" is the time from the window's start, the first submission, until every executor had acquired at least one Flow. It includes discovery, connection waits and the acquisition's commit. Gap is the busiest executor's wins minus the quietest one's.

| Arm | Creator notifies | Gossip | All active, ms by pass | Transitions/s by pass |
|---|---|---|---|---|
| A | All | Off | 304.5 / 341.6 / 221.6 | 330.7 / 297.9 / 300.2 |
| B | One, round-robin | Off | 279.5 / 328.9 / 322.6 | 304.4 / 302.5 / 308.4 |
| C | One, round-robin | On | 278.8 / 312.9 / 295.6 | 300.3 / 304.3 / 297.1 |
| D | One, fixed (bench-0) | Off | 1,287.6 / 1,201.6 / 1,303.2 | 299.4 / 303.4 / 305.9 |
| E | One, fixed (bench-0) | On | 318.4 / 598.7 / 386.4 | 300.3 / 296.0 / 309.3 |

| Median of three | Transitions/s | Win % | Gap | Start p99 s | Claim checkout ms | Save checkout ms | DB CPU ms/Flow | JVM CPU ms/Flow |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 300.2 | 86.66 | 106 | 18.33 | 0.53 | 1.22 | 5.19 | 15.09 |
| B | 304.4 | 86.38 | 106 | 17.56 | 0.69 | 1.33 | 5.07 | 14.71 |
| C | 300.3 | 87.18 | 80 | 17.96 | 0.49 | 1.33 | 5.16 | 14.88 |
| D | 303.4 | 87.13 | 88 | 18.57 | 0.60 | 1.26 | 5.14 | 15.30 |
| E | 300.3 | 86.26 | 77 | 18.07 | 0.62 | 1.33 | 5.24 | 14.52 |

**Gossip propagates work.** With a fixed recipient, gossip cut the time to involve all four executors by 969, 603 and 917 ms in the three passes (75%, 50% and 70%), and the median from 1,288 to 386 ms. Without gossip, bench-1 to bench-3 first acquired after 1.0 to 1.3 s: they found the work by polling. With gossip they started within 230 to 600 ms. Bench-0's own first acquisition came 4 to 70 ms later with gossip, as its peers competed from the start. With round-robin notification, which already wakes every executor, gossip saved only 1, 16 and 27 ms.

**Gossip evened out the work.** The gap was smaller with gossip in every pass of both comparisons: C against B 45, 92 and 80 against 71, 109 and 106; E against D 51, 78 and 77 against 61, 100 and 88. In all 15 runs, including arm A, bench-0 and bench-3 won the most Flows. These are the first and last ranks, so part of the gap appears to follow segment position rather than notification. See [the position effect](#position-effect) below.

**Throughput did not distinguish the arms.** Medians ranged from 300.2 to 304.4 Transitions/s, within the spread between passes. Win rate, checkout waits and CPU differed little.

Each A run delivered 12,000 creator requests, B and C 750 per executor, and D and E 3,000 to bench-0 alone. The 1,341 broadcasts across the six C and E runs each reached three peers. The 4,023 wake-ups received matched the observers' totals in every run. Batch attempts and wins reconciled. No NEXT batches or DRAIN attempts occurred. All 45,000 Flows completed with 135,000 committed Transitions and 180,000 checkpoints. There were no replays, membership losses, abandoned heartbeats, unknown outcomes, discarded connections or acquisition errors. These were in-process calls: UDP delivery delay was not measured.

**Conclusions.** For a sustained burst like this one, with a creator that can rotate recipients, round-robin without gossip (B) is the preferred configuration. When a creator can reach only one executor, as in a distributed deployment, gossip (E) brings the others in about 0.9 s sooner than polling at a one-second interval. The burst lasted about 30 seconds, so that second mattered little to throughput.

<a id="position-effect"></a>**Position effect.** Totals over all 15 runs:

| Executor (rank) | Attempts | Wins | Win % |
|---|---:|---:|---:|
| bench-0 (first segment) | 12,958 | 11,495 | 88.71 |
| bench-1 | 13,051 | 10,824 | 82.94 |
| bench-2 | 13,221 | 10,801 | 81.70 |
| bench-3 (last segment) | 12,778 | 11,880 | 92.97 |

Bench-3 attempted the fewest acquisitions and won the most. It had the highest win rate in every run, 90.7% to 94.6%. Bench-0 was second in 14 of 15 runs, and the middle ranks lost the most claims. One hypothesis: executors read slightly different versions of a moving page, so segment boundaries shift between their reads. An outer segment can then overlap only one neighbor, and a middle segment overlaps both. The last segment may also hold the newest rows, which fewer executors have seen yet. Neither explanation has been tested.

To separate position from identity, rotate the ranks between runs while keeping executor identities and notification recipients unchanged: the local group's order changes, nothing else. If the effect follows the rank, it comes from segment layout. If it follows executor identity, look at scheduling and connection-pool differences instead. Possible remedies, such as rotating ranks over time or weighting segment sizes, wait until that is established.

`FLOWER_BENCHMARK_RANK_ROTATION=r` gives bench-i rank (i + r) mod the executor count in the local group. Identities, connection pools, start order and notification recipients stay unchanged, and the report gives each executor's rank as the group sees it. Run the sustained immediate workload with notify-all, gossip off, five simultaneous claims and k = −0.5:

| Rotation | bench-0 | bench-1 | bench-2 | bench-3 |
|---|---:|---:|---:|---:|
| 0 | 0 | 1 | 2 | 3 |
| 1 | 1 | 2 | 3 | 0 |
| 2 | 2 | 3 | 0 | 1 |
| 3 | 3 | 0 | 1 | 2 |

Compare each rank's win rate across the executors that held it, and each executor's across its ranks. [Results](#rank-rotation-27-december-2026): the advantage follows the segment, not the executor.

### Short bursts after idle, 27 December 2026

Artifacts: `build/benchmark/fix10b-bursts-ranks/` holds `report.md`, `details.csv` with per-run and per-executor columns, `uniformity.csv` by configuration, `rotations.csv` for the [rank rotation](#rank-rotation-27-december-2026) below, and `m/` with raw reports and per-burst CSVs including join times. These files are local, not committed. The setup was the earlier runs': MariaDB 11.4.5 in Podman on the same host, four executors with 50 slots and 20 connections each, shuffled pages of 100, k = −0.5, five simultaneous claims and a one-second poll. Each run used a fresh JVM and fresh tables, and started after a four-second sample showed the host over 80% idle. Other applications were running on the host.

Each run submitted 3,000 three-step Flows on a fixed schedule offering 50 Flows/s: bursts of 10 every 200 ms (300 bursts), 100 every 2 s (30) or 500 every 10 s (6). Three passes covered four arms at each size, 36 runs in all, with the run order rotated:

| Arm | Creator notifies | Gossip |
|---|---|---|
| B | One, round-robin | Off |
| C | One, round-robin | On |
| D | One, fixed (bench-0) | Off |
| E | One, fixed (bench-0) | On |

**Distribution.** Shares pool each configuration's 9,000 wins. Moves is the mean, over the three runs, of the fewest Flows that would have to change executor for a 750/750/750/750 split. A per-run measure keeps imbalances that reverse between runs from cancelling out. Lower is better.

| Size | Arm | bench-0 | bench-1 | bench-2 | bench-3 | Moves |
|---:|---|---:|---:|---:|---:|---:|
| 10 | B | 24.90% | 25.72% | 24.86% | 24.52% | 37.0 |
| 10 | C | 24.67% | 24.96% | 24.99% | 25.39% | 25.0 |
| 10 | D | 93.12% | 5.37% | 1.40% | 0.11% | 2,043.7 |
| 10 | E | 29.37% | 24.98% | 20.73% | 24.92% | 135.0 |
| 100 | B | 23.79% | 24.94% | 25.37% | 25.90% | 39.7 |
| 100 | C | 24.06% | 25.09% | 25.19% | 25.67% | 29.7 |
| 100 | D | 94.14% | 3.54% | 1.40% | 0.91% | 2,074.3 |
| 100 | E | 23.03% | 25.54% | 25.53% | 25.89% | 59.0 |
| 500 | B | 24.87% | 24.73% | 24.72% | 25.68% | 27.3 |
| 500 | C | 24.43% | 24.72% | 25.33% | 25.51% | 25.3 |
| 500 | D | 32.73% | 21.61% | 22.71% | 22.94% | 232.0 |
| 500 | E | 24.29% | 24.81% | 25.07% | 25.83% | 34.0 |

**Participation and latency.** An executor joins a burst with its first step a on one of the burst's Flows. Drain runs from the burst's first `create()` to its last Flow's step c. "Last join" is when the fourth executor joined, over the bursts all four took part in. Times and win rates are medians of the three run values.

| Size | Arm | All four joined | Last join p50 | Drain p50 | Drain p99 | Win rate |
|---:|---|---:|---:|---:|---:|---:|
| 10 | B | 898/900 | 39.8 ms | 88.9 ms | 425.8 ms | 83.31% |
| 10 | C | 900/900 | 36.4 ms | 86.9 ms | 400.1 ms | 82.64% |
| 10 | D | 2/900 | — | 103.7 ms | 271.8 ms | 95.39% |
| 10 | E | 900/900 | 37.1 ms | 87.2 ms | 367.0 ms | 82.58% |
| 100 | B | 90/90 | 127.9 ms | 869 ms | 1,754 ms | 96.65% |
| 100 | C | 90/90 | 126.1 ms | 882 ms | 1,676 ms | 96.22% |
| 100 | D | 20/90 | 1,030.8 ms | 882 ms | 1,755 ms | 97.47% |
| 100 | E | 90/90 | 134.4 ms | 837 ms | 1,725 ms | 96.37% |
| 500 | B | 18/18 | 130.0 ms | 4,551 ms | 6,221 ms | 93.05% |
| 500 | C | 18/18 | 138.6 ms | 4,401 ms | 6,189 ms | 96.31% |
| 500 | D | 18/18 | 1,056.7 ms | 4,442 ms | 6,187 ms | 91.30% |
| 500 | E | 18/18 | 149.5 ms | 4,480 ms | 6,293 ms | 93.96% |

Two of the size-10 D runs had a single burst that all four joined, and the third had none, so no median is given.

| Median ms of CPU per Flow | B | C | D | E |
|---|---:|---:|---:|---:|
| MariaDB, size 10 | 5.40 | 5.27 | 5.12 | 5.46 |
| MariaDB, size 100 | 4.85 | 4.73 | 4.65 | 4.80 |
| MariaDB, size 500 | 5.07 | 5.02 | 4.99 | 5.09 |
| JVM, size 10 | 13.13 | 12.56 | 13.27 | 13.46 |
| JVM, size 100 | 15.23 | 14.43 | 14.14 | 13.60 |
| JVM, size 500 | 14.74 | 14.93 | 14.92 | 14.33 |

**Gossip brought every executor into every burst.** With gossip, all four executors joined every burst at every size. With a fixed recipient and no gossip, bench-0 took 93–94% of the Flows in small and medium bursts. Its peers joined only by polling, about one second after a burst's start, by which time a ten-Flow burst was over. Gossip cut that last join to 134–150 ms in medium and large bursts. At size 500, D's split was 32.73% against at most 25.83% with gossip, and E needed 34 moves against D's 232.

**With round-robin, gossip added little.** The creator already wakes each executor in turn, so C's last join was within 4 ms of B's at sizes 10 and 100, and 9 ms later at size 500. C had the fewest moves of the four arms at every size, but its margin over B was 12, 10 and 2 moves. Drain medians differed by less than 4% between B and C.

**Win rate alone is the wrong target.** D had the best win rate for sizes 10 and 100 because one executor did nearly all the work, with few competitors. Read win rate alongside the split and participation.

**Gossip has a tail cost for small bursts with a single recipient.** At size 10, E's median drain was 87.2 ms against D's 103.7 ms, but its median per-run p99 was 367.0 ms against 271.8 ms. More executors competed for ten Flows, and the win rate fell from 95.39% to 82.58%.

**Cost.** CPU per Flow showed no systematic difference with gossip. Gossip did add notifications: across the three size-10 round-robin runs, 9,000 creator notifications were followed by 3,599 broadcasts that sent 10,797 wake-ups to peers, about 1.2 extra wake-ups per Flow. These were in-process calls. UDP delivery cost, packet loss and partitions were not measured.

**Caveats.** With only 30 or six bursts per run, a run's p99 at sizes 100 and 500 is its slowest burst, usually the first. `uniformity.csv` gives first-burst and later-burst drains separately: at size 100 the first burst took 1.68–1.76 s and later ones about 0.85–0.88 s. Throughput reported over a whole run can exceed 50 Flows/s, because the last burst ends before its interval would. The arrival schedule is regular: irregular arrivals and recorded traces remain to test.

**Correctness.** With the rank rotation below, 48 runs completed 144,000 Flows with 432,000 committed Transitions and 576,000 checkpoints. Every Flow of the 4,032 bursts was attributed to an executor. The 10,657 broadcasts and their 31,971 wake-ups reconciled with the observers' totals, and every run's batch attempts and wins with its acquisitions. There were no replays, membership losses, abandoned heartbeats, unknown outcomes, discarded connections or acquisition errors. No NEXT reads or DRAIN attempts occurred, so the cursor-budget question was open then; the budget has since been [retired](#cursor-budget-retired).

### Rank rotation, 27 December 2026

Twelve runs of the sustained immediate workload from the [gossip experiment](#gossip-and-notification-recipients-27-december-2026), with the creator notifying all executors and gossip off. Rotations 0 to 3 in each of three passes put every executor in every preferred segment three times. Each rank's figures pool its holders' attempts and wins.

| Rank | Preferred rows of a full page | Attempts | Wins | Losses | Win rate | Runs led |
|---:|---|---:|---:|---:|---:|---:|
| 0 | 1–25 | 10,157 | 9,100 | 1,057 | 89.59% | 0 |
| 1 | 26–50 | 10,423 | 8,653 | 1,770 | 83.02% | 0 |
| 2 | 51–75 | 10,389 | 8,685 | 1,704 | 83.60% | 0 |
| 3 | 76–100 | 10,223 | 9,562 | 661 | 93.53% | 12 |

| Executor | Attempts | Wins | Win rate |
|---|---:|---:|---:|
| bench-0 | 10,310 | 9,069 | 87.96% |
| bench-1 | 10,314 | 8,893 | 86.22% |
| bench-2 | 10,295 | 8,962 | 87.05% |
| bench-3 | 10,273 | 9,076 | 88.35% |

**The advantage follows the segment.** Rank 3 led all 12 runs in both win rate and wins, and each executor led exactly the three runs in which it held rank 3. Win rates differed by 10.51 percentage points between ranks and by 2.13 between executors. The U shape of the [earlier totals](#position-effect) remains: the outer segments won most, the last segment more than the first.

A rank prefers a quarter of the page but may attempt other rows, so these rates belong to the executor holding the rank, not to the rows themselves. Two hypotheses could explain the shape, and neither has been tested:

1. **Boundary overlap.** The candidate set changes continuously, so executors reading at different moments see shifted page boundaries. A middle segment can then overlap neighbors on both sides, an outer one on one side only.
2. **Candidate freshness.** The candidate query orders by due time and then by ascending `flow_key`. In this workload the last segment holds the newest candidates on the page, which competitors have had less time to see and claim.

Together they would explain why both outer ranks beat the middle ones and the last beats the first. Confirming them needs per-read page boundaries and candidate ages. No production change is proposed: rotating ranks over time would need either coordination or synchronized clocks, and the executors don't depend on synchronized clocks. Distribution between executors stayed close under all configurations with notifications reaching everyone.

### Recommendation

Given the preference for uniform distribution and for resilience when a creator reaches only some executors:

| Setting | Recommendation |
|---|---|
| Adaptive pick-up | Opt-in |
| Simultaneous claims | 5 |
| Offset k | −0.5 |
| Fallback poll | 1 s |
| Gossip | On wherever peer delivery is available |
| Gossip setting | Chosen when the executor is built: `adaptivePickUp(group)` with gossip, `adaptivePickUp(group::position)` without. No runtime switch. |
| In process | The creator notifies all executors, `creatorBuilder.notifier(group)`, pending the burst comparison below |
| Across JVMs | One recipient plus gossip, pending UDP measurements |

Gossip matters most when notifications reach only some executors: it replaced a one-second polling delay with about 140 ms. When the creator already reaches every executor, it changed little. It stays on as insurance against uneven delivery. Its resilience to lost or partitioned UDP delivery still needs testing once that transport exists. Recipient caps and other network optimizations wait for those measurements.

Round-robin creator notification is possible through `FlowSubmissionNotifier`, but there is no production implementation and none is planned yet: `LocalPickUpGroup` as a notifier wakes all executors. Notify-all with gossip has not been run with bursts. To complete the comparison, run it at the three burst sizes, three passes each:

```sh
export FLOWER_BENCHMARK_WORKLOAD=burst FLOWER_BENCHMARK_NOTIFY=all FLOWER_BENCHMARK_PEER_HINTS=1
# FLOWER_BENCHMARK_BURST_SIZE / FLOWER_BENCHMARK_BURST_INTERVAL_MILLIS: 10/200, 100/2000, 500/10000
```

Rotating ranks in production, a runtime gossip switch and synchronized clocks are not needed.

Next: that burst arm. The large-capacity cursor-budget comparison [ran later](#budget-screening-27-december-2026), and the budget was then [retired](#cursor-budget-retired).
