# Choosing pick-up settings

## Live submissions

For live traffic use running executors and a 1,000 ms fallback poll. The proposed adaptive profile wakes all eligible executors by default. Use the existing one-recipient profile below as the control. The executor already defaults to a 1,000 ms poll. The benchmark still defaults to a backlog and 100 ms polling.

```sh
export FLOWER_BENCHMARK_WORKLOAD=immediate FLOWER_BENCHMARK_NOTIFY=one
export FLOWER_BENCHMARK_POLL_MILLIS=1000 FLOWER_BENCHMARK_SUBMIT_RATE=50
export FLOWER_BENCHMARK_EXECUTORS=4 FLOWER_BENCHMARK_CAPACITY=50 FLOWER_BENCHMARK_POOL=20
export FLOWER_BENCHMARK_PAGE=100 FLOWER_BENCHMARK_SHUFFLE=1
```

Use the [benchmark setup](benchmark.md) with an isolated test database. Start at 50 submissions/s only if all configurations can sustain it. Use a lower common rate if a queue grows. Compare 100 ms polling alone, 1,000 ms polling alone and 1,000 ms with one notification. Keep the same rate, number of executors and acquisition settings. Compare p50 and p99 from create to first step and from acknowledgement to first step. Measure idle reads separately. Under bursts also report queue drain time.

The benchmark already calls `requestPickUp()` in rotation. Concurrent hints coalesce. A full or inactive executor can drop the request. The in-process test excludes transport and discovery delays. Test [UDP delivery and discovery](transaction-fixes.md#udp-notifications) separately, including a stale peer, packet loss, delayed work and slower polling. No hint is generated when a scheduled Flow becomes due. With four idle executors, 100 ms, 1 s and 5 s intervals imply about 40, 4 and 0.8 poll opportunities per second respectively.

### Bursts after idle

Use a burst test alongside steady arrivals. The current benchmark supports paced or unthrottled submissions. Repeated bursts need a submission schedule. Keep total work, average offered load and creator concurrency equal. For example, submit 3,000 Flows over a 60-second schedule.

| Arrival pattern | Flows released together | Interval | Mean offered Flows/s |
|---|---:|---:|---:|
| Steady | 1 | 20 ms | 50 |
| Small bursts | 10 | 200 ms | 50 |
| Medium bursts | 100 | 2 s | 50 |
| Large bursts | 500 | 10 s | 50 |

Start with idle executors. Vary the initial phase relative to polling and replay the same schedule for every policy. Record actual submission and commit times so a slow creator cannot hide the burst. Compare polling, one recipient, all recipients and bounded gossip. For four known executors, use the existing in-process `all` mode as a direct fan-out control. Hold acquisition settings fixed across delivery policies, then repeat with adaptive batching at offset 0.5.

Measure time to first start on each executor, how quickly available workers join, p50/p99 time to first step, peak backlog, time to finish each burst and work left at the next burst. Track redundant reads, stale claims and CPU per Flow. Judge the extra work against the reduction in burst latency. A few redundant claims on an otherwise idle cluster may be inexpensive. Repeat with irregular arrival times or a representative recorded arrival trace when available.

### Should executors forward hints?

**Proposed adaptive default: bounded gossip enabled, with an opt-out.** For the in-process wake-up comparison use `FLOWER_BENCHMARK_NOTIFY=all`. This models the initial fan-out only. Repeated gossip during draining and the UDP transport still need implementation. Enabling the policy does not provision network endpoints. With no transport, retain polling.

When adaptive sizing counts all eligible executors in E, aim to wake all of them. In process, call each executor directly. Across processes, try sending to one executor which immediately forwards to all other known eligible peers in one hop while beginning its own pickup. Forwarded hints terminate there. Count distinct recipients, workers starting pickup and workers acquiring Flows separately. Delivery and available capacity remain uncertain, so maintain polling and allow an active executor to drain the backlog alone.

Compare notifying one, direct fan-out, immediate peer forwarding and a single redirect from a busy executor. On receipt of a fresh hint, schedule local pickup and enqueue UDP forwarding in parallel. Neither waits for the other's result or an acknowledgement. Use a short-lived hint ID, a bounded duplicate cache, a hop limit and rate limits. Coalesce repeated requests. Measure peer arrival skew and duplicate packets as well as p99 improvement, extra discovery reads and failed claims.

### Drain a burst without a polling delay

Treat a wake-up as a request to drain available work. A limited round already replaces completed attempts immediately within its window. Test continuing across round boundaries while work remains. Forward a fresh hint once in parallel with pickup. Local progress must remain independent of peer delivery.

Prefer the local segment first. If it is empty, try other segments before concluding the queue is dry. While fresh reads still show work, test periodically sending a new hint to involve peers that missed earlier packets. Coalesce sends, use a cooldown with jitter and stop on exhaustion. Receiving a hint alone cannot justify generating another. Compare one initial fan-out with ongoing bounded gossip. Count packets, redundant queries and the delay before idle peers join.

* While there is capacity and evidence of work, schedule the next batch or round immediately. Keep rounds single-file per executor, yield between rounds and preserve the cursor budget.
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

For an experimental batch, let F be the visible page size, E the number of eligible live executors including this one, and R the remaining capacity. Try at most `min(R, F, ceil(F / (max(1, E) - offset)))` eligible candidates. Keep the offset at **0.5** in comparisons. Call the tunable offset k. Keep k below 1 so the denominator stays positive for one executor. Negative values deliberately reduce the batch size. With four executors and room for 50, a full page of 100 gives 29 attempts before reconsidering the page. A separate limit of four would allow only four outstanding at once. Keep the FIX-09 cursor budget. The earlier scratch trial used a known E of four and allowed the full batch concurrently. It did not test live membership estimates, the best offset or serial batches.

For a separate sensitivity test sweep k through −0.5, 0 and +0.5 with the same participant count, concurrency and page policy. Disable the proposed minimum batch size for this test. With E = 4 and F = 100 the respective batches are 23, 25 and 29. Even with disjoint choices, four batches of 23 leave at least eight rows for another iteration. Check whether smaller batches improve responsiveness enough to justify extra reads. A single visible candidate still gets one attempt at negative k.

Test the prediction that immediate iteration with preferred slices and negative k defers contention to the tail. For each batch record attempts, distinct keys, competing attempts and wins, with the page size and peer arrival times. Compare early batches against the last partially filled page. Include a shuffled control and staggered reads.

Use `offset = 0` as the simplest control. The ceiling already guarantees at least one attempt for positive F and R. With four executors and sufficient capacity, pages of 100, 20 and 1 produce 25, 5 and 1 attempts at zero versus 29, 6 and 1 at 0.5. Test whether extra attempts reduce the time to drain a burst enough to justify duplicate claims. Neither formula guarantees coverage when executors sample independently.

Test a stale E of three with only one participant. Given 100 visible free Flows, sufficient capacity, no arrivals and successful claims, recomputing after each batch at offset 0.5 leaves 60, 36, 21, 12, 7, 4, 2, 1 and finally 0. Compare actual reads and drain time with E corrected to one. Test capacity limits separately. Flows still locked by lost nodes must await release or cleanup.

### Minimum batch size

Test a floor of **10 attempts per batch** before refreshing. Keep the number of simultaneous claims independent. At concurrency one, all ten can run serially. With positive F and R, use

    min(R, F, max(minBatch, ceil(F / (max(1, E) - offset))))

Stop earlier if eligible candidates run out. Respect shutdown, membership loss and the FIX-09 cursor budget. With the same stale count of three and offset 0.5, a floor of 10 reduces nine ideal batches to six, leaving 60, 36, 21, 11, 1 and 0. With four active executors and 20 visible Flows it also raises the attempts per worker from 6 to 10, potentially duplicating work.

Compare no floor, a fixed floor of 10 and a conditional floor after a refresh suggests peers are making little progress. For the conditional variant, compare previously visible unclaimed keys across reads after accounting for local wins. Treat that signal as a heuristic because pages shift. Hold concurrency and offset constant. Measure reads, stale claims, save waits and time to finish the last few Flows with healthy peers and stale membership.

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
