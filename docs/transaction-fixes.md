# Transaction overhead reduction — proposed fix backlog

**Status — backlog approved in review. FIX-01, FIX-02, FIX-13, FIX-04, FIX-05, FIX-14, FIX-03, FIX-06, FIX-12, FIX-12C, FIX-07, FIX-11, FIX-08, FIX-09, FIX-10a and FIX-10b are done.**
Track release readiness in the [Flower Cluster release checklist](release-checklist.md).

See the [engineering notes](notes.md) for trade-offs and the
[transaction inventory](transactions.md) for current SQL and operation numbers.

## Proposed order

Savings are estimated uncached round trips unless stated otherwise.

| ID | Priority | Task | Potential savings |
|---|---|---|---|
| FIX-01 | P0 | **Done.** Restore the production orphan sweep interval in the benchmark and establish a new baseline. | Minimal |
| FIX-02 | P0 | **Done.** Add a benchmark switch for prepared statement caching and compare both settings on unchanged SQL. | Up to 23 per Flow then, 13 since FIX-06 |
| FIX-13 | P0 | **Done.** Recommend prepared statement caching for every production pool, and run the integration tests with it. | [18.8% more Flows/s on Vert.x 5.2.5](benchmark.md#prepared-statement-cache) |
| FIX-14 | P0 | **Done.** Read a page of the backlog per pick-up query, not all of it (2). | [33.4% more Flows/s with 24,000 waiting](benchmark.md#pick-up-from-a-large-backlog) |
| FIX-10a | P0 | **Done.** Measured candidate refresh and the cost of reading the first and subsequent pages (2). | With four concurrent claims, refreshing after five attempts raised median throughput from 137.0 to 222.9 Transitions/s. No clear gain over unlimited claims. |
| FIX-03 | P1 | **Done.** Replace generic resource deletion with a conditional DELETE during finalization (5). | 8 per completed Flow |
| FIX-04 | P1 | **Done.** Eliminate the initial Flow SELECT before intermediate and final saves (4–5). | 10 per Flow |
| FIX-05 | P1 | **Done.** Remove the hook savepoint pair only if rollback detection and retry behavior are preserved (4–5). | 10 per Flow |
| FIX-06 | P1 | **Done.** Eliminate the executor lock SELECT during acquisition (3a–3b). | 2 per attempt reaching the resource write |
| FIX-12 | P1 | **Done: `mergeLastStepSave`, on by default in `ClusterExecutor`.** Make the final save in place of the last step's. | 1 commit per Flow, measured; round trips not measured |
| FIX-12C | P1 | **Done: `firstCheckpointInAcquisition`, on by default in `ClusterExecutor`.** Write the `BEFORE_FLOW` checkpoint in the acquisition (3a–3b). [Design and benchmark](fix-12c-design.md). | 1 transaction per Flow, measured: Transitions/s +15.6% MariaDB, +13.7% Galera |
| FIX-07 | P2 | **Done, guarded only; release throughput doubled on MariaDB and PXC: [fix-07-design.md](fix-07-design.md).** Replace generic release with a conditional UPDATE (6). Autocommit deferred. | 14 per release (20 in autocommit, deferred) |
| FIX-08 | P2 | **Done: [fix-08-design.md](fix-08-design.md).** Release all holdings with one UPDATE during node cleanup (11–12), through the forced `lock_id` index: no ceiling on holdings, and unrelated acquisitions no longer wait on a dense cleanup. | 8 per cleanup with holdings |
| FIX-09 | P2 | **Done: [fix-09-design.md](fix-09-design.md).** With `refreshCandidatesAfter`, a round remembers at most a page of tried keys, and each cursor gets a page's worth of attempts before it moves on (2). | Memory stability |
| FIX-10b | P2 | **Done.** [Opt-in adaptive pick-up](pickup-tuning.md#using-adaptive-pick-up) with preferred segments, bounded batches and local notifications. Discovery SQL unchanged. Observer events for peer hints, resumptions and batches. No cursor budget and no attempted-key memory: each batch reads again from the same cursor, and every read is authoritative ([retired](pickup-tuning.md#cursor-budget-retired)). | Integrated build matches the scratch benchmark ([results](pickup-tuning.md#integrated-adaptive-pick-up-27-december-2026)); gossip with a single recipient involves all executors 70% sooner ([results](pickup-tuning.md#gossip-and-notification-recipients-27-december-2026)); with gossip every executor joined every burst of 10, 100 and 500 Flows, and round-robin with gossip split work most evenly ([bursts](pickup-tuning.md#short-bursts-after-idle-27-december-2026)); the first and last page segments win more claims whichever executor holds them ([rank rotation](pickup-tuning.md#rank-rotation-27-december-2026)); at large capacity the budget was spent in every run of the [A/B/C screening](pickup-tuning.md#budget-screening-27-december-2026), and draining stale reads won 16% of its attempts; budget and strategies then [retired](pickup-tuning.md#cursor-budget-retired); the single algorithm then [lost 3,557 claims against C's 15,787](pickup-tuning.md#simplified-algorithm-27-december-2026) over the same four cells, with higher throughput than A and C in each, and a less even split than C. v1 is frozen. With repeated checkout failures while acquiring 50 Flows, discovery reads rose from 200 to 4,340 in 30 s and healthy throughput fell 7.7%, while the first two executors together started at most one healthy Flow per 30-second window ([follow-up](pickup-tuning.md#persistent-failures-27-december-2026)) |
| Follow-up | Proposed | Persistent acquisition failures in adaptive pick-up. When checkout fails before execution, a Flow can remain eligible and trigger repeated claims, with one query per batch ([measured](pickup-tuning.md#persistent-failures-27-december-2026)). A Flow saved as `FAILED` after an execution error is terminal and excluded from pick-up. Design a remedy separately from frozen v1. Discuss any thresholds or delays first. | Healthy work continues during repeated acquisition failures |
| Follow-up | Proposed | Explicit acquisition groups: an executor counts the peers competing for the same work, voters or not. `PickUpPeers.EPHEMRA` stays restricted until then. Also for UDP notifications. | Correct batch sizes across JVMs |
| Follow-up | Proposed | [UDP submission notifications and executor endpoint discovery](#udp-notifications) via Ephemra node IDs, advertised IP or hostname and port. | Measure time to first step |
| FIX-11 | P3 | **Done, option B; contended throughput +13% on PXC: [fix-11-design.md](fix-11-design.md).** The guard's statements packed into three queries a commit, two a rollback. | 12 per Flow, warm (34 → 22) |

## Acceptance criteria

### Baseline

- **FIX-01.** Use the 60-second production default. Keep fast recovery tests
  independent of the benchmark. Record the effective interval in the baseline.
- **FIX-02.** Report the cache setting. Measure warm and uncached runs
  separately. Keep caching off when isolating subsequent SQL changes.
- **FIX-13. Done.** Callers build the production pools. The READMEs recommend
  caching and document its limits. The integration tests run with the cache on
  by default and off with `FLOWER_IT_CACHE_STATEMENTS=0`. Hidden rollbacks,
  retries and connection reuse were checked both ways. The benchmark still
  defaults to off. On MariaDB 11.4.5 with Vert.x 5.2.5, caching raised median
  throughput from [207.4 to 246.4 Flows/s (+18.8%)](benchmark.md#prepared-statement-cache).
  On Galera, the driver lost a cached statement's parameter types after a
  conflict. The build uses the fixed driver in the `vertx-sql-client` submodule
  until a release has the fix.
- **FIX-14. Done.** Each pick-up query read and sorted the whole due backlog on MariaDB
  11.4.5 and MySQL 8.4.13: about 19 and 24 ms for a page of 20 with 24,000 Flows
  waiting, and 175 and 204 ms with 200,000. The query now asks each status,
  FlowType and kind of due time for its own first page, which
  `idx_status_type_due` has in order. The candidates and their order don't change,
  nor does the schema. With 200,000 waiting, a page of 20 now takes about 1 ms on
  MariaDB. Its cost grows with the number of FlowTypes instead, and with owned
  Flows and index entries not purged yet ([details](transactions.md)). An executor
  now refuses FlowType names the store can't hold: with both `T` and `T `
  registered, a page would have listed the same Flows twice. Three benchmark pairs
  with 24,000 Flows waiting raised median throughput from 305.3 to 407.4 Flows/s
  ([+33.4%](benchmark.md#pick-up-from-a-large-backlog)). Still to do: a trial with
  a higher cache SQL limit.
- **FIX-10a. Done.** On MariaDB 11.4.5 with shuffled pages of 100 and four
  concurrent claims per executor, refreshing after five attempts beat refresh
  off in all three pairs. Median candidate reads rose from 278 to 1,469.
  A separate three-pair comparison found no clear throughput advantage over
  the defaults (182.6 versus 186.4 median Transitions/s). Defaults stayed unchanged.
  With 1,000 to 100,000 free submitted Flows, both the first and subsequent
  page queries examined 300 rows and sorted 100 at every tested backlog size.

### Main path

**F-Locker API.** `deleteStandalone` exists since FIX-03, `releaseStandalone` since FIX-07, `releaseAll` since FIX-08. Keep the existing general
methods available to other callers.

| Task | Method | Zero affected rows |
|---|---|---|
| FIX-03 | `deleteStandalone(tx, resourceId, lockId, generation)` | Fail with `OwnershipLostException` |
| FIX-07 | `releaseStandalone(client, resourceId, lockId, generation)` | Return `false` |
| FIX-08 | `releaseAll(tx, lockId)` | Return `0` |

Both standalone methods require **no parents or children**. Bulk release by
lock ID has no such restriction. The two `tx` methods run in the caller's
transaction. Accept a Vert.x `SqlClient` for `releaseStandalone` so the same
statement can run on a guarded connection or through an autocommit pool.

- **FIX-03. Done.** Final saves use `deleteStandalone`: one DELETE that checks the
  resource ID, owner and generation, instead of five statements. A missing resource
  is now reported as ownership lost without F-Locker's `ResourceNotFoundException` as
  the cause: telling the cases apart takes another read. Error 1451, for a resource
  with an edge, is passed on as it is, so the guard still looks for a hidden rollback.
  Tests cover stale owners, a rollback that restores the resource, and edges in both
  directions. Benchmarked [together with FIX-06](benchmark.md#fewer-statements-per-flow).
- **FIX-04. Done.** `FlowStoreHook.flowKey` lets a hook give the Flow's key,
  and `ClusterStoreHook` takes it from the ownership token. The store then skips
  the read and updates by key and FlowId. Hooks that don't know the key keep the
  read. The hook refuses a token of another Flow. A save both stale and without
  ownership is now reported as ownership lost, and a stale version found after
  the hook triggers `notCommitted` on the final failed attempt. A final save
  whose resource is gone fails with `OwnershipLostException`. On MariaDB 11.4.5, saves sent no version reads:
  five prepared executions fewer per Flow, as predicted. Five benchmark pairs per
  cache setting raised median throughput from 231.4 to 250.8 Flows/s (+8.4%) with
  the cache on and from 189.5 to 208.9 (+10.2%) with it off. MariaDB and the
  executors together used 7.4% and 9.0% less CPU per Flow.
- **FIX-05. Done.** The store no longer sets a savepoint around its hook. The
  guard's own finds the same rollbacks: at commit if the Flow update matched its
  row, or through `failAfterCheck` if it didn't. Tests roll the transaction back
  unseen before the hook, after its statement and after the update, each with a
  current and a stale version. Median throughput rose from 246.0 to 255.2 Flows/s
  (+3.7%) with the cache on and from 210.1 to 221.8 (+5.6%) with it off.
  **One accepted difference:** if the Flow update after a hidden rollback waits
  for a lock until it times out, the save fails with error 1205 and isn't
  retried, as for any lock timeout. The inner savepoint found the rollback before
  the update and retried. Nothing is committed either way.
- **FIX-06. Done.** `tryLockLeaf` and `createLockedLeaf` no longer read the
  executor's lock first: the foreign key checks it. F-Locker turns error 1452 into
  `LockNotFoundException` and passes other errors on. An empty result means that the
  claim lost, and no longer that the lock exists. Foreign key checks must be on. The
  claim now locks the resource row before the lock's row. With FIX-03, three
  benchmark pairs raised median throughput from 414.9 to 461.0 Flows/s
  ([+11.1%](benchmark.md#fewer-statements-per-flow)).

**Design FIX-04 and FIX-05 together, then implement in separate commits.**
The failure-only check is `GuardedTransactions.failAfterCheck`, done with
**FIX-04**. It runs before any diagnostic read after a zero-row Flow update. A
hidden rollback can occur before the Flow update, and a diagnostic read would
then run in a new transaction.

Rolling back to the outer savepoint undoes the hook's writes, so use this
check only when the attempt must already fail.

```sql
-- On a zero-row Flow update, check whether the original transaction survived.
ROLLBACK TO SAVEPOINT flower_tx_guard;
```

- Error 1305 means the guard is missing. Test that this becomes a retryable
  hidden rollback and skip the diagnostic read.
- On success, classify the zero-row update as a write conflict. Any diagnostic
  read now sees the transaction after rollback to the guard.
- Propagate other errors. Verify full rollback and cleanup on every failure
  path. Successful saves should issue no extra commands.

### Review checkpoint frequency before P2

**FIX-12. Done: option A, on by default in `ClusterExecutor`.** Three ways to save a
commit were considered:

- **A. Merge the last step's save with the final one. Implemented** as
  [`mergeLastStepSave`](../../flower-persistence/docs/persistence.md#merging-the-last-steps-save), only
  for Flows whose end has no delay, with no other EventProfile and with the default checkpoints.
- **B. Omit the `BEFORE_FLOW` save. Rejected.** After a crash in the first step its rerun would be a
  fresh start: `wasResumed()` would be false though the step may have run, `BEFORE_FLOW`
  functions would run again, and their unsaved state would be lost.
- **C. Do the `BEFORE_FLOW` save inside the claim. Done, on by default**: [fix-12c-design.md](fix-12c-design.md).

A removes one of seven lifecycle commits: measured, five committed checkpoint saves per Flow
became four, with the same Transitions. Three matched off/on pairs each on MariaDB 11.4.5 and a
two-member Percona XtraDB Cluster 8.4.13, disk-backed, `innodb_flush_log_at_trx_commit=1`, four
executors, 3,000 Flows a run. A won all six pairs:

| | MariaDB | Galera |
|---|---:|---:|
| Committed Transitions/s, median paired change | +15.4% | +6.6% |
| Database CPU per Flow, median paired change | −10.8% | −16.7% |
| JVM CPU per Flow, median paired change | −5.7% | −2.0% |

Database CPU fell in every pair. The estimated 10 uncached round trips saved weren't measured. One
merged Galera run lost a member once, a heartbeat finishing after its deadline: fencing refused 19
writes, 19 steps ran again, and every Flow finished. The other five Galera runs had none. The
mechanism is confirmed in Ephemra's code: the next heartbeat was sent `H` after the previous one
completed, so each had 4 s less the previous one's latency before the 7 s deadline. The sequence
is inferred from the aggregates: one heartbeat decided after at least 1.86 s, then one abandoned
with at most 2.14 s left, neither near `H`. Ephemra now counts `H` from the previous send, and the
benchmark writes a per-attempt heartbeat timeline. Whether A's change in load narrowed the margins
(they were lower in all three merged Galera runs) is still open, for the matched runs with that
timeline. The host was shared. The cost model
below has A off.

### Rare paths and follow-up work

- [ ] **POST-06 — Evaluate configurable transaction guards on MariaDB.** Keep
  `GUARDED` as the default. Prototype an explicit per-pool `STANDARD` mode using
  plain `BEGIN` and `COMMIT` or `ROLLBACK` for validated MariaDB configurations.
  Apply the same choice to all users of that pool. Keep PXC guarded because it can
  lose a rollback error on prepared statement close. See the
  [transaction guard rationale](../../flower-mysql-transactions/README.md).
  - Preserve commit-outcome reporting, physical connection disposal after uncertain
    cleanup, transaction boundaries, ownership fences, membership checks and version checks.
  - Test conflicts during statement eviction, failed rollback, lost commit replies,
    connection reuse and rejection of unsupported configurations.
  - Add `FLOWER_BENCHMARK_TRANSACTION_MODE` to the harness and record the effective
    mode. Compare both modes on standalone MariaDB and MariaDB Galera with identical
    load, placement, applier count and consistency settings. Check round trips,
    throughput, p99 latency, backlog and correctness before considering any rollout.

- **POST-05 — Preserve cleanup-test failures.** In
  `ClusterExecutorIT.bothCleanupsOfANodeReleaseItOnce`, ensure the test releases
  the held commit even if `awaitLockWait()` or the following assertion fails.
  Close the pool after the transaction settles. If cleanup also fails, retain
  the original exception and report the cleanup error as suppressed. Verify by
  forcing the lock-wait check to fail while the commit is held and checking
  that the test reports that failure and leaves no transaction open.

- **Open design review — overlapping step execution after membership loss.**
  See [Flow abort and shutdown](#flow-abort-and-shutdown) for the proposed
  policy shared with graceful shutdown.
  `ClusterExecutor.NodeListener.onLost` stops new claims under the lost node ID.
  If cleanup releases a Flow while executor A is still in a step, B can acquire
  it and run the same step from the last checkpoint. The ownership fence rejects
  A's stale save, but cannot undo an external request. In the FIX-11 PXC runs
  N1S and C3S, two nodes lost membership in each run. All four local cleanup
  transactions rolled back with 1213. Both runs finished all 2,000 Flows
  without repeated steps. They motivated the question and did not demonstrate
  overlap.
  - Let the executor initiate aborts. On loss, revoke a signal tied to the
    old node instance. Check it again when a pending acquisition commits,
    before starting or resuming a Flow. The executor could also refuse stale
    local saves before issuing SQL. That alone would leave work between
    checkpoints running. For a stop before the next step, have Flower check
    the signal before dispatch. Keep the database fence in either design.
  - Proposed policy for `@FlowType.abortOnMembershipLoss`:
    - `EXECUTOR_DEFAULT` (default) follows the executor's
      `abortOnMembershipLoss(boolean)` setting, initially `false` for compatibility.
    - `YES` enables automatic abort for this Flow type regardless of the executor setting.
    - `NO` disables automatic abort for this Flow type regardless of the executor setting.
    Test all six combinations. The database fence applies in every case.
  - When automatic abort is enabled, stop scheduling the old execution
    at the next safe boundary, including after a delay or asynchronous return.
    Abort only that local attempt. Leave the durable Flow resumable from the
    last committed checkpoint. Never turn ownership loss into a terminal
    `FAILED` write. Cancelling the copy from `FlowFuture.getFuture()` cannot
    stop a Flow.
  - Proposed system parameter: `@FlowAbortNotifier` gives a running step a
    read-only signal for this execution. Allow polling before external work
    and registering a callback to cancel a pending request. Signal once,
    include the reason, notify late subscribers immediately and never block
    the membership callback. Consider allowing notification alone even when
    automatic stopping is disabled.
  - Alternatives: configure the policy by Flow type on the executor for
    deployments that cannot edit Flow classes, or expose a local abort event
    for cleanup and metrics. Define inheritance, child Flow behaviour and
    races with a final save that already committed. Avoid interrupting shared
    worker threads.
  - Evaluate stopping new steps and requesting cooperative cancellation of work
    owned by the lost node ID, including claims still completing. Leave a
    rejoined node's work alone. Keep fencing and recovery independent of whether
    the old process responds. Document idempotency or destination-side fencing
    for external effects that can outlive cancellation.
  - In a two-executor test, hold A inside a step, let cleanup commit and B
    acquire, then record whether B enters the same step before A exits. Resume A
    and verify its stale write fails and B finishes. Cover a paused A that
    cannot receive cancellation and a failed local cleanup followed by voter cleanup.
- **FIX-07.** Verify generation advancement and safe retries after a lost
  acknowledgement and reacquisition, and the four Galera race winners. A
  release with nothing to release now commits empty. Autocommit is deferred: it
  would bypass the guard's `OP_RELEASE` events, and its hidden-rollback
  behaviour needs validating first.
- **FIX-08. Done.** Bulk release and lock deletion stay in one transaction.
  The `UPDATE` forces `idx_resource_lock`: unforced, every server scanned the
  table for a lock holding most of it, locking every resource.
- **Follow-up — the cleanup's lock-order deadlock.** An acquisition with a
  node's own lock, waiting on that node's cleanup, deadlocks with its deletion
  of the lock: confirmed in FIX-08. The victim depends on the acquisition:
  claiming an existing resource, the cleanup on MariaDB and MySQL and the
  acquisition on both Galera servers; creating a new one, the acquisition on
  all four. Correct either way, as the voters' cleanup is retried. Locking the
  `lock` row first, in the cleanup's mapping read, may avoid it without an
  additional round trip; that order hasn't been validated. See
  [fix-08-design.md](fix-08-design.md#lock-ordering). Investigate separately.
- **FIX-09. Done.** With `refreshCandidatesAfter`, a round remembers at most
  one page of attempted keys. A key stays excluded while it appears in
  consecutive reads. After a page’s worth of attempts at the same starting
  position, the executor finishes the current list and moves on.
- **FIX-10b. Done.** [Adaptive pick-up v1](pickup-tuning.md#using-adaptive-pick-up)
  is opt-in and frozen. Each executor prefers its segment and waits for
  the batch to settle. If it attempted any claims and still has capacity,
  it reads again from the same starting position. Each fresh read determines
  eligibility, with no remembered attempts or cumulative attempt limit.
  Both the single-Flow and three-Flow retry tests passed on MariaDB and MySQL.
  The [simplified benchmark](pickup-tuning.md#simplified-algorithm-27-december-2026)
  covered 30,000 Flows. [Persistent acquisition failures](pickup-tuning.md#persistent-failures-27-december-2026)
  remain a separate reliability follow-up.
- <a id="udp-notifications"></a>**Follow-up — notify executors across processes.** Evaluate a small optional
  UDP transport between `FlowSubmissionNotifier` and `requestPickUp()`.
  After a confirmed submission, send a nonblocking work hint to one eligible
  executor in rotation. Keep Flow IDs and state out of the datagram. The
  database still decides ownership. Keep polling for delayed work, missed
  hints and busy executors.
  - Explore discovery through the Ephemra instance ID. Advertise a reachable
    endpoint on the cluster executor mapping when its listener is ready.
    Consider nullable `notify_host` (hostname, IPv4 or IPv6) and `notify_port`
    (1–65535), set together. Keep the advertised endpoint separate from the
    local bind address. Resolve names outside the submission callback.
    Remove the endpoint with the mapping on loss or voter cleanup. Cache
    eligible endpoints in the creator and refresh in the background. Avoid
    per-submission SQL. Define routing for different FlowTypes, startup,
    rejoining with a new ID, stale addresses and an empty cache.
  - Bound and coalesce hints. Define trusted network boundaries, validation
    and rate limits. Test separate processes, packet loss, duplicates,
    delayed packets, listener shutdown and failed sends. Submission success
    and eventual pickup must be independent of notification delivery.
  - Compare polling, notifying one and notifying all under immediate arrivals
    with running executors. Compare UDP with the existing in-process callback
    at 100 ms, 1,000 ms (executor default) and 5,000 ms poll intervals.
    Measure idle queries per second and the delay from eligibility to pickup
    for delayed Flows and deliberately dropped hints. Set a fallback latency
    target before recommending a longer interval. Report submission-to-first-step
    p50/p99, empty reads, competing claims, CPU and throughput. A backlog
    submitted before startup cannot measure notification latency.
  - [Test bursts after idle](pickup-tuning.md#bursts-after-idle) at the same
    average load as steady arrivals. Compare one recipient, direct fan-out
    and bounded peer gossip. Measure how fast peers join and drain each burst.
  - [Keep draining until the queue is dry](pickup-tuning.md#drain-a-burst-without-a-polling-delay).
    Wake all eligible peers in parallel with local pickup. Prefer each
    executor's segment, then take work from other segments. Repeat bounded
    gossip while work remains. Resume as capacity returns without waiting
    for a poll. Verify one surviving worker can drain the entire queue.
- **FIX-11.** Done with option B: the guard's statements packed into few
  queries, the body on a guarded connection. Option C is deferred.

### Flow abort and shutdown

Design proposal only. Today `Flower.shutdownScheduler()` and
`ClusterExecutor.drain()` stop their schedulers with `shutdownNow()`.
Keep the existing `ClusterExecutor.shutdown()` contract for compatibility.

Core Flower would provide one way to abort a local execution. The executor
decides when to request it. Use the same policy values for two independent
`@FlowType` settings, `abortOnShutdown` and `abortOnMembershipLoss`.

| Value | Graceful shutdown | Membership loss |
|---|---|---|
| `EXECUTOR_DEFAULT` (default) | Follow the executor's `abortOnShutdown(boolean)` | Follow the executor's `abortOnMembershipLoss(boolean)` |
| `YES` | Request abort when shutdown begins | Request abort when this execution's node loses membership |
| `NO` | Allow completion during the grace period | Leave the running step alone. Ownership checks still apply. |

For example, a Flow can finish during a planned shutdown and stop promptly
when its executor loses membership by choosing `NO` for shutdown and `YES`
for membership loss.

| Proposed executor method | Behaviour |
|---|---|
| `shutdownGracefully(Duration timeout)` | Stop accepting work. Request abort for opted-in executions. Keep the scheduler and heartbeats running while the others finish. At the deadline, switch to immediate shutdown for all remaining executions. |
| `shutdownNow()` | Stop accepting work and request abort for every remaining execution, overriding both policy values. Skip the grace period. |

Both methods return `CompletableFuture<Void>`. The grace period limits time
allowed for normal execution. Both paths still stop the scheduler, settle
pending claims, release outstanding ownership and close membership before
reporting successful shutdown. Keep the database pool available for cleanup.
An immediate request during graceful shutdown ends the wait without starting
a second cleanup.

Membership loss uses the same abort mechanism with a narrower scope. Stop
claims under the lost node ID immediately. Apply the membership policy only
to that instance's executions, even if the executor has already rejoined.
Do not wait for a grace period before cleanup or stop the shared scheduler.
If membership is lost during graceful shutdown, apply the loss policy to
the remaining work without extending the shutdown deadline.

An abort signals `@FlowAbortNotifier` once with the reason, cancels pending
delays and prevents late continuations from dispatching another step.
Running application code must cooperate. Complete the local execution with
`FlowAbortedException` and preserve the last durable checkpoint for recovery.
An already committed final save stands. Keep ownership fencing in every mode.

Test both executor defaults against all three values for each trigger,
including a delayed step, an outstanding asynchronous call, a claim that
commits during shutdown, timeout escalation, repeated requests, membership
loss during the grace period and rejoining under a new node ID.

## Cost model

The three-Transition benchmark Flow has one winning claim and five saves.
These estimates include submission and assume no losses, retries or releases.

| Stage | Round trips per Flow |
|---|---:|
| Before FIX-04 | 92 |
| After FIX-04 | 82 |
| After FIX-05 | 72 |
| After FIX-03 | 64 |
| Current, after FIX-06 | 62 |
| With ideal warm caching on the remaining statements | 49 |

Caching overlaps with SQL removal. Only 13 prepares remain after all four
changes. Measure throughput independently of these protocol estimates.

## Review and execution

Start with the baseline once authorized. FIX-11's design was reviewed, and
option B authorized separately.

After approval, keep each change independently reviewable. Include regression
tests and affected documentation. Preserve ownership fencing, recovery and
Galera correctness. Compare each optimization against a consistent baseline.

Claude implements. Codex reviews and runs integration tests and benchmarks.
The user coordinates reviews and makes all commits.
