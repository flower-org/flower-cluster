# REL-01: persistent acquisition failures

Status: **implemented, 28 December 2026; release sign-off held.** Interleaving is the default partition, and A, C and the failure classification are in. See [the implementation](#implementation-28-december-2026). REL-02's integration tests are done (see [REL-02](#rel-02-integration-tests-28-december-2026)). REL-03's matched benchmarks found a progress regression with 90 failing Flows, so sign-off is held (see [REL-03](#rel-03-matched-benchmarks-28-december-2026)). Per-Flow deferral is implemented, as [its own design](per-flow-deferral-design.md) says, awaiting review and REL-03c.

Sections 1–10 are the design as reviewed. They describe adaptive pick-up v1, before these changes. Every proposal there kept the following unless it said otherwise:
- each fresh read is authoritative;
- a Flow whose acquisition failed is eligible again at once;
- no cumulative budget, remembered keys or stale-page draining;
- segments, shuffling, batch size, settlement and fencing are unchanged.

Every delay or threshold below is a proposal, with its reasoning.

## Decisions so far

| Proposal | Decision |
|---|---|
| A: exponential failure backoff | **Implemented** (section 4). `CONFLICT` counts as a failure: confirmed |
| B: spill into other segments after failures | Deferred |
| C: defer invalid records locally | **Implemented**, as designed in section 3 |
| D: lock-wait tuning | Separate investigation |
| F: move on after two failing batches | **Rejected**: it skips untried healthy Flows (section 3) |
| Idle backoff | None: polling is unchanged |
| Observer: classify `FAILED` | **Implemented**: `FAILED` kept, with a classification backed by exception types (section 6). The invalid-record type is in `flower-persistence-mysql`: approved |
| Interleaved partitioning (architect) | **The default**, after the healthy, failure and executor-death series. Contiguous stays available as an option |
| **Progress with ≥ 100 broken records** | **Release-blocking for adaptive pick-up.** C answers invalid records; section 3 lists what's left |
| E: defer Flows that keep failing, per Flow | **Implemented** after REL-03 ([design](per-flow-deferral-design.md)), with option 4 for A's count; release held until REL-03c |

## 1. The problem as measured

In the [persistent-failure run](pickup-tuning.md#persistent-failures-27-december-2026), every acquisition of 50 of 5,000 Flows failed for 30 s. The failures were injected at the pool checkout, by Flow ID. Averaged over each pair of runs:

| | Candidate reads | Attempts | Healthy Transitions/s | DB CPU s | JVM CPU s |
|---|---:|---:|---:|---:|---:|
| Healthy | 200 | 4,226 | 365.3 | 15.28 | 37.73 |
| Failing | 4,340 | 99,481 | 337.1 | 23.98 | 40.38 |

There are two separate effects:
1. **Load.** The two executors whose segments held the failing Flows retried them as fast as the database answered: about 1,600 attempts and 70 reads a second each.
2. **Lost progress.** Those two executors started no healthy Flow, or one, in 30 s. Healthy work went on only because ranks 2 and 3 had spare capacity and their segments were healthy.

Backoff (A) addresses the load. It doesn't address lost progress, and section 3 shows that lost progress can cover the whole cluster.

## 2. Acquisition outcomes

An acquisition is one transaction: claim the Flow's F-Locker resource, read its row `FOR UPDATE`, check it can run, and optionally write its first checkpoint. Each one reports a `ClusterObserver.Acquisition.Outcome`, mapped in `ClusterExecutor.acquisitionOutcome`.

| Outcome | Cause | Class | Still a candidate afterwards? |
|---|---|---|---|
| `ACQUIRED` | Committed | Success | No, it's locked here |
| `TAKEN_BY_ANOTHER` | The resource is locked, or another created it (`NotAcquiredException`) | Contention | No, once the winner commits |
| `NOT_RUNNING` | The row is final, gone, or a different Flow (`NotRunningException`) | Contention, with completion | No |
| `CONFLICT` | Deadlock or certification failure (1213), snapshot conflict (1020), hidden rollback | Contention | Yes, briefly |
| `LOCK_GONE` | This executor's node lock is gone (`LockNotFoundException`) | Node | The round gives up |
| `OUTCOME_UNKNOWN` | The commit wasn't acknowledged | Infrastructure, settled | Once the tentative token's release commits |
| `FAILED` | Everything else | **Mixed** | Yes |

Contention resolves itself: a lost Flow drops out of the reads once its winner commits. Only `FAILED`, and briefly `CONFLICT`, leave the Flow visible.

`FAILED` mixes two things:
- **Infrastructure:** the connection or pool failed, a lock wait timed out (1205), the server is read-only (1290), a table is full (1114), and so on. The Flow isn't at fault.
- **Invalid record:** the stored row can't be used. `MySqlFlowStore.toStored` throws for inconsistent rows. `Checkpoint.valueOf` throws for an unknown checkpoint name. `acquirable` throws when a Flow ran before but has no resource. These fail the same way on every attempt by every executor running the same version.

## 3. The open question: progress with ≥ 100 broken records

Codex asked what happens with four executors and 100 permanently broken records at the front of a 10,000-Flow backlog. The answer, from the code, not a measurement: **every adaptive executor stops making progress, for as long as the records stay broken.**

1. Candidates are read in due-time order, then key, 100 a page by default (`pickUpPageSize`).
2. A broken Flow keeps its due time, so it stays ahead of everything due later.
3. Once the first page is all broken, every batch attempts at least one Flow. Under v1's exit rule, a batch that attempted anything reads its cursor again, so the round never reaches the next page. A read moves on only when it attempted nothing.
4. Each round starts at the first page, so ending the round and starting another changes nothing. A only makes each repeat slower.

`PickUpTest.adaptiveTriesFailingFlowsAgainAtEveryRead` already shows step 3 on a small scale: the round reads its first page 21 times, and ends only when the test empties it.

It doesn't need 100 broken records at the front to begin with: **they gather there.** Healthy Flows that share the first page with broken ones are acquired and leave, and the next rows take their place. Once 100 records are permanently broken and due before the healthy ones, which is their natural order, the first page holds nothing else.

With fewer broken records the outage is partial. In the benchmark the 50 broken records filled the segments of ranks 0 and 1, and those two executors stopped making progress.

Scope:
- **Default pick-up isn't affected.** Without adaptive peers, a used-up page moves on (`nextPage`), so each round passes the broken Flows after one attempt each.
- **Adaptive pick-up is opt-in**, but this applies to it as shipped. It's a release concern for adaptive pick-up, not only a REL-03 measurement.

### Rejected: F, move on after two failing batches

Round 2 proposed F: after two consecutive batches at the same cursor with no win and only failures, move to the next page. Codex's counterexample:
- one executor, a page of 100, `k = −0.5`, so the batch is 67;
- the page has 67 broken records first and 33 healthy ones after;
- shuffling is disabled.

The executor attempts the 67 broken ones twice, then F moves past the 33 healthy ones it never tried. The next round can do the same again. Shuffling makes this less likely but doesn't rule it out.

F replaces one starvation with another, and it skips untried work, which is what we rejected in strategy B. My claim that F walks the backlog one page a second was also wrong. With a wait before every read and two failing batches per page, it's two waits per page.

### Proposed: C, defer an invalid record locally

A record that can't be used is different from an acquisition that didn't succeed. It fails the same way at every attempt until someone repairs it. Pick-up already handles Flows that this executor can't use: one whose resume failed with a `FlowResumeException` goes into `unresumableUntil` for `unresumableBackoff` (5 minutes by default), and `reserve` skips it locally.

C puts a Flow whose acquisition failed with a dedicated invalid-record exception (section 6) into the same deferral. Nothing else changes:
- **Skipped rows don't count.** A skipped row doesn't count against the batch, so after a reread the batch goes on to the next rows that aren't deferred.
- **A fully deferred page moves on.** A full page where every row is deferred here has nothing attempted, so the existing rule moves to the next page (`adaptiveMovesOnFromAFullReadAllSkippedHereFromTheOriginalSqlCursor`). A short page like that ends the round (`adaptiveEndsWhenAShortReadIsAllSkippedHere`).
- **No change to the exit rule, segments, shuffle or batch size.**

```
LOAD     [01 02 03 04 05 06 07 08 09]
ATTEMPT  [01 02 03]               INVALID_RECORD ×3, deferred here
RELOAD   [01 02 03 04 05 06 07 08 09]
ATTEMPT           [04 05 06]
```

With 100 invalid records at the front and four executors, each executor defers the ones it attempts. Each reread goes further into the page, because skipped rows don't count. Once the whole page is deferred, the executor reads the next one. Each executor pays one failed attempt per invalid record per deferral period: in Codex's example, 400 attempts in 5 minutes across the cluster.

What C needs, from Codex's review:
- **Explicit approval.** It changes candidate eligibility, as `FlowResumeException` already does.
- **Only typed failures.** Only an invalid-record exception defers a Flow, never `FAILED` in general, an unclassified failure or contention.
- **Bounded memory and expiry cleanup.** Today an expired entry is removed only when its Flow is read again (`eligible`). A Flow finished by another executor is never read again here, so its entry stays. That leak exists already for unresumable Flows. The fix is to purge expired entries on a timer that already runs, for example the sweep, so the map holds at most the invalid records found in one deferral period. I'd keep that as the bound rather than add a size cap. A cap would need a rule for what happens when it's full, and every rule there either forgets a deferral early or refuses one.
- **Repaired records.** A repaired record waits until its deferral expires, at most `unresumableBackoff`. Keying the deferral by row version would make it eligible at once, but the candidate query doesn't read the version, and a hand repair may not change it. I propose expiry only, the same as for unresumable Flows.
- **Version skew.** An older executor defers the Flows it can't read, and newer executors, which aren't deferring them, take them. That's the right outcome.

### What C doesn't cover

C covers invalid records only. Starvation also needs a page's worth of Flow-specific failures that aren't invalid records. They'd be typed `INFRASTRUCTURE` or `UNCLASSIFIED`, so A applies, and A slows the loop but doesn't end it. Whether this happens in production is the open question.
- **Failures of the whole table aren't starvation.** If every Flow fails, there are no healthy Flows to starve. A bounds the load.
- **Failures of some writes are the realistic case.** For example, the F-Locker resource table refuses inserts (a full tablespace or a revoked `INSERT`) but accepts updates. Then every `SUBMITTED` Flow fails (`createLockedLeaf`) while `RUNNING` ones could be recovered (`tryLockLeaf`). Due order mixes the two, so 100 `SUBMITTED` Flows ahead stall recovery behind them. Whether it matters depends on whether anything else works in that state: the running Flows' own checkpoint writes may fail too.
- **Row locks held on many Flow rows** by one long transaction, such as an administrative bulk update. Every attempt waits `innodb_lock_wait_timeout`, and the stall lasts as long as the transaction does. It's temporary.

REL-02 tests these, and REL-03 measures them, before anything further is proposed.

## 4. A: failure backoff, with Codex's corrections

How each kind of failure is handled (Codex's design):

| Failure | Behavior |
|---|---|
| Ordinary contention | Existing adaptive behavior |
| Transient infrastructure failure | Immediate retry |
| Persistent infrastructure failure | Exponential backoff (A) |
| Demonstrably invalid record | Local deferral (C) |
| Unclassified failure | Failure backoff (A), conservatively |
| Execution failure | Saved as `FAILED`, as today |

What counts as a failing batch: a batch with no win, where at least one attempt ended `FAILED`, `OUTCOME_UNKNOWN` or `CONFLICT`.
- **`CONFLICT` counts.** Codex pointed out that contention doesn't prove a peer is making progress: a deadlock or certification conflict can recur.
- **`TAKEN_BY_ANOTHER` and `NOT_RUNNING` don't count.** In both, someone else holds the Flow or finished it.
- **A one-off conflict still costs nothing,** because the first repeat is immediate.
- **This is a proposal,** since it changes round 2's rule.

| Event | Action |
|---|---|
| Empty read | Existing polling, unchanged |
| A win | Reset the failure counter |
| A batch lost only to `TAKEN_BY_ANOTHER` or `NOT_RUNNING` | Continue as now; the counter doesn't change |
| First failing batch | Read again at once |
| Second consecutive such batch | Wait 10 ms |
| Each one after | Double the wait |
| Longest wait | `min(pollInterval, 1 s)` |
| Gossip or request during a wait | Remember it; keep the deadline |
| Membership loss or shutdown | Cancel the timer, discard the failure state |

Idle polling stays as it is: delayed Flows become due without notifications, so nothing may slow the poll.

Codex raised three implementation constraints. Each has a design.

1. **Every wake-up path must respect the wait.** Rounds start from four places in `ClusterExecutor`:
   - the periodic poll (`periodic(this::pickUp)`);
   - `requestPickUp` and `scheduleRequestedPickUp`;
   - resuming when capacity frees (`continueWhenFree`);
   - a request still pending when a round ends.

   The wait goes at the single place they all reach, where a round starts, not in each path. A round that starts before the deadline records a pending request and makes sure a timer will fire at the deadline.
2. **The wait belongs to the current membership instance.** The counter, the deadline and the timer are held with the established node they were created under. A timer's callback checks that the node is still the current one and does nothing otherwise. A new membership starts with no failure state, even if it's established before the old timer fires.
3. **Accounting doesn't depend on observers.** `startBatch` creates `BatchTracking` only when `observer.enabled()`. The failure count is kept from the acquisition outcomes the round already handles, so it works with observers off. `BatchTracking` stays reporting-only.

What the numbers rest on:
- **10 ms** is about one acquisition round trip, so the first waits cost little.
- **The cap** keeps a failing executor at the polling rate we already accept.
- **The wait delays the next read, not a particular Flow.** Whether a Flow is in the next batch depends on its segment and the shuffle.

## 5. Production risk, corrected

Codex corrected two of round 1's conclusions:
- **Version skew isn't established as the most likely cause.** An executor that can't read a checkpoint name written by a newer version fails the same way on every Flow so saved. That's plausible during rolling upgrades, but we don't know its frequency. It's one of several plausible causes, and the one that can affect the most Flows at once.
- **7 s isn't a general bound.** Losing the node stops a write storm only when heartbeats fail too. Failures specific to the Flow or F-Locker tables leave heartbeats working, and the storm goes on. Examples:
  - a full tablespace or a corrupt table;
  - a revoked privilege;
  - a DDL metadata lock;
  - a trigger.

| Scenario | Who it hits | Speed | Bounded by node loss? |
|---|---|---|---|
| Invalid record: corrupt or hand-edited row, partial migration, an older version's bug | One Flow, every executor | Fast | No |
| Version skew: a checkpoint name an older executor doesn't know | Flows saved by the newer version, older executors only | Fast | No |
| Row lock held by a long transaction | One Flow, while held | One attempt per `innodb_lock_wait_timeout` (50 s by default) | No |
| Flow or F-Locker tables can't be written; heartbeats work | Every Flow, every executor | Fast | **No** |
| Every write fails, heartbeats included (`read_only`, full disk) | Every Flow, every executor | Fast | Yes, after `expiryThreshold − safetyMargin`, 7 s by default |
| Database unreachable | Everything | No storm: the read fails | n/a |

The benchmark's pattern, a checkout failing by Flow ID, can't happen naturally, because a pool checkout doesn't know which Flow it's for. It stood in for "these Flows always fail", and the invalid-record and version-skew rows are the natural cases of that. Each of them can reach the 100 records of section 3.

A related loop that isn't an acquisition failure: when a resume throws a `RuntimeException` other than `FlowResumeException`, the Flow is released as `RESUME_FAILED` without the local `unresumableBackoff`. It can then be acquired and released every round, with the outcome `ACQUIRED`. I haven't found a cause that reproduces it. It's noted here for REL-07.

## 6. Observer API

Keep `FAILED`, for compatibility. Add a classification to failed acquisitions: `INFRASTRUCTURE`, `INVALID_RECORD` or `UNCLASSIFIED`. Base it on exception types, never on messages:
- **`INVALID_RECORD`** needs explicit exception types. They don't exist yet:
  - In `flower-persistence-mysql`, `MySqlFlowStore.toStored` would throw a dedicated type, and wrap `Checkpoint.valueOf`'s `IllegalArgumentException` in it. That needs no flower engine change, but it touches another module, so it needs your approval.
  - In `flower-cluster`, `ClusterExecutor.acquirable` would throw its own type for a missing resource.
- **`INFRASTRUCTURE`** comes from types and error codes that already exist: connection and pool failures, `MySQLException` with a known server error code, and `CommitOutcomeUnknownException`.
- **`UNCLASSIFIED`** covers everything else.

A uses the outcomes only (section 4). C uses the classification, and defers only on `INVALID_RECORD`, never on `UNCLASSIFIED`. Operators see all three.

## 7. Failure recovery, membership, shutdown and outages

- **Recovery.** Under A, an executor's next read comes at most one capped wait after the infrastructure recovers, 1 s by default, and the first win resets the counter. That bounds the read, not when a particular Flow is retried: that still depends on its segment and the shuffle. Under C, a repaired record is eligible here again when its deferral expires, at most `unresumableBackoff`.
- **Several executors.** A's counter and C's deferrals are per executor. A failing Flow slows only the executors whose batches hit it. Peers' gossip doesn't reset the counter. Each executor finds an invalid record for itself, at the cost of one attempt.
- **Stale membership.** Segments may overlap or leave gaps, as today. A and C don't depend on agreeing on the membership.
- **Shutdown and membership loss.** The round stops as now. A's timer is cancelled, and its failure state is discarded with its membership instance. C's deferrals describe records, not membership, so they're kept, as `unresumableUntil` is today, and they go with the executor.
- **Database outage.** Reads fail, so rounds fail, as now. Without a batch the counter doesn't advance, so recovery isn't delayed.

## 8. Recommendation

1. **Add the dedicated exception types and the observer classification** (approved). This includes the type in `flower-persistence-mysql`.
2. **Implement A**, with the three constraints in section 4. `CONFLICT` counts as a failure, which needs confirming.
3. **Approve C as designed in section 3:**
   - invalid records only;
   - the existing deferral and `unresumableBackoff`;
   - an expiry purge that also fixes today's leak;
   - expiry only for repaired records.
4. **Then measure (REL-02 and REL-03)** whether 1–3 remove starvation in the realistic cases, especially partial write failures. Change the algorithm again only if they don't.
5. **Keep B deferred.** F is rejected.

## 9. Proposed tests

**Unit tests** (`PickUpTest`, fake database):
- **Classification.** Each cause in section 2 maps to its outcome. Each failure maps to its classification, with observers on and off.
- **A:**
  - immediate first repeat, then 10, 20, 40 ms… up to the cap;
  - a win resets the counter;
  - contention doesn't count;
  - with observers disabled, the accounting is the same.
- **Every wake-up path:** a poll, `requestPickUp`, freed capacity and a pending request at round end, each arriving during a wait, start no read before the deadline. One read follows at the deadline.
- **Membership instance:**
  - a timer from a lost membership does nothing after a new one is established;
  - the new membership starts with no failure state.
- **Shutdown during a wait:** no read afterwards.
- **Starvation, today:** with a page of `FAILED` candidates followed by healthy ones, v1 never reads the second page. This documents the gap A doesn't close.
- **C:**
  - a page of `INVALID_RECORD` candidates is deferred, then passed, and the healthy Flows behind it are acquired in the same round;
  - Codex's 67-broken/33-healthy page, with shuffling disabled, attempts all 33 healthy Flows;
  - an `UNCLASSIFIED` or `CONFLICT` failure is never deferred;
  - a deferral expires, and the Flow is attempted again;
  - expired entries are purged without their Flow being read again.
- **Unchanged behavior:** the reference example `[13]`, the lone-Flow immediate retry, and a page lost entirely to contention.

**Integration tests (REL-02)**, MariaDB and MySQL:
- **Transient failure:** retried at once, and the Flow is acquired in the same round. This exists already.
- **Invalid records below a page:** 50 records, a `RUNNING` row without a checkpoint or an unknown checkpoint name. Healthy Flows finish, and attempts on the broken ones stay within the backoff rate.
- **Invalid records above a page:** 100 or more records, ahead of the healthy ones, with four executors. Expected: all healthy Flows finish with C, and each executor makes one attempt per invalid record per deferral period.
- **Partial write failures:** the F-Locker resource table refuses inserts (a revoked `INSERT`) while updates work, with 100 or more `SUBMITTED` Flows due before `RUNNING` ones to recover. Measure whether recovery stalls under A. This is the case C doesn't cover.
- **Flow-table writes fail while heartbeats work:** for example, revoke the privilege to update the Flow table for a few seconds. Attempts and reads stay bounded, and the Flows finish once it's restored.
- **A row lock held on a candidate:** measure the stall, with no assertion until D is decided.
- **Shutdown and membership loss** while a wait is pending.

**Benchmarks (REL-03)**, each matched with a healthy run:
- the same 1% injection with A;
- 100 and 200 invalid records at the front, with A and C;
- partial write failures, as in REL-02, with A;
- Flow-table writes failing with heartbeats working.

Compare reads, attempts, healthy starts per executor, throughput, first-step latency, database and JVM CPU, and recovery time.
## 10. Interleaved partitioning (architect's proposal)

Status: **experiment approved.** An isolated benchmark hook may be implemented. Frozen adaptive v1, with contiguous segments, stays the measured baseline.

### The proposal

Today `PickUpPeers.Position.order` prefers a contiguous slice of the ordered page: rank `r` of `C` prefers positions `[⌊r·n/C⌋, ⌊(r+1)·n/C⌋)`. The proposal prefers positions with `position % C == r` instead. Everything else stays the same:
- the shuffle within the preferred slice and of the rest;
- the batch formula `min(n, capacity, ⌈n/(C+0.5)⌉)`, concurrency and settlement;
- fresh reads, the exit rule, fallback and fencing.

The change is about ten lines in `order`. The SQL cursor is still taken before reordering, so paging doesn't change.

### Full pages

With 100 candidates and four executors, both schemes give each executor 25 rows and a batch of 23, so slice sizes and the batch-to-slice ratio are the same. What differs is which rows each executor gets.

| | Contiguous (v1) | Interleaved |
|---|---|---|
| Rows preferred | A quarter of the page, by due order | Every fourth row, across the whole page |
| Due-time mix per executor | Rank 0 the oldest-due rows, rank 3 the newest | The same mix for every executor |
| Batch stays within the slice | Yes, 23 of 25 | Yes, 23 of 25 |

### Shifting candidate positions: the main risk

Executors read at different times, and between their reads peers win Flows, which leave the page. Each executor partitions its own read, so a row's preferred executor depends on how many rows ahead of it have gone.
- **Contiguous:** a row changes preference only when it crosses a slice boundary. Small differences between reads move a few rows per boundary.
- **Interleaved by position:** a row changes preference whenever the number of rows removed ahead of it isn't a multiple of `C`. After a uniform shift of one row, rank `r`'s fresh slice is exactly rank `r+1`'s stale slice.

Here is a scratch model with 100 rows and four executors. It counts the rows that one executor prefers in a stale read and a different executor prefers in a fresh read, summed over executor pairs. It measures overlapping preferences, not lost claims: real collisions also depend on timing, the shuffle and settlement.

| Difference between the two reads | Contiguous | Interleaved |
|---|---:|---:|
| 1 row removed at the front | 3 | 99 |
| 3 rows removed at the front | 9 | 97 |
| 1 row removed at random | 1.5 | 49 |
| 23 rows removed at random | 35 | 58 |
| Rank 0 won 23 of its 25 preferred rows | 69 | 60 |
| Rank 1 won 23 of its 25 | 46 | 59 |
| Rank 2 won 23 of its 25 | 23 | 58 |
| Rank 3 won 23 of its 25 | 0 | 57 |
| **Average over the four ranks** | **34.5** | **58.5** |

The per-rank rows are Codex's calculation over every selection of 23 of the 25 preferred rows, and a sampled rerun of the model reproduces them. Round 4 modelled rank 0 only, the comparison most favourable to interleaving. Contiguous slices barely shift when a later rank wins, because rows behind it don't move.

What the model shows:
- **Small differences: interleaving loses badly.** One Flow finishing elsewhere is enough to make one executor's preferences coincide with another's.
- **After a winning batch, interleaving is worse on average,** 58.5 against 34.5. Only rank 0's win shifts contiguous slices by about a full segment.

These counts are preferences that change between reads, not lost claims. How often executors act on reads that differ is what the benchmark measures.

The cost to watch is lost claims per attempt in healthy runs, counting both kinds. The simplified algorithm's 3,557 unsuccessful acquisitions, the baseline, were 2,900 `TAKEN_BY_ANOTHER` and 657 `NOT_RUNNING`. Counting only the first would undercount contention.

### Concentrated failures, scattered failures and completely broken pages

**Concentrated failures** at the front, as in the benchmark's 50 broken Flows:
- **Contiguous:** they fill ranks 0 and 1, whose batches contain nothing healthy, so those executors stop.
- **Interleaved:** each executor gets about 12–13 broken and 12–13 healthy rows.
- **Wins per round are about the same.** That's 2 × 23 under contiguous and 4 × ~11.5 under interleaving, but spread over all executors. That matters once executors are at capacity. In the benchmark, ranks 2 and 3 had spare capacity, which hid the loss.
- **An executor's batch is all broken only when at least 23 of its 25 preferred rows are broken.** Under contiguous slices that takes 23 broken Flows in one slice. Under interleaving it takes about 92 across the page.
- **With 90 broken at the front:**
  - **Contiguous:** ranks 0–2 stall, but rank 3 still has 10 healthy rows of 25 and progresses. (Round 4 wrongly said contiguous shouldn't progress.)
  - **Interleaved:** each executor has about 2–3 healthy rows. A batch of 23 out of 25 includes at least one of them unless it leaves out exactly the healthy ones. So all four executors should contribute, slowly.
- **Interleaving may reduce the retry storm, not only spread it** (Codex's correction). Today two executors run batches that fail entirely, at the speed of failed checkouts. With healthy rows in every slice, each batch includes acquisitions that commit, and the batch settles before the next read. Useful database work then paces the rereads. The benchmark should show how much this lowers reads and attempts.

**Scattered failures** are already spread across slices, so interleaving changes little.

**Completely broken pages** get no help. Section 3's accumulation still applies: healthy Flows leave, broken ones gather at the front, and once a whole page is broken every executor stalls under either scheme. Interleaving only postpones that point from "one slice full" to "nearly the whole page". C, or another design, is still needed for it.

### Segment rounding and small pages

Slice sizes for four executors:

| Page size | Batch | Contiguous | Interleaved |
|---:|---:|---|---|
| 1 | 1 | `[0, 0, 0, 1]` | `[1, 0, 0, 0]` |
| 2 | 1 | `[0, 1, 0, 1]` | `[1, 1, 0, 0]` |
| 3 | 1 | `[0, 1, 1, 1]` | `[1, 1, 1, 0]` |
| 5 | 2 | `[1, 1, 1, 2]` | `[2, 1, 1, 1]` |
| 9 | 2 | `[2, 2, 2, 3]` | `[3, 2, 2, 2]` |
| 100 | 23 | `[25, 25, 25, 25]` | `[25, 25, 25, 25]` |

**The last-seat advantage moves rather than going away.** On short pages, contiguous favours the last rank: it always has a slice, and a lone Flow is always its. Interleaving favours rank 0 in the same way. The same rounding applies, and the larger slice goes to the low ranks instead of the high ones.
- **Where it could help:** the newest Flow on a short page lands at rank `(n−1) % C`, which changes with `n`, rather than always at the last rank. Whether the rank distribution evens out depends on which rows the advantage comes from, and only a benchmark shows that.
- **Earlier decision:** you judged the seat effect negligible in v1. So the case for interleaving rests on failures first, with fairness as a side effect.

**Fallback is unchanged.** An executor whose slice is smaller than its batch, or empty when `n < C`, takes the rest from the shuffled remainder of the page, as today. The remainder is shuffled as a whole in both schemes.

### Stale membership

When executors disagree on the count, for example 3 against 4, the overlap between their slices is similar in size:
- **Contiguous:** overlaps are local, at neighbouring boundaries. For example, `[0, 33)` and `[25, 50)` share 8 rows.
- **Interleaved:** every pair shares about `1/(3·4)` of the page, about 8 rows each.

When two executors believe they have the same rank, their slices are identical under either scheme. Interleaving doesn't make membership disagreement worse in size, but spreads it across all pairs.

### Relation to A, C and F

- **F** stays rejected. Interleaving doesn't make skipping untried rows any safer.
- **C** is still needed for completely broken pages, which interleaving doesn't solve.
- **A** is still needed for failures of everything. Interleaving makes A trigger less often: a mixed slice usually wins something, and A counts only batches with no win. The failing attempts then go on, spread over every executor. Their rate is paced by the healthy acquisitions settling in the same batches, so it's likely lower than today's all-failing batches. The benchmark measures it.
- **Interleaving would replace the measured v1 baseline,** so adopting it means repeating the healthy benchmarks, not only the failure runs.

### Stable interleaving by Flow key (theoretical, not to implement yet)

Prefer `hash(flow_key) % C`. Use a hash rather than the raw key, so the assignment doesn't follow submission patterns.

**For:**
- **Stable under shifts.** A Flow's preferred executor doesn't depend on which rows have gone. The model's overlap is 0 for every case above, so collisions come only from membership changes and fallback.
- **No positional seat.** A lone Flow goes to its own hash rank, so any seat advantage is spread across Flows rather than fixed to a rank.

**Against:**
- **Slice sizes vary from page to page.** With 100 rows the slice is binomial, 25 ± 4.3. About 29% of reads give a slice smaller than the batch of 23 and spill into the fallback, which is contended, and about 6% give 18 or fewer. Sizing the batch to the slice would change the frozen batch formula.
- **A failing Flow always maps to the same executor** while membership holds. On average failures are spread, but each Flow's is deterministic: an unlucky executor can still get a cluster of broken Flows.
- **A change of membership remaps almost every Flow,** as positional schemes do. Consistent hashing would limit that, at more complexity.
- **You declined a key-hash seat proposal earlier,** for the seat effect. This revisits the idea for a different reason, stability under shifts, which is why it's worth considering at all.

### Approved benchmark: interleaved against frozen v1

**Setup**
- **No production setting.** The ordering is supplied through a package-private hook that only `ClusterBenchmarkIT` sets, from `FLOWER_BENCHMARK_PARTITION=contiguous|interleaved`. There's no public builder option and no runtime switch; the hook is removed or promoted once decided.
- **Implemented as:**
  - `PickUpPartition`, a package-private enum. `CONTIGUOUS` delegates to v1's unchanged `Position.order`.
  - The package-private `Builder.pickUpPartition`.
  - A package-private counter, `fallbackAttempts`, of adaptive attempts on candidates the executor didn't prefer. The report gives it for each executor over the measurement window.
  - No public API changes.
- **Partitioning measured alone.** No backoff (A) and no invalid-record deferral (C) in either strategy.
- **Two strategies,** contiguous v1 and interleaved by position, with three matched pairs per scenario in alternating order.

**Stage 1:** 24 runs, about 35–45 minutes, in a quiet window.

| Scenario | Purpose |
|---|---|
| Healthy, 5,000 waiting | Contention and throughput |
| Healthy, 5,000 arriving | Shifting positions and distribution |
| 50 persistent failures | Retry storm and executor participation |
| 90 persistent failures | Progress under extreme concentration |

**Stage 2, if stage 1 warrants it:** short pages for the seat effect, scattered failures, and a membership change mid-run. A completely broken page needs its own solution regardless of partitioning, so it isn't part of this experiment.

**Metrics:**
- acquisition win rate;
- lost claims per attempt, as `TAKEN_BY_ANOTHER` plus `NOT_RUNNING`, reported separately and together;
- healthy starts per executor;
- throughput;
- first-step latency, p50 and p99;
- candidate reads and attempts;
- database and JVM CPU;
- recovery time.

**Original stage 1 decision criterion.** Adoption required both conditions.
- in healthy runs, lost claims and throughput are no worse than v1's own run-to-run spread; and
- in the failure runs, healthy starts improve on the executors that stall under contiguous slices, or the retry storm is lower.

### Measured tradeoffs, 27 December 2026

At `dbe65bb`, four executors shared one JVM against MariaDB 11.4.5 on NVMe.
Each had 200 slots, 20 connections and five concurrent claims. Pages held 100
rows, with shuffling, offset −0.5, gossip and a one-second poll. Each run
processed 5,000 Flows. Values below are medians of three matched pairs per
workload, with the strategy running first alternating between pairs. Local
artifacts are in `build/benchmark/rel01-partition/`.

**Interleaving distributed healthy work more evenly in all six pairs.**
Gap counts how many more Flows the busiest executor won than the quietest.
Moves counts the fewest Flows that would have to change hands for all four
to win exactly 1,250. Both measures improved in every pair. These are counts
of Flows of equal complexity. They say little about the division of CPU time
when Flows vary in cost.

| Healthy workload | Partition | Gap | Moves | Stale claims | Transitions/s | First step p50 / p99 |
|---|---|---:|---:|---:|---:|---:|
| Backlog | Contiguous | 165 | 101 | 739 (12.88%) | 370.8 | 20.09 / 39.84 s |
| Backlog | Interleaved | 44 | 32 | 1,565 (23.84%) | 355.8 | 21.07 / 41.66 s |
| Arrivals | Contiguous | 145 | 92 | 745 (12.97%) | 306.6 | 17.14 / 28.97 s |
| Arrivals | Interleaved | 47 | 28 | 1,592 (24.15%) | 302.4 | 18.10 / 30.53 s |

**Contiguous used fewer claims in every healthy pair.** Stale claims are
`TAKEN_BY_ANOTHER` plus `NOT_RUNNING`, expressed as a share of attempts.
The ranges across runs did not overlap for either workload. Interleaving
therefore missed the original criterion. Its median throughput cost was 4.0%
on the backlog and 1.4% on arrivals. A shift between reads can change the
preferred rank of many rows at once. The overlap model predicts this effect,
but these runs did not trace individual page shifts.

**Interleaving kept all four executors productive under concentrated
acquisition failures.** A temporary harness failed checkout immediately,
before SQL, for the first 50 or 90 submitted IDs for 30 seconds from their
common due time. Concurrent submission can change their exact positions.
All four executors stayed up. Neither strategy used backoff or deferral.

| Affected IDs | Partition | Failed checkouts | Reads | Healthy starts | Healthy Transitions/s | DB / JVM CPU seconds |
|---:|---|---:|---:|---:|---:|---:|
| 50 | Contiguous | 99,590 | 4,507 | 3,509 | 349.9 | 23.91 / 39.54 |
| 50 | Interleaved | 4,471 | 465 | 3,625 | 359.8 | 15.84 / 38.81 |
| 90 | Contiguous | 249,258 | 11,049 | 3,002 | 299.3 | 34.76 / 45.45 |
| 90 | Interleaved | 36,048 | 2,204 | 3,568 | 356.0 | 18.75 / 36.95 |

These are medians during the fault. With 50 affected IDs, contiguous ranks
0 and 1 together started one healthy Flow across three trials. With 90,
rank 3 did all the healthy work in every contiguous trial. Interleaved
ranks each started at least 716 healthy Flows in each 90-ID trial.
Interleaving won on healthy throughput in two of three pairs at 50 and
three of three at 90. A plausible mechanism is that waiting for successful
claims in a mixed batch slows retries. Even then, 36,048 failed checkouts
in 30 seconds is about 1,200 per second across the cluster.

After the fault cleared, all 90 targets finished in a median 2.64 s with
contiguous and 1.95 s with interleaved. Across the 24 runs, 120,000 Flows
finished with 360,000 committed Transitions and 480,000 committed checkpoints.
There were no replays, membership losses, abandoned heartbeats, unknown
outcomes or discarded connections. A full page of persistent failures,
slow timeouts and process failures were outside this workload.

### Executor loss — recovery checks and next validation

All 12 integration checks passed on MariaDB 11.4.5 and MySQL 8.4. Scratch
copies of the existing `ClusterExecutorIT` configuration selected adaptive
pick-up with `PickUpPeers.EPHEMRA` and each partition in turn. Survivors
resumed a killed process's three Flows, a frozen owner could not save
after losing ownership, and an executor reconnected after a database
partition with a new node ID and lock. These checks establish recovery
in those cases. They do not compare recovery speed under sustained load.

Contiguous remains the adaptive default. The release decision gives weight
to even distribution and resilience. The measured healthy cost is acceptable
if interleaving also consistently reduces disruption when an executor dies.

Compare matched runs with four live executors, one abrupt process death under
load, three survivors and a replacement. Vary the failed rank. Record when
each survivor drops the dead member from its view and sees the replacement.
Measure separately

- still-free Flows, including the failed rank's preferred rows — healthy starts
  per survivor, oldest wait, p99, maximum wait and throughput during the stale
  view, after convergence and after rejoin
- already-owned Flows — time to release, reacquire and resume from the last
  committed checkpoint, plus replay and any overlapping execution
- safety — no stranded Flows or accepted stale saves, including when a
  paused owner returns after losing membership.

Partitioning can affect access to free work. Owned Flows still require
membership cleanup and fencing. A faster first group alone says nothing
about the second.

## Implementation, 28 December 2026

Approved after the executor-death series: interleaving as the default, A, C and the classification. Nothing else about adaptive pick-up changed. Segments, shuffling, batch size, settlement, fencing and the exit rule are as in v1. Pick-up without adaptive peers is unchanged.

### Partition

`PickUpPartition` is public. `Builder.pickUpPartition` chooses it, with `INTERLEAVED` as the default and `CONTIGUOUS` as v1's.

The decision weighs distribution and resilience above a few percent of healthy throughput. The figures, from the [adaptive pick-up paper](adaptive-pickup-paper.md), are medians of matched pairs:

| | Contiguous | Interleaved |
|---|---|---|
| Healthy: claims lost to other executors (S8) | 12.9% of attempts | 23.8% |
| Healthy: throughput (S8 and the S13 replication) | faster in 10 of 12 pairs | median cost 0%, 1.4%, 4.0% and 8.1% in the four workload cells |
| Healthy: gap between the busiest and the quietest executor | | 68–84% smaller, in all 12 pairs |
| 90 failing Flows at the front (S9) | 299 Transitions/s, one executor starting healthy work | 356 Transitions/s, all four; a seventh of the failed attempts |
| Executor death, worst rank (S10) | 22–25 Flows waited 9–16 s for membership to converge | exactly one |

S9 ran without A or C. Both now apply to either partition.

### Classification

`ClusterObserver.Acquisition` has a `failureClass`, set for `FAILED` only:
- **`INVALID_RECORD`:** `InvalidFlowRecordException`, new in `flower-persistence-mysql`. It's an `IllegalStateException`, as these reads failed before, and it keeps the original exception as its cause, the FlowId and the stored checkpoint name.
  - `MySqlFlowStore.toStored` throws it for an unknown status or checkpoint name, for columns that contradict each other, and for values `StoredFlow` refuses.
  - `ClusterExecutor.acquirable` throws it for a Flow that ran but has no F-Locker resource. This catches the inconsistency only on the acquisition path, for a Flow read as `SUBMITTED` that has run since. The candidate query joins the resource of a `RUNNING` Flow with an inner `STRAIGHT_JOIN`, so a `RUNNING` Flow already missing its resource is never read, and pick-up doesn't detect it at all. Finding such orphaned records would need a separate check, outside REL-01.
- **`INFRASTRUCTURE`:** a `MySQLException`, a `ClosedConnectionException` or an `IOException`.
- **`UNCLASSIFIED`:** anything else. Vert.x reports a pool's checkout timeout as a plain `VertxException`, distinguishable only by its message, so it's unclassified. Nothing is classified by message.

Database and connection failures are never invalid records: only the store's own checks and `acquirable` throw that type.

### A: failure backoff

As designed in section 4, with these specifics:
- **Accounting.** An executor counts its acquisitions that end `FAILED`, `CONFLICT` or `OUTCOME_UNKNOWN`, whether or not there's an observer. A batch with any of those and no win is a failing batch. A win resets the count. A batch lost only to `TAKEN_BY_ANOTHER` or `NOT_RUNNING` leaves the count as it is, and doesn't wait.
- **Invalid records count too.** They end `FAILED`, so passing a page of them costs a few short waits: 0, 10 and 20 ms for the first three failing batches.
- **Where the wait is.** In v1 a round reads again from the same cursor after a batch that attempted anything. That's kept: the round waits, then reads. Rounds don't overlap, so polls and requests during the wait find the round running, and are answered once it ends.
- **A round that ends during a wait,** for example as its lock is found gone, leaves the deadline behind. Every way a round starts goes through `startRound`, which then starts none and requests one round at the deadline.
- **Membership.** The count and the deadline belong to the membership instance. A new instance starts with none. When the instance is lost, `onLost` discards its count and ends a round's pending wait at once. The round sees the node gone and ends without reading, so the next instance's rounds aren't held back by up to a second. A loss can come after the wait is decided but before it's registered, and then finds nothing to cancel. Because `onLost` clears the node first, the wait checks the node again once registered and ends at once if it's gone.
- **Shutdown.** It gives up a pending wait, as it does a release's pending retry, so the round ends without another read.
- **Observer.** `onPickUpBackoff(failingBatches, delay)` reports each wait.
- **Tests only.** The package-private `Builder.firstFailureWait` sets the first wait. Zero turns backoff off, which `PickUpTest` uses to pin down v1's behavior.

### C: invalid records deferred

As designed in section 3:
- **Scope.** An adaptive executor defers a Flow whose acquisition failed `INVALID_RECORD` for `unresumableBackoff`, in the map that holds unresumable Flows. Only that class defers. Pick-up without adaptive peers defers nothing: it passes a failing Flow after one attempt anyway.
- **Within a round.** A Flow found invalid in the current round stays skipped while the round's reads still contain it, even if its deferral expires meanwhile. Codex found that without this, progress depended on timing. With 100 invalid records, a 50 ms deferral and the production backoff, the waits outlasted the first deferrals before the page was passed. The round then tried the same records again, 207 attempts, and never reached the healthy Flow behind them. Only `INVALID_RECORD` Flows are kept. Each read keeps only the ones it contains, so passing to the next page forgets them all, and there are never more than a page's worth. There's no general attempted-key suppression and no budget. The next round starts with none, so an expired deferral is retried as before. A repaired record can stay skipped past its deferral while the round keeps reading the page that holds it; it's tried once the round moves on or ends.
- **Expiry.** The sweep's timer forgets expired deferrals, those of Flows not read again included. That bounds the map, and fixes the leak section 3 described for unresumable Flows.
- **Logging.** Each deferral is logged as a warning, with the FlowId and the time it ends.

### Review, 28 December 2026

Codex approved:
- deferral in adaptive pick-up only;
- the interleaved default, with contiguous as an explicit option;
- backoff for batches that only conflicted;
- invalid records counting toward backoff;
- pool checkout timeouts staying `UNCLASSIFIED`;
- failure counting that doesn't depend on an observer.

Its findings are addressed above:
- the deferral kept while the round reads the page;
- the wait ended at a membership loss, in either order;
- the detection limit of a missing resource;
- what the round remembers bounded to one page.

### Tests

`PickUpFailuresTest`, without a database:
- **Classification:** each failure type maps to its class, a wrapped one included. Only `FAILED` has a class. A Flow that ran without its resource is an invalid record.
- **Waits:** none after the first failing batch, then 10, 20, 40 ms… up to the cap, and the cap follows a shorter poll interval. A win resets the count, and contention changes nothing.
- **A round's reads:** they're spaced by the waits, from the same cursor. That holds without an observer. Losses to other executors don't wait. `CONFLICT` and `OUTCOME_UNKNOWN` count.
- **Wake-ups:** polls and requests during a wait read nothing, and one round follows at its end.
- **Membership and shutdown:**
  - A replaced node's round ends without reading, and the new node starts with no count.
  - A membership loss ends a 1 s wait at once, also when it comes before the wait is registered.
  - A shutdown during a wait ends the round without a read.
- **C:**
  - A page of 9 invalid records ahead of 9 healthy Flows: each invalid record is tried once, and every healthy Flow is tried in the same round.
  - Codex's reproduction: 100 invalid records, rank 0 of four, a 50 ms deferral and the production backoff. Each record is tried once, and the healthy Flow behind them is reached.
  - The invalid records of a page that has been passed are forgotten.
  - Codex's 6-invalid, 3-healthy batch, in due order: all three healthy Flows are tried.
  - `UNCLASSIFIED`, `CONFLICT` and `INFRASTRUCTURE` failures are never deferred.
  - A deferral expires, and the Flow is tried again.
  - The sweep forgets expired deferrals.
  - Pick-up without peers defers nothing.
- **Partition:** interleaving is the default.

`InvalidFlowRecordTest` in `flower-persistence-mysql` covers valid records, unknown checkpoint names, unknown statuses and contradictory columns.

### Not covered: for REL-02 and REL-03

- **A win resetting the count, in a round.** The fake database can't commit an acquisition, so this is tested on the count itself. The integration tests should cover it.
- **Pages of failures that aren't invalid records,** as section 3 describes under "What C doesn't cover": partial write failures, and Flow-table writes failing while heartbeats work. A spaces the reads, but healthy Flows behind a full page of such failures still wait. REL-02 and REL-03 measure whether that happens in practice.

## REL-02 integration tests, 28 December 2026

Status: **done, 28 December 2026.** All 88 runs pass: 11 tests on 4 databases, cache on and off. They're in `ClusterExecutorIT`, under "REL-02: pick-up failures against the database", and run on MariaDB and MySQL like the rest of it.

### How failures are injected

- **Database errors.** A pool wrapper hands acquisitions a connection that sends a chosen statement as a query of a table that doesn't exist. The server refuses it with error 1146, a real `MySQLException`, after the transaction's earlier statements ran. Only acquisitions' connections are affected, so heartbeats, reads and saves work. This stands in for section 9's revoked privileges, which the test user can't grant or revoke.
- **Membership loss.** The executor's heartbeat pool fails its checkouts. Ephemra abandons the node for real, and the executor's `onLost` runs as in production.
- **Row locks.** Another session holds a resource row with `SELECT … FOR UPDATE`. The acquisitions' connections set `innodb_lock_wait_timeout` to 1 s, so each attempt times out with 1205 rather than after the default 50 s.
- Each test that changes session settings or injects faults uses a pool of its own, closed after the test.

### The tests

| Codex's item | Test | What it checks |
|---|---|---|
| 1. Transient failure | `aTransientAcquisitionFailureIsRetriedAtOnceAndRecovers` | One acquisition's read fails after its resource was inserted. It's `INFRASTRUCTURE`, retried in the same round without a wait, and every Flow runs once. |
| 2. A win resets A | `aWinResetsTheFailureBackoff` | Four failing batches give waits of 10, 20 and 40 ms. After the Flow is acquired, the next Flow's failures start again at 10 ms. |
| 3. Persistent failure | `persistentInfrastructureFailuresBackOffUpToTheCapAndRecover` | Every acquisition fails. Waits go 10 to 640 ms, then stay at 1 s. Attempts stay within three per batch, and the node stays the same. Once failures stop, the first acquisition comes within 1.5 s. |
| 4. Invalid records | `aHundredInvalidRecords…`, `twoHundredInvalidRecords…` | Records that are `SUBMITTED` but saved at a checkpoint sit ahead of five healthy Flows. Each is tried exactly once, as `INVALID_RECORD`, and rolls back. The healthy Flows run, and 200 records need the next page. |
| 5. Repair and expiry | `anInvalidRecordIsTriedAgainAfterItsDeferralAndRunsOnceRepaired` | A `RUNNING` record at an unknown checkpoint. It's skipped during a 2 s deferral, although polls read it. It's tried again after the deferral, then repaired, then acquired after the next deferral and resumed once. |
| 6. Membership loss | `aMembershipLostDuringTheBackoffEndsItsWaitAndTheNextNodeStartsAfresh` | The round waiting at the cap ends within 300 ms of the loss, without a read for the lost node. The rejoined node's first wait is 10 ms. |
| 7. Shutdown | `aShutdownDuringTheBackoffEndsTheWaitWithoutAnotherRead` | Shutdown starts as a 1 s wait does and finishes before that wait would have ended. Nothing is read after it starts. |
| 8. Partial writes | `aPartialWriteFailureRollsBackAndLeavesNoRowLocked` | The first checkpoint write fails after the resource insert and the locking read. Between batches, the Flow's row is as submitted, there's no resource, and the row can be locked with `NOWAIT`. Afterwards the Flow runs once, as new. |
| 8. Partial writes, section 9's case | `insertsRefusedAheadOfRunningFlowsAreMeasuredAndRecover` | Resource inserts are refused for 5 s, with 100 `SUBMITTED` Flows ahead of three released `RUNNING` ones. **Measured, not asserted**, printed as `REL-02 inserts refused …`. Afterwards everything runs once. |
| 8. Held row locks | `aRowLockHeldElsewhereFailsAcquisitionsUntilItsReleased` | Each attempt fails with 1205 as `INFRASTRUCTURE`, and the round backs off. After the lock is released, the Flow is resumed once. The stall is printed as `REL-02 row lock held …`. |

### What to expect from the measured case

The inserts-refused case is section 3's "What C doesn't cover". Failures that aren't invalid records stay eligible, so each reread finds the same 100 `SUBMITTED` Flows, and the round doesn't reach the `RUNNING` Flows behind them while inserts are refused. I expect 0 of 3 acquired during the 5 s, with A spacing the attempts. That's the known gap B would close. It's reported for the decision, not treated as a failure.

### First run, 28 December 2026

Codex ran the 11 tests on MariaDB 11.4.5, MySQL 8.4.13, MariaDB Galera 11.4.5 and PXC 8.4.13, each with the prepared statement cache on and off. The Galera configurations had two synchronized members. 73 of 88 runs passed. The first nine tests passed in all 72 of their runs, including real membership loss, the backoff reset, shutdown, repair, rollback and both invalid-record backlogs. All 15 failures came from two test setups, not from production code:

- **Inserts refused (8 of 8 failed).** Each `releasedFlow` starts an executor, which could run step b of a Flow released earlier before the experiment began. Now the three Flows are due 10 s after step a. The test checks that none ran step b, that all three are `RUNNING` and released, and waits until the database reports them due.
- **Held row lock (7 of 8 failed).** The executor's first read came before the Flow was due, and its next poll was 5 minutes away. Now the test waits until the database reports the Flow due before starting. A cleanup that fails too, as the holder's connection did once it idled out, is added as suppressed rather than hiding the original failure.

With the timing corrected in Codex's scratch copy, both passed on MariaDB. The measured case, in two trials:

| Metric | Trial 1 | Trial 2 |
|---|---:|---:|
| Fault | 5 s | 5 s |
| `RUNNING` Flows acquired during it | 0 of 3 | 0 of 3 |
| Acquisition attempts | 603 | 603 |
| Candidate reads | 9 | 9 |
| Backoff waits | 8 | 8 |
| All finished after recovery | 4.89 s | 3.78 s |

So the gap is real: A bounds the retry load, but healthy work behind a full page of failures that aren't invalid records stays out of reach until the failure ends. The held-lock test showed three 1205 failures, two backoff waits and recovery.

### Rerun, 28 December 2026

Codex reran the two corrected tests in all eight configurations, and all 16 runs passed. Together with the 72 earlier passes, that's 44 of 44 with the cache on and 44 of 44 with it off. Measured across the eight configurations:

| Metric | Range |
|---|---:|
| `RUNNING` Flows acquired while inserts were refused for 5 s | 0 of 3, every time |
| Failed acquisition attempts in those 5 s | 584–670 |
| Candidate reads | 9–10 |
| Backoff waits | 7–9 |
| All finished after inserts worked again | 1.86–4.38 s |
| Held-lock timeouts (1205) | 3, every time |
| Held-lock backoff waits | 2, every time |
| Finished after the lock's release | 57–170 ms |

The partial-write gap holds on every database. A bounds the retry load, and recovery is prompt, but healthy Flows behind a full page of such failures wait until the failure ends.

### Differences from section 9

- **Executors.** The invalid-record tests use one executor, not four, which isolates C's own behavior. The four-executor case belongs to REL-03's matched benchmarks.
- **Privileges.** Section 9's revoked privileges are replaced by statements the server refuses, as described above.

## REL-03 matched benchmarks, 28 December 2026

Status: **done; release sign-off held** for the regression with 90 failing Flows.

Codex ran three matched pairs per scenario, 18 runs in all, at flower-cluster `2fbf3fb`. The setup was:
- MariaDB 11.4.5, four executors, the settings of S9 and the 27 December persistent-failure run;
- 5,000 Flows due together;
- the first N submitted Flows refused at the acquisition checkout for 30 s, as `UNCLASSIFIED` failures;
- the partition set explicitly in each arm.

The artifacts are in `build/benchmark/rel03/`: `report.md`, `methods.md`, `runs.csv`, `medians.csv`, `starts.csv` and `checks.csv`.

Medians, first 30 s:

| Scenario | Healthy, H | Healthy during the fault | Reads | Failed attempts | Recovery |
|---|---:|---:|---:|---:|---:|
| Interleaved, 50 failing | 355.7/s | 356.2/s | 464 | 4,477 | 2.13 s |
| Interleaved, 90 failing | 362.7/s | 317.5/s | 1,800 | 29,672 | 2.98 s |
| Contiguous, 50 failing | 357.1/s | 386.3/s | 268 | 1,656 | 2.56 s |

- **Correctness held.** All 18 runs finished 5,000 Flows, with 15,000 Transitions and 20,000 checkpoints. There were no replays, membership losses, abandoned heartbeats, unknown outcomes or discarded connections, and the batch counts reconciled.
- **Healthy cost passes.** Interleaving cost 0.14% at 50 failing, within the historical 0–8%. A made no waits in the healthy runs.
- **50 failing passes.** Interleaving repeated S9: 4,471 failures, 465 reads and 359.8/s then.
- **90 failing regressed.** Compared with S9:
  - failures fell 17.7% and reads 18.3%;
  - healthy throughput fell 10.8% from S9, and 12.5% from the matched controls;
  - recovery rose from 1.95 s to 2.93–3.86 s;
  - in every run, at least one executor went 9.4–12.0 s without a healthy start, where S9's longest gap was 0.84 s;
  - healthy starts by rank were 398, 597, 795 and 1,188, against 740–1,045 in S9;
  - the executors waited 201 times, 55 s in all over the run, about 14 s each.
- **Contiguous shows A bounding load without restoring progress.** Failed attempts fell 98.3% from S9's 99,590, but ranks 0 and 1 started no healthy Flow during any fault.

**Probable cause, consistent with the data but not measured directly.** The harness records no time for each wait.
1. With 90 failing Flows on the first page, about 22 of each executor's 25 preferred rows fail at every attempt.
2. Without A, an executor reread every few milliseconds, and each shuffled read gave it another chance at the few healthy rows.
3. A spaces those rereads up to 1 s, so the executor also wins healthy rows less often.
4. Neither A nor C takes the failing Flows out of the reads, since C defers only `INVALID_RECORD`.

It's the gap REL-02 measured with refused inserts.

**Decision, 28 December 2026.** Hold sign-off. Keep interleaving, and keep A for failures across the cluster. The next steps are:
1. Validate C at scale with matched 100 and 200 invalid-record runs, which REL-03 left out.
2. Review a design for deferring, per Flow, the Flows that keep failing, before any implementation. It must let pick-up reach healthy Flows beyond a full page of failures.
3. Once it's implemented, rerun REL-02's refused-insert test and REL-03's 50- and 90-failing pairs.

## REL-03a: invalid records at scale, 28 December 2026

Status: **done.** C works as designed. Two pages of invalid records add a startup delay, kept as a regression benchmark.

Codex ran three matched pairs each with 100 and with 200 invalid records ahead of the backlog. The setup:
- the REL-03 settings, interleaved, four executors;
- the records made invalid during the lead time with `FLOWER_BENCHMARK_INVALID`;
- a temporary measurement probe outside the repository for per-rank gaps and 30 s figures.

Medians, first 30 s:

| Metric | H100 | I100 | H200 | I200 |
|---|---:|---:|---:|---:|
| Candidate reads | 226 | 256 | 218 | 263 |
| Acquisition attempts | 4,735 | 4,898 | 4,523 | 4,881 |
| `INVALID_RECORD` failures | 0 | 400 | 0 | 800 |
| Backoff waits | 0 | 16 | 0 | 36 |
| Total backoff | 0 | 0.6 s | 0 | 13.08 s |
| Healthy starts | 3,522 | 3,525 | 3,317 | 3,001 |
| Healthy Transitions/s | 349.7 | 349.5 | 329.0 | 297.5 |
| Full-run healthy Transitions/s | 354.4 | 352.1 | 337.5 | 317.1 |

- **Correctness held.** 59,100 healthy Flows finished, with 177,300 Transitions and 236,400 checkpoints. Every invalid record failed exactly four times, once per executor, and none ran. There were no replays, membership losses, abandoned heartbeats, unknown outcomes or discarded connections, and the batch counts reconciled.
- **100 invalid records: no measurable cost.** All failures and waits came in the first two seconds.
- **200 invalid records: a startup delay.**
  - Healthy throughput was 9.6% lower over the first 30 s and 6.0% lower over the whole run.
  - Healthy starts were delayed by up to 5.73 s.
  - 11 of 12 executor observations had 9 waits, 3,270 ms in all: 10, 20, 40, 80, 160, 320, 640, 1,000 and 1,000 ms.
  - Once healthy work began, no executor went more than 0.48 s without a healthy start.

**Cause, confirmed in the code.** A's failure count carries over when the round moves to the next page. The read that moves on attempted nothing, since every row was deferred, so its batch neither wins nor fails and leaves the count as it was. On the second page, the waits keep climbing toward the 1 s cap. The same applies to per-Flow deferral (E), which moves through pages of failing Flows; see [its design](per-flow-deferral-design.md#as-count-when-the-round-moves-on).

**Decision.** REL-03a is done. I200 stays in the regression benchmarks, and release sign-off stays held until E is implemented and validated (REL-03c).
