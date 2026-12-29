# E: deferring Flows that keep failing, per Flow

Status: **implemented, 28 December 2026, awaiting Codex's code review and REL-03c's validation.** Revision 2, revised after Codex's review. The user approved its values and option 4, and Codex approved both. Release sign-off stays held until REL-03c. See [the implementation](#implementation-28-december-2026).

Background: [REL-03](rel-01-design.md#rel-03-matched-benchmarks-28-december-2026) held release sign-off. With 90 Flows failing at the front of the backlog, failure backoff (A) cut retries but lost healthy progress. One executor went up to 12 s without a healthy start. REL-02 measured the same gap with refused inserts: 0 of 3 `RUNNING` Flows were acquired during the fault. The cause is the same in both. A Flow that keeps failing, for a reason other than an invalid record, stays eligible, so every reread finds it again. A only spaces the rereads.

**Why the mechanism is generic.** The REL-03 injection is artificial: a real checkout failure affects every Flow, not chosen ones. What it stands for can still happen in production: a few Flows that fail at every attempt while the rest are fine. For example:
- rows that can't be read or written, but aren't typed as invalid records: corrupt data, a value the schema now rejects, a constraint failing on specific rows;
- partial write failures, such as REL-02's refused inserts;
- rows held by a long-running transaction.

Rather than predict and classify each cause, E defers any Flow that keeps failing. The validation therefore also uses a realistic statement-level failure and a sustained outage, not the checkout injection alone.

## Requirements

1. **Progress.** Skipping failing Flows must let pick-up reach healthy Flows beyond a full page of failures, not only reduce retries.
2. **Executor-wide backoff stays** for failures across the cluster.
3. **A Flow that failed once is immediately eligible for retry**, as REL-01 decided. Shuffling and batch limits already mean it isn't guaranteed to be picked by the next read.
4. **Memory, read volume and recovery time are stated honestly and measured**, not assumed.
5. **Non-adaptive pick-up is unchanged.** It moves on from a used-up page already.

## Proposal

E extends C's local deferral from invalid records to any Flow whose acquisition **fails twice in a row on this executor**. The deferral lasts a **fixed 2 s**, as Codex recommended.

### The failure streak

Each executor keeps a streak per Flow: its consecutive counting failures here.

| Outcome of the Flow's acquisition | Effect on the streak |
|---|---|
| `FAILED`, `INFRASTRUCTURE` or `UNCLASSIFIED` | +1. At 2 or more, the Flow is deferred for 2 s |
| `FAILED`, `INVALID_RECORD` | C as today: deferred at once, for `unresumableBackoff`. The streak is cleared, since C's deferral replaces it |
| `ACQUIRED`, `TAKEN_BY_ANOTHER`, `NOT_RUNNING` | Cleared: it's been acquired, here or elsewhere, or finished |
| `CONFLICT` | **Preserved**: it neither counts nor resets. A deadlock or certification failure means another writer is active on the Flow, which says nothing about this executor's failure. It still counts toward A |
| `OUTCOME_UNKNOWN` | Preserved. The reservation already covers the Flow until recovery releases it |
| `LOCK_GONE` | Preserved. It's about the membership, not the Flow, and the membership's state is discarded anyway |

**The streak survives the deferral** (Codex's first finding). When a deferral expires, the streak is still 2 or more, so the next counting failure defers the Flow again at once. A Flow that keeps failing costs one attempt per executor every 2 s, not two. The streak is dropped only as the table says, or when it goes stale (see Memory).

**Why two failures.** The first failure leaves the Flow eligible at once (requirement 3). A second consecutive failure is the evidence that the failure persists. A third would cost another reread of the page before any progress.

**Why a fixed 2 s** rather than doubling up to 8 s:
- It's simpler: no escalation state.
- A Flow that recovers isn't held back by an escalated deferral.
- Its load is one attempt per failing Flow per executor every 2 s: about 180 attempts/s for 90 Flows and four executors, against about 1,000/s in REL-03.

### How it restores progress (requirement 1)

E uses the path C already uses, which Codex checked:
- A deferred Flow is skipped by `reserve`, and a skipped row counts as not attempted.
- Each reread skips the deferred Flows, so the batch goes further into the page.
- A full page where every row is deferred has nothing attempted, so the existing rule reads the next page. A short one ends the round.
- A Flow that E defers also joins the round-scoped set REL-01 added for invalid records. The round keeps skipping it while its reads still contain it, so a deferral that expires during A's waits can't trap the round on the page. That set is bounded to one page.

```
LOAD     [F1 F2 F3 H1 H2 …]
ATTEMPT  [F1 F2 F3]          FAILED ×3: streak 1, still eligible
RELOAD   [F1 F2 F3 H1 H2 …]
ATTEMPT  [F1 F2 F3]          FAILED ×3: streak 2, deferred 2 s
RELOAD   [F1 F2 F3 H1 H2 …]
ATTEMPT           [H1 H2 …]  wins: A resets
```

### With A (requirement 2)

- **A is unchanged.** It still counts failing batches executor-wide, waits from 10 ms up to min(poll interval, 1 s), and resets on a win.
- **Flow-specific failures.** E removes the failing Flows from the batches, the batches win, and A stops waiting.
- **Failures of the whole table.** Every Flow fails, so each executor defers what it tries and moves through the backlog. That's the behavior change, and Codex's estimate of its cost corrects mine:
  - With a batch limit of 23, trying 100 failing rows twice takes at least 9 attempted batches, then one more read to move on.
  - Each failing batch waits under A, from 10 ms up to 1 s.
  - So one page costs an executor about 200 attempts, 10 reads and several seconds. A 30 s outage covers a few pages per executor: on the order of 600 attempts, 30 reads and 300 entries in memory. These are estimates to measure, not guarantees.
  - Without E, the executor retries the same page instead, also paced by A.
- **What walking buys:** Flows of a different kind beyond the page, such as `RUNNING` ones while inserts are refused, can be acquired.

## A's count when the round moves on

REL-03a found that A's failure count carries over when the round moves to the next page. Codex confirmed this in the code at `2fbf3fb`:
- `settleFailures` returns 0 when nothing was attempted, without resetting the count;
- `nextPage` moves the cursor on such a read, without resetting it;
- only a win resets the count.

With 200 invalid records, each executor had 5 failing batches per page. The first page's waits were 0, 10, 20, 40 and 80 ms, 150 ms in all. The second page carried on with 160, 320, 640, 1,000 and 1,000 ms, 3,120 ms in all. Every later page of invalid records would cost 5 s, since all its waits are at the 1 s cap. Healthy starts were delayed by up to 5.73 s.

**Decision, 28 December 2026 (the user): reset A only when moving past a page deferred entirely by C.**

| What the read that moves on found | A's count |
|---|---|
| Every row skipped because C deferred it (`INVALID_RECORD`) | **Reset** |
| Every row skipped because E deferred it (`INFRASTRUCTURE` or `UNCLASSIFIED`) | Kept |
| Rows skipped by C and by E together | Kept |
| Any row skipped because it's reserved or run here | Kept |

Why:
- C defers a Flow only on typed proof that its record can't be used, so a page of them says nothing about the next page.
- E's failures may be a database outage. Keeping the count keeps A's protection while E walks the backlog, which was the user's concern with resetting on any move (option 1).
- REL-01's decision that invalid records count toward A stands.

Codex approved it, with failed resumes counted as C, and asked for a regression test: page one deferred by C in an earlier round, page two failing for infrastructure. Passing page one again mustn't undo the count page two built up.

As implemented:
- **Each skip's reason.** A row is skipped as `UNUSABLE` (in C's map, or found invalid this round), `FAILING` (deferred by E, or this round), or `HERE` (reserved, or run by an execution here). Each read counts its `UNUSABLE` skips, and notes any other.
- **Failed resumes count as C.** They share C's map, and are Flow-specific too.
- **Restored, not reset.** Moving on sets A's count back to what it was as the round reached the page, never higher than it is. Two conditions on top: every row of the read that moves on was skipped as `UNUSABLE`, at least one; and the failing batches this round had at the page failed only on invalid records. That's Codex's safeguard twice over:
  - a page C deferred in an earlier round has no failures of its own, so the count it restores is the one it has: passing it changes nothing;
  - invalid records after other failures in the same round restore the count those failures made, not zero.
- **No reset without moving on.** An empty read, or a round that ends on its page, keeps the count. So does the round's end, as the round-start guard requires.

**Second choice, if telling the reasons apart proves too complex:** reset on any move (option 1), but only after measuring its extra load during an outage and accepting it.

**Before the user's final approval:** validation with I200, refused inserts and a sustained acquisition outage.

## Recovery: what's bounded and what isn't

Codex's second finding: when a deferral expires, the Flow becomes eligible. Being acquired takes more:
1. **The deferral:** up to 2 s after the Flow's last failure.
2. **The round-scoped skip:** a round that deferred the Flow keeps skipping it while its reads still contain the Flow. It's tried once the round moves past the page or ends, and the next round reads it.
3. **A's wait:** up to min(poll interval, 1 s) before a read, if the executor's batches are still failing.
4. **The next round:** at the next poll, or sooner if a pick-up is requested.
5. **Capacity:** an executor with no free slot doesn't pick up.

So **there's no fixed recovery bound.** In the common case, a failure that ends while the round is on other pages, the Flow is acquired within about 2 s plus one poll interval. While a round stays on the failing page, item 2 holds it until the round leaves. The benchmarks measure recovery as before, from the end of the fault to the last targeted Flow finishing; REL-03 saw 2.1–3.0 s without E.

## Memory: what's bounded and what isn't

Codex's third finding: the sweep runs only every 60 s by default, and batches that mix wins with failures reset A, so A doesn't bound how fast failures arrive.

- **Two maps:** streaks (FlowId to count and time of the last failure) and deferrals (FlowId to expiry). They're separate from C's map so they can be observed apart.
- **Purging.** The sweep alone isn't enough. Expired deferrals and stale streaks are also purged at reads, at most once a second. A streak is stale after **10 s** without a failure, while the Flow isn't deferred. That's long enough for a Flow failing every 2 s to keep its streak.
- **The resulting bound:** distinct Flows with a counting failure on this executor in the last 10 s or so, plus up to a second's purge delay. It isn't paced by A. Its rate is at most this executor's failing attempts per second, which concurrent acquisitions and the database's latency limit. At an extreme 1,000 failing attempts a second, that's about 11,000 entries, roughly 2 MB. Realistic cases are far below that. No size cap is proposed: a full cap would have to either forget a deferral early or refuse one.
- **Measured, not assumed:** a test accessor and a benchmark gauge report the peak sizes of both maps.

## Observability

- A new `ClusterObserver.onFlowDeferred(FlowDeferral)` event, with the FlowId, the streak, the delay, and the failure class of the last failure.
- Test accessors for deferred Flows and streaks.
- Benchmark counters and gauges: deferrals, skipped rows, and the peak map sizes.

## What isn't proposed

- **No skipping of untried Flows.** E defers only Flows this executor has tried twice. F was rejected for skipping untried healthy work, and B is still deferred.
- **No refresh budget or general remembered keys.** Only failing Flows are remembered, as above.
- **No change** to segments, shuffling, batch size, the exit rule, A, C or non-adaptive pick-up.

## Review answers so far

| Question | Codex | This revision |
|---|---|---|
| Deferral | Two consecutive failures, fixed 2 s | Adopted |
| `CONFLICT` | Doesn't count; define whether it resets | Preserves the streak |
| Walking the backlog during an outage | Yes, if memory, reads and progress are validated | A sustained-outage benchmark is added below |
| Statement-level validation | Required, alongside checkout injection | Refused inserts are added below |

**Approved by the user, 28 December 2026:** two consecutive failures, a fixed 2 s deferral, a 10 s streak expiry, and purging at most once a second. Implementation waits for Codex's second review of this revision.

## Implementation, 28 December 2026

In `ClusterExecutor`, adaptive pick-up only:
- `failureStreaks` and `failingUntil`, separate from C's `unresumableUntil`. `afterAttempt` applies the streak table to each outcome. `failedHere` counts a failure; at `FAILURES_TO_DEFER`, 2, it defers the Flow for 2 s and reports `onFlowDeferred`.
- `skipped(flowId, now)` gives a candidate's skip reason, `eligible` uses it, and expired deferrals are forgotten as they're met.
- `purgeFailing` drops expired deferrals and streaks quiet for 10 s, unless their Flow is deferred: at reads at most once a second, and at each sweep.
- `RoundCandidates` keeps E's Flows in a round-scoped set beside C's, so a deferral that expires mid-round doesn't trap the round on the page. It also keeps the per-read skip reasons and the per-page failure kinds for the restore.
- `FailureBackoff.restore(count)` lowers the count, never raises it.
- The builder's package-private `perFlowDeferral(deferral, streakExpiry, purgeInterval)` is for tests; a zero deferral turns E off. `PickUpTest`'s v1 builder and one A test that needs the same Flows failing at every read use it.
- `ClusterObserver.onFlowDeferred(FlowDeferral)`: FlowId, failures in a row, delay, failure class.

Non-adaptive pick-up is unchanged: it keeps no streaks.

The benchmark report now shows, per executor, the deferrals in the window, the deferred Flows and streaks at the end, and the peaks.

## Tests

Unit tests, `PickUpFailuresTest`, all written and passing (446 tests in `flower-cluster`, none failing):
- the first failure leaves the Flow eligible, and the second defers it;
- the streak survives expiry, so the next failure defers again at once;
- a success, `TAKEN_BY_ANOTHER` or `NOT_RUNNING` clears the streak;
- `CONFLICT`, `OUTCOME_UNKNOWN` and `LOCK_GONE` preserve it, and don't defer;
- **a full page of failing Flows is passed, and healthy Flows on the next page are acquired** (requirement 1);
- a deferral that expires during the round doesn't trap it on the page;
- stale streaks and expired deferrals are purged without the sweep;
- a cluster-wide failure stays within the expected attempts, reads and map sizes;
- non-adaptive pick-up is unchanged.

Database tests: REL-02's refused-insert test, renamed `runningFlowsAreAcquiredWhileInsertsAreRefusedAheadOfThem`, now **asserts** that the `RUNNING` Flows are acquired during the fault, and times it. Not run yet: Codex runs the database tests. The transient, membership and shutdown tests stay unchanged.

Unit tests for the restore when moving on:
- a page deferred entirely by C restores A, and the next page starts at the first wait;
- a page deferred by E, by C and E together, or with a Flow run here keeps A's count;
- invalid records after other failures in the same round restore those failures' count, not zero;
- **Codex's sequence:** passing a page C deferred in an earlier round doesn't undo the count of failures after it, and those add to it;
- a round that ends on its page, and an empty read, keep the count.

Each condition was checked by breaking it: no restore, a reset on any move, a reset to zero, and no own-failures check. Each break fails at least one of these tests.

Benchmarks, as matched pairs:
- REL-03a's 200 invalid records, expecting the second page's waits to restart at 0 ms;
- REL-03's 50- and 90-failing pairs, injected at the checkout, interleaved and contiguous, for comparison with S9 and REL-03;
- **refused inserts**, a statement-level failure, with `SUBMITTED` Flows ahead of `RUNNING` ones;
- **a sustained outage**, every acquisition failing for 30 s, reporting memory, reads, attempts and recovery.
