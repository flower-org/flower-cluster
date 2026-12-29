# REL-03c analysis · 28 December 2026

Claude's analysis of Codex's REL-03b review and REL-03c results (`build/benchmark/rel03c`). **No implementation, threshold change or commit.** Line numbers refer to the uncommitted candidate in `candidate.diff`.

Every review finding is confirmed against the code. The F90 regression has two separate mechanisms, both visible in the existing counters:
- the throughput loss comes from **how batches are sized once deferred rows are skipped**;
- the slower recovery comes from **how long a round keeps a deferred Flow skipped**.

Neither involves A: two of the three F90 runs had no waits at all.

## 1. Findings verified

| Codex finding | Verdict | Evidence in the code |
|---|---|---|
| 1. Expiry schedules no pick-up | **Confirmed** | `skipped()` checks expiry only when a row is met. A short page whose rows are all deferred ends the round (`nextPage` returns null when `!mayHaveNext()`). Nothing schedules the next round, so with a 5-minute poll the Flow waits for the poll. |
| 2. Slow failures never defer | **Confirmed** | `failedHere` compares the failure's arrival with the *previous failure's arrival*. An attempt that takes longer than 10 s to fail, e.g. a lock wait at InnoDB's default `innodb_lock_wait_timeout` of 50 s, always starts a new streak, so E never engages. The fast fault injections can't show this. |
| 3. A win doesn't re-baseline option 4 | **Confirmed** | A win zeroes A (`FailureBackoff.settle`), but `failingAtCursor`, `invalidAtCursor` and `otherFailuresAtCursor` are set only by `arrived()`. Codex's sequence restores 5 to 4 where the intent gives 0, and an earlier non-C failure vetoes a restore after a win. The count is never raised. |
| 4. Docs and observability | **Confirmed** | `FlowDeferral` was inserted between `PickUpBackoff`'s javadoc and its record. `RoundCandidates`' javadoc and the builder's `adaptivePickUp` javadoc still describe v1. The skipped-row counters in the design weren't built. No E-enabled test covers `OUTCOME_UNKNOWN` or `LOCK_GONE`. The benchmark peaks are map sizes, not bytes. |

## 2. Why the seven integration tests time out

All seven use `adaptiveAlone`: one executor, a **5-minute poll**, one explicit `requestPickUp()`, and 1 to 3 Flows that keep failing. With E, each Flow is deferred after its second failure. The page is short, so once every row is skipped the round ends. Nothing reads again for 5 minutes. The tests fall into two groups.

| Test | What it needs | Why it can't get it now |
|---|---|---|
| `aWinResetsTheFailureBackoff` | 4 failing batches of **one** Flow | deferred after 2 |
| `persistentInfrastructureFailuresBackOffUpToTheCapAndRecover` | ≥ 9 failing batches of 3 Flows, to reach the 1 s cap | deferred after 2 each |
| `aMembershipLostDuringTheBackoff…` | a wait at the cap | as above |
| `aShutdownDuringTheBackoff…` | a wait at the cap | as above |
| `aRowLockHeldElsewhere…` | 3 attempts of one Flow | deferred after 2, then no round |
| `aPartialWriteFailure…` | the Flow finishes after healing | deferred, then no round |
| `runningFlowsAreAcquired…` | the SUBMITTED Flows finish after healing | deferred, then no round |

The first four test A, and need the same Flows failing many times. That's exactly what E now prevents. The last three test recovery, which E delays until the next round.

## 3. Proposed test fixture corrections (no production change)

Coverage of each test is kept. Only the executor's configuration changes.

| Test | Correction | Why it keeps the coverage |
|---|---|---|
| The four A tests | E off, via the test-only `perFlowDeferral(ZERO, ZERO, ZERO)`, as `PickUpTest`'s v1 builder does | They test A's waits, cap, reset, membership loss and shutdown in isolation, with every assertion unchanged. `persistent…` keeps its recovery assertion, as A's recovery. |
| `aRowLockHeldElsewhere…` | E **on**, poll of 1 s, the production default | Attempt 3 comes after the 2 s deferral, at the next poll, and is re-deferred at once, since the streak survives. Its 1205 classification, backoff, node and finish-once-released assertions stay. It becomes an E-enabled recovery case. |
| `aPartialWriteFailure…` | E **on**, poll of 1 s | The first wait is still 1 s, since the cap is min(poll, 1 s), and a poll can't start a round while one runs, so the check between batches is unchanged. After healing, the next poll after the deferral finds the Flow. |
| `runningFlowsAreAcquired…` | E **on**, poll of 1 s | The assertion during the fault is unchanged. After healing, the SUBMITTED Flows are found at the next poll after their deferral. |

That leaves three E-enabled integration tests that check recovery, and four that test A alone. A longer timeout alone would only wait for the 5-minute poll, as Codex says.

New unit tests:
- with E on, `OUTCOME_UNKNOWN` and `LOCK_GONE` keep the streak;
- the same-cursor win case;
- a delayed-failure case, once finding 2 is decided (P4).

## 4. F90 throughput: why the executors compete

### The mechanism

With 90 failing Flows at the front of due order, every page read is the same 90 failing rows plus the next 10 healthy ones. Each read attempts something, so the cursor never moves, and the 90 rows stay in every page.

1. **The batch is sized from the whole page.** `batchSize(read.size, …)` gives ceil(100 / 4.5) = 23 attempts per executor per read. Skipped rows don't count against it (`attempted()` counts only rows tried).
2. **Once its own failing rows are deferred, an executor's preferred slice is nearly empty.** Its 25 interleaved positions hold about 22 deferred rows and 2 or 3 healthy ones. It tries those, then walks into the fallback rows of the other ranks' slices, skipping the deferred ones there too. Every executor defers all 90 Flows, since each defers locally after its own two failures.
3. **So all four executors try all 10 healthy rows of every read.** Each healthy row is won by one executor and lost by up to three: `TAKEN_BY_ANOTHER`.

This matches the counters:

| Per run, I090 | Predicted | Measured |
|---|---|---|
| Fallback attempts | about 7.5 per read × 1,021 reads, about 7,650 | 8,716 (median); 8,585–9,905 |
| `TAKEN_BY_ANOTHER` | about ¾ of the fallback attempts | 7,406 (median) |
| Deferrals per executor | 90 Flows × one per round, about 4 rounds | 360 in 3 of 4 executors, 448 in the 4th (I090b) |

Throughput: one read yields at most 10 healthy Flows across the whole cluster, against about 100 in H. The cluster needs about 2.7 reads per Flow, against about 0.13 in H: 34 reads/s against 8/s. Every read waits for its batch to settle, losers included. REL-03 had no fallback, 4 attempts, because the failing rows were attempted and filled the batch.

**What this doesn't settle:** the cost of each lost attempt, a transaction against the resource row, compared with the cost of the extra reads. A per-read count of eligible rows in `PickUpBatch` would show the 10-row ceiling directly; `PickUpBatch` already has `visible`, `planned` and `attempted`.

### Remedies, with tradeoffs

| | Change | Effect | Tradeoffs |
|---|---|---|---|
| **C1** | Size the batch from the read's *eligible* rows: those not skipped here, checked as the page is read | 10 eligible → ceil(10 / 4.5) = 3 per executor, mostly its own preferred 2 or 3. Losses drop to about H's level, and batches settle faster. | Still at most 10 healthy rows per read, so throughput may recover only partly. It changes batch sizing, which needs your approval. Executors can see different eligible sets early on. |
| **C2** | Leave deferred FlowIds out of the candidate query (`AND flow_id NOT IN (…)`) | Full pages of eligible rows, so throughput like H. Fixes the cause. | The candidate SQL changes: its parameter count varies, so prepared statements churn unless sizes are bucketed. Query plans need checking on all four databases. The list can be up to the deferred-map size (195 at the observed peak), so it needs a bound. It's flower-cluster's own query, no schema change. |
| **C3** | Move the round's cursor past a leading run of deferred rows | Full pages when failures cluster at the front of due order, which is where stuck work collects | Misses failing rows scattered through the page. Rows behind the cursor aren't seen again until the round ends, which conflicts with P1's recovery fix. |

**Recommendation:** C2 is the only one that removes the cause. C1 is the smallest change, and its measured effect would say whether C2 is needed. Both change candidate selection, so they're for your decision.

## 5. F90 recovery: a round keeps deferred Flows skipped

Recovery rose from 2.98 s to 6.14 s. E's deferral is only 2 s, but the **round-scoped skip set** (`RoundCandidates.failing`) keeps an E-deferred Flow skipped for as long as the round's reads contain it, even after its deferral expires. In F90 the rounds are long: they end at `CAPACITY_FULL`, with a median of 6.4–7.5 s and up to 11.7 s.

| After restoration, I090 | a | b | c |
|---|---:|---:|---:|
| Failing Flows acquired within 2.5 s | 59/90 | **2/90** | 48/90 |
| Median | 1.9 s | 5.5 s | 2.4 s |
| Last | 5.9 s | 8.1 s | 5.5 s |

With only the 2 s deferral, nearly all would be acquired within about 2.5 s. They come in instead as each executor's round ends.

The round set exists so that a page can be passed when deferrals expire faster than the round walks it (`aShortDeferralStillLetsTheRoundPassAPageOfFailingFlows`, 1 ms). That risk is real only while A is pacing the round, which happens only when nothing wins.

| | Change | Effect | Tradeoffs |
|---|---|---|---|
| **P1** | **Clear E's round set (not C's) on a win** | A Flow is no longer kept skipped past its deferral by a long round. Recovery should approach the deferral, but capacity, scheduling and acquisition latency still count, so no bound is promised until it's measured. In a full outage nothing wins, so the set stays and the page is still passed. | When rows fail and others win, a Flow whose deferral expires mid-round is retried once and re-deferred at once, since the streak survives: one attempt per 2 s per Flow. |
| P1′ | Drop E from the round set | Simpler | Loses the walk guarantee in a full outage with one executor: about 46 rows re-deferred per 2 s at 1 s waits, which can't cover a page of 100. |

**Recommendation: P1.** Small and local, with the same progress guarantee where it matters.

## 6. Other production decisions

| | Issue | Options |
|---|---|---|
| **P3** | Finding 1: with a sparse poll, recovery after a deferral waits for the poll. Before E, A kept the round reading at most every second until it won. | (a) When a round ends having skipped E-deferred rows, schedule one pick-up at the earliest expiry, as `continueWhenFree` does for capacity: one timer at a time, cancelled at shutdown or loss. (b) Document it. The default poll is 1 s, so (b) affects only explicit sparse polls. I lean to (a), since sparse polling is a supported configuration. |
| **P4** | Finding 2: slow failures | Measure the streak's quiet time from the previous failure to the **start** of this attempt, not its end. An attempt that starts right after the last failure continues the streak however long it takes to fail. The acquisition already knows its latency. Otherwise, state that E's progress guarantee covers only failures returned within 10 s. |
| **P5** | Finding 3 | On a win, reset the restore baseline to 0 and clear both failure flags, so option 4 removes only C's share since the last win. |
| P6 | Finding 4 | Fix the javadocs, add skipped-row counters by reason to `PickUpBatch` or the benchmark, and say in the report that the peaks are map sizes. No behaviour change. |

## 7. Codex's position, and big50

Codex supports P1 (with recovery and outage validation), P3 (with a review of the timer's lifecycle), P4 (provided cleanup can't erase a streak whose attempt is in flight) and P5. C1 is to be measured first; C2 is held until C1's results.

big50 reproduced the F90 regression: Transitions/s fell from 1,151 to 848 in the first 10 s, a 26.3% drop. Reads rose from 253 to 994 (3.9×), fallback attempts from 3 to 14,547 and `TAKEN_BY_ANOTHER` from 1,316 to 10,733, with 10 ms of backoff. That matches §4's mechanism on a second machine.

## 8. Step 1, done 28 December 2026

No production behaviour changed.
- **The four A tests** run without per-Flow deferral (`failureBackoffOnly`), with their assertions unchanged.
- **The row-lock, partial-write and refused-insert tests** run with E and a 1 s poll, with their assertions unchanged.
- **New `aSparsePollLeavesADeferredFlowUntilTheNextRequest`** keeps the 5-minute limitation visible. It asserts that a deferred Flow isn't tried again for 4 s after two failures, until a request. It changes if P3 is approved.
- **New unit tests:** `OUTCOME_UNKNOWN` and `LOCK_GONE` keep the streak.
- **`aWinAtThePageStartsTheRestoreOver` (finding 3)** is `@Disabled` until P5. With the annotation removed it fails on the current code (expected 0, was 3), and it passes with a sketch of P5's fix. The sketch was reverted.
- **Docs:** `FlowDeferral` no longer splits `PickUpBackoff` from its javadoc. `RoundCandidates`' javadoc and the public `adaptivePickUp` javadoc describe deferral, and that expiry schedules nothing.
- **Skipped-row counters, benchmark-only:** a package-private `skippedRows()` by reason (C, E, reserved or run here), reported per executor in the benchmark. No observer API change. After Codex's review, counting is off unless the package-private `Builder.countSkippedRows()` turns it on, which only the benchmark does. Production pick-up pays one null check per skipped row.

## 9. Step 2: P1, P3, P4 and P5, implemented 28 December 2026

Approved with Codex's conditions. Committed baseline: `24defdd`.

| | As implemented | Codex's condition |
|---|---|---|
| **P1** | A batch that wins clears the round's set of E-deferred Flows (`RoundCandidates.failing`). C's set and the deferrals themselves stay: a Flow is tried again only once its own deferral is over. | Only E's round skips; C kept. With no win, the round still skips what it deferred and passes the page. |
| **P3** | When a round that skipped E-deferred Flows ends, one task is scheduled on the executor's timer at the earliest expiry + 1 ms, and it requests a pick-up. It runs only if none is pending, and is checked against the membership instance when it fires. A membership loss (`cancelFailureWait`) and shutdown cancel it. | One per executor; requests coalesced by `requestPickUp`; cancelled at shutdown and loss. No busy loop: a later deferral expires after the pending one, and a Flow that keeps failing is re-deferred at once, so it's one round per deferral. |
| **P4** | A streak goes on if the attempt *started* within 10 s of the last failure, however long the attempt took. An attempt in flight marks its streak, and a purge skips marked streaks. CONFLICT, OUTCOME_UNKNOWN and LOCK_GONE clear the mark. | In-flight history survives cleanup; failures longer than 10 s tested. |
| **P5** | A batch that wins resets the restore's baseline to 0 and clears both failure flags. | Both reset; the regression test is enabled. |

**Codex's P3 findings, corrected 28 December 2026.** All were confirmed in the code. No new timing value.
1. *A burst of reads.* The wake-up took the earliest of all deferrals, expired ones included. An expired deferral whose Flow is no longer read here, e.g. as another executor took it, made every wake-up immediate while another Flow stayed deferred. The first fix's regression test reads **120 times in 300 ms** on the code without it.
2. *A lost node's round taking the slot.* A round still running when its node was lost could schedule a wake-up at its end that blocked the new node's. Now a wake-up is scheduled only for the current node, checked under the same lock the loss's cancel takes, so either the check sees the loss or the cancel sees the wake-up. A wake-up pending for another instance is replaced, and a stale timer that fires finds itself no longer the pending one and does nothing.
3. *Staggered expiries.* The first fix for 1 forgot expired deferrals and waited for the earliest one still to come. A Flow whose deferral expired while the round still skipped it then waited for a later Flow's expiry.

As corrected, the wake-up looks only at **the Flows this round skipped as E deferred them**:
- if one of them is eligible at the round's end, one round follows at once;
- otherwise, the wake-up comes at the earliest of their expiries;
- a deferral whose Flow this round didn't read doesn't count, expired or not.

A prompt round can't repeat: it starts with no round skips, so it *tries* the eligible Flows. If one fails again, it's deferred again at once with a fresh expiry. One wake-up is pending per executor, and one that would come earlier replaces it.

Tests, each failing on the code before its fix:
- `anExpiredDeferralOfAFlowGoneDoesntHurryTheWakeUp` (1), one read;
- `aRoundEndingAfterItsNodeWasLostLeavesTheWakeUpToTheNewOne` (2);
- `aFlowWhoseDeferralExpiredDuringTheRoundIsTriedPromptly` (3): one read, flow-1 tried before flow-2's expiry, then flow-2 at its own.

**To measure (Codex, non-blocking):** a round's set of Flows skipped as E deferred them lasts until the round ends. It's bounded by what E has deferred, but its size should be measured in the sustained-outage benchmark, with a larger backlog on big50.

**The number of wake-up rounds:** no per-batch bound is claimed. Failures within a batch end at different times, as Codex noted. Each wake-up round comes at the expiry of a Flow a round skipped, so there are at most as many as distinct expiries among the Flows that rounds skip, with no busy loop. Coalescing them would need a new delay, so it's left unless measurements call for it.

Tests (`PickUpFailuresTest`), each checked by breaking its change:

| Change | Tests | Fails without it |
|---|---|---|
| P1 | `aWinLetsTheRoundRetryFlowsWhoseDeferralIsOver`, `withoutAWinTheRoundStillSkipsWhatItDeferred` | the first |
| P3 | `aDeferralsExpiryStartsARound`, `expiryRoundsComeOncePerDeferral`, `aShutdownCancelsTheExpiryRound`, `aMembershipLossCancelsTheExpiryRound` | all four; without the cancel at loss, the last |
| P4 | `aSlowFailureContinuesTheStreak`, `aPurgeKeepsTheStreakOfAnAttemptInFlight` (expiry scaled to 100 ms, failures of 200 ms) | both; without the purge guard, the second |
| P5 | `aWinAtThePageStartsTheRestoreOver` (now enabled), `aWinAtThePageForgetsTheFailuresBeforeIt` (the veto) | both |

Integration tests (`ClusterExecutorIT`), for big50:
- `aSparsePollLeavesADeferredFlowUntilTheNextRequest` becomes **`aSparsePollStillRetriesADeferredFlowAtItsExpiry`**: with a 5-minute poll and no request, the Flow is tried again at least 1.9 s after its second failure, and runs.
- New **`failuresSlowerThanTheStreakExpiryStillDefer`**: a held row lock, with acquisitions' `innodb_lock_wait_timeout` at 11 s. Two failures more than 10 s apart still defer the Flow, and it runs once the lock is released. It takes about 25 s.

## 10. Suggested order

1. **Fixtures (§3), P6 and the new unit tests.** No production change; the integration matrix comes back.
2. **P1, P5, P4 and P3(a)**, once you approve them: small, each with its own unit test.
3. **Contention: C1, measured with F90, and then C2 if needed.** These change candidate selection, so they need your decision and Codex's review. Rerun I090, C090, I050 and I200, the outage and the integration matrix on big50.

Sign-off stays held until step 3 is measured.
