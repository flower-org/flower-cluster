# FIX-12C: the `BEFORE_FLOW` checkpoint in the acquisition transaction

Status: **implemented, on by default** after the benchmark below and Codex's review; uncommitted.

Codex's review decided the open questions:

- **Any remaining delay falls back**, sub-millisecond ones included.
- **Accounting by `Acquisition.firstCheckpoint`**, the old constructor kept; no synthetic store write events.
- **Off by default** until the integration tests and benchmarks; standalone persistence unchanged. Turned on after
  them: see [Benchmark](#benchmark).
- **Prepared starts are single-use**, bound to their Flow and version, and started only after the acquisition's
  confirmed commit and its reservation's publication.
- **Preparation failures behave as before**, oversized checkpoints included; a database error of the checkpoint's
  `UPDATE` fails the acquisition, never swallowed.
- **Unchanged Galera conflict behaviour is a hypothesis to validate**: certification conflicts and node cleanup races
  are tested.

## As implemented

| Where | What |
|---|---|
| flower-persistence | `FlowerPersistence.prepareStart(stored)` → `Optional<PreparedStart>`: `checkpoint()`, `expectedVersion()`, `savedVersion()`, `start(committedVersion, context)`. Eligibility is checked before the Flow is reconstructed. `PersistenceProfile.beforeFlowSaved` skips the save at `BEFORE_FLOW`; the checkpoint is serialized by the path every save takes (`PersistenceProfile.serialize`, with `flowCheckpoint`, `saveFlow`'s) |
| flower-persistence-mysql | `MySqlFlowStore.acceptsFirstCheckpoint(start)`, what a save would accept, and `saveFirstCheckpoint(tx, flowKey, start)`, writing the start's own checkpoint with the conditional `UPDATE` below, in the caller's transaction |
| flower-cluster | `ClusterExecutor.Builder.firstCheckpointInAcquisition(boolean)`, true by default; `acquire` writes it after `acquirable`; `resume` starts from the prepared start with the version written; `ClusterObserver.Acquisition.firstCheckpoint` |
| Benchmark | `FLOWER_BENCHMARK_FIRST_CHECKPOINT`; `acquisition-first-checkpoint` counted in the catch-up wait and the checkpoint cross-check |

A preparation that throws, isn't offered or isn't accepted by the store leaves the acquisition as before: the Flow is
then started by `resume`, which refuses one that can't be reconstructed, as before. `firstCheckpoint` is reported for
`ACQUIRED`, and for `OUTCOME_UNKNOWN` when the transaction wrote it; the benchmark counts only `ACQUIRED`'s.

Tests: `PreparedStartTest` (persistence), `FirstCheckpointStatementsTest` (the acquisition, scripted, no database),
`BenchmarkObserversTest`, and in `ClusterExecutorIT`, for Codex: first acquisition, reacquisition of a SUBMITTED Flow,
lost and dropped COMMITs, an executor lost after the checkpoint, shutdown during the acquisition, custom checkpoints
and unmerged saves, contention (certification conflicts on Galera), and races with the node's cleanup on Galera.

## Summary

A submitted Flow costs three commits before its first step runs: the submission, the acquisition (3a or
3b in [transactions.md](transactions.md)) and the `BEFORE_FLOW` save (4). The acquisition already holds
the Flow's resource and its row `FOR UPDATE`. The proposal: when the Flow is eligible, the acquisition
also writes the `BEFORE_FLOW` checkpoint, and the execution starts normally but skips that save.

- **Saved per eligible Flow:** one guarded transaction and its commit, about 8 round trips net.
- **Engine:** no change. The changes are in flower-persistence (a prepared start whose first save is
  already made), flower-persistence-mysql (one conditional `UPDATE` on the caller's connection) and
  flower-cluster (the acquisition).
- **Semantics:** for eligible Flows, the same records, versions and `wasResumed()` values as today, in
  every outcome. Flows that aren't eligible take today's path unchanged.
- **Opt-in first**, like FIX-12A: a builder flag, off until Codex's matched benchmark, then proposed on
  by default in `ClusterExecutor`. Standalone persistence never uses it.

## What happens today

1. **Acquisition** (`ClusterExecutor.acquire`), one guarded transaction: `createLockedLeaf` (3a) or
   `tryLockLeaf` (3b), then `getForUpdate` of the Flow's row, then `acquirable`: not final, the right
   FlowId, and SUBMITTED if the resource was just created. Commit.
2. **Start** (`resume` → `FlowerPersistence.resume` → `Resumer`): a SUBMITTED row is deserialized from
   its initial state into a new Flow, and started with `FlowResumer.start`: `wasResumed()` is false.
   `PersistenceProfile`'s state continues from the row's version.
3. **`BEFORE_FLOW`**: the Event's functions run, `PersistenceProfile.saveFlow` last (a `LAST`
   finalizer). It serializes the Flow's `@Persist` state and the `@Persistent` EventProfiles' states
   into a `BEFORE_FLOW` checkpoint and saves it: one guarded transaction, fenced by the token
   (`ClusterStoreHook`, `UPDATE` kind), the row going SUBMITTED → RUNNING, version + 1, `execute_at`
   NULL.
4. The first step runs.

If the execution stops between 1 and the end of 3, the row is still SUBMITTED. The next owner starts it
from the beginning (`wasResumed()` false); `BEFORE_FLOW` functions may run twice. After 3 commits, the
next owner resumes after `BEFORE_FLOW` (`wasResumed()` true), whether or not the first step ran.

## Proposal

### When the `BEFORE_FLOW` checkpoint is known before the Flow starts

The checkpoint holds the Flow's `@Persist` state and the `@Persistent` EventProfiles' states as they
are after every other `BEFORE_FLOW` function ran. Before the Flow starts, it is only known if nothing
can change them first:

- **Nothing runs before `BEFORE_FLOW` that writes state.** The engine constructs the Flow, injects
  `@State(init = INJECTED)` fields (never `@Persist`), sets up `RuntimeStateSetupPrm` (runtime state
  only, set up by functions that run later) and fires `BEFORE_FLOW` (`FlowCallContext.runFirstStep`).
  A start with a delay waits *before* `BEFORE_FLOW` (`FlowResumer.start`).
- **No other `BEFORE_FLOW` function.** Event Functions come from the EventProfiles attached to the
  FlowType. If `PersistenceProfile` is the only one, its save is the only `BEFORE_FLOW` function, and the
  checkpoint is the initial state as restored, with no EventProfile state (`PersistenceProfile` isn't
  `@Persistent`). This is FIX-12A's rule ("no other EventProfile"), read from
  `engine.getEventProfiles(flowType)` instead of the Event's states.
  To confirm in implementation: the engine only validates an `@EventFunction` declared on a FlowType
  (`FlowTypeRecord.testMethodAnnotations`) and doesn't run it. A test pins that down; if it does run,
  such FlowTypes aren't eligible.

### Eligibility

All must hold, checked in the acquisition transaction once the row is read `FOR UPDATE`. Any one
failing means today's path, unchanged.

| # | Rule | Why |
|---|---|---|
| E1 | The executor's flag is on | Opt-in until benchmarked |
| E2 | The row is SUBMITTED, at any acquisition kind (3a, or 3b of a Flow released before its first checkpoint) | Only a Flow that never started has a `BEFORE_FLOW` to make |
| E3 | `PersistenceProfile` is the only EventProfile attached to the FlowType | No other `BEFORE_FLOW` function, nor EventProfile state, to wait for |
| E4 | The Flow is due on the executor's clock: no `execute_at`, or not after now | A start with a delay waits before `BEFORE_FLOW`: the checkpoint would claim a start that hasn't happened, and drop the due time. Candidates are due on the database's clock; a small skew falls back |
| E5 | `BEFORE_FLOW` is among the saved checkpoints | Always true: `install` requires it. Checked anyway, as the save would be skipped otherwise |
| E6 | The Flow can be reconstructed and its checkpoint serialized | See [Flows that can't be reconstructed](#flows-that-cant-be-reconstructed) |

Custom checkpoint sets don't matter beyond E5: the other checkpoints are saved, or not, as today.

### Changes

**flower-persistence.** A prepared start, built by the same code as today's start:

```java
/** Empty if the Flow isn't eligible (E2 to E5); throws FlowResumeException if it can't be reconstructed. */
Optional<PreparedStart> FlowerPersistence.prepareStart(StoredFlow submitted);

interface PreparedStart {
  /** The BEFORE_FLOW checkpoint, serialized as PersistenceProfile would at BEFORE_FLOW. */
  byte[] checkpoint();
  /** Starts the Flow normally (wasResumed() false), its BEFORE_FLOW checkpoint committed at committedVersion. */
  FlowFuture<?> start(long committedVersion, ExecutionContext execution);
}
```

`Resumer.prepare` restores the Flow; the checkpoint is `FlowCheckpoint.beforeFlow(flowId, capture,
Map.of())`, serialized by the FlowType's serializer, the same calls `PersistenceProfile.save` makes.
`start` sets `PersistenceProfile`'s state to `savedVersion`, tells the context
(`execution.resumed(savedVersion)`), and sets a new state flag, `beforeFlowSaved`: `saveFlow` returns at
once at `BEFORE_FLOW` when it's set. Everything else in the execution is as today, the end handling in
`FlowerPersistence.ending` included. `resume` is unchanged.

**flower-persistence-mysql.** One statement on the caller's connection, without a hook (the acquisition
is the fence):

```sql
UPDATE {flow} SET `status` = 'RUNNING', `version` = `version` + 1, `at` = 'BEFORE_FLOW',
  execute_at = NULL, `checkpoint` = ?, failure = NULL, updated_at = UTC_TIMESTAMP(3)
WHERE flow_key = ? AND flow_id = ? AND `version` = ? AND `status` = 'SUBMITTED' AND flow_type_name = ?
```

The same values today's `BEFORE_FLOW` save writes, and the same size check (`validateSave`). Zero rows
fail the transaction; it can't happen after the locking read, and is treated as a bug, not a conflict.

**flower-cluster.** In `acquire`, after `acquirable`: if E1 holds, call `prepareStart` and, when it
returns one, run the `UPDATE` in the same guarded transaction. Its version is the read row's + 1. After
the commit, `resume` calls `start(version + 1, execution)` instead of `persistence.resume(stored, …)`.
A builder flag, `firstCheckpointInAcquisition(boolean)`.

### What doesn't change

- The acquisition's other statements, its checks, its retry classification and the guard.
- Fencing: the `UPDATE` is in the transaction that takes the lock. The execution's later saves are
  fenced by the token as today, and continue from the new version.
- 3a's refusal of a non-SUBMITTED Flow without a resource. After an early checkpoint the resource
  exists, so every later acquisition is 3b, as after today's `BEFORE_FLOW` save.

## Correctness

### `wasResumed()`

- **The execution that acquired it:** started with `FlowResumer.start`, so false, as today.
- **A later owner:** finds the row RUNNING at `BEFORE_FLOW` and resumes after it: true, as today after a
  committed `BEFORE_FLOW` save. The first step may not have run, which is also the case today: a crash
  right after that save. `wasResumed()` says the execution continues from a checkpoint, not that
  something ran.
- **What eligibility removes:** today a Flow released after its acquisition but before its `BEFORE_FLOW`
  save is started again with `wasResumed()` false, and its `BEFORE_FLOW` functions run twice. For
  eligible Flows that window is gone; there are no other `BEFORE_FLOW` functions to repeat anyway.

### Crashes, lost acknowledgements and ownership loss

| Event | Today | With C |
|---|---|---|
| Crash before the acquisition commits | Rolled back, SUBMITTED | Same |
| Acquisition commits, crash before the Flow starts | Node lost, its cleanup releases the resource. SUBMITTED: started again from the beginning | Node lost, released. RUNNING at `BEFORE_FLOW`: resumed after it, as today after a crash right after the `BEFORE_FLOW` save |
| Acquisition's COMMIT unacknowledged (`CommitOutcomeUnknownException`) | The tentative token is released. If it had committed: SUBMITTED and free | Same release. If it had committed: RUNNING at `BEFORE_FLOW` and free, resumed by the next owner |
| Shutdown after the commit, before the start (`reservations.publish` false) | Released, SUBMITTED | Released, RUNNING at `BEFORE_FLOW` |
| Start refused after the commit (`FlowAlreadyRunningException`: an earlier execution here without ownership) | Released. The earlier execution's `BEFORE_FLOW` save expects the old version and fails | Same: the row moved on a version, so the earlier execution's first save fails too |
| Ownership lost while running | The next save is refused by the fence | Same |
| A hidden rollback of the acquisition | `HiddenRollbackException`, CONFLICT, nothing committed | Same: the `UPDATE` rolls back with it |

No state is reachable that isn't reachable today: RUNNING at `BEFORE_FLOW` with a released resource is
today's state after a committed `BEFORE_FLOW` save and a crash.

An expired or released owner can't write the early checkpoint: it's written only in the transaction
that takes the lock, which fails if the lock is gone (the foreign key) or the resource is held.

### Flows that can't be reconstructed

`prepareStart` throws `FlowResumeException` for what `resume` would refuse: an unregistered FlowType,
an initial state that can't be deserialized or restored, a non-canonical FlowId. Then the `UPDATE` isn't
made, the acquisition commits as today, and after the commit the executor takes today's refusal path
with that exception: release, the `unresumableBackoff`, `onUnresumable`. Same records, same reports.

A serialization failure of the checkpoint (a bug, today a `FlowSerializationException` at `BEFORE_FLOW`
that fails the Flow) also means no `UPDATE`: the Flow takes today's path, and fails there as today.

Not proposed: rolling back the acquisition of a Flow that can't be reconstructed. It would save a
release but changes how such Flows are held and reported; a separate decision.

## Transactions, locking and Galera

- **Lock duration.** The acquisition already holds the resource row and the Flow's row `FOR UPDATE`. It
  holds them a little longer: the reconstruction and serialization (CPU, on the same thread the start
  uses today) and one more statement. No new lock: the row is already locked by the read.
- **Galera.** The acquisition is already certified for its resource write. The Flow's row joins the
  write set. The only other writers of a SUBMITTED row are another acquisition, which conflicts on the
  resource row anyway, and the owner's saves, which need the token this transaction creates. No new
  conflict, but a bigger write set: the checkpoint's bytes, as the `BEFORE_FLOW` save carries today.
- **Late losers (N).** An acquisition that finds the Flow final fails at `acquirable`, before any
  `prepareStart`: no extra cost.
- **Lost acquisitions (L).** Lose at the resource insert or update, before the read: no extra cost.

## Savings

From the cost table in [transactions.md](transactions.md), per eligible Flow:

| | Today | With C |
|---|---:|---:|
| `BEFORE_FLOW` save (guarded, 2 prepared statements, 6 guard commands) | 1 commit, ~10 round trips | removed |
| Acquisition | 2 prepared statements, ~10 round trips | 3 prepared statements, ~12 round trips uncached, ~11 cached |
| Net | | −1 commit, −1 guarded transaction, about −8 round trips |

For `ClusterBenchmarkIT`'s three-step Flow with FIX-12A on: commits per Flow from 6 (submission,
acquisition, `BEFORE_FLOW`, two step saves, the merged final save) to 5, about −17%; store saves from 4
to 3. As with A, throughput effects are for the benchmark, not assumed.

## FIX-12A and standalone persistence

- **FIX-12A.** Independent: A merges the last save, C moves the first. Both need `PersistenceProfile`
  alone. A one-step Flow with both: acquisition with its checkpoint, then the merged final save.
- **Standalone.** `FlowerPersistence.resume`, `start` and `install` are unchanged; only `ClusterExecutor`
  calls `prepareStart`. Stores other than `MySqlFlowStore` don't need the new statement.
- **Mixed versions** in one cluster: an executor without C acquires a RUNNING-at-`BEFORE_FLOW` Flow and
  resumes it, as it already does after a crash. Safe in both directions.

## Observers and benchmark accounting

- **Transactions:** the acquisition (`OP_ACQUIRE`) has one more statement; one `OP_SAVE` fewer per
  eligible Flow.
- **Store writes:** the early checkpoint isn't a `FlowStore.save`, so no `FlowWriteEvent` for it. To keep
  the counts whole, `ClusterObserver.Acquisition` gains `firstCheckpoint` (whether it wrote one), with
  today's constructor kept, as for `FlowWriteEvent`.
- **Benchmark:** the cross-check of committed checkpoints (database against observed UPDATE and FINAL
  writes) adds acquisitions with a first checkpoint. The report says whether C is on, like A. The cost
  tables in [transactions.md](transactions.md) get the new acquisition row.
- **Acquisition latency** includes the reconstruction and the extra statement; the start that follows
  is shorter by the save. Both are measured, not assumed.

## Risks

| Risk | Mitigation |
|---|---|
| An eligibility gap lets a Flow with another `BEFORE_FLOW` function skip it from the checkpoint | E3 is the attached EventProfiles, a superset of the functions; a test with a second EventProfile, `@Persistent` and not, proves the fallback |
| The early checkpoint differs from what the save would write | One code path builds both; a test compares the bytes with today's `BEFORE_FLOW` save of the same Flow |
| The prepared start's version is off by one | Tests: first step save succeeds after an early checkpoint; a duplicate start's save fails |
| Longer lock hold on a large initial state | Measured in the benchmark's acquisition latency; serialization happens once either way |
| Reconstruction runs before the commit, so a failing one costs the transaction's time | Failure path only; it then behaves as today |

## Tests (proposed)

- **Persistence:** `prepareStart` eligibility (each of E2–E5 failing), the checkpoint equal to today's
  `BEFORE_FLOW` save, `start` skipping that save and continuing from the given version, `wasResumed()`
  false, refused reconstruction.
- **Cluster, unit:** observer fields, flag off is today's behaviour exactly.
- **Cluster, database (Codex):** the row RUNNING at `BEFORE_FLOW` after the acquisition; crash after the
  commit and before the start, then resume elsewhere with `wasResumed()` true; lost COMMIT reply via
  `FaultProxy`; hidden rollback of the acquisition; shutdown between commit and start; an
  unreconstructable Flow; a FlowType with a second EventProfile; on Galera, races of acquisitions.
- **Benchmark (Codex):** matched pairs, C off and on, with A on.

## Benchmark

Codex, 2026-12-26: three paired runs per database, 3,000 Flows each, the option off and on. Median paired changes:

| Metric | MariaDB | Galera |
|---|---:|---:|
| Transitions/s | +15.6% | +13.7% |
| Database CPU per Flow | −16.3% | −12.5% |
| Executor JVM CPU per Flow | −7.3% | −5.3% |

On won all six pairs. Every run with it finished all 3,000 Flows, without membership losses or replays. The
separate checkpoint transactions fell from 12,000 to 9,000, and every accounting cross-check passed.

Integration tests: MariaDB 66 of 66 applicable executor tests passed, Galera 85 of 88. Two of Galera's failures
were new cleanup-race tests reading the record through the subject's proxy after taking it down; they now read on
member 1 directly, and passed three times so. The third, an existing sweep test, passed three times unchanged
afterwards; its cause is unresolved.

Review findings, fixed before turning it on: ineligible Flows were reconstructed twice (eligibility is now checked
first); `saveFirstCheckpoint` took the checkpoint's bytes apart from the start; and the checkpoint had a
serialization path of its own (it now takes the save's).
