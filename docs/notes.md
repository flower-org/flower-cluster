# Flower Cluster engineering notes

These are proposed experiments. The [transaction inventory](transactions.md)
describes what runs today. Operation numbers below refer to that inventory.

## Measurement plan and priorities

1. Use the production sweep interval in the benchmark and establish a new
   baseline. Run the matched discovery comparison and inspect the query plan.
2. Add a prepared statement cache switch to `ClusterBenchmarkIT` first.
   Only the raw benchmark currently probes caching. Compare cache settings
   on unchanged SQL, then keep caching off while measuring each SQL change.
3. The initial Flow read (FIX-04) and the hook savepoint (FIX-05) are gone. Next
   is finalization, followed by the acquisition lock read.
4. Optimize individual release and node cleanup. Change discovery only if
   measurements support it. Review the outer transaction guard separately.

Use the same workload, storage, durability, pools and executor settings for
each pair. Alternate run order. Compare committed Flower Transitions/s,
database commits/s, losses per win, checkpoint wait p99 and CPU per Flow.
Verify statement counts and rollback behavior before interpreting throughput.

### Estimated round trips for one three-Transition Flow

The model assumes one winning acquisition, five checkpoint writes, no
losses, retries or releases, and excludes discovery and maintenance.
Each row incorporates the preceding changes. Backlog excludes submission.

| Stage | Prepared executions including submission | Full lifecycle | Backlog |
|---|---:|---:|---:|
| Before FIX-04, uncached | 23 | 92 | 90 |
| FIX-04: skip five initial Flow reads (4–5) | 18 | 82 | 80 |
| Current, FIX-05: skip five hook savepoint pairs (4–5) | 18 | 72 | 70 |
| Conditional resource delete (5) | 14 | 64 | 62 |
| Skip the acquisition lock read (3a) | 13 | 62 | 60 |
| Ideal warm statement cache on the remaining SQL | 13 | 49 | 48 |

Caching alone could save at most 18 exchanges today. After the SQL changes
only 13 prepares remain to avoid. In that ideal case, six outer guards still
account for 36 of 49 exchanges. These are protocol counts, not measured speedups.
The [raw benchmark](benchmark-raw.md) uses a different checkpoint mix.

## Can acquisition skip the executor lock read?

**Proposed experiment.** Both acquisition paths in the
[transaction inventory](transactions.md) call F-Locker's `requireLock` before
trying to claim a Flow.

```sql
-- Check that the executor's lock exists and hold it against local deletion.
SELECT lock_id FROM `flocker_lock` WHERE lock_id = ? LOCK IN SHARE MODE;
```

First acquisition (3a, `createLockedLeaf`) inserts a resource with the
executor's lock ID. Reacquisition (3b, `tryLockLeaf`) sets that ID with a
conditional update. Both writes are subject to the foreign key from
`flocker_resource.lock_id` to `flocker_lock.lock_id`.

Try omitting the read on both paths. The hypothesis is that foreign key
enforcement already provides the protection a successful claim needs against
concurrent lock deletion. Keep the conditional update, generation fencing,
locking Flow read and transaction guard unchanged.

### Expected savings

With uncached prepared statements, skipping one prepare and execute saves two
estimated round trips per attempt that currently reaches the resource write.

| Acquisition outcome | Prepared statements today → proposed | Round trips today → proposed |
|---|---:|---:|
| Win (3a or 3b) | 3 → 2 | 12 → 10 |
| Duplicate insert (3a) or zero-row update (3b) | 2 → 1 | 10 → 8 |
| Late `NOT_RUNNING` after a successful resource write | 3 → 2 | 12 → 10 |

For the three-Transition benchmark with one win and no losses, this would
reduce the full lifecycle from 72 to 70 round trips. Each lost claim saves
another two relative to today's cost. Throughput impact is unmeasured.

### What the explicit read buys us today

Both F-Locker methods promise `LockNotFoundException` for a missing executor
lock, even when the resource is unavailable. Flower maps that exception to
`LOCK_GONE`, which stops the bounded acquisition window from starting more
claims. An update that matches no row never assigns a lock ID, so it can
hide a missing lock. A duplicate insert may also mask the missing lock.
This could make a stale executor keep trying candidates.

**Proposed contract.** An empty result would mean the attempt lost, with no
guarantee that the executor lock still exists. Require foreign key enforcement
on every connection. Translate error 1452 for the lock foreign key into
`LockNotFoundException` and propagate unrelated errors. Document the change
for F-Locker callers. If callers require the existing guarantee, check the
lock after a loss. That alternative saves two exchanges only on wins.

If the explicit read is removed, update the lock order in
`flower-persistence-mysql/docs/design.md` and the acquisition dependencies
in the [Flower Cluster README](../README.md).

### Checks before adoption

1. Test a missing lock against both available and unavailable resources.
   Check which error wins when a duplicate and a missing parent coincide.
   Map a missing lock to `LOCK_GONE` without hiding unrelated SQL errors.
   Verify that a lost node cannot acquire a resource and that the bounded
   window stops starting attempts on `LOCK_GONE`.
2. Race both claim paths against local cleanup (12) and voter deletion (11)
   on MariaDB, MySQL, Percona and across Galera members. Exercise both commit
   orders. Verify that cleanup leaves no dead owner, stale saves fail and a
   live executor can acquire the unfinished Flow. Check for changes in
   deadlocks and retries when the resource write comes first.
3. Compare identical benchmark configurations with and without the read.
   Verify the SQL counts in a query log. Measure committed Transitions/s,
   claim latency, losses per win and lock waits. Exercise 3a with submitted
   Flows and 3b with released Flows.

## Refresh candidates while retaining a cursor for progress (2)

**Keep the cursor for now.** Every pickup round starts at the earliest due
Flow. Within a round, `refreshCandidatesAfter(k)` rereads from the current
cursor if candidates remain after *k* attempts. It advances after exhausting
the page. Advancing can defer newly eligible work behind the cursor until
the next round, but always starting at the front can hide later work
indefinitely. An entire page can be reserved locally or temporarily skipped
after resume failures (`unresumableUntil`).

### Measure before changing discovery

One [earlier shuffled run](transactions.md#released-flows-in-the-raw-benchmark-and-earlier-cluster-runs)
with four executors, page size 100, concurrency 4 per executor and refresh
after 5 attempts recorded 286 losses for 2,000 wins (**0.143 losses per win**)
and 501 candidate queries. It predates separate submission and lacks a
matched control. It cannot isolate the effect of refreshing.

- Repeat on the current backlog workload with refresh off versus after 5,
  keeping page size 100, concurrency 4 and shuffle on in both cases.
- The execution plan is known: ordering by `COALESCE(execute_at, …), flow_key`
  over both statuses read and sorted the whole due backlog for each page. FIX-14
  splits the query into parts the index has in order. Compare refresh settings
  with that query, as each refresh used to pay for another sort.
- Measure candidate queries, rows examined and returned, query latency,
  database CPU, losses per win and committed Transitions/s.

### Alternatives to test if fresh reads help

Try restarting from the front only after starting a claim for a Flow
previously untried in this round. Retrying a Flow already tried this round
does not count as progress, even after a lost claim. If the full page offers
no new attempt, advance past its last SQL-ordered row.
Bound the memory used for tried keys in long rounds. Define when a
Flow that leaves the page and returns becomes eligible for another attempt.
Test more blocked Flows than fit on a page, continuous arrivals, outstanding
claims, repeated losses, shutdown and node loss mid-round.

Separately compare local shuffling with database sampling. With
`shufflePickUpPage(true)`, select the earliest 100 in a derived table and
apply `ORDER BY RAND() LIMIT 5` only to that set. With shuffle off, read in
due order. Keep `FLOWER_BENCHMARK_SHUFFLE=0/1` and cap outstanding claims
independently across batches.

Returning five rows instead of 100 saves transfer but no query round trip.
Five skipped rows do not prove the other 95 are blocked, and the sample
does not reliably contain the cursor of the full page. Fall back to a full
ordered read before skipping that range and include its cost in the comparison.

## Reduce checkpoint overhead without weakening ownership (4–5)

Keep the resource write in the same transaction as the Flow update. A
former owner may still see the expected Flow version after cleanup. The
ownership generation rejects its token, and writing the resource allows
Galera to detect a concurrent cleanup on another member. A joined update
would couple Flower Persistence to F-Locker's schema. Changing the Flow
version only on acquisition would leave a gap before reacquisition.

### Experiment 1. Skip the initial Flow read (done)

**Implemented as FIX-04** with the key from the ownership token, through
`FlowStoreHook.flowKey`: see [saves in the inventory](transactions.md#4-save-an-intermediate-checkpoint--guarded).
The reasoning before it follows.

The final Flow update already checks version, type and nonterminal status.
The initial read also resolves `flow_id` to `flow_key` for `HookedWrite`.
Prefer updating by `flow_id` and making `HookedWrite.flowKey` optional for
update and final writes. `ClusterStoreHook` already gets the resource key
from its ownership token. Custom hooks that depend on the store supplying
the key would need to handle its absence. Read on a zero-row result only
if needed to explain the refusal.

Alternatively, pass the key through the execution context. This requires a
new contract between modules because `MySqlFlowStore` sees only a generic
`ExecutionContext` and the token belongs to Flower Cluster.

Verify that the token's key and the write's FlowId identify the same Flow.
At acquisition, `acquirable` checks the FlowId of the row locked by key.
Test whether that binding holds through every save, including retries, so
the hook cannot fence one resource while the store updates another Flow.

This saves two uncached exchanges on each successful save, up to ten per
benchmark Flow. Test mismatched keys and IDs, stale versions, types, final
states and stale tokens. Verify observer outcomes and hook callbacks when
ownership refusal occurs before a version conflict. A failed final update
must roll back the resource deletion.

### Experiment 2. Remove only the hook savepoint (done)

**Implemented as FIX-05.** The guard's check on failure, added with FIX-04, keeps a
hidden rollback from surfacing as a version conflict. The reasoning before it follows.

The outer guard disables autocommit and checks its own savepoint before
commit. A hidden rollback also removes that savepoint. Removing the inner
pair could save two plain commands per save, ten per benchmark Flow.

The inner check catches rollback before the Flow update. If the update
fails after a hidden rollback, the outer guard takes its failure path and
never releases its savepoint. A retryable rollback could surface as a
version conflict. Verify retry classification as well as data integrity.

Run the existing hook test that recovers from a deadlock. Inject rollback
before, during and after the hook, including a subsequent zero-row update.
Check retries, observers and connection reuse. Race saves against cleanup
in both commit orders on Galera. Keep the inner check if the outer guard
cannot preserve the required behavior.

## Use conditional writes for finalization and release

**Proposed optimization for operations 5 and 6.** Flower creates standalone
F-Locker resources with no parents or children. Acquisition already uses
specialized methods. Finalization and release still pay for hierarchy checks
and reads that standalone resources do not need.

### 5. Finalize a Flow

The generic `deleteResource()` looks up parents, locks and reads the resource,
checks for children, removes incoming edges and deletes the resource. It
refuses deletion if it finds children. Replace those five statements with
one conditional delete in the existing finalization transaction.

```sql
-- Delete only the resource still held under this exact ownership token.
DELETE FROM flocker_resource
WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?;
```

Require one affected row. If none matches, reject the final save and roll
back. Treating a missing row as `OwnershipLostException` changes the current
`ResourceNotFoundException` outcome. Check the hook refusal and observer
events. Keep both savepoints for this experiment to isolate the delete.
If the final update fails, rollback must restore the resource.

### 6. Release an unfinished Flow

Both explicit release and orphan cleanup call `fence()` and then
`unlockResource()`. The generic unlock checks the subtree and parent locks,
then reloads the resource and its edges for a result the executor discards.
Combine the ownership check and unlock in one guarded write.

```sql
-- Clear this owner's lock and invalidate its token while retaining the resource.
UPDATE flocker_resource
SET lock_id = NULL, ownership_generation = ownership_generation + 1
WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?;
```

One affected row means success. Zero means a stale token or missing resource.
Preserve `NOTHING_TO_RELEASE`. The update itself writes the resource, so
a separate counter increment adds no fencing benefit.

Compare a guarded write with a single autocommit statement. The latter
needs a F-Locker entry point that accepts standalone execution. After a lost
acknowledgement, retry with the same token. Test reacquisition between the
attempts and verify the retry cannot unlock the new owner. A zero-row retry
cannot tell whether the first attempt committed. Check how observers report
that outcome.

### Estimated cost on successful paths

| Operation | Prepared statements today → proposed | Uncached round trips today → proposed |
|---|---:|---:|
| Finalization, including the Flow read and update | 6 → 2 | 18 → 10 |
| Guarded release | 8 → 1 | 22 → 8 |
| Autocommit release | 8 → 1 | 22 → 2 |

Finalization alone would reduce the three-Transition lifecycle from 72 to 64
round trips without losses. The 14 or 20 exchanges saved on release apply only
when an unfinished Flow is actually released. Normal completion skips operation 6.

### Checks before adoption

- Require **no parents and no children**. A leaf can still have parents.
  The schema's edge foreign keys block deletion of a referenced resource,
  but they cannot prevent an unlock that violates hierarchy rules. Keep the
  generic methods for hierarchical resources. Bulk node cleanup is covered below.
- Test stale generations, wrong owners, missing resources, repeated releases
  and a failed final save. Verify that stale operations leave a new owner
  untouched and that reacquisition advances the generation.
- Race both writes against cleanup and reacquisition on one server and across
  Galera members. Verify rollback and fencing, then measure the two paths
  separately using SQL traces and benchmark timings.

## Release all resources during node cleanup without reloading them

Voter deletion (11) and local loss or shutdown (12) already release all
holdings with one bulk update inside the cleanup transaction. F-Locker's
`unlockAll(tx, lockId)` first locks the owned resources in ID order and
expands `IN (?)` to one placeholder per ID. After the update it reads the
resources, child edges and parent edges to build a list that
`ClusterExecutor` discards.

**Proposed experiment.** Try a single bulk update first. Add a method such
as `releaseAll(tx, lockId)` returning only the affected row count. Keep
`unlockAll` for callers that need the list. This also removes the growing
ID list. If lock ordering becomes a problem, retain the ordered locking
read and skip only the three reloads.

```sql
-- Release every resource still held by this lock and invalidate its old token.
UPDATE flocker_resource
SET lock_id = NULL, ownership_generation = ownership_generation + 1
WHERE lock_id = ?;
```

| Bulk release with at least one holding | Prepared statements | Estimated uncached round trips |
|---|---:|---:|
| Current `unlockAll` | 5 | 10 |
| Skip result queries | 2 | 4 |
| Update by lock ID alone | 1 | 2 |

These counts cover only the release within each cleanup transaction. With
no holdings, the current method stops after one read, so neither proposal
saves a round trip. Zero released rows is a valid result. Continue deleting
the executor mapping and lock in the same transaction.

Check the execution plan for `idx_resource_lock` with one and many holdings.
Index availability alone does not guarantee lock order. Check deadlocks under
concurrent acquisition, release and checkpoint writes on one server and
across Galera members. Race both cleanup paths against each other. Verify
that cleanup leaves no resources owned by a deleted lock, preserves other
owners' holdings and invalidates stale tokens. Force a rollback after the
bulk update and verify that ownership and generations are restored.

## Orphan detection (13)

Keep the executor's 60-second sweep default. It sets how often a live
executor checks for ownership left behind after a failed release or lost
local bookkeeping. Retain short intervals in integration tests that exercise
recovery. Consider an immediate sweep after `GAVE_UP` if recovery is too slow.

Remove the benchmark's one-second override in a separate baseline change.
Four executors over 13.97 seconds suggest about 56 sweep reads out of 49,963
prepared executions (roughly 0.1%). The five observed sweep releases returned
`NOTHING_TO_RELEASE`. They changed no ownership and their causes are unknown.
The reason to match production is comparability.

## Caller-driven persistence reads (14–15)

`FlowStore.get(flowId)` retrieves one record. The benchmark uses it to check
the reference Flow before measurement. `listRunning()` returns all submitted
and running records without a limit. A standalone application can call it
explicitly for recovery. Neither runs automatically in the cluster executor.
Cluster recovery uses discovery (2) and the locking Flow read in acquisition
(3a or 3b). Count external reads separately from executor work.
