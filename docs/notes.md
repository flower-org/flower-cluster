# Flower Cluster engineering notes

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
reduce the full lifecycle from 92 to 90 round trips. Each lost claim saves
another two relative to today's cost. Throughput impact is unmeasured.

### What the explicit read buys us today

Both F-Locker methods promise `LockNotFoundException` for a missing executor
lock, even when the resource is unavailable. Flower maps that exception to
`LOCK_GONE`, which stops the bounded acquisition window from starting more
claims. An update that matches no row never assigns a lock ID, so it can
hide a missing lock. A duplicate insert may also mask the missing lock.
This could make a stale executor keep trying candidates.

### Checks before adoption

1. Test a missing lock against both available and unavailable resources.
   Check which error wins when a duplicate and a missing parent coincide.
   Map a missing lock to `LOCK_GONE` without hiding unrelated SQL errors.
   Decide explicitly how to preserve the existing F-Locker contract if a
   losing write cannot distinguish these cases.
2. Race both claim paths against local cleanup (12) and voter deletion (11)
   on MariaDB, MySQL, Percona and across Galera members. Exercise both commit
   orders. Verify that cleanup leaves no dead owner, stale saves fail and a
   live executor can acquire the unfinished Flow. Check for changes in
   deadlocks and retries when the resource write comes first.
3. Compare identical benchmark configurations with and without the read.
   Verify the SQL counts in a query log. Measure committed Transitions/s,
   claim latency, losses per win and lock waits. Exercise 3a with submitted
   Flows and 3b with released Flows.

## Discover a fresh batch of eligible Flows on every read

**Proposed change to operation 2.** Drop the next-page cursor for this
strategy. Each read should answer the same question. Which Flows are eligible
now, starting with the earliest due?

While one executor tries a batch, others can claim or release Flows and more
work can become due. A cursor after the previous batch's last SQL-ordered
`(due, flow_key)` excludes newly eligible work at or before that position
until the next round. It also skips any candidates we deliberately left
untried if we advance after sampling. Page two has no useful meaning when
we want a fresh sample from the front of the queue.

Today `refreshCandidatesAfter(k)` can reread from the same cursor while
untried candidates remain. Once the page is exhausted, discovery can still
advance. The proposal always starts at the front and removes the subsequent
page query.

### Use the existing shuffle flag

Keep the current eligibility filters and due-time ordering. For example,
with a selection width of 100, batch size of 5 and acquisition concurrency
of 4, choose the SQL template once per executor.

| `shufflePickUpPage` | Proposed discovery query |
|---|---|
| `true` | Select the earliest 100 eligible Flows in a derived table. Apply `ORDER BY RAND() LIMIT 5` to that result only. |
| `false` | Select the earliest 5 eligible Flows directly in due-time and Flow key order. |

Keep `FLOWER_BENCHMARK_SHUFFLE=0/1` for comparisons. Both queries return
at most five rows. The executor can have at most four claims outstanding
across batches. Discovery reserves nothing, so other executors can still
receive the same Flows.

### What to verify

- Ensure progress if the front repeatedly contains candidates already tried,
  reserved locally or still being acquired. In strict due order, the same
  five rows could hide everything behind them. Test that the executor neither
  spins nor starves eligible work further back.
- Compare database sampling with shuffling the same 100 candidates locally
  and trying five. Check the query plan and measure rows transferred, database
  CPU, discovery latency, losses per win and committed Transitions/s. Only
  the random sort is bounded by 100 rows. Finding the earliest 100 may still
  require examining a large backlog.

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
back. Keep the Flow version check, final state update and both savepoints.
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

One affected row means the release succeeded. Zero means the token is stale
or the resource is gone. Preserve the existing rollback and
`NOTHING_TO_RELEASE` outcome. The update itself writes the resource row,
so there is no need for a separate counter increment to force a write.

### Estimated cost on successful paths

| Operation | Prepared statements today → proposed | Uncached round trips today → proposed |
|---|---:|---:|
| Finalization, including the Flow read and update | 7 → 3 | 22 → 14 |
| Release of one standalone resource | 8 → 1 | 22 → 8 |

Finalization alone would reduce the three-Transition lifecycle from 92 to 84
round trips without losses. The extra 14 saved on release apply only when
an unfinished Flow is actually released. Normal completion skips operation 6.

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

**Proposed experiment.** Add a F-Locker method such as
`releaseAll(tx, lockId)` that returns only the affected row count. Keep
`unlockAll` for callers that need the list. Test two changes separately.

1. Keep the ordered locking read and the existing bulk update. Skip the
   three result queries.
2. Try replacing the locking read and ID list with a single update.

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

Before dropping the ordered read, check lock ordering and deadlocks under
concurrent acquisition, release and checkpoint writes on one server and
across Galera members. Race both cleanup paths against each other. Verify
that cleanup leaves no resources owned by a deleted lock, preserves other
owners' holdings and invalidates stale tokens. Force a rollback after the
bulk update and verify that ownership and generations are restored.
