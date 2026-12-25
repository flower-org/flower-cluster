# SQL operations on one Flower Cluster executor

By default, one page read can lead to dozens of independent acquisition
transactions, up to the executor's remaining capacity. Set
`maxConcurrentAcquisitions(n)` to cap outstanding claims (operation 3) across
all pages on one executor. With `n = 1`, each claim finishes before the next
starts. Acquired Flows can still run concurrently.

By default the executor reads up to 100 candidates, shuffles each page and
does not refresh it. With a concurrency limit, a failed claim frees capacity
for another candidate in the same round. Optional `refreshCandidatesAfter(k)`
then lets the executor reread a page after starting `k` attempts if candidates
remain. Skipped rows do not count. A refresh repeats operation 2 from the
same cursor and skips keys already tried this round. It can change how often
operations 2 and 3 run without changing either transaction boundary.

While claims are outstanding, other Flows can save checkpoints, Ephemra can
heartbeat and a voter can clean up a failed peer. These operations share
connections and sometimes touch the same rows. The [SQL appendix](#appendix-sql-in-execution-order)
uses the same operation numbers as the inventory.

This inventory covers the MySQL/MariaDB implementation, including Galera.
It groups work by **what can commit independently**. A store hook runs inside
its caller's transaction. A retry starts another attempt.

| Class | SQL issued by the operation |
|---|---|
| **R** | Only reads. |
| **W** | Writes without a separate `SELECT`. This includes conditional updates and upserts. |
| **RW** | Both explicit reads and writes, in either order. |

The letters describe the normal SQL path. They say nothing about how many rows
the database examines or locks, or whether the attempt commits. For example, a
heartbeat increments the current version in one `UPDATE` (W). A losing claim
executes a locking read and an `UPDATE` that affects zero rows (RW), then rolls back.

**Statement** means one standalone SQL statement under autocommit.
**Guarded** means one explicit transaction with rollback detection. The guard's
savepoints, connection setup and transaction control are excluded from these classes.

## Flow execution

| # | Operation | Class | Boundary | Work and trigger |
|---|---|---|---|---|
| 1 | Create a running Flow | RW | Guarded per first save | Insert the Flow, create its F-Locker resource and acquire it for the creator with `lockResource`. |
| 2 | Discover candidates | R | Statement per page | Read due, RUNNING Flows of supported types joined to unowned resources. The read reserves nothing in SQL. |
| 3 | Acquire a candidate | RW | Guarded per attempt | Check the executor lock, conditionally claim the resource with `tryLockLeaf`, then read the Flow `FOR UPDATE` and verify identity and status. |
| 4 | Save an intermediate checkpoint | RW | Guarded per save | Read the Flow's key, type, version and status, fence ownership, then conditionally update the Flow state and version. |
| 5 | Finalize an existing Flow | RW | Guarded per final save | Check the stored Flow, delete its resource under the ownership token and persist FINISHED or FAILED. The final Flow row remains available. |
| 6 | Release an unfinished Flow | RW | Guarded per release attempt | Fence the exact token and unlock the resource. Used after failed resume, interruption, shutdown or an uncertain commit. |

**First-write failure is a special W path.** If execution fails before its first
save, the store inserts a FAILED row and fences the Ephemra node with an update.
It creates no resource. Normal creation already acquires ownership, so it does
not also incur a pickup transaction. Finalization removes the resource, so it
does not require a separate release.

## Ephemra membership

| # | Operation | Class | Boundary | Work and trigger |
|---|---|---|---|---|
| 7 | Register a node | W | Guarded per join or rejoin | Insert the Ephemra instance, create its F-Locker lock and insert the executor-to-lock mapping. The application generates the node ID. The lock insert returns the lock ID. |
| 8 | Heartbeat | W | Statement per heartbeat | Increment the node's heartbeat version and update its timestamp. Default interval 3 s. |
| 9 | Read membership snapshot | R | Statement per voter tick | Read nodes and expiry marks together. Default tick interval 2 s. |
| 10 | Record an expiry vote | W | Statement per mark | Upsert the voter's observation of a suspected expired node. |
| 11 | Delete an expired node | RW | Guarded per deletion attempt | Recheck version and quorum under lock, run executor cleanup, and remove marks and the Ephemra node atomically. |
| 12 | Handle local node loss or shutdown | RW | Guarded per loss-hook attempt | Run executor cleanup on membership loss or normal shutdown of an established instance (`LossReason.CLOSED`). The Ephemra node row remains until voters delete it (11). |

Both cleanup paths lock the executor mapping. The first to find it releases
everything owned by that lock and deletes the mapping and lock. The other sees
no mapping and skips that work. Releasing a dead executor's holdings is part of
one cleanup transaction, even when it affects many Flows.

## Housekeeping and on-demand reads

| # | Operation | Class | Boundary | Work and trigger |
|---|---|---|---|---|
| 13 | Sweep for orphaned ownership | R | Statement per sweep | Read resources held by this executor with FlowIds and generations. Compare with local reservations after the read. |
| 14 | Release an orphan | RW | Guarded per orphan attempt | Reuse operation 6 with the token observed by the sweep. A changed generation prevents a stale release. |
| 15 | Retrieve a stored Flow | R | Statement per valid lookup | `FlowStore.get` reads by FlowId, including final records. |
| 16 | List running Flows | R | Statement per request | `FlowStore.listRunning` reads running records. Pickup uses the narrower query in operation 2. |

The Ephemra voter sweep (9–11) detects lost **nodes**. The executor sweep
(13–14) detects **ownership without a local reservation** on a live node.
Operations 15 and 16 are caller-driven and need not occur during execution.

## Where operations compete

- **Connections.** By default all operations use the main pool. With a separate
  heartbeat pool, registration and heartbeat (7–8) use it. Voter work, loss
  handling, acquisition, saves and releases still share the main pool. Even
  claims for unrelated Flows can delay a checkpoint by occupying connections.
- **One Flow.** A discovery result can be stale immediately. Competing claims
  target the same resource with `WHERE resource_id = ? AND lock_id IS NULL`.
  Only a successful update proceeds to the locking Flow read. A Flow's own saves
  are sequential, while different Flows can save concurrently.
- **One owner.** A checkpoint checks the lock ID and ownership generation by
  incrementing `fence_count` on the resource. It therefore writes both the
  resource and the Flow row. It leaves the Ephemra heartbeat row alone.
  Releasing or deleting the resource invalidates the old token.
- **One executor instance.** Claims check a shared executor lock. Node cleanup
  must delete that lock and release its holdings. Measure cleanup latency under
  load separately from the cost of a single release.

Default pickup and orphan sweep intervals are **1 s** and **60 s**. The
`ClusterBenchmarkIT` harness sets **100 ms** and **1 s** respectively. A pickup
tick can skip a busy executor or fetch several pages, so the timer frequency
alone does not tell us the SQL query rate.

## What each transaction pays for

The application sends two kinds of commands. A plain query needs one reply.
With the benchmark's uncached prepared statements, the driver waits for a
prepare reply and an execute reply. Closing the statement has no reply.
The counts below estimate request/reply exchanges on an open connection.
They exclude pool checkout, connection setup and network retransmissions.

| Path | What the implementation does | Why |
|---|---|---|
| Standalone statements (2, 8–10, 13, 15, 16) | No explicit transaction or savepoint. The voter snapshot (9) uses a plain query. The other reads and writes use prepared statements. | Each statement can complete independently. |
| Every guarded attempt that reaches its body | Disable autocommit, begin through Vert.x and set `flower_tx_guard`. | A Galera rollback can surface on a statement close that has no reply. Autocommit off keeps subsequent writes from committing independently. The savepoint lets the caller detect the rollback. |
| Guarded success | Release the guard, commit immediately and restore autocommit. | A missing savepoint aborts the attempt. Sending nothing between release and commit lets the commit report a conflict in that gap. |
| Ordinary body failure, including a zero-row claim | Ask Vert.x to roll back, send a direct rollback and restore autocommit only after cleanup succeeds. | The driver rollback can fail. The direct command confirms the session is clean before restoring autocommit, which could otherwise commit outstanding work. |
| Store writes reaching the hook (1, 4, 5) | Set `flower_store_hook` before the hook and release it if the hook succeeds. | Detect a rollback hidden inside the hook before the store continues. On an existing Flow this check precedes the Flow update. The outer guard also covers work after the hook. |

The two savepoints check transaction continuity at different points. Neither
is a target for a partial rollback. Claims, releases and membership transactions
do not set the store savepoint. A save rejected by the initial version check
never enters the hook. A failing hook skips its release and fails the transaction.

The guard currently runs on standalone MySQL and MariaDB servers as well as
Galera. There is no server-specific shortcut. The table describes what runs
today. Removing a command would require preserving its failure handling, including
hidden rollbacks and safe connection reuse.

## From Flows per second to database transactions per second

For the [raw benchmark workload](benchmark-raw.md), creation and initial release
happen before measurement. Each Flow is acquired once, saves two intermediate
checkpoints, then finishes. Each row counts one attempt. The estimated round
trips equal twice the prepared statement count plus the guard and hook commands.
The hook column counts only savepoint commands. SQL executed inside the
hook is already included in the prepared statement count.

| Operation | Attempts per Flow | Prepared statements | Guard commands | Hook commands | Estimated round trips | Outcome |
|---|---:|---:|---:|---:|---:|---|
| Winning claim (3) | 1 | 3 | 6 | 0 | 12 | Commit |
| Intermediate save (4) | 2 | 3 | 6 | 2 | 14 | Commit |
| Final save (5) | 1 | 7 | 6 | 2 | 22 | Commit |
| Zero-row claim (3) | L | 2 | 6 | 0 | 10 | Rollback |

With no losses, **32 of 62** exchanges prepare and execute the 16 statements,
**24** run the four outer guards and **6** check the three store hooks.
The final save has four more prepared statements than an intermediate save
because five resource deletion statements replace one ownership fence.
The general F-Locker deletion path checks hierarchy edges even for a Flow
with no parents or children.

Let **L** be lost claims per win. With no other retries or failures, each
completed Flow costs **4 commits, L rollbacks, 16 + 2L prepared statements
and 62 + 10L round trips**. A losing claim saves only two round trips compared
with a win. Round trips can overlap across connections, so their count alone
cannot predict elapsed time.

With no losses, a warm prepared statement cache could save **up to 16 of
the 62 round trips** if every execution reused a statement already prepared
on that connection. This is a theoretical bound for these four transactions.

**Earlier shuffled runs without refresh.** Three RAM runs on 25 December 2026
recorded 4,623, 4,552 and 4,323 lost claims for 2,000 wins each. Together that gives **L ≈ 2.25** (13,498 / 6,000).
The [raw benchmark](benchmark-raw.md) defaults to **2.32** from an earlier series.

For example, at 50 Flows/s with the older **L = 2.25**, the cluster would issue
approximately **4,225 round trips/s** on these paths, with 1,025 prepared
statements/s, 200 committed
database transactions/s and 112.5 rolled-back attempts/s. That corresponds
to 100 committed Flower Transitions/s. A Transition and a database
transaction are different units.

**Single shuffled run with refresh.** On MariaDB over private loopback, four
executors each limited to 4 outstanding claims read pages of 100 and refreshed
after 5 attempts. The run finished **202.5 Flows/s** with 286 lost claims and
2,000 wins (**L = 0.143**). That gives **63.4 estimated round trips per Flow**
on these paths (62 + 10 × 0.143). This excludes the 501 candidate queries.
The run had no matching control with the same concurrency and page size
and refresh disabled, so it cannot isolate the effect of refreshing.

Count polling, membership, sweeps, retries and application SQL separately.
Use transaction outcomes to count lost claims. The guard can issue two
`ROLLBACK` commands for one failed acquisition. For the mix and its limitations,
see the [raw benchmark](benchmark-raw.md) and [acquisition comparisons](benchmark-comparison.md).

## Implementation references

- [ClusterExecutor](../src/main/java/com/flower/cluster/ClusterExecutor.java) handles pickup, release, node hooks and orphan sweeps.
- [ClusterStoreHook](../src/main/java/com/flower/cluster/ClusterStoreHook.java) ties ownership checks to store writes.
- In a Poplavok checkout, the [persistence design](../../flower-persistence-mysql/docs/design.md#transactions) covers lock ordering, fencing and uncertain commits.

## Appendix. SQL in execution order

The SQL below corresponds to these revisions in the Poplavok checkout.

| Repository | Commit |
|---|---|
| flower-cluster | `a19231170759` |
| F-Locker | `476cbce82f19` |
| flower-persistence-mysql | `eb7129d2ed9e` |
| Ephemra | `b0cfd9479419` |
| flower-mysql-transactions | `5f02d2107d63` |

These are the application's SQL templates from `ClusterExecutor`, `MySqlFlowStore`,
`MySqlFLockerEngine`, `MySqlEphemraStore` and `GuardedTransactions`, read from
source. The comments explain the calls and are not sent to the server.
The examples use `ClusterTables.DEFAULT`,
one supported Flow type, a single voter in the quorum query and one resource per
list. Each `?` is a bound value. An `IN (?)` list expands to one placeholder per
value. Table prefixes are configurable. Line breaks and terminating semicolons
are for readability. Each statement is sent separately.

The examples cover today's Flow resources, which have no parents or children.
F-Locker still reads the edge table on several paths. Repeated queries below
are actual repeated executions.

**Verification.** A MariaDB 11.4.5 general log of a 30-Flow
`ClusterBenchmarkIT` run with Vert.x 4.5.38 confirmed the command order per
connection for winning and losing claims and both kinds of checkpoint.
The measured workload produced 30 wins, 45 zero-row losses, 60 intermediate
saves and 30 final saves. The log shows a prepare, execute and close for
each prepared statement. The round-trip estimates above count replies, not
TCP packets. The first-write failure, expiry vote, voter deletion and
`listRunning` paths were checked against source only. Recheck the templates
and call order when these implementations change.

### Shared envelope for guarded transactions

Start each guarded attempt with these three commands, then run its numbered body.

```sql
-- Keep later writes uncommitted even if the server silently rolls back the transaction.
SET autocommit = 0;

-- Start the explicit transaction through Vert.x.
BEGIN;

-- Mark this transaction so a hidden rollback can be detected before commit.
SAVEPOINT flower_tx_guard;
```

On success, finish with these commands.

```sql
-- Check that the original transaction survived. A rollback would have erased this marker.
RELEASE SAVEPOINT flower_tx_guard;

-- Commit the verified transaction immediately after releasing the guard.
COMMIT;

-- Restore the pooled session's default mode after the commit succeeds.
SET autocommit = 1;
```

On ordinary body failure, including a claim that updated zero rows, stop the
body immediately and use this sequence instead.

```sql
-- Ask Vert.x to roll back the failed attempt.
ROLLBACK;

-- Confirm rollback directly on the session even if the driver's rollback failed.
ROLLBACK;

-- Restore autocommit only after the server acknowledges the cleanup rollback.
SET autocommit = 1;
```

The first rollback asks the driver to end the transaction. The second confirms
cleanup on the connection. If cleanup cannot be confirmed, the guard attempts
to discard the connection and does not return it to the pool.
A lost commit acknowledgement can leave the outcome unknown. A later rollback
cannot undo an already committed transaction. Store writes also have a nested
`flower_store_hook` savepoint, shown in place below.

### 1. Create a running Flow · guarded

The insert reply supplies `flow_key`, also used as `resource_id`. The initial
resource has a null lock. The first three reads after its insert load the new
resource. The remaining reads and update belong to `lockResource`.

```sql
-- Store version 1 and obtain the generated Flow key for the resource.
INSERT INTO `flower_flow` (flow_id, flow_type_name, `status`, `version`, `at`, execute_at,
    `checkpoint`, failure, created_at, updated_at)
VALUES (?, ?, ?, 1, ?, ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3));

-- Mark the start of the creation hook so a rollback inside it can be detected.
SAVEPOINT flower_store_hook;

-- Create an unowned resource using the new Flow key as its ID.
INSERT INTO `flocker_resource` (resource_id, lock_id) VALUES (?, ?);

-- Read back the initial owner and generation for createResource's result.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
LOCK IN SHARE MODE;

-- Load the new resource's child edges for the result. A Flow has none.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Load its parent edges for the same result. The creator supplied no parents.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;

-- Verify the creator's lock exists and hold a shared lock against deletion.
SELECT lock_id FROM `flocker_lock` WHERE lock_id = ? LOCK IN SHARE MODE;

-- Lock the resource and check that it is available to the creator.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
FOR UPDATE;

-- Find descendants that lockResource would also have to claim.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Assign the creator's lock and advance the ownership generation.
UPDATE `flocker_resource`
SET lock_id = ?, ownership_generation = ownership_generation + 1
WHERE resource_id IN (?);

-- Reload the new generation for the creator's ownership token.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
LOCK IN SHARE MODE;

-- Populate the locked resource's child list for the F-Locker result.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Populate its parent list to complete the F-Locker result.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;

-- Verify that the transaction survived the creation hook.
RELEASE SAVEPOINT flower_store_hook;
```

If the first write records failure, the store uses the same Flow insert with
FAILED status, followed only by this hook. It skips all F-Locker SQL.

```sql
-- Mark the start of the hook for a failure before the first save.
SAVEPOINT flower_store_hook;

-- Require the node row to still exist because this failure creates no resource to fence.
UPDATE `ephemeral_node` SET fence_count = fence_count + 1 WHERE ephemeral_node_id = ?;

-- Verify that the transaction survived the node check.
RELEASE SAVEPOINT flower_store_hook;
```

### 2. Discover candidates · standalone

First page. The final parameter is the page size.

```sql
-- Find the earliest due, supported, unowned Flows without reserving them.
SELECT f.flow_key, f.flow_id, COALESCE(f.execute_at, CAST('1000-01-01 00:00:00.000' AS DATETIME(3)))
    AS due
FROM `flower_flow` f
JOIN `flocker_resource` r ON r.resource_id = f.flow_key
WHERE f.`status` = 'RUNNING'
AND f.flow_type_name IN (?)
AND (f.execute_at IS NULL OR f.execute_at <= UTC_TIMESTAMP(3))
AND r.lock_id IS NULL
ORDER BY due, f.flow_key
LIMIT ?;
```

Subsequent page. Bind the previous page's last SQL-ordered due value twice,
then its last key and the page size. Shuffling happens in memory.

```sql
-- Continue strictly after the last SQL-ordered (due, flow_key) pair.
SELECT f.flow_key, f.flow_id, COALESCE(f.execute_at, CAST('1000-01-01 00:00:00.000' AS DATETIME(3)))
    AS due
FROM `flower_flow` f
JOIN `flocker_resource` r ON r.resource_id = f.flow_key
WHERE f.`status` = 'RUNNING'
AND f.flow_type_name IN (?)
AND (f.execute_at IS NULL OR f.execute_at <= UTC_TIMESTAMP(3))
AND r.lock_id IS NULL
AND (COALESCE(f.execute_at, CAST('1000-01-01 00:00:00.000' AS DATETIME(3))) > ? OR
    (COALESCE(f.execute_at, CAST('1000-01-01 00:00:00.000' AS DATETIME(3))) = ?
AND f.flow_key > ?))
ORDER BY due, f.flow_key
LIMIT ?;
```

### 3. Acquire one candidate · guarded

The first parameter is the executor's lock ID. If the read finds no lock,
stop and roll back. Bind the same lock ID and the candidate's resource ID to the update.

```sql
-- Verify the executor's lock exists and hold a shared lock against deletion.
SELECT lock_id FROM `flocker_lock` WHERE lock_id = ? LOCK IN SHARE MODE;

-- Claim only an unowned resource and return its new generation in the update reply.
UPDATE `flocker_resource`
SET lock_id = ?, ownership_generation = LAST_INSERT_ID(ownership_generation + 1)
WHERE resource_id = ?
AND lock_id IS NULL;
```

Zero affected rows means the resource was already owned or no longer exists.
Either case ends the attempt with rollback. Otherwise the update reply
carries the generation through `LAST_INSERT_ID(expr)`. There is no additional
generation query. Continue in the same transaction with the Flow key.

```sql
-- Lock and load the checkpoint so the executor can verify the FlowId and RUNNING status.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE flow_key = ?
FOR UPDATE;
```

A missing row, mismatched FlowId or non-RUNNING status also causes rollback.
Only a successful commit publishes ownership.

### 4. Save an intermediate checkpoint · guarded

The first read checks type, status and version. The fence binds the Flow key,
lock ID and generation. Both updates must affect one row.

```sql
-- Resolve the Flow key and check the stored type, status and version before the hook.
SELECT flow_key, flow_type_name, `status`, `version`
FROM `flower_flow`
WHERE flow_id = ?;

-- Mark the start of the checkpoint hook to detect a rollback during fencing.
SAVEPOINT flower_store_hook;

-- Require the exact owner and generation. The increment makes the check a write.
UPDATE `flocker_resource`
SET fence_count = fence_count + 1
WHERE resource_id = ?
AND lock_id = ?
AND ownership_generation = ?;

-- Check that the transaction survived fencing before writing the checkpoint.
RELEASE SAVEPOINT flower_store_hook;

-- Save the next checkpoint only if the same running version and type still match.
UPDATE `flower_flow`
SET `status` = ?, `version` = `version` + 1, `at` = ?, execute_at = ?, `checkpoint` = ?, failure =
    ?, updated_at = UTC_TIMESTAMP(3)
WHERE flow_key = ?
AND `version` = ?
AND `status` = 'RUNNING'
AND flow_type_name = ?;
```

### 5. Finalize an existing Flow · guarded

The client verifies the lock ID and generation from the resource read before
deleting the resource. The final update binds FINISHED or FAILED as the status.

```sql
-- Resolve the key and reject a stale or mismatched final write before deleting ownership.
SELECT flow_key, flow_type_name, `status`, `version`
FROM `flower_flow`
WHERE flow_id = ?;

-- Mark the start of the finalization hook to detect a rollback during deletion.
SAVEPOINT flower_store_hook;

-- Find parents that F-Locker must lock before deleting a child. A Flow has none.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;

-- Lock the resource and read the owner and generation for the caller's token check.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
FOR UPDATE;

-- Check that the resource is a leaf. F-Locker rejects deletion if any child exists.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Remove incoming parent edges. For a Flow this normally deletes zero rows.
DELETE FROM `flocker_parenthood` WHERE child_resource_id = ?;

-- Remove the verified resource so the finished Flow can no longer be acquired.
DELETE FROM `flocker_resource` WHERE resource_id = ?;

-- Check that the deletion survived before recording the terminal state.
RELEASE SAVEPOINT flower_store_hook;

-- Persist FINISHED or FAILED only if the running version and type still match.
UPDATE `flower_flow`
SET `status` = ?, `version` = `version` + 1, `at` = ?, execute_at = ?, `checkpoint` = ?, failure =
    ?, updated_at = UTC_TIMESTAMP(3)
WHERE flow_key = ?
AND `version` = ?
AND `status` = 'RUNNING'
AND flow_type_name = ?;
```

### 6 and 14. Release a Flow or an orphan · guarded

A zero-row fence stops the transaction. The caller treats stale ownership as
already released. Otherwise the unlock increments the generation, then reloads
the resource.

```sql
-- Reject a stale release before it can unlock a newer owner's resource.
UPDATE `flocker_resource`
SET fence_count = fence_count + 1
WHERE resource_id = ?
AND lock_id = ?
AND ownership_generation = ?;

-- Lock the resource and read its current owner for the subtree unlock.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
FOR UPDATE;

-- Discover any descendants that must be unlocked with this resource.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Check for a locked parent outside the release set that would forbid unlocking.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;

-- Clear this owner's lock and invalidate the old token by advancing the generation.
UPDATE `flocker_resource`
SET lock_id = NULL, ownership_generation = ownership_generation + 1
WHERE lock_id = ?
AND resource_id IN (?);

-- Reload the unlocked resource and its new generation for the result.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
LOCK IN SHARE MODE;

-- Populate the returned resource's child list after unlocking.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Populate its parent list after unlocking.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;
```

### 7. Register an executor · guarded

```sql
-- Register the application's node ID with the initial heartbeat and voting configuration.
INSERT INTO `ephemeral_node` (ephemeral_node_id, owner_entity_id, voting, config, heartbeat_version,
    last_heartbeat_at)
VALUES (?, ?, ?, ?, 0, ?);

-- Create the executor's lock and obtain its generated ID from the insert reply.
INSERT INTO `flocker_lock` () VALUES ();

-- Link this node instance to its lock so either cleanup path can find it.
INSERT INTO `cluster_executor_node` (ephemeral_node_id, lock_id) VALUES (?, ?);
```

### 8. Heartbeat · standalone

```sql
-- Advance the heartbeat version and timestamp so old expiry votes no longer match.
UPDATE `ephemeral_node`
SET heartbeat_version = heartbeat_version + 1, last_heartbeat_at = ?
WHERE ephemeral_node_id = ?;
```

### 9. Read the voter snapshot · standalone

```sql
-- Read nodes and their votes together, including nodes with no votes.
SELECT n.ephemeral_node_id, n.owner_entity_id, n.voting, n.config, n.heartbeat_version,
    n.last_heartbeat_at, m.marked_node_id, m.marker_node_id, m.observed_version, m.elapsed_ms,
    m.marked_at
FROM `ephemeral_node` n
LEFT JOIN `ephemeral_node_mark` m ON m.marked_node_id = n.ephemeral_node_id;
```

### 10. Record an expiry vote · standalone

```sql
-- Record or replace this voter's observation for the suspected node and heartbeat version.
INSERT INTO `ephemeral_node_mark` (marked_node_id, marker_node_id, observed_version, elapsed_ms,
    marked_at)
VALUES (?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE observed_version = VALUES(observed_version), elapsed_ms =
    VALUES(elapsed_ms), marked_at = VALUES(marked_at);
```

### 11 and 12. Delete an expired node or handle local loss · guarded

**Voter deletion only.** With no live voters the caller skips the transaction.
Otherwise bind the node ID, observed heartbeat version twice, live voter IDs
and required quorum. If the query returns no row, roll back.

```sql
-- Lock the target only if its heartbeat is unchanged and enough live voters agree.
SELECT n.ephemeral_node_id
FROM `ephemeral_node` n
WHERE n.ephemeral_node_id = ?
AND n.heartbeat_version = ?
AND (SELECT COUNT(*)
FROM `ephemeral_node_mark` m
WHERE m.marked_node_id = n.ephemeral_node_id
AND m.observed_version = ?
AND m.marker_node_id IN (?)) >= ?
FOR UPDATE;
```

**Both paths.** Local loss and normal shutdown start here. Lock the executor mapping. If absent,
skip the rest of the shared cleanup.

```sql
-- Serialize cleanup on the mapping and find the instance's lock if it still exists.
SELECT lock_id FROM `cluster_executor_node` WHERE ephemeral_node_id = ? FOR UPDATE;
```

If the mapping exists, read all resources held by its lock.

```sql
-- Lock the resources held by this instance in ID order before releasing them.
SELECT resource_id
FROM `flocker_resource`
WHERE lock_id = ?
ORDER BY resource_id
FOR UPDATE;
```

Only for a nonempty result, clear and reload the returned resource IDs.

```sql
-- Release the selected holdings and invalidate all their old ownership tokens.
UPDATE `flocker_resource`
SET lock_id = NULL, ownership_generation = ownership_generation + 1
WHERE lock_id = ?
AND resource_id IN (?);

-- Reload the released resources and generations for unlockAll's result.
SELECT resource_id, lock_id, ownership_generation
FROM `flocker_resource`
WHERE resource_id IN (?)
ORDER BY resource_id
LOCK IN SHARE MODE;

-- Load child edges for the resources returned by unlockAll.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE parent_resource_id IN (?)
ORDER BY parent_resource_id, child_resource_id
LOCK IN SHARE MODE;

-- Load parent edges to complete the unlockAll result.
SELECT parent_resource_id, child_resource_id
FROM `flocker_parenthood`
WHERE child_resource_id IN (?)
ORDER BY child_resource_id, parent_resource_id
LOCK IN SHARE MODE;
```

For an existing mapping, delete it and the lock even if no resources were held.
Local loss and normal shutdown finish here. Voters delete the Ephemra node row separately.

```sql
-- Remove the mapping so a second cleanup sees that this instance was handled.
DELETE FROM `cluster_executor_node` WHERE ephemeral_node_id = ?;

-- Delete the executor's lock so future claims cannot use it.
DELETE FROM `flocker_lock` WHERE lock_id = ?;
```

**Voter deletion only.** Remove marks in both directions and delete the node,
even if local loss had already removed the executor mapping. All voter steps
share one commit.

```sql
-- Remove votes both by this node and against it.
DELETE FROM `ephemeral_node_mark` WHERE marked_node_id = ? OR marker_node_id = ?;

-- Remove the expired instance in the same transaction as voter cleanup.
DELETE FROM `ephemeral_node` WHERE ephemeral_node_id = ?;
```

### 13. Sweep local ownership · standalone

Compare the returned rows to local reservations. Each orphan starts a separate
release transaction as shown under 6 and 14.

```sql
-- Find this lock's holdings and generations for comparison with local reservations.
SELECT r.resource_id, r.ownership_generation, f.flow_id
FROM `flocker_resource` r
JOIN `flower_flow` f ON f.flow_key = r.resource_id
WHERE r.lock_id = ?;
```

### 15. Retrieve a Flow by ID · standalone

```sql
-- Load the stored state by FlowId even if the Flow has already finished.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE flow_id = ?;
```

### 16. List running Flows · standalone

```sql
-- Return all RUNNING records, including owned Flows and those not yet due.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE `status` = 'RUNNING';
```
