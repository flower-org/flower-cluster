# SQL transactions from Flow submission to completion

The creator commits **one INSERT** (1). An executor discovers the Flow (2),
claims it in a separate transaction (3a) and saves each checkpoint in its
own transaction (4–5). The creator can return before any executor sees the
Flow. A notification can shorten that wait without transferring ownership.

By default, one page read can lead to dozens of independent acquisition
transactions, up to the executor's remaining capacity. Set
`maxConcurrentAcquisitions(n)` to cap outstanding claims (operations 3a and 3b) across
all pages on one executor. With `n = 1`, each claim finishes before the next
starts. Acquired Flows can still run concurrently.

By default the executor reads up to 100 candidates, shuffles each page and
does not refresh it. With a concurrency limit, a failed claim frees capacity
for another candidate in the same round. Optional `refreshCandidatesAfter(k)`
then lets the executor reread a page after starting `k` attempts if candidates
remain. Skipped rows do not count. A refresh repeats operation 2 from the
same cursor and skips keys already tried this round. It can change how often
operations 2, 3a and 3b run without changing any transaction boundary.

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
heartbeat increments the current version in one `UPDATE` (W). After a locking
read, a claim can lose to a duplicate `INSERT` (3a) or an `UPDATE` that affects
zero rows (3b). Both paths are RW and roll back.

**Statement** means one standalone SQL statement under autocommit.
**Guarded** means one explicit transaction with rollback detection. The guard's
savepoints, connection setup and transaction control are excluded from these classes.

## Flow execution

| # | Operation | Class | Boundary | Work and trigger |
|---|---|---|---|---|
| 1 | Submit a Flow | W | Statement per submission | `ClusterFlowCreator` inserts the Flow as SUBMITTED with its initial state. No resource, lock or cluster membership is involved. |
| 2 | Discover Flows eligible for acquisition | R | Statement per page | Read due, SUBMITTED or RUNNING Flows of supported types that nobody owns. A poll or pickup request can start a round if the executor has a node and spare capacity. The read reserves nothing in SQL. |
| 3a | Acquire a submitted Flow for the first time | RW | Guarded per attempt | Check the executor lock, insert the resource already owned with `createLockedLeaf`, then read the Flow `FOR UPDATE` and verify identity and that it is still SUBMITTED. |
| 3b | Reacquire a released Flow | RW | Guarded per attempt | Check the executor lock, conditionally claim the existing resource with `tryLockLeaf`, then read the Flow `FOR UPDATE` and verify identity and status. |
| 4 | Save an intermediate checkpoint | RW | Guarded per save | The first is `BEFORE_FLOW`, which turns a SUBMITTED Flow RUNNING. Fence ownership with the token's Flow key, then conditionally update the Flow state and version. The Flow isn't read first. |
| 5 | Finalize an existing Flow | RW | Guarded per final save | Delete the Flow's resource under the ownership token and persist FINISHED or FAILED. The final Flow row remains available. |
| 6 | Release an unfinished Flow | RW | Guarded per release attempt | Fence the exact token and unlock the resource. Triggered by a failed resume, interruption, shutdown, an uncertain commit or a missing local reservation detected by operation 13. |

**When each acquisition applies.** A submitted Flow has no resource until an
acquisition of it commits (3a). From then on the resource exists until the
Flow is finalized, so every later acquisition is 3b. That includes a Flow
released before its first checkpoint: it is still SUBMITTED but already has a
resource. A RUNNING Flow without a resource is never a candidate, and 3a
refuses one if it meets it.

**What survives a restart.** SUBMITTED means no execution checkpoint has
committed. The owner may already have entered `BEFORE_FLOW`. If cleanup
releases it then, the next owner uses 3b and starts from the submitted
`@Persist` state with `wasResumed() == false`. The event can run twice.
The generation changes on release and reacquisition, so a late save by the
old owner fails the ownership fence. Once the first intermediate save commits,
the Flow is RUNNING and a new owner resumes from the checkpoint.

**Notification is optional.** After a confirmed commit, `ClusterFlowCreator`
completes the caller's future before calling the notifier. A notifier failure
leaves the submission intact. The benchmark's in-process `requestPickUp()`
call issues no SQL itself. It requests normal discovery (2), without naming
a Flow. Polling covers a missed request, a full executor, a future due time
or a row that is not yet visible on another Galera member.

**Nothing else creates a clustered Flow.** The store can still create a Flow
with its first save in a guarded transaction, as standalone persistence does.
The cluster's hook refuses that write. Finalization removes the resource, so it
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
| 13 | Find Flows owned by this executor but no longer running locally | R | Statement per sweep | Read all Flows held by this executor's lock, then check local reservations in memory. |
| 14 | Retrieve a stored Flow | R | Statement per valid lookup | `FlowStore.get` reads by FlowId, including final records. |
| 15 | List unfinished Flows | R | Statement per request | `FlowStore.listRunning` reads submitted and running records. Pickup uses the narrower query in operation 2. |

The Ephemra voter sweep (9–11) detects lost **nodes**. The executor sweep
(13) detects **ownership without a local reservation** on a live node.
Operations 14 and 15 are caller-driven and need not occur during execution.

## Where operations compete

- **Connections.** The creator uses its supplied pool. Executor operations
  share the main pool by default. With a separate heartbeat pool, registration
  and heartbeat (7–8) use it. Voter work, loss handling, acquisition, saves
  and releases still share the main pool. Even claims for unrelated Flows
  can delay a checkpoint by occupying connections.
- **One Flow.** A discovery result can be stale immediately. Competing claims
  target the same resource with `WHERE resource_id = ? AND lock_id IS NULL`, or
  insert the same resource ID if it was never acquired. On one server the second
  insert waits for the first transaction to end. On Galera both can reach
  `COMMIT` and certification rejects one. Only a successful claim proceeds to the
  locking Flow read. A Flow's own saves
  are sequential, while different Flows can save concurrently.
- **One owner.** A checkpoint checks the lock ID and ownership generation by
  incrementing `fence_count` on the resource. It therefore writes both the
  resource and the Flow row. It leaves the Ephemra heartbeat row alone.
  Releasing or deleting the resource invalidates the old token.
- **One executor instance.** Claims check a shared executor lock. Node cleanup
  must delete that lock and release its holdings. Measure cleanup latency under
  load separately from the cost of a single release.

Default pickup and orphan sweep intervals are **1 s** and **60 s**. The
[cluster benchmark](benchmark.md) defaults to **100 ms** and the same **60 s**.
Its backlog workload uses polling. In immediate mode the creator can notify
one executor in turn (default), all executors or none. Requests arriving
during one round coalesce into at most one follow-up round per executor.
A busy executor can run rounds back to back. A round can read several pages
or skip discovery entirely, so count candidate queries separately from requests.

## What each transaction pays for

The application sends two kinds of commands. A plain query needs one reply.
With the benchmark's uncached prepared statements, the driver waits for a
prepare reply and an execute reply. Closing the statement has no reply.
The counts below estimate request/reply exchanges on an open connection.
They exclude pool checkout, connection setup and network retransmissions.

| Path | What the implementation does | Why |
|---|---|---|
| Standalone statements (1, 2, 8–10, 13–15) | No explicit transaction or savepoint. The voter snapshot (9) uses a plain query. The other reads and writes use prepared statements. | Each statement can complete independently. The submission needs no guard: with a single statement there is no gap in which a rollback could go unreported. |
| Every guarded attempt that reaches its body | Disable autocommit, begin through Vert.x and set `flower_tx_guard`. | A Galera rollback can surface on a statement close that has no reply. Autocommit off keeps subsequent writes from committing independently. The savepoint lets the caller detect the rollback. |
| Guarded success | Release the guard, commit immediately and restore autocommit. | A missing savepoint aborts the attempt. Sending nothing between release and commit lets the commit report a conflict in that gap. |
| Ordinary body failure, including a lost claim | Ask Vert.x to roll back, send a direct rollback and restore autocommit only after cleanup succeeds. | The driver rollback can fail. The direct command confirms the session is clean before restoring autocommit, which could otherwise commit outstanding work. |

The guard's savepoint covers a save's ownership check and Flow update together.
If the transaction is rolled back unseen during either, autocommit off keeps
later statements from committing, and the guard finds its savepoint gone. Until
FIX-05 the store set a second savepoint, `flower_store_hook`, around the ownership
check. A stale save is found by the Flow update. One zero-row update costs three
more round trips: the guard's check, which also undoes the ownership check's
writes, and a read of the reason.

The guard currently runs on standalone MySQL and MariaDB servers as well as
Galera. There is no server-specific shortcut. The table describes what runs
today. Removing a command would require preserving its failure handling, including
hidden rollbacks and safe connection reuse.

## From Flows per second to database transactions per second

### The whole life of a submitted Flow

The three-step Flow of `ClusterBenchmarkIT` is submitted, acquired once and runs
to the end. It commits five checkpoints: `BEFORE_FLOW`, one after each of its
three steps and the final one. That gives three committed Flower
Transitions. The table shows costs **per attempt**. Multiply each row by its
attempt count to get the total.

| Operation | Attempts per Flow | Prepared statements | Guard commands | Estimated round trips | Outcome |
|---|---:|---:|---:|---:|---|
| Submission (1) | 1 | 1 | 0 | 2 | Commit |
| First acquisition won (3a) | 1 | 3 | 6 | 12 | Commit |
| Intermediate save (4) | 4 | 2 | 6 | 10 | Commit |
| Final save (5) | 1 | 6 | 6 | 18 | Commit |
| First acquisition lost to a duplicate insert (3a) | L | 2 | 6 | 10 | Rollback |
| First acquisition of a Flow already finished (3a) | N | 3 | 6 | 12 | Rollback |

Let **L** count duplicate resource inserts per win and **N** count late
`NOT_RUNNING` losses per win. A late loser saw a submitted Flow, but another
executor finished it and deleted its resource before the loser tried to
insert. The insert succeeds. The locking read finds the final Flow and the
transaction rolls back, undoing the insert. This costs two more round trips
than hitting a duplicate.

A first acquisition costs what a reacquisition does: the insert of the owned
resource takes the place of the conditional update. Each release and
reacquisition adds a release (8 prepared statements, 22 round trips) and a win.

**Against creation by an executor.** Until December 2026 the first save created
the Flow, created its resource and acquired it in one guarded transaction: 12
prepared statements and 32 round trips. Submission, first acquisition and the
`BEFORE_FLOW` save now take their place, with 6 prepared statements and 24 round
trips, but 3 commits instead of 1. The submitter waits for 2 of the 24 round
trips.

### Which transactions the benchmark measures

With one win per Flow and no other retries or failures, both workloads have
**L + N rolled-back claims** per Flow. The difference is the creator's
autocommit transaction.

| Per completed Flow | Committed DB transactions | Prepared executions | Estimated round trips |
|---|---:|---:|---:|
| Backlog submission, measured separately | 1 | 1 | 2 |
| Backlog, from due time to completion | 6 | 17 + 2L + 3N | 70 + 10L + 12N |
| Immediate, including submission | 7 | 18 + 2L + 3N | 72 + 10L + 12N |

With no losses, **36 of 72** exchanges prepare and execute SQL and **36** run
six guards. Reusing every prepared
statement on a warm connection could save at most 18 exchanges. For a Flow
with the same checkpoint pattern and *n* Transitions, the whole lifecycle
costs *n* + 4 commits and 42 + 10*n* + 10L + 12N round trips.

**Until FIX-04, each save read the Flow first.** That was one prepared statement
and two round trips more per save: 22 and 90 for a backlog Flow, 23 and 92
including submission. **Until FIX-05, each save also had the hook savepoint**, two
round trips more: 80 and 82 with FIX-04 alone. The runs below are from before both.

**Worked example from MariaDB.** In one shuffled backlog run, four executors
read pages of 20 with unrestricted claims and no refresh. The submission
snapshot counted 2,000 prepared executions for 2,000 Flows. The 13.48 s
execution window saw 2,000 wins, 2,763 duplicate losses, one late loss and
10,000 committed checkpoints.

- **148.4 Flows/s** gave **445.2 committed Flower Transitions/s** and
  **741.9 checkpoints/s**. The 12,000 acquisition and save commits alone
  account for about **890 committed database transactions/s**.
- The model predicts **49,529 prepared executions** (22 × 2,000 + 2 × 2,763
  + 3) and **207,642 round trips** (90 × 2,000 + 10 × 2,763 + 12).
- MariaDB counted **49,963 prepared executions** server-wide over a slightly
  wider 13.97 s interval. Of the 434 extra executions, 352 candidate queries,
  20 heartbeats and five release fences account for 377. Four executors
  sweeping once per second, as this run did, would add about 56 ownership
  reads (13), bringing the estimate to 433. The sweep count is an estimate and
  the intervals differ, so this is an approximate reconciliation.

All five sweep releases (6) rolled back with `NOTHING_TO_RELEASE`. They
changed no ownership. For example, a Flow can finish between the sweep read
and the release fence. The report does not distinguish a missing resource
from a changed ownership token.

### Released Flows in the raw benchmark and earlier cluster runs

For the [raw benchmark workload](benchmark-raw.md), creation and initial release
happen before measurement. Each Flow is acquired once, saves two intermediate
checkpoints, then finishes. Each row counts one attempt. The counts
are for saves as they were until FIX-04, which read the Flow first, with the hook
savepoint. The raw benchmark still reads the Flow first, but since FIX-05 has no
hook commands: 56 round trips instead of 62. The estimated round
trips equal twice the prepared statement count plus the guard and hook commands.
The hook column counts only savepoint commands. SQL executed inside the
hook is already included in the prepared statement count.

| Operation | Attempts per Flow | Prepared statements | Guard commands | Hook commands | Estimated round trips | Outcome |
|---|---:|---:|---:|---:|---:|---|
| Winning claim (3b) | 1 | 3 | 6 | 0 | 12 | Commit |
| Intermediate save (4) | 2 | 3 | 6 | 2 | 14 | Commit |
| Final save (5) | 1 | 7 | 6 | 2 | 22 | Commit |
| Zero-row claim (3b) | L | 2 | 6 | 0 | 10 | Rollback |

With no losses, **32 of 62** exchanges prepare and execute the 16 statements,
**24** run the four outer guards and **6** check the three store hooks.
The final save has four more prepared statements than an intermediate save
because five resource deletion statements replace one ownership fence.
The general F-Locker deletion path checks hierarchy edges even for a Flow
with no parents or children.

Here **L** counts zero-row conditional updates per win (3b). With no other
retries or failures, each completed Flow costs **4 commits, L rollbacks,
16 + 2L prepared statements and 62 + 10L round trips**. A losing claim saves
only two round trips compared with a win. Round trips can overlap across
connections, so their count alone cannot predict elapsed time.

With no losses, a warm prepared statement cache could save **up to 16 of
the 62 round trips** if every execution reused a statement already prepared
on that connection. This is a theoretical bound for these four transactions.

The following cluster results predate `ClusterFlowCreator`. Each Flow had
already run one step and been released before measurement, leaving only two
Transitions in the window.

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

- [ClusterFlowCreator](../src/main/java/com/flower/cluster/ClusterFlowCreator.java) submits the initial state and optionally notifies executors.
- [ClusterExecutor](../src/main/java/com/flower/cluster/ClusterExecutor.java) handles pickup, release, node hooks and orphan sweeps.
- [ClusterStoreHook](../src/main/java/com/flower/cluster/ClusterStoreHook.java) ties ownership checks to store writes.
- In a Poplavok checkout, the [persistence design](../../flower-persistence-mysql/docs/design.md#transactions) covers lock ordering, fencing and uncertain commits.

## Appendix. SQL in execution order

The SQL below corresponds to these revisions in the Poplavok checkout.

| Repository | Commit |
|---|---|
| flower-cluster | `6ceed96d6030` |
| F-Locker | `ea4e37995602` |
| flower-persistence-mysql | `a7182534c5e3` |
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

**Verification.** Two MariaDB 11.4.5 general logs show statement order per
connection. With uncached statements, the driver prepares, executes and closes
each statement. The estimates count replies, not TCP packets.

| 30-Flow workload, excluding the reference Flow | Wins | Rolled-back claims | Intermediate saves | Final saves |
|---|---:|---:|---:|---:|
| Before separate submission (3b) | 30 | 45 zero-row updates | 60 | 30 |
| Submitted Flows (3a) | 30 | 84 duplicate inserts | 120 | 30 |

The second log also shows 31 standalone submission inserts including the
reference Flow. Across the **entire trace**, including idle polling, the
two `LEFT JOIN` templates in operation 2 ran 315 times for the first page
and four times with a cursor. These are not per-Flow counts.

The late `NOT_RUNNING` path was observed in benchmark counters. Its rollback
sequence, the expiry vote, voter deletion and `listRunning` were checked
against source only. Recheck the templates and call order when code changes.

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

On ordinary body failure, including a lost claim, stop the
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
cannot undo an already committed transaction.

### 1. Submit a Flow · standalone

Autocommit stays on. The `checkpoint` column holds serialized initial
`@Persist` state at version 1. The event marker `at` defaults to NULL.
A duplicate FlowId fails with error 1062 and leaves the existing row intact.
If the commit acknowledgement is lost, the outcome is unknown and the
creator skips notification. Retry with the same FlowId so the unique key
prevents a second submission. If that ID was reserved for this submission,
a duplicate on retry confirms that the original submission was stored.

```sql
-- Store a Flow that has not started, for any executor to acquire once it is due.
INSERT INTO `flower_flow` (flow_id, flow_type_name, `status`, `version`, execute_at, `checkpoint`,
    created_at, updated_at)
VALUES (?, ?, 'SUBMITTED', 1, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3));
```

### 2. Discover Flows eligible for acquisition · standalone

A candidate is a due, unowned Flow of a type this executor supports.
A SUBMITTED Flow can have no resource yet (3a) or a released resource (3b).
A RUNNING Flow must have a released resource (3b). The read reserves nothing,
so several executors can discover the same Flow.

Candidates come in order of due time, then `flow_key`. A Flow without a due time
comes first. `idx_status_type_due` holds that order only within one status and
FlowType, so the query asks each such part for its own first page and merges
them. The database can stop after a page of each part instead of reading and
sorting the whole backlog. The index is named so that no server walks the
primary key past every finished Flow. Naming the resources' index too was tried
and dropped: with 200 owned Flows it avoided a small sort on MariaDB, but the
median rose from 2.18 to 2.55 ms.

First page, for one FlowType. Each further FlowType adds the same four parts.
Every part binds the FlowType and the page size, and the page size comes last.

```sql
-- Find the earliest due, supported, unowned Flows without reserving them.
(SELECT f.flow_key, f.flow_id, CAST('1000-01-01' AS DATETIME(3)) AS due, r.resource_id
FROM `flower_flow` f FORCE INDEX (idx_status_type_due)
LEFT JOIN `flocker_resource` r ON r.resource_id = f.flow_key
WHERE f.`status` = 'SUBMITTED' AND f.flow_type_name = ? AND f.execute_at IS NULL
AND r.lock_id IS NULL
ORDER BY f.flow_key LIMIT ?)
UNION ALL
-- The same for RUNNING Flows, which must have a resource.
(SELECT f.flow_key, f.flow_id, CAST('1000-01-01' AS DATETIME(3)) AS due, r.resource_id
FROM `flower_flow` f FORCE INDEX (idx_status_type_due)
STRAIGHT_JOIN `flocker_resource` r ON r.resource_id = f.flow_key
WHERE f.`status` = 'RUNNING' AND f.flow_type_name = ? AND f.execute_at IS NULL
AND r.lock_id IS NULL
ORDER BY f.flow_key LIMIT ?)
UNION ALL
-- Flows with a due time that has come. RUNNING ones follow in the same way.
(SELECT f.flow_key, f.flow_id, f.execute_at AS due, r.resource_id
FROM `flower_flow` f FORCE INDEX (idx_status_type_due)
LEFT JOIN `flocker_resource` r ON r.resource_id = f.flow_key
WHERE f.`status` = 'SUBMITTED' AND f.flow_type_name = ? AND f.execute_at <= UTC_TIMESTAMP(3)
AND r.lock_id IS NULL
ORDER BY f.execute_at, f.flow_key LIMIT ?)
UNION ALL
...
ORDER BY due, flow_key LIMIT ?;
```

A subsequent page starts after the previous page's last SQL-ordered due time and
key. Shuffling happens in memory. The two conditions on the due time become:

| Part | Condition | Order |
|---|---|---|
| Due at the same time | `f.execute_at = ? AND f.flow_key > ?` | `f.flow_key` |
| Due later | `f.execute_at > ?` | `f.execute_at, f.flow_key` |

If the last candidate had no due time, a third part continues among the others
without one: `f.execute_at IS NULL AND f.flow_key > ?`.

What a page reads doesn't depend on how many Flows wait. It does depend on:

- **Owned Flows.** Running Flows stay in the index with their last due time or
  none, so the RUNNING parts read past the ones executing now. The executors'
  capacity limits their number.
- **Old index entries.** A Flow that changed status leaves its entry behind until
  the server purges it, which it can't while an older transaction is open. With a
  snapshot held across 100,000 changes, a page took about 12 ms on MariaDB rather
  than 1 to 2. Avoid long transactions on this server, such as slow reports.
- **FlowTypes.** Each adds four parts, or six after a Flow without a due time.
  With 50 of them, a page took 24 to 42 ms on MariaDB.

Beyond 2,048 characters, the driver's prepared statement cache leaves the
statement out by default. See "Connections" in the README.

### 3a. Acquire a submitted Flow for the first time · guarded

Bind the candidate's Flow key as the resource ID and the executor's lock ID.

```sql
-- Verify the executor's lock exists and hold a shared lock against deletion.
SELECT lock_id FROM `flocker_lock` WHERE lock_id = ? LOCK IN SHARE MODE;

-- Create the Flow's resource already owned by this executor, at its first generation.
INSERT INTO `flocker_resource` (resource_id, lock_id, ownership_generation) VALUES (?, ?, 1);

-- Lock and load the Flow so the executor can verify the FlowId and that it is still SUBMITTED.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE flow_key = ?
FOR UPDATE;
```

A duplicate resource ID (error 1062) means that another executor acquired the
Flow first: a lost claim, which ends the attempt with rollback after the insert.
A Flow that is missing or final by now also causes rollback, which removes the
new resource. So does a RUNNING one, reported as a failure: its resource is
missing though it has checkpoints.

### 3b. Reacquire a released Flow · guarded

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
-- Lock and load the Flow so the executor can verify the FlowId and that it is not final.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE flow_key = ?
FOR UPDATE;
```

A missing row, mismatched FlowId or final status also causes rollback. The
status is SUBMITTED if the Flow was released before its first checkpoint.
Only a successful commit publishes ownership.

### 4. Save an intermediate checkpoint · guarded

**Why two updates?** The Flow version tells us whether the checkpoint is
current. The lock ID and ownership generation tell us whether this executor
still has the right to save it. Both checks must hold in the same transaction.

Suppose executor A loads version 5, loses membership and has its ownership
released by cleanup. Executor B acquires the Flow. Until B saves, the Flow
is still at version 5, so A's late checkpoint would pass the version check
alone. The first update rejects A's stale ownership token. The second saves
the checkpoint only if the Flow still has the expected version, type and
status. Both updates must affect one row or the transaction rolls back.

**Why increment `fence_count`?** Ownership can change between the check and
commit. On one server, the update locks the resource row until the transaction
ends. On Galera, that lock cannot block cleanup on another member. Incrementing
the counter makes the checkpoint write the same resource row that cleanup
updates. Galera can then detect the conflict at certification and prevent
both concurrent transactions from committing.

```sql
-- Require the exact owner and generation. The increment makes the check a write.
UPDATE `flocker_resource`
SET fence_count = fence_count + 1
WHERE resource_id = ?
AND lock_id = ?
AND ownership_generation = ?;

-- Save the next checkpoint only if the version and type still match and the Flow is not final.
UPDATE `flower_flow`
SET `status` = ?, `version` = `version` + 1, `at` = ?, execute_at = ?, `checkpoint` = ?, failure =
    ?, updated_at = UTC_TIMESTAMP(3)
WHERE flow_key = ?
AND flow_id = ?
AND `version` = ?
AND `status` IN ('SUBMITTED', 'RUNNING')
AND flow_type_name = ?;
```

**Where the key comes from.** The resource's ID is the Flow's key, so the ownership
token has it. The hook refuses a token of another Flow, and the update checks both
the key and the FlowId, so a save cannot fence one Flow and write another.

**If the Flow update matches no row,** the attempt has failed. The store finds out why:

```sql
-- Check that the transaction survived, and undo the fence. Error 1305 means a hidden rollback: retried.
ROLLBACK TO SAVEPOINT flower_tx_guard;

-- Read why the update matched nothing, for the error. The transaction then rolls back whatever this finds.
SELECT flow_key, flow_type_name, `status`, `version`
FROM `flower_flow`
WHERE flow_id = ?;
```

### 5. Finalize an existing Flow · guarded

The client verifies the lock ID and generation from the resource read before
deleting the resource. The final update binds FINISHED or FAILED as the status.

```sql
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

-- Persist FINISHED or FAILED only if the version and type still match and the Flow is not final.
UPDATE `flower_flow`
SET `status` = ?, `version` = `version` + 1, `at` = ?, execute_at = ?, `checkpoint` = ?, failure =
    ?, updated_at = UTC_TIMESTAMP(3)
WHERE flow_key = ?
AND flow_id = ?
AND `version` = ?
AND `status` IN ('SUBMITTED', 'RUNNING')
AND flow_type_name = ?;
```

### 6. Release an unfinished Flow · guarded

The executor calls `release()` with its execution token when it stops running
an unfinished Flow. If the periodic check (13) finds a Flow with no local
reservation, it calls the same method with the token read from the database.
Both triggers run the same transaction.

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

### 11. Delete an expired node · guarded

With no live voters the caller skips the transaction.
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

Lock the executor mapping. If it is absent, skip directly to deleting the
expiry votes and the Ephemra node.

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

```sql
-- Remove the mapping so a second cleanup sees that this instance was handled.
DELETE FROM `cluster_executor_node` WHERE ephemeral_node_id = ?;

-- Delete the executor's lock so future claims cannot use it.
DELETE FROM `flocker_lock` WHERE lock_id = ?;
```

Remove marks in both directions and delete the node,
even if local loss had already removed the executor mapping. All voter steps
share one commit.

```sql
-- Remove votes both by this node and against it.
DELETE FROM `ephemeral_node_mark` WHERE marked_node_id = ? OR marker_node_id = ?;

-- Remove the expired instance in the same transaction as voter cleanup.
DELETE FROM `ephemeral_node` WHERE ephemeral_node_id = ?;
```

### 12. Handle local node loss or shutdown · guarded

On membership loss or normal shutdown, lock the executor mapping. If it is
absent, cleanup is already complete and the transaction has no more work.
The Ephemra node and its expiry votes remain for the voters to delete (11).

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

```sql
-- Remove the mapping so a second cleanup sees that this instance was handled.
DELETE FROM `cluster_executor_node` WHERE ephemeral_node_id = ?;

-- Delete the executor's lock so future claims cannot use it.
DELETE FROM `flocker_lock` WHERE lock_id = ?;
```

### 13. Find Flows owned by this executor but no longer running locally · standalone

The query returns every Flow held by this executor's lock. For each Flow,
the executor checks its in-memory reservations. If it can reserve the Flow
because no local reservation exists, it attempts to release ownership in a
separate transaction (6).

```sql
-- Find this lock's holdings and generations for comparison with local reservations.
SELECT r.resource_id, r.ownership_generation, f.flow_id
FROM `flocker_resource` r
JOIN `flower_flow` f ON f.flow_key = r.resource_id
WHERE r.lock_id = ?;
```

### 14. Retrieve a Flow by ID · standalone

```sql
-- Load the stored state by FlowId even if the Flow has already finished.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE flow_id = ?;
```

### 15. List unfinished Flows · standalone

```sql
-- Return all SUBMITTED and RUNNING records, including owned Flows and those not yet due.
SELECT flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure
FROM `flower_flow`
WHERE `status` IN ('SUBMITTED', 'RUNNING');
```
