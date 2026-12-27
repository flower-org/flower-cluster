# FIX-08: release a node's holdings with one `UPDATE`

Status: **done**. Design approved by Codex with four findings; validated with three more, corrected, and cleared on
a rerun: 160 of 160 executions, on MariaDB 11.4.5, MySQL 8.4.13, MariaDB Galera 11.4.5 and PXC 8.4.13, statement
cache on and off, with the 70,000-resource tests and the 72 Galera acquisition and save races. The lock-order
deadlock is a separate follow-up.

## Validation findings (Codex)

1,032 of 1,052 integration runs passed, on MariaDB, MySQL, MariaDB Galera and PXC, with the statement cache on and
off. The bulk release worked, the 70,000-resource case included. Three findings, corrected:

1. **A dense lock's cleanup locked unrelated resources.** With the node holding 8,900 of 10,000 resources, all four
   servers planned a scan of the primary key, for the old `SELECT … FOR UPDATE` and the new `UPDATE` alike, and
   InnoDB showed the waits: an acquisition of any resource, existing or new, waited for the cleanup. `releaseAll`
   now forces the index, `UPDATE resource FORCE INDEX (idx_resource_lock) …`; with it, Codex's scratch run let the
   unrelated acquisitions through, and only inserts right next to the lock's index entries waited, as next-key
   locking makes them. So FIX-08 removes a problem the old cleanup had. The resource table must have that index
   under that name, as F-Locker's schema creates it: documented in F-Locker's README and `releaseAll`'s Javadoc.
   The test's pool is six connections, so every probe reaches the database.
2. **The deadlock is real.** Its victim depends on the acquisition. Claiming an existing resource: MariaDB and MySQL
   made the cleanup the victim, its rollback restoring the lock's holding, the acquisition adding another, and the
   retried cleanup releasing both, two where the test expected one, now corrected; both Galera servers made the
   acquisition the victim. Creating a new resource: all four servers made the acquisition the victim. Either way,
   correct. Locking the `lock` row first
   is left to a separate follow-up.
3. **The failed-loss-hook test raced a timeout.** It took the loss hook's proxy down while a statement was held, and
   `FaultProxy.down()` keeps held connections, so it waited out the connection idle timeout. The loss hook's
   COMMIT is now dropped (`DROP_COMMIT` on the release): the `UPDATE` runs, and the server rolls it back as the
   connection closes, which the test then checks.

## Decisions (Codex's review)

| Question | Decision |
|---|---|
| Throughput benchmark | Skipped |
| Released count | Returned by F-Locker; no observer event |
| Deadlock prevention | Characterized first, decided separately |
| Locking the `lock` row first (the join) | Not in FIX-08 |
| Delete-hook version | `flower-cluster-v1`, kept |
| Schema changes | None |

The primary benefit is removing the cleanup's deterministic failure for large ownership sets.

When an executor's node is cleaned up, by its own loss hook (operation 12) or by the voters' delete hook (operation
11), `ClusterExecutor.releaseNode` releases every Flow the node's lock holds, then deletes the node's
`cluster_executor_node` row and its F-Locker lock, all in the hook's guarded transaction.

## Before

`releaseNode` reads the mapping, then calls F-Locker's general `unlockAll(tx, lockId)`, then deletes the mapping and
the lock:

| # | Statement | With holdings | Without |
|---:|---|:---:|:---:|
| 1 | `SELECT lock_id FROM cluster_executor_node WHERE ephemeral_node_id = ? FOR UPDATE` | ✓ | ✓ |
| 2 | `SELECT resource_id FROM resource WHERE lock_id = ? ORDER BY resource_id FOR UPDATE` | ✓ | ✓ |
| 3 | `UPDATE resource SET lock_id = NULL, ownership_generation = ownership_generation + 1 WHERE lock_id = ? AND resource_id IN (…)` | ✓ | |
| 4 | `SELECT resource_id, lock_id, ownership_generation FROM resource WHERE resource_id IN (…) … LOCK IN SHARE MODE` | ✓ | |
| 5 | `SELECT … FROM parenthood WHERE parent_resource_id IN (…) … LOCK IN SHARE MODE` | ✓ | |
| 6 | `SELECT … FROM parenthood WHERE child_resource_id IN (…) … LOCK IN SHARE MODE` | ✓ | |
| 7 | `DELETE FROM cluster_executor_node WHERE ephemeral_node_id = ?` | ✓ | ✓ |
| 8 | `DELETE FROM lock WHERE lock_id = ?` | ✓ | ✓ |

Statements 4–6 build `unlockAll`'s result: the released resources with their edges. `releaseNode` discards it.
Statement 2 exists only to produce the ID list that statements 3–6 bind.

Operation 11 adds the expiry-vote and node deletes after these, in the same transaction; they're unchanged.

## Proposal

A new F-Locker method, `MySqlFLockerEngine.releaseAll(SqlConnection tx, long lockId)`, as listed in the backlog's
F-Locker API table:

```sql
UPDATE resource SET lock_id = NULL, ownership_generation = ownership_generation + 1 WHERE lock_id = ?
```

- It runs in the caller's transaction (`requireTransaction`), like `deleteStandalone`.
- It returns the number of rows released; `0` when the lock held nothing. Not a failure.
- It has no restriction on edges, unlike the standalone methods: like `unlockAll`, it releases whatever the lock
  holds, whatever the hierarchy. Flower's Flows have no edges anyway.
- `unlockAll` stays, unchanged, for other callers.

`releaseNode` calls it in place of `unlockAll`. Statements 2 and 4–6 go: **4 statements per cleanup with holdings,
where there were 8; 4 without, as before.** Plus the guard's 3 round trips, unchanged.

The change is in F-Locker (the method) and flower-cluster (the call). No schema change, no Ephemra change.

### What it gains, honestly

The round trips are small next to recovery time, which detection dominates: heartbeat expiry and the voters'
quorum. A cleanup runs once per lost node. I wouldn't expect a measurable change in recovery time, and propose not
benchmarking throughput for it. What FIX-08 does gain:

1. **No ceiling on holdings.** Statement 3 binds the lock and one placeholder per held resource; MySQL allows at
   most 65,535 a prepared statement. So a node holding more than 65,534 Flows can't be cleaned up at all: every
   attempt fails. One `UPDATE` binds one value. What still bounds a cleanup is its transaction: its size (on Galera,
   its write set) and the hooks' timeouts.
2. **Shorter lock holding.** The mapping row and the released rows are locked for 3 fewer round trips, the window in
   which an acquisition or another executor's claim waits on them.
3. **No gap between reading and releasing.** Today the `UPDATE` releases the IDs statement 2 read. On a single
   server that's safe, because statement 2's next-key locks hold the range (below). On Galera, a row applied from
   another member in between either aborts the cleanup, the applier overriding its locks, or is left out of the
   `UPDATE`, and the lock delete fails on the foreign key (1451). Either way a failed attempt, to retry; which one
   depends on the applier's handling of gap locks, which I haven't verified. One `UPDATE` reads and releases at
   once, so the question goes away.

## Transaction atomicity

Unchanged: the release, the mapping delete and the lock delete commit together, or not at all, in the hook's guarded
transaction; operation 11's vote and node deletes too.

- **The foreign key makes partial cleanup impossible.** `resource.lock_id` references `lock`, so the lock delete
  (statement 8) fails if any row still references it. Whatever the release missed, the transaction fails, not the
  invariant.
- **Hidden rollbacks** are the guard's: a release rolled back unseen fails the savepoint check, and nothing commits.
- **An unknown commit is safe to retry.** A second cleanup finds no mapping and does nothing; or finds it, if the
  first didn't commit, and does it all.
- **Who retries.** Not the loss hook: Ephemra runs it once, best effort, and a failure is logged and not retried
  (`NodeRuntime`). The node's Flows, row and lock then stay until the voters delete the node, whose delete hook does
  the same cleanup; a delete that fails, e.g. on a conflict, is tried again at their next sweep. So a failed loss
  hook delays recovery to the voters' expiry, and never loses it. (The design note said Ephemra retries an aborted
  cleanup: true of the voters' path only.)
- **Rollback** restores every row's `lock_id` and generation: the stale tokens are valid again, correctly, as their
  owner was never released.

## Lock ordering

**On one server (or one Galera member's local transactions).** InnoDB, at the default `REPEATABLE READ`, which
nothing in the project changes:

- The `UPDATE … WHERE lock_id = ?` scans `idx_resource_lock`. Its entries for one `lock_id` are ordered by
  `resource_id`, so it locks the rows in resource ID order, as statement 2's `ORDER BY resource_id FOR UPDATE` did.
  It takes the same next-key locks on the index range, so, like statement 2, it blocks any new row with that
  `lock_id` until the cleanup ends.
- **The plan decided it: so the index is forced.** (As designed, before validation:) Without statement 2's explicit `ORDER BY`, the order and
  extent of the locks are the `UPDATE`'s plan's. If the optimizer scanned the table instead of the index,
  `REPEATABLE READ` would lock every row it scanned: every Flow, for the cleanup's duration. Statement 2 has the same
  exposure. `EXPLAIN` alone wouldn't show the locks: the tests hold a cleanup open, of a lock holding few of 10,000
  resources and of one holding most of them, and run acquisitions by other locks meanwhile. Those away from the
  lock's index entries must go through, and `releaseAll` must block none that `unlockAll` didn't. Inserts right next
  to the lock's entries, by the locks just before and after it, are expected to wait, under next-key locking, with
  either; the tests record what each blocked.
- **The overall order is unchanged:** mapping row, then the held resources, in ID order, then the mapping delete, then
  the lock row. Acquisitions don't touch the mapping.

**A deadlock that exists today and stays.** An acquisition with the node's own lock (`createLockedLeaf` or
`tryLockLeaf`), concurrent with the node's cleanup, would, by InnoDB's order, take a shared lock on the `lock` row
for its foreign key check, then wait for the cleanup's next-key lock to add its index entry. The cleanup, at
statement 8, then wants the `lock` row exclusively: a deadlock. InnoDB aborts one with 1213. Either outcome is
correct: an aborted acquisition finds the lock gone on retry. An aborted cleanup, if the voters', is tried again at
their next sweep, and releases the acquisition's committed row; if the loss hook, it isn't retried, and the voters'
cleanup does it once they delete the node. Only the node's own in-flight acquisitions use its lock,
so it's rare: an acquisition running when the node is lost.

It's characterized at the lock boundary: the cleanup releases, the acquisition is started and seen waiting on a lock
(`INNODB_TRX`), and only then does the cleanup delete the lock. The test records what InnoDB did (a deadlock and its
victim, or the acquisition refused for the lock gone), and asserts that either way nothing stays held by the deleted
lock, a cleanup retried after a deadlock ending it.

It may be avoided without an additional round trip, by locking the `lock` row first, in statement 1 (not
validated):

```sql
SELECT n.lock_id FROM cluster_executor_node n JOIN lock l ON l.lock_id = n.lock_id
WHERE n.ephemeral_node_id = ? FOR UPDATE
```

Acquisitions would then wait at their foreign key check, and find the lock gone after the cleanup commits; any past
their check would commit first and be released. **Not in FIX-08**: decided separately, once the test has characterized the
deadlock.

## Fencing

Unchanged. Every released row's `ownership_generation` goes up by one, as `unlockAll`'s `clearLock` did. A stale
ownership token then fails:

- `fence` in each of the old execution's saves (`OwnershipLostException`), so it stops at its next save;
- `deleteStandalone` (FIX-03) in a final save;
- `releaseStandalone` (FIX-07) in a release: zero rows, nothing to release.

The lock itself is deleted, and lock IDs are auto-increment, never reused: even without the generation, no stale
token could match a later owner.

## Concurrent acquisitions

| Racing the cleanup | On one server | Across Galera members |
|---|---|---|
| The lost node's own acquisition, with its lock | Commits first and is released by the `UPDATE` (a current read); or waits on the next-key lock, then fails its foreign key check (lock gone); or the deadlock above | Certification: the acquisition's write set has the resource and, as a foreign key reference, the `lock` row; the cleanup's deletes the `lock` row. One aborts (1213). The voters' cleanup, retried, sees the applied row and releases it; a loss hook aborted is left to the voters |
| Another executor claiming a Flow the cleanup releases | Waits on the row's lock; finds it free after the cleanup commits, claims it; or claims nothing before (`lock_id IS NULL` fails) | Certification on the resource row: one aborts. A claim matching no row writes nothing, and doesn't conflict |
| Both cleanups of one node: its loss hook and the voters' | Serialized on the mapping row; the second finds none | Certification on the mapping and lock rows: one aborts. If the loss hook, the voters' does it all; if the voters', retried, it finds none |

All as today, with the gap between statements 2 and 3 gone (gain 3).

The existing tests already race the cleanup against acquisitions on two Galera members, both winners, both hooks, all
three kinds of acquisition: the twelve `onGalera…Cleanup…`/`…ReleasedByTheVoters` tests in `ClusterExecutorIT`, and
`anAcquisitionAfterTheCleanupCommittedFindsTheLockGone`. They stay, and must pass unchanged.

## Galera conflicts

- **The write set is the same rows.** The released resources, the mapping, the lock (and, in operation 11, the votes
  and node). Certification conflicts are the same as today's. `SELECT … FOR UPDATE` locks aren't replicated, so
  statement 2 never protected anything across members.
- **A conflict reported late** (to a statement's close, on PXC) is the guard's: caught by the savepoint.
- **Size.** One multi-row `UPDATE` replicates as one write set of n rows, as statement 3 did. Bounded by the node's
  running Flows. `wsrep_max_ws_rows` (default 0, no limit) and `wsrep_max_ws_size` (default 2 GiB) apply as before.
- **Delete-hook version.** The cleanup's effect is identical, so `DELETE_HOOK_VERSION` stays `flower-cluster-v1`. A
  cluster mixing old and new executors during an upgrade is safe: both hooks serialize on the mapping row, and leave
  the same state.

## Tests

F-Locker, `MySqlFLockerEngineIT`:

1. `releaseAllReleasesEverythingALockHoldsAndNothingElse`: a resource with descendants and edges, another lock's,
   and a free one; the lock's three released, a period on, the others and the edges untouched. Then 0, nothing
   written, and the lock deleted in the same transaction.
2. `aRolledBackReleaseAllReleasesNothing`: locks, generations and the owner's token restored.
3. `releaseAllLeavesEveryTokenOfTheLockStale`: `fence`, `deleteStandalone` and `releaseStandalone` all refuse the
   old token.
4. `releaseAllHasNoCeilingOnHowManyALockHolds`: 70,000 resources. `unlockAll` fails and releases nothing;
   `releaseAll` releases all of them, and the lock goes.
5. `aSelectiveReleaseAllBlocksNoUnrelatedAcquisition` and `aDenseReleaseAllBlocksNoUnrelatedAcquisition`, with the
   index forced: a lock
   holding 5, then 8,900, of 10,000 resources, its cleanup held open, by `unlockAll` and by `releaseAll`. Four
   acquisitions by other locks: a free resource's claim and a new resource's, away from the lock's index entries,
   must go through; a new resource's right before and right after them, by the neighbouring locks, recorded.
   `releaseAll` must block none that `unlockAll` didn't. What each blocked is printed, for the review.
6. `anAcquisitionWaitingOnTheCleanupOfItsOwnLock`: the deadlock, characterized at the lock boundary, for a claim and
   for a creation. Prints the outcome.
7. `overloadsRejectAConnectionWithoutATransaction` covers `releaseAll`.

flower-cluster, `ClusterExecutorIT`:

8. `aLossHookReleasesTheNodesFlowsAndLeavesTheVotersOnlyItsRow`: a node lost with a Flow waiting at step a's save,
   its first checkpoint committed. The loss hook, run as Ephemra runs it, releases the Flow and deletes the node's
   row and lock; the node row stays. The stale owner's save is refused (`OwnershipLostException`). The voters delete
   the node, releasing nothing more.
9. `aFailedLossHookLeavesTheNodesFlowsToTheVotersCleanup`: the loss hook's release runs, then its COMMIT is
   dropped, so the server rolls it back; it isn't retried: the Flow, row and lock stay the node's. The voters' delete hook releases them.

   Both then check, as Codex set out: the stale owner commits nothing more; the Flow is resumed from its last
   committed checkpoint (`BEFORE_FLOW`), the committed transitions kept, step a, never checkpointed after, running
   again, step b once; released exactly once; and no resource held by a lock without its executor.
10. `bothCleanupsOfANodeReleaseItOnce`: the two cleanups at once on one server, the first holding its COMMIT, the
    second seen waiting on the mapping row, then finding none.
11. The existing cleanup races on two Galera members, unchanged.

There's no scripted unit test of `releaseNode`'s statements: none existed, and the integration tests cover them.

## Validation

Codex's: MariaDB 11.4.5, MySQL 8.4, MariaDB Galera and PXC 8.4, statement cache on and off; the existing Galera races
unchanged; the new rollback, fencing, bulk-release and concurrent-cleanup tests; the 70,000-resource case and the
locking behaviour. No benchmark.
