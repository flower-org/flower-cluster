# FIX-07: release a Flow with one conditional `UPDATE`

Status: **done, guarded only**; cleared by Codex on MariaDB 11.4.5 and two-member PXC 8.4.13, and benchmarked.

## Decisions (Codex's review)

- Guarded only for now. No configuration option, no autocommit implementation.
- The no-edges precondition is documented, not checked.
- `NOTHING_TO_RELEASE` after a lost acknowledgement is accepted.
- The general `unlockResource` is unchanged.
- `releaseStandalone` takes a `SqlClient`, so autocommit stays possible later. An executor option for it, and the
  validation of the hidden rollback in autocommit, are deferred.

## Before

Operation 6 ([transactions.md](transactions.md#6-release-an-unfinished-flow--guarded)) released an unfinished
Flow's resource with a guarded transaction of eight prepared statements, six reads and two writes: the fence,
`unlockResource`'s locking read of the resource, its two edge reads, the `UPDATE` that clears the lock and advances
the generation, and three reads that reload the resource for a result nobody uses. A zero-row fence failed the
transaction with `OwnershipLostException`, and it rolled back.

Releases are off the main path: a failed resume, an interrupted or shut-down execution, an uncertain acquisition,
or a reservation found missing by operation 13. The saving matters on shutdown with many Flows held, and under
churn.

| | Prepared statements | Round trips, uncached |
|---|---|---|
| Before | 8 | about 22 |
| Guarded FIX-07 | 1 | about 8 (−63.6%) |
| Autocommit, deferred | 1 | about 2 (−90.9%) |

## F-Locker: `releaseStandalone`

```java
public Future<Boolean> releaseStandalone(SqlClient client, long resourceId, long lockId, long ownershipGeneration)
```

```sql
UPDATE {resource}
SET lock_id = NULL, ownership_generation = ownership_generation + 1
WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?
```

- **The `UPDATE` fences as it unlocks**: it matches only the token's lock and generation, and advances the
  generation, so every token of that period of ownership is stale afterwards. `fence_count` isn't incremented.
- **`SqlClient`**: a guarded connection, or the pool for autocommit. It doesn't require a transaction.
- **No parents or children, unchecked**, as for `deleteStandalone`. No foreign key refuses an unlock of a resource
  with edges: releasing a child while its parent is locked would break F-Locker's rule that every descendant of a
  locked resource holds the same lock. `ClusterExecutor` never creates edges for a Flow's resource.
- Zero rows returns `false`, not an exception.

## `ClusterExecutor`

`releaseAttempt` runs `releaseStandalone` in its guarded transaction instead of `fence` and `unlockResource`.
`true` reports `RELEASED`; only `false` reports `NOTHING_TO_RELEASE`. Every failure is retried, up to
`releaseAttempts`: the exceptions that used to mean stale ownership (`OwnershipLostException`,
`NoSuchElementException`) can't come from the `UPDATE`, so one now is unexpected, not nothing to release.
Operation 13 and uncertain acquisitions use the same path. Saves still fence with `fence`.

**A release with nothing to release commits empty.** Before, the zero-row fence threw, and the transaction rolled
back: an `OP_RELEASE` transaction event `ROLLED_BACK`. Now the `UPDATE` matches no row, writes nothing, and the
transaction commits: the event is `COMMITTED`, and the `ClusterObserver.Release` outcome is `NOTHING_TO_RELEASE`,
as before. The benchmark's `tx-*|cluster.release` rows count these as commits.

## Correctness

| Case | Result |
|---|---|
| Released, acknowledgement lost | The retry matches no row: `false`, reported `NOTHING_TO_RELEASE` although this executor released it. Accepted; it was so before too, as an `OwnershipLostException` |
| Reacquired by another executor before a retry | Its lock differs: `false`, untouched |
| Reacquired by this executor before a retry | Its generation differs: `false`, untouched |
| Resource deleted by a final save | No row: `false` |
| A resource with edges | Not supported; documented |

On Galera, a save of the same ownership on another member writes the same row, so one of the two fails
certification. Which wins decides the outcome:

| First to commit | Then |
|---|---|
| An ordinary checkpoint | It fences, keeping the lock and generation: the release, refused, is retried with the same token, matches, and releases |
| The final save | It deleted the resource: the release, retried, finds no row, `NOTHING_TO_RELEASE` |
| The release | The save, refused, can't commit under the ownership the release ended |
| A reacquisition after the release (lost acknowledgement) | The old release's retry has a stale generation: it changes nothing of the new ownership |

## Tests

- **F-Locker (`MySqlFLockerEngineIT.aStandaloneReleaseHoldsOnlyForItsOwnership`):** stale generation, other lock
  and missing resource → `false` with nothing written; a rollback of the caller's transaction restores the lock;
  released, the generation advanced, the same token then `false`; in autocommit through the pool.
- **flower-cluster, scripted (`ReleaseStatementsTest`):** a release is `BEGIN`, the `UPDATE`, `COMMIT`, with the
  token's parameters; zero rows → `NOTHING_TO_RELEASE` in one attempt, the transaction `COMMITTED`; 1213 retried with
  the same token; a `NoSuchElementException` retried, not taken for nothing to release.
- **flower-cluster integration (`ClusterExecutorIT`):** the proxy now tells the save's fence (`FENCE`) from the
  release's `UPDATE` (`RELEASE`).
  - `aReleaseGivenUpIsLeftToTheSweep`: the save's commit is dropped on `FENCE`, and the first release held on
    `RELEASE` until the proxy is armed to drop each of the `releaseAttempts` release commits. The failed
    checkpoint, the exhausted retries and the sweep's recovery are kept.
  - The shutdown retry race (`releaseWithUnknownOutcome`), recovery from an unknown acquisition, and the shutdown
    tests arm or hold on `RELEASE`, and check the generation, or the `ClusterObserver.Release`, where they counted
    `fence_count`.
  - On Galera (`releaseRacingSaveAcrossMembers`): a checkpoint first, the final save first, the release first. The
    reacquisition case is `aRetriedReleaseLeavesANewerAcquisitionAlone`.

## Benchmark (Codex)

`ClusterExecutor.release()` with the shutdown reason: 16 concurrent callers and 16 connections, 1,536 warmup and
4,096 measured releases per run, three matched pairs per database, durable commits on SSD-backed ext4. All 49,152
releases succeeded, with no retries and no wrong ownership generations. FIX-07 won all six pairs.

| Metric | MariaDB before | MariaDB FIX-07 | Change | PXC before | PXC FIX-07 | Change |
|---|---:|---:|---:|---:|---:|---:|
| Releases/s | 270.7 | 563.4 | +108.1% | 216.0 | 437.3 | +102.5% |
| Mean latency | 59.28 ms | 28.33 ms | −52.2% | 73.89 ms | 36.50 ms | −50.6% |
| p95 latency | 96.28 ms | 40.44 ms | −58.0% | 108.03 ms | 45.38 ms | −58.0% |
| p99 latency | 229.16 ms | 78.83 ms | −65.6% | 167.05 ms | 96.09 ms | −42.5% |
| DB CPU/release | 1.596 ms | 0.618 ms | −61.3% | 4.732 ms | 2.713 ms | −42.7% |
| JVM CPU/release | 2.921 ms | 1.647 ms | −43.6% | 2.388 ms | 1.072 ms | −55.1% |

PXC's database CPU includes both members. This isolates releases: shutdown gains depend on how many unfinished Flows
are held, and normal Flow throughput gains little, as releases are rare. Guarded is kept; there's no compelling
reason to pursue autocommit.
