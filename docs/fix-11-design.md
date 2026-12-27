# FIX-11: the transaction guard's round trips

Status: **done, option B**; validated by Codex on MariaDB, MySQL, MariaDB Galera 11.4.5 and PXC 8.4.13, with the
statement cache on and off, and benchmarked. The separate baseline is removed.

## Decisions (Codex's review)

- B directly, not A first: A takes on the multi-statement dependency anyway, for a third of the saving.
- The extra unknown-outcome window is accepted: classifying it as unknown is conservative, and callers recover from
  unknown commits already. Database errors and transport failures stay distinct.
- C is deferred: worth reconsidering after B is measured, if implicit-commit failure is demonstrated on both Galera
  implementations. D is rejected for now.

The guard is `GuardedTransactions` in flower-mysql-transactions. Every guarded transaction runs through it: the Flow
store's, Ephemra's, F-Locker's and flower-cluster's.

## Before

A transaction that commits sends six commands around its body, each a round trip:

| # | Command | Sent by | Why |
|---|---|---|---|
| 1 | `SET autocommit = 0` | guard | After a hidden rollback, the body's later statements open a new transaction instead of each committing on its own. That new transaction is rolled back by the guard |
| 2 | `BEGIN` | Vert.x, `conn.begin()` | Starts the transaction and creates the Vert.x `Transaction` object that `tx.transaction() != null` checks rely on |
| 3 | `SAVEPOINT flower_tx_guard` | guard | The marker. A rollback removes it, the hidden one included |
| — | body | caller | |
| 4 | `RELEASE SAVEPOINT flower_tx_guard` | guard | Error 1305 if the transaction rolled back unseen: `HiddenRollbackException`, nothing committed. A rollback after it is reported to the COMMIT, as nothing is sent in between |
| 5 | `COMMIT` | Vert.x, `tx.commit()` | An error means a known rollback. A missing reply is `CommitOutcomeUnknownException` |
| 6 | `SET autocommit = 1` | guard | The connection goes back to a shared pool whose other users (reads, autocommit writes such as FIX-07's `releaseStandalone(pool, ...)`) expect autocommit. Sent only after the transaction ended; otherwise the connection is discarded |

A transaction that fails sends the prologue (1–3), then `ROLLBACK` from Vert.x (`tx.rollback()`), the guard's own
`ROLLBACK` (`confirmedRollback`), and `SET autocommit = 1`: six as well. A body failing with a database error that
doesn't say it rolled back also sends `ROLLBACK TO SAVEPOINT` to check the guard.

Per three-step Flow with FIX-12A and FIX-12C, Codex's count: 34 round trips with a warm cache, 24 of them guard
commands, in four transactions.

## Facts the options rest on

Read in Vert.x 5.2.5 (the vendored `vertx-sql-client`):

- **Multiple statements in one text query.** The MySQL client always advertises `CLIENT_MULTI_STATEMENTS` and
  `CLIENT_MULTI_RESULTS` (`CapabilitiesFlag.CLIENT_SUPPORTED_CAPABILITIES_FLAGS`). `conn.query("A; B; C")` is one
  `COM_QUERY`, one round trip.
- **The first error ends it.** The server stops executing at a failing statement; the statements after it never run.
  Vert.x fails the whole command with that statement's `MySQLException` (`QueryMySQLCommandBase`,
  `MySQLCommand.handleErrorPacketPayload`) and drops the earlier results. **Which statement failed isn't reported.**
  A packed sequence is safe only where every possible failing statement means the same outcome.
- **A Vert.x `Transaction` on MySQL never fails itself.** `TransactionImpl` sends `BEGIN`, and at the end either
  `COMMIT` or `ROLLBACK`; only the PostgreSQL client marks it failed on a statement error (`PgConnectionImpl`). But,
  as Codex's review found, it does more for the connection: it counts the statements executing, and its end waits
  for them, refusing any scheduled after; and `SqlConnectionBase.actualClose` rolls an open transaction back before
  the connection goes back to the pool. B's guarded connection takes those over (below). Outside Vert.x, its one
  consumer is the `tx.transaction() != null` check: `MySqlFLockerEngine.requireTransaction` and two places in
  `MySqlFlowStore` (`getForUpdate`, `saveFirstCheckpoint`). Both modules depend on flower-mysql-transactions already.

## Options

### A. Keep the Vert.x transaction, and pack what's around `BEGIN` (−1 per transaction)

`BEGIN` (Vert.x), then `SET autocommit = 0; SAVEPOINT flower_tx_guard` in one query. Setting autocommit from 1 to 0
inside a transaction doesn't commit it. Everything else is unchanged.

The epilogue can't be packed here: a raw `COMMIT` would leave the Vert.x `Transaction` open, and ending it would cost a
round trip again.

### B. The guard owns the transaction (−3 per commit, −4 per rollback) — **implemented**

No `conn.begin()`. The guard sends:

| Phase | Query | Round trips | If it fails |
|---|---|---:|---|
| Prologue | `SET autocommit = 0; BEGIN; SAVEPOINT flower_tx_guard` | 1 (was 3) | Whatever ran, nothing was written: clean up as below, fail as today |
| Body | unchanged | | |
| Epilogue | `RELEASE SAVEPOINT flower_tx_guard; COMMIT` | 1 (was 2) | A `MySQLException` is either the release's (1305 → `HiddenRollbackException`, or a conflict reported there) or the COMMIT's. **Neither committed** |
| Restore | `SET autocommit = 1` | 1 | As today: discard the connection, keep the commit |
| Cleanup after a failure | `ROLLBACK; SET autocommit = 1` | 1 (was 3) | If `ROLLBACK` fails, the server never runs the `SET`, so autocommit is never restored with work outstanding. If the `SET` fails after a good `ROLLBACK`, the connection is discarded: conservative |

What each guarantee becomes:

- **Hidden-rollback detection.** Unchanged in substance. The savepoint is still set before the body and released
  immediately before the COMMIT, now in the same packet. A rollback the server reports late is reported to the next
  command that has a reply: a query, which the packed prologue and epilogue are. A BF abort pending when the epilogue
  arrives fails its first statement, and the COMMIT never runs.
- **"Nothing between the release and the COMMIT."** It gets stronger: they're one packet, so not even a client-side
  callback runs in between.
- **Unknown commit.** A `MySQLException` from the epilogue is a known rollback, as either statement's error is. A
  missing reply or a broken connection is `CommitOutcomeUnknownException`. **This is the one behaviour that
  changes.** Today a connection lost while the `RELEASE` is in flight is a known failure, because the COMMIT was never
  sent. Packed, it's unknown, because the COMMIT may have run. Callers already recover from unknowns, but they'll see
  a few more: those where the connection broke in that window.
- **Connection reuse.** Unchanged: autocommit is restored only after a confirmed end, otherwise the physical
  connection is closed (`PhysicalConnections`).
- **The failure check** (`ROLLBACK TO SAVEPOINT` after a body's database error) is unchanged.
- **Ownership fencing** is in the bodies' statements, not the guard: unchanged.
- **What the Vert.x transaction did for the connection** is the guarded connection's job, `GuardedConnection`,
  which the body gets in place of the pool's:
  - **Nothing of the body escapes.** It counts the body's statements executing. When the body ends, it refuses any
    the body executes after, and the guard waits for those still executing before its epilogue or cleanup, as Vert.x
    waited before its COMMIT. A late statement can't run after the COMMIT, in the restore's transaction, or on the
    connection once it's back in the pool. A diagnosis (`failAfterCheck`) gets a guarded connection of its own,
    over the same physical one, ended after it: the body's stays ended.
  - **No premature close.** `close()` is refused, and fails the transaction: the guard rolls it back and gives the
    connection back clean, through the same cleanup as any failure. Vert.x rolled back and gave the connection back
    with the guard's statements still to come on it. Ephemra's hook timeout closes the physical connection, as before:
    `PhysicalConnections.close` unwraps the guarded connection.
  - **Every exit cleans up.** The body's failures, a throw or no Future included, its close, the epilogue's errors and
    lost replies all reach `CLEANUP`, or `RESTORE` after a commit, and the connection is given back only if that
    succeeded; otherwise its physical connection is closed.
- **`tx.transaction() != null`** no longer holds inside a guarded transaction. It's replaced by
  `GuardedTransactions.inTransaction(SqlConnection)`: true for a guarded connection while its body runs, and for a
  connection in a Vert.x transaction, so `SqlConnection.begin()` and `Pool.withTransaction` callers keep working; false
  for any other, autocommit off or not. No registry: the state is the guarded connection's own, a new one each
  transaction, so nothing can leak from one to the next. F-Locker's and the store's checks use it.
- **Prepared statements** the body prepares itself run and close through the same gate (a statement's close is how
  Galera's swallowed conflict happens, which the guard's tests reproduce). Their cursors and streams aren't supported;
  nothing uses them.
- **`TransactionRollbackException`** in `isKnownRollback` was only reachable through the Vert.x transaction. It can
  stay for callers outside the guard.

### C. Also restore autocommit in the epilogue (−4 per commit) — not proposed

`RELEASE SAVEPOINT flower_tx_guard; COMMIT; SET autocommit = 1` is unsafe, because Vert.x doesn't say which
statement failed. A failure of the `SET` after a successful COMMIT would read as a known rollback: a committed
transaction reported as not committed, which callers would act on.

A variant without that ambiguity: `RELEASE SAVEPOINT flower_tx_guard; SET autocommit = 1`. Turning autocommit on
commits the open transaction, so the `SET` is the commit. Whether a failed implicit commit, a certification failure
on Galera above all, reports its error to the `SET`, and leaves autocommit off, isn't established on MariaDB Galera
or PXC. It would need the hidden-rollback harness on both before it could be considered. The extra saving is one round
trip per transaction.

### D. A pool with autocommit off (−4 per transaction) — not proposed

With connections that keep autocommit off for their lifetime, set on connect, the restore disappears: two round
trips per transaction. But every module would need a separate pool for guarded transactions, and any autocommit
read through it would hold a snapshot open indefinitely. That's too invasive for the saving over B.

## Savings

Per guarded transaction, and per three-step Flow (four guarded transactions, 34 round trips warm; 44 uncached):

| | Guard round trips, commit | Guard round trips, rollback | Per Flow, warm | Change | Per Flow, uncached | Change |
|---|---:|---:|---:|---:|---:|---:|
| Today | 6 | 6 | 34 | | 44 | |
| A | 5 | 5 | 30 | −11.8% | 40 | −9.1% |
| **B** | **3** | **2** | **22** | **−35.3%** | **32** | **−27.3%** |
| C, if validated | 2 | 2 | 18 | −47.1% | 28 | −36.4% |

These are round trips, not throughput: Codex's benchmark decides. The rollback column matters for losing
acquisitions and refused saves, which B takes from six guard round trips to two. Server-side, B sends the same
statements as today, minus the second `ROLLBACK`.

## Risks of B

- **Multi-statement support in front of the database.** A proxy (ProxySQL, MaxScale, a load balancer) must pass
  multi-statement queries. ProxySQL does, but disables multiplexing for that connection. That's a deployment note;
  `CLIENT_MULTI_STATEMENTS` can't be turned off on a pool used by the guard.
- **Packed text queries can't be prepared.** They're constant text: no parameters, so no injection surface.
- **Tests that count statements change.** `ScriptedDatabase` in flower-cluster (`ReleaseStatementsTest`,
  `FirstCheckpointStatementsTest` and others) and the guard's own unit tests match `BEGIN`, `COMMIT` and `ROLLBACK` as
  separate statements. `FaultProxy` finds a transaction's COMMIT as its own command; it must also find it at the end of
  the packed epilogue, for `DROP_COMMIT`, `LOSE_COMMIT_REPLY`, `holdCommit` and the hidden rollback it injects.
- **The commit timing in `TransactionEvent`** already covers release and COMMIT together; unchanged.

## Review findings, and how B meets them

1. **The Vert.x transaction's bookkeeping.** `GuardedConnection`, above. Tests: `nothingTheBodyExecutesAfterItEndsRuns`,
   `aStatementStillExecutingWhenTheBodyEndsIsWaitedFor`, `aBodyThatClosesItsConnectionIsRolledBack` (unit), and
   `aBodyClosingItsConnectionCommitsNothingAndLeavesItClean` (integration: uncommitted writes, then a close; nothing
   committed, the same connection reused with autocommit).
2. **`FaultProxy` and several replies.** It now tracks, rejects and logs each statement of a query. On a COMMIT
   packed after other statements:
   - `LOSE_COMMIT_REPLY` passes their replies on, then loses the COMMIT's;
   - `DROP_COMMIT` drops the whole query;
   - the new `CUT_BEFORE_COMMIT` forwards only the statements before the COMMIT, passes their replies on, marked as
     if more followed, and cuts: the release acknowledged, the COMMIT never run;
   - `SILENT_ROLLBACK` replaces the COMMIT within its query;
   - a rejected statement ends its query, what follows it not forwarded, as the server wouldn't run it.

   Each has a `FaultProxyTest`. Codex's six failure points, each with the persisted state checked independently:

   | Failure point | Outcome | Test |
   |---|---|---|
   | Epilogue dropped before forwarding | Unknown; nothing committed | `anEpilogueCutBeforeItsCommitRanIsUnknownAndCommitsNothing` (`DROP_COMMIT`) |
   | Lost after the release's acknowledgement | Unknown; nothing committed | the same (`CUT_BEFORE_COMMIT`) |
   | COMMIT succeeds, its acknowledgement lost | Unknown; committed | `aLostCommitReplyIsAnUnknownOutcome` |
   | The release fails with 1305 | Hidden rollback; nothing committed | `theGuardFailsATransactionRolledBackUnseenAndCommitsNothingOfIt` |
   | A certification failure reported to the epilogue | Known failure; the winner's value | `onGaleraAConflictReportedToTheEpilogueIsAKnownFailure` |
   | The restore fails after an acknowledged COMMIT | Committed; connection discarded | `aRestoreThatFailsDiscardsTheConnectionAndKeepsTheCommit` |

   Unit tests cover the same points against a fake server, which answers each statement of a query in turn.
3. **Transaction membership.** No identity set: the guarded connection's own state, above. Tests:
   `repeatedFailuresLeaveNothingBehind` (unit) and `repeatedFailuresLeaveTheConnectionClean` (integration): failures
   of every kind, twenty to forty in a row on one connection, then a commit; each connection given back, never
   discarded, no body's connection still in a transaction, only the last transaction committed.
   `anUnguardedConnectionIsntInATransaction` and its integration twin check that a connection with autocommit off
   isn't.
4. **Several statements a query.** Documented as a deployment requirement in flower-mysql-transactions' README.
   `withoutSeveralStatementsAQueryTheBodyNeverRunsAndTheConnectionIsDiscarded` turns them off on the pool's connection:
   the prologue fails, the body never runs, the cleanup fails too, so the connection is discarded, and the pool's next
   is a new one with autocommit. `aPrologueThatFailsNeverRunsTheBody` refuses each prologue statement in turn.

## Validation findings

Codex's validation: 946 of 950 integration runs passed, across MariaDB, MySQL, MariaDB Galera and PXC, with the
statement cache on and off. Three findings, fixed, and cleared on a rerun on MariaDB Galera and PXC, cache on and
off: 118 of 118.

1. **A statement throwing an `Error` synchronously hung the transaction.** The guarded connection caught only a
   `RuntimeException`, so an `AssertionError` left its statement counted as executing, and the guard waited for it
   forever: no rollback, the connection never given back. It catches any `Throwable` now, as the guard's own `call`
   does. `GuardedConnectionTest` throws one through the whole guard.
2. **A diagnosis reopened the body's connection.** A query the body had created, and kept, ran during the
   diagnosis. The diagnosis now gets a guarded connection of its own over the same physical one; the body's stays
   ended for good. `aQueryTheBodyKeptCantRunInTheDiagnosis`.
3. **MariaDB Galera doesn't swallow the conflict.** The four failing runs, twice: MariaDB Galera 11.4.5 keeps a
   conflict reported to a statement's close, and fails the next command that has a reply with it. Only PXC loses it.
   They failed with the separate guard too, and nothing of the loser's committed in any of them. The four tests now
   check whichever behaviour the member's server has, PXC's swallowing explicitly.

## Benchmark

Codex's matched pairs, packed against the separate baseline: packed won 10 of 12. Throughput, Transitions a second:

| Database | Workload | Separate | Packed | Gain |
|---|---|---:|---:|---:|
| MariaDB | Normal | 280.7 | 302.3 | +7.7% |
| MariaDB | Contended | 240.0 | 269.4 | +12.3% |
| PXC | Normal | 186.9 | 220.1 | +17.8% |
| PXC | Contended | 169.6 | 205.5 | +21.1% |

Database CPU a Flow fell in every case, and connection checkout waits by 15–30%. PXC's gains are inflated: two of
the separate runs lost cluster members, four times, and the packed runs never did. Without those two pairs, PXC
normal is −1.6%, inconclusive, and contended +6.1%. Correctness: 48,000 Flows finished, no step repeated, no unknown
outcome.

**Discards after a cleanup's 1213.** Packed, on PXC, 94 connections were discarded (9 normal, 85 contended), none
separately: each after its cleanup failed with 1213. A conflict that rolls the transaction back while the body is
failing for another reason is reported to the next statement, the cleanup's `ROLLBACK`, and a failed statement ends
the query: `SET autocommit = 1` never ran, and the guard discarded a connection that was fine. The separate guard
never saw it, as its first `ROLLBACK`, the driver's, took the error, which it ignored, and its own confirmed the
rollback. Fixed the same way: a cleanup the server refuses is sent once more, a lost one isn't, and two refusals
discard. `aCleanupRefusedOnceIsSentAgainAndTheConnectionKept`, `aCleanupLostWithItsConnectionIsntSentAgain`, and
`onGaleraAConflictReportedToTheCleanupKeepsTheConnection`.

**Rerun, on PXC 8.4.13**, three pairs of each workload, no membership lost:

| Workload | Discards before the fix | After |
|---|---:|---:|
| Normal | 9 / 8,511 | 0 / 8,436 |
| Contended | 85 / 15,335 | 0 / 15,083 |

| Workload | Separate T/s, mean | Packed T/s, mean | Change |
|---|---:|---:|---:|
| Normal | 182.9 | 177.2 | −3.1% |
| Contended | 143.4 | 162.5 | +13.3% |

Contended, packed won all three pairs (+7.6% to +18.4%), with checkout waits down 16% (acquisition) and 23% (save).
Normal is inconclusive: packed won two of three by about 13%, and lost the first by 27% to a commit latency spike
not explained. Database and JVM CPU a Flow fell in both. 24,000 Flows finished, no step repeated, no unknown
outcome.

## The baseline, removed

Until FIX-11 was final, `FLOWER_TRANSACTION_GUARD=separate` ran the guard before it, its code unchanged: each
statement its own query, the transaction Vert.x's, bodies on the pool's connection. Removed with its code once the
benchmarks below cleared B.

## Scripted tests

The unit-test fakes (flower-cluster's and flower-persistence-mysql's `ScriptedDatabase`, `AcquisitionTest`'s) record
each statement of a packed query on their own, so the statement sequences tests assert are what they were. The one
difference: a rollback is one `ROLLBACK` where it was two, Vert.x's and the guard's confirmation.
