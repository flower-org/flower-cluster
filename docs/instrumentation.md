# Instrumentation design

Status: architecture approved by Codex, revised with its review. No code yet.

## Why

The membership losses in [the benchmark](benchmark.md) took two rounds of temporary builds to explain: heartbeats
were waiting for pooled connections, not for rows. A production cluster would have shown only replayed Flows and
lost nodes. Each module should report what it does, how long it waits and why it fails, permanently, so that the
next problem of this kind is visible from the outside.

## Goals

- **Explain membership.** Why each node was lost; each heartbeat's scheduling delay, connection checkout and query
  time; abandoned and withheld heartbeats and what eventually became of them; how close a node came to its loss
  deadline; what each voter saw change in the membership.
- **Explain Flow work.** Writes, acquisitions and releases: their outcomes, attempts, retries by reason and
  latencies.
- **Explain transactions.** For every guarded transaction attempt: connection checkout, body, COMMIT, cleanup, the
  outcome, and what became of the connection.
- **No metrics library.** The modules depend on none. An application maps the events to whatever it uses:
  Micrometer, OpenTelemetry, logs, or the benchmark's report.
- **Free when unused.** With no observer configured, behaviour stays as it is today, with no attempt state, clock
  reads or events.

Not goals: tracing across processes, a metrics registry of our own, dashboards, or alert rules. The design should
make each of them straightforward to add on top.

What observers can't do: establish what committed. A COMMIT whose acknowledgement was lost is reported as an
unknown outcome; whether it committed is in the database only. Counts that must be exact, like the benchmark's
committed Transitions, keep coming from the database, with observer counts as a cross-check.

## Shape

Each module gets an **observer**: a Java interface with one default no-op method per kind of event, each taking an
immutable record. Default methods let an observer implement only what it uses. Modules that already poll state
(Ephemra's `AbandonedOperations` and `SweepHealth`) keep it, and flower-cluster adds one polled snapshot for gauges.

Events are for counters and histograms; snapshots are for gauges. An adapter needs both.

| Module | Observer | Configured on |
| --- | --- | --- |
| flower-mysql-transactions | `TransactionObserver` | each `GuardedTransactions.run` call site, through its module |
| Ephemra | `EphemraObserver` | `Ephemra.NodeBuilder.observer(...)` |
| Ephemra's MySQL store | `EphemraStoreObserver` | `MySqlEphemraStore`'s constructor |
| flower-persistence-mysql | `FlowStoreObserver` | `MySqlFlowStore`'s constructor |
| flower-cluster | `ClusterObserver` | `ClusterExecutor.Builder`, which passes the others on |

F-Locker gets no observer of its own: its operations run inside its callers' transactions, which report them. Its
pool methods use `GuardedTransactions`, so a `TransactionObserver` covers them.

### Counting rule

Two levels, never mixed:

- **Attempts.** One `TransactionEvent` per physical transaction attempt, retried or not.
- **Logical operations.** One event per write, acquisition or release, emitted once, with its **final** outcome,
  its total attempts, its total latency (backoff included), and its retries by reason.

No event reports an intermediate state as an outcome: a retried conflict is a count in its operation's
`retries`, and an attempt's `TransactionEvent`, never an outcome of the operation.

Retry reasons say only what the client can establish. MySQL error 1213 is an InnoDB deadlock or, on Galera, a
certification conflict, and the error alone doesn't tell which: it's `DEADLOCK_OR_CERTIFICATION`, unless the
cause is established independently.

### Rules for every observer

- **Synchronous, so it must be quick.** Methods are called on whatever thread completed the work: a Flower thread,
  a Vert.x event loop or the executor's timer, and that thread waits for them. A slow or blocking adapter delays
  the work it reports, heartbeats included. Adapters must return quickly and hand anything slow, such as writing
  to a file, to an executor of their own.
- **Contained.** An exception from an observer is caught and logged, at most once a minute per observer method, and
  changes no outcome. An observer can't fail a transaction, a heartbeat or a Flow.
- **Never inside a commit.** No callback runs between a transaction's `RELEASE SAVEPOINT` and its `COMMIT`, nor
  while its outcome is still undecided: a transaction's event is emitted once its connection's disposition is
  known.
- **No re-entry.** Observers mustn't call back into the module that called them.
- **Low-cardinality labels.** Events carry enums for labels, and also ids (node ids, Flow ids) for logs. Adapters
  mustn't use ids as metric labels.
- **Monotonic time.** Durations come from a monotonic clock, as `Duration`s: Ephemra's injected one where it has
  one, so its deterministic simulation tests stay deterministic; `System.nanoTime()` elsewhere.
- **Ordering.** Events are emitted after their outcome is known, in completion order. Only Ephemra's lifecycle
  events (established, then lost) have a guaranteed order for one node.
- **Compatibility.** Event records may gain components in minor releases. That's compatible for adapters that read
  them through their accessors, which is all an observer needs; it breaks code that constructs the records, or
  deconstructs them with record patterns. Applications shouldn't do either, except in tests.

### Default logging

Independent of observers, rate-limited per kind of event: a `WARNING` for an unexpected membership loss (any
reason but `CLOSED`), a COMMIT with an unknown outcome, and a connection that couldn't be disposed of
(`DISCARD_FAILED`). Some of these are logged today; the design makes it consistent.

## flower-mysql-transactions: `TransactionObserver`

```java
public interface TransactionObserver {
  default void onTransaction(TransactionEvent event) {}

  TransactionObserver NONE = new TransactionObserver() {};
}

public record TransactionEvent(
    String operation,               // the caller's label, from a small fixed set: "store.save", "cluster.acquire"
    Outcome outcome,                // the transaction's
    Duration checkout,              // waiting for a pooled connection
    Duration body,                  // checkout to the end of the caller's statements: session setup included
    Duration commit,                // RELEASE SAVEPOINT and COMMIT; zero if it never got there
    @Nullable Throwable failure,    // the transaction's
    ConnectionDisposition connection,
    Duration cleanup,               // the ROLLBACK if any, restoring autocommit, and the disposal
    @Nullable Throwable cleanupFailure,   // why the session couldn't be cleaned up
    @Nullable Throwable disposalFailure) {  // why giving back or discarding failed; apart, as some exceptions,
                                            // e.g. Vert.x's MySQLException, don't keep suppressed ones

  public enum Outcome {
    COMMITTED,
    ROLLED_BACK,                    // the body failed, or a known rollback (deadlock, certification failure)
    HIDDEN_ROLLBACK,                // HiddenRollbackException: the savepoint was gone at commit
    OUTCOME_UNKNOWN,                // CommitOutcomeUnknownException: it may have committed
    NOT_STARTED                     // no connection, or the session couldn't be set up
  }

  public enum ConnectionDisposition {
    NOT_ACQUIRED,                   // checkout failed
    RETURNED,                       // cleaned up, and given back to the pool
    RETURN_FAILED,                  // cleaned up, but giving it back failed, e.g. it had closed meanwhile
    DISCARDED,                      // cleanup failed: its physical connection closed, the server rolls back
    DISCARD_FAILED                  // the close couldn't be confirmed: kept out of the pool until it closes
  }
}
```

The transaction's outcome and its connection's disposition are independent. An acknowledged COMMIT followed by a
failed autocommit restore and a failed physical close is `COMMITTED` with `DISCARD_FAILED`: the work is durable,
and a connection is stuck outside the pool. That's the case operators most need to tell apart from a failure.

`GuardedTransactions.run` gains overloads taking an operation label and an observer. It already checks out its
connection explicitly (`pool.getConnection()`), so checkout time costs one clock read. Each module passes its own
observer and labels; the labels are constants, documented per module:

| Module | Constant | Label | Transaction |
|---|---|---|---|
| flower-cluster | `ClusterExecutor.OP_ACQUIRE` | `cluster.acquire` | acquiring a Flow to resume it |
| flower-cluster | `ClusterExecutor.OP_RELEASE` | `cluster.release` | releasing a Flow |
| flower-persistence-mysql | `MySqlFlowStore.OP_SAVE` | `store.save` | a write, a Flow's create included; not a submission, which has no transaction |
| Ephemra | `MySqlEphemraStore.OP_INSERT_NODE` | `ephemra.insertNode` | a node's insert, with its hook |
| Ephemra | `MySqlEphemraStore.OP_DELETE_NODE` | `ephemra.deleteNode` | an expired node's delete, with its hook |
| Ephemra | `MySqlEphemraStore.OP_LOSS_HOOK` | `ephemra.lossHook` | a loss hook |
| F-Locker | `MySqlFLockerEngine.OP_*` | `flocker.<method>` | each pool method, e.g. `flocker.lockResource` |

Heartbeats, snapshots and marks are single autocommitted statements, not transactions: step 2's
`EphemraStoreObserver` reports them. `ClusterExecutor.Builder.transactionObserver(...)` passes one observer to the
executor and all three stores.

The guard's regression suite (hidden rollbacks, failed rollbacks, failed restores, failed discards, lost commit
replies) becomes the instrumentation's test suite too: each case asserts its event, and that the guard's behaviour
and wire order are unchanged with an observer, including one that throws.

## Ephemra: `EphemraObserver`

The existing `EphemeralNodeListener` stays the API for logic tied to a node: it may wrap up, and Ephemra waits for
it. `EphemraObserver` is for reporting. Implemented as below, with the records nested in the interface
(`EphemraObserver.Heartbeat`, ...), so they don't crowd Ephemra's package.

```java
public interface EphemraObserver {
  // The node's own lifecycle
  default void onEstablishAttempt(EstablishAttempt event) {}
  default void onEstablished(String nodeId) {}
  default void onLost(Lost event) {}

  // Heartbeats
  default void onHeartbeat(Heartbeat event) {}
  default void onAbandonedHeartbeatCompleted(AbandonedHeartbeatCompleted event) {}
  default void onHeartbeatWithheld(HeartbeatWithheld event) {}

  // Voting
  default void onSweepTick(SweepTick event) {}
  default void onMembershipChange(MembershipChange event) {}

  // Anomalies, as onAnomaly reports them today: invariant violations only
  default void onAnomaly(Anomaly anomaly) {}
}

public record EstablishAttempt(
    String nodeId,                  // new with each attempt
    Outcome outcome,                // ESTABLISHED, FAILED, WITHHELD, TIMED_OUT, PROCESSED_LATE, CLOSED
    Duration latency,               // sent to completion (to the decision if it didn't complete); zero if withheld
    @Nullable Throwable failure) {}

public record Lost(
    String nodeId,
    LossReason reason,
    Duration sinceLastSuccessfulHeartbeat) {}

/** The runtime's decision about one heartbeat attempt: one event per attempt. */
public record Heartbeat(
    String nodeId,
    Decision decision,
    Duration schedulingDelay,       // due to actually sent: the timer's and the Flow's lateness
    Duration validityAtSend,        // time left before the local loss deadline when the attempt was sent
    Duration validityAtDecision,    // time left before that same deadline when the decision was made;
                                    // negative if the deadline had passed
    Duration latency,               // sent to completion; to the decision if it didn't complete (ABANDONED, CLOSED)
    @Nullable Throwable failure) {

  public enum Decision {
    SUCCEEDED,
    SUCCEEDED_PROCESSED_LATE,       // updated the row, but handled after the deadline: it doesn't renew the node.
                                    // latency > validityAtSend: it completed after the deadline; otherwise it
                                    // was handled late, e.g. after a JVM pause
    NOT_FOUND,                      // matched no row: voters deleted the instance
    FAILED,
    ABANDONED,                      // the wait timed out; the database operation goes on: see below
    CLOSED                          // close requested while in flight; abandoned, as ABANDONED
  }
}

/** What finally became of an abandoned attempt's database operation: one event per abandoned attempt. */
public record AbandonedHeartbeatCompleted(
    String nodeId,
    boolean succeeded,              // the statement ran, whether or not it matched the node's row
    Matched matched,                // MATCHED: it updated the node's row; UNMATCHED: it ran, matching no row;
                                    // UNAVAILABLE: it failed, so no row count (or made with the old constructor)
    boolean renewed,                // it renewed the instance locally, from its send: MATCHED, abandoned (not
                                    // closed), and handled while the instance was current and within its deadline
                                    // as it stood then
    boolean completedAfterDeadline, // the database result arrived after the local loss deadline that stood at send
    Duration sinceSent,
    @Nullable Throwable failure) {}

public record HeartbeatWithheld(String nodeId, int outstandingAbandoned) {}

public record SweepTick(
    String voterNodeId,
    boolean completed,              // as SweepHealth defines it
    Duration snapshotLatency,
    int liveNodes,                  // the nodes in the snapshot, the voter's own included
    int stalledNodes,               // nodes whose heartbeat version this voter has seen unchanged for longer than
                                    // H + T, the most a healthy node's can look unchanged between two reads
    Duration longestStall,          // the worst stall this voter saw: the earliest warning of a node in trouble
    int marksWritten,
    int deletes) {}

public record MembershipChange(
    String voterNodeId,
    String nodeId,
    String ownerEntityId,
    Kind kind) {                    // APPEARED, MARKED, DELETED_BY_ME, DISAPPEARED (deleted by another, or closed)
}
```

**Counting attempts.** `onHeartbeat` is the runtime's decision, one per attempt: count attempts from it alone. A
withheld heartbeat was never sent: it's `onHeartbeatWithheld`, not an attempt. An
`ABANDONED` attempt's database operation isn't cancelled, and can still succeed or fail:
`onAbandonedHeartbeatCompleted` reports that, at most once for that attempt, as a separate metric of eventual
outcomes. Such an attempt produces two events, so the two mustn't be added up; and one whose operation hangs for
good produces no second event at all. Whether it updated the node's row is `matched`, not `succeeded`: a statement that
ran may have matched no row. `MATCHED` is about the database only; `renewed` says whether it also renewed the
instance locally. A `MATCHED` completion handled after the deadline, or once the instance was lost, renews nothing:
expiry is final.

The two flags measure against different deadlines. `completedAfterDeadline` uses the deadline that stood when the
attempt was sent; `renewed` uses the one standing when its result is handled, which an earlier attempt's late
success may have moved meanwhile. So an attempt can be both: e.g. a heartbeat abandoned at `H` updates the row
shortly before the deadline and renews the instance, while its retry, sent before that and slow too, completes past
the deadline it was sent under, yet within the renewed one.

**Late, two ways.** `SUCCEEDED_PROCESSED_LATE` is a success handled after the deadline. Its `latency`, measured to
the operation's completion, tells why: no more than `validityAtSend`, the result arrived in time and the process was
slow, e.g. a JVM pause; more, the operation itself finished late. `completedAfterDeadline` is an abandoned database
operation that itself finished after the deadline: the database or the pool was slow. Completion times are recorded
when each operation completes, not when the node gets round to handling it, and only while there's an observer.
Both are normal diagnostic events, the expected consequence of abandoning asynchronous work; neither is an anomaly.

**How close the node came.** Both validities are measured against the deadline that stood when the attempt was
sent, never one the attempt itself renewed. `validityAtSend` is the scheduling headroom: how much time the attempt
had. `validityAtDecision` is how close the node came to expiring: with 4 s left at send and a 3.9 s round trip, it's
100 ms, while `validityAtSend` still says 4 s. A node whose `validityAtDecision` keeps shrinking is about to give
itself up, seconds before it does.

**Why a node was lost.** `Lost` gives the reason, and how long the node went without a successful heartbeat. That
alone can't tell a slow database from a frozen process. Together with the heartbeats' scheduling delay (the
process), checkout (the pool) and query time (the database), it can.

**Membership changes** are what one voter saw, from its snapshots. Two voters report the same change twice; an
adapter counts deletions from `DELETED_BY_ME` only.

### Ephemra's MySQL store: `EphemraStoreObserver`

Ephemra's core times a heartbeat as a whole. The checkout is MySQL-specific, so the MySQL store reports it:

```java
public interface EphemraStoreObserver {
  default void onStatement(StoreStatement event) {}
}

public record StoreStatement(
    Operation operation,            // HEARTBEAT, SNAPSHOT, MARK: the store's single statements
    PoolRole pool,                  // HEARTBEAT or SWEEP: which of the store's pools it used
    Duration checkout,
    Duration query,
    boolean succeeded,
    @Nullable Throwable failure) {}
```

The heartbeat, the snapshot read and the mark write ran through `pool.preparedQuery(...)`, which hides the
checkout. Each now checks out a connection explicitly, runs its statement and gives the connection back: the same
work, with the checkout measurable, and nothing different on the database. A mark's conflict is reported as the
statement's failure; the store still turns it into "not written".

Insert, delete and loss-hook transactions go through `GuardedTransactions`, so they report through the
`TransactionObserver` the store takes alongside, not as statements: their checkout is in their `TransactionEvent`.
`fence` runs in its caller's transaction, which reports it.

## flower-persistence-mysql: `FlowStoreObserver`

```java
public interface FlowStoreObserver {
  default void onWrite(FlowWriteEvent event) {}

  FlowStoreObserver NONE = new FlowStoreObserver() {};
}

/** One logical write, once, with its final outcome. */
public record FlowWriteEvent(
    String flowTypeName,            // a label: FlowTypes are few
    String flowId,                  // for logs only
    HookedWrite.Kind kind,          // SUBMIT, CREATE, UPDATE, FINAL: SUBMIT is a submission, which no hook sees
    @Nullable Checkpoint checkpoint, // the checkpoint saved; null for a fail, which keeps none
    boolean mergedTransition,       // a final save made in place of the last step's (mergeLastStepSave)
    FlowStatus resultingStatus,     // RUNNING, FINISHED, FAILED: what the record says if it committed
    Outcome outcome,
    int attempts,                   // zero if INVALID
    Map<RetryReason, Integer> retries,  // retried attempts only, by reason; empty if none
    Duration latency,               // the call to the outcome, all attempts and backoffs included
    @Nullable Throwable failure) {

  public enum Outcome {
    COMMITTED,
    CONFLICT,                       // refused by the record: stale version, final, already stored, not stored
    REFUSED_BY_HOOK,                // the hook's inTransaction failed, and FlowStoreHook.refused calls that a
                                    // refusal: in the cluster, ownership lost
    RETRIES_EXHAUSTED,              // the last attempt rolled back for a retried reason; attempts ran out
    OUTCOME_UNKNOWN,                // CommitOutcomeUnknownException; never retried
    INVALID,                        // refused before any attempt
    FAILED                          // anything else
  }

  public enum RetryReason {
    DEADLOCK_OR_CERTIFICATION,      // 1213
    SNAPSHOT_CONFLICT,              // MariaDB's 1020, with innodb_snapshot_isolation
    HIDDEN_ROLLBACK                 // a savepoint gone: rolled back without the database reporting it
  }
}
```

The store can't tell an ownership loss from another failure of its hook: F-Locker isn't its dependency. The hook
says which failures are its refusals (`FlowStoreHook.refused`, false by default); flower-cluster's store hook
recognizes its ownership refusals: see below.

A rollback that ends the write, because its attempts ran out, isn't counted in `retries`: `attempts` is always one
more than the retries' sum, except for `INVALID`, with none.

The event names the **checkpoint** written, rather than classifying it. Three checkpoints carry a Transition
(`AFTER_TRANSIT`, `AFTER_STEP_ITERATION`, `AFTER_STEP`; see `Checkpoint.hasTransition()`): an application enabling
all three persists one Transition up to three times. Counting decisions is the consumer's call, from its own
checkpoint configuration. The benchmark, with its configuration, counts one Transition per committed write with
`event.hasTransition()`, which includes the last step's when `mergeLastStepSave` merged it into the final save
(`checkpoint.hasTransition()` misses it), and keeps the database's version count as the reference.

Each attempt is also a `TransactionEvent`, labelled `store.save`.

## flower-cluster: `ClusterObserver` and `health()`

```java
public interface ClusterObserver {
  default void onPickUpRound(PickUpRound event) {}
  default void onCandidatesRead(CandidatesRead event) {}
  default void onAcquisition(Acquisition event) {}
  default void onRelease(Release event) {}
  default void onOwnershipLost(OwnershipLost event) {}   // a stale write refused: the Flow was taken away
  default void onShutdownPhase(ShutdownPhase event) {}
  default void onPickUpSignal(PickUpSignal event) {}     // adaptive pick-up only
  default void onPickUpBatch(PickUpBatch event) {}       // adaptive pick-up only
  default void onPickUpBackoff(PickUpBackoff event) {}   // adaptive pick-up only: REL-01 failure backoff

  ClusterObserver NONE = new ClusterObserver() {};

  record PickUpRound(
      Duration duration,              // until its acquisitions all ended
      boolean requested,              // requestPickUp() was called for it, however often; else the poll's alone
      int candidatesRead,             // one read again counts each time
      int reserved,
      int acquired,
      int peakAcquiring,              // the most outstanding at once: at most maxConcurrentAcquisitions, if set
      boolean capacityFull,           // stopped, or never started, at maxRunning: then nothing was read
      @Nullable Throwable failure) {} // reading candidates failed

  /** One candidate query: a page read, for the first time or again. */
  record CandidatesRead(
      Kind kind,                      // FIRST, NEXT, REFRESH or UNKNOWN for the old constructor
      Duration latency,               // the wait for a connection included
      int candidates,                 // returned; zero if it failed
      @Nullable Throwable failure) {}

  /** One acquisition by pick-up, once: one transaction, never retried. */
  record Acquisition(
      String flowId,
      Outcome outcome,                // ACQUIRED, TAKEN_BY_ANOTHER, NOT_RUNNING, LOCK_GONE, CONFLICT,
                                      // OUTCOME_UNKNOWN, FAILED (connection failures, unexpected database errors)
      Duration latency,               // reserved to the outcome
      @Nullable Throwable failure,
      boolean firstCheckpoint,        // its transaction wrote the BEFORE_FLOW checkpoint
      @Nullable FailureClass failureClass) {}  // FAILED only: INFRASTRUCTURE (server error, closed connection,
                                      // I/O), INVALID_RECORD (InvalidFlowRecordException: the stored record can't
                                      // be used), UNCLASSIFIED (anything else, e.g. a pool timeout). By type only

  /** One release, once, with its final outcome. */
  record Release(
      String flowId,
      Reason reason,                  // EXECUTION_ENDED, RESUME_FAILED, SHUTDOWN, SWEEP, UNKNOWN_OUTCOME_RECOVERY
      Outcome outcome,                // RELEASED, NOTHING_TO_RELEASE, GAVE_UP
      int attempts,
      Map<RetryReason, Integer> retries,  // DEADLOCK_OR_CERTIFICATION, SNAPSHOT_CONFLICT, HIDDEN_ROLLBACK,
                                          // OUTCOME_UNKNOWN, FAILED
      Duration latency,               // first attempt to the outcome, backoffs included
      @Nullable Throwable failure) {} // the last attempt's, if given up

  record OwnershipLost(String flowId, HookedWrite.Kind kind, Throwable failure) {}  // UPDATE or FINAL

  /** A peer hint sent or held back, or a round deferred or resumed for capacity. */
  record PickUpSignal(
      Kind kind,                      // HINT_SENT, HINT_SKIPPED_NO_WIN, HINT_SKIPPED_INTERVAL, HINT_FAILED,
                                      // RESUME_PENDING, RESUME_REQUESTED (a request, not a round)
      int peers) {}                   // HINT_SENT: executors PickUpPeers.notifyOthers says it asked, maybe zero;
                                      // no hint signals at all if it answers NO_DELIVERY, as by default

  /** One adaptive batch, once its acquisitions have all ended. Every batch has its own read. */
  record PickUpBatch(
      CandidatesRead.Kind read,       // the query that started it
      int visible,                    // rows that query returned
      int planned,                    // most attempts allowed
      int attempted,
      int acquired) {}                // committed; attempted - acquired were lost

  /** Adaptive: a wait before the next read, after consecutive failing batches (REL-01 A). */
  record PickUpBackoff(
      int failingBatches,             // in a row, two or more: none won, some FAILED, CONFLICT or OUTCOME_UNKNOWN
      Duration delay) {}              // 10 ms, doubling, at most the poll interval and at most 1 s

  record ShutdownPhase(
      Phase phase,                    // SCHEDULER_STOPPED, DRAINED, NODE_CLOSED, in order
      boolean completed,              // within its bound: terminated, all settled, or closed
      int unsettledReservations,
      Duration sinceShutdown,
      @Nullable Throwable failure) {} // the node's close's
}
```

As implemented, differing from the first sketch:

- **Submissions aren't the executor's.** A `ClusterFlowCreator` has a `FlowStoreObserver` of its own
  (`flowStoreObserver(...)`), told of each submission as a `SUBMIT` write. Its executor-side counterpart is the Flow's
  first `ACQUIRED` acquisition. Notifications aren't reported: a notifier can count them itself, and
  `PickUpRound.requested` includes calls from adaptive draining as well as notification requests: tell them apart
  with `PickUpSignal`'s `RESUME_REQUESTED`, one for each request made as capacity returned. Requests coalesce, so
  that's an upper bound on the rounds they led to, not a count of them. A request while the executor is full is reported as a round
  that read nothing, `capacityFull`; one without an established node isn't.
- **Acquisitions are pick-ups,** the first of a submitted Flow included. Each acquisition has one outcome.
  A conflict reports `CONFLICT`. If a key disappears from a refreshed page and returns, another
  acquisition of the same Flow can occur in that round.
- **Typed outcomes.** `TAKEN_BY_ANOTHER` is an empty `tryLockLeaf` of F-Locker's: the Flow's resource is locked, or
  gone, as another executor finished the Flow already. Which of the two isn't read. For a submitted Flow's first
  acquisition it's an empty `createLockedLeaf`: another executor created the resource. `LOCK_GONE` is its
  `LockNotFoundException`, and `NOT_RUNNING` a free Flow whose row is final, or gone. F-Locker's
  two "not found" exceptions are new in F-Locker, subclasses of the `NoSuchElementException` it threw before. Since
  FIX-06 the lock isn't read first, so a claim both lost and without its lock is `TAKEN_BY_ANOTHER`.
- **Releases never fail.** They're retried on any failure, so their retries count a fifth reason, `FAILED` (e.g. no
  connection), and `OUTCOME_UNKNOWN`; one whose attempts run out, or that can't be retried once the executor's timer
  stops, is `GAVE_UP`, left to the sweep. A release of an uncertain token, of an acquisition whose commit
  wasn't acknowledged, is `UNKNOWN_OUTCOME_RECOVERY` whichever path settles it. `RESUME_FAILED` is a Flow acquired
  whose resume failed unexpectedly.
- **Ownership refusals.** The store hook's refusals are an `OwnershipRefusedException` of its own (the reservation
  released, the node not established or gone, the Flow reserved already), F-Locker's `OwnershipLostException` from a
  fence or delete (also of a resource that's gone), or its `LockNotFoundException`. `FlowStoreHook.refused` recognizes exactly those, so the store
  reports them `REFUSED_BY_HOOK`. `onOwnershipLost` is the subset that refused a Flow an execution here held: an
  `UPDATE` or a `FINAL` write.
- **Shutdown phases.** Each is reported once it ends, from the first `shutdown()`; one interrupted reports nothing.
  `NODE_CLOSED` comes when the close completes, however long after a `shutdown()` future timed out; it's
  `completed` only if the close succeeded within the close timeout, twice the drain timeout, from its start.
- **A shutdown never leaves a release unreported.** Stopping the executor's timer cancels the retries waiting for
  their backoff: each of those releases is given up then, `GAVE_UP`, its reservation removed, its cancelled retry
  not counted.
- **A round ends with its acquisitions,** also when a page's read failed: the round reports that failure once every
  acquisition it started has ended, and no round starts before.

`ClusterExecutor.Builder` takes a `ClusterObserver`, and, with typed methods of their own, the observers of the
modules it builds: `ephemraObserver(...)`, `ephemraStoreObserver(...)`, `flowStoreObserver(...)`,
`transactionObserver(...)`. An application with one adapter for everything passes it to each.

**Polled health**, for gauges, from `executor.health()`:

```java
public record ClusterHealth(
    @Nullable String nodeId,          // the instance it acquires as: established, valid, its lock installed
    Duration remainingValidity,       // zero without one
    int running,                      // executions here
    int reserved,                     // Flows held, acquiring or releasing: pick-up stops at maxRunning
    int acquiring,                    // of those, pick-up's acquisitions outstanding
    int maxRunning,
    AbandonedOperations abandonedHeartbeats,
    AbandonedOperations abandonedSweeps,
    AbandonedOperations abandonedLossHooks,
    @Nullable SweepHealth sweep) {}   // null before start()
```

Everything in it exists already; `health()` gathers it in one call, never blocking, at any time, also before
`start()`. It's a best-effort snapshot: its fields are read one after another, without a lock, while they change, so
they needn't be consistent with each other.

## What this would have shown in the benchmark

| Question we had | Answered by |
| --- | --- |
| Why were nodes lost? | `Lost`: `ABANDON`, with time since the last successful heartbeat |
| Slow process, pool or database? | `Heartbeat.schedulingDelay`; `StoreStatement` `checkout` against `query` |
| Were heartbeats abandoned or withheld, and what became of them? | `ABANDONED`, `onHeartbeatWithheld`, `onAbandonedHeartbeatCompleted` |
| How close were other nodes to giving up? | `Heartbeat.validityAtDecision`; voters' `SweepTick.longestStall` |
| Who was holding the connections? | `TransactionEvent.checkout`, `body` and `commit`, by `operation` |
| How many Transitions committed? | The database's versions; `FlowWriteEvent` with a Transition checkpoint, as a cross-check |
| How evenly were Flows distributed? | `Acquisition` per executor, and its `TAKEN_BY_ANOTHER` rate |

The benchmark would use these observers alongside its database counting, with `performance_schema` and the
versions as the independent reference.

## Cost

- No observer: nothing. For transactions, implemented: with `NONE`, the guard keeps no attempt state, reads no
  clock and builds no event. The other modules should do the same.
- With an observer: one small record per event, plus whatever the adapter does, on the calling thread. At the
  benchmark's rates (hundreds of transactions a second per executor) the records are negligible next to a database
  round trip. The benchmark should confirm it: run with and without a counting observer and compare Transitions/s.

## Testing

- Unit tests per module with recording observers: each outcome emitted once, with the right labels; the counting
  rule (one event per attempt, one per logical operation); an observer that throws changing no outcome.
- The guard's regression suite, as above: every case asserts its `TransactionEvent`, outcome and disposition, and
  that wire order is unchanged with an observer.
- Integration tests reusing existing scenarios:
  - the saturated-pool tests: heartbeat `checkout` grows, `ABANDONED`, withheld, then `Lost(ABANDON)`; each
    abandoned attempt completes once; with a heartbeat pool, none of that;
  - the hidden-rollback and unknown-outcome tests: `HIDDEN_ROLLBACK` and `OUTCOME_UNKNOWN` attempts, and the
    matching `FlowWriteEvent` and `Acquisition` outcomes;
  - the cleanup races: `MembershipChange(DELETED_BY_ME)` from one voter, `LOCK_GONE` acquisitions;
  - the contention test: retries by reason and `TAKEN_BY_ANOTHER` acquisitions add up to what the database saw.
- Ephemra's simulation tests, with the injected clock: scheduling delay, `SUCCEEDED_PROCESSED_LATE` after a
  simulated pause, and `completedAfterDeadline`, deterministically.

## Rollout

1. `TransactionObserver` in flower-mysql-transactions, with connection disposition and the counting rule; the four
   modules pass one through, with labels.
2. `EphemraObserver` and `EphemraStoreObserver`, with the heartbeat's explicit checkout.
3. `FlowStoreObserver`, and `FlowStoreHook.refused`.
4. `ClusterObserver`, `health()` and the builder's wiring, with the store hook's `refused`, and F-Locker's typed
   "not found" exceptions.
5. The benchmark reports from them, alongside the database: `BenchmarkObservers` counts every module's events
   on the competing executors, over the database's window; `FLOWER_BENCHMARK_OBSERVERS=0` turns them off, to
   measure their cost.

Each step is additive and can be released alone.

## Decisions

From Codex's review:

1. **Observers per module**, not an event bus: each library stays usable alone.
2. **Records**, with the compatibility caveat above.
3. **Checkout timed explicitly** for guarded transactions and heartbeats. Vert.x's metrics SPI, which can report
   every pool's queueing when an application enables it, stays an optional integration, documented.
4. **Default warnings** for unexpected membership losses, unknown commit outcomes and failed connection disposals;
   not for `CLOSED`; rate-limited.
5. **Late heartbeats** are normal diagnostic events, not anomalies. Anomalies stay for invariant violations.
6. **No `observer(Object)`**: typed builder methods only.
