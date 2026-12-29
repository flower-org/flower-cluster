# flower-cluster

Runs persistent [Flower](../flower) Flows across several processes that share one MySQL or MariaDB database,
including Galera. It joins three modules:

- [flower-persistence-mysql](../flower-persistence-mysql) saves the Flows;
- [Ephemra](../Ephemra) tracks which executor processes are alive;
- [F-Locker](../F-Locker) records which process owns each Flow, and fences that process's writes.

The design is in [flower-persistence-mysql/docs/design.md](../flower-persistence-mysql/docs/design.md).
See the [SQL operation inventory](docs/transactions.md) for transaction boundaries, concurrency and benchmark accounting.

```java
MySQLConnectOptions options = new MySQLConnectOptions()
    .setHost(host).setDatabase(database).setUser(user).setPassword(password)
    .setCachePreparedStatements(true);            // recommended: see "Connections" below
Pool pool = MySQLBuilder.pool()
    .connectingTo(options)
    .with(new NetClientOptions().setIdleTimeout(60))
    .using(vertx)
    .build();
// Once, e.g. in a migration: Ephemra's, F-Locker's and flower-persistence-mysql's tables, then the cluster's
ClusterTables tables = ClusterTables.DEFAULT;
// tables.ephemra().createStatements(), tables.flocker().createStatements(), tables.flows().createStatements(),
// tables.createStatements()

ClusterExecutor executor = ClusterExecutor.builder(pool, "orders-executor-1")
    .flowTypes(OrderFlow.class)
    .build();
executor.start().join();                          // established in the cluster: it runs the Flows it acquires
...
executor.shutdown().join();                       // then close the pool
```

Any process with a pool can create Flows. It needn't run an executor, and isn't part of the cluster:

```java
ClusterFlowCreator creator = ClusterFlowCreator.builder(pool)
    .flowTypes(OrderFlow.class)
    .notifier(executor::requestPickUp)            // optional: here, an executor of the same process
    .build();
FlowId order = creator.create(new OrderFlow(...)).join();                   // stored: some executor will run it
creator.create(new OrderFlow(...), Instant.now().plus(Duration.ofHours(1)));  // not before then
```

- **Ownership.** Each process is an Ephemra node with an F-Locker lock of its own. Each of its executions owns
  its Flow through a token: the Flow, the process's lock, and an ownership generation. Every write is fenced by
  that token. If a process dies, Ephemra's voters delete its node, and the delete hook releases all its Flows.
- **Creating.** `ClusterFlowCreator` stores a Flow with one autocommit `INSERT`: its FlowId, its initial `@Persist`
  state, and when it's due. The Flow is SUBMITTED: nothing of it has run, and nobody owns it. The creator joins no
  cluster, locks nothing, and runs no step or Event of the Flow. Its future completes with the FlowId once the row is
  committed; it doesn't follow the Flow: look its record up by FlowId. It fails with a `FlowCreationException`, whose
  `outcomeUnknown()` tells whether the Flow may be stored nonetheless, e.g. as the connection was lost: create it again
  with the same FlowId (`create(flowId, flow, dueAt)`), which stores it once at most. The executor that acquires it
  starts it normally: dependencies are injected there, EventProfiles created, and `BEFORE_FLOW` fires. State that isn't
  `@Persist` isn't stored, so what the caller put in it is lost.
- **Notifying.** Executors poll, so a submitted Flow is found without being told of. To find it sooner, give the
  creator a `FlowSubmissionNotifier`: it's called after each successful submission, and is to get some executors'
  `requestPickUp()` called, directly in one process, or through any messaging of yours. It's only a hint. One lost,
  repeated or late changes nothing but how soon a Flow is found, and a notifier's failure never fails the submission. A
  request runs an ordinary round of pick-up at once. Those made while a round runs share one more after it. An adaptive
  executor whose round, requested or polled, finds it full runs that round once a Flow ends. Other full executors,
  and those shutting down or without a node, drop the request. Polling remains available. Telling one executor is mostly
  enough. Telling all makes them compete for the same Flows. Keep the poll interval short enough for a lost
  notification, for delayed Flows, which nothing announces when they become due, and for Flows a full executor left.
- **Acquiring.** Picking a Flow up locks its F-Locker resource with the process's lock, without
  fencing the Ephemra node: the lock stands for the node. Both cleanups of a node, the voters' delete hook and the
  process's own loss hook, release everything the lock holds, then delete the node's `cluster_executor_node` row
  and the lock, in one transaction. A resource's `lock_id` references the lock (a foreign key), so an acquisition
  either commits first, and the cleanup releases it, or fails: the lock is gone, or on Galera, one of the two
  fails certification (error 1213) or is rolled back unreported (`HiddenRollbackException`). Either way it
  leaves nothing.

  A submitted Flow has no resource yet: the first process to acquire it creates its resource, already locked. If two
  try, only one's insert commits, and the other lost the Flow, as any claim is lost. The resource then stays until the
  Flow is finished, also if the Flow is released before it ran. A Flow that has a checkpoint but no resource is never
  acquired: a new resource would start its ownership generations over. See
  [First acquisition](../flower-persistence-mysql/docs/design.md#first-acquisition). This depends on:
  - the foreign key from `flocker_resource.lock_id` to `flocker_lock`, with foreign key checks on: it refuses a
    claim whose lock is gone, and keeps the lock from being deleted under one that isn't committed yet;
  - every cleanup releasing and deleting in one transaction, a failed one rolling back whole, including the voters'
    deletion of the node;
  - a Flow's resource having no parents and no children: pick-up locks it alone (`tryLockLeaf`), and the final write
    deletes it alone (`deleteStandalone`), without looking for any;
  - a Flow's resource being deleted only together with its final write;
  - each node's lock being its own, never reused: a rejoined process gets a new node and a new lock;
  - the transaction guard, so a rollback Galera doesn't report can't commit half an acquisition.

  The foreign key can't tell two ownership periods of one lock apart: saves, releases and final deletes still
  check the token's generation. A clustered Flow started with the engine's own `runFlow`, which nobody acquired, is
  refused (`UnmanagedStartException`).
- **Pick-up.** Each process polls for due Flows of its FlowTypes that nobody owns. It acquires them, and starts them
  if they're SUBMITTED, or resumes them from their last checkpoint. A Flow whose process is lost before its first
  checkpoint, `BEFORE_FLOW`, is still SUBMITTED, and started again. It reads them a page at a time in due order, and by default tries each
  page's in random order, so processes polling together don't all try the same Flows in turn. A Flow due later may
  then go before others of its page. `shufflePickUpPage(false)` tries them in due order instead. When 2,000 Flows
  were due at once, that meant fewer lost attempts and lock waits, and no clear difference in throughput (see
  [the comparison](docs/benchmark-comparison.md)): measure your own workload. By default it tries every candidate of
  a page at once, up to its capacity. `maxConcurrentAcquisitions(n)` limits how many acquisitions it has outstanding,
  over all pages; Flows acquired still run concurrently. With a limit, `refreshCandidatesAfter(k)` reads a page again
  once `k` of its candidates were tried, leaving out the Flows taken meanwhile: with a large `pickUpPageSize`,
  processes then choose among many Flows, and seldom the same. It costs more candidate queries.
- **Adaptive pick-up (opt-in).** For executors in one JVM, share a `LocalPickUpGroup`: it ranks them and wakes
  peers. `PickUpPeers.EPHEMRA` is restricted: it counts every instance in the last Ephemra snapshot, whatever it
  serves, stale ones included, and a non-voter has no snapshot and counts itself alone. Use it only for voting
  executors that all serve the same Flow types. Both modes default to five concurrent claims and offset
  −0.5. Set `maxConcurrentAcquisitions(n)` to override the limit. Fixed `refreshCandidatesAfter` and adaptive
  pick-up are mutually exclusive. Executors prefer interleaved rows of each page by default, back off from reads
  while acquisitions keep failing, and skip for a while Flows whose records can't be used and Flows that keep
  failing. **Known limitation:** when most of every page keeps failing, 90% in the benchmark, healthy work runs
  about 13% slower than with no failures. See [configuration and measurements](docs/pickup-tuning.md) and
  [failures](docs/pickup-tuning.md#partition-failure-backoff-and-invalid-records).
- **Starting.** By default the acquisition of a Flow that never started also writes its `BEFORE_FLOW` checkpoint, in
  the same transaction, one transaction less: in the
  [FIX-12C benchmark](docs/fix-12c-design.md#benchmark), throughput rose and database CPU per Flow fell on MariaDB
  and on Galera. The Flow then starts as new, `wasResumed()` false, without its own save at `BEFORE_FLOW`.
  `firstCheckpointInAcquisition(false)` leaves that save to the Flow. It only applies to Flows already due, with no
  other EventProfile attached, default ones included. See
  [flower-persistence](../flower-persistence/docs/persistence.md#saving-before_flow-before-the-start).
- **Finishing.** By default a Flow's final save is made in place of its last step's, one transaction less: in the
  [FIX-12 benchmark](docs/transaction-fixes.md#review-checkpoint-frequency-before-p2), throughput rose and database
  CPU per Flow fell on MariaDB and on Galera. `mergeLastStepSave(false)` makes both saves. It only applies to Flows whose end has no delay, with no
  other EventProfile attached, default ones included, and with the default checkpoints. See
  [flower-persistence](../flower-persistence/docs/persistence.md#merging-the-last-steps-save).
- **Release.** A Flow is released when its execution ends without finishing it, and on shutdown. A periodic sweep
  releases anything the process's lock still holds without an execution.
- **Shutdown** stops new work, stops the Flows' scheduler, drains and releases, then closes the Ephemra node. Close
  the pool only once it completes successfully. If it fails with `IncompleteShutdownException`, the node may still
  be closing, and still need the database: call `shutdown()` again to wait for it.

**Execution is at least once.** After a crash, membership loss or an uncertain save, recovery uses the last
committed checkpoint. A step can run again even if its external request already succeeded. Give each logical
operation an idempotency key that the receiving service deduplicates. Reuse the key on replay and use a distinct
key for each intended effect. For example, a step that pays several invoices could use the FlowId and a stable
payment ID saved before sending the request. The FlowId and step name alone would collapse distinct payments.

**Steps can overlap after a membership loss.** When an executor loses its node, it stops acquiring work as that
node. Its local loss hook tries to release the Flows. If the database is unreachable, release may have to wait
until voters delete the node and commit cleanup. Once released, the Flows can be acquired by another executor.
The old process can still be running a step while the new owner resumes from the last committed checkpoint.
After release, the old owner's next save fails the ownership check. Stopping running steps at membership loss
is deferred work (POST-01).

**Fencing protects the store, not the outside world.** Every write is checked against the execution's ownership
token, so a stale execution can't overwrite the new owner's checkpoint or finish a Flow it no longer owns. It can't
undo what that execution already did elsewhere: a request sent before its save was refused has been sent. Idempotent
external effects cover this case too. See [flower-persistence-mysql's design](../flower-persistence-mysql/docs/design.md#executor-process-loss).

The FlowTypes given to `flowTypes(...)` must be `@Persistent`.

**Upgrading.** Executors of versions before `ClusterFlowCreator` ignore SUBMITTED Flows: they leave them to newer
ones. The tables are the same. `executor.start(flow)` is gone: create the Flow, and `requestPickUp()`.

The executor owns its Flower engine (`executor.engine()`): register global functions and EventProfiles on it
before `start()`.

**Database requirements.**
- Connections must allow several statements per query. Every guarded transaction sends its framing that way. Vert.x's
  MySQL client allows it by default. A connection with multi-statements turned off, or a proxy that refuses them,
  fails every guarded transaction: see [flower-mysql-transactions](../flower-mysql-transactions/README.md).
- Indexes the queries name, so they must exist under these names: F-Locker's `idx_resource_lock` on the resource
  table's `lock_id`, which node cleanup forces, and flower-persistence-mysql's `idx_status_type_due` on the Flows,
  which pick-up forces. Without them those queries fail. `createStatements()` creates both. Check them if you create
  the tables with migrations of your own.
- Foreign key checks on, for the reasons under Acquiring.

**Connections.** The caller builds every pool: the executor's, the heartbeat pool and the creators'. Configure each
one's connections with an idle timeout, and with the driver's prepared statement cache on
(`setCachePreparedStatements(true)`), which is off by default. The cache raised the benchmark's median throughput by
about 30%. See [flower-persistence-mysql's README](../flower-persistence-mysql/README.md#connections) for both, for the
server's limit on prepared statements, which all processes share, and for the driver the cache needs on Galera.

The cache skips statements longer than 2,048 characters by default. Pick-up's query grows with the FlowTypes, and
passes that with two of them: it's then prepared anew for each page, one more round trip.
`setPreparedStatementCacheSqlLimit(...)` raises the limit. The effect on throughput hasn't been measured yet.

**Heartbeats.** By default Ephemra's heartbeats share the executor's pool. Under load, Flow work can hold every
connection: a heartbeat then waits for one, and if it waits past the node's local loss deadline (`expiryThreshold -
safetyMargin`, 7 s with Ephemra's defaults), the process gives its node up, and its Flows are replayed elsewhere.
`heartbeatPool(pool)` gives the node's establishment and heartbeats a few connections of their own, e.g. 2; the
caller owns and closes it, like the executor's pool. In stress benchmarks on Percona, with 250 ms heartbeats and a
5 s expiry, reserving 2 of an executor's 20 connections cut the median wait for a heartbeat's connection from
464 ms to 0.06 ms, and the processes giving their nodes up from 44 to 2 (see [docs/benchmark.md](docs/benchmark.md)).

## Tests

`gradle :flower-cluster:test`. The database tests, `ClusterExecutorIT`, run only when `FLOWER_MYSQL_HOST` is set.
They also read `FLOWER_MYSQL_PORT` (default 3306), and `FLOWER_MYSQL_DATABASE`, `FLOWER_MYSQL_USER` and
`FLOWER_MYSQL_PASSWORD` (all `flower` by default). The test account needs the `PROCESS` privilege to observe lock
waits in `information_schema.INNODB_TRX`. Executors don't need this privilege. Use a scratch database because
the tests drop and recreate tables prefixed `cluster_it_`.
The crash test runs an executor in a child JVM (`CrashingExecutor`), with the test's classpath
and environment, and kills it. The tests run with the prepared statement cache on; `FLOWER_IT_CACHE_STATEMENTS=0`
turns it off.

For the opt-in `ClusterBenchmarkIT`, see the [benchmark results and tuning notes](docs/benchmark.md).
For the opt-in soak test `ClusterSoakIT`, see [docs/soak.md](docs/soak.md).
