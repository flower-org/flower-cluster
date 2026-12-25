# flower-cluster

Runs persistent [Flower](../flower) Flows across several processes that share one MySQL or MariaDB database,
including Galera. It joins three modules:

- [flower-persistence-mysql](../flower-persistence-mysql) saves the Flows;
- [Ephemra](../Ephemra) tracks which executor processes are alive;
- [F-Locker](../F-Locker) records which process owns each Flow, and fences that process's writes.

The design is in [flower-persistence-mysql/docs/design.md](../flower-persistence-mysql/docs/design.md).
See the [SQL operation inventory](docs/transactions.md) for transaction boundaries, concurrency and benchmark accounting.

```java
Pool pool = MySQLBuilder.pool().connectingTo(options).using(vertx).build();
// Once, e.g. in a migration: Ephemra's, F-Locker's and flower-persistence-mysql's tables, then the cluster's
ClusterTables tables = ClusterTables.DEFAULT;
// tables.ephemra().createStatements(), tables.flocker().createStatements(), tables.flows().createStatements(),
// tables.createStatements()

ClusterExecutor executor = ClusterExecutor.builder(pool, "orders-executor-1")
    .flowTypes(OrderFlow.class)
    .build();
executor.start().join();                          // the process is established in the cluster
FlowFuture<OrderFlow> order = executor.start(new OrderFlow(...));
...
executor.shutdown().join();                       // then close the pool
```

- **Ownership.** Each process is an Ephemra node with an F-Locker lock of its own. Each of its executions owns
  its Flow through a token: the Flow, the process's lock, and an ownership generation. Every write is fenced by
  that token. If a process dies, Ephemra's voters delete its node, and the delete hook releases all its Flows.
- **Acquiring.** Creating a Flow and picking one up lock its F-Locker resource with the process's lock, without
  fencing the Ephemra node: the lock stands for the node. Both cleanups of a node, the voters' delete hook and the
  process's own loss hook, release everything the lock holds, then delete the node's `cluster_executor_node` row
  and the lock, in one transaction. A resource's `lock_id` references the lock (a foreign key), so an acquisition
  either commits first, and the cleanup releases it, or fails: the lock is gone, or on Galera, one of the two
  fails certification (error 1213) or is rolled back unreported (`HiddenRollbackException`). Either way it
  leaves nothing: the create's Flow row rolls back with it. This depends on:
  - the foreign key from `flocker_resource.lock_id` to `flocker_lock`, and F-Locker's check of the lock, a
    locking read, before it locks;
  - every cleanup releasing and deleting in one transaction, a failed one rolling back whole, including the voters'
    deletion of the node;
  - a Flow's resource having no children: pick-up locks it alone (`tryLockLeaf`), without looking for any;
  - each node's lock being its own, never reused: a rejoined process gets a new node and a new lock;
  - the transaction guard, so a rollback Galera doesn't report can't commit half an acquisition.

  The foreign key can't tell two ownership periods of one lock apart: saves, releases and final deletes still
  check the token's generation. A Flow failing before its first save acquires no resource, so that write still
  fences the node.
- **Starting.** `executor.start(flow)` starts a Flow, and its first save creates it, owned by this process. A
  clustered Flow started with the engine's own `runFlow` is refused (`UnmanagedStartException`).
- **Pick-up.** Each process polls for due, RUNNING Flows of its FlowTypes that nobody owns. It acquires them and
  resumes them from their last checkpoint. It reads them a page at a time in due order, and by default tries each
  page's in random order, so processes polling together don't all try the same Flows in turn. A Flow due later may
  then go before others of its page. `shufflePickUpPage(false)` tries them in due order instead. When 2,000 Flows
  were due at once, that meant fewer lost attempts and lock waits, and no clear difference in throughput (see
  [the comparison](docs/benchmark-comparison.md)): measure your own workload. By default it tries every candidate of
  a page at once, up to its capacity. `maxConcurrentAcquisitions(n)` limits how many acquisitions it has outstanding,
  over all pages; Flows acquired still run concurrently. With a limit, `refreshCandidatesAfter(k)` reads a page again
  once `k` of its candidates were tried, leaving out the Flows taken meanwhile: with a large `pickUpPageSize`,
  processes then choose among many Flows, and seldom the same. It costs more candidate queries.
- **Release.** A Flow is released when its execution ends without finishing it, and on shutdown. A periodic sweep
  releases anything the process's lock still holds without an execution.
- **Shutdown** stops new work, stops the Flows' scheduler, drains and releases, then closes the Ephemra node. Close
  the pool only once it completes successfully. If it fails with `IncompleteShutdownException`, the node may still
  be closing, and still need the database: call `shutdown()` again to wait for it.

The FlowTypes given to `flowTypes(...)` must be `@Persistent`.

The executor owns its Flower engine (`executor.engine()`): register global functions and EventProfiles on it
before `start()`. Configure the pool's connections with an idle timeout; see flower-persistence-mysql's README.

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
`FLOWER_MYSQL_PASSWORD` (all `flower` by default). They drop and recreate tables prefixed `cluster_it_`, so use a
scratch database. The crash test runs an executor in a child JVM (`CrashingExecutor`), with the test's classpath
and environment, and kills it.

For the opt-in `ClusterBenchmarkIT`, see the [benchmark results and tuning notes](docs/benchmark.md).
