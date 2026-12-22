# flower-cluster

Runs persistent [Flower](../flower) Flows across several processes that share one MySQL or MariaDB database,
including Galera. It joins three modules:

- [flower-persistence-mysql](../flower-persistence-mysql) saves the Flows;
- [Ephemra](../Ephemra) tracks which executor processes are alive;
- [F-Locker](../F-Locker) records which process owns each Flow, and fences that process's writes.

The design is in [flower-persistence-mysql/docs/design.md](../flower-persistence-mysql/docs/design.md).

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
- **Starting.** `executor.start(flow)` starts a Flow, and its first save creates it, owned by this process. A
  clustered Flow started with the engine's own `runFlow` is refused (`UnmanagedStartException`).
- **Pick-up.** Each process polls for due, RUNNING Flows of its FlowTypes that nobody owns. It acquires them and
  resumes them from their last checkpoint.
- **Release.** A Flow is released when its execution ends without finishing it, and on shutdown. A periodic sweep
  releases anything the process's lock still holds without an execution.
- **Shutdown** stops new work, stops the Flows' scheduler, drains and releases, then closes the Ephemra node. Close
  the pool only once it completes successfully. If it fails with `IncompleteShutdownException`, the node may still
  be closing, and still need the database: call `shutdown()` again to wait for it.

The FlowTypes given to `flowTypes(...)` must be `@Persistent`.

The executor owns its Flower engine (`executor.engine()`): register global functions and EventProfiles on it
before `start()`. Configure the pool's connections with an idle timeout; see flower-persistence-mysql's README.

## Tests

`gradle :flower-cluster:test`. The database tests, `ClusterExecutorIT`, run only when `FLOWER_MYSQL_HOST` is set.
They also read `FLOWER_MYSQL_PORT` (default 3306), and `FLOWER_MYSQL_DATABASE`, `FLOWER_MYSQL_USER` and
`FLOWER_MYSQL_PASSWORD` (all `flower` by default). They drop and recreate tables prefixed `cluster_it_`, so use a
scratch database. The crash test runs an executor in a child JVM (`CrashingExecutor`), with the test's classpath
and environment, and kills it.
