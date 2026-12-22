package com.flower.cluster;

import java.util.concurrent.CompletableFuture;
import java.util.Objects;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.SqlConnection;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import java.util.function.Consumer;
import java.util.concurrent.CopyOnWriteArrayList;
import com.flower.persistence.mysql.MySqlFlowStore;
import com.flower.persistence.PersistentStateMapping;
import com.flower.persistence.FlowSave;
import com.flower.persistence.Checkpoint;
import com.flower.engine.FlowerId;
import com.flocker.mysql.MySqlFLockerEngine;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowFuture;
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.ephemra.EphemraConfig;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link ClusterExecutor} against a real MySQL, MariaDB or Galera database: executors as separate Ephemra nodes,
 * sharing the tables.
 *
 * <p>Runs only when {@code FLOWER_MYSQL_HOST} is set; also reads {@code FLOWER_MYSQL_PORT} (3306), {@code
 * FLOWER_MYSQL_DATABASE}, {@code FLOWER_MYSQL_USER} and {@code FLOWER_MYSQL_PASSWORD} (all {@code flower} by
 * default). It drops and recreates its tables, all prefixed {@code cluster_it_}, so use a scratch database.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ClusterExecutorIT {
  static final ClusterTables TABLES = ClusterTables.withPrefix("cluster_it_");
  static final EphemraConfig FAST =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(100))
          .expiryThreshold(Duration.ofSeconds(2))
          .tickInterval(Duration.ofMillis(100))
          .safetyMargin(Duration.ofMillis(500))
          .build();

  @Nullable private static Vertx vertx;
  private static Pool pool;
  private static MySQLConnectOptions options;
  private final List<ClusterExecutor> executors = new ArrayList<>();

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    options = connectOptions(host);
    pool = MySQLBuilder.pool().with(new PoolOptions().setMaxSize(16)).connectingTo(options).using(vertx).build();
    for (String table :
        List.of(
            TABLES.executorNode(),
            TABLES.flows().flow(),
            TABLES.flocker().parenthood(),
            TABLES.flocker().resource(),
            TABLES.flocker().lock(),
            TABLES.ephemra().mark(),
            TABLES.ephemra().node(),
            TABLES.ephemra().entity())) {
      sql("DROP TABLE IF EXISTS " + ClusterTables.quote(table));
    }
    List<String> creates = new ArrayList<>(TABLES.ephemra().createStatements());
    creates.addAll(TABLES.flocker().createStatements());
    creates.addAll(TABLES.flows().createStatements());
    creates.addAll(TABLES.createStatements());
    for (String statement : creates) {
      sql(statement);
    }
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (pool != null) {
      await(pool.close());
    }
    if (vertx != null) {
      await(vertx.close());
    }
  }

  @BeforeEach
  void clear() throws Exception {
    sql("DELETE FROM " + ClusterTables.quote(TABLES.flows().flow()));
  }

  @AfterEach
  void shutDownExecutors() throws Exception {
    for (ClusterExecutor executor : executors) {
      executor.shutdown().get(60, TimeUnit.SECONDS);
    }
    executors.clear();
  }

  @Test
  void aStartedFlowFinishesAndItsResourceIsDeleted() throws Exception {
    ClusterExecutor executor = started("it-a");
    FlowFuture<ClusterItFlow> running = executor.start(new ClusterItFlow(1));
    assertEquals("ab", running.getFuture().get(30, TimeUnit.SECONDS).trail);
    String flowId = running.getFlowId().toString();
    StoredFlow stored = executor.store().get(flowId).get().orElseThrow();
    assertEquals(FlowStatus.FINISHED, stored.status());
    long flowKey = flowKey(flowId);
    awaitTrue(() -> executor.reservedFlows() == 0, "reservation settled");
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
  }

  @Test
  void aFlowStartedWithTheEngineDirectlyIsRefused() throws Exception {
    ClusterExecutor executor = started("it-a");
    FlowFuture<ClusterItFlow> running =
        executor.engine().getFlowExec(ClusterItFlow.class).runFlow(new ClusterItFlow(1));
    assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
    assertEquals(Optional.empty(), executor.store().get(running.getFlowId().toString()).get());
  }

  @Test
  void aShutDownExecutorsFlowIsPickedUpByAnother() throws Exception {
    ClusterExecutor first = started("it-a");
    FlowFuture<ClusterItFlow> running = first.start(new ClusterItFlow(2_000));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(first, flowId), "saved with a due time");
    long flowKey = flowKey(flowId);
    assertEquals(1, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
        flowKey));

    first.shutdown().get(60, TimeUnit.SECONDS);
    assertEquals(0, first.reservedFlows());
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
        flowKey));

    ClusterExecutor second = started("it-b");
    awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the second executor");
    awaitTrue(() -> second.reservedFlows() == 0, "reservation settled");
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
  }

  @Test
  void theSweepReleasesAFlowHeldWithoutAnExecution() throws Exception {
    List<String> unresumable = new CopyOnWriteArrayList<>();
    ClusterExecutor executor =
        started("it-a", builder -> builder.onUnresumable((stored, e) -> unresumable.add(stored.flowId())));
    FlowFuture<ClusterItFlow> running = executor.start(new ClusterItFlow(1_500));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
    long flowKey = flowKey(flowId);
    long generation =
        count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey);
    // Bookkeeping lost: the lock holds the Flow, no reservation covers it
    for (Reservations.Reservation reservation : executor.reservations().snapshot()) {
      executor.reservations().remove(reservation);
    }
    executor.sweep();
    awaitTrue(
        () -> count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND ownership_generation = ?"
            + " AND lock_id IS NOT NULL", flowKey, generation) == 0,
        "released by the sweep");
    // The old execution's next save fails its fence; the Flow is picked up again, and finished once
    assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
    awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished after a pick-up");
    // Never taken for an unresumable Flow while the earlier execution still ran it
    assertEquals(List.of(), unresumable);
  }

  @Test
  void anExecutorCanStartFlowsAsSoonAsItsStartCompletes() throws Exception {
    ClusterExecutor executor = built("it-a", builder -> {});
    FlowFuture<ClusterItFlow> running =
        executor.start().thenApply(ready -> executor.start(new ClusterItFlow(1))).get(30, TimeUnit.SECONDS);
    assertEquals("ab", running.getFuture().get(30, TimeUnit.SECONDS).trail);
  }

  @Test
  void anUnresumableFlowDoesntStarveTheOthers() throws Exception {
    // A Flow left by an executor that shut down, due after the corrupt one, which has no due time
    ClusterExecutor first = started("it-a");
    String healthy = first.start(new ClusterItFlow(500)).getFlowId().toString();
    awaitTrue(() -> delayed(first, healthy), "saved with a due time");
    first.shutdown().get(60, TimeUnit.SECONDS);
    String corrupt = corruptFlow();

    List<String> unresumable = new CopyOnWriteArrayList<>();
    ClusterExecutor second =
        started(
            "it-b",
            builder ->
                builder.maxRunning(1).pickUpPageSize(1).onUnresumable((stored, e) -> unresumable.add(stored.flowId())));
    awaitTrue(() -> status(second, healthy) == FlowStatus.FINISHED, "the healthy Flow finished");
    assertEquals(List.of(corrupt), unresumable);
    assertEquals(FlowStatus.RUNNING, status(second, corrupt));
  }

  @Test
  void shuttingDownBeforeTheNodeIsEstablishedFailsTheStart() throws Exception {
    // A pool of one connection, held: the node can't be inserted until it's returned
    Pool small = MySQLBuilder.pool().with(new PoolOptions().setMaxSize(1)).connectingTo(options).using(vertx).build();
    try {
      SqlConnection held = await(small.getConnection());
      ClusterExecutor executor =
          ClusterExecutor.builder(small, "it-a")
              .tables(TABLES)
              .flowTypes(ClusterItFlow.class)
              .ephemraConfig(FAST)
              .drainTimeout(Duration.ofSeconds(5))
              .build();
      CompletableFuture<Void> starting = executor.start();
      CompletableFuture<Void> shutdown = executor.shutdown();
      ExecutionException e = assertThrows(ExecutionException.class, () -> starting.get(30, TimeUnit.SECONDS));
      assertInstanceOf(IllegalStateException.class, e.getCause());
      await(held.close());
      shutdown.get(60, TimeUnit.SECONDS);
      assertThrows(IllegalStateException.class, executor::start);
    } finally {
      await(small.close());
    }
  }

  @Test
  void aShutdownThatTimedOutCanBeWaitedForAgain() throws Exception {
    ClusterExecutor executor = started("it-a", builder -> builder.drainTimeout(Duration.ofMillis(500)));
    String nodeId = Objects.requireNonNull(executor.currentNode()).nodeId();
    // The node's row in cluster_executor_node, locked: the loss hook waits for it
    SqlConnection blocker = await(pool.getConnection());
    try {
      Transaction tx = await(blocker.begin());
      String lockRow = TABLES.render("SELECT lock_id FROM {executor_node} WHERE ephemeral_node_id = ? FOR UPDATE");
      await(blocker.preparedQuery(lockRow).execute(Tuple.of(nodeId)));
      ExecutionException e =
          assertThrows(ExecutionException.class, () -> executor.shutdown().get(60, TimeUnit.SECONDS));
      assertInstanceOf(IncompleteShutdownException.class, e.getCause());
      await(tx.commit());
    } finally {
      await(blocker.close());
    }
    // The close completes once the row is free: a new call sees it
    executor.shutdown().get(60, TimeUnit.SECONDS);
    assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", nodeId));
  }

  /**
   * An executor process killed outright (SIGKILL), with Flows it owns waiting for their due time: nothing of it
   * cleans up. The two survivors vote its node out, with the quorum of two recommended in production; their delete
   * hook releases its Flows and deletes its lock; one of them resumes each Flow from its checkpoint.
   */
  @Test
  void aCrashedExecutorsFlowsAreResumedByTheSurvivors() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo));
    ClusterExecutor third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo));

    int flowCount = 3;
    CrashingExecutor.Started crashed = CrashingExecutor.launch(flowCount, 2_000);
    try {
      assertEquals(flowCount, crashed.flowIds.size(), "reported FlowIds");
      assertEquals(flowCount, crashed.flowIds.stream().distinct().count(), "distinct FlowIds");
      for (String flowId : crashed.flowIds) {
        assertEquals(
            crashed.lockId,
            count("SELECT lock_id FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)),
            "owned by the executor about to crash");
      }
    } finally {
      crashed.kill();
    }

    // Voted out: the node's row, and in the delete hook's transaction its executor row and lock
    awaitTrue(
        () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", crashed.nodeId) == 0,
        "the crashed node deleted by the voters");
    assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", crashed.nodeId));
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", crashed.lockId));

    PersistentStateMapping mapping = PersistentStateMapping.of(ClusterItFlow.class);
    for (String flowId : crashed.flowIds) {
      awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished by a survivor");
      StoredFlow finished = second.store().get(flowId).get().orElseThrow();
      byte[] checkpoint = Objects.requireNonNull(finished.checkpoint(), "missing checkpoint for " + flowId);
      ClusterItFlow restored = new ClusterItFlow();
      mapping.restore(restored, mapping.serializer().deserializeCheckpoint(checkpoint).flowState());
      assertEquals("ab", restored.trail, "restored trail for " + flowId);
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    }
    awaitTrue(() -> second.reservedFlows() == 0 && third.reservedFlows() == 0, "reservations settled");
  }

  // ---------------- Helpers ----------------

  /** The database's connection options, from the environment; shared with {@link CrashingExecutor}. */
  static MySQLConnectOptions connectOptions(String host) {
    return new MySQLConnectOptions()
        .setHost(host)
        .setPort(Integer.parseInt(env("FLOWER_MYSQL_PORT", "3306")))
        .setDatabase(env("FLOWER_MYSQL_DATABASE", "flower"))
        .setUser(env("FLOWER_MYSQL_USER", "flower"))
        .setPassword(env("FLOWER_MYSQL_PASSWORD", "flower"))
        .setIdleTimeout(30)
        .setIdleTimeoutUnit(TimeUnit.SECONDS);
  }

  /** An executor of these tests' tables and Flow, with fast timings; shared with {@link CrashingExecutor}. */
  static ClusterExecutor.Builder configured(Pool pool, String executorId) {
    return ClusterExecutor.builder(pool, executorId)
        .tables(TABLES)
        .flowTypes(ClusterItFlow.class)
        .ephemraConfig(FAST)
        .pollInterval(Duration.ofMillis(100))
        .sweepInterval(Duration.ofSeconds(1))
        .drainTimeout(Duration.ofSeconds(10));
  }

  private ClusterExecutor started(String executorId) throws Exception {
    return started(executorId, builder -> {});
  }

  private ClusterExecutor started(String executorId, Consumer<ClusterExecutor.Builder> configure) throws Exception {
    ClusterExecutor executor = built(executorId, configure);
    executor.start().get(30, TimeUnit.SECONDS);
    return executor;
  }

  private ClusterExecutor built(String executorId, Consumer<ClusterExecutor.Builder> configure) {
    ClusterExecutor.Builder builder = configured(pool, executorId);
    configure.accept(builder);
    ClusterExecutor executor = builder.build();
    executors.add(executor);
    return executor;
  }

  /** A RUNNING record of {@link ClusterItFlow} that can't be resumed, with an unlocked resource: due now. */
  private static String corruptFlow() throws Exception {
    MySqlFlowStore plain = new MySqlFlowStore(pool, TABLES.flows());
    String flowId = new FlowerId().toString();
    String typeName = PersistentStateMapping.flowTypeName(ClusterItFlow.class);
    plain.save(new FlowSave(flowId, typeName, 0, Checkpoint.BEFORE_FLOW, null, new byte[] {1, 2, 3})).get();
    long flowKey = flowKey(flowId);
    MySqlFLockerEngine flocker = new MySqlFLockerEngine(pool, TABLES.flocker());
    await(Transactions.run(pool, tx -> flocker.createResource(tx, flowKey, List.of()).mapEmpty()));
    return flowId;
  }

  private static boolean delayed(ClusterExecutor executor, String flowId) {
    StoredFlow stored = stored(executor, flowId);
    return stored != null && stored.status() == FlowStatus.RUNNING && stored.executeAt() != null;
  }

  @Nullable
  private static FlowStatus status(ClusterExecutor executor, String flowId) {
    StoredFlow stored = stored(executor, flowId);
    return stored == null ? null : stored.status();
  }

  @Nullable
  private static StoredFlow stored(ClusterExecutor executor, String flowId) {
    try {
      return executor.store().get(flowId).get().orElse(null);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static long flowKey(String flowId) throws Exception {
    return count("SELECT flow_key FROM {flow} WHERE flow_id = ?", flowId);
  }

  private static long count(String template, Object... args) {
    try {
      RowSet<Row> rows = await(pool.preparedQuery(TABLES.render(template)).execute(Tuple.from(args)));
      return rows.iterator().next().getLong(0);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static void awaitTrue(BooleanSupplier condition, String what) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting: " + what);
      }
      Thread.sleep(50);
    }
  }

  private static void sql(String statement) throws Exception {
    await(pool.query(statement).execute());
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null ? fallback : value;
  }
}

/** Two steps, the second after a delay: saved with a due time in between, so it can be picked up there. */
@FlowType(name = "ClusterIT_TwoStep", firstStep = "a")
@Persistent
class ClusterItFlow {
  @State @Persist String trail = "";
  @State @Persist long delayMillis = 1;

  ClusterItFlow() {}

  ClusterItFlow(long delayMillis) {
    this.delayMillis = delayMillis;
  }

  @SimpleStepFunction
  static Transition a(
      @InOut(throwIfNull = true) InOutPrm<String> trail, @In long delayMillis, @StepRef Transition b) {
    trail.setOutValue(trail.getInValue() + "a");
    return b.setDelay(Duration.ofMillis(delayMillis));
  }

  @SimpleStepFunction
  static Transition b(@InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    trail.setOutValue(trail.getInValue() + "b");
    return end;
  }
}
