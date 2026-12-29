package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flocker.mysql.MySqlFLockerEngine;
import com.flocker.mysql.LockNotFoundException;
import com.flocker.mysql.OwnershipLostException;
import com.flower.anno.event.Concurrency;
import com.flower.anno.event.EventFunction;
import com.flower.anno.event.EventProfileContainer;
import com.flower.anno.event.EventProfiles;
import com.flower.anno.event.EventType;
import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.common.RuntimeStateSetup;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowFuture;
import com.flower.conf.FlowId;
import com.flower.conf.InOutPrm;
import com.flower.conf.RuntimeStateSetupPrm;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.mysql.EphemraStoreObserver;
import com.flower.ephemra.mysql.MySqlEphemraStore;
import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.FaultProxy;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowPersistenceException;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowerPersistence;
import com.flower.persistence.PersistentStateMapping;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import com.flower.persistence.mysql.FlowWriteConflictException;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import com.flower.persistence.mysql.InvalidFlowRecordException;
import com.flower.persistence.mysql.MySqlFlowStore;
import com.flower.persistence.mysql.RetryPolicy;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Filter;
import java.util.logging.Logger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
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
 *
 * <p>The Galera tests also need {@code FLOWER_GALERA_HOST_2} (and {@code FLOWER_GALERA_PORT_2}, by default the
 * first member's port): a second member of the same cluster as {@code FLOWER_MYSQL_HOST}.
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
  /** Pools a test made of its own: closed after its executors shut down. */
  private final List<Pool> testPools = new ArrayList<>();

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    options = connectOptions(host);
    pool = TestDatabases.pool().with(new PoolOptions().setMaxSize(16)).connectingTo(options).using(vertx).build();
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
    for (Pool own : testPools) {
      await(own.close());
    }
    testPools.clear();
  }

  @Test
  void aSubmittedFlowFinishesAndItsResourceIsDeleted() throws Exception {
    ClusterExecutor executor = started("it-a");
    Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(1));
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
    Execution<ClusterItFlow> running = run(first, new ClusterItFlow(2_000));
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

  /**
   * The builder's observer reaches every layer: the first executor's node insert (Ephemra), its acquisition of
   * the Flow (the executor), the Flow's saves (flower-persistence-mysql), and its release at shutdown; the second's
   * acquisition of it, and its saves. Every attempt gave its connection back.
   */
  @Test
  void eachLayersTransactionsAreReportedWithTheirLabels() throws Exception {
    RecordingObserver firstObserved = new RecordingObserver();
    ClusterExecutor first = started("it-a", builder -> builder.transactionObserver(firstObserved));
    Execution<ClusterItFlow> running = run(first, new ClusterItFlow(2_000));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(first, flowId), "saved with a due time");
    first.shutdown().get(60, TimeUnit.SECONDS);
    assertCommitted(
        firstObserved,
        MySqlEphemraStore.OP_INSERT_NODE,
        ClusterExecutor.OP_ACQUIRE,
        MySqlFlowStore.OP_SAVE,
        ClusterExecutor.OP_RELEASE);

    RecordingObserver secondObserved = new RecordingObserver();
    ClusterExecutor second = started("it-b", builder -> builder.transactionObserver(secondObserved));
    awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the second executor");
    // A transaction is reported after its connection is given back, so after the database has its commit
    String[] secondsOperations = {MySqlEphemraStore.OP_INSERT_NODE, ClusterExecutor.OP_ACQUIRE, MySqlFlowStore.OP_SAVE};
    awaitTrue(() -> committedEach(secondObserved.events(), secondsOperations), "the second's commits reported");
    assertCommitted(secondObserved, secondsOperations);
  }

  /** Each of {@code operations} committed at least once, and every event's connection given back. */
  private static void assertCommitted(RecordingObserver observer, String... operations) {
    List<TransactionEvent> events = observer.events();
    assertTrue(committedEach(events, operations), "each of " + List.of(operations) + " committed: " + events);
    for (TransactionEvent event : events) {
      assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
    }
  }

  private static boolean committedEach(List<TransactionEvent> events, String... operations) {
    for (String operation : operations) {
      if (events.stream()
          .noneMatch(e -> e.operation().equals(operation) && e.outcome() == TransactionEvent.Outcome.COMMITTED)) {
        return false;
      }
    }
    return true;
  }

  /**
   * The builder's observers reach every module, and health() reports the node: the first executor establishes its
   * node, heartbeats, runs a new Flow and releases it at shutdown, phase by phase; the second picks it up and
   * finishes it.
   */
  @Test
  void everyObserverIsToldWhatItsModuleDid() throws Exception {
    RecordingClusterObserver firstObserved = new RecordingClusterObserver();
    // Its own BEFORE_FLOW save, reported as a write: not made by the acquisition (FIX-12C, see the tests of that)
    ClusterExecutor first =
        started("it-a", builder -> firstObserved.observing(builder).firstCheckpointInAcquisition(false));
    ClusterExecutor.Node node = Objects.requireNonNull(first.currentNode());
    ClusterHealth health = first.health();
    assertEquals(node.nodeId(), health.nodeId());
    assertTrue(health.remainingValidity().compareTo(Duration.ZERO) > 0, health.toString());
    assertNotNull(health.sweep(), "a voting node's sweep");

    Execution<ClusterItFlow> running = run(first, new ClusterItFlow(2_000));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(first, flowId), "saved with a due time");
    awaitTrue(() -> first.health().running() == 1 && first.health().reserved() == 1, "running, as health says");
    awaitTrue(
        () -> firstObserved.of(EphemraStoreObserver.StoreStatement.class).stream()
            .anyMatch(statement -> statement.operation() == EphemraStoreObserver.StoreStatement.Operation.HEARTBEAT),
        "a heartbeat statement reported");
    first.shutdown().get(60, TimeUnit.SECONDS);

    assertTrue(firstObserved.events().contains("established " + node.nodeId()), firstObserved.events().toString());
    assertTrue(
        firstObserved.of(EphemraObserver.Heartbeat.class).stream()
            .anyMatch(heartbeat -> heartbeat.decision() == EphemraObserver.Heartbeat.Decision.SUCCEEDED));
    assertTrue(acquired(firstObserved, flowId));
    FlowWriteEvent firstSave =
        firstObserved.of(FlowWriteEvent.class).stream()
            .filter(write -> write.flowId().equals(flowId))
            .findFirst()
            .orElseThrow();
    assertEquals(HookedWrite.Kind.UPDATE, firstSave.kind());
    assertEquals(Checkpoint.BEFORE_FLOW, firstSave.checkpoint());
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, firstSave.outcome());
    List<ClusterObserver.Release> releases = firstObserved.of(ClusterObserver.Release.class);
    assertEquals(1, releases.size(), releases.toString());
    assertEquals(flowId, releases.get(0).flowId());
    assertEquals(ClusterObserver.Release.Outcome.RELEASED, releases.get(0).outcome());
    // The drain's, unless the stopped scheduler ended the execution first
    assertTrue(
        Set.of(ClusterObserver.Release.Reason.SHUTDOWN, ClusterObserver.Release.Reason.EXECUTION_ENDED)
            .contains(releases.get(0).reason()),
        releases.toString());
    assertEquals(
        List.of(
            ClusterObserver.ShutdownPhase.Phase.SCHEDULER_STOPPED,
            ClusterObserver.ShutdownPhase.Phase.DRAINED,
            ClusterObserver.ShutdownPhase.Phase.NODE_CLOSED),
        firstObserved.of(ClusterObserver.ShutdownPhase.class).stream()
            .map(ClusterObserver.ShutdownPhase::phase)
            .toList());
    assertTrue(firstObserved.of(ClusterObserver.ShutdownPhase.class).stream().allMatch(
        ClusterObserver.ShutdownPhase::completed));

    RecordingClusterObserver secondObserved = new RecordingClusterObserver();
    ClusterExecutor second = started("it-b", secondObserved::observing);
    awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the second executor");
    List<ClusterObserver.Acquisition> acquisitions = secondObserved.of(ClusterObserver.Acquisition.class);
    assertEquals(1, acquisitions.size(), acquisitions.toString());
    assertEquals(flowId, acquisitions.get(0).flowId());
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisitions.get(0).outcome());
    assertTrue(
        secondObserved.of(ClusterObserver.PickUpRound.class).stream()
            .anyMatch(round -> round.acquired() == 1 && round.reserved() == 1 && round.candidatesRead() >= 1));
    awaitTrue(
        () -> secondObserved.of(FlowWriteEvent.class).stream()
            .anyMatch(
                write -> write.flowId().equals(flowId)
                    && write.kind() == HookedWrite.Kind.FINAL
                    && write.outcome() == FlowWriteEvent.Outcome.COMMITTED),
        "the final write reported");
  }

  @Test
  void theSweepReleasesAFlowHeldWithoutAnExecution() throws Exception {
    List<String> unresumable = new CopyOnWriteArrayList<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor =
        started(
            "it-a",
            builder ->
                observed.observing(builder).onUnresumable((stored, e) -> unresumable.add(stored.flowId())));
    Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(1_500));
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

    ClusterObserver.Release swept = observed.of(ClusterObserver.Release.class).get(0);
    assertEquals(flowId, swept.flowId());
    assertEquals(ClusterObserver.Release.Reason.SWEEP, swept.reason());
    assertEquals(ClusterObserver.Release.Outcome.RELEASED, swept.outcome());
    // The stale save: refused by the hook, as F-Locker's fence found the ownership gone
    List<ClusterObserver.OwnershipLost> lost = observed.of(ClusterObserver.OwnershipLost.class);
    assertEquals(1, lost.size(), lost.toString());
    assertEquals(flowId, lost.get(0).flowId());
    assertInstanceOf(OwnershipLostException.class, lost.get(0).failure());
    assertTrue(
        observed.of(FlowWriteEvent.class).stream()
            .anyMatch(
                write -> write.flowId().equals(flowId)
                    && write.outcome() == FlowWriteEvent.Outcome.REFUSED_BY_HOOK
                    && write.failure() instanceof OwnershipLostException),
        observed.of(FlowWriteEvent.class).toString());
    assertTrue(
        observed.of(ClusterObserver.Acquisition.class).stream()
            .anyMatch(
                acquired -> acquired.flowId().equals(flowId)
                    && acquired.outcome() == ClusterObserver.Acquisition.Outcome.ACQUIRED));
  }

  // ---------------- Saves by the token's key ----------------

  /**
   * Two Flows running, and saves mixing them up: an execution writing the other's Flow, and one holding the other's
   * token, valid but not its Flow's. Neither Flow's record nor its ownership changes, so both then finish.
   */
  @Test
  void aSaveNeverFencesOneFlowAndWritesAnother() throws Exception {
    ClusterExecutor executor = started("it-a");
    Execution<ClusterItFlow> one = run(executor, new ClusterItFlow(5_000));
    Execution<ClusterItFlow> two = run(executor, new ClusterItFlow(5_000));
    String oneId = one.getFlowId().toString();
    String twoId = two.getFlowId().toString();
    awaitTrue(() -> delayed(executor, oneId) && delayed(executor, twoId), "both saved with a due time");
    List<Object> before = List.of(recordAndOwnership(executor, oneId), recordAndOwnership(executor, twoId));
    Reservations reservations = executor.reservations();
    Reservations.Reservation reservation = reservationOf(executor, oneId);
    OwnershipToken own = Objects.requireNonNull(reservations.token(reservation));
    OwnershipToken others = Objects.requireNonNull(reservations.token(reservationOf(executor, twoId)));
    ClusterExecutionContext execution = new ClusterExecutionContext(executor, reservation);
    for (Checkpoint at : List.of(Checkpoint.BEFORE_STEP, Checkpoint.AFTER_FLOW)) {
      assertInstanceOf(OwnershipRefusedException.class, saveFailure(executor, twoId, 0, at, execution));
      reservations.publish(reservation, others);
      try {
        // The other Flow's token passes its fence or delete, and the update then finds the key isn't this Flow's
        assertInstanceOf(IllegalStateException.class, saveFailure(executor, oneId, 0, at, execution));
      } finally {
        reservations.publish(reservation, own);
      }
    }
    assertEquals(before, List.of(recordAndOwnership(executor, oneId), recordAndOwnership(executor, twoId)));
    assertEquals("ab", one.getFuture().get(30, TimeUnit.SECONDS).trail);
    assertEquals("ab", two.getFuture().get(30, TimeUnit.SECONDS).trail);
  }

  /** The owner's stale saves: a conflict, not a loss of ownership; what the hook fenced or deleted is as before. */
  @Test
  void aStaleSaveByTheOwnerLeavesItsOwnershipAsItWas() throws Exception {
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor = started("it-a", observed::observing);
    Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(5_000));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
    List<Object> before = recordAndOwnership(executor, flowId);
    ClusterExecutionContext execution = new ClusterExecutionContext(executor, reservationOf(executor, flowId));
    for (Checkpoint at : List.of(Checkpoint.BEFORE_STEP, Checkpoint.AFTER_FLOW)) {
      assertInstanceOf(FlowWriteConflictException.class, saveFailure(executor, flowId, 7, at, execution));
    }
    assertEquals(before, recordAndOwnership(executor, flowId));
    assertEquals(List.of(), observed.of(ClusterObserver.OwnershipLost.class));
    assertEquals("ab", running.getFuture().get(30, TimeUnit.SECONDS).trail);
  }

  /** Late saves of a finished Flow, whose resource is gone: refused as ownership lost, intermediate or final. */
  @Test
  void aSaveOfAFinishedFlowLostItsOwnership() throws Exception {
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor = started("it-a", observed::observing);
    Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(2_000));
    String flowId = running.getFlowId().toString();
    awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
    ClusterExecutionContext execution = new ClusterExecutionContext(executor, reservationOf(executor, flowId));
    running.getFuture().get(30, TimeUnit.SECONDS);
    StoredFlow finished = stored(executor, flowId);
    assertInstanceOf(
        OwnershipLostException.class, saveFailure(executor, flowId, 0, Checkpoint.BEFORE_STEP, execution));
    assertInstanceOf(
        OwnershipLostException.class, saveFailure(executor, flowId, 0, Checkpoint.AFTER_FLOW, execution));
    assertEquals(finished, stored(executor, flowId));
    assertEquals(
        List.of(HookedWrite.Kind.UPDATE, HookedWrite.Kind.FINAL),
        observed.of(ClusterObserver.OwnershipLost.class).stream().map(ClusterObserver.OwnershipLost::kind).toList());
  }

  private static Reservations.Reservation reservationOf(ClusterExecutor executor, String flowId) {
    return executor.reservations().snapshot().stream()
        .filter(reservation -> reservation.flowId.equals(flowId))
        .findFirst()
        .orElseThrow();
  }

  /** What a save at {@code ahead} versions past the stored one fails with. */
  private static Throwable saveFailure(
      ClusterExecutor executor, String flowId, long ahead, Checkpoint at, ClusterExecutionContext execution) {
    StoredFlow stored = Objects.requireNonNull(stored(executor, flowId));
    FlowSave save =
        new FlowSave(
            flowId, stored.flowTypeName(), stored.version() + ahead, at, null, new byte[] {1}, execution);
    return assertThrows(
            ExecutionException.class, () -> executor.store().save(save).get(30, TimeUnit.SECONDS))
        .getCause();
  }

  private static List<Object> recordAndOwnership(ClusterExecutor executor, String flowId) throws Exception {
    long flowKey = flowKey(flowId);
    List<Object> all = new ArrayList<>(List.of(Objects.requireNonNull(stored(executor, flowId))));
    for (String column : List.of("lock_id", "ownership_generation", "fence_count")) {
      all.add(count("SELECT " + column + " FROM {flocker_resource} WHERE resource_id = ?", flowKey));
    }
    return all;
  }

  // ---------------- Pick-up's query ----------------

  /** Pick-up's query as it was before it was split into parts: every due Flow nobody owns, in order. */
  private static final String ALL_CANDIDATES =
      "SELECT f.flow_key, f.flow_id, COALESCE(f.execute_at, CAST('1000-01-01 00:00:00.000' AS DATETIME(3))) AS due,"
          + " r.resource_id FROM {flow} f LEFT JOIN {flocker_resource} r ON r.resource_id = f.flow_key"
          + " WHERE f.`status` IN ('SUBMITTED', 'RUNNING') AND f.flow_type_name IN ('A', 'B')"
          + " AND (f.execute_at IS NULL OR f.execute_at <= UTC_TIMESTAMP(3)) AND r.lock_id IS NULL"
          + " AND (r.resource_id IS NOT NULL OR f.`status` = 'SUBMITTED') ORDER BY due, f.flow_key";

  /**
   * Every page, one after another, whatever its size, gives the candidates one sorted query of all of them does: none
   * missing, none twice, in the same order. The Flows are of every status, of types supported and not, without a due
   * time, due at the time that stands for none, at the same times as others, or later, and with their resource free,
   * owned or missing.
   */
  @Test
  void pagesOfCandidatesAreTheSortedCandidates() throws Exception {
    long seed = System.nanoTime();
    Random random = new Random(seed);
    long lockId = await(GuardedTransactions.run(pool, new MySqlFLockerEngine(pool, TABLES.flocker())::createLock));
    try {
      List<Tuple> flows = new ArrayList<>();
      LocalDateTime base = LocalDateTime.of(2026, 1, 1, 0, 0);
      for (int i = 0; i < 600; i++) {
        int due = random.nextInt(10);
        LocalDateTime executeAt =
            due < 3
                ? null
                : due == 3
                    ? CandidateQuery.NO_DUE_TIME
                    : due == 4 ? LocalDateTime.of(2900, 1, 1, 0, 0) : base.plusSeconds(random.nextInt(20));
        flows.add(
            Tuple.of(
                "candidate-" + i,
                List.of("A", "B", "C").get(random.nextInt(3)),
                List.of("SUBMITTED", "RUNNING", "RUNNING", "SUBMITTED", "FINISHED").get(random.nextInt(5)),
                executeAt));
      }
      await(
          pool.preparedQuery(
                  TABLES.render(
                      "INSERT INTO {flow} (flow_id, flow_type_name, `status`, `version`, execute_at, created_at,"
                          + " updated_at) VALUES (?, ?, ?, 1, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))"))
              .executeBatch(flows));
      List<Tuple> resources = new ArrayList<>();
      for (Row row : await(pool.query(TABLES.render("SELECT flow_key FROM {flow}")).execute())) {
        int resource = random.nextInt(3);
        if (resource > 0) {
          resources.add(Tuple.of(row.getLong(0), resource == 1 ? null : lockId));
        }
      }
      await(
          pool.preparedQuery(TABLES.render("INSERT INTO {flocker_resource} (resource_id, lock_id) VALUES (?, ?)"))
              .executeBatch(resources));

      List<String> all = new ArrayList<>();
      await(pool.query(TABLES.render(ALL_CANDIDATES)).execute()).forEach(row -> all.add(candidate(row)));
      assertTrue(all.size() > 50, all.size() + " candidates, seed " + seed);
      for (int pageSize : new int[] {1, 3, 20, 1_000}) {
        CandidateQuery query = new CandidateQuery(TABLES, List.of("A", "B"), pageSize);
        List<String> paged = new ArrayList<>();
        CandidateQuery.Statement next = query.first();
        while (next != null) {
          RowSet<Row> page = await(pool.preparedQuery(next.sql()).execute(next.args()));
          Row last = null;
          for (Row row : page) {
            paged.add(candidate(row));
            last = row;
          }
          assertTrue(page.size() <= pageSize && paged.size() <= all.size(), "page size " + pageSize + ", seed " + seed);
          next = last == null ? null : query.after(last.getLocalDateTime("due"), last.getLong("flow_key"));
        }
        assertEquals(all, paged, "page size " + pageSize + ", seed " + seed);
      }
    } finally {
      sql(TABLES.render("DELETE FROM {flocker_resource}"));
      await(
          pool.preparedQuery(TABLES.render("DELETE FROM {flocker_lock} WHERE lock_id = ?"))
              .execute(Tuple.of(lockId)));
    }
  }

  private static String candidate(Row row) {
    return row.getLong("flow_key") + " " + row.getString("flow_id") + " " + row.getLocalDateTime("due") + " "
        + row.getLong("resource_id");
  }

  /** With 10,000 Flows waiting, and as many finished, a page reads some of them, wherever it starts; not them all. */
  @Test
  void aPageOfCandidatesDoesNotReadTheBacklog() throws Exception {
    String digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4"
        + " UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)";
    for (String status : List.of("FINISHED", "SUBMITTED")) {
      for (String due : List.of("NULL", "'2026-01-01 00:00:00.000' + INTERVAL a.d * 10 + b.d SECOND")) {
        sql(
            TABLES.render(
                "INSERT INTO {flow} (flow_id, flow_type_name, `status`, `version`, execute_at, created_at, updated_at)"
                    + " SELECT CONCAT('" + status + (due.equals("NULL") ? "-n-" : "-d-") + "', a.d, b.d, c.d, e.d),"
                    + " 'A', '" + status + "', 1, " + due + ", UTC_TIMESTAMP(3), UTC_TIMESTAMP(3) FROM " + digits
                    + " a, " + digits + " b, " + digits + " c, " + digits + " e WHERE e.d < 5"));
      }
    }
    CandidateQuery query = new CandidateQuery(TABLES, List.of("A"), 20);
    long middleKey = count("SELECT flow_key FROM {flow} WHERE flow_id = 'SUBMITTED-n-5000'");
    Map<String, CandidateQuery.Statement> pages =
        Map.of(
            "first", query.first(),
            "after one without a due time", query.after(CandidateQuery.NO_DUE_TIME, middleKey),
            "after one with a due time", query.after(LocalDateTime.of(2026, 1, 1, 0, 0, 50), 0));
    SqlConnection connection = await(pool.getConnection());
    try {
      for (Map.Entry<String, CandidateQuery.Statement> page : pages.entrySet()) {
        long before = rowsRead(connection);
        int size =
            await(connection.preparedQuery(page.getValue().sql()).execute(page.getValue().args())).size();
        long read = rowsRead(connection) - before;
        assertEquals(20, size, page.getKey());
        assertTrue(read < 2_000, read + " rows read for the page " + page.getKey());
      }
    } finally {
      await(connection.close());
    }
  }

  /** Rows the connection's statements have read, through an index or not; reading this adds some hundreds. */
  private static long rowsRead(SqlConnection connection) throws Exception {
    long read = 0;
    for (Row row : await(connection.query("SHOW SESSION STATUS LIKE 'Handler_read%'").execute())) {
      read += Long.parseLong(row.getString(1));
    }
    return read;
  }

  // ---------------- Submitting ----------------

  /**
   * Flows are created with no executor running: nothing of the cluster is touched, only the Flows' rows written.
   * Executors started later run them, normally and once each, and nothing is left of their ownership.
   */
  @Test
  void flowsSubmittedWithoutExecutorsRunOnceTheyStart() throws Exception {
    resetRuns();
    long nodes = count("SELECT COUNT(*) FROM {ephemeral_node}");
    long locks = count("SELECT COUNT(*) FROM {flocker_lock}");
    long executorNodes = count("SELECT COUNT(*) FROM {executor_node}");
    List<String> flowIds = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      flowIds.add(submitted(new ClusterItFlow(1)));
    }
    MySqlFlowStore reader = new MySqlFlowStore(pool, TABLES.flows());
    for (String flowId : flowIds) {
      StoredFlow stored = reader.get(flowId).get().orElseThrow();
      assertEquals(FlowStatus.SUBMITTED, stored.status());
      assertEquals(1, stored.version());
      assertNull(stored.at());
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    }
    assertEquals(nodes, count("SELECT COUNT(*) FROM {ephemeral_node}"));
    assertEquals(locks, count("SELECT COUNT(*) FROM {flocker_lock}"));
    assertEquals(executorNodes, count("SELECT COUNT(*) FROM {executor_node}"));
    assertEquals(0, ClusterItFlow.A_RUNS.get(), "a step, on the creator");

    ClusterExecutor first = started("it-a");
    ClusterExecutor second = started("it-b");
    for (String flowId : flowIds) {
      awaitTrue(() -> status(first, flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished");
      assertEquals("ab", finalState(Objects.requireNonNull(stored(first, flowId))).trail);
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    }
    assertEquals(10, ClusterItFlow.A_RUNS.get(), "step a");
    assertEquals(10, ClusterItFlow.B_RUNS.get(), "step b");
    awaitTrue(() -> first.reservedFlows() == 0 && second.reservedFlows() == 0, "reservations settled");
  }

  /** The same FlowId twice: the second is refused, and the first runs, with its own state. */
  @Test
  void aFlowIdIsCreatedOnce() throws Exception {
    ClusterFlowCreator creator = creator().build();
    FlowerId flowId = new FlowerId();
    assertEquals(flowId, creator.create(flowId, new ClusterItFlow(1), null).get(30, TimeUnit.SECONDS));
    ExecutionException e =
        assertThrows(
            ExecutionException.class,
            () -> creator.create(flowId, new ClusterItFlow(60_000), null).get(30, TimeUnit.SECONDS));
    FlowCreationException refused = assertInstanceOf(FlowCreationException.class, e.getCause());
    assertFalse(refused.outcomeUnknown());
    assertInstanceOf(FlowWriteConflictException.class, refused.getCause());

    ClusterExecutor executor = started("it-a");
    awaitTrue(() -> status(executor, flowId.toString()) == FlowStatus.FINISHED, "finished");
    // Still refused: a finished Flow's id isn't free
    assertThrows(
        ExecutionException.class,
        () -> creator.create(flowId, new ClusterItFlow(1), null).get(30, TimeUnit.SECONDS));
    assertEquals(FlowStatus.FINISHED, status(executor, flowId.toString()));
  }

  /** Submitted for later: neither acquired nor run before it's due, though executors look all along. */
  @Test
  void aDelayedSubmissionWaitsUntilItsDue() throws Exception {
    resetRuns();
    ClusterExecutor executor = started("it-a");
    Instant due = Instant.now().plusSeconds(3);
    String flowId = creator().build().create(new ClusterItFlow(1), due).get(30, TimeUnit.SECONDS).toString();
    long flowKey = flowKey(flowId);
    long rounds = executor.pickUpRounds();
    executor.requestPickUp();
    awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds before it's due");
    if (Instant.now().isBefore(due.minusMillis(500))) {
      assertEquals(FlowStatus.SUBMITTED, status(executor, flowId));
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
      assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a, before it's due");
    }
    awaitTrue(() -> ClusterItFlow.A_RUNS.get() == 1, "started");
    // The database's clock and this one may differ a little
    assertTrue(Instant.now().isAfter(due.minusMillis(500)), "started before it was due");
    awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
  }

  /** An executor that hardly ever polls runs a Flow at once when told, and not when it isn't. */
  @Test
  void aNotificationSavesThePollsWait() throws Exception {
    resetRuns();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor =
        started("it-a", builder -> observed.observing(builder).pollInterval(Duration.ofMinutes(10)));
    String silent = submitted(new ClusterItFlow(1));
    Thread.sleep(500);
    assertEquals(FlowStatus.SUBMITTED, status(executor, silent), "nobody told the executor");

    ClusterFlowCreator notifying = creator().notifier(executor::requestPickUp).build();
    String told = notifying.create(new ClusterItFlow(1)).get(30, TimeUnit.SECONDS).toString();
    awaitTrue(() -> status(executor, told) == FlowStatus.FINISHED, "finished");
    // The round looks for whatever there is, not for the Flow it was told of
    awaitTrue(() -> status(executor, silent) == FlowStatus.FINISHED, "the other finished too");
    List<ClusterObserver.PickUpRound> rounds = observed.of(ClusterObserver.PickUpRound.class);
    assertFalse(rounds.isEmpty());
    assertTrue(rounds.stream().allMatch(ClusterObserver.PickUpRound::requested), rounds.toString());
  }

  /**
   * Each of many Flows submitted at once, each telling every executor twice, is run once. All that competes for the
   * tests' pool: the executors' heartbeats have connections of their own, and time, so that none loses its node, whose
   * Flows would rightly run again.
   */
  @Test
  void notifyingEveryExecutorRunsEachFlowOnce() throws Exception {
    ClusterItLoadFlow.RUNS.clear();
    EphemraConfig patient = FAST.toBuilder().expiryThreshold(Duration.ofSeconds(10)).build();
    Pool heartbeats = sizedPool(6);
    List<ClusterExecutor> competing = new ArrayList<>();
    try {
      for (String executorId : List.of("it-a", "it-b", "it-c")) {
        ClusterExecutor executor =
            configured(pool, executorId)
                .flowTypes(ClusterItLoadFlow.class)
                .ephemraConfig(patient)
                .heartbeatPool(heartbeats)
                .build();
        competing.add(executor);
        executor.start().get(30, TimeUnit.SECONDS);
      }
      notifyingEveryExecutorRunsEachFlowOnce(competing);
    } finally {
      // Before their heartbeats' pool closes
      for (ClusterExecutor executor : competing) {
        executor.shutdown().get(60, TimeUnit.SECONDS);
      }
      await(heartbeats.close());
    }
  }

  private void notifyingEveryExecutorRunsEachFlowOnce(List<ClusterExecutor> competing) throws Exception {
    List<ClusterExecutor.Node> nodes = new ArrayList<>();
    for (ClusterExecutor executor : competing) {
      nodes.add(Objects.requireNonNull(executor.currentNode()));
    }
    ClusterFlowCreator creator =
        creator()
            .notifier(
                () -> {
                  for (int i = 0; i < 2; i++) {
                    competing.forEach(ClusterExecutor::requestPickUp);
                  }
                })
            .build();
    int flowCount = 60;
    List<CompletableFuture<FlowId>> creating = new ArrayList<>();
    for (int id = 0; id < flowCount; id++) {
      creating.add(creator.create(new ClusterItLoadFlow(id, 0, 1)));
    }
    List<String> flowIds = new ArrayList<>();
    for (CompletableFuture<FlowId> created : creating) {
      String flowId = created.get(30, TimeUnit.SECONDS).toString();
      flowIds.add(flowId);
      awaitTrue(() -> status(competing.get(0), flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished");
    }
    // First: a node lost would explain a step run again. A rejoined executor has another node
    for (int i = 0; i < nodes.size(); i++) {
      assertEquals(nodes.get(i), competing.get(i).currentNode(), "the same node throughout");
    }
    for (int id = 0; id < flowCount; id++) {
      String flowId = flowIds.get(id);
      assertEquals("abc", loadState(Objects.requireNonNull(stored(competing.get(0), flowId))).trail);
      assertEquals(List.of(1, 1, 1), Arrays.stream(ClusterItLoadFlow.runs(id)).boxed().toList());
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    }
    assertEquals(flowCount, competing.stream().mapToLong(ClusterExecutor::acquisitions).sum());
  }

  /**
   * A Flow with a checkpoint but no F-Locker resource, which can't happen: never acquired. Creating the resource anew
   * would start its generations over, and an earlier owner's token could match one.
   */
  @Test
  void aCheckpointedFlowWithoutAResourceIsNeverAcquired() throws Exception {
    MySqlFlowStore plain = new MySqlFlowStore(pool, TABLES.flows());
    String flowId = submitted(new ClusterItFlow(1));
    byte[] state = Objects.requireNonNull(plain.get(flowId).get().orElseThrow().initialState());
    plain.save(new FlowSave(flowId, "ClusterIT_TwoStep", 1, Checkpoint.BEFORE_FLOW, null, state)).get();
    long flowKey = flowKey(flowId);
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor = started("it-a", observed::observing);
    long rounds = executor.pickUpRounds();
    awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds");
    assertEquals(List.of(), observed.of(ClusterObserver.Acquisition.class));
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
    assertEquals(FlowStatus.RUNNING, status(executor, flowId));
  }

  /**
   * A Flow's first save rolled back, its outcome unknown: the execution ends before any step, and the Flow, still
   * SUBMITTED, is released. Its resource stays, so it's acquired again as any Flow is, and started from the beginning.
   */
  @Test
  void aFirstSaveWhoseCommitIsDroppedStartsTheFlowAgain() throws Exception {
    RecordingClusterObserver observed = new RecordingClusterObserver();
    AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
    withProxiedExecutor(
        proxy -> applied.set(proxy.arm(FaultProxy.Fault.DROP_COMMIT, SAVE)),
        // The Flow's own BEFORE_FLOW save; made by the acquisition, see the FIX-12C tests
        builder -> observed.observing(builder).firstCheckpointInAcquisition(false),
        (executor, proxy) -> {
          Execution<ClusterItFlow> first = run(executor, new ClusterItFlow(1));
          String flowId = first.getFlowId().toString();
          assertThrows(ExecutionException.class, () -> first.getFuture().get(30, TimeUnit.SECONDS));
          Objects.requireNonNull(applied.get()).get(30, TimeUnit.SECONDS);
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
          assertFinishedOnce(executor, flowId);
          assertEquals(
              2,
              observed.of(ClusterObserver.Acquisition.class).stream()
                  .filter(acquisition -> acquisition.outcome() == ClusterObserver.Acquisition.Outcome.ACQUIRED)
                  .count());
          assertEquals(
              ClusterObserver.Release.Outcome.RELEASED,
              observed.of(ClusterObserver.Release.class).get(0).outcome());
        });
  }

  /**
   * An executor lost between acquiring a submitted Flow and its first save: the voters release the Flow, which is
   * still SUBMITTED, its resource kept with its generation counted on. Rejoined, the executor starts it from the
   * beginning; nothing of it had run.
   */
  @Test
  void anExecutorLostBeforeTheFirstSaveLeavesTheFlowToStartAgain() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    AtomicReference<FaultProxy.Hold> firstSave = new AtomicReference<>();
    withProxiedExecutor(
        // Its first statement, before it locks the resource: the voters' release would wait for it otherwise
        proxy -> firstSave.set(proxy.hold(FENCE)),
        // The Flow's own BEFORE_FLOW save; made by the acquisition, see the FIX-12C tests
        builder -> builder.ephemraConfig(quorumOfTwo).retry(RetryPolicy.NONE).firstCheckpointInAcquisition(false),
        (executor, proxy) -> {
          ClusterExecutor.Node old = Objects.requireNonNull(executor.currentNode());
          Execution<ClusterItFlow> lost = run(executor, new ClusterItFlow(1));
          String flowId = lost.getFlowId().toString();
          Objects.requireNonNull(firstSave.get()).reached.get(30, TimeUnit.SECONDS);
          long flowKey = flowKey(flowId);
          assertEquals(old.lockId(), count("SELECT lock_id FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          assertEquals(
              1, count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey));

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", old.nodeId()) == 0,
              "the node deleted by the voters");
          assertEquals(FlowStatus.SUBMITTED, status(executors.get(0), flowId));
          assertEquals(
              1,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NULL"
                  + " AND ownership_generation = 2", flowKey),
              "released, its resource kept");
          assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a");

          proxy.up();
          proxy.releaseHolds();
          assertThrows(ExecutionException.class, () -> lost.getFuture().get(30, TimeUnit.SECONDS));
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished by the rejoined executor");
          assertFinishedOnce(executor, flowId);
        });
  }

  @Test
  void anUnresumableFlowDoesntStarveTheOthers() throws Exception {
    // A Flow left by an executor that shut down, due after the corrupt one, which has no due time
    ClusterExecutor first = started("it-a");
    String healthy = run(first, new ClusterItFlow(500)).getFlowId().toString();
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
    Pool small = TestDatabases.pool().with(new PoolOptions().setMaxSize(1)).connectingTo(options).using(vertx).build();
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
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor =
        started("it-a", builder -> observed.observing(builder).drainTimeout(Duration.ofMillis(500)));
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
    // Closed, but past the close timeout
    ClusterObserver.ShutdownPhase closed = observed.of(ClusterObserver.ShutdownPhase.class).get(2);
    assertEquals(ClusterObserver.ShutdownPhase.Phase.NODE_CLOSED, closed.phase());
    assertFalse(closed.completed(), closed.toString());
    assertNull(closed.failure());
  }

  /**
   * An executor process killed outright (SIGKILL), with Flows it owns waiting for their due time: nothing of it
   * cleans up. The two survivors vote its node out, with the quorum of two recommended in production; their delete
   * hook releases its Flows and deletes its lock; one of them resumes each Flow from its checkpoint.
   */
  @Test
  void aCrashedExecutorsFlowsAreResumedByTheSurvivors() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    int flowCount = 3;
    // First, on its own, so that it's the one that acquires the Flows; due once the survivors are up
    CrashingExecutor.Started crashed = CrashingExecutor.launch(flowCount, 10_000);
    ClusterExecutor second;
    ClusterExecutor third;
    try {
      second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo));
      third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo));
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

    for (String flowId : crashed.flowIds) {
      awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished by a survivor");
      StoredFlow finished = second.store().get(flowId).get().orElseThrow();
      assertEquals("ab", finalState(finished).trail, "restored trail for " + flowId);
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    }
    awaitTrue(() -> second.reservedFlows() == 0 && third.reservedFlows() == 0, "reservations settled");
  }

  /**
   * An executor process frozen (SIGSTOP) while its Flows wait for their due time, its connections still open: as in
   * a long pause. Two voters, running no FlowTypes, vote its node out: their delete hook releases its Flows and
   * deletes its lock. Nobody else resumes the Flows, so when it's thawed (SIGCONT) its executions save with the
   * current version, and only F-Locker's fence can refuse them: each must fail with {@code OwnershipLostException}.
   * The thawed executor finds its node gone, comes back as a new instance with a new lock, and once its old
   * executions have ended, resumes the Flows and finishes them.
   */
  @Test
  void aPausedExecutorsStaleWritesAreFencedOut() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    // Voters only: no FlowTypes, so they never pick up the paused executor's Flows
    ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());

    int flowCount = 3;
    CrashingExecutor.Started paused = CrashingExecutor.launch(flowCount, 8_000);
    try {
      assertEquals(flowCount, paused.flowIds.size(), "reported FlowIds");
      assertEquals(flowCount, paused.flowIds.stream().distinct().count(), "distinct FlowIds");
      Map<String, Long> versions = new HashMap<>();
      for (String flowId : paused.flowIds) {
        versions.put(flowId, Objects.requireNonNull(stored(second, flowId)).version());
      }
      paused.pause();

      awaitTrue(
          () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", paused.nodeId) == 0,
          "the paused node deleted by the voters");
      assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", paused.nodeId));
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", paused.lockId));
      for (String flowId : paused.flowIds) {
        assertEquals(
            0,
            count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
                flowKey(flowId)),
            "released by the delete hook");
        // Untouched since: the thawed executions' saves pass the version check
        StoredFlow stored = Objects.requireNonNull(stored(second, flowId));
        assertEquals(FlowStatus.RUNNING, stored.status());
        assertEquals(versions.get(flowId), stored.version());
      }

      paused.resume();
      List<String> ended = paused.awaitLines(CrashingExecutor.ENDED, flowCount, Duration.ofSeconds(60));
      Set<String> endedFlowIds = new HashSet<>();
      for (String line : ended) {
        assertTrue(line.contains(" FAILED ") && line.contains("OwnershipLostException"), line);
        endedFlowIds.add(line.substring(0, line.indexOf(' ')));
      }
      // Each of the original executions, once
      assertEquals(Set.copyOf(paused.flowIds), endedFlowIds, ended.toString());

      // Its new instance resumes them: nobody else runs the FlowType
      for (String flowId : paused.flowIds) {
        awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished");
        assertEquals("ab", finalState(Objects.requireNonNull(stored(second, flowId))).trail);
        assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
      }
      assertTrue(
          count("SELECT COUNT(*) FROM {ephemeral_node} WHERE owner_entity_id = 'it-crash' AND ephemeral_node_id <> ?",
              paused.nodeId) >= 1,
          "the paused executor came back as a new instance");
    } finally {
      paused.kill();
    }
  }

  // ---------------- FIX-12C: the first checkpoint in the acquisition ----------------

  private static Consumer<ClusterExecutor.Builder> early(RecordingClusterObserver observed) {
    return builder -> observed.observing(builder).firstCheckpointInAcquisition(true);
  }

  private static List<Boolean> firstCheckpoints(RecordingClusterObserver observed, String flowId) {
    return observed.of(ClusterObserver.Acquisition.class).stream()
        .filter(acquisition -> acquisition.flowId().equals(flowId))
        .map(ClusterObserver.Acquisition::firstCheckpoint)
        .toList();
  }

  /**
   * A submitted Flow's first acquisition writes its BEFORE_FLOW checkpoint: RUNNING at BEFORE_FLOW, at version 2,
   * once it's committed and before step a ends. The Flow starts as a new one, wasResumed() false, and ends with as
   * many committed checkpoints as without it: with the last step's save merged (FIX-12A), BEFORE_FLOW, step a's, and
   * the final one.
   */
  @Test
  void aFirstAcquisitionWritesTheFirstCheckpointAndTheFlowStartsAsNew() throws Exception {
    resetRuns();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor = started("it-a", early(observed));
    CountDownLatch stepA = new CountDownLatch(1);
    ClusterItFlow.aGate = stepA;
    String flowId;
    try {
      Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(1));
      flowId = running.getFlowId().toString();
      awaitTrue(() -> ClusterItFlow.A_RUNS.get() == 1, "step a running");
      StoredFlow checkpointed = Objects.requireNonNull(stored(executor, flowId));
      assertEquals(FlowStatus.RUNNING, checkpointed.status());
      assertEquals(Checkpoint.BEFORE_FLOW, checkpointed.at());
      assertEquals(2, checkpointed.version());
      assertNull(checkpointed.executeAt());
      stepA.countDown();
      assertEquals("ab", running.getFuture().get(30, TimeUnit.SECONDS).trail);
    } finally {
      ClusterItFlow.aGate = null;
    }
    assertEquals(List.of(false), ClusterItFlow.A_RESUMED);
    assertEquals(List.of(true), firstCheckpoints(observed, flowId));
    assertEquals(4, Objects.requireNonNull(stored(executor, flowId)).version());
    // Step a's save and the final one: no save at BEFORE_FLOW
    assertEquals(
        1,
        observed.of(FlowWriteEvent.class).stream()
            .filter(write -> write.kind() == HookedWrite.Kind.UPDATE
                && write.outcome() == FlowWriteEvent.Outcome.COMMITTED)
            .count());
    assertFinishedOnce(executor, flowId);
  }

  /** Released before its first checkpoint, a submitted Flow has its resource: its reacquisition writes it too. */
  @Test
  void aSubmittedFlowsReacquisitionWritesItsFirstCheckpoint() throws Exception {
    resetRuns();
    String flowId = submitted(new ClusterItFlow(1));
    long flowKey = flowKey(flowId);
    MySqlFLockerEngine flocker = new MySqlFLockerEngine(pool, TABLES.flocker());
    await(GuardedTransactions.run(pool, tx -> flocker.createResource(tx, flowKey, List.of()).mapEmpty()));
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor executor = started("it-a", early(observed));
    awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
    assertEquals(List.of(true), firstCheckpoints(observed, flowId));
    assertEquals(List.of(false), ClusterItFlow.A_RESUMED);
    assertFinishedOnce(executor, flowId);
  }

  /**
   * An executor lost after its acquisition wrote the Flow's first checkpoint, step a run but its save not through: the
   * voters release the Flow, RUNNING at BEFORE_FLOW. Rejoined, the executor resumes it after BEFORE_FLOW, wasResumed()
   * true: step a runs again, and the Flow finishes once.
   */
  @Test
  void anExecutorLostAfterItsAcquisitionsCheckpointLeavesTheFlowToBeResumed() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    AtomicReference<FaultProxy.Hold> stepSave = new AtomicReference<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        // Step a's save's first statement
        proxy -> stepSave.set(proxy.hold(FENCE)),
        builder -> early(observed).accept(builder.ephemraConfig(quorumOfTwo).retry(RetryPolicy.NONE)),
        (executor, proxy) -> {
          ClusterExecutor.Node old = Objects.requireNonNull(executor.currentNode());
          Execution<ClusterItFlow> lost = run(executor, new ClusterItFlow(1));
          String flowId = lost.getFlowId().toString();
          Objects.requireNonNull(stepSave.get()).reached.get(30, TimeUnit.SECONDS);
          assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a, before its save");
          long flowKey = flowKey(flowId);

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", old.nodeId()) == 0,
              "the node deleted by the voters");
          StoredFlow checkpointed = Objects.requireNonNull(stored(executors.get(0), flowId));
          assertEquals(FlowStatus.RUNNING, checkpointed.status());
          assertEquals(Checkpoint.BEFORE_FLOW, checkpointed.at());
          assertEquals(
              1,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NULL"
                  + " AND ownership_generation = 2", flowKey),
              "released, its resource kept");

          proxy.up();
          proxy.releaseHolds();
          assertThrows(ExecutionException.class, () -> lost.getFuture().get(30, TimeUnit.SECONDS));
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished by the rejoined executor");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(2, ClusterItFlow.A_RUNS.get(), "step a: the lost execution's, then the resumed one's");
          assertEquals(List.of(false, true), ClusterItFlow.A_RESUMED);
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
          assertEquals(List.of(true, false), firstCheckpoints(observed, flowId));
          assertSettled(executor, flowId);
        });
  }

  // ---------------- The node's cleanup, by either path (FIX-08) ----------------

  /** The node's cleanup's release of everything its lock holds: F-Locker's {@code releaseAll}. */
  private static final String RELEASE_ALL =
      TABLES.render(
          "UPDATE {flocker_resource} FORCE INDEX ("
              + MySqlFLockerEngine.RESOURCE_LOCK_INDEX
              + ") SET lock_id = NULL, ownership_generation = ownership_generation + 1 WHERE lock_id = ?");

  /**
   * The node's loss hook releases its Flow, and deletes its row and lock: the voters, deleting the node later, find
   * nothing more to release. The stale owner's save is refused; the Flow is resumed from its committed checkpoint,
   * step a running again, and finishes once.
   */
  @Test
  void aLossHookReleasesTheNodesFlowsAndLeavesTheVotersOnlyItsRow() throws Exception {
    cleanedUp(false);
  }

  /**
   * The node's loss hook fails, and isn't retried: the node keeps its Flow, row and lock until the voters delete it,
   * whose delete hook releases them. Then as {@link #aLossHookReleasesTheNodesFlowsAndLeavesTheVotersOnlyItsRow}.
   */
  @Test
  void aFailedLossHookLeavesTheNodesFlowsToTheVotersCleanup() throws Exception {
    cleanedUp(true);
  }

  /**
   * A node lost while one of its Flows, its first checkpoint committed, waits at step a's save. Its loss hook runs as
   * Ephemra runs it, on a connection of its own, and succeeds or, if {@code lossHookFails}, has its COMMIT dropped after
   * the release. Then the node goes, and the voters delete it.
   */
  private void cleanedUp(boolean lossHookFails) throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    // Voters that can't run the Flow: it stays where the cleanup leaves it until the resumer starts
    started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    AtomicReference<FaultProxy.Hold> stepSave = new AtomicReference<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    MySQLConnectOptions direct = Objects.requireNonNull(options);
    withProxiedExecutor(
        // Step a's save's first statement
        proxy -> stepSave.set(proxy.hold(FENCE)),
        builder -> early(observed).accept(builder.ephemraConfig(quorumOfTwo).retry(RetryPolicy.NONE)),
        (executor, proxy) -> {
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          Execution<ClusterItFlow> lost = run(executor, new ClusterItFlow(1));
          String flowId = lost.getFlowId().toString();
          Objects.requireNonNull(stepSave.get()).reached.get(30, TimeUnit.SECONDS);
          assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a, before its save");
          long flowKey = flowKey(flowId);
          long generation =
              count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey);

          try (FaultProxy lossProxy = new FaultProxy(direct.getHost(), direct.getPort())) {
            Pool lossPool = proxiedPool(direct, lossProxy);
            try {
              // Its release run, then its COMMIT dropped: the server rolls it back as the connection closes
              CompletableFuture<Void> dropped =
                  lossHookFails ? lossProxy.arm(FaultProxy.Fault.DROP_COMMIT, RELEASE_ALL) : null;
              CompletableFuture<Void> lossHook =
                  new MySqlEphemraStore(lossPool, TABLES.ephemra())
                      .runLossHook(
                          new LostNode(node.nodeId(), "it-proxied", true, LossReason.ABANDON),
                          (tx, lostNode) ->
                              Transactions.toCompletable(executor.releaseNode(tx, lostNode.nodeId())));
              if (dropped != null) {
                dropped.get(30, TimeUnit.SECONDS);
                assertThrows(ExecutionException.class, () -> lossHook.get(30, TimeUnit.SECONDS));
                // Not retried: all of it still the node's
                assertEquals(node.lockId(), lockOf(flowKey), "still held");
                assertEquals(1, mappings(node), "its row kept");
                assertEquals(1, lockRows(pool, node), "its lock kept");
              } else {
                lossHook.get(30, TimeUnit.SECONDS);
                assertReleased(flowKey, generation, node);
                assertEquals(
                    1,
                    count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()),
                    "the node itself left to the voters");
                // The stale owner's save: refused, as its ownership is gone
                Objects.requireNonNull(stepSave.get()).release();
                ExecutionException e =
                    assertThrows(ExecutionException.class, () -> lost.getFuture().get(30, TimeUnit.SECONDS));
                assertTrue(hasCause(e, OwnershipLostException.class), causes(e));
              }
            } finally {
              await(lossPool.close());
            }
          }

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()) == 0,
              "the node deleted by the voters");
          // Released once, by whichever cleanup did it
          assertReleased(flowKey, generation, node);
          StoredFlow checkpointed = Objects.requireNonNull(stored(executors.get(0), flowId));
          assertEquals(FlowStatus.RUNNING, checkpointed.status(), "its committed checkpoint kept");
          assertEquals(Checkpoint.BEFORE_FLOW, checkpointed.at());

          proxy.up();
          proxy.releaseHolds();
          if (lossHookFails) {
            // Whatever its save got: its connection went down meanwhile, and its ownership with the cleanup
            assertThrows(ExecutionException.class, () -> lost.getFuture().get(30, TimeUnit.SECONDS));
          }
          ClusterExecutor resumer = started("it-d", early(observed));
          awaitTrue(() -> status(resumer, flowId) == FlowStatus.FINISHED, "finished by the resumer");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(resumer, flowId))).trail);
          // Not checkpointed after it: step a runs again, resumed; step b once
          assertEquals(2, ClusterItFlow.A_RUNS.get(), "step a: the lost execution's, then the resumed one's");
          assertEquals(List.of(false, true), ClusterItFlow.A_RESUMED);
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
          assertSettled(resumer, flowId);
          assertEquals(
              0,
              count(
                  "SELECT COUNT(*) FROM {flocker_resource} r WHERE r.lock_id IS NOT NULL AND NOT EXISTS"
                      + " (SELECT 1 FROM {executor_node} n WHERE n.lock_id = r.lock_id)"),
              "nothing held by a lock without its executor");
        });
  }

  /** The Flow's resource: free, a period on from {@code generation}, its node's row and lock deleted. */
  private static void assertReleased(long flowKey, long generation, ClusterExecutor.Node node) {
    assertEquals(
        1,
        count(
            "SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NULL"
                + " AND ownership_generation = ?",
            flowKey,
            generation + 1),
        "released, once");
    assertEquals(0, mappings(node), "its row deleted");
    assertEquals(0, lockRows(pool, node), "its lock deleted");
  }

  /**
   * Waits until a transaction is blocked on a row lock: so it has actually reached it. Reads {@code
   * information_schema.INNODB_TRX}, which needs the PROCESS privilege.
   */
  private static void awaitLockWait() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (count("SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE trx_state = 'LOCK WAIT'") > 0) {
        return;
      }
      // MariaDB can keep returning stale INNODB_TRX rows when polled too often
      Thread.sleep(200);
    }
    throw new AssertionError("no transaction waited on a lock");
  }

  /** The resource's lock, or 0 if it's free. */
  private static long lockOf(long flowKey) {
    return count("SELECT COALESCE(lock_id, 0) FROM {flocker_resource} WHERE resource_id = ?", flowKey);
  }

  /**
   * Runs every step, whatever fails. If the test failed ({@code failure} isn't null), the steps' failures are suppressed
   * in it, and the test's own is reported. Otherwise the first step's failure is thrown, with the later ones suppressed.
   */
  private static void cleanUp(@Nullable Throwable failure, List<org.junit.jupiter.api.function.Executable> steps)
      throws Exception {
    Throwable first = failure;
    for (org.junit.jupiter.api.function.Executable step : steps) {
      try {
        step.execute();
      } catch (Throwable e) {
        if (first == null) {
          first = e;
        } else {
          first.addSuppressed(e);
        }
      }
    }
    if (failure == null && first != null) {
      if (first instanceof Exception e) {
        throw e;
      }
      if (first instanceof Error e) {
        throw e;
      }
      throw new AssertionError(first);
    }
  }

  private static long mappings(ClusterExecutor.Node node) {
    return count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId());
  }

  /**
   * Both cleanups of one node at once, its loss hook's and the voters' delete hook's: the first holds its COMMIT, the
   * second waits for its row lock, then finds no row, and does nothing. Released once.
   */
  @Test
  void bothCleanupsOfANodeReleaseItOnce() throws Exception {
    ClusterExecutor executor = started("it-a", builder -> builder.flowTypes());
    ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
    MySqlFLockerEngine flocker = new MySqlFLockerEngine(pool, TABLES.flocker());
    for (long key : List.of(910_001L, 910_002L, 910_003L)) {
      await(GuardedTransactions.run(pool, tx -> flocker.createLockedLeaf(tx, key, node.lockId()).mapEmpty()));
    }
    MySQLConnectOptions direct = Objects.requireNonNull(options);
    try (FaultProxy first = new FaultProxy(direct.getHost(), direct.getPort())) {
      Pool firstPool = proxiedPool(direct, first);
      FaultProxy.Hold held = first.holdCommit(CLEANUP);
      List<Future<Void>> cleanups = new ArrayList<>();
      Throwable failure = null;
      try {
        Future<Void> one = GuardedTransactions.run(firstPool, tx -> executor.releaseNode(tx, node.nodeId()));
        cleanups.add(one);
        held.reached.get(30, TimeUnit.SECONDS);
        Future<Void> other = GuardedTransactions.run(pool, tx -> executor.releaseNode(tx, node.nodeId()));
        cleanups.add(other);
        awaitLockWait();
        assertFalse(other.isComplete(), "the second waits for the first's row lock");
        held.release();
        await(one);
        await(other);
      } catch (Throwable e) {
        failure = e;
        throw e;
      } finally {
        // POST-05: whatever failed above, let the held COMMIT through and both transactions settle before the pool
        // closes. Otherwise the close waits on them, and its timeout is reported instead of the failure.
        List<org.junit.jupiter.api.function.Executable> steps = new ArrayList<>();
        steps.add(held::release);
        for (Future<Void> cleanup : cleanups) {
          steps.add(() -> await(cleanup.transform(settled -> Future.<Void>succeededFuture())));
        }
        steps.add(() -> await(firstPool.close()));
        cleanUp(failure, steps);
      }
    }
    for (long key : List.of(910_001L, 910_002L, 910_003L)) {
      assertEquals(
          1,
          count(
              "SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NULL"
                  + " AND ownership_generation = 2",
              key),
          "released once: " + key);
      sql(TABLES.render("DELETE FROM {flocker_resource} WHERE resource_id = " + key));
    }
    assertEquals(0, mappings(node));
    assertEquals(0, lockRows(pool, node));
  }

  /**
   * Shutdown while a first acquisition that writes the Flow's checkpoint is pending: once its COMMIT goes through, the
   * Flow doesn't start here, and is released, RUNNING at BEFORE_FLOW. Another executor resumes it after BEFORE_FLOW.
   */
  @Test
  void shutdownWaitsForAPendingFirstAcquisitionWithItsCheckpointAndReleasesIt() throws Exception {
    AtomicReference<String> acquiredFlowId = new AtomicReference<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        proxy -> {},
        builder -> early(observed).accept(builder.drainTimeout(Duration.ofSeconds(30))),
        (executor, proxy) -> {
          FaultProxy.Hold commit = proxy.holdCommit(FIRST_ACQUISITION);
          String flowId = submitted(new ClusterItFlow(1));
          executor.requestPickUp();
          acquiredFlowId.set(flowId);
          commit.reached.get(30, TimeUnit.SECONDS);
          CompletableFuture<Void> shutdown = executor.shutdown();
          Thread.sleep(1_000);
          assertFalse(shutdown.isDone(), "shutdown waits for the pending acquisition");
          commit.release();
          shutdown.get(60, TimeUnit.SECONDS);
          StoredFlow stored = Objects.requireNonNull(stored(executor, flowId));
          assertEquals(FlowStatus.RUNNING, stored.status());
          assertEquals(Checkpoint.BEFORE_FLOW, stored.at());
          assertEquals(2, stored.version());
          assertEquals(
              0,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
                  flowKey(flowId)),
              "released");
          assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a");
          assertEquals(List.of(true), firstCheckpoints(observed, flowId));
        });

    String flowId = Objects.requireNonNull(acquiredFlowId.get());
    ClusterExecutor other = started("it-b");
    awaitTrue(() -> status(other, flowId) == FlowStatus.FINISHED, "finished by another executor");
    assertEquals(List.of(true), ClusterItFlow.A_RESUMED);
    assertFinishedOnce(other, flowId);
  }

  /**
   * With checkpoints of its own, or the last step's save not merged, the acquisition still writes BEFORE_FLOW, and
   * the Flow's record ends at the version it would without it.
   */
  @Test
  void theFirstCheckpointWorksWithCustomCheckpointsAndUnmergedSaves() throws Exception {
    List<Consumer<ClusterExecutor.Builder>> configurations =
        List.of(builder -> builder.checkpoints(BEFORE_STEPS), builder -> builder.mergeLastStepSave(false));
    for (Consumer<ClusterExecutor.Builder> configuration : configurations) {
      long[] versions = new long[2];
      for (boolean on : new boolean[] {false, true}) {
        resetRuns();
        RecordingClusterObserver observed = new RecordingClusterObserver();
        ClusterExecutor executor =
            started(
                "it-" + on,
                builder -> configuration.accept(observed.observing(builder).firstCheckpointInAcquisition(on)));
        Execution<ClusterItFlow> running = run(executor, new ClusterItFlow(1));
        assertEquals("ab", running.getFuture().get(30, TimeUnit.SECONDS).trail);
        String flowId = running.getFlowId().toString();
        awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
        versions[on ? 1 : 0] = Objects.requireNonNull(stored(executor, flowId)).version();
        assertEquals(List.of(on), firstCheckpoints(observed, flowId));
        assertEquals(List.of(false), ClusterItFlow.A_RESUMED);
        assertFinishedOnce(executor, flowId);
        executor.shutdown().get(60, TimeUnit.SECONDS);
        executors.remove(executor);
      }
      assertEquals(versions[0], versions[1], "committed checkpoints, without and with it");
    }
  }

  // ---------------- Unknown commit outcomes ----------------

  /** A first acquisition's transaction, of a submitted Flow: it creates the Flow's resource, locked. */
  private static final String FIRST_ACQUISITION = TABLES.render("INSERT INTO {flocker_resource} ");

  /** The pick-up's transaction: its read of the Flow's row, {@code MySqlFlowStore.getForUpdate}. */
  private static final String PICK_UP = "WHERE flow_key = ? FOR UPDATE";

  /**
   * F-Locker's fence, on its resource table: after a pick-up's lost commit, the first is recovery's release.
   * Ephemra's node fence sends the same {@code SET}, on its node table.
   */
  /** A final save's first statement. */
  private static final String FINAL_DELETE =
      TABLES.render(
          "DELETE FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?");
  private static final String FENCE = TABLES.render("UPDATE {flocker_resource} SET fence_count = fence_count + 1");
  /**
   * A release's one statement (FIX-07), F-Locker's {@code releaseStandalone}: saves don't send it, nor does the
   * node's cleanup, whose unlock selects by lock.
   */
  private static final String RELEASE =
      TABLES.render(
          "UPDATE {flocker_resource} SET lock_id = NULL, ownership_generation = ownership_generation + 1"
              + " WHERE resource_id = ?");

  /**
   * A submitted Flow's first acquisition committed, its acknowledgement lost: its resource exists, owned by the
   * tentative token. Nothing is started from it; recovery releases exactly that token, and the Flow, still SUBMITTED,
   * is acquired again, with its resource there already, and runs once from the beginning.
   */
  @Test
  void aFirstAcquisitionWhoseCommitReplyIsLostIsReleasedAndRunOnce() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, true);
  }

  /**
   * A first acquisition whose COMMIT never reached the server: its resource is gone with it. The next one creates it
   * again, with the tentative token's generation: only the reservation keeps it from starting before recovery's
   * release of that token is through.
   */
  @Test
  void aFirstAcquisitionWhoseCommitIsDroppedIsDoneAgain() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, true);
  }

  /**
   * A pick-up whose commit happened, its acknowledgement lost: the executor holds the Flow without knowing it. No
   * execution starts from it; recovery releases exactly the tentative token, and a later pick-up resumes the Flow:
   * step b runs once. Recovery's release is held while pick-up rounds run, which must not acquire the Flow.
   */
  @Test
  void aPickUpWhoseCommitReplyIsLostIsReleasedAndResumedOnce() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, false);
  }

  /**
   * A pick-up whose COMMIT never reached the server: rolled back. Recovery's release of the tentative token is a
   * no-op, but while it's pending, the Flow is unowned and due: pick-up rounds must not acquire it, as the next
   * acquisition gets the tentative token's generation again, and the pending release would release it. Recovery's
   * release is held while rounds run, so they would: only the reservation keeps them apart. The Flow is then
   * resumed once.
   */
  @Test
  void aPickUpWhoseCommitIsDroppedIsAcquiredAgainAndResumedOnce() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, false);
  }

  /**
   * FIX-12C: a first acquisition that wrote the Flow's BEFORE_FLOW checkpoint committed, its acknowledgement lost. The
   * Flow is RUNNING at BEFORE_FLOW, held by the tentative token: recovery releases it, and the next acquisition, a
   * pick-up, resumes it after BEFORE_FLOW, wasResumed() true. Step a runs once.
   */
  @Test
  void aFirstAcquisitionWithItsCheckpointWhoseCommitReplyIsLostIsResumedOnce() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, true, true);
  }

  /**
   * FIX-12C: a first acquisition that wrote the Flow's BEFORE_FLOW checkpoint, its COMMIT never reaching the server:
   * nothing of it committed, the checkpoint included. The next acquisition is a first one again, and writes it.
   */
  @Test
  void aFirstAcquisitionWithItsCheckpointWhoseCommitIsDroppedIsDoneAgain() throws Exception {
    acquisitionWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, true, true);
  }

  private void acquisitionWithUnknownOutcome(FaultProxy.Fault fault, boolean first) throws Exception {
    acquisitionWithUnknownOutcome(fault, first, false);
  }

  /**
   * @param first whether the Flow was never acquired, only submitted; otherwise it ran step a, and was released
   * @param early whether acquisitions write a submitted Flow's BEFORE_FLOW checkpoint (FIX-12C)
   */
  private void acquisitionWithUnknownOutcome(FaultProxy.Fault fault, boolean first, boolean early) throws Exception {
    String flowId = first ? submitted(new ClusterItFlow(1)) : releasedFlow();
    long flowKey = flowKey(flowId);
    // None if there's no resource
    String generationOf =
        "SELECT COALESCE(MAX(ownership_generation), 0) FROM {flocker_resource} WHERE resource_id = ?";
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxy(
        fault,
        first ? FIRST_ACQUISITION : PICK_UP,
        RELEASE,
        builder -> observed.observing(builder).firstCheckpointInAcquisition(early),
        (executor, applied, recovery) -> {
          applied.get(30, TimeUnit.SECONDS);
          // Recovery's release, held before its UPDATE reaches the database
          Objects.requireNonNull(recovery).reached.get(30, TimeUnit.SECONDS);
          long generation = count(generationOf, flowKey);
          long rounds = executor.pickUpRounds();
          awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds while recovery is held");
          // None acquired it: the uncertain acquisition's reservation still covers the Flow
          assertEquals(generation, count(generationOf, flowKey), "acquired while recovery was pending");
          assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a, while recovery was pending");
          assertEquals(0, ClusterItFlow.B_RUNS.get(), "step b, while recovery was pending");
          assertEquals(1, executor.reservedFlows());

          recovery.release();
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished after recovery");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(first ? 1 : 0, ClusterItFlow.A_RUNS.get(), "step a, run before the pick-up if released");
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
          assertSettled(executor, flowId);

          // The unknown acquisition, then one that worked; recovery's release of the tentative token between
          List<ClusterObserver.Acquisition.Outcome> outcomes =
              observed.of(ClusterObserver.Acquisition.class).stream()
                  .filter(acquisition -> acquisition.flowId().equals(flowId))
                  .map(ClusterObserver.Acquisition::outcome)
                  .toList();
          assertEquals(
              List.of(
                  ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN, ClusterObserver.Acquisition.Outcome.ACQUIRED),
              outcomes);
          ClusterObserver.Release recovered = observed.of(ClusterObserver.Release.class).get(0);
          assertEquals(ClusterObserver.Release.Reason.UNKNOWN_OUTCOME_RECOVERY, recovered.reason());
          // The reply was lost, so the tentative token held: released. A dropped commit left nothing to release
          assertEquals(
              fault == FaultProxy.Fault.LOSE_COMMIT_REPLY
                  ? ClusterObserver.Release.Outcome.RELEASED
                  : ClusterObserver.Release.Outcome.NOTHING_TO_RELEASE,
              recovered.outcome());
          if (early && first) {
            boolean committed = fault == FaultProxy.Fault.LOSE_COMMIT_REPLY;
            // The unknown one wrote it, maybe committed; the next writes it only if the Flow was still SUBMITTED
            assertEquals(
                List.of(true, !committed),
                observed.of(ClusterObserver.Acquisition.class).stream()
                    .filter(acquisition -> acquisition.flowId().equals(flowId))
                    .map(ClusterObserver.Acquisition::firstCheckpoint)
                    .toList());
            assertEquals(List.of(committed), ClusterItFlow.A_RESUMED, "step a resumed after BEFORE_FLOW");
          }
        });
  }

  // ---------------- Unknown outcomes of saves ----------------

  /** A save's transaction: the store's UPDATE of the Flow's row. */
  private static final String SAVE = "UPDATE " + ClusterTables.quote(TABLES.flows().flow()) + " SET";

  /** The default checkpoints: after each Step iteration, so a save follows each Step. */
  private static final Set<Checkpoint> AFTER_ITERATIONS = FlowerPersistence.DEFAULT_CHECKPOINTS;

  /**
   * Before each Step, and no save after one: the save following the last Step is the final one, FINISHED, and the
   * last checkpoint before it is before that Step.
   */
  private static final Set<Checkpoint> BEFORE_STEPS =
      Set.of(Checkpoint.BEFORE_FLOW, Checkpoint.BEFORE_STEP, Checkpoint.AFTER_FLOW, Checkpoint.FLOW_EXCEPTION);

  /** The checkpoint after step b committed, its reply lost: resumed from it, so only c remains to run. */
  @Test
  void aCheckpointWhoseCommitReplyIsLostIsResumedFromIt() throws Exception {
    saveWithUnknownOutcome(AFTER_ITERATIONS, "b", FaultProxy.Fault.LOSE_COMMIT_REPLY, 1, 1, 1);
  }

  /** The checkpoint after step b rolled back: resumed from the one after a, so b runs again, on a's state. */
  @Test
  void aCheckpointWhoseCommitIsDroppedIsResumedFromThePreviousOne() throws Exception {
    saveWithUnknownOutcome(AFTER_ITERATIONS, "b", FaultProxy.Fault.DROP_COMMIT, 1, 2, 1);
  }

  /** The final save committed, its reply lost: the Flow is FINISHED, its resource deleted; nothing resumes it. */
  @Test
  void aFinishWhoseCommitReplyIsLostStaysFinished() throws Exception {
    saveWithUnknownOutcome(BEFORE_STEPS, "c", FaultProxy.Fault.LOSE_COMMIT_REPLY, 1, 1, 1);
  }

  /** The final save rolled back: resumed from the checkpoint before c, so c runs again, and the Flow finishes. */
  @Test
  void aFinishWhoseCommitIsDroppedIsResumedAndFinished() throws Exception {
    saveWithUnknownOutcome(BEFORE_STEPS, "c", FaultProxy.Fault.DROP_COMMIT, 1, 1, 2);
  }

  /**
   * Starts a {@link ClusterItThreeStepFlow} saving at {@code checkpoints}, and cuts the commit of the save following
   * {@code step}: the step arms the proxy just before it returns, so no other save can be the one cut. The
   * execution fails with the unknown outcome, without recording a failure; recovery releases its Flow, unless
   * finished, and the executor resumes it from the checkpoint that actually committed. Each step must have run as
   * often as given, and the state must be a, b and c's, once each.
   */
  private void saveWithUnknownOutcome(
      Set<Checkpoint> checkpoints, String step, FaultProxy.Fault fault, int aRuns, int bRuns, int cRuns)
      throws Exception {
    withProxiedExecutor(
        proxy -> {},
        builder -> builder.flowTypes(ClusterItThreeStepFlow.class).checkpoints(checkpoints),
        (executor, proxy) -> {
          ClusterItThreeStepFlow.reset();
          AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
          ClusterItThreeStepFlow.BEFORE_RETURNING.put(step, () -> applied.set(proxy.arm(fault, SAVE)));
          Execution<ClusterItThreeStepFlow> running = run(executor, new ClusterItThreeStepFlow());
          String flowId = running.getFlowId().toString();

          ExecutionException e =
              assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
          assertTrue(hasCause(e, CommitOutcomeUnknownException.class), causes(e));
          Objects.requireNonNull(applied.get(), "the proxy wasn't armed").get(30, TimeUnit.SECONDS);

          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
          // Nothing more: no further pick-up resumes it
          long rounds = executor.pickUpRounds();
          awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds after it finished");
          StoredFlow finished = Objects.requireNonNull(stored(executor, flowId));
          assertEquals(FlowStatus.FINISHED, finished.status(), "never FAILED");
          assertEquals("abc", threeStepState(finished).trail);
          assertEquals(aRuns, ClusterItThreeStepFlow.A_RUNS.get(), "step a");
          assertEquals(bRuns, ClusterItThreeStepFlow.B_RUNS.get(), "step b");
          assertEquals(cRuns, ClusterItThreeStepFlow.C_RUNS.get(), "step c");
          assertSettled(executor, flowId);
        });
  }

  // ---------------- The final save made in place of the last step's ----------------

  private static final Consumer<ClusterExecutor.Builder> MERGING =
      builder -> builder.flowTypes(ClusterItEndingFlow.class).mergeLastStepSave(true);

  /** Committed, its reply lost: finished, with the last iteration's outcome, and nothing runs again. */
  @Test
  void aMergedFinishWhoseCommitReplyIsLostStaysFinished() throws Exception {
    mergedFinishWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, 3, 3);
  }

  /** Rolled back: resumed from the save before it, so only the last iteration runs again. */
  @Test
  void aMergedFinishWhoseCommitIsDroppedRunsTheLastIterationAgain() throws Exception {
    mergedFinishWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, 3, 4);
  }

  /** The save before it is BEFORE_FLOW's. */
  @Test
  void aOneStepFlowsDroppedMergedFinishRunsItsStepAgain() throws Exception {
    mergedFinishWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, 1, 2);
  }

  private void mergedFinishWithUnknownOutcome(FaultProxy.Fault fault, int iterations, int runs) throws Exception {
    withProxiedExecutor(
        proxy -> {},
        MERGING,
        (executor, proxy) -> {
          AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
          ClusterItEndingFlow.reset(() -> applied.set(proxy.arm(fault, SAVE)));
          Execution<ClusterItEndingFlow> running = run(executor, new ClusterItEndingFlow(iterations, 0));
          String flowId = running.getFlowId().toString();
          ExecutionException e =
              assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
          assertTrue(hasCause(e, CommitOutcomeUnknownException.class), causes(e));
          Objects.requireNonNull(applied.get(), "the proxy wasn't armed").get(30, TimeUnit.SECONDS);
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
          long rounds = executor.pickUpRounds();
          awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds after it finished");
          assertEnded(executor, flowId, iterations + 2, runs);
        });
  }

  /** Shut down while the last step runs, so before its save: another executor runs that step again. */
  @Test
  void aShutdownBeforeTheMergedFinishRunsTheLastStepAgainElsewhere() throws Exception {
    ClusterExecutor first = started("it-a", MERGING);
    AtomicReference<CompletableFuture<Void>> shutdown = new AtomicReference<>();
    ClusterItEndingFlow.reset(
        () -> {
          shutdown.set(first.shutdown());
          try {
            Thread.sleep(30_000);
            throw new IllegalStateException("not interrupted by the shutdown");
          } catch (InterruptedException e) {
            // The engine's scheduler is stopped: the step returns, and nothing follows it here
          }
        });
    Execution<ClusterItEndingFlow> running = run(first, new ClusterItEndingFlow(2, 0));
    String flowId = running.getFlowId().toString();
    assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
    Objects.requireNonNull(shutdown.get()).get(60, TimeUnit.SECONDS);
    assertEquals(FlowStatus.RUNNING, status(first, flowId));

    ClusterExecutor second = started("it-b", MERGING);
    awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the other executor");
    assertEnded(second, flowId, 4, 3);
  }

  /** Unlocked while the last step runs, as by a cleanup of the node: refused, and that step runs again once acquired. */
  @Test
  void aMergedFinishWithoutOwnershipIsRefused() throws Exception {
    ClusterExecutor executor = started("it-a", MERGING);
    ClusterItEndingFlow.reset(
        () -> {
          try {
            sql(TABLES.render("UPDATE {flocker_resource} SET lock_id = NULL"));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
    Execution<ClusterItEndingFlow> running = run(executor, new ClusterItEndingFlow(2, 0));
    String flowId = running.getFlowId().toString();
    ExecutionException e =
        assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
    assertTrue(hasCause(e, OwnershipLostException.class), causes(e));
    awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished after being acquired again");
    assertEnded(executor, flowId, 4, 3);
  }

  /** Saved before its delay, with its due time: shut down during it, the step doesn't run again elsewhere. */
  @Test
  void aDelayedEndIsSavedBeforeItsDelay() throws Exception {
    ClusterItEndingFlow.reset(null);
    ClusterExecutor first = started("it-a", MERGING);
    String flowId = run(first, new ClusterItEndingFlow(1, 3_000)).getFlowId().toString();
    awaitTrue(() -> delayed(first, flowId), "saved with a due time");
    first.shutdown().get(60, TimeUnit.SECONDS);
    ClusterExecutor second = started("it-b", MERGING);
    awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the other executor");
    assertEnded(second, flowId, 4, 1);
  }

  /** Another profile, attached by default, though with a function for FLOW_EXCEPTION and BEFORE_FLOW only. */
  @Test
  void anotherProfileKeepsTheLastStepsSave() throws Exception {
    ClusterItEndingFlow.reset(null);
    ClusterExecutor executor = built("it-a", MERGING);
    executor.engine().registerEventProfile(ClusterItBrokenCleanup.class, true);
    executor.start().get(30, TimeUnit.SECONDS);
    Execution<ClusterItEndingFlow> running = run(executor, new ClusterItEndingFlow(1, 0));
    running.getFuture().get(30, TimeUnit.SECONDS);
    assertEnded(executor, running.getFlowId().toString(), 4, 1);
  }

  /** Finished at {@code version}, one more than its saves, its step having run {@code runs} times. */
  private static void assertEnded(ClusterExecutor executor, String flowId, long version, int runs) throws Exception {
    StoredFlow stored = Objects.requireNonNull(stored(executor, flowId));
    assertEquals(FlowStatus.FINISHED, stored.status());
    assertEquals(version, stored.version());
    assertEquals(runs, ClusterItEndingFlow.RUNS.get(), "the step's runs");
    assertSettled(executor, flowId);
  }

  // ---------------- Unknown outcomes of FAILED records ----------------

  /**
   * The FLOW_EXCEPTION save, FAILED, committed with its reply lost: final, its resource deleted. The Flow's error
   * carries the unknown outcome, suppressed, so no other failure is recorded; nothing resumes it.
   */
  @Test
  void aFlowExceptionSaveWhoseReplyIsLostStaysFailed() throws Exception {
    failureWithUnknownOutcome(false, FaultProxy.Fault.LOSE_COMMIT_REPLY, 1);
  }

  /**
   * The FLOW_EXCEPTION save rolled back: the Flow is released at its last checkpoint, after a, and resumed; b fails
   * again, and this time its FLOW_EXCEPTION save commits.
   */
  @Test
  void aFlowExceptionSaveWhoseCommitIsDroppedFailsAgainWhenResumed() throws Exception {
    failureWithUnknownOutcome(false, FaultProxy.Fault.DROP_COMMIT, 2);
  }

  /**
   * {@code FlowStore.fail}, after the Flow ended, committed with its reply lost: final, its resource deleted. The
   * Flow's error is its own; the unknown outcome is only logged. Nothing resumes it.
   */
  @Test
  void aFailWriteWhoseReplyIsLostStaysFailed() throws Exception {
    failureWithUnknownOutcome(true, FaultProxy.Fault.LOSE_COMMIT_REPLY, 1);
  }

  /**
   * {@code FlowStore.fail} rolled back: the Flow is released at its last checkpoint, after a, and resumed; b fails
   * again, and this time its failure is recorded.
   */
  @Test
  void aFailWriteWhoseCommitIsDroppedFailsAgainWhenResumed() throws Exception {
    failureWithUnknownOutcome(true, FaultProxy.Fault.DROP_COMMIT, 2);
  }

  /**
   * Starts a {@link ClusterItThreeStepFlow} whose step b fails, and cuts the commit of the write recording its
   * failure: the FLOW_EXCEPTION save, or with {@code brokenCleanup}, {@code FlowStore.fail}, as the Flow's failing
   * cleanup skips that save. Step b arms the proxy just before it throws, and no other write follows it. The Flow
   * must end FAILED, with b's failure, b having run {@code bRuns} times and c never; nothing may be left held.
   *
   * <p>Only the FLOW_EXCEPTION save's unknown outcome reaches the Flow's error, suppressed: {@code FlowStore.fail}
   * runs after the Flow ended, so its error is only logged.
   */
  private void failureWithUnknownOutcome(boolean brokenCleanup, FaultProxy.Fault fault, int bRuns)
      throws Exception {
    withProxiedExecutor(
        proxy -> {},
        builder -> builder.flowTypes(ClusterItThreeStepFlow.class),
        (executor, proxy) -> {
          ClusterItThreeStepFlow.reset();
          ClusterItThreeStepFlow.FAILING.add("b");
          ClusterItBrokenCleanup.BROKEN.set(brokenCleanup);
          AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
          ClusterItThreeStepFlow.BEFORE_RETURNING.put("b", () -> applied.set(proxy.arm(fault, SAVE)));
          Execution<ClusterItThreeStepFlow> running = run(executor, new ClusterItThreeStepFlow());
          String flowId = running.getFlowId().toString();

          ExecutionException e =
              assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
          // b's failure stays the Flow's own: the rest is at most suppressed
          assertTrue(hasCause(e, ClusterItThreeStepFlow.StepFailure.class), causes(e));
          assertFalse(hasCause(e, CommitOutcomeUnknownException.class), causes(e));
          assertEquals(!brokenCleanup, hasCauseOrSuppressed(e, CommitOutcomeUnknownException.class), causes(e));
          assertEquals(brokenCleanup, hasCauseOrSuppressed(e, ClusterItBrokenCleanup.CleanupFailure.class), causes(e));
          Objects.requireNonNull(applied.get(), "the proxy wasn't armed").get(30, TimeUnit.SECONDS);

          awaitTrue(() -> status(executor, flowId) == FlowStatus.FAILED, "failed");
          long rounds = executor.pickUpRounds();
          awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds after it failed");
          StoredFlow failed = Objects.requireNonNull(stored(executor, flowId));
          assertEquals(FlowStatus.FAILED, failed.status());
          // FlowStore.fail records the failure next to the record; a FLOW_EXCEPTION save, in its checkpoint
          String failure;
          if (brokenCleanup) {
            assertNull(failed.at());
            assertNull(failed.checkpoint());
            failure = Objects.requireNonNull(failed.failure(), "no failure recorded");
          } else {
            assertEquals(Checkpoint.FLOW_EXCEPTION, failed.at());
            assertNull(failed.failure());
            PersistentStateMapping mapping =
                Objects.requireNonNull(PersistentStateMapping.of(ClusterItThreeStepFlow.class));
            byte[] checkpoint = Objects.requireNonNull(failed.checkpoint(), "no checkpoint");
            failure = Objects.requireNonNull(
                mapping.serializer().deserializeCheckpoint(checkpoint).error(), "no error in the checkpoint");
          }
          assertTrue(failure.contains("step b fails"), failure);
          assertEquals(1, ClusterItThreeStepFlow.A_RUNS.get(), "step a");
          assertEquals(bRuns, ClusterItThreeStepFlow.B_RUNS.get(), "step b");
          assertEquals(0, ClusterItThreeStepFlow.C_RUNS.get(), "step c");
          assertSettled(executor, flowId);
        });
  }

  /** Whether {@code error}, its causes or their suppressed exceptions, at any depth, include a {@code type}. */
  private static boolean hasCauseOrSuppressed(Throwable error, Class<? extends Throwable> type) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    Deque<Throwable> pending = new ArrayDeque<>(List.of(error));
    while (!pending.isEmpty()) {
      Throwable next = pending.pop();
      if (!seen.add(next)) {
        continue;
      }
      if (type.isInstance(next)) {
        return true;
      }
      if (next.getCause() != null) {
        pending.push(next.getCause());
      }
      for (Throwable suppressed : next.getSuppressed()) {
        pending.push(suppressed);
      }
    }
    return false;
  }

  // ---------------- Unknown outcomes of releases ----------------

  /** The release committed, its reply lost: retried with the same token, which finds nothing left to release. */
  @Test
  void aReleaseWhoseReplyIsLostIsRetriedAsANoOp() throws Exception {
    releaseWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, false);
  }

  /** The release rolled back: retried with the same token, which releases the Flow. */
  @Test
  void aReleaseWhoseCommitIsDroppedIsRetried() throws Exception {
    releaseWithUnknownOutcome(FaultProxy.Fault.DROP_COMMIT, false);
  }

  /**
   * The release committed, its reply lost, and another executor acquires the Flow before the retry fences: the
   * retry's token is stale, so it leaves the newer owner's ownership alone.
   */
  @Test
  void aRetriedReleaseLeavesANewerAcquisitionAlone() throws Exception {
    releaseWithUnknownOutcome(FaultProxy.Fault.LOSE_COMMIT_REPLY, true);
  }

  /**
   * Starts a {@link ClusterItFlow} on a proxied executor, waits for it to wait out its delay after step a, and
   * shuts the executor down: its execution ends without finishing the Flow, so its token is released, and that
   * release's commit is cut. Shutdown waits for the retries; the Flow must be released exactly once, by its token,
   * advancing the generation once. Then another executor finishes it, running each step once.
   *
   * <p>The retry's release is held, by a hold set before the cut, so it's always caught: a lost reply's retry
   * changes nothing, so only the hold shows it ran.
   *
   * @param racing whether to keep the retry held until the other executor has acquired the Flow, and is running
   *     step b: the retry must then change nothing, neither the owner nor the generation
   */
  private void releaseWithUnknownOutcome(FaultProxy.Fault fault, boolean racing) throws Exception {
    withProxiedExecutor(
        proxy -> {},
        builder -> builder.drainTimeout(Duration.ofSeconds(60)),
        (executor, proxy) -> {
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          String flowId = run(executor, new ClusterItFlow(1_000)).getFlowId().toString();
          awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
          long flowKey = flowKey(flowId);
          long generation =
              count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey);
          String generationOf = "SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?";

          // The retry's release is held, set before the cut: proof the retry ran, and room for the race
          FaultProxy.ArmedThenHeld armed = proxy.armThenHold(fault, RELEASE, RELEASE);
          CompletableFuture<Void> shutdown = executor.shutdown();
          armed.applied().get(30, TimeUnit.SECONDS);
          FaultProxy.Hold held = armed.then();
          held.reached.get(30, TimeUnit.SECONDS);
          if (fault == FaultProxy.Fault.LOSE_COMMIT_REPLY) {
            assertEquals(
                0,
                count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
                    flowKey),
                "released by the attempt whose reply was lost");
            assertEquals(generation + 1, count(generationOf, flowKey));
          } else {
            assertEquals(
                1,
                count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?"
                    + " AND ownership_generation = ?",
                    flowKey, node.lockId(), generation),
                "the dropped attempt rolled back");
          }
          assertFalse(shutdown.isDone(), "shutdown waits for the retry");

          if (!racing) {
            held.release();
            shutdown.get(90, TimeUnit.SECONDS);
            assertEquals(generation + 1, count(generationOf, flowKey), "released by exactly one committed release");
            assertEquals(
                0,
                count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
                    flowKey));
            assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
            assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
            ClusterExecutor second = started("it-b");
            awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the other executor");
            assertFinishedOnce(second, flowId);
            return;
          }

          CountDownLatch gate = new CountDownLatch(1);
          ClusterItFlow.bGate = gate;
          try {
            ClusterExecutor second = started("it-b");
            awaitTrue(() -> ClusterItFlow.B_RUNS.get() == 1, "step b running on the other executor");
            ClusterExecutor.Node newer = Objects.requireNonNull(second.currentNode());
            assertEquals(
                1,
                count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?",
                    flowKey, newer.lockId()),
                "acquired by the other executor");
            long newerGeneration = count(generationOf, flowKey);
            // Released once, by the first attempt, then acquired
            assertEquals(generation + 2, newerGeneration, "a newer generation");

            held.release();
            shutdown.get(90, TimeUnit.SECONDS);
            assertEquals(
                1,
                count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?"
                    + " AND ownership_generation = ?",
                    flowKey, newer.lockId(), newerGeneration),
                "the retry left the newer ownership alone");
            assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
            assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
            assertEquals(1, second.reservedFlows(), "still run by the other executor");

            gate.countDown();
            awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by the other executor");
            assertFinishedOnce(second, flowId);
          } finally {
            gate.countDown();
            ClusterItFlow.bGate = null;
          }
        });
  }

  /**
   * Every attempt to release a Flow fails, until {@code releaseAttempts} run out, while the executor stays up: the
   * Flow is left held by its lock, with no reservation, an orphan nothing picks up. The sweep releases it, with the
   * node never lost, and the executor resumes it.
   *
   * <p>The save after step b is dropped, so the execution ends without finishing its Flow; then each release
   * attempt is dropped too. The save fences the Flow's resource, and a release is one conditional UPDATE of it
   * (FIX-07): two statements, so the proxy cuts the save by the fence, holds the first release until it's armed for
   * the releases, and cuts each. The sweep is the executor's own, run once by the test rather than by its timer, so
   * the orphan can be checked first.
   */
  @Test
  void aReleaseGivenUpIsLeftToTheSweep() throws Exception {
    int releaseAttempts = 3;
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        proxy -> {},
        builder ->
            observed.observing(builder).flowTypes(ClusterItThreeStepFlow.class).releaseAttempts(releaseAttempts),
        (executor, proxy) -> {
          ClusterItThreeStepFlow.reset();
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          AtomicReference<FaultProxy.ArmedThenHeld> saveDropped = new AtomicReference<>();
          ClusterItThreeStepFlow.BEFORE_RETURNING.put(
              "b", () -> saveDropped.set(proxy.armThenHold(FaultProxy.Fault.DROP_COMMIT, FENCE, RELEASE)));
          Execution<ClusterItThreeStepFlow> running = run(executor, new ClusterItThreeStepFlow());
          String flowId = running.getFlowId().toString();

          ExecutionException e =
              assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
          assertTrue(hasCause(e, CommitOutcomeUnknownException.class), causes(e));
          // The save, then every release attempt: the first held until the releases are armed
          FaultProxy.ArmedThenHeld dropped = Objects.requireNonNull(saveDropped.get(), "the proxy wasn't armed");
          dropped.applied().get(30, TimeUnit.SECONDS);
          dropped.then().reached.get(30, TimeUnit.SECONDS);
          CompletableFuture<Void> releasesDropped =
              proxy.arm(FaultProxy.Fault.DROP_COMMIT, RELEASE, releaseAttempts);
          dropped.then().release();
          releasesDropped.get(30, TimeUnit.SECONDS);
          awaitTrue(() -> executor.reservedFlows() == 0, "the release given up");
          ClusterObserver.Release givenUp = observed.of(ClusterObserver.Release.class).get(0);
          assertEquals(flowId, givenUp.flowId());
          assertEquals(ClusterObserver.Release.Reason.EXECUTION_ENDED, givenUp.reason());
          assertEquals(ClusterObserver.Release.Outcome.GAVE_UP, givenUp.outcome());
          assertEquals(releaseAttempts, givenUp.attempts());
          assertEquals(
              Map.of(ClusterObserver.RetryReason.OUTCOME_UNKNOWN, releaseAttempts - 1), givenUp.retries());
          assertInstanceOf(CommitOutcomeUnknownException.class, givenUp.failure());

          // An orphan: held by this executor's lock, which nothing picks up, the node never lost
          long flowKey = flowKey(flowId);
          long fences = count("SELECT fence_count FROM {flocker_resource} WHERE resource_id = ?", flowKey);
          long rounds = executor.pickUpRounds();
          awaitTrue(() -> executor.pickUpRounds() >= rounds + 5, "pick-up rounds with the orphan");
          assertEquals(
              1,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ? AND fence_count = ?",
                  flowKey, node.lockId(), fences),
              "still held by this executor's lock, untouched");
          assertEquals(0, executor.reservedFlows());
          assertEquals(FlowStatus.RUNNING, status(executor, flowId));
          assertEquals(1, ClusterItThreeStepFlow.B_RUNS.get(), "not resumed: b ran only before its dropped save");
          assertNodeUp(executor, node);

          executor.sweep();
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "released by the sweep and resumed");
          ClusterObserver.Release swept = observed.of(ClusterObserver.Release.class).get(1);
          assertEquals(ClusterObserver.Release.Reason.SWEEP, swept.reason());
          assertEquals(ClusterObserver.Release.Outcome.RELEASED, swept.outcome());
          assertEquals(1, swept.attempts());
          StoredFlow finished = Objects.requireNonNull(stored(executor, flowId));
          assertEquals("abc", threeStepState(finished).trail);
          assertEquals(1, ClusterItThreeStepFlow.A_RUNS.get(), "step a");
          assertEquals(2, ClusterItThreeStepFlow.B_RUNS.get(), "step b: replayed after the dropped save");
          assertEquals(1, ClusterItThreeStepFlow.C_RUNS.get(), "step c");
          assertSettled(executor, flowId);
          assertNodeUp(executor, node);
        });
  }

  /** Whether {@code observed} reported {@code flowId} acquired. */
  private static boolean acquired(RecordingClusterObserver observed, String flowId) {
    return observed.of(ClusterObserver.Acquisition.class).stream()
        .anyMatch(
            acquisition -> acquisition.flowId().equals(flowId)
                && acquisition.outcome() == ClusterObserver.Acquisition.Outcome.ACQUIRED);
  }

  /** {@code executor} still has {@code node}: established, with its rows and lock, never lost. */
  private static void assertNodeUp(ClusterExecutor executor, ClusterExecutor.Node node) throws Exception {
    assertEquals(node, executor.currentNode(), "the same node");
    assertEquals(1, count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()));
    assertEquals(1, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
    assertEquals(1, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
  }

  // ---------------- Database unavailable during shutdown ----------------

  /**
   * An executor shut down while its database is unreachable, owning a Flow that waits out its delay: its drain
   * can't release the Flow, nor its node's loss hook, which is best effort, so the shutdown completes with the Flow
   * still held. With the quorum of two recommended in production, one voter can't delete its node: the Flow stays
   * held. Once a second voter joins, they delete the node: their delete hook releases its Flow and deletes its
   * executor row and lock, and one of them resumes the Flow from its checkpoint.
   */
  @Test
  void anExecutorShutDownWithoutItsDatabaseIsCleanedUpByTheVoters() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        proxy -> {},
        // A short drain: its release can't succeed anyway
        builder -> observed.observing(builder).ephemraConfig(quorumOfTwo).drainTimeout(Duration.ofSeconds(2)),
        (executor, proxy) -> {
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          // Due well after the executor is gone
          String flowId = run(executor, new ClusterItFlow(10_000)).getFlowId().toString();
          awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
          // Only now, so that it isn't the one to acquire the Flow
          ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo));
          long flowKey = flowKey(flowId);
          assertEquals(
              node.lockId(),
              count("SELECT lock_id FROM {flocker_resource} WHERE resource_id = ?", flowKey),
              "owned by the executor about to lose its database");

          proxy.down();
          // Every log of the executor's throws: its shutdown goes on regardless
          Logger executorLogger = Logger.getLogger(ClusterExecutor.class.getName());
          Filter filter = executorLogger.getFilter();
          AtomicInteger thrown = new AtomicInteger();
          executorLogger.setFilter(
              record -> {
                thrown.incrementAndGet();
                throw new IllegalStateException("A throwing logger");
              });
          try {
            executor.shutdown().get(60, TimeUnit.SECONDS);
          } finally {
            executorLogger.setFilter(filter);
          }
          assertTrue(thrown.get() > 0, "the executor logged");
          assertTrue(proxy.refused() > 0, "the executor tried to reach its database");
          // Its release given up, its retries cancelled by the shutdown or run out: settled, and reported once
          assertEquals(0, executor.reservedFlows(), "the release's reservation removed");
          List<ClusterObserver.Release> releases = observed.of(ClusterObserver.Release.class);
          assertEquals(1, releases.size(), releases.toString());
          assertEquals(flowId, releases.get(0).flowId());
          assertEquals(ClusterObserver.Release.Outcome.GAVE_UP, releases.get(0).outcome());
          assertNotNull(releases.get(0).failure());
          assertEquals(
              releases.get(0).attempts() - 1,
              releases.get(0).retries().values().stream().mapToInt(Integer::intValue).sum(),
              "a retry counted for each attempt after the first: none for a cancelled one");
          List<ClusterObserver.ShutdownPhase> phases = observed.of(ClusterObserver.ShutdownPhase.class);
          assertEquals(3, phases.size(), phases.toString());
          assertFalse(phases.get(1).completed(), "drained within the drain timeout: " + phases);
          // Nothing of it cleaned up: one voter isn't a quorum
          assertEquals(FlowStatus.RUNNING, status(second, flowId));
          assertEquals(
              1,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?",
                  flowKey, node.lockId()),
              "still held by the shut down executor's lock");
          assertEquals(1, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          assertEquals(1, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
          assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
          assertEquals(0, ClusterItFlow.B_RUNS.get(), "step b");

          ClusterExecutor third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo));
          // Voted out: the node's row, and in the delete hook's transaction its executor row and lock
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()) == 0,
              "the node deleted by the voters");
          assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));

          awaitTrue(() -> status(second, flowId) == FlowStatus.FINISHED, "finished by a voter");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(second, flowId))).trail);
          assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          awaitTrue(() -> second.reservedFlows() == 0 && third.reservedFlows() == 0, "reservations settled");
        });
  }

  // ---------------- Sustained contention ----------------

  /**
   * Many Flows picked up by executors of limited capacity, with small pick-up pages, while executors come and go.
   * They're submitted before any is due, all over a short window. Four executors compete for them, first acquisitions
   * all; half go straight on from b to c, half hold their execution for a while. Halfway, one
   * executor is shut down and another joins. On Galera, the executors alternate between two members.
   *
   * <p>Every Flow must finish once: FINISHED, with the trail "abc", and as many committed saves as a Flow run
   * without interruption, so no step's progress committed twice. A step runs again only for executions the shut down
   * executor still held, at most one step each. No executor holds more than its capacity, each one
   * running takes part, and nothing is left held.
   */
  @Test
  @Timeout(value = 300, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void manyFlowsUnderContentionEachFinishOnce() throws Exception {
    manyFlowsUnderContention(false);
  }

  /**
   * As {@link #manyFlowsUnderContentionEachFinishOnce}, each first acquisition writing its Flow's BEFORE_FLOW
   * checkpoint (FIX-12C): on Galera, acquisitions of a Flow on both members conflict at certification, one committing
   * its checkpoint; each Flow still finishes once, with the same committed checkpoints.
   */
  @Test
  @Timeout(value = 300, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void manyFlowsUnderContentionWithFirstCheckpointsInAcquisitionsEachFinishOnce() throws Exception {
    manyFlowsUnderContention(true);
  }

  /** No metrics observer and no poll during the test. A single request must drain more than one round. */
  @Test
  @Timeout(60)
  void adaptivePickUpResumesWhenCapacityReturns() throws Exception {
    ClusterExecutor worker =
        started("adaptive-alone", b -> b.flowTypes(ClusterItLoadFlow.class)
            .maxRunning(1).pollInterval(Duration.ofMinutes(5))
            .adaptivePickUp((id, members) -> new PickUpPeers.Position(2, 3)));
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      ids.add(submitted(new ClusterItLoadFlow(i, 0, 20)));
    }
    worker.requestPickUp();
    for (String id : ids) {
      awaitTrue(() -> status(worker, id) == FlowStatus.FINISHED, "drained with two absent peers");
    }
    assertEquals(ids.size(), worker.acquisitions());
    assertEquals(1, worker.peakAcquiring());
  }

  /**
   * A Flow whose acquisition failed is tried again, and acquired, by the next read of the same round: adaptive pick-up
   * remembers nothing across reads. The first acquisition's connection fails; no poll during the test, and no other
   * round reads them.
   */
  @Test
  @Timeout(60)
  void adaptivePickUpAcquiresAFlowWhoseAcquisitionFailedAtTheNextRead() throws Exception {
    failedAcquisitionRetriedInTheSameRound("adaptive-retry", 3);
  }

  /** As above with one Flow: the batch used up its read, and it's read again at once rather than at the next poll. */
  @Test
  @Timeout(60)
  void adaptivePickUpReadsAgainAfterTheOnlyFlowsAcquisitionFailed() throws Exception {
    failedAcquisitionRetriedInTheSameRound("adaptive-retry-one", 1);
  }

  private void failedAcquisitionRetriedInTheSameRound(String executorId, int flows) throws Exception {
    AtomicBoolean failNext = new AtomicBoolean(true);
    Pool failing =
        (Pool)
            java.lang.reflect.Proxy.newProxyInstance(
                Pool.class.getClassLoader(),
                new Class<?>[] {Pool.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("getConnection")
                      && (args == null || args.length == 0)
                      && acquiring()
                      && failNext.getAndSet(false)) {
                    return Future.failedFuture(new IllegalStateException("injected: no connection"));
                  }
                  try {
                    return method.invoke(pool, args);
                  } catch (java.lang.reflect.InvocationTargetException e) {
                    throw e.getCause();
                  }
                });
    RecordingClusterObserver seen = new RecordingClusterObserver();
    ClusterExecutor.Builder builder =
        configured(failing, executorId)
            .flowTypes(ClusterItLoadFlow.class)
            .maxRunning(10)
            .pickUpPageSize(8)
            .pollInterval(Duration.ofMinutes(5))
            .clusterObserver(seen)
            .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1));
    ClusterExecutor worker = builder.build();
    executors.add(worker);
    worker.start().get(30, TimeUnit.SECONDS);
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < flows; i++) {
      ids.add(submitted(new ClusterItLoadFlow(i, 0, 20)));
    }
    worker.requestPickUp();
    for (String id : ids) {
      awaitTrue(() -> status(worker, id) == FlowStatus.FINISHED, "every Flow finished, the failed one too");
    }
    assertFalse(failNext.get());
    List<Object> events = seen.events();
    List<ClusterObserver.Acquisition> acquisitions =
        events.stream()
            .filter(ClusterObserver.Acquisition.class::isInstance)
            .map(ClusterObserver.Acquisition.class::cast)
            .toList();
    assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, acquisitions.get(0).outcome());
    String failed = acquisitions.get(0).flowId();
    assertEquals(flows + 1, acquisitions.size(), acquisitions.toString());
    assertEquals(
        1,
        acquisitions.stream()
            .filter(a -> a.flowId().equals(failed) && a.outcome() == ClusterObserver.Acquisition.Outcome.ACQUIRED)
            .count());
    // All within the round that read them: it ends after its last acquisition
    int lastAcquisition = events.indexOf(acquisitions.get(flows));
    List<ClusterObserver.PickUpRound> rounds =
        events.subList(0, lastAcquisition).stream()
            .filter(ClusterObserver.PickUpRound.class::isInstance)
            .map(ClusterObserver.PickUpRound.class::cast)
            .filter(round -> round.candidatesRead() > 0)
            .toList();
    assertEquals(List.of(), rounds);
    assertEquals(flows, worker.acquisitions());
    assertEquals(0, worker.peakRemembered());
  }

  /** Whether this thread is in an acquisition's checkout: {@code ClusterExecutor.acquire} on its stack. */
  private static boolean acquiring() {
    return StackWalker.getInstance()
        .walk(
            frames ->
                frames.anyMatch(
                    frame ->
                        frame.getClassName().equals(ClusterExecutor.class.getName())
                            && frame.getMethodName().equals("acquire")));
  }

  @Test
  @Timeout(60)
  void adaptivePickUpWakesTheOtherExecutorAndFollowsMembership() throws Exception {
    LocalPickUpGroup group = new LocalPickUpGroup();
    Consumer<ClusterExecutor.Builder> configure =
        b -> b.flowTypes(ClusterItLoadFlow.class).maxRunning(2).pickUpPageSize(8)
            .pollInterval(Duration.ofMinutes(5)).adaptivePickUp(group);
    ClusterExecutor first = started("adaptive-first", configure);
    ClusterExecutor second = started("adaptive-second", configure);
    group.setExecutors(List.of(first, second));
    String id = Objects.requireNonNull(first.currentNode()).nodeId();
    assertEquals(new PickUpPeers.Position(0, 2), group.position(id, List.of()));
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      ids.add(submitted(new ClusterItLoadFlow(i, 0, 50)));
    }
    // Neither the creator nor polling wakes the second executor.
    first.requestPickUp();
    for (String flow : ids) {
      awaitTrue(() -> status(first, flow) == FlowStatus.FINISHED, "both executors draining");
    }
    assertTrue(first.acquisitions() > 0);
    assertTrue(second.acquisitions() > 0);
    assertEquals(ids.size(), first.acquisitions() + second.acquisitions());
    second.shutdown().get(30, TimeUnit.SECONDS);
    assertEquals(new PickUpPeers.Position(0, 1), group.position(id, List.of()));
    String last = creator().notifier(group).build().create(new ClusterItLoadFlow(16, 0, 1))
        .get(10, TimeUnit.SECONDS).toString();
    awaitTrue(() -> status(first, last) == FlowStatus.FINISHED, "submission after a peer left");
  }

  /**
   * With observers, as a benchmark runs: what each executor's batches report reconciles with its acquisitions, two
   * competing so that some are lost. Hints reach the one other executor.
   */
  @Test
  @Timeout(120)
  void adaptiveBatchesReconcileWithAcquisitions() throws Exception {
    LocalPickUpGroup group = new LocalPickUpGroup();
    RecordingClusterObserver firstSeen = new RecordingClusterObserver();
    RecordingClusterObserver secondSeen = new RecordingClusterObserver();
    ClusterExecutor first =
        started("adaptive-observed-1", b -> b.flowTypes(ClusterItLoadFlow.class).maxRunning(3).pickUpPageSize(8)
            .pollInterval(Duration.ofMinutes(5)).adaptivePickUp(group).clusterObserver(firstSeen));
    ClusterExecutor second =
        started("adaptive-observed-2", b -> b.flowTypes(ClusterItLoadFlow.class).maxRunning(3).pickUpPageSize(8)
            .pollInterval(Duration.ofMinutes(5)).adaptivePickUp(group).clusterObserver(secondSeen));
    group.setExecutors(List.of(first, second));
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < 24; i++) {
      ids.add(submitted(new ClusterItLoadFlow(i, 0, 20)));
    }
    first.requestPickUp();
    second.requestPickUp();
    for (String id : ids) {
      awaitTrue(() -> status(first, id) == FlowStatus.FINISHED, "both executors draining");
    }
    assertEquals(ids.size(), first.acquisitions() + second.acquisitions());
    // A batch is reported once its round has moved on, or ended: maybe after the last Flow finished
    awaitTrue(() -> reconciles(firstSeen, first) && reconciles(secondSeen, second), "batches match acquisitions");
    List<ClusterObserver.PickUpSignal> hints = new ArrayList<>();
    for (RecordingClusterObserver seen : List.of(firstSeen, secondSeen)) {
      for (ClusterObserver.PickUpSignal signal : seen.of(ClusterObserver.PickUpSignal.class)) {
        if (signal.kind() == ClusterObserver.PickUpSignal.Kind.HINT_SENT) {
          hints.add(signal);
        }
      }
    }
    assertFalse(hints.isEmpty());
    for (ClusterObserver.PickUpSignal hint : hints) {
      assertEquals(1, hint.peers());
    }
  }

  /** Batches' attempts, wins and losses are its acquisitions', as reported one by one, and as counted. */
  private static boolean reconciles(RecordingClusterObserver seen, ClusterExecutor executor) {
    int attempted = 0;
    int acquired = 0;
    for (ClusterObserver.PickUpBatch batch : seen.of(ClusterObserver.PickUpBatch.class)) {
      attempted += batch.attempted();
      acquired += batch.acquired();
    }
    List<ClusterObserver.Acquisition> acquisitions = seen.of(ClusterObserver.Acquisition.class);
    long won =
        acquisitions.stream().filter(a -> a.outcome() == ClusterObserver.Acquisition.Outcome.ACQUIRED).count();
    return attempted == acquisitions.size()
        && acquired == won
        && won == executor.acquisitions()
        && attempted - acquired == acquisitions.size() - won;
  }

  /** @param early whether acquisitions write a submitted Flow's BEFORE_FLOW checkpoint */
  private void manyFlowsUnderContention(boolean early) throws Exception {
    int flowCount = 200;
    int capacity = 5;
    String host2 = System.getenv("FLOWER_GALERA_HOST_2");
    Pool member2 =
        host2 == null
            ? null
            : TestDatabases.pool()
                .with(new PoolOptions().setMaxSize(16))
                .connectingTo(galeraMember2())
                .using(vertx)
                .build();
    List<ClusterExecutor> running = new ArrayList<>();
    try {
      ClusterItLoadFlow.RUNS.clear();
      ClusterExecutor alone =
          loadExecutor(pool, "it-alone", builder -> builder.firstCheckpointInAcquisition(early), running);
      // A Flow run without interruption: its version counts its committed saves
      Execution<ClusterItLoadFlow> reference = run(alone, new ClusterItLoadFlow(-1, 0, 1));
      assertEquals("abc", reference.getFuture().get(30, TimeUnit.SECONDS).trail);
      long savesPerFlow =
          Objects.requireNonNull(stored(alone, reference.getFlowId().toString())).version();
      alone.shutdown().get(60, TimeUnit.SECONDS);
      running.remove(alone);
      ClusterItLoadFlow.RUNS.clear();

      List<ClusterExecutor> pickers = new ArrayList<>();
      for (int i = 1; i <= 4; i++) {
        Pool member = i % 2 == 0 && member2 != null ? member2 : pool;
        pickers.add(
            loadExecutor(
                member,
                "it-load-" + i,
                builder ->
                    builder.maxRunning(capacity).pickUpPageSize(3).firstCheckpointInAcquisition(early),
                running));
      }

      long dueAt = System.currentTimeMillis() + 5_000;
      ClusterFlowCreator creator = creator().build();
      List<CompletableFuture<FlowId>> creating = new ArrayList<>();
      for (int id = 0; id < flowCount; id++) {
        long hold = id % 2 == 0 ? 1 : 200 + (id * 37L) % 600;
        long due = dueAt + (id % 20) * 100L;
        creating.add(creator.create(new ClusterItLoadFlow(id, due, hold), Instant.ofEpochMilli(due)));
      }
      List<String> flowIds = new ArrayList<>();
      for (CompletableFuture<FlowId> created : creating) {
        flowIds.add(created.get(30, TimeUnit.SECONDS).toString());
      }
      assertTrue(System.currentTimeMillis() < dueAt, "submitted before any is due");

      ClusterExecutor stopped = null;
      long stoppedAcquisitions = 0;
      ClusterExecutor.Node stoppedNode = null;
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
      while (ClusterItLoadFlow.finished() < flowCount) {
        for (ClusterExecutor picker : pickers) {
          int reserved = picker.reservedFlows();
          assertTrue(reserved <= capacity, reserved + " reserved, past the capacity");
        }
        if (stopped == null && ClusterItLoadFlow.finished() >= flowCount / 2) {
          stopped = pickers.get(0);
          stoppedNode = Objects.requireNonNull(stopped.currentNode());
          stopped.shutdown().get(60, TimeUnit.SECONDS);
          stoppedAcquisitions = stopped.acquisitions();
          pickers.remove(stopped);
          running.remove(stopped);
          pickers.add(
              loadExecutor(
                  member2 != null ? member2 : pool,
                  "it-load-5",
                  builder ->
                    builder.maxRunning(capacity).pickUpPageSize(3).firstCheckpointInAcquisition(early),
                  running));
        }
        assertTrue(
            System.nanoTime() < deadline, ClusterItLoadFlow.finished() + " of " + flowCount + " Flows ran c");
        Thread.sleep(20);
      }
      assertNotNull(stopped, "an executor shut down halfway");
      ClusterExecutor.Node gone = Objects.requireNonNull(stoppedNode);

      ClusterExecutor reader = pickers.get(0);
      int replays = 0;
      for (int id = 0; id < flowCount; id++) {
        String flowId = flowIds.get(id);
        awaitTrue(() -> status(reader, flowId) == FlowStatus.FINISHED, "Flow " + flowId + " finished");
        StoredFlow finished = Objects.requireNonNull(stored(reader, flowId));
        assertEquals("abc", loadState(finished).trail, "Flow " + flowId);
        assertEquals(savesPerFlow, finished.version(), "committed saves of Flow " + flowId);
        assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
        int[] runs = ClusterItLoadFlow.runs(id);
        assertTrue(runs[0] >= 1 && runs[1] >= 1 && runs[2] >= 1, "steps of Flow " + flowId);
        replays += runs[0] - 1 + runs[1] - 1 + runs[2] - 1;
      }
      assertTrue(replays <= capacity, replays + " steps run again: more than the stopped executor held");
      assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", gone.nodeId()));
      assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", gone.lockId()));
      for (ClusterExecutor picker : pickers) {
        awaitTrue(() -> picker.reservedFlows() == 0, "reservations settled");
      }
      // Took part: acquired Flows, and so ran their steps
      for (ClusterExecutor picker : pickers) {
        assertTrue(picker.acquisitions() > 0, picker.currentNode() + ": no Flow acquired");
      }
      assertTrue(stoppedAcquisitions > 0, "the stopped executor acquired none before stopping");
    } finally {
      for (ClusterExecutor executor : running) {
        executor.shutdown().get(60, TimeUnit.SECONDS);
      }
      if (member2 != null) {
        await(member2.close());
      }
    }
  }

  /** A started executor of {@link ClusterItLoadFlow}s on {@code pool}, added to {@code running}. */
  private static ClusterExecutor loadExecutor(
      Pool pool, String executorId, Consumer<ClusterExecutor.Builder> configure, List<ClusterExecutor> running)
      throws Exception {
    ClusterExecutor.Builder builder = configured(pool, executorId).flowTypes(ClusterItLoadFlow.class);
    configure.accept(builder);
    ClusterExecutor executor = builder.build();
    running.add(executor);
    executor.start().get(30, TimeUnit.SECONDS);
    return executor;
  }

  private static ClusterItLoadFlow loadState(StoredFlow stored) {
    PersistentStateMapping mapping = Objects.requireNonNull(PersistentStateMapping.of(ClusterItLoadFlow.class));
    byte[] checkpoint = Objects.requireNonNull(stored.checkpoint(), "missing checkpoint for " + stored.flowId());
    ClusterItLoadFlow state = new ClusterItLoadFlow();
    mapping.restore(state, mapping.serializer().deserializeCheckpoint(checkpoint).flowState());
    return state;
  }

  // ---------------- Network partition and reconnection ----------------

  /**
   * An executor cut off from its database, its process still running, owning a Flow that waits out a delay. It
   * can't heartbeat, so it loses its node locally, and the voters, with the quorum of two, delete it: their delete
   * hook releases the Flow and deletes the node's executor row and lock. Reconnected, the executor rejoins as a new
   * node, with a new lock. Its execution of the Flow, from before, still runs: at its due time it runs step b, and
   * its save is refused by the fence, as a stale owner's. The voters run no FlowTypes, so nothing finishes the Flow
   * before that save: the rejoined executor resumes it once the stale execution ends, from its checkpoint, and
   * finishes it.
   */
  @Test
  void anExecutorReconnectedAfterAPartitionRejoinsAsANewNode() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    // Voters only: the Flow stays released until the executor itself, rejoined, picks it up
    ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    ClusterExecutor third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    withProxiedExecutor(
        proxy -> {},
        builder -> builder.ephemraConfig(quorumOfTwo),
        (executor, proxy) -> {
          ClusterExecutor.Node old = Objects.requireNonNull(executor.currentNode());
          // Due well after the voters have deleted the node, and the executor has rejoined
          Execution<ClusterItFlow> stale = run(executor, new ClusterItFlow(10_000));
          String flowId = stale.getFlowId().toString();
          awaitTrue(() -> delayed(executor, flowId), "saved with a due time");
          long flowKey = flowKey(flowId);
          assertEquals(old.lockId(), count("SELECT lock_id FROM {flocker_resource} WHERE resource_id = ?", flowKey));

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", old.nodeId()) == 0,
              "the node deleted by the voters");
          assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", old.nodeId()));
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", old.lockId()));
          assertEquals(
              1,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NULL", flowKey),
              "released, not yet due");
          assertNull(executor.currentNode(), "lost locally too");
          assertFalse(stale.getFuture().isDone(), "its execution still waits out the delay");

          proxy.up();
          awaitTrue(() -> executor.currentNode() != null, "rejoined");
          ClusterExecutor.Node rejoined = Objects.requireNonNull(executor.currentNode());
          assertNotEquals(old.nodeId(), rejoined.nodeId(), "a new node");
          assertNotEquals(old.lockId(), rejoined.lockId(), "with a new lock");
          assertEquals(
              1, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", rejoined.nodeId()));
          assertEquals(1, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", rejoined.lockId()));
          assertFalse(stale.getFuture().isDone(), "its execution still waits out the delay");

          // Due: the stale execution runs b, and its save is refused
          ExecutionException e =
              assertThrows(ExecutionException.class, () -> stale.getFuture().get(30, TimeUnit.SECONDS));
          assertTrue(hasCause(e, OwnershipLostException.class), causes(e));

          awaitTrue(
              () -> status(executor, flowId) == FlowStatus.FINISHED,
              "finished by the rejoined executor, from its checkpoint");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
          assertEquals(2, ClusterItFlow.B_RUNS.get(), "step b: by the stale execution, then by the rejoined executor");
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          awaitTrue(
              () -> executor.reservedFlows() == 0 && second.reservedFlows() == 0 && third.reservedFlows() == 0,
              "reservations settled");

          // The rejoined executor runs new Flows, owned by its new lock
          assertEquals("ab", run(executor, new ClusterItFlow(1)).getFuture().get(30, TimeUnit.SECONDS).trail);
          assertEquals(rejoined, executor.currentNode(), "the same node since rejoining");
        });
  }

  // ---------------- REL-02: pick-up failures against the database ----------------

  /** Adaptive pick-up's tests' Flows: ids of their own, so runs from other tests never count. */
  private static final java.util.concurrent.atomic.AtomicLong REL02_IDS = new java.util.concurrent.atomic.AtomicLong(
      9_000_000);

  /** A first acquisition's checkpoint write, its transaction's last statement, after its INSERT and read. */
  private static final String FIRST_CHECKPOINT = "`at` = 'BEFORE_FLOW', execute_at = NULL";

  /**
   * A transient failure: the first acquisition's read of its Flow fails with a real database error, after its
   * resource was inserted. Rolled back, it leaves nothing, and is tried again at once, in the same round, without a
   * wait: the first failing batch is retried immediately.
   */
  @Test
  @Timeout(60)
  void aTransientAcquisitionFailureIsRetriedAtOnceAndRecovers() throws Exception {
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failNext(PICK_UP, 1);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = startedWith(adaptiveAlone(faults.wrap(ownPool()), "rel02-transient", seen));
    long[] ids = rel02Ids(3);
    for (long id : ids) {
      String unused = loadFlow(id);
    }
    worker.requestPickUp();
    for (long id : ids) {
      awaitTrue(() -> ranOnce(id), "every Flow ran once, the one whose acquisition failed too");
    }
    assertEquals(1, faults.injected.get());
    List<ClusterObserver.Acquisition> failed = seen.acquisitions(ClusterObserver.Acquisition.Outcome.FAILED);
    assertEquals(1, failed.size(), failed.toString());
    assertEquals(ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE, failed.get(0).failureClass());
    assertTrue(hasMySqlError(Objects.requireNonNull(failed.get(0).failure()), 1146), String.valueOf(failed));
    assertEquals(List.of(), seen.of(ClusterObserver.PickUpBackoff.class), "waited after a single failing batch");
    // The failed transaction's resource was rolled back with it: nothing found the Flow taken
    assertEquals(List.of(), seen.acquisitions(ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER));
    // All in the round that read them: none that read candidates ended before the last acquisition
    long lastAcquired = seen.lastAt(ClusterObserver.Acquisition.class);
    assertEquals(
        List.of(),
        seen.seen(ClusterObserver.PickUpRound.class).stream()
            .filter(s -> s.at() < lastAcquired && ((ClusterObserver.PickUpRound) s.event()).candidatesRead() > 0)
            .toList());
    assertEquals(ids.length, worker.acquisitions());
  }

  /**
   * Failing batches back off, 10 ms doubling; an acquisition that succeeds resets the count, in the database as in
   * the unit tests: the next Flow's failures start over at the first wait, rather than carrying on from the last.
   *
   * <p>Failure backoff alone, without per-Flow deferral: it needs the same Flows failing batch after batch.
   */
  @Test
  @Timeout(60)
  void aWinResetsTheFailureBackoff() throws Exception {
    AcquisitionFaults faults = new AcquisitionFaults(0);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = startedWith(failureBackoffOnly(adaptiveAlone(faults.wrap(ownPool()), "rel02-reset", seen)));
    long[] ids = rel02Ids(2);

    // Four failing batches of the one Flow, then its acquisition
    faults.failNext(PICK_UP, 4);
    String unused = loadFlow(ids[0]);
    worker.requestPickUp();
    awaitTrue(() -> ranOnce(ids[0]), "the first Flow ran, at its fifth attempt");
    assertEquals(List.of(List.of(2, 10L), List.of(3, 20L), List.of(4, 40L)), seen.backoffs());

    // Three more for the next one: from the start again
    faults.failNext(PICK_UP, 3);
    unused = loadFlow(ids[1]);
    worker.requestPickUp();
    awaitTrue(() -> ranOnce(ids[1]), "the second Flow ran, at its fourth attempt");
    assertEquals(
        List.of(List.of(2, 10L), List.of(3, 20L), List.of(4, 40L), List.of(2, 10L), List.of(3, 20L)),
        seen.backoffs(),
        "the win didn't reset the count");
    assertEquals(7, faults.injected.get());
  }

  /**
   * Every acquisition fails, for seconds, with a database error, while heartbeats work: the round backs off up to
   * the cap, min(poll interval, 1 s), the executor's node stays as it was, and once the database accepts
   * acquisitions again, the Flows run within a wait.
   *
   * <p>Failure backoff alone, without per-Flow deferral: it needs the same Flows failing batch after batch.
   */
  @Test
  @Timeout(90)
  void persistentInfrastructureFailuresBackOffUpToTheCapAndRecover() throws Exception {
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failAll(PICK_UP);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker =
        startedWith(failureBackoffOnly(adaptiveAlone(faults.wrap(ownPool()), "rel02-persistent", seen)));
    ClusterExecutor.Node node = Objects.requireNonNull(worker.currentNode());
    long[] ids = rel02Ids(3);
    for (long id : ids) {
      String unused = loadFlow(id);
    }
    worker.requestPickUp();
    awaitTrue(
        () -> seen.backoffs().stream().filter(b -> b.get(1).equals(1_000L)).count() >= 2, "two waits at the cap");

    List<Long> delays = seen.backoffs().stream().map(b -> (Long) b.get(1)).toList();
    assertEquals(List.of(10L, 20L, 40L, 80L, 160L, 320L, 640L), delays.subList(0, 7), delays.toString());
    assertTrue(delays.subList(7, delays.size()).stream().allMatch(d -> d == 1_000L), delays.toString());
    List<ClusterObserver.Acquisition> failed = seen.acquisitions(ClusterObserver.Acquisition.Outcome.FAILED);
    assertTrue(
        failed.stream()
            .allMatch(a -> a.failureClass() == ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE),
        failed.toString());
    // No more attempts than the batches allow: three Flows a batch at most, one batch a wait, and the first
    int batches = delays.size() + 2;
    assertTrue(failed.size() <= 3 * batches, failed.size() + " attempts in " + batches + " batches");
    assertEquals(failed.size(), seen.acquisitions(null).size(), "an acquisition succeeded");
    assertEquals(node, worker.currentNode(), "heartbeats failed with the acquisitions");

    faults.heal();
    long healed = System.nanoTime();
    for (long id : ids) {
      awaitTrue(() -> ranOnce(id), "every Flow ran once the failures stopped");
    }
    long firstAcquired =
        seen.seen(ClusterObserver.Acquisition.class).stream()
            .filter(
                s -> ((ClusterObserver.Acquisition) s.event()).outcome()
                    == ClusterObserver.Acquisition.Outcome.ACQUIRED)
            .mapToLong(TimedPickUp.Seen::at)
            .min()
            .orElseThrow();
    assertTrue(
        firstAcquired - healed < TimeUnit.MILLISECONDS.toNanos(1_500),
        "acquired " + TimeUnit.NANOSECONDS.toMillis(firstAcquired - healed) + " ms after the failures stopped");
    assertEquals(node, worker.currentNode());
  }

  /**
   * P3, sparse polling: a Flow deferred after two failures, on a short page, ends the round; the deferral's expiry
   * schedules a round, so with a 5-minute poll and no request, the Flow is tried again once its deferral is over, not
   * before, and runs. Before P3, it waited for the next poll or request (REL-03c).
   */
  @Test
  @Timeout(60)
  void aSparsePollStillRetriesADeferredFlowAtItsExpiry() throws Exception {
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failNext(PICK_UP, 2);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = startedWith(adaptiveAlone(faults.wrap(ownPool()), "rel02-sparse", seen));
    long[] ids = rel02Ids(1);
    String flowId = loadFlow(ids[0]);
    worker.requestPickUp();
    awaitTrue(() -> ranOnce(ids[0]), "ran once its deferral was over, without a request");

    List<TimedPickUp.Seen> attempts = seen.attemptsOf(flowId);
    assertEquals(3, attempts.size(), attempts.toString());
    assertEquals(2, faults.injected.get());
    assertEquals(1, seen.of(ClusterObserver.FlowDeferral.class).size());
    long retried = attempts.get(2).at() - attempts.get(1).at();
    assertTrue(
        retried >= TimeUnit.MILLISECONDS.toNanos(1_900),
        "tried again " + TimeUnit.NANOSECONDS.toMillis(retried) + " ms after its second failure");
    // Not the poll's: a request at the expiry
    assertTrue(retried < TimeUnit.SECONDS.toNanos(30), TimeUnit.NANOSECONDS.toMillis(retried) + " ms");
  }

  /**
   * P4: a row lock held elsewhere, with acquisitions' lock wait at 11 s, longer than the 10 s a streak lasts without a
   * failure. The second failure still continues the streak, measured to its attempt's start, and defers the Flow.
   * Once the lock is released, the Flow runs once.
   */
  @Test
  @Timeout(150)
  void failuresSlowerThanTheStreakExpiryStillDefer() throws Exception {
    String flowId = releasedFlow(200);
    long flowKey = flowKey(flowId);
    ClusterItFlow.B_RUNS.set(0);
    awaitDue(List.of(flowId));
    SqlConnection holder = await(pool.getConnection());
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = null;
    Throwable failed = null;
    try {
      await(holder.query("BEGIN").execute());
      await(
          holder
              .preparedQuery(TABLES.render("SELECT resource_id FROM {flocker_resource} WHERE resource_id = ? FOR UPDATE"))
              .execute(Tuple.of(flowKey)));
      AcquisitionFaults lockWaits = new AcquisitionFaults(11);
      worker =
          startedWith(
              seen.observing(configured(lockWaits.wrap(ownPool()), "rel02-slow"))
                  .pollInterval(Duration.ofSeconds(1))
                  .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1)));
      worker.requestPickUp();
      // Two lock waits of 11 s
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (seen.of(ClusterObserver.FlowDeferral.class).isEmpty()) {
        assertTrue(System.nanoTime() < deadline, "not deferred: " + seen.attemptsOf(flowId).size() + " attempts");
        Thread.sleep(100);
      }
      List<TimedPickUp.Seen> attempts = seen.attemptsOf(flowId);
      assertEquals(2, attempts.size(), attempts.toString());
      for (TimedPickUp.Seen attempt : attempts) {
        ClusterObserver.Acquisition acquisition = (ClusterObserver.Acquisition) attempt.event();
        assertEquals(ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE, acquisition.failureClass());
        assertTrue(hasMySqlError(Objects.requireNonNull(acquisition.failure()), 1205), String.valueOf(acquisition));
      }
      assertTrue(
          attempts.get(1).at() - attempts.get(0).at() > TimeUnit.SECONDS.toNanos(10),
          "the failures weren't more than 10 s apart");
      assertEquals(2, seen.of(ClusterObserver.FlowDeferral.class).get(0).failures());
    } catch (Throwable e) {
      failed = e;
    }
    try {
      await(holder.query("ROLLBACK").execute());
      await(holder.close());
    } catch (Exception e) {
      if (failed == null) {
        failed = e;
      } else {
        failed.addSuppressed(e);
      }
    }
    if (failed instanceof Exception e) {
      throw e;
    }
    if (failed instanceof Error e) {
      throw e;
    }
    ClusterExecutor resumed = Objects.requireNonNull(worker);
    awaitTrue(() -> status(resumed, flowId) == FlowStatus.FINISHED, "finished once the lock was released");
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
  }

  /** A page of invalid records ahead of the healthy Flows: each tried once, then skipped, and the Flows run. */
  @Test
  @Timeout(120)
  void aHundredInvalidRecordsAheadOfHealthyFlowsAreEachTriedOnce() throws Exception {
    invalidRecordsAheadOfHealthyFlows(100);
  }

  /** Two pages of them: the round gets past both. */
  @Test
  @Timeout(120)
  void twoHundredInvalidRecordsAheadOfHealthyFlowsAreEachTriedOnce() throws Exception {
    invalidRecordsAheadOfHealthyFlows(200);
  }

  /**
   * {@code invalid} records that can't be used, SUBMITTED but saved at a checkpoint, ahead of five healthy Flows in
   * the candidates' order, with the default page of 100, deferral of 5 minutes and failure backoff. Each invalid
   * record's acquisition fails once, as INVALID_RECORD, and rolls back; the healthy Flows run once.
   */
  private void invalidRecordsAheadOfHealthyFlows(int invalid) throws Exception {
    long[] ids = rel02Ids(invalid + 5);
    Set<String> broken = new HashSet<>();
    for (int i = 0; i < invalid; i++) {
      broken.add(loadFlow(ids[i]));
    }
    // Only these exist: the table is emptied before each test
    sql(TABLES.render("UPDATE {flow} SET `at` = 'BEFORE_FLOW' WHERE `status` = 'SUBMITTED'"));
    long[] healthy = Arrays.copyOfRange(ids, invalid, ids.length);
    for (long id : healthy) {
      String unused = loadFlow(id);
    }
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = startedWith(adaptiveAlone(ownPool(), "rel02-invalid-" + invalid, seen));
    worker.requestPickUp();
    for (long id : healthy) {
      awaitTrue(() -> ranOnce(id), "every healthy Flow ran once");
    }

    Map<String, Integer> tries = new HashMap<>();
    for (ClusterObserver.Acquisition acquisition : seen.of(ClusterObserver.Acquisition.class)) {
      if (broken.contains(acquisition.flowId())) {
        tries.merge(acquisition.flowId(), 1, Integer::sum);
        assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, acquisition.outcome());
        assertEquals(ClusterObserver.Acquisition.FailureClass.INVALID_RECORD, acquisition.failureClass());
        InvalidFlowRecordException e =
            assertInstanceOf(InvalidFlowRecordException.class, acquisition.failure());
        assertEquals(acquisition.flowId(), e.flowId());
        assertEquals("BEFORE_FLOW", e.checkpointName());
      }
    }
    assertEquals(broken, tries.keySet(), "an invalid record not tried");
    assertEquals(Set.of(1), new HashSet<>(tries.values()), "an invalid record tried more than once");
    assertEquals(invalid, worker.deferredFlows());
    // Rolled back: none has a resource, and none was started
    assertEquals(invalid, count("SELECT COUNT(*) FROM {flow} WHERE `status` = 'SUBMITTED' AND `at` = 'BEFORE_FLOW'"));
    assertEquals(
        0,
        count(
            "SELECT COUNT(*) FROM {flocker_resource} r JOIN {flow} f ON f.flow_key = r.resource_id"
                + " WHERE f.`status` = 'SUBMITTED'"));
    if (invalid > 100) {
      assertTrue(
          seen.of(ClusterObserver.CandidatesRead.class).stream()
              .anyMatch(read -> read.kind() == ClusterObserver.CandidatesRead.Kind.NEXT),
          "never read past the first page");
    }
  }

  /**
   * An invalid record, RUNNING at a checkpoint this version doesn't know, is skipped for its deferral, though rounds
   * read it meanwhile; tried again once the deferral expires; and once repaired, acquired at the next expiry and
   * resumed from its checkpoint, once.
   */
  @Test
  @Timeout(90)
  void anInvalidRecordIsTriedAgainAfterItsDeferralAndRunsOnceRepaired() throws Exception {
    String flowId = releasedFlow(200);
    long flowKey = flowKey(flowId);
    String savedAt = text("SELECT `at` FROM {flow} WHERE flow_key = ?", flowKey);
    sql(TABLES.render("UPDATE {flow} SET `at` = 'NO_SUCH_CHECKPOINT' WHERE flow_key = " + flowKey));
    ClusterItFlow.B_RUNS.set(0);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker =
        startedWith(
            seen.observing(configured(ownPool(), "rel02-repair"))
                .pollInterval(Duration.ofMillis(200))
                .unresumableBackoff(Duration.ofSeconds(2))
                .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1)));
    awaitTrue(() -> seen.attemptsOf(flowId).size() >= 2, "tried again after its deferral");
    List<TimedPickUp.Seen> attempts = seen.attemptsOf(flowId);
    for (TimedPickUp.Seen attempt : attempts.subList(0, 2)) {
      ClusterObserver.Acquisition acquisition = (ClusterObserver.Acquisition) attempt.event();
      assertEquals(ClusterObserver.Acquisition.FailureClass.INVALID_RECORD, acquisition.failureClass());
      InvalidFlowRecordException e = assertInstanceOf(InvalidFlowRecordException.class, acquisition.failure());
      assertEquals(flowId, e.flowId());
      assertEquals("NO_SUCH_CHECKPOINT", e.checkpointName());
    }
    long first = attempts.get(0).at();
    long second = attempts.get(1).at();
    assertTrue(second - first >= TimeUnit.MILLISECONDS.toNanos(1_900), "tried again before its deferral expired");
    // Skipped, not unseen: rounds read it meanwhile
    assertTrue(
        seen.seen(ClusterObserver.CandidatesRead.class).stream()
            .anyMatch(s -> s.at() > first && s.at() < second && ((ClusterObserver.CandidatesRead) s.event()).candidates() > 0),
        "no read during the deferral");

    sql(TABLES.render("UPDATE {flow} SET `at` = '" + savedAt + "' WHERE flow_key = " + flowKey));
    awaitTrue(() -> status(worker, flowId) == FlowStatus.FINISHED, "finished once repaired");
    List<TimedPickUp.Seen> all = seen.attemptsOf(flowId);
    TimedPickUp.Seen acquired = all.get(all.size() - 1);
    assertEquals(
        ClusterObserver.Acquisition.Outcome.ACQUIRED, ((ClusterObserver.Acquisition) acquired.event()).outcome());
    assertTrue(acquired.at() - all.get(all.size() - 2).at() >= TimeUnit.MILLISECONDS.toNanos(1_900));
    assertEquals("ab", finalState(Objects.requireNonNull(stored(worker, flowId))).trail);
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b, resumed from its checkpoint");
  }

  /**
   * The executor's node is lost for real, its heartbeats failing, while its round waits out a backoff of every
   * acquisition failing: the round ends at the loss, without reading for the lost node. The node it rejoins as
   * starts its failing batches from the first wait, and runs the Flows once acquisitions succeed.
   *
   * <p>Failure backoff alone, without per-Flow deferral: it needs the same Flows failing batch after batch.
   */
  @Test
  @Timeout(90)
  void aMembershipLostDuringTheBackoffEndsItsWaitAndTheNextNodeStartsAfresh() throws Exception {
    Pool own = ownPool();
    AtomicBoolean heartbeatsCut = new AtomicBoolean();
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failAll(PICK_UP);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker =
        startedWith(
            failureBackoffOnly(adaptiveAlone(faults.wrap(own), "rel02-lost", seen))
                .heartbeatPool(cuttable(own, heartbeatsCut)));
    ClusterExecutor.Node old = Objects.requireNonNull(worker.currentNode());
    long[] ids = rel02Ids(3);
    for (long id : ids) {
      String unused = loadFlow(id);
    }
    worker.requestPickUp();
    awaitTrue(() -> seen.backoffs().stream().anyMatch(b -> b.get(1).equals(1_000L)), "waiting at the cap");

    heartbeatsCut.set(true);
    awaitTrue(() -> !seen.seen(EphemraObserver.Lost.class).isEmpty(), "the node lost, without heartbeats");
    long lost = seen.seen(EphemraObserver.Lost.class).get(0).at();
    // The round that read the Flows: it ran until the loss
    awaitTrue(
        () -> seen.seen(ClusterObserver.PickUpRound.class).stream()
            .anyMatch(s -> ((ClusterObserver.PickUpRound) s.event()).candidatesRead() > 0),
        "the round ended");
    long ended =
        seen.seen(ClusterObserver.PickUpRound.class).stream()
            .filter(s -> ((ClusterObserver.PickUpRound) s.event()).candidatesRead() > 0)
            .findFirst()
            .orElseThrow()
            .at();
    assertTrue(
        ended - lost < TimeUnit.MILLISECONDS.toNanos(300),
        "the round ended " + TimeUnit.NANOSECONDS.toMillis(ended - lost) + " ms after the loss");
    assertEquals(
        List.of(),
        seen.seen(ClusterObserver.CandidatesRead.class).stream().filter(s -> s.at() > lost && s.at() <= ended).toList(),
        "read for the lost node");

    heartbeatsCut.set(false);
    awaitTrue(
        () -> worker.currentNode() != null && !worker.currentNode().nodeId().equals(old.nodeId()),
        "rejoined as a new node");
    String rejoined = Objects.requireNonNull(worker.currentNode()).nodeId();
    long established = seen.seenEstablished(rejoined);
    worker.requestPickUp();
    awaitTrue(() -> !seen.backoffsAfter(established).isEmpty(), "the new node's failing batches");
    assertEquals(List.of(2, 10L), seen.backoffsAfter(established).get(0), "the lost node's count carried over");

    faults.heal();
    for (long id : ids) {
      awaitTrue(() -> ranOnce(id), "every Flow ran, by the new node");
    }
  }

  /**
   * A shutdown while the round waits out a backoff at the cap: the wait ends with it, and nothing is read after.
   * The shutdown is over before the wait would have been.
   *
   * <p>Failure backoff alone, without per-Flow deferral: it needs the same Flows failing batch after batch.
   */
  @Test
  @Timeout(60)
  void aShutdownDuringTheBackoffEndsTheWaitWithoutAnotherRead() throws Exception {
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failAll(PICK_UP);
    TimedPickUp seen = new TimedPickUp();
    CompletableFuture<Long> waiting = new CompletableFuture<>();
    seen.onBackoff =
        backoff -> {
          if (backoff.delay().toMillis() == 1_000) {
            waiting.complete(System.nanoTime());
          }
        };
    ClusterExecutor worker =
        startedWith(failureBackoffOnly(adaptiveAlone(faults.wrap(ownPool()), "rel02-shutdown", seen)));
    long[] ids = rel02Ids(3);
    for (long id : ids) {
      String unused = loadFlow(id);
    }
    worker.requestPickUp();
    long waitStarted = waiting.get(30, TimeUnit.SECONDS);
    long shutdownStarted = System.nanoTime();
    worker.shutdown().get(30, TimeUnit.SECONDS);
    long shutDown = System.nanoTime();
    executors.remove(worker);

    assertTrue(
        shutDown - waitStarted < TimeUnit.MILLISECONDS.toNanos(1_000),
        "shut down " + TimeUnit.NANOSECONDS.toMillis(shutDown - waitStarted) + " ms into a 1 s wait");
    assertEquals(
        List.of(),
        seen.seen(ClusterObserver.CandidatesRead.class).stream().filter(s -> s.at() > shutdownStarted).toList(),
        "read after the shutdown started");
    assertEquals(3, count("SELECT COUNT(*) FROM {flow} WHERE `status` = 'SUBMITTED'"));
  }

  /**
   * A partial write: the first acquisition's checkpoint write fails, after its resource was inserted and its Flow's
   * row read for update. Between the failing batches, with nothing in flight, nothing written is left, and no row
   * stays locked. Once writes succeed, the Flow runs once, from the start, found by a poll after its deferral. A {@link ClusterItFlow}: one whose first
   * acquisition writes its checkpoint, as FIX-12C's tests show.
   */
  @Test
  @Timeout(60)
  void aPartialWriteFailureRollsBackAndLeavesNoRowLocked() throws Exception {
    resetRuns();
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failAll(FIRST_CHECKPOINT);
    TimedPickUp seen = new TimedPickUp();
    CompletableFuture<Void> waiting = new CompletableFuture<>();
    seen.onBackoff = backoff -> waiting.complete(null);
    ClusterExecutor worker =
        startedWith(
            adaptiveAlone(faults.wrap(ownPool()), "rel02-partial", seen)
                .flowTypes(ClusterItFlow.class)
                .firstFailureWait(Duration.ofSeconds(1))
                // The production default: per-Flow deferral skips the Flow, and the poll finds it once that's over.
                // The cap stays a second, and a poll can't start a round while this one waits.
                .pollInterval(Duration.ofSeconds(1)));
    String flowId = submitted(new ClusterItFlow(1));
    long flowKey = flowKey(flowId);
    worker.requestPickUp();
    // Two failing batches settled; the round waits a second before the next
    waiting.get(30, TimeUnit.SECONDS);
    assertTrue(faults.injected.get() >= 2, "the checkpoint write wasn't what failed: " + faults.injected.get());
    assertEquals(
        1,
        count(
            "SELECT COUNT(*) FROM {flow} WHERE flow_key = ? AND `status` = 'SUBMITTED' AND `version` = 1"
                + " AND `at` IS NULL",
            flowKey),
        "the failed transactions' writes are there");
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
    assertLockableNow("SELECT flow_key FROM {flow} WHERE flow_key = ? FOR UPDATE NOWAIT", flowKey);
    List<ClusterObserver.Acquisition> failed = seen.acquisitions(ClusterObserver.Acquisition.Outcome.FAILED);
    assertTrue(failed.size() >= 2, failed.toString());
    for (ClusterObserver.Acquisition acquisition : failed) {
      assertEquals(ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE, acquisition.failureClass());
      assertTrue(hasMySqlError(Objects.requireNonNull(acquisition.failure()), 1146), String.valueOf(acquisition));
    }

    assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a, before an acquisition committed");

    faults.heal();
    awaitTrue(() -> status(worker, flowId) == FlowStatus.FINISHED, "finished once writes succeeded");
    assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
    assertEquals(List.of(false), ClusterItFlow.A_RESUMED, "started as new");
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
  }

  /**
   * Section 9's partial write failure: the resource table refuses inserts, so no SUBMITTED Flow can be acquired, while
   * its updates work, so a released RUNNING Flow can be. A full page of 100 SUBMITTED Flows, without a due time, sorts
   * ahead of three RUNNING ones. Per-Flow deferral passes the page once each of its Flows failed twice, so the RUNNING
   * ones are acquired while inserts are still refused: asserted, and timed. Printed as one line, "REL-02 inserts
   * refused". Once inserts work again, every Flow runs once, found by a poll of a second after its deferral.
   */
  @Test
  @Timeout(180)
  void runningFlowsAreAcquiredWhileInsertsAreRefusedAheadOfThem() throws Exception {
    // Due well after the last is made: each releasedFlow starts an executor, which mustn't run the others' step b
    ClusterItFlow.B_RUNS.set(0);
    List<String> running = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      running.add(releasedFlow(10_000));
    }
    assertEquals(0, ClusterItFlow.B_RUNS.get(), "step b ran before the experiment");
    for (String flowId : running) {
      assertEquals(
          1,
          count(
              "SELECT COUNT(*) FROM {flow} f JOIN {flocker_resource} r ON r.resource_id = f.flow_key"
                  + " WHERE f.flow_id = ? AND f.`status` = 'RUNNING' AND r.lock_id IS NULL",
              flowId),
          "not RUNNING and released before the experiment");
    }
    awaitDue(running);
    long[] ids = rel02Ids(100);
    Set<String> submittedFlows = new HashSet<>();
    for (long id : ids) {
      submittedFlows.add(loadFlow(id));
    }
    AcquisitionFaults faults = new AcquisitionFaults(0);
    faults.failAll(FIRST_ACQUISITION);
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker =
        startedWith(
            adaptiveAlone(faults.wrap(ownPool()), "rel02-inserts", seen)
                .flowTypes(ClusterItFlow.class, ClusterItLoadFlow.class)
                // The production default: once inserts work, the poll finds the SUBMITTED Flows after their deferral
                .pollInterval(Duration.ofSeconds(1)));
    long started = System.nanoTime();
    worker.requestPickUp();
    awaitTrue(
        () ->
            seen.acquisitions(ClusterObserver.Acquisition.Outcome.ACQUIRED).stream()
                    .filter(a -> running.contains(a.flowId()))
                    .count()
                == running.size(),
        "every RUNNING Flow acquired while inserts were refused");
    long refused = System.nanoTime();
    List<ClusterObserver.Acquisition> during = seen.acquisitions(null);
    System.out.printf(
        "REL-02 inserts refused: %d RUNNING Flows acquired after %d ms; %d attempts, %d reads, %d waits,"
            + " %d Flows deferred%n",
        running.size(),
        TimeUnit.NANOSECONDS.toMillis(refused - started),
        during.size(),
        seen.of(ClusterObserver.CandidatesRead.class).size(),
        seen.of(ClusterObserver.PickUpBackoff.class).size(),
        seen.of(ClusterObserver.FlowDeferral.class).size());
    assertTrue(faults.injected.get() > 0, "no insert was refused");
    for (ClusterObserver.Acquisition acquisition : during) {
      if (submittedFlows.contains(acquisition.flowId())) {
        assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, acquisition.outcome(), String.valueOf(acquisition));
        assertEquals(ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE, acquisition.failureClass());
      }
    }

    faults.heal();
    for (String flowId : running) {
      awaitTrue(() -> status(worker, flowId) == FlowStatus.FINISHED, "every RUNNING Flow finished");
    }
    for (long id : ids) {
      awaitTrue(() -> ranOnce(id), "every SUBMITTED Flow ran once");
    }
    System.out.printf(
        "REL-02 inserts refused: all finished %d ms after inserts worked again%n",
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - refused));
    assertEquals(running.size(), ClusterItFlow.B_RUNS.get(), "step b, once each");
  }

  /**
   * Another session holds the row lock of a released Flow's resource: each acquisition waits for it until the lock
   * wait times out, 1205, and fails as INFRASTRUCTURE, and failing batches back off, while the node stays as it
   * was. Once the lock is released, the Flow is acquired and resumed once. With per-Flow deferral, and a poll of a
   * second: the third attempt comes after the Flow's deferral, from a poll.
   */
  @Test
  @Timeout(90)
  void aRowLockHeldElsewhereFailsAcquisitionsUntilItsReleased() throws Exception {
    String flowId = releasedFlow(200);
    long flowKey = flowKey(flowId);
    ClusterItFlow.B_RUNS.set(0);
    // Its executor polls only every 5 minutes: asked once it's due, its first read finds it
    awaitDue(List.of(flowId));
    SqlConnection holder = await(pool.getConnection());
    TimedPickUp seen = new TimedPickUp();
    ClusterExecutor worker = null;
    Throwable failed = null;
    try {
      await(holder.query("BEGIN").execute());
      await(
          holder
              .preparedQuery(TABLES.render("SELECT resource_id FROM {flocker_resource} WHERE resource_id = ? FOR UPDATE"))
              .execute(Tuple.of(flowKey)));
      AcquisitionFaults lockWaits = new AcquisitionFaults(1);
      worker =
          startedWith(
              seen.observing(configured(lockWaits.wrap(ownPool()), "rel02-held"))
                  // Per-Flow deferral skips the Flow after its second failure: the poll finds it again after that
                  .pollInterval(Duration.ofSeconds(1))
                  .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1)));
      ClusterExecutor.Node node = Objects.requireNonNull(worker.currentNode());
      worker.requestPickUp();
      awaitTrue(() -> seen.attemptsOf(flowId).size() >= 3, "three attempts, each timing out");
      for (TimedPickUp.Seen attempt : seen.attemptsOf(flowId)) {
        ClusterObserver.Acquisition acquisition = (ClusterObserver.Acquisition) attempt.event();
        assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, acquisition.outcome(), String.valueOf(acquisition));
        assertEquals(ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE, acquisition.failureClass());
        assertTrue(hasMySqlError(Objects.requireNonNull(acquisition.failure()), 1205), String.valueOf(acquisition));
      }
      assertFalse(seen.backoffs().isEmpty(), "no backoff");
      assertEquals(node, worker.currentNode(), "lost the node");
    } catch (Throwable e) {
      failed = e;
    }
    // A cleanup that fails too, e.g. as the connection idled out meanwhile, mustn't hide why the test failed
    try {
      await(holder.query("ROLLBACK").execute());
      await(holder.close());
    } catch (Exception e) {
      if (failed == null) {
        failed = e;
      } else {
        failed.addSuppressed(e);
      }
    }
    if (failed instanceof Exception e) {
      throw e;
    }
    if (failed instanceof Error e) {
      throw e;
    }
    ClusterExecutor resumed = Objects.requireNonNull(worker);
    long released = System.nanoTime();
    awaitTrue(() -> status(resumed, flowId) == FlowStatus.FINISHED, "finished once the lock was released");
    System.out.printf(
        "REL-02 row lock held: %d failed attempts, %d waits; finished %d ms after its release%n",
        seen.attemptsOf(flowId).size() - 1,
        seen.of(ClusterObserver.PickUpBackoff.class).size(),
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - released));
    assertEquals("ab", finalState(Objects.requireNonNull(stored(resumed, flowId))).trail);
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
  }

  /** Waits until the database reports each of these Flows due, as pick-up's query compares. */
  private static void awaitDue(List<String> flowIds) throws Exception {
    for (String flowId : flowIds) {
      awaitTrue(
          () -> count(
                  "SELECT COUNT(*) FROM {flow} WHERE flow_id = ? AND execute_at <= UTC_TIMESTAMP(3)", flowId)
              == 1,
          "due: " + flowId);
    }
  }

  /** {@code ClusterItLoadFlow}s' ids, unused by any other test. */
  private static long[] rel02Ids(int count) {
    long first = REL02_IDS.getAndAdd(count);
    long[] ids = new long[count];
    for (int i = 0; i < count; i++) {
      ids[i] = first + i;
    }
    return ids;
  }

  /** Submits a quick {@link ClusterItLoadFlow}, due now; its FlowId. */
  private static String loadFlow(long id) {
    return submitted(new ClusterItLoadFlow(id, 0, 1));
  }

  private static boolean ranOnce(long id) {
    return Arrays.equals(new int[] {1, 1, 1}, ClusterItLoadFlow.runs(id));
  }

  /** An adaptive executor alone, of {@link ClusterItLoadFlow}s, picking up only when asked. */
  private static ClusterExecutor.Builder adaptiveAlone(Pool pool, String executorId, TimedPickUp seen) {
    return seen.observing(configured(pool, executorId))
        .flowTypes(ClusterItLoadFlow.class)
        .maxRunning(1000)
        .pollInterval(Duration.ofMinutes(5))
        .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1));
  }

  /** {@code builder} without per-Flow deferral: for tests of failure backoff alone, which keep the same Flows failing. */
  private static ClusterExecutor.Builder failureBackoffOnly(ClusterExecutor.Builder builder) {
    return builder.perFlowDeferral(Duration.ZERO, Duration.ZERO, Duration.ZERO);
  }

  private ClusterExecutor startedWith(ClusterExecutor.Builder builder) throws Exception {
    ClusterExecutor executor = builder.build();
    executors.add(executor);
    executor.start().get(30, TimeUnit.SECONDS);
    return executor;
  }

  /** A pool of the test's own, so its session settings and faults stay out of the shared one; closed after it. */
  private Pool ownPool() {
    Pool own =
        TestDatabases.pool()
            .with(new PoolOptions().setMaxSize(8))
            .connectingTo(Objects.requireNonNull(options))
            .using(Objects.requireNonNull(vertx))
            .build();
    testPools.add(own);
    return own;
  }

  /** {@code pool}, whose checkouts fail while {@code cut}: as an executor's heartbeat pool, it stops heartbeats only. */
  private static Pool cuttable(Pool pool, AtomicBoolean cut) {
    return (Pool)
        java.lang.reflect.Proxy.newProxyInstance(
            Pool.class.getClassLoader(),
            new Class<?>[] {Pool.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection") && (args == null || args.length == 0) && cut.get()) {
                return Future.failedFuture(new java.net.ConnectException("injected: heartbeats cut"));
              }
              return AcquisitionFaults.invoke(pool, method, args);
            });
  }

  /** {@code sql}, one column of one row, as text. */
  private static String text(String template, Object... args) throws Exception {
    RowSet<Row> rows = await(pool.preparedQuery(TABLES.render(template)).execute(Tuple.from(args)));
    return rows.iterator().next().getString(0);
  }

  /**
   * {@code lockingRead} of {@code key}, with NOWAIT, succeeds in a transaction of its own, within 300 ms: what a
   * failed transaction locked was released, as its connection was rolled back or closed.
   */
  private static void assertLockableNow(String lockingRead, long key) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
    while (true) {
      try {
        await(
            pool.withTransaction(
                conn -> conn.preparedQuery(TABLES.render(lockingRead)).execute(Tuple.of(key)).mapEmpty()));
        return;
      } catch (ExecutionException e) {
        if (System.nanoTime() > deadline) {
          throw new AssertionError("still locked: " + lockingRead, e);
        }
        Thread.sleep(20);
      }
    }
  }

  /**
   * Faults in a pool's acquisitions, sent to the database. Each statement of an acquisition's transaction that
   * {@link #failNext} or {@link #failAll} picks, by its SQL, is sent as a query of a table that doesn't exist
   * instead: the server refuses it, 1146, a real {@link MySQLException}, after the transaction's earlier statements
   * ran. With {@code lockWaitSeconds}, acquisitions' connections wait that long at most for a row lock.
   */
  static final class AcquisitionFaults {
    private static final String MISSING_TABLE = "SELECT 1 FROM rel02_no_such_table";

    private final int lockWaitSeconds;
    private volatile java.util.function.Predicate<String> failing = sql -> false;
    final AtomicInteger injected = new AtomicInteger();

    /** @param lockWaitSeconds the acquisitions' {@code innodb_lock_wait_timeout}; 0 for the server's */
    AcquisitionFaults(int lockWaitSeconds) {
      this.lockWaitSeconds = lockWaitSeconds;
    }

    /** The next {@code times} statements containing {@code marker} fail. */
    void failNext(String marker, int times) {
      AtomicInteger left = new AtomicInteger(times);
      failing = sql -> sql.contains(marker) && left.getAndDecrement() > 0;
    }

    /** Every statement containing {@code marker} fails, until {@link #heal}. */
    void failAll(String marker) {
      failing = sql -> sql.contains(marker);
    }

    void heal() {
      failing = sql -> false;
    }

    @SuppressWarnings("unchecked")
    Pool wrap(Pool pool) {
      return (Pool)
          java.lang.reflect.Proxy.newProxyInstance(
              Pool.class.getClassLoader(),
              new Class<?>[] {Pool.class},
              (proxy, method, args) -> {
                Object result = invoke(pool, method, args);
                if (method.getName().equals("getConnection") && (args == null || args.length == 0) && acquiring()) {
                  return ((Future<SqlConnection>) result).compose(this::configured).map(this::faulty);
                }
                return result;
              });
    }

    private Future<SqlConnection> configured(SqlConnection conn) {
      if (lockWaitSeconds == 0) {
        return Future.succeededFuture(conn);
      }
      return conn.query("SET SESSION innodb_lock_wait_timeout = " + lockWaitSeconds)
          .execute()
          .<SqlConnection>map(conn)
          .recover(e -> conn.close().transform(closed -> Future.failedFuture(e)));
    }

    private SqlConnection faulty(SqlConnection conn) {
      return (SqlConnection)
          java.lang.reflect.Proxy.newProxyInstance(
              SqlConnection.class.getClassLoader(),
              new Class<?>[] {SqlConnection.class},
              (proxy, method, args) -> {
                if ((method.getName().equals("preparedQuery") || method.getName().equals("query"))
                    && args != null
                    && args.length > 0
                    && args[0] instanceof String sql
                    && failing.test(sql)) {
                  injected.incrementAndGet();
                  Object[] instead = args.clone();
                  instead[0] = MISSING_TABLE;
                  return invoke(conn, method, instead);
                }
                return invoke(conn, method, args);
              });
    }

    static Object invoke(Object target, java.lang.reflect.Method method, @Nullable Object[] args)
        throws Throwable {
      try {
        return method.invoke(target, args);
      } catch (java.lang.reflect.InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  /** What an executor's pick-up and its Ephemra node reported, each with when it did, in nanoseconds. */
  static final class TimedPickUp implements ClusterObserver {
    record Seen(long at, Object event) {}

    private final List<Seen> seen = new CopyOnWriteArrayList<>();
    /** Told of each backoff as it's reported, before its wait. */
    volatile Consumer<PickUpBackoff> onBackoff = backoff -> {};

    private final EphemraObserver ephemra =
        new EphemraObserver() {
          @Override
          public void onEstablished(String nodeId) {
            add("established " + nodeId);
          }

          @Override
          public void onLost(Lost event) {
            add(event);
          }
        };

    ClusterExecutor.Builder observing(ClusterExecutor.Builder builder) {
      return builder.clusterObserver(this).ephemraObserver(ephemra);
    }

    private void add(Object event) {
      seen.add(new Seen(System.nanoTime(), event));
    }

    @Override
    public void onPickUpRound(PickUpRound event) {
      add(event);
    }

    @Override
    public void onCandidatesRead(CandidatesRead event) {
      add(event);
    }

    @Override
    public void onAcquisition(Acquisition event) {
      add(event);
    }

    @Override
    public void onPickUpBackoff(PickUpBackoff event) {
      add(event);
      onBackoff.accept(event);
    }

    @Override
    public void onFlowDeferred(FlowDeferral event) {
      add(event);
    }

    List<Seen> seen(Class<?> type) {
      return seen.stream().filter(s -> type.isInstance(s.event())).toList();
    }

    <T> List<T> of(Class<T> type) {
      return seen.stream().map(Seen::event).filter(type::isInstance).map(type::cast).toList();
    }

    /** The acquisitions that ended so; all of them if null. */
    List<Acquisition> acquisitions(@Nullable Acquisition.Outcome outcome) {
      return of(Acquisition.class).stream().filter(a -> outcome == null || a.outcome() == outcome).toList();
    }

    List<Seen> attemptsOf(String flowId) {
      return seen(Acquisition.class).stream()
          .filter(s -> ((Acquisition) s.event()).flowId().equals(flowId))
          .toList();
    }

    long lastAt(Class<?> type) {
      List<Seen> its = seen(type);
      return its.get(its.size() - 1).at();
    }

    /** Each backoff, as its failing batches and its wait in milliseconds. */
    List<List<Object>> backoffs() {
      return backoffsAfter(Long.MIN_VALUE);
    }

    List<List<Object>> backoffsAfter(long at) {
      return seen(PickUpBackoff.class).stream()
          .filter(s -> s.at() > at)
          .map(s -> (PickUpBackoff) s.event())
          .map(b -> List.<Object>of(b.failingBatches(), b.delay().toMillis()))
          .toList();
    }

    /** When the node {@code nodeId} was established. */
    long seenEstablished(String nodeId) {
      return seen.stream()
          .filter(s -> s.event().equals("established " + nodeId))
          .findFirst()
          .orElseThrow(() -> new AssertionError("never established: " + nodeId))
          .at();
    }
  }

  // ---------------- Galera: races across members ----------------

  /** Member 1 commits its acquisition first: member 2's, certified after it, is refused. */
  @Test
  void onGaleraAnAcquisitionCommittedFirstOnMember1Wins() throws Exception {
    acquisitionRaceAcrossMembers(false, true);
  }

  /** The same, of a submitted Flow's first acquisitions: each member inserts its resource. */
  @Test
  void onGaleraAFirstAcquisitionCommittedFirstOnMember1Wins() throws Exception {
    acquisitionRaceAcrossMembers(true, true);
  }

  @Test
  void onGaleraAFirstAcquisitionCommittedFirstOnMember2Wins() throws Exception {
    acquisitionRaceAcrossMembers(true, false);
  }

  /** Member 2 commits its acquisition first: member 1's, certified after it, is refused. */
  @Test
  void onGaleraAnAcquisitionCommittedFirstOnMember2Wins() throws Exception {
    acquisitionRaceAcrossMembers(false, false);
  }

  /**
   * Two executors, each connected to its own Galera member, pick up the same released Flow. Each acquisition locks
   * the Flow's resource on its own member, where nothing else holds it: Galera doesn't replicate row locks, so both
   * reach their COMMIT, held there by their proxies. The first released commits; when its write set reaches the
   * other member, it conflicts with the other acquisition, whose COMMIT fails with error 1213: a known rollback, so
   * the loser owns nothing, drops its reservation, and never runs the Flow. The winner finishes it.
   *
   * <p>A longer expiry keeps the nodes alive while the COMMITs are held.
   *
   * @param first whether the Flow was never acquired: both create its resource, the same key, rather than lock it
   * @param member1Wins whether member 1's COMMIT is released first
   */
  private void acquisitionRaceAcrossMembers(boolean first, boolean member1Wins) throws Exception {
    MySQLConnectOptions member1 = Objects.requireNonNull(options);
    MySQLConnectOptions member2 = galeraMember2();
    EphemraConfig patient = FAST.toBuilder().expiryThreshold(Duration.ofSeconds(10)).build();
    AtomicReference<FaultProxy.Hold> commit1 = new AtomicReference<>();
    AtomicReference<FaultProxy.Hold> commit2 = new AtomicReference<>();
    // Due once both are up: until then neither tries it
    String flowId = first ? submitted(new ClusterItFlow(1), Duration.ofSeconds(5)) : releasedFlow(5_000);
    long flowKey = flowKey(flowId);
    String marker = first ? FIRST_ACQUISITION : PICK_UP;
    withProxiedExecutor(
        member1,
        "it-member-1",
        proxy -> commit1.set(proxy.holdCommit(marker)),
        builder -> builder.ephemraConfig(patient),
        (onMember1, proxy1) ->
            withProxiedExecutor(
                member2,
                "it-member-2",
                proxy -> commit2.set(proxy.holdCommit(marker)),
                builder -> builder.ephemraConfig(patient),
                (onMember2, proxy2) -> {
                  FaultProxy.Hold held1 = Objects.requireNonNull(commit1.get());
                  FaultProxy.Hold held2 = Objects.requireNonNull(commit2.get());
                  held1.reached.get(30, TimeUnit.SECONDS);
                  held2.reached.get(30, TimeUnit.SECONDS);
                  // Both acquired it on their own member, neither committed
                  assertEquals(1, onMember1.reservedFlows());
                  assertEquals(1, onMember2.reservedFlows());
                  assertEquals(
                      0,
                      count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
                          flowKey));

                  ClusterExecutor winner = member1Wins ? onMember1 : onMember2;
                  ClusterExecutor loser = member1Wins ? onMember2 : onMember1;
                  ClusterExecutor.Node winnerNode = Objects.requireNonNull(winner.currentNode());
                  // The winner keeps the Flow in step b until its ownership is checked: it finishes it in ms
                  CountDownLatch gate = new CountDownLatch(1);
                  ClusterItFlow.bGate = gate;
                  try {
                    (member1Wins ? held1 : held2).release();
                    awaitTrue(
                        () -> count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?",
                            flowKey, winnerNode.lockId()) == 1,
                        "acquired by the winner");
                    (member1Wins ? held2 : held1).release();
                    awaitTrue(() -> loser.reservedFlows() == 0, "the loser's acquisition refused");
                    assertEquals(
                        1,
                        count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?",
                            flowKey, winnerNode.lockId()),
                        "still the winner's");
                    gate.countDown();
                  } finally {
                    gate.countDown();
                    ClusterItFlow.bGate = null;
                  }

                  awaitTrue(() -> status(winner, flowId) == FlowStatus.FINISHED, "finished by the winner");
                  long rounds = loser.pickUpRounds();
                  awaitTrue(() -> loser.pickUpRounds() >= rounds + 5, "pick-up rounds of the loser");
                  assertEquals("ab", finalState(Objects.requireNonNull(stored(winner, flowId))).trail);
                  assertEquals(first ? 1 : 0, ClusterItFlow.A_RUNS.get(), "step a: run before, if released");
                  assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b: by the winner only");
                  assertSettled(winner, flowId);
                  assertEquals(0, loser.reservedFlows());
                }));
  }

  /** The second Galera member's options; skips the test unless {@code FLOWER_GALERA_HOST_2} is set. */
  private static MySQLConnectOptions galeraMember2() {
    String host2 = System.getenv("FLOWER_GALERA_HOST_2");
    assumeTrue(host2 != null, "FLOWER_GALERA_HOST_2 not set");
    return connectOptions(host2)
        .setPort(
            Integer.parseInt(
                env("FLOWER_GALERA_PORT_2", String.valueOf(Objects.requireNonNull(options).getPort()))));
  }

  /**
   * The voters' deletion commits first: the save, certified after it, is refused, so the saver never owned the Flow
   * past its deletion. The voters resume it from its checkpoint before the save, replaying b.
   */
  @Test
  void onGaleraADeletionCommittedFirstRefusesTheSave() throws Exception {
    saveRacingDeletionAcrossMembers(false, false);
  }

  /**
   * The save commits first, while the saver still owns the Flow: the deletion, certified after it, is refused, and
   * done again. The voters resume the Flow from the saved checkpoint, b not replayed.
   */
  @Test
  void onGaleraASaveCommittedFirstIsKeptAndTheDeletionFollows() throws Exception {
    saveRacingDeletionAcrossMembers(false, true);
  }

  /** As with an intermediate save: the Flow isn't finished, its resource not deleted, and the voters replay c. */
  @Test
  void onGaleraADeletionCommittedFirstRefusesTheFinalSave() throws Exception {
    saveRacingDeletionAcrossMembers(true, false);
  }

  /** The final save, made in place of c's: refused, c is replayed from the save after b. */
  @Test
  void onGaleraADeletionCommittedFirstRefusesAMergedFinish() throws Exception {
    saveRacingDeletionAcrossMembers(true, true, false);
  }

  @Test
  void onGaleraAMergedFinishCommittedFirstIsKeptAndTheDeletionFollows() throws Exception {
    saveRacingDeletionAcrossMembers(true, true, true);
  }

  /** The Flow is finished, by the saver, and its resource gone: the deletion, done again, has nothing to release. */
  @Test
  void onGaleraAFinalSaveCommittedFirstIsKeptAndTheDeletionFollows() throws Exception {
    saveRacingDeletionAcrossMembers(true, true);
  }

  /**
   * A save by an executor on member 1 races the voters' deletion of its node on member 2. The save after step b of a
   * {@link ClusterItThreeStepFlow}, or its final one, after c, is held at its COMMIT; then the saver loses its
   * database, but for that held connection: its heartbeats stop, and the two voters, with the quorum of two, delete
   * its node. Their delete hook unlocks the Flow's resource, which the save fences or deletes, and is held at its
   * COMMIT too. Galera doesn't replicate row locks, so both wrote the resource's row, each on its own member. The
   * first released commits; the other's COMMIT fails with error 1213. Either way the Flow is owned by exactly one side
   * at a time: a save committed after the deletion would be a stale owner's write.
   *
   * @param finalSave whether the save is the final one, which deletes the resource rather than fence it
   * @param saveWins whether the save's COMMIT is released first
   */
  private void saveRacingDeletionAcrossMembers(boolean finalSave, boolean saveWins) throws Exception {
    saveRacingDeletionAcrossMembers(finalSave, false, saveWins);
  }

  /** As above, the final save made in place of c's if {@code merging}, with the default checkpoints. */
  private void saveRacingDeletionAcrossMembers(boolean finalSave, boolean merging, boolean saveWins)
      throws Exception {
    Supplier<ClusterItThreeStepFlow> newFlow =
        merging ? ClusterItPlainThreeStepFlow::new : ClusterItThreeStepFlow::new;
    Class<?>[] flowTypes = merging ? PLAIN_THREE_STEP : new Class<?>[] {ClusterItThreeStepFlow.class};
    MySQLConnectOptions member2 = galeraMember2();
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    // A Flow saved before its steps only has no save between c and the final one: a refused one replays c
    Set<Checkpoint> checkpoints = finalSave && !merging ? BEFORE_STEPS : AFTER_ITERATIONS;
    String step = finalSave ? "c" : "b";
    String saved = finalSave ? "ab" : "a";
    String marker = finalSave ? FINAL_DELETE : SAVE;
    String deleteHook = TABLES.render("DELETE FROM {executor_node} WHERE ephemeral_node_id = ?");
    try (FaultProxy votersProxy = new FaultProxy(member2.getHost(), member2.getPort())) {
      MySQLConnectOptions proxied =
          new MySQLConnectOptions(member2).setHost("127.0.0.1").setPort(votersProxy.port());
      Pool votersPool =
          TestDatabases.pool().with(new PoolOptions().setMaxSize(16)).connectingTo(proxied).using(vertx).build();
      List<ClusterExecutor> voters = new ArrayList<>();
      try {
        FaultProxy.Hold deletion = votersProxy.holdCommit(deleteHook);
        withProxiedExecutor(
            Objects.requireNonNull(options),
            "it-saver",
            proxy -> {},
            // Not retried: a refused save stays refused, with its 1213, rather than failing again on the outage
            builder ->
                builder
                    .flowTypes(flowTypes)
                    .checkpoints(checkpoints)
                    .mergeLastStepSave(merging)
                    .ephemraConfig(quorumOfTwo)
                    .retry(RetryPolicy.NONE),
            (saver, proxy) -> {
              ClusterItThreeStepFlow.reset();
              ClusterExecutor.Node node = Objects.requireNonNull(saver.currentNode());
              AtomicReference<FaultProxy.Hold> save = new AtomicReference<>();
              // The voters' run of the step, if they replay it, waits: the refused save's effects are checked first
              CountDownLatch replay = new CountDownLatch(1);
              ClusterItThreeStepFlow.BEFORE_RETURNING.put(
                  step,
                  () -> {
                    save.set(proxy.holdCommit(marker));
                    ClusterItThreeStepFlow.BEFORE_RETURNING.put(step, () -> awaitQuietly(replay));
                  });
              try {
                Execution<ClusterItThreeStepFlow> running = run(saver, newFlow.get());
                String flowId = running.getFlowId().toString();
                awaitTrue(() -> save.get() != null, "the save after " + step + " armed");
                FaultProxy.Hold saving = Objects.requireNonNull(save.get());
                saving.reached.get(30, TimeUnit.SECONDS);
                long flowKey = flowKey(flowId);

                // Only now, so that the saver was the one to acquire the Flow
                for (String voterId : List.of("it-voter-1", "it-voter-2")) {
                  ClusterExecutor each =
                      configured(votersPool, voterId)
                          .flowTypes(flowTypes)
                          .checkpoints(checkpoints)
                          .mergeLastStepSave(merging)
                          .ephemraConfig(quorumOfTwo)
                          .build();
                  each.engine().registerEventProfile(ClusterItBrokenCleanup.class);
                  voters.add(each);
                  each.start().get(30, TimeUnit.SECONDS);
                }
                ClusterExecutor voter = voters.get(0);

                proxy.down();
                deletion.reached.get(30, TimeUnit.SECONDS);
                // Neither committed: the saver's node and ownership, the checkpoint before the save
                assertEquals(
                    1, count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()));
                assertEquals(
                    1,
                    count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?",
                        flowKey, node.lockId()));
                assertEquals(saved, threeStepState(Objects.requireNonNull(stored(voter, flowId))).trail);

                if (saveWins) {
                  saving.release();
                  // Committed, so it matched the saver's lock and generation: it owned the Flow then. Not checked
                  // further: the other voter's deletion, waiting behind the aborted one, may commit now
                  if (finalSave) {
                    awaitTrue(
                        () -> status(voter, flowId) == FlowStatus.FINISHED,
                        "the final save committed, and replicated to member 2");
                    assertEquals("abc", running.getFuture().get(30, TimeUnit.SECONDS).trail);
                  } else {
                    awaitTrue(
                        () -> "ab".equals(threeStepState(Objects.requireNonNull(stored(voter, flowId))).trail),
                        "the save committed, and replicated to member 2");
                    // It runs c, but can't save it: its database is down
                    ExecutionException e =
                        assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
                    assertTrue(hasCause(e, FlowPersistenceException.class), causes(e));
                  }
                  deletion.release();
                } else {
                  deletion.release();
                  awaitTrue(
                      () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?",
                          node.nodeId()) == 0,
                      "the node deleted, and the deletion replicated to member 1");
                  saving.release();
                  ExecutionException e =
                      assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
                  assertTrue(hasMySqlError(e, 1213), causes(e));
                  // Refused: the record is still at the checkpoint before it, whatever the voters do meanwhile
                  assertEquals(saved, threeStepState(Objects.requireNonNull(stored(voter, flowId))).trail);
                  replay.countDown();
                }

                // The node deleted, in the delete hook's transaction its executor row and lock
                awaitTrue(
                    () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?",
                        node.nodeId()) == 0,
                    "the node deleted");
                assertEquals(
                    0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
                assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));

                awaitTrue(() -> status(voter, flowId) == FlowStatus.FINISHED, "finished by a voter");
                assertEquals("abc", threeStepState(Objects.requireNonNull(stored(voter, flowId))).trail);
                assertEquals(1, ClusterItThreeStepFlow.A_RUNS.get(), "step a");
                // A refused save's step replayed; a committed one's next step run by both, saved by the voters
                int bRuns = finalSave || saveWins ? 1 : 2;
                int cRuns = finalSave == saveWins ? 1 : 2;
                assertEquals(bRuns, ClusterItThreeStepFlow.B_RUNS.get(), "step b");
                assertEquals(cRuns, ClusterItThreeStepFlow.C_RUNS.get(), "step c");
                assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
                awaitTrue(
                    () -> voters.stream().allMatch(each -> each.reservedFlows() == 0), "reservations settled");
              } finally {
                replay.countDown();
              }
            });
      } finally {
        votersProxy.releaseHolds();
        for (ClusterExecutor voter : voters) {
          voter.shutdown().get(60, TimeUnit.SECONDS);
        }
        await(votersPool.close());
      }
    }
  }

  /** FIX-07: which of a save on member 1 and a release of the same token on member 2 commits first. */
  private enum ReleaseRace {
    /** An ordinary checkpoint: it leaves the ownership as it was, so the release, refused, is retried and releases. */
    CHECKPOINT_FIRST,
    /** The final save: it deletes the resource, so the release, refused, is retried and finds nothing to release. */
    FINAL_SAVE_FIRST,
    /** The release: the save, refused, can't commit under the ownership the release ended. */
    RELEASE_FIRST
  }

  /** An ordinary checkpoint commits first; the release, certified after it, is refused, retried, and releases. */
  @Test
  void onGaleraACheckpointCommittedFirstAndTheReleaseRetriedReleases() throws Exception {
    releaseRacingSaveAcrossMembers(ReleaseRace.CHECKPOINT_FIRST);
  }

  /** The final save commits first, deleting the resource: the release, retried, has nothing to release. */
  @Test
  void onGaleraAFinalSaveCommittedFirstLeavesTheReleaseNothing() throws Exception {
    releaseRacingSaveAcrossMembers(ReleaseRace.FINAL_SAVE_FIRST);
  }

  /** The release commits first: the save, certified after it, is refused, as a stale owner's. */
  @Test
  void onGaleraAReleaseCommittedFirstRefusesTheSave() throws Exception {
    releaseRacingSaveAcrossMembers(ReleaseRace.RELEASE_FIRST);
  }

  /**
   * FIX-07's release, one conditional UPDATE of the Flow's resource, races a save of the same ownership on the other
   * member. A {@link ClusterItPlainThreeStepFlow} runs on an executor on member 1; its save after step b, or its final
   * one, after c, is held at its COMMIT. Another executor, on member 2 and running no Flows, releases the saver's
   * token, and its COMMIT is held too. Galera doesn't replicate row locks, so both wrote the resource's row, each on
   * its own member; the first released commits, and the other's COMMIT fails. The fourth case, a release retried
   * after the Flow was acquired again, is {@link #aRetriedReleaseLeavesANewerAcquisitionAlone}.
   */
  private void releaseRacingSaveAcrossMembers(ReleaseRace race) throws Exception {
    MySQLConnectOptions member2 = galeraMember2();
    boolean finalSave = race == ReleaseRace.FINAL_SAVE_FIRST;
    String step = finalSave ? "c" : "b";
    String marker = finalSave ? FINAL_DELETE : SAVE;
    try (FaultProxy releaserProxy = new FaultProxy(member2.getHost(), member2.getPort())) {
      Pool releaserPool = proxiedPool(member2, releaserProxy);
      RecordingClusterObserver released = new RecordingClusterObserver();
      // No Flow types: it never picks the Flow up, it only releases the token it's given
      ClusterExecutor releaser =
          released.observing(configured(releaserPool, "it-releaser")).flowTypes().build();
      try {
        releaser.start().get(30, TimeUnit.SECONDS);
        withProxiedExecutor(
            Objects.requireNonNull(options),
            "it-saver",
            proxy -> {},
            // Not retried: a refused save stays refused, with its error
            builder -> builder.flowTypes(PLAIN_THREE_STEP).retry(RetryPolicy.NONE),
            (saver, proxy) -> {
              ClusterItThreeStepFlow.reset();
              AtomicReference<FaultProxy.Hold> save = new AtomicReference<>();
              // Step c, after a committed checkpoint, waits for the release: its final save would delete the resource
              CountDownLatch cGate = new CountDownLatch(finalSave ? 0 : 1);
              ClusterItThreeStepFlow.BEFORE_RETURNING.put(
                  step,
                  () -> {
                    save.set(proxy.holdCommit(marker));
                    if (!finalSave) {
                      ClusterItThreeStepFlow.BEFORE_RETURNING.put("c", () -> awaitQuietly(cGate));
                    }
                  });
              try {
                Execution<ClusterItPlainThreeStepFlow> running = run(saver, new ClusterItPlainThreeStepFlow());
                String flowId = running.getFlowId().toString();
                awaitTrue(() -> save.get() != null, "the save after " + step + " armed");
                FaultProxy.Hold saving = Objects.requireNonNull(save.get());
                saving.reached.get(30, TimeUnit.SECONDS);
                long flowKey = flowKey(flowId);
                ClusterExecutor.Node node = Objects.requireNonNull(saver.currentNode());
                long generation =
                    count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey);
                OwnershipToken token = new OwnershipToken(flowKey, node.lockId(), generation);

                FaultProxy.Hold releasing = releaserProxy.holdCommit(RELEASE);
                io.vertx.core.Future<Void> release =
                    releaser.release(flowId, token, ClusterObserver.Release.Reason.SWEEP);
                releasing.reached.get(30, TimeUnit.SECONDS);
                // Neither committed: still the saver's, in the same period of ownership
                assertEquals(
                    1,
                    count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id = ?"
                        + " AND ownership_generation = ?", flowKey, node.lockId(), generation));

                if (race == ReleaseRace.RELEASE_FIRST) {
                  releasing.release();
                  await(release);
                  ClusterObserver.Release first = released.of(ClusterObserver.Release.class).get(0);
                  assertEquals(ClusterObserver.Release.Outcome.RELEASED, first.outcome(), first.toString());
                  assertEquals(1, first.attempts());
                  awaitTrue(
                      () -> count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?"
                          + " AND lock_id IS NULL AND ownership_generation = ?", flowKey, generation + 1) == 1,
                      "released, and replicated to member 1");
                  saving.release();
                  ExecutionException e =
                      assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
                  assertTrue(
                      hasMySqlError(e, 1213) || hasCause(e, HiddenRollbackException.class), causes(e));
                  // Refused: the record is still at the save after a
                  assertEquals("a", threeStepState(Objects.requireNonNull(stored(pool, flowId))).trail);
                } else {
                  saving.release();
                  if (finalSave) {
                    assertEquals("abc", running.getFuture().get(30, TimeUnit.SECONDS).trail);
                  } else {
                    awaitTrue(
                        () -> "ab".equals(threeStepState(Objects.requireNonNull(stored(pool, flowId))).trail),
                        "the save committed");
                  }
                  releasing.release();
                  await(release);
                  ClusterObserver.Release refused = released.of(ClusterObserver.Release.class).get(0);
                  assertTrue(refused.attempts() >= 2, refused.toString());
                  assertTrue(
                      refused.retries().containsKey(ClusterObserver.RetryReason.DEADLOCK_OR_CERTIFICATION)
                          || refused.retries().containsKey(ClusterObserver.RetryReason.HIDDEN_ROLLBACK),
                      refused.toString());
                  if (finalSave) {
                    assertEquals(ClusterObserver.Release.Outcome.NOTHING_TO_RELEASE, refused.outcome());
                    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
                  } else {
                    // The checkpoint left the ownership as it was: the retry matched it, and released
                    assertEquals(ClusterObserver.Release.Outcome.RELEASED, refused.outcome());
                    awaitTrue(
                        () -> count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?"
                            + " AND lock_id IS NULL AND ownership_generation = ?", flowKey, generation + 1) == 1,
                        "released, and replicated to member 1");
                    // The saver runs c, and its final save is refused: it no longer owns the Flow
                    cGate.countDown();
                    assertThrows(ExecutionException.class, () -> running.getFuture().get(30, TimeUnit.SECONDS));
                    assertEquals("ab", threeStepState(Objects.requireNonNull(stored(pool, flowId))).trail);
                  }
                }
                cGate.countDown();
                if (!finalSave) {
                  // Released, so picked up again, by the saver or another, and finished
                  ClusterExecutor finisher = built("it-finisher", builder -> builder.flowTypes(PLAIN_THREE_STEP));
                  // ClusterItThreeStepFlow's
                  finisher.engine().registerEventProfile(ClusterItBrokenCleanup.class);
                  finisher.start().get(30, TimeUnit.SECONDS);
                  awaitTrue(() -> status(finisher, flowId) == FlowStatus.FINISHED, "finished");
                  assertEquals("abc", threeStepState(Objects.requireNonNull(stored(pool, flowId))).trail);
                }
              } finally {
                cGate.countDown();
              }
            });
      } finally {
        releaserProxy.releaseHolds();
        releaser.shutdown().get(60, TimeUnit.SECONDS);
        await(releaserPool.close());
      }
    }
  }

  /** Whether {@code error} or one of its causes is a MySQL error with {@code code}. */
  private static boolean hasMySqlError(Throwable error, int code) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof MySQLException && ((MySQLException) cause).getErrorCode() == code) {
        return true;
      }
    }
    return false;
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      if (!latch.await(60, TimeUnit.SECONDS)) {
        throw new IllegalStateException("not opened");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** Finished with each step run once, nothing left held. */
  private static void assertFinishedOnce(ClusterExecutor executor, String flowId) throws Exception {
    assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
    assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
    assertSettled(executor, flowId);
  }

  /** {@link ClusterItPlainThreeStepFlow}, with its FlowSuperType: an engine needs both. */
  static final Class<?>[] PLAIN_THREE_STEP = {ClusterItThreeStepFlow.class, ClusterItPlainThreeStepFlow.class};

  private static ClusterItThreeStepFlow threeStepState(StoredFlow stored) {
    boolean plain =
        stored.flowTypeName().equals(PersistentStateMapping.flowTypeName(ClusterItPlainThreeStepFlow.class));
    ClusterItThreeStepFlow state = plain ? new ClusterItPlainThreeStepFlow() : new ClusterItThreeStepFlow();
    PersistentStateMapping mapping = Objects.requireNonNull(PersistentStateMapping.of(state.getClass()));
    byte[] checkpoint = Objects.requireNonNull(stored.checkpoint(), "missing checkpoint for " + stored.flowId());
    mapping.restore(state, mapping.serializer().deserializeCheckpoint(checkpoint).flowState());
    return state;
  }

  // ---------------- Acquisitions racing the node's cleanup ----------------

  /** Which acquisition of a Flow a test makes: a submitted one's first, or of one that ran and was released. */
  private enum Acquiring {
    FIRST,
    /** A first one that writes the Flow's BEFORE_FLOW checkpoint too (FIX-12C), of a {@link ClusterItFlow}. */
    FIRST_WITH_CHECKPOINT,
    PICK_UP
  }

  /** Which cleanup of the node it races: the voters' deletion, with its delete hook, or the node's loss hook. */
  private enum Cleanup {
    VOTERS,
    LOSS_HOOK
  }

  /** The node's cleanup, either hook's: its delete of the node's {@code cluster_executor_node} row. */
  private static final String CLEANUP = TABLES.render("DELETE FROM {executor_node} WHERE ephemeral_node_id = ?");

  @Test
  void onGaleraACleanupByTheVotersCommittedFirstRefusesAFirstAcquisition() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST, Cleanup.VOTERS, false);
  }

  @Test
  void onGaleraAFirstAcquisitionCommittedFirstIsReleasedByTheVoters() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST, Cleanup.VOTERS, true);
  }

  @Test
  void onGaleraACleanupByTheVotersCommittedFirstRefusesThePickUp() throws Exception {
    acquisitionRacingCleanup(Acquiring.PICK_UP, Cleanup.VOTERS, false);
  }

  @Test
  void onGaleraAPickUpCommittedFirstIsReleasedByTheVoters() throws Exception {
    acquisitionRacingCleanup(Acquiring.PICK_UP, Cleanup.VOTERS, true);
  }

  @Test
  void onGaleraALossHookCommittedFirstRefusesAFirstAcquisition() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST, Cleanup.LOSS_HOOK, false);
  }

  @Test
  void onGaleraAFirstAcquisitionCommittedBeforeTheLossHookIsReleasedByTheVoters() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST, Cleanup.LOSS_HOOK, true);
  }

  @Test
  void onGaleraALossHookCommittedFirstRefusesThePickUp() throws Exception {
    acquisitionRacingCleanup(Acquiring.PICK_UP, Cleanup.LOSS_HOOK, false);
  }

  @Test
  void onGaleraAPickUpCommittedBeforeTheLossHookIsReleasedByTheVoters() throws Exception {
    acquisitionRacingCleanup(Acquiring.PICK_UP, Cleanup.LOSS_HOOK, true);
  }

  @Test
  void onGaleraACleanupByTheVotersCommittedFirstRefusesAFirstAcquisitionAndItsCheckpoint() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST_WITH_CHECKPOINT, Cleanup.VOTERS, false);
  }

  @Test
  void onGaleraAFirstAcquisitionWithItsCheckpointCommittedFirstIsReleasedByTheVoters() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST_WITH_CHECKPOINT, Cleanup.VOTERS, true);
  }

  @Test
  void onGaleraALossHookCommittedFirstRefusesAFirstAcquisitionAndItsCheckpoint() throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST_WITH_CHECKPOINT, Cleanup.LOSS_HOOK, false);
  }

  @Test
  void onGaleraAFirstAcquisitionWithItsCheckpointCommittedBeforeTheLossHookIsReleasedByTheVoters()
      throws Exception {
    acquisitionRacingCleanup(Acquiring.FIRST_WITH_CHECKPOINT, Cleanup.LOSS_HOOK, true);
  }

  /**
   * An acquisition, by an executor on member 1, races its own node's cleanup on member 2, with no fence of the
   * Ephemra node: only F-Locker's lock, which the acquisition locks with and the cleanup deletes, keeps them apart.
   * Both reach their COMMIT, held there by their proxies; Galera doesn't replicate row locks, so neither waits for
   * the other. The cleanup is the voters' deletion, once the executor's database is down, or the node's loss hook,
   * run as Ephemra runs it, with the executor's own hook.
   *
   * <ul>
   *   <li>Cleanup first: the acquisition fails, leaves nothing, and starts no work. A first one's resource rolls back
   *       with it: the Flow is still only submitted.
   *   <li>Acquisition first: the cleanup fails (a loss hook isn't retried; then the voters delete the node), and the
   *       voters' deletion, retried, releases what was acquired. The execution's next write, after that, is refused
   *       as a stale owner's: the Flow is resumed from before it, and finished once. A first acquisition's next write
   *       is the BEFORE_FLOW save, held off by an Event Function before it: no step runs, and the Flow, still
   *       SUBMITTED, is started again. With its BEFORE_FLOW checkpoint written by the acquisition (FIX-12C), the
   *       Flow is RUNNING at BEFORE_FLOW: its step a runs, held, and its save after it is refused; the finisher resumes
   *       it after BEFORE_FLOW. Lost to the cleanup, the checkpoint rolls back with the acquisition: still SUBMITTED.
   * </ul>
   *
   * <p>Either way: no resource left referencing the node's lock, no new orphaned resource, no reservation left, on
   * either member. The voters run no FlowTypes; a finisher, started at the end, finishes the Flow.
   *
   * @param acquisitionWins whether the acquisition's COMMIT is released first
   */
  private void acquisitionRacingCleanup(Acquiring acquiring, Cleanup cleanup, boolean acquisitionWins)
      throws Exception {
    MySQLConnectOptions member2 = galeraMember2();
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    boolean early = acquiring == Acquiring.FIRST_WITH_CHECKPOINT;
    boolean first = acquiring != Acquiring.PICK_UP;
    // A first acquisition's Flow whose work is held by an Event Function before BEFORE_FLOW's save: not with early
    boolean threeStep = acquiring == Acquiring.FIRST;
    String marker = first ? FIRST_ACQUISITION : PICK_UP;
    // Due once the subject is up, which must be the one to acquire it
    String released = first ? null : releasedFlow(5_000);
    Class<?> flowType = threeStep ? ClusterItThreeStepFlow.class : ClusterItFlow.class;
    try (FaultProxy votersProxy = new FaultProxy(member2.getHost(), member2.getPort());
        FaultProxy lossProxy = new FaultProxy(member2.getHost(), member2.getPort())) {
      Pool votersPool = proxiedPool(member2, votersProxy);
      Pool lossPool = proxiedPool(member2, lossProxy);
      List<ClusterExecutor> voters = new ArrayList<>();
      try {
        FaultProxy.Hold cleanupHold =
            cleanup == Cleanup.VOTERS ? votersProxy.holdCommit(CLEANUP) : lossProxy.holdCommit(CLEANUP);
        for (String voterId : List.of("it-voter-1", "it-voter-2")) {
          ClusterExecutor voter = configured(votersPool, voterId).flowTypes().ephemraConfig(quorumOfTwo).build();
          voters.add(voter);
          voter.start().get(30, TimeUnit.SECONDS);
        }
        long orphans1 = orphans(pool);
        long orphans2 = orphans(votersPool);
        AtomicReference<FaultProxy.Hold> acquisition = new AtomicReference<>();
        AtomicReference<String> raced = new AtomicReference<>();
        RecordingClusterObserver observed = new RecordingClusterObserver();
        withProxiedExecutor(
            Objects.requireNonNull(options),
            "it-subject",
            proxy -> acquisition.set(proxy.holdCommit(marker)),
            // Not retried: a refused acquisition stays refused, rather than failing again on the outage
            builder ->
                observed
                    .observing(builder)
                    .flowTypes(flowType)
                    .ephemraConfig(quorumOfTwo)
                    .retry(RetryPolicy.NONE)
                    .firstCheckpointInAcquisition(early),
            (subject, proxy) -> {
              ClusterItThreeStepFlow.reset();
              ClusterExecutor.Node node = Objects.requireNonNull(subject.currentNode());
              // The acquisition's work, if it starts, waits: what it may write is checked first
              CountDownLatch work = new CountDownLatch(1);
              CompletableFuture<Void> firstSave = new CompletableFuture<>();
              ClusterItBrokenCleanup.beforeFlowGate = firstSave;
              ClusterItFlow.bGate = work;
              // With its first checkpoint written, the work starts with step a
              ClusterItFlow.aGate = early ? work : null;
              try {
                Execution<?> started =
                    threeStep
                        ? run(subject, new ClusterItThreeStepFlow())
                        : early ? run(subject, new ClusterItFlow(1)) : null;
                String flowId = started != null ? started.getFlowId().toString() : Objects.requireNonNull(released);
                raced.set(flowId);
                FaultProxy.Hold held = Objects.requireNonNull(acquisition.get());
                held.reached.get(30, TimeUnit.SECONDS);
                assertEquals(0, lockedBy(pool, node), "nothing locked with the node's lock before its COMMIT");

                CompletableFuture<Void> lossHook = null;
                MySqlEphemraStore onMember2 = new MySqlEphemraStore(lossPool, TABLES.ephemra());
                // Whether the last run found the node's row, locked from then on: without it, releaseNode does nothing
                AtomicBoolean foundNode = new AtomicBoolean();
                String lockNode =
                    TABLES.render("SELECT lock_id FROM {executor_node} WHERE ephemeral_node_id = ? FOR UPDATE");
                Supplier<CompletableFuture<Void>> runLossHook =
                    () -> {
                      foundNode.set(false);
                      return onMember2.runLossHook(
                          new LostNode(node.nodeId(), "it-subject", true, LossReason.ABANDON),
                          (tx, lost) ->
                              Transactions.toCompletable(
                                  tx.preparedQuery(lockNode)
                                      .execute(Tuple.of(lost.nodeId()))
                                      .compose(
                                          rows -> {
                                            foundNode.set(rows.size() == 1);
                                            return subject.releaseNode(tx, lost.nodeId());
                                          })));
                    };
                // Of the loss hook, before and after its COMMIT is held together
                int attempts = 0;
                if (cleanup == Cleanup.VOTERS) {
                  proxy.down();
                } else {
                  // Until it reaches its COMMIT, held: a conflict before (1213, e.g. with the voters' heartbeats on
                  // member 2) fails it there, and it's run again; the proxy's arming carries over to the next one
                  while (true) {
                    attempts++;
                    CompletableFuture<Void> running = runLossHook.get();
                    lossHook = running;
                    try {
                      CompletableFuture.anyOf(cleanupHold.reached, running).get(30, TimeUnit.SECONDS);
                    } catch (ExecutionException e) {
                      if (attempts >= 5 || !isConflict(e)) {
                        throw e;
                      }
                    }
                    if (cleanupHold.reached.isDone()) {
                      break;
                    }
                    assertTrue(attempts < 5, "the loss hook never reached its COMMIT");
                  }
                }
                cleanupHold.reached.get(30, TimeUnit.SECONDS);

                if (!acquisitionWins) {
                  cleanupHold.release();
                  if (lossHook != null) {
                    // First: if its COMMIT failed, that's why the lock below would never go. Held, it can still lose a
                    // conflict, e.g. with a heartbeat: then it's run again, the acquisition's COMMIT still held
                    while (true) {
                      try {
                        lossHook.get(30, TimeUnit.SECONDS);
                        break;
                      } catch (ExecutionException e) {
                        if (attempts >= 5 || !isConflict(e)) {
                          throw e;
                        }
                        attempts++;
                        lossHook = runLossHook.get();
                      }
                    }
                    assertTrue(foundNode.get(), "cleaned up by the loss hook, not by another cleanup before it");
                  }
                  awaitTrue(() -> lockRows(pool, node) == 0, "the cleanup committed, and replicated to member 1");
                  held.release();
                  // Reported, rather than its reservation seen gone: rejoined, the subject may try it again
                  awaitTrue(
                      () -> observed.of(ClusterObserver.Acquisition.class).stream()
                          .anyMatch(refused -> refused.flowId().equals(flowId)),
                      "the acquisition ended");
                  ClusterObserver.Acquisition refused = observed.of(ClusterObserver.Acquisition.class).get(0);
                  assertEquals(ClusterObserver.Acquisition.Outcome.CONFLICT, refused.outcome(), refused.toString());
                  if (early) {
                    // Its checkpoint rolled back with it. Read on member 1 directly: the subject's proxy may be down
                    StoredFlow stillSubmitted = Objects.requireNonNull(stored(pool, flowId));
                    assertEquals(FlowStatus.SUBMITTED, stillSubmitted.status());
                    assertEquals(1, stillSubmitted.version());
                  }
                } else {
                  held.release();
                  // Its commit reported, rather than its lock seen on member 2: the cleanup, retried, may already
                  // have released it there
                  awaitTrue(() -> acquired(observed, flowId), "the acquisition committed");
                  awaitTrue(
                      () ->
                          (threeStep
                                  ? ClusterItBrokenCleanup.BEFORE_FLOW_RUNS.get()
                                  : early ? ClusterItFlow.A_RUNS.get() : ClusterItFlow.B_RUNS.get())
                              == 1,
                      "the acquisition's work started");
                  if (early) {
                    // Read on member 1, where it committed, directly: the subject's proxy may be down
                    StoredFlow checkpointed = Objects.requireNonNull(stored(pool, flowId));
                    assertEquals(FlowStatus.RUNNING, checkpointed.status());
                    assertEquals(Checkpoint.BEFORE_FLOW, checkpointed.at());
                    assertTrue(observed.of(ClusterObserver.Acquisition.class).get(0).firstCheckpoint());
                  }
                  cleanupHold.release();
                  if (lossHook != null) {
                    CompletableFuture<Void> failed = lossHook;
                    assertThrows(ExecutionException.class, () -> failed.get(30, TimeUnit.SECONDS));
                    // A loss hook isn't retried: the voters delete the node, once it stops heartbeating
                    proxy.down();
                  }
                  // The voters' deletion, retried after its conflict, releases what the acquisition locked
                  awaitTrue(
                      () -> countOn(pool, "SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?",
                          node.nodeId()) == 0,
                      "the node deleted by the voters");
                  awaitTrue(() -> lockedBy(pool, node) == 0 && lockRows(pool, node) == 0, "released by the cleanup");
                  // The execution writes on, past the cleanup: refused, as a stale owner's
                  proxy.up();
                  work.countDown();
                  firstSave.complete(null);
                  if (started != null) {
                    ExecutionException e =
                        assertThrows(ExecutionException.class, () -> started.getFuture().get(30, TimeUnit.SECONDS));
                    assertTrue(hasCause(e, OwnershipLostException.class), causes(e));
                    if (threeStep) {
                      assertEquals(0, ClusterItThreeStepFlow.A_RUNS.get(), "step a, its BEFORE_FLOW save refused");
                    }
                  }
                }
                for (Pool member : List.of(pool, votersPool)) {
                  awaitTrue(() -> lockedBy(member, node) == 0, "nothing left locked with the node's lock");
                  awaitTrue(() -> lockRows(member, node) == 0, "the node's lock deleted");
                }
              } finally {
                work.countDown();
                firstSave.complete(null);
                ClusterItFlow.bGate = null;
                ClusterItFlow.aGate = null;
                ClusterItBrokenCleanup.beforeFlowGate = null;
              }
            });

        String flowId = Objects.requireNonNull(raced.get());
        ClusterExecutor finisher = built("it-finisher", builder -> builder.flowTypes(flowType));
        if (threeStep) {
          // ClusterItThreeStepFlow's
          finisher.engine().registerEventProfile(ClusterItBrokenCleanup.class);
        }
        finisher.start().get(30, TimeUnit.SECONDS);
        awaitTrue(() -> status(finisher, flowId) == FlowStatus.FINISHED, "finished");
        StoredFlow finished = Objects.requireNonNull(stored(finisher, flowId));
        assertEquals(
            threeStep ? "abc" : "ab", threeStep ? threeStepState(finished).trail : finalState(finished).trail);
        // What the acquisition's work starts with, BEFORE_FLOW, step a after its checkpoint, or step b: a stale
        // owner's, whose save is refused, then the finisher's
        int runs =
            threeStep
                ? ClusterItBrokenCleanup.BEFORE_FLOW_RUNS.get()
                : early ? ClusterItFlow.A_RUNS.get() : ClusterItFlow.B_RUNS.get();
        if (early && acquisitionWins) {
          // The finisher resumed it after its checkpoint
          assertEquals(List.of(false, true), ClusterItFlow.A_RESUMED);
        }
        if (threeStep && (acquisitionWins || cleanup == Cleanup.VOTERS)) {
          assertEquals(1, ClusterItThreeStepFlow.A_RUNS.get(), "step a: the finisher's run only");
        }
        if (acquisitionWins) {
          assertEquals(2, runs, "the stale owner's run, then the finisher's");
        } else if (cleanup == Cleanup.VOTERS) {
          assertEquals(1, runs, "the finisher's run only: the refused acquisition started nothing");
        } else {
          // Its node lost only to the hook, the subject may have rejoined and acquired the Flow anew before its shutdown
          assertTrue(runs == 1 || runs == 2, runs + " runs");
        }
        awaitTrue(() -> finisher.reservedFlows() == 0, "the finisher's reservations settled");
        for (Pool member : List.of(pool, votersPool)) {
          long before = member == pool ? orphans1 : orphans2;
          awaitTrue(() -> orphans(member) == before, "no new resource without its Flow");
        }
        awaitTrue(() -> voters.stream().allMatch(each -> each.reservedFlows() == 0), "voters' reservations settled");
      } finally {
        votersProxy.releaseHolds();
        lossProxy.releaseHolds();
        for (ClusterExecutor voter : voters) {
          voter.shutdown().get(60, TimeUnit.SECONDS);
        }
        await(votersPool.close());
        await(lossPool.close());
      }
    }
  }

  /**
   * The node's cleanup committed before the acquisition begins, unnoticed by the executor: its node is still
   * current to it. Its acquisitions fail each round, starting no work: a submitted Flow's first leaves no
   * resource.
   * The cleanup runs as the node's loss hook, through Ephemra's store, with the executor's own hook.
   */
  @Test
  void anAcquisitionAfterTheCleanupCommittedFindsTheLockGone() throws Exception {
    ClusterItFlow.A_RUNS.set(0);
    ClusterItFlow.B_RUNS.set(0);
    RecordingClusterObserver observed = new RecordingClusterObserver();
    ClusterExecutor subject = started("it-subject", observed::observing);
    ClusterExecutor.Node node = Objects.requireNonNull(subject.currentNode());
    long orphans = orphans(pool);
    new MySqlEphemraStore(pool, TABLES.ephemra())
        .runLossHook(
            new LostNode(node.nodeId(), "it-subject", true, LossReason.ABANDON),
            (tx, lost) -> Transactions.toCompletable(subject.releaseNode(tx, lost.nodeId())))
        .get(30, TimeUnit.SECONDS);
    assertEquals(0, lockRows(pool, node), "the node's lock deleted");
    assertEquals(node, subject.currentNode(), "still current to the executor");

    String neverRun = submitted(new ClusterItFlow(1));
    awaitTrue(() -> !observed.of(ClusterObserver.Acquisition.class).isEmpty(), "a first acquisition tried");
    ClusterObserver.Acquisition refusedFirst = observed.of(ClusterObserver.Acquisition.class).get(0);
    assertEquals(neverRun, refusedFirst.flowId());
    assertEquals(ClusterObserver.Acquisition.Outcome.LOCK_GONE, refusedFirst.outcome());
    assertInstanceOf(LockNotFoundException.class, refusedFirst.failure());
    assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a, of a first acquisition refused");
    assertEquals(FlowStatus.SUBMITTED, status(subject, neverRun));
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(neverRun)));
    assertEquals(List.of(), observed.of(ClusterObserver.OwnershipLost.class));
    // Out of the way of the executors that follow
    await(pool.preparedQuery(TABLES.render("DELETE FROM {flow} WHERE flow_id = ?")).execute(Tuple.of(neverRun)));

    String flowId = releasedFlow();
    ClusterItFlow.B_RUNS.set(0);
    // Only the acquisitions from here on: while the Flow was set up, the subject may have tried it too, and found
    // it taken by the executor setting it up
    int setUp = observed.of(ClusterObserver.Acquisition.class).size();
    long rounds = subject.pickUpRounds();
    // Past the Flow's due time, a second after its step a
    awaitTrue(() -> subject.pickUpRounds() >= rounds + 30, "pick-up rounds, the Flow due");
    assertEquals(0, ClusterItFlow.B_RUNS.get(), "step b, of pick-ups refused");
    List<ClusterObserver.Acquisition> refusedPickUps =
        observed.of(ClusterObserver.Acquisition.class).stream()
            .skip(setUp)
            .filter(acquisition -> acquisition.flowId().equals(flowId))
            .toList();
    assertFalse(refusedPickUps.isEmpty());
    for (ClusterObserver.Acquisition acquisition : refusedPickUps) {
      assertEquals(ClusterObserver.Acquisition.Outcome.LOCK_GONE, acquisition.outcome(), acquisition.toString());
    }
    assertEquals(
        0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
            flowKey(flowId)));

    ClusterExecutor finisher = started("it-finisher");
    awaitTrue(() -> status(finisher, flowId) == FlowStatus.FINISHED, "finished by another executor");
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
    assertSettled(finisher, flowId);
    awaitTrue(() -> subject.reservedFlows() == 0, "the refused pick-ups' reservations removed");
    assertEquals(orphans, orphans(pool), "no new resource without its Flow");
  }

  /**
   * A pick-up by the old node, held before its first statement, while the executor is partitioned away, voted out,
   * and rejoins as a new node, with a new lock. Released, the old acquisition finds its lock gone, and starts no
   * work; the rejoined executor then picks up the Flow, and finishes it once.
   */
  @Test
  void anAcquisitionQueuedAcrossARejoinFindsItsLockGone() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    ClusterExecutor third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    AtomicReference<FaultProxy.Hold> queued = new AtomicReference<>();
    String flowId = releasedFlow();
    withProxiedExecutor(
        proxy -> queued.set(proxy.hold(LOCK)),
        builder -> builder.ephemraConfig(quorumOfTwo),
        (executor, proxy) -> {
          ClusterExecutor.Node old = Objects.requireNonNull(executor.currentNode());
          long flowKey = flowKey(flowId);
          FaultProxy.Hold held = Objects.requireNonNull(queued.get());
          held.reached.get(30, TimeUnit.SECONDS);
          assertEquals(1, executor.reservedFlows(), "the old node's pick-up, queued");

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", old.nodeId()) == 0,
              "the old node deleted by the voters");
          assertEquals(0, lockRows(pool, old), "the old node's lock deleted");
          proxy.up();
          awaitTrue(
              () -> executor.currentNode() != null
                  && !Objects.requireNonNull(executor.currentNode()).nodeId().equals(old.nodeId()),
              "rejoined as a new node");
          ClusterExecutor.Node rejoined = Objects.requireNonNull(executor.currentNode());

          held.release();
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished by the rejoined node");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b: once, by the rejoined node");
          assertEquals(0, lockedBy(pool, old), "never locked with the old lock");
          assertEquals(rejoined, executor.currentNode(), "the same node since rejoining");
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          awaitTrue(
              () -> executor.reservedFlows() == 0 && second.reservedFlows() == 0 && third.reservedFlows() == 0,
              "reservations settled");
        });
  }

  /**
   * A pick-up committed, its reply lost: the executor doesn't know it holds the Flow, and starts no work from it.
   * Its recovery, a release of the tentative token, is held, and the executor partitioned away: the voters delete
   * its node, and their delete hook releases the Flow. Recovery's release, let through once the executor is back,
   * finds it released, and changes nothing. The Flow is finished once.
   */
  @Test
  void aPickUpWhoseCommitReplyIsLostIsReleasedByTheVoters() throws Exception {
    EphemraConfig quorumOfTwo = FAST.toBuilder().minQuorum(2).build();
    ClusterExecutor second = started("it-b", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    ClusterExecutor third = started("it-c", builder -> builder.ephemraConfig(quorumOfTwo).flowTypes());
    String flowId = releasedFlow();
    long flowKey = flowKey(flowId);
    AtomicReference<FaultProxy.ArmedThenHeld> armed = new AtomicReference<>();
    withProxiedExecutor(
        proxy -> armed.set(proxy.armThenHold(FaultProxy.Fault.LOSE_COMMIT_REPLY, PICK_UP, RELEASE)),
        builder -> builder.ephemraConfig(quorumOfTwo),
        (executor, proxy) -> {
          FaultProxy.ArmedThenHeld fault = Objects.requireNonNull(armed.get());
          fault.applied().get(30, TimeUnit.SECONDS);
          fault.then().reached.get(30, TimeUnit.SECONDS);
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          assertEquals(1, lockedBy(pool, node), "the pick-up committed");
          assertEquals(0, ClusterItFlow.B_RUNS.get(), "no work from an unknown pick-up");

          proxy.down();
          awaitTrue(
              () -> count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()) == 0,
              "the node deleted by the voters");
          assertEquals(0, lockedBy(pool, node), "released by the delete hook");
          assertEquals(0, lockRows(pool, node), "the node's lock deleted");

          proxy.up();
          proxy.releaseHolds();
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished by the rejoined executor");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          awaitTrue(
              () -> executor.reservedFlows() == 0 && second.reservedFlows() == 0 && third.reservedFlows() == 0,
              "reservations settled");
        });
  }

  /** Resources on {@code member} locked with {@code node}'s lock. */
  private static long lockedBy(Pool member, ClusterExecutor.Node node) {
    return countOn(member, "SELECT COUNT(*) FROM {flocker_resource} WHERE lock_id = ?", node.lockId());
  }

  /** Whether {@code node}'s lock exists on {@code member}: 1 or 0. */
  private static long lockRows(Pool member, ClusterExecutor.Node node) {
    return countOn(member, "SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId());
  }

  /** Resources on {@code member} without a Flow: left by an acquisition that half committed, or by other tests. */
  private static long orphans(Pool member) {
    return countOn(
        member,
        "SELECT COUNT(*) FROM {flocker_resource} r WHERE NOT EXISTS (SELECT 1 FROM {flow} f"
            + " WHERE f.flow_key = r.resource_id)");
  }

  private static long countOn(Pool member, String template, Object... args) {
    try {
      RowSet<Row> rows = await(member.preparedQuery(TABLES.render(template)).execute(Tuple.from(args)));
      return rows.iterator().next().getLong(0);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private Pool proxiedPool(MySQLConnectOptions direct, FaultProxy proxy) {
    return TestDatabases.pool()
        .with(new PoolOptions().setMaxSize(16))
        .connectingTo(TestDatabases.proxied(direct, proxy))
        .using(Objects.requireNonNull(vertx))
        .build();
  }

  // ---------------- Rollbacks the database doesn't report ----------------

  /** F-Locker's lock of a resource, in an acquisition. */
  private static final String LOCK = TABLES.render("UPDATE {flocker_resource} SET lock_id = ?,");

  /**
   * An acquisition rolled back unseen right after it locks the Flow's resource, as on Galera when a conflict goes to
   * a statement's close: its later statements run outside it, and its COMMIT succeeds. The guard fails it, so the
   * executor doesn't run the Flow it doesn't own; the next round acquires it, and runs it once.
   */
  @Test
  void anAcquisitionRolledBackUnseenIsRetriedNotRun() throws Exception {
    String flowId = releasedFlow();
    AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
    withProxiedExecutor(
        proxy -> applied.set(proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, LOCK)),
        builder -> {},
        (executor, proxy) -> {
          Objects.requireNonNull(applied.get()).get(30, TimeUnit.SECONDS);
          awaitTrue(() -> status(executor, flowId) == FlowStatus.FINISHED, "finished");
          assertEquals("ab", finalState(Objects.requireNonNull(stored(executor, flowId))).trail);
          assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b: once, by the acquisition that committed");
          assertSettled(executor, flowId);
        });
  }

  // ---------------- Shutdown racing an acquisition ----------------

  /**
   * Shutdown while a first acquisition's COMMIT is pending: its reservation PENDING. Shutdown waits for it, with its
   * node open. Once the commit goes through, the Flow doesn't start here: no step runs, and its token is released.
   * Shutdown then completes, and another executor runs the Flow, still only submitted, from the beginning.
   */
  @Test
  void shutdownWaitsForAPendingFirstAcquisitionAndReleasesIt() throws Exception {
    AtomicReference<String> acquiredFlowId = new AtomicReference<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        proxy -> {},
        // The acquisition writes nothing of the Flow: with its checkpoint, see the FIX-12C test of this
        builder ->
            observed.observing(builder).drainTimeout(Duration.ofSeconds(30)).firstCheckpointInAcquisition(false),
        (executor, proxy) -> {
          FaultProxy.Hold commit = proxy.holdCommit(FIRST_ACQUISITION);
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          String flowId = submitted(new ClusterItFlow(1));
          executor.requestPickUp();
          acquiredFlowId.set(flowId);
          commit.reached.get(30, TimeUnit.SECONDS);

          CompletableFuture<Void> shutdown = executor.shutdown();
          Thread.sleep(1_000);
          assertFalse(shutdown.isDone(), "shutdown waits for the pending acquisition");
          assertEquals(1, executor.reservedFlows());
          assertEquals(1, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));

          commit.release();
          shutdown.get(60, TimeUnit.SECONDS);
          long flowKey = flowKey(flowId);
          // Committed, then released before shutdown completed; the Flow never ran here
          StoredFlow stored = Objects.requireNonNull(stored(executor, flowId));
          assertEquals(FlowStatus.SUBMITTED, stored.status());
          assertEquals(1, stored.version());
          assertEquals(
              0,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL", flowKey),
              "released");
          // By settlement, releasing exactly its token: not by the node's close, which would find it unlocked. Created
          // locked at generation 1, released once
          List<ClusterObserver.Release> releases = observed.of(ClusterObserver.Release.class);
          assertEquals(1, releases.size(), releases.toString());
          assertEquals(ClusterObserver.Release.Outcome.RELEASED, releases.get(0).outcome());
          assertEquals(
              2, count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          assertEquals(0, ClusterItFlow.A_RUNS.get(), "step a");
          assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
        });

    String flowId = Objects.requireNonNull(acquiredFlowId.get());
    ClusterExecutor other = started("it-b");
    awaitTrue(() -> status(other, flowId) == FlowStatus.FINISHED, "finished by another executor");
    assertEquals("ab", finalState(Objects.requireNonNull(stored(other, flowId))).trail);
    assertEquals(1, ClusterItFlow.A_RUNS.get(), "step a");
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
    assertSettled(other, flowId);
  }

  /**
   * Shutdown while recovery from a pick-up's unknown outcome is pending: its release held before its UPDATE reaches
   * the database. Shutdown waits for it, with its node open; once the release goes through, it completes, and
   * everything this executor held is released. Another executor finishes the Flow.
   */
  @Test
  void shutdownWaitsForRecoveryFromAnUnknownPickUp() throws Exception {
    String flowId = releasedFlow();
    long flowKey = flowKey(flowId);
    AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
    AtomicReference<FaultProxy.Hold> recovery = new AtomicReference<>();
    RecordingClusterObserver observed = new RecordingClusterObserver();
    withProxiedExecutor(
        proxy -> {
          applied.set(proxy.arm(FaultProxy.Fault.LOSE_COMMIT_REPLY, PICK_UP));
          recovery.set(proxy.hold(RELEASE));
        },
        builder -> observed.observing(builder).drainTimeout(Duration.ofSeconds(30)),
        (executor, proxy) -> {
          ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
          Objects.requireNonNull(applied.get()).get(30, TimeUnit.SECONDS);
          FaultProxy.Hold release = Objects.requireNonNull(recovery.get());
          release.reached.get(30, TimeUnit.SECONDS);
          long generation =
              count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey);

          CompletableFuture<Void> shutdown = executor.shutdown();
          Thread.sleep(1_000);
          assertFalse(shutdown.isDone(), "shutdown waits for recovery");
          assertEquals(1, executor.reservedFlows());
          assertEquals(1, count("SELECT COUNT(*) FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          assertEquals(1, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          // Still held by the uncertain acquisition: the release hasn't reached the database
          assertEquals(
              node.lockId(), count("SELECT lock_id FROM {flocker_resource} WHERE resource_id = ?", flowKey));

          release.release();
          shutdown.get(60, TimeUnit.SECONDS);
          assertEquals(0, executor.reservedFlows());
          assertEquals(
              0,
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL", flowKey),
              "released");
          // By recovery, releasing exactly the tentative token: not by the node's close, which would find it unlocked
          List<ClusterObserver.Release> releases = observed.of(ClusterObserver.Release.class);
          assertEquals(1, releases.size(), releases.toString());
          assertEquals(ClusterObserver.Release.Reason.UNKNOWN_OUTCOME_RECOVERY, releases.get(0).reason());
          assertEquals(ClusterObserver.Release.Outcome.RELEASED, releases.get(0).outcome());
          assertEquals(
              generation + 1,
              count("SELECT ownership_generation FROM {flocker_resource} WHERE resource_id = ?", flowKey));
          assertEquals(0, count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = ?", node.nodeId()));
          assertEquals(0, count("SELECT COUNT(*) FROM {flocker_lock} WHERE lock_id = ?", node.lockId()));
          assertEquals(0, ClusterItFlow.B_RUNS.get(), "step b");
        });

    ClusterExecutor other = started("it-b");
    awaitTrue(() -> status(other, flowId) == FlowStatus.FINISHED, "finished by another executor");
    assertEquals("ab", finalState(Objects.requireNonNull(stored(other, flowId))).trail);
    assertEquals(1, ClusterItFlow.B_RUNS.get(), "step b");
    assertSettled(other, flowId);
  }

  /**
   * A test with an executor connected through a {@link FaultProxy}, armed before the executor starts, and holding
   * the first statement with a marker, if any.
   */
  private interface ProxiedTest {
    void run(ClusterExecutor executor, CompletableFuture<Void> fault, @Nullable FaultProxy.Hold hold)
        throws Exception;
  }

  private void withProxy(FaultProxy.Fault fault, String marker, ProxiedTest test) throws Exception {
    withProxy(fault, marker, null, test);
  }

  private void withProxy(FaultProxy.Fault fault, String marker, @Nullable String holdMarker, ProxiedTest test)
      throws Exception {
    withProxy(fault, marker, holdMarker, builder -> {}, test);
  }

  private void withProxy(
      FaultProxy.Fault fault,
      String marker,
      @Nullable String holdMarker,
      Consumer<ClusterExecutor.Builder> configure,
      ProxiedTest test)
      throws Exception {
    AtomicReference<CompletableFuture<Void>> applied = new AtomicReference<>();
    AtomicReference<FaultProxy.Hold> hold = new AtomicReference<>();
    withProxiedExecutor(
        proxy -> {
          applied.set(proxy.arm(fault, marker));
          hold.set(holdMarker == null ? null : proxy.hold(holdMarker));
        },
        configure,
        (executor, proxy) -> test.run(executor, Objects.requireNonNull(applied.get()), hold.get()));
  }

  /** A test with an executor connected through a {@link FaultProxy}. */
  private interface ProxiedExecutorTest {
    void run(ClusterExecutor executor, FaultProxy proxy) throws Exception;
  }

  /**
   * Runs {@code test} with an executor, {@code it-proxied}, connected through a {@link FaultProxy}: armed by {@code
   * beforeStart} before the executor starts, configured by {@code configure}. Its sweep is off: only recovery may
   * release what a lost commit acquired. Resets {@link ClusterItFlow}'s step counts.
   */
  private void withProxiedExecutor(
      Consumer<FaultProxy> beforeStart, Consumer<ClusterExecutor.Builder> configure, ProxiedExecutorTest test)
      throws Exception {
    withProxiedExecutor(Objects.requireNonNull(options), "it-proxied", beforeStart, configure, test);
  }

  /** {@link #withProxiedExecutor}, with the executor {@code executorId}, its proxy in front of {@code direct}. */
  private void withProxiedExecutor(
      MySQLConnectOptions direct,
      String executorId,
      Consumer<FaultProxy> beforeStart,
      Consumer<ClusterExecutor.Builder> configure,
      ProxiedExecutorTest test)
      throws Exception {
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      MySQLConnectOptions proxied = new MySQLConnectOptions(direct).setHost("127.0.0.1").setPort(proxy.port());
      Pool proxiedPool =
          TestDatabases.pool().with(new PoolOptions().setMaxSize(8)).connectingTo(proxied).using(vertx).build();
      try {
        beforeStart.accept(proxy);
        ClusterExecutor.Builder builder =
            configured(proxiedPool, executorId).sweepInterval(Duration.ofMinutes(10));
        configure.accept(builder);
        ClusterExecutor executor = builder.build();
        // ClusterItThreeStepFlow's; unused by the other FlowTypes
        executor.engine().registerEventProfile(ClusterItBrokenCleanup.class);
        try {
          ClusterItFlow.A_RUNS.set(0);
          ClusterItFlow.B_RUNS.set(0);
          ClusterItFlow.A_RESUMED.clear();
          executor.start().get(30, TimeUnit.SECONDS);
          test.run(executor, proxy);
        } finally {
          // Before its pool closes, with nothing held and the database up, as a failed test may have left it
          proxy.releaseHolds();
          proxy.up();
          executor.shutdown().get(60, TimeUnit.SECONDS);
        }
      } finally {
        await(proxiedPool.close());
      }
    }
  }

  /**
   * A Flow that ran step a, then was released by its executor's shutdown: RUNNING, unowned, soon due. No other executor
   * able to acquire its FlowType may be running: it could be the one to run step a.
   */
  private String releasedFlow() throws Exception {
    return releasedFlow(1_000);
  }

  /** {@link #releasedFlow()}, due {@code delayMillis} after step a. */
  private String releasedFlow(long delayMillis) throws Exception {
    ClusterExecutor first = started("it-a");
    String flowId = run(first, new ClusterItFlow(delayMillis)).getFlowId().toString();
    awaitTrue(() -> delayed(first, flowId), "saved with a due time");
    first.shutdown().get(60, TimeUnit.SECONDS);
    assertEquals(
        0,
        count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ? AND lock_id IS NOT NULL",
            flowKey(flowId)));
    return flowId;
  }

  /** Nothing left of the finished Flow: no resource, no reservation. */
  private static void assertSettled(ClusterExecutor executor, String flowId) throws Exception {
    assertEquals(0, count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id = ?", flowKey(flowId)));
    awaitTrue(() -> executor.reservedFlows() == 0, "reservations settled");
  }

  /** Whether {@code error} is a conflict: a deadlock, Galera's, or Galera's unreported, found by the guard. */
  private static boolean isConflict(Throwable error) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof HiddenRollbackException
          || (cause instanceof MySQLException && ((MySQLException) cause).getErrorCode() == 1213)) {
        return true;
      }
    }
    return false;
  }

  static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (type.isInstance(cause)) {
        return true;
      }
    }
    return false;
  }

  private static String causes(Throwable error) {
    StringWriter trace = new StringWriter();
    error.printStackTrace(new PrintWriter(trace));
    return trace.toString();
  }

  // ---------------- A heartbeat pool of its own ----------------

  /** How long the tests below hold every connection of an executor's pool: twice the local loss deadline. */
  private static final Duration SATURATED = FAST.expiryThreshold().minus(FAST.safetyMargin()).multipliedBy(2);

  /**
   * The control for {@link #heartbeatsGoThroughTheirOwnPoolWhileTheMainOneIsSaturated}: with heartbeats sharing the
   * executor's pool, every connection held past the local loss deadline starves them, and the executor gives its
   * node up. What saturation does to a shared pool, so the next test's survival is the heartbeat pool's doing.
   */
  @Test
  void aSaturatedSharedPoolStarvesHeartbeats() throws Exception {
    Saturation saturation = saturate(false);
    assertEquals(0, saturation.heartbeats(), "heartbeats while the pool was held");
    assertNotEquals(saturation.node(), saturation.after(), "the node given up");
  }

  /**
   * With a heartbeat pool of its own, an executor keeps its node while Flow work, here a test, holds every
   * connection of its pool past the local loss deadline: its heartbeats go on through their own connections.
   */
  @Test
  void heartbeatsGoThroughTheirOwnPoolWhileTheMainOneIsSaturated() throws Exception {
    Saturation saturation = saturate(true);
    // One every 100 ms, over the time held: at least a few, whatever the scheduling
    assertTrue(saturation.heartbeats() >= 5, saturation.heartbeats() + " heartbeats while the pool was held");
    assertEquals(saturation.node(), saturation.after(), "the same node");
  }

  /**
   * The node, its heartbeats committed while every connection of the executor's pool was held, and its node after.
   */
  record Saturation(ClusterExecutor.Node node, long heartbeats, @Nullable ClusterExecutor.Node after) {}

  /**
   * Starts an executor on a pool of 2 connections, with or without a heartbeat pool of 2 of its own, then holds both
   * of its pool's connections for {@link #SATURATED}, counting its node's heartbeats meanwhile.
   */
  private Saturation saturate(boolean ownHeartbeatPool) throws Exception {
    Pool main = sizedPool(2);
    Pool heartbeats = ownHeartbeatPool ? sizedPool(2) : null;
    try {
      ClusterExecutor.Builder builder = configured(main, "it-saturated");
      if (heartbeats != null) {
        builder.heartbeatPool(heartbeats);
      }
      ClusterExecutor executor = builder.build();
      try {
        executor.start().get(30, TimeUnit.SECONDS);
        ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
        List<SqlConnection> held = new ArrayList<>();
        long heartbeatsBefore;
        long heartbeatsAfter;
        try {
          for (int i = 0; i < 2; i++) {
            held.add(await(main.getConnection()));
          }
          heartbeatsBefore = heartbeatVersion(node);
          Thread.sleep(SATURATED.toMillis());
          heartbeatsAfter = heartbeatVersion(node);
        } finally {
          for (SqlConnection connection : held) {
            await(connection.close());
          }
        }
        return new Saturation(node, heartbeatsAfter - heartbeatsBefore, executor.currentNode());
      } finally {
        executor.shutdown().get(60, TimeUnit.SECONDS);
      }
    } finally {
      await(main.close());
      if (heartbeats != null) {
        await(heartbeats.close());
      }
    }
  }

  /** {@code node}'s heartbeat version, read through the tests' own pool: as voters see it. */
  private static long heartbeatVersion(ClusterExecutor.Node node) {
    return countOn(
        pool, "SELECT heartbeat_version FROM {ephemeral_node} WHERE ephemeral_node_id = ?", node.nodeId());
  }

  private Pool sizedPool(int connections) {
    return TestDatabases.pool()
        .with(new PoolOptions().setMaxSize(connections))
        .connectingTo(Objects.requireNonNull(options))
        .using(Objects.requireNonNull(vertx))
        .build();
  }

  // ---------------- Helpers ----------------

  /** The database's connection options, from the environment; shared with {@link CrashingExecutor}. */
  static MySQLConnectOptions connectOptions(String host) {
    return TestDatabases.cachingStatements(TestDatabases.connectOptions(host));
  }

  /** A creator of these tests' Flows, on their own pool: never through an executor's proxy. */
  private static ClusterFlowCreator.Builder creator() {
    return creator(pool);
  }

  private static ClusterFlowCreator.Builder creator(Pool pool) {
    return ClusterFlowCreator.builder(pool)
        .tables(TABLES)
        .flowTypes(
            ClusterItFlow.class,
            ClusterItThreeStepFlow.class,
            ClusterItPlainThreeStepFlow.class,
            ClusterItLoadFlow.class,
            ClusterItEndingFlow.class);
  }

  /** Submits {@code flow}, for any executor to run at its next poll; its FlowId. */
  private static String submitted(Object flow) {
    return creator().build().create(flow).orTimeout(30, TimeUnit.SECONDS).join().toString();
  }

  /** Submits {@code flow}, due in {@code delay}; its FlowId. */
  private static String submitted(Object flow, Duration delay) {
    return creator().build().create(flow, Instant.now().plus(delay)).orTimeout(30, TimeUnit.SECONDS).join().toString();
  }

  /**
   * A Flow submitted by {@link #run}: its id, and how its first execution in this JVM ends. An application can't know
   * the latter: executors report it here, being {@link #configured} to.
   */
  static final class Execution<T> {
    private static final Map<String, Execution<?>> BY_FLOW_ID = new ConcurrentHashMap<>();

    private final FlowId flowId;
    private final CompletableFuture<T> future = new CompletableFuture<>();
    private final AtomicBoolean started = new AtomicBoolean();

    private Execution(FlowId flowId) {
      this.flowId = flowId;
    }

    FlowId getFlowId() {
      return flowId;
    }

    /** Fails as the execution does; never completes if none starts. */
    CompletableFuture<T> getFuture() {
      return future;
    }

    @SuppressWarnings("unchecked")
    private void follow(FlowFuture<?> execution) {
      if (started.compareAndSet(false, true)) {
        CompletableFuture<?> unused =
            execution
                .getFuture()
                .whenComplete(
                    (result, error) -> {
                      if (error == null) {
                        future.complete((T) result);
                      } else {
                        future.completeExceptionally(error);
                      }
                    });
      }
    }

    /** An executor of this JVM started or resumed a Flow. */
    static void started(FlowFuture<?> execution) {
      Execution<?> followed = BY_FLOW_ID.get(execution.getFlowId().toString());
      if (followed != null) {
        followed.follow(execution);
      }
    }
  }

  /**
   * Submits {@code flow}, and has {@code executor} look for it. It must be the only one running that can acquire it,
   * if the test needs it to be the one.
   */
  private static <T> Execution<T> run(ClusterExecutor executor, T flow) {
    return run(pool, executor, flow);
  }

  /** {@link #run(ClusterExecutor, Object)}, submitting through {@code pool}: for {@link CrashingExecutor}. */
  static <T> Execution<T> run(Pool pool, ClusterExecutor executor, T flow) {
    FlowerId flowId = new FlowerId();
    Execution<T> execution = new Execution<>(flowId);
    // Before it's submitted, so its first execution finds it
    Execution.BY_FLOW_ID.put(flowId.toString(), execution);
    FlowId unused =
        creator(pool)
            .notifier(executor::requestPickUp)
            .build()
            .create(flowId, Objects.requireNonNull(flow), null)
            .orTimeout(30, TimeUnit.SECONDS)
            .join();
    return execution;
  }

  private static void resetRuns() {
    ClusterItFlow.A_RESUMED.clear();
    ClusterItFlow.A_RUNS.set(0);
    ClusterItFlow.B_RUNS.set(0);
  }

  /** An executor of these tests' tables and Flow, with fast timings; shared with {@link CrashingExecutor}. */
  static ClusterExecutor.Builder configured(Pool pool, String executorId) {
    return ClusterExecutor.builder(pool, executorId)
        .tables(TABLES)
        .flowTypes(ClusterItFlow.class)
        .ephemraConfig(FAST)
        .onExecution(Execution::started)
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
    await(GuardedTransactions.run(pool, tx -> flocker.createResource(tx, flowKey, List.of()).mapEmpty()));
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

  /** The Flow's record, read with {@code pool}, not through any executor. */
  @Nullable
  private static StoredFlow stored(Pool pool, String flowId) {
    try {
      return new MySqlFlowStore(pool, TABLES.flows()).get(flowId).get().orElse(null);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  @Nullable
  private static StoredFlow stored(ClusterExecutor executor, String flowId) {
    try {
      return executor.store().get(flowId).get().orElse(null);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  /** The Flow's state, from its stored checkpoint. */
  private static ClusterItFlow finalState(StoredFlow stored) {
    PersistentStateMapping mapping = Objects.requireNonNull(PersistentStateMapping.of(ClusterItFlow.class));
    byte[] checkpoint = Objects.requireNonNull(stored.checkpoint(), "missing checkpoint for " + stored.flowId());
    ClusterItFlow state = new ClusterItFlow();
    mapping.restore(state, mapping.serializer().deserializeCheckpoint(checkpoint).flowState());
    return state;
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
  /** How many times each step ran in this JVM: a resumed Flow runs only what's left. */
  static final AtomicInteger A_RUNS = new AtomicInteger();
  static final AtomicInteger B_RUNS = new AtomicInteger();
  /** What each run of step a in this JVM was told by {@code wasResumed()}, in order. */
  static final List<Boolean> A_RESUMED = new CopyOnWriteArrayList<>();
  /** If set, step b waits for it before returning: its execution keeps the Flow meanwhile. */
  static volatile @Nullable CountDownLatch bGate;
  /** If set, step a waits for it before returning, once counted. */
  static volatile @Nullable CountDownLatch aGate;

  @State @Persist String trail = "";
  @State @Persist long delayMillis = 1;

  ClusterItFlow() {}

  ClusterItFlow(long delayMillis) {
    this.delayMillis = delayMillis;
  }

  @SimpleStepFunction
  static Transition a(
      @InOut(throwIfNull = true) InOutPrm<String> trail,
      @In long delayMillis,
      @RuntimeStateSetup RuntimeStateSetupPrm setup,
      @StepRef Transition b) {
    A_RUNS.incrementAndGet();
    A_RESUMED.add(setup.wasResumed());
    await(aGate, "step a");
    trail.setOutValue(trail.getInValue() + "a");
    return b.setDelay(Duration.ofMillis(delayMillis));
  }

  @SimpleStepFunction
  static Transition b(@InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    B_RUNS.incrementAndGet();
    trail.setOutValue(trail.getInValue() + "b");
    await(bGate, "step b");
    return end;
  }

  private static void await(@Nullable CountDownLatch gate, String step) {
    if (gate != null) {
      try {
        if (!gate.await(60, TimeUnit.SECONDS)) {
          throw new IllegalStateException(step + "'s gate wasn't opened");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }
}

/**
 * Three steps, a, b and c, without delays, each adding its letter to the state. A test can run an action inside a
 * step, once, right before it returns: e.g. to arm a proxy for the save that follows it. And make steps fail, every
 * time they run, after that action.
 */
@FlowType(name = "ClusterIT_ThreeStep", firstStep = "a")
@EventProfiles(ClusterItBrokenCleanup.class)
@Persistent
class ClusterItThreeStepFlow {
  static final AtomicInteger A_RUNS = new AtomicInteger();
  static final AtomicInteger B_RUNS = new AtomicInteger();
  static final AtomicInteger C_RUNS = new AtomicInteger();
  /** By step name: run once, by the next run of that step. */
  static final Map<String, Runnable> BEFORE_RETURNING = new ConcurrentHashMap<>();
  /** Steps that throw {@link StepFailure}, each time they run. */
  static final Set<String> FAILING = ConcurrentHashMap.newKeySet();

  /** What a failing step throws. */
  static final class StepFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;

    StepFailure(String step) {
      super("step " + step + " fails, as the test wants");
    }
  }

  @State @Persist String trail = "";

  static void reset() {
    A_RUNS.set(0);
    B_RUNS.set(0);
    C_RUNS.set(0);
    BEFORE_RETURNING.clear();
    FAILING.clear();
    ClusterItBrokenCleanup.BROKEN.set(false);
    ClusterItBrokenCleanup.BEFORE_FLOW_RUNS.set(0);
    ClusterItBrokenCleanup.beforeFlowGate = null;
  }

  private static void ran(String step, AtomicInteger runs, InOutPrm<String> trail) {
    runs.incrementAndGet();
    trail.setOutValue(trail.getInValue() + step);
    Runnable action = BEFORE_RETURNING.remove(step);
    if (action != null) {
      action.run();
    }
    if (FAILING.contains(step)) {
      throw new StepFailure(step);
    }
  }

  @SimpleStepFunction
  static Transition a(@InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition b) {
    ran("a", A_RUNS, trail);
    return b;
  }

  @SimpleStepFunction
  static Transition b(@InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition c) {
    ran("b", B_RUNS, trail);
    return c;
  }

  @SimpleStepFunction
  static Transition c(@InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    ran("c", C_RUNS, trail);
    return end;
  }
}

/** {@link ClusterItThreeStepFlow} without its EventProfile, which a FlowSubType doesn't inherit. */
@FlowType(name = "ClusterIT_PlainThreeStep", extendz = ClusterItThreeStepFlow.class)
@Persistent
class ClusterItPlainThreeStepFlow extends ClusterItThreeStepFlow {}

/** One step, run {@code iterations} times, then the end, delayed if {@code delayMillis} isn't zero. No EventProfiles. */
@FlowType(name = "ClusterIT_Ending", firstStep = "again")
@Persistent
class ClusterItEndingFlow {
  static final AtomicInteger RUNS = new AtomicInteger();
  /** Run once, by the next last iteration, before it returns. */
  private static final AtomicReference<Runnable> IN_LAST = new AtomicReference<>();

  @State @Persist int iterations;
  @State @Persist long delayMillis;
  @State @Persist int done;

  ClusterItEndingFlow() {}

  ClusterItEndingFlow(int iterations, long delayMillis) {
    this.iterations = iterations;
    this.delayMillis = delayMillis;
  }

  static void reset(@Nullable Runnable inLast) {
    RUNS.set(0);
    IN_LAST.set(inLast);
  }

  @SimpleStepFunction
  static Transition again(
      @In int iterations,
      @In long delayMillis,
      @InOut(throwIfNull = true) InOutPrm<Integer> done,
      @StepRef Transition again,
      @Terminal Transition end) {
    RUNS.incrementAndGet();
    int now = done.getInValue() + 1;
    done.setOutValue(now);
    if (now < iterations) {
      return again;
    }
    Runnable action = IN_LAST.getAndSet(null);
    if (action != null) {
      action.run();
    }
    return delayMillis == 0 ? end : end.setDelay(Duration.ofMillis(delayMillis));
  }
}

/**
 * A cleanup of {@link ClusterItThreeStepFlow}'s, whose FLOW_EXCEPTION finalizer fails while {@link #BROKEN}: that
 * skips PersistenceProfile's FLOW_EXCEPTION save, which runs last, so the Flow's failure is recorded after it ends,
 * with {@code FlowStore.fail}. It also counts the Flow's starts, and can hold one off before its BEFORE_FLOW save.
 */
@EventProfileContainer(name = "ClusterIT_BrokenCleanup")
class ClusterItBrokenCleanup {
  static final AtomicBoolean BROKEN = new AtomicBoolean();
  /** How many executions reached BEFORE_FLOW. */
  static final AtomicInteger BEFORE_FLOW_RUNS = new AtomicInteger();
  /** If set, what executions wait for before their BEFORE_FLOW save, blocking no thread. */
  @Nullable static volatile CompletableFuture<Void> beforeFlowGate;

  /** What the cleanup throws. */
  static final class CleanupFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;

    CleanupFailure() {
      super("the cleanup fails, as the test wants");
    }
  }

  public ClusterItBrokenCleanup() {}

  @EventFunction(types = EventType.BEFORE_FLOW, concurrency = Concurrency.SYNCHRONIZED)
  static CompletableFuture<Void> beforeFlow() {
    CompletableFuture<Void> gate = beforeFlowGate;
    BEFORE_FLOW_RUNS.incrementAndGet();
    return gate != null ? gate : CompletableFuture.completedFuture(null);
  }

  @EventFunction(types = EventType.FLOW_EXCEPTION, concurrency = Concurrency.FINALIZER)
  static void cleanUp() {
    if (BROKEN.get()) {
      throw new CleanupFailure();
    }
  }
}

/**
 * A Flow for load: step a, then b once its due time comes, then c after holding its execution for a while, or at
 * once. Each step adds its letter to the state, and counts its runs by the Flow's id.
 */
@FlowType(name = "ClusterIT_Load", firstStep = "a")
@Persistent
class ClusterItLoadFlow {
  /** By the Flow's id: runs of a, b and c, in this JVM. */
  static final Map<Long, AtomicIntegerArray> RUNS = new ConcurrentHashMap<>();

  @State @Persist long id;
  /** When b is due, in epoch milliseconds. */
  @State @Persist long dueAtMillis;
  /** The delay before c. */
  @State @Persist long holdMillis = 1;
  @State @Persist String trail = "";

  ClusterItLoadFlow() {}

  ClusterItLoadFlow(long id, long dueAtMillis, long holdMillis) {
    this.id = id;
    this.dueAtMillis = dueAtMillis;
    this.holdMillis = holdMillis;
  }

  /** How many Flows ran c. */
  static int finished() {
    int count = 0;
    for (AtomicIntegerArray runs : RUNS.values()) {
      if (runs.get(2) > 0) {
        count++;
      }
    }
    return count;
  }

  /** Runs of a, b and c of the Flow {@code id}. */
  static int[] runs(long id) {
    AtomicIntegerArray runs = RUNS.getOrDefault(id, new AtomicIntegerArray(3));
    return new int[] {runs.get(0), runs.get(1), runs.get(2)};
  }

  private static void ran(long id, int step, String letter, InOutPrm<String> trail) {
    RUNS.computeIfAbsent(id, ignored -> new AtomicIntegerArray(3)).incrementAndGet(step);
    trail.setOutValue(trail.getInValue() + letter);
  }

  @SimpleStepFunction
  static Transition a(
      @In long id,
      @In long dueAtMillis,
      @InOut(throwIfNull = true) InOutPrm<String> trail,
      @StepRef Transition b) {
    ran(id, 0, "a", trail);
    return b.setDelay(Duration.ofMillis(Math.max(1, dueAtMillis - System.currentTimeMillis())));
  }

  @SimpleStepFunction
  static Transition b(
      @In long id, @In long holdMillis, @InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition c) {
    ran(id, 1, "b", trail);
    return c.setDelay(Duration.ofMillis(holdMillis));
  }

  @SimpleStepFunction
  static Transition c(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    ran(id, 2, "c", trail);
    return end;
  }
}
