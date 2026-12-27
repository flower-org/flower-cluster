package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.transit.Terminal;
import com.flower.cluster.ScriptedDatabase.Answer;
import com.flower.conf.FlowFuture;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.PersistentStateMapping;
import com.flower.persistence.PreparedStart;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import com.flower.persistence.mysql.MySqlFlowStore;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * {@link ClusterExecutor.Builder#firstCheckpointInAcquisition} (FIX-12C) without a database: a pick-up of one
 * candidate, and the Flow it starts, through the real executor, engine, persistence, store, hook and guard, the
 * answers scripted. What it costs, what it writes, and what's left as it was when it can't be done.
 */
class FirstCheckpointStatementsTest {
  private static final String CANDIDATES = " AS due, ";
  private static final String CREATE_LOCKED = "INSERT INTO `flocker_resource` (resource_id, lock_id,";
  private static final String TRY_LOCK = "UPDATE `flocker_resource` SET lock_id = ?,";
  private static final String FLOW_ROW = "SELECT flow_id,";
  private static final String FIRST = "UPDATE `flower_flow` SET `status` = 'RUNNING'";
  private static final String FENCE = "UPDATE `flocker_resource` SET fence_count";
  private static final String DELETE_RESOURCE = "DELETE FROM `flocker_resource`";
  private static final String SAVE = "UPDATE `flower_flow` SET `status` = ?";
  private static final List<String> MARKERS =
      List.of(CREATE_LOCKED, TRY_LOCK, FLOW_ROW, FIRST, FENCE, DELETE_RESOURCE, SAVE, "COMMIT", "ROLLBACK");
  private static final long FLOW_KEY = 5;
  private static final String TYPE = PersistentStateMapping.flowTypeName(ClusterItEndingFlow.class);
  private static final String LARGE = PersistentStateMapping.flowTypeName(FirstCheckpointLargeFlow.class);

  private final String flowId = new FlowerId().toString();
  private final byte[] initialState =
      FlowSubmission.of(new FlowerId(), new ClusterItEndingFlow(2, 0), null).initialState();
  private final RecordingClusterObserver observed = new RecordingClusterObserver();
  private final RecordingObserver transactions = new RecordingObserver();
  private final List<StoredFlow> unresumable = new CopyOnWriteArrayList<>();
  private final AtomicReference<FlowFuture<?>> started = new AtomicReference<>();
  private final List<ClusterExecutor> executors = new ArrayList<>();

  /** Whether the candidate has a resource: released before, or never acquired. */
  private boolean hasResource;
  /** The Flow's row, read once it's locked. */
  private Map<String, Object> row = submittedRow(TYPE, null);
  private Answer firstAnswer = Answer.updated(1);
  @Nullable private ScriptedDatabase database;

  @AfterEach
  void shutDown() throws Exception {
    for (ClusterExecutor executor : executors) {
      executor.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  private Map<String, Object> submittedRow(String type, @Nullable LocalDateTime due) {
    Map<String, Object> columns = new java.util.LinkedHashMap<>();
    columns.put("flow_id", flowId);
    columns.put("flow_type_name", type);
    columns.put("status", "SUBMITTED");
    columns.put("version", 1L);
    columns.put("at", null);
    columns.put("execute_at", due);
    columns.put("checkpoint", Buffer.buffer(initialState));
    columns.put("failure", null);
    return columns;
  }

  private Answer answer(String sql) {
    if (sql.contains(CANDIDATES)) {
      return Answer.row(
          "flow_key", FLOW_KEY, "flow_id", flowId, "due", LocalDateTime.of(2026, 1, 1, 0, 0), "resource_id",
          hasResource ? FLOW_KEY : null);
    }
    if (sql.startsWith(FLOW_ROW)) {
      return new Answer(List.of(row), 0, null);
    }
    if (sql.startsWith(FIRST)) {
      return firstAnswer;
    }
    return Answer.updated(1);
  }

  /** Picks the candidate up with an executor configured by {@code configure}; its acquisition, once reported. */
  private ClusterObserver.Acquisition pickUp(Consumer<ClusterExecutor.Builder> configure) throws Exception {
    database = new ScriptedDatabase(this::answer);
    ClusterExecutor.Builder builder =
        observed
            .observing(ClusterExecutor.builder(database.pool(), "unit"))
            .transactionObserver(transactions)
            .flowTypes(ClusterItEndingFlow.class, FirstCheckpointLargeFlow.class)
            .onExecution(started::set)
            .onUnresumable((stored, e) -> unresumable.add(stored))
            .drainTimeout(Duration.ofSeconds(5));
    configure.accept(builder);
    ClusterExecutor executor = builder.build();
    executors.add(executor);
    executor.engine().initialize();
    executor.pickUp(() -> new ClusterExecutor.Node("node", 7));
    List<ClusterObserver.Acquisition> acquisitions = observed.of(ClusterObserver.Acquisition.class);
    assertEquals(1, acquisitions.size());
    return acquisitions.get(0);
  }

  private ClusterObserver.Acquisition pickUpWithIt() throws Exception {
    return pickUp(builder -> builder.firstCheckpointInAcquisition(true));
  }

  private void awaitFinished() throws Exception {
    FlowFuture<?> flow = started.get();
    assertNotNull(flow, "no execution started");
    flow.getFuture().get(30, TimeUnit.SECONDS);
  }

  /** The statements that matter here, in order, the guard's and the reads' left out. */
  private List<String> marked() {
    return List.copyOf(database().statements).stream()
        .flatMap(sql -> MARKERS.stream().filter(sql::startsWith).limit(1))
        .toList();
  }

  private ScriptedDatabase database() {
    return java.util.Objects.requireNonNull(database);
  }

  private Tuple parametersOf(String marker, int occurrence) {
    int seen = 0;
    int prepared = 0;
    for (String sql : database().statements) {
      boolean isPrepared = !sql.startsWith("SET ") && !sql.startsWith("SAVEPOINT") && !sql.startsWith("RELEASE")
          && !sql.startsWith("ROLLBACK TO") && !sql.equals("COMMIT") && !sql.equals("ROLLBACK") && !sql.equals("BEGIN");
      if (sql.startsWith(marker) && seen++ == occurrence) {
        return database().parameters.get(prepared);
      }
      if (isPrepared) {
        prepared++;
      }
    }
    throw new AssertionError(marker + " #" + occurrence + " not sent: " + database().statements);
  }

  private long committedWrites(HookedWrite.Kind kind) {
    return observed.of(FlowWriteEvent.class).stream()
        .filter(write -> write.outcome() == FlowWriteEvent.Outcome.COMMITTED && write.kind() == kind)
        .count();
  }

  /**
   * A submitted Flow's first acquisition writes its BEFORE_FLOW checkpoint before its COMMIT, and the Flow doesn't save
   * it again: one guarded transaction less, its next save continuing from version 2.
   */
  @Test
  void theAcquisitionWritesItAndTheFlowDoesntSaveItAgain() throws Exception {
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    awaitFinished();
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisition.outcome());
    assertTrue(acquisition.firstCheckpoint());
    assertEquals(
        List.of(CREATE_LOCKED, FLOW_ROW, FIRST, "COMMIT", FENCE, SAVE, "COMMIT", DELETE_RESOURCE, SAVE, "COMMIT"),
        marked());

    Tuple first = parametersOf(FIRST, 0);
    assertEquals(FLOW_KEY, first.getLong(1));
    assertEquals(flowId, first.getString(2));
    assertEquals(1L, first.getLong(3), "over the submitted record's version");
    assertEquals(TYPE, first.getString(4));
    // The checkpoint the Flow's own save would have written
    StoredFlow submitted = StoredFlow.submitted(flowId, TYPE, 1, null, initialState);
    PreparedStart again = executors.get(0).persistence().prepareStart(submitted).orElseThrow();
    assertArrayEquals(again.checkpoint(), first.getBuffer(0).getBytes());
    assertEquals(2L, parametersOf(SAVE, 0).getLong(7), "the step's save continues from the checkpoint's version");

    assertEquals(1, committedWrites(HookedWrite.Kind.UPDATE));
    assertEquals(1, committedWrites(HookedWrite.Kind.FINAL));
    assertEquals(
        List.of(ClusterExecutor.OP_ACQUIRE, "store.save", "store.save"),
        transactions.events().stream()
            .filter(event -> event.outcome() == TransactionEvent.Outcome.COMMITTED)
            .map(TransactionEvent::operation)
            .toList());
  }

  /** On by default. */
  @Test
  void onByDefault() throws Exception {
    assertTrue(pickUp(builder -> {}).firstCheckpoint());
    assertTrue(marked().contains(FIRST));
  }

  /** Off: the acquisition as before, and the Flow's own BEFORE_FLOW save. */
  @Test
  void off() throws Exception {
    ClusterObserver.Acquisition acquisition = pickUp(builder -> builder.firstCheckpointInAcquisition(false));
    awaitFinished();
    assertFalse(acquisition.firstCheckpoint());
    assertEquals(
        List.of(
            CREATE_LOCKED, FLOW_ROW, "COMMIT", FENCE, SAVE, "COMMIT", FENCE, SAVE, "COMMIT", DELETE_RESOURCE, SAVE,
            "COMMIT"),
        marked());
    assertEquals(1L, parametersOf(SAVE, 0).getLong(7), "BEFORE_FLOW over the submitted record");
    assertEquals(2, committedWrites(HookedWrite.Kind.UPDATE));
    // One guarded transaction more than with it
    assertEquals(
        List.of(ClusterExecutor.OP_ACQUIRE, "store.save", "store.save", "store.save"),
        transactions.events().stream()
            .filter(event -> event.outcome() == TransactionEvent.Outcome.COMMITTED)
            .map(TransactionEvent::operation)
            .toList());
  }

  /** A submitted Flow released before its first checkpoint has its resource: reacquired, it gets it too. */
  @Test
  void aReleasedSubmittedFlowsReacquisitionWritesItToo() throws Exception {
    hasResource = true;
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    awaitFinished();
    assertTrue(acquisition.firstCheckpoint());
    assertEquals(List.of(TRY_LOCK, FLOW_ROW, FIRST, "COMMIT"), marked().subList(0, 4));
  }

  /** A Flow that ran is resumed as before: nothing written by its acquisition. */
  @Test
  void aRunningFlowsAcquisitionWritesNothing() throws Exception {
    hasResource = true;
    row = submittedRow(TYPE, null);
    row.put("status", "RUNNING");
    row.put("at", "AFTER_STEP_ITERATION");
    row.put("version", 2L);
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisition.outcome());
    assertFalse(acquisition.firstCheckpoint());
    assertFalse(marked().contains(FIRST));
  }

  /** Not due yet on the executor's clock, however little: it would wait before BEFORE_FLOW, so nothing's written. */
  @Test
  void oneNotDueYetIsStartedAsBefore() throws Exception {
    LocalDateTime later = LocalDateTime.now(ZoneOffset.UTC).plusHours(1).truncatedTo(ChronoUnit.MILLIS);
    row = submittedRow(TYPE, later);
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisition.outcome());
    assertFalse(acquisition.firstCheckpoint());
    assertEquals(List.of(CREATE_LOCKED, FLOW_ROW, "COMMIT"), marked());
  }

  /**
   * One that can't be reconstructed: nothing written, the acquisition commits, and its start is refused as before:
   * reported, and released.
   */
  @Test
  void oneThatCantBeReconstructedIsRefusedAsBefore() throws Exception {
    row = submittedRow("ClusterIT_NoSuchType", null);
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisition.outcome());
    assertFalse(acquisition.firstCheckpoint());
    assertFalse(marked().contains(FIRST));
    assertEquals(1, unresumable.size());
    assertEquals(flowId, unresumable.get(0).flowId());
  }

  /** A database error of the write fails the acquisition with it: rolled back, nothing started. */
  @Test
  void aDatabaseErrorOfTheWriteFailsTheAcquisition() throws Exception {
    MySQLException deadlock = new MySQLException("Deadlock found", 1213, "40001");
    firstAnswer = Answer.failed(deadlock);
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.CONFLICT, acquisition.outcome());
    assertFalse(acquisition.firstCheckpoint());
    assertEquals(deadlock, acquisition.failure());
    assertEquals(List.of(CREATE_LOCKED, FLOW_ROW, FIRST, "ROLLBACK"), marked().subList(0, 4));
    assertFalse(marked().contains("COMMIT"));
    assertEquals(null, started.get());
    assertEquals(0, executors.get(0).reservedFlows());
  }

  /** Its row not written: a bug, failing the acquisition, not a lost race. */
  @Test
  void noRowWrittenFailsTheAcquisition() throws Exception {
    firstAnswer = Answer.updated(0);
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, acquisition.outcome());
    assertInstanceOf(IllegalStateException.class, acquisition.failure());
    assertFalse(marked().contains("COMMIT"));
    assertEquals(null, started.get());
  }

  /** A checkpoint larger than the store takes is left to the Flow's own save, which fails as it always did. */
  @Test
  void aCheckpointTooLargeIsntWritten() throws Exception {
    byte[] large =
        FlowSubmission.of(
                new FlowerId(), new FirstCheckpointLargeFlow("x".repeat(MySqlFlowStore.MAX_CHECKPOINT_BYTES)), null)
            .initialState();
    row = submittedRow(LARGE, null);
    row.put("checkpoint", Buffer.buffer(large));
    ClusterObserver.Acquisition acquisition = pickUpWithIt();
    assertEquals(ClusterObserver.Acquisition.Outcome.ACQUIRED, acquisition.outcome());
    assertFalse(acquisition.firstCheckpoint());
    assertFalse(marked().contains(FIRST));
    // Nor written if asked anyway
    PreparedStart start =
        executors.get(0)
            .persistence()
            .prepareStart(StoredFlow.submitted(flowId, LARGE, 1, null, large))
            .orElseThrow();
    assertFalse(MySqlFlowStore.acceptsFirstCheckpoint(start));
    assertTrue(executors.get(0).store().saveFirstCheckpoint(fakeTransaction(), FLOW_KEY, start).failed());
  }

  private static io.vertx.sqlclient.SqlConnection fakeTransaction() {
    io.vertx.sqlclient.Transaction transaction =
        (io.vertx.sqlclient.Transaction)
            java.lang.reflect.Proxy.newProxyInstance(
                FirstCheckpointStatementsTest.class.getClassLoader(),
                new Class<?>[] {io.vertx.sqlclient.Transaction.class},
                (proxy, method, args) -> {
                  throw new UnsupportedOperationException(method.toString());
                });
    return (io.vertx.sqlclient.SqlConnection)
        java.lang.reflect.Proxy.newProxyInstance(
            FirstCheckpointStatementsTest.class.getClassLoader(),
            new Class<?>[] {io.vertx.sqlclient.SqlConnection.class},
            (proxy, method, args) -> {
              if (method.getName().equals("transaction")) {
                return transaction;
              }
              throw new UnsupportedOperationException(method.toString());
            });
  }
}

/** A Flow whose state is as large as it's made. */
@FlowType(name = "FirstCheckpoint_Large", firstStep = "end")
@Persistent
class FirstCheckpointLargeFlow {
  @State @Persist String payload;

  FirstCheckpointLargeFlow() {}

  FirstCheckpointLargeFlow(String payload) {
    this.payload = payload;
  }

  @SimpleStepFunction
  static Transition end(@Terminal Transition end) {
    return end;
  }
}
