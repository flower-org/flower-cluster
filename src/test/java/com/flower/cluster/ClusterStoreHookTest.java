package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flocker.mysql.OwnershipLostException;
import com.flower.cluster.ScriptedDatabase.Answer;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowSave;
import com.flower.persistence.mysql.FlowWriteConflictException;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.mysqlclient.MySQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The statements of an execution's saves, and what a refused one is reported as, without a database: the executor's
 * store, hook and guard are the real ones, the answers scripted.
 */
class ClusterStoreHookTest {
  private static final String FLOW = "flow-1";
  private static final OwnershipToken TOKEN = new OwnershipToken(5, 7, 3);
  private static final String FLOW_READ = "SELECT flow_key";
  private static final String FENCE = "UPDATE `flocker_resource` SET fence_count";
  private static final String DELETE_RESOURCE =
      "DELETE FROM `flocker_resource` WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?";
  private static final String SAVE = "UPDATE `flower_flow`";

  /** The answers to statements starting so: by default the token is the owner's, and every write matches. */
  private final Map<String, Answer> answers = new HashMap<>();
  private final ScriptedDatabase database =
      new ScriptedDatabase(
          sql -> {
            this.onStatement.accept(sql);
            return answers.getOrDefault(shortened(sql), Answer.updated(1));
          });
  /** Told of each statement before it's answered. */
  private Consumer<String> onStatement = sql -> {};
  private final RecordingClusterObserver observed = new RecordingClusterObserver();
  private ClusterExecutor executor;
  private Reservations.Reservation reservation;
  private ClusterExecutionContext execution;

  @BeforeEach
  void setUp() {
    ClusterExecutor.Builder builder =
        ClusterExecutor.builder(database.pool(), "unit").flowTypes(ClusterItFlow.class);
    observed.observing(builder);
    executor = builder.build();
    reservation = executor.reservations().tryReserve(FLOW);
    executor.reservations().publish(reservation, TOKEN);
    execution = new ClusterExecutionContext(executor, reservation);
  }

  @AfterEach
  void shutDown() throws Exception {
    executor.reservations().remove(reservation);
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }

  private CompletableFuture<Long> save(String flowId, Checkpoint at) {
    return executor.store().save(new FlowSave(flowId, "T", 2, at, null, new byte[] {1}, execution));
  }

  @Test
  void aSaveFencesAndUpdatesWithoutReadingTheFlow() throws Exception {
    assertEquals(3L, save(FLOW, Checkpoint.BEFORE_STEP).get(30, TimeUnit.SECONDS));
    assertEquals(List.of(FENCE, SAVE), prepared());
  }

  @Test
  void aFinalSaveDeletesTheResourceAndUpdatesWithoutReadingTheFlow() throws Exception {
    assertEquals(3L, save(FLOW, Checkpoint.AFTER_FLOW).get(30, TimeUnit.SECONDS));
    assertEquals(List.of(DELETE_RESOURCE, SAVE), prepared());
  }

  /** Stale as well, as another execution saved it since: the lost ownership is found first, and nothing written. */
  @Test
  void aSaveWithoutOwnershipIsRefusedByTheHook() {
    answers.put(FENCE, Answer.updated(0));
    assertInstanceOf(OwnershipLostException.class, failure(save(FLOW, Checkpoint.BEFORE_STEP)));
    assertEquals(List.of(FENCE), prepared());
    assertOwnershipLost(HookedWrite.Kind.UPDATE);
  }

  /** Released since, or finished by another execution, which deleted the resource: nothing more is written. */
  @Test
  void aFinalSaveWithoutOwnershipIsRefusedByTheHook() {
    answers.put(DELETE_RESOURCE, Answer.updated(0));
    Throwable failure = failure(save(FLOW, Checkpoint.AFTER_FLOW));
    assertEquals(5, assertInstanceOf(OwnershipLostException.class, failure).resourceId());
    assertEquals(List.of(DELETE_RESOURCE), prepared());
    assertOwnershipLost(HookedWrite.Kind.FINAL);
  }

  /** A resource with an edge, which no Flow has: the database's refusal, neither retried nor ownership lost. */
  @Test
  void aFinalSaveTheForeignKeysRefuseFailsAsItIs() {
    answers.put(DELETE_RESOURCE, Answer.failed(new MySQLException("a foreign key constraint fails", 1451, "23000")));
    Throwable failure = failure(save(FLOW, Checkpoint.AFTER_FLOW));
    assertEquals(1451, assertInstanceOf(MySQLException.class, failure).getErrorCode());
    assertEquals(List.of(DELETE_RESOURCE), prepared());
    assertEquals(List.of(), observed.of(ClusterObserver.OwnershipLost.class));
  }

  /** Still the owner, but not at the version expected: a conflict, and no ownership lost. */
  @Test
  void aStaleSaveByTheOwnerIsAConflict() {
    answers.put(SAVE, Answer.updated(0));
    answers.put(
        FLOW_READ, Answer.row("flow_key", 5L, "flow_type_name", "T", "status", "RUNNING", "version", 9L));
    assertInstanceOf(FlowWriteConflictException.class, failure(save(FLOW, Checkpoint.BEFORE_STEP)));
    assertEquals(List.of(FENCE, SAVE, FLOW_READ), prepared());
    assertEquals(FlowWriteEvent.Outcome.CONFLICT, writes().get(0).outcome());
    assertEquals(List.of(), observed.of(ClusterObserver.OwnershipLost.class));
  }

  /** Rolled back by a conflict, and released and acquired by another before the retry: the retry finds that. */
  @Test
  void aRetryChecksTheOwnershipAgain() {
    answers.put(SAVE, Answer.failed(new MySQLException("deadlock", 1213, "40001")));
    AtomicInteger fences = new AtomicInteger();
    onStatement = sql -> {
      if (sql.startsWith(FENCE) && fences.incrementAndGet() == 2) {
        answers.put(FENCE, Answer.updated(0));
      }
    };
    assertInstanceOf(OwnershipLostException.class, failure(save(FLOW, Checkpoint.BEFORE_STEP)));
    assertEquals(List.of(FENCE, SAVE, FENCE), prepared());
    assertEquals(2, writes().get(0).attempts());
    assertOwnershipLost(HookedWrite.Kind.UPDATE);
  }

  /** An execution writing another Flow: refused before it fences its own. */
  @Test
  void anExecutionCantWriteAnotherFlow() {
    assertInstanceOf(OwnershipRefusedException.class, failure(save("flow-2", Checkpoint.BEFORE_STEP)));
    assertEquals(List.of(), prepared());
  }

  /** A released execution has no token left to use. */
  @Test
  void anExecutionWithoutATokenIsRefusedAfterTheRead() {
    executor.reservations().remove(reservation);
    reservation = executor.reservations().tryReserve(FLOW);
    execution = new ClusterExecutionContext(executor, reservation);
    answers.put(
        FLOW_READ, Answer.row("flow_key", 5L, "flow_type_name", "T", "status", "RUNNING", "version", 2L));
    assertInstanceOf(OwnershipRefusedException.class, failure(save(FLOW, Checkpoint.BEFORE_STEP)));
    assertEquals(List.of(FLOW_READ), prepared());
  }

  private void assertOwnershipLost(HookedWrite.Kind kind) {
    assertEquals(FlowWriteEvent.Outcome.REFUSED_BY_HOOK, writes().get(0).outcome());
    List<ClusterObserver.OwnershipLost> lost = observed.of(ClusterObserver.OwnershipLost.class);
    assertEquals(1, lost.size());
    assertEquals(FLOW, lost.get(0).flowId());
    assertEquals(kind, lost.get(0).kind());
  }

  private List<FlowWriteEvent> writes() {
    return observed.of(FlowWriteEvent.class);
  }

  /** The store's and F-Locker's statements, without the guard's and the savepoints. */
  private List<String> prepared() {
    return database.statements.stream()
        .map(ClusterStoreHookTest::shortened)
        .filter(sql -> sql.startsWith("SELECT") || sql.contains("`flocker_") || sql.contains("`flower_flow`"))
        .toList();
  }

  private static String shortened(String sql) {
    return Stream.of(FLOW_READ, FENCE, DELETE_RESOURCE, SAVE).filter(sql::startsWith).findFirst().orElse(sql);
  }

  private static Throwable failure(CompletableFuture<?> write) {
    return assertThrows(ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS)).getCause();
  }
}
