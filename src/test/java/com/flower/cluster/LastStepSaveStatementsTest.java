package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flocker.mysql.OwnershipLostException;
import com.flower.cluster.ScriptedDatabase.Answer;
import com.flower.conf.FlowFuture;
import com.flower.engine.FlowerId;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.mysql.FlowWriteEvent;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/**
 * {@link ClusterExecutor.Builder#mergeLastStepSave} without a database: a whole Flow through the real engine,
 * persistence, store, hook and guard, the answers scripted.
 */
class LastStepSaveStatementsTest {
  private static final String FENCE = "UPDATE `flocker_resource` SET fence_count";
  private static final String DELETE_RESOURCE = "DELETE FROM `flocker_resource`";
  private static final String SAVE = "UPDATE `flower_flow`";

  private final RecordingClusterObserver observed = new RecordingClusterObserver();

  /**
   * Runs an acquired Flow of two iterations; the starts of its statements that fence, delete and save. {@code merge}
   * null leaves the builder's default.
   */
  private List<String> run(@Nullable Boolean merge, boolean ownerAtTheEnd) throws Exception {
    ScriptedDatabase database =
        new ScriptedDatabase(sql -> Answer.updated(sql.startsWith(DELETE_RESOURCE) && !ownerAtTheEnd ? 0 : 1));
    ClusterExecutor.Builder builder =
        observed
            .observing(ClusterExecutor.builder(database.pool(), "unit"))
            .flowTypes(ClusterItEndingFlow.class)
            .drainTimeout(Duration.ofSeconds(5));
    ClusterExecutor executor = (merge == null ? builder : builder.mergeLastStepSave(merge)).build();
    try {
      executor.engine().initialize();
      FlowerId flowId = new FlowerId();
      Reservations.Reservation reservation = executor.reservations().tryReserve(flowId.toString());
      executor.reservations().publish(reservation, new OwnershipToken(5, 7, 3));
      FlowFuture<?> flow =
          executor
              .persistence()
              .resume(
                  StoredFlow.submitted(FlowSubmission.of(flowId, new ClusterItEndingFlow(2, 0), null)),
                  new ClusterExecutionContext(executor, reservation));
      if (ownerAtTheEnd) {
        flow.getFuture().get(30, TimeUnit.SECONDS);
      } else {
        ExecutionException e =
            assertThrows(ExecutionException.class, () -> flow.getFuture().get(30, TimeUnit.SECONDS));
        assertTrue(ClusterExecutorIT.hasCause(e, OwnershipLostException.class), e.toString());
      }
    } finally {
      executor.shutdown().get(30, TimeUnit.SECONDS);
    }
    return List.copyOf(database.statements).stream()
        .flatMap(sql -> Stream.of(FENCE, DELETE_RESOURCE, SAVE).filter(sql::startsWith))
        .toList();
  }

  private long committedTransitions() {
    return observed.of(FlowWriteEvent.class).stream()
        .filter(write -> write.outcome() == FlowWriteEvent.Outcome.COMMITTED && write.hasTransition())
        .count();
  }

  @Test
  void oneGuardedSaveLess() throws Exception {
    assertEquals(List.of(FENCE, SAVE, FENCE, SAVE, DELETE_RESOURCE, SAVE), run(true, true));
    assertEquals(2, committedTransitions());
  }

  @Test
  void onByDefault() throws Exception {
    assertEquals(List.of(FENCE, SAVE, FENCE, SAVE, DELETE_RESOURCE, SAVE), run(null, true));
  }

  @Test
  void turnedOffBothAreSaved() throws Exception {
    assertEquals(List.of(FENCE, SAVE, FENCE, SAVE, FENCE, SAVE, DELETE_RESOURCE, SAVE), run(false, true));
    assertEquals(2, committedTransitions());
  }

  /** Refused by its fence: the Flow's row isn't written, and the step's Transition isn't counted. */
  @Test
  void withoutOwnershipItWritesNothing() throws Exception {
    List<String> statements = run(true, false);
    assertEquals(List.of(FENCE, SAVE, FENCE, SAVE, DELETE_RESOURCE), statements.subList(0, 5));
    assertEquals(2, statements.stream().filter(SAVE::equals).count());
    assertEquals(1, committedTransitions());
    assertEquals(1, observed.of(ClusterObserver.OwnershipLost.class).size());
  }
}
