package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flocker.mysql.LockConflictException;
import com.flocker.mysql.LockNotFoundException;
import com.flocker.mysql.OwnershipLostException;
import com.flocker.mysql.ResourceNotFoundException;
import com.flower.conf.FlowFuture;
import com.flower.ephemra.AbandonedOperations;
import com.flower.ephemra.EphemraObserver;
import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The executor's observers and health, without a database: nothing here connects. */
public class ClusterObserverTest {
  private static Vertx vertx;
  private static Pool pool;

  @BeforeAll
  static void setUp() {
    vertx = Vertx.vertx();
    // Never connects: nothing listens on port 1, so connections are refused
    MySQLConnectOptions nowhere = new MySQLConnectOptions().setHost("127.0.0.1").setPort(1);
    pool = MySQLBuilder.pool().connectingTo(nowhere).using(vertx).build();
  }

  @AfterAll
  static void tearDown() {
    pool.close();
    vertx.close();
  }

  private static ClusterExecutor.Builder builder() {
    return ClusterExecutor.builder(pool, "unit").flowTypes(ClusterItFlow.class).drainTimeout(Duration.ofSeconds(5));
  }

  @Test
  void anAcquisitionsOutcomeSaysWhyItFailed() {
    assertEquals(
        ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER,
        ClusterExecutor.acquisitionOutcome(new LockConflictException(5, 7)));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.LOCK_GONE,
        ClusterExecutor.acquisitionOutcome(new CompletionException(new LockNotFoundException(7))));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.NOT_RUNNING,
        ClusterExecutor.acquisitionOutcome(new ResourceNotFoundException("Resource not found: 5", 5)));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.CONFLICT,
        ClusterExecutor.acquisitionOutcome(new MySQLException("deadlock", 1213, "40001")));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.CONFLICT,
        ClusterExecutor.acquisitionOutcome(new MySQLException("snapshot", 1020, "HY000")));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.CONFLICT,
        ClusterExecutor.acquisitionOutcome(new HiddenRollbackException(new IllegalStateException())));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN,
        ClusterExecutor.acquisitionOutcome(new CommitOutcomeUnknownException(new IllegalStateException())));
    // By type, not by message: an untyped "not found" is a failure
    assertEquals(
        ClusterObserver.Acquisition.Outcome.FAILED,
        ClusterExecutor.acquisitionOutcome(new NoSuchElementException("Lock not found: 7")));
    assertEquals(
        ClusterObserver.Acquisition.Outcome.FAILED,
        ClusterExecutor.acquisitionOutcome(new IllegalStateException("Connection refused")));
  }

  @Test
  void aReleasesRetriesSayWhyEachAttemptFailed() {
    assertEquals(
        ClusterObserver.RetryReason.DEADLOCK_OR_CERTIFICATION,
        ClusterExecutor.retryReason(new MySQLException("deadlock", 1213, "40001")));
    assertEquals(
        ClusterObserver.RetryReason.SNAPSHOT_CONFLICT,
        ClusterExecutor.retryReason(new MySQLException("snapshot", 1020, "HY000")));
    assertEquals(
        ClusterObserver.RetryReason.HIDDEN_ROLLBACK,
        ClusterExecutor.retryReason(new HiddenRollbackException(new IllegalStateException())));
    assertEquals(
        ClusterObserver.RetryReason.OUTCOME_UNKNOWN,
        ClusterExecutor.retryReason(
            new CompletionException(new CommitOutcomeUnknownException(new IllegalStateException()))));
    assertEquals(
        ClusterObserver.RetryReason.FAILED, ClusterExecutor.retryReason(new IllegalStateException("refused")));
  }

  @Test
  void theStoreHookRefusesOnlyForOwnership() {
    assertTrue(ClusterStoreHook.isRefusal(new OwnershipRefusedException("doesn't own it")));
    assertTrue(ClusterStoreHook.isRefusal(new OwnershipLostException(5, 7, 3)));
    assertTrue(ClusterStoreHook.isRefusal(new LockNotFoundException(7)));
    assertFalse(ClusterStoreHook.isRefusal(new IllegalStateException("Resource 5 wasn't locked")));
    assertFalse(ClusterStoreHook.isRefusal(new ResourceNotFoundException("Resource not found: 5", 5)));
    assertFalse(ClusterStoreHook.isRefusal(new MySQLException("deadlock", 1213, "40001")));
  }

  @Test
  void aReleasesRetriesAreImmutableAndCounted() {
    Map<ClusterObserver.RetryReason, Integer> retries =
        new EnumMap<>(ClusterObserver.RetryReason.class);
    retries.put(ClusterObserver.RetryReason.OUTCOME_UNKNOWN, 2);
    ClusterObserver.Release release =
        new ClusterObserver.Release(
            "f",
            ClusterObserver.Release.Reason.SWEEP,
            ClusterObserver.Release.Outcome.RELEASED,
            3,
            retries,
            Duration.ZERO,
            null);
    retries.clear();
    assertEquals(2, release.retriesFor(ClusterObserver.RetryReason.OUTCOME_UNKNOWN));
    assertEquals(0, release.retriesFor(ClusterObserver.RetryReason.FAILED));
    assertThrows(UnsupportedOperationException.class, () -> release.retries().clear());
  }

  @Test
  void healthBeforeStartHasNoNode() throws Exception {
    ClusterExecutor executor = builder().maxRunning(7).build();
    ClusterHealth health = executor.health();
    assertNull(health.nodeId());
    assertEquals(Duration.ZERO, health.remainingValidity());
    assertEquals(0, health.running());
    assertEquals(0, health.reserved());
    assertEquals(7, health.maxRunning());
    assertEquals(new AbandonedOperations(0, 0, 0), health.abandonedHeartbeats());
    assertEquals(new AbandonedOperations(0, 0, 0), health.abandonedSweeps());
    assertEquals(new AbandonedOperations(0, 0, 0), health.abandonedLossHooks());
    assertNull(health.sweep());
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }

  @Test
  void aShutdownReportsEachPhaseInOrder() throws Exception {
    RecordingClusterObserver observer = new RecordingClusterObserver();
    ClusterExecutor executor = observer.observing(builder()).build();
    executor.shutdown().get(30, TimeUnit.SECONDS);

    List<ClusterObserver.ShutdownPhase> phases = observer.of(ClusterObserver.ShutdownPhase.class);
    assertEquals(
        List.of(
            ClusterObserver.ShutdownPhase.Phase.SCHEDULER_STOPPED,
            ClusterObserver.ShutdownPhase.Phase.DRAINED,
            ClusterObserver.ShutdownPhase.Phase.NODE_CLOSED),
        phases.stream().map(ClusterObserver.ShutdownPhase::phase).toList());
    for (ClusterObserver.ShutdownPhase phase : phases) {
      assertTrue(phase.completed(), phase.toString());
      assertEquals(0, phase.unsettledReservations());
      assertFalse(phase.sinceShutdown().isNegative());
      assertNull(phase.failure());
    }
    // Once: a second shutdown reports nothing more
    executor.shutdown().get(30, TimeUnit.SECONDS);
    assertEquals(3, observer.of(ClusterObserver.ShutdownPhase.class).size());
  }

  /** A close that completes at once, before its callback could see when it started, is within its timeout. */
  @Test
  void anImmediateCloseIsWithinItsTimeout() throws Exception {
    for (int i = 0; i < 100; i++) {
      RecordingClusterObserver observer = new RecordingClusterObserver();
      observer.observing(builder()).build().shutdown().get(30, TimeUnit.SECONDS);
      ClusterObserver.ShutdownPhase closed = observer.of(ClusterObserver.ShutdownPhase.class).get(2);
      assertEquals(ClusterObserver.ShutdownPhase.Phase.NODE_CLOSED, closed.phase());
      assertTrue(closed.completed(), "shutdown " + i + ": " + closed);
    }
  }

  /**
   * The builder's observers reach the modules: the node's attempts to establish fail, each reported, and so does a
   * Flow's create, whose connection is refused before its hook runs: a failure, never a refusal.
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void theBuildersObserversReachTheModules() throws Exception {
    RecordingClusterObserver observer = new RecordingClusterObserver();
    ClusterExecutor executor = observer.observing(builder()).build();
    CompletableFuture<Void> unused = executor.start().exceptionally(error -> null);
    while (observer.of(EphemraObserver.EstablishAttempt.class).isEmpty()) {
      Thread.sleep(10);
    }
    assertEquals(
        EphemraObserver.EstablishAttempt.Outcome.FAILED,
        observer.of(EphemraObserver.EstablishAttempt.class).get(0).outcome());

    FlowFuture<ClusterItFlow> created = executor.start(new ClusterItFlow(1));
    assertThrows(ExecutionException.class, () -> created.getFuture().get(30, TimeUnit.SECONDS));
    List<FlowWriteEvent> writes = observer.of(FlowWriteEvent.class);
    assertEquals(1, writes.size(), writes.toString());
    assertEquals(HookedWrite.Kind.CREATE, writes.get(0).kind());
    assertEquals(FlowWriteEvent.Outcome.FAILED, writes.get(0).outcome());
    assertEquals(created.getFlowId().toString(), writes.get(0).flowId());

    executor.shutdown().get(30, TimeUnit.SECONDS);
    assertEquals(3, observer.of(ClusterObserver.ShutdownPhase.class).size());
  }

  /** An observer that throws from every method changes nothing: the shutdown completes, as without one. */
  @Test
  void aClusterObserverThatThrowsChangesNothing() throws Exception {
    ClusterObserver throwing =
        new ClusterObserver() {
          @Override
          public void onShutdownPhase(ShutdownPhase event) {
            throw new AssertionError("observer");
          }
        };
    ClusterExecutor executor = builder().clusterObserver(throwing).build();
    executor.shutdown().get(30, TimeUnit.SECONDS);
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }
}
