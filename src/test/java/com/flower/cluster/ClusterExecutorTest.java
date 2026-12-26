package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.anno.flow.FlowType;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowAlreadyRunningException;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.persistence.FlowResumeException;
import com.flower.persistence.anno.Persistent;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** {@link ClusterExecutor} without a database: nothing here connects. */
public class ClusterExecutorTest {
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

  @Test
  void aFlowTypeThatIsntPersistentIsRefused() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> ClusterExecutor.builder(pool, "unit").flowTypes(NotPersistentFlow.class).build());
    assertTrue(e.getMessage().contains("isn't @Persistent"), e.getMessage());
  }

  /** The database would take each name for another FlowType's: pick-up would find that one's Flows, some twice. */
  @Test
  void aFlowTypeWhoseNameTheDatabaseTakesForAnotherIsRefused() {
    for (Class<?> flowType : List.of(TrailingSpaceFlow.class, UnpairedSurrogateFlow.class)) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> ClusterExecutor.builder(pool, "unit").flowTypes(ClusterItFlow.class, flowType).build());
      assertTrue(e.getMessage().contains("FlowType"), e.getMessage());
    }
  }

  @Test
  void aShutDownExecutorCantBeStarted() throws Exception {
    ClusterExecutor executor = ClusterExecutor.builder(pool, "unit").flowTypes(ClusterItFlow.class).build();
    // No node to close: nothing connects
    executor.shutdown().get(30, TimeUnit.SECONDS);
    assertThrows(IllegalStateException.class, executor::start);
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }

  /**
   * A start() failing because of a shutdown runs its callbacks: one shutting down and waiting for it, on the thread
   * that called shutdown(), must not deadlock. The node never establishes: nothing listens at the pool's address.
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aStartCallbackCanWaitForTheShutdownThatFailedIt() throws Exception {
    ClusterExecutor executor =
        ClusterExecutor.builder(pool, "unit")
            .flowTypes(ClusterItFlow.class)
            .drainTimeout(Duration.ofSeconds(5))
            .build();
    AtomicReference<Throwable> startError = new AtomicReference<>();
    CompletableFuture<Void> callback =
        executor
            .start()
            .whenComplete(
                (ignored, error) -> {
                  if (error != null) {
                    startError.set(error);
                    executor.shutdown().join();
                  }
                });
    executor.shutdown().get(30, TimeUnit.SECONDS);
    assertThrows(ExecutionException.class, () -> callback.get(30, TimeUnit.SECONDS));
    // On a dependent of the start's future: wrapped
    assertInstanceOf(IllegalStateException.class, startError.get().getCause());
  }

  @Test
  void anAlreadyRunningFlowIsToldApartFromOtherRefusals() {
    FlowResumeException running =
        new FlowResumeException("f", "T", "refused", new FlowAlreadyRunningException(new FlowerId()));
    assertTrue(ClusterExecutor.isAlreadyRunning(running));
    FlowResumeException corrupt =
        new FlowResumeException("f", "T", "its checkpoint can't be deserialized", new IllegalStateException());
    assertFalse(ClusterExecutor.isAlreadyRunning(corrupt));
    // By type, not by message
    FlowResumeException untyped =
        new FlowResumeException("f", "T", "refused", new IllegalArgumentException("Flow [x] is already running"));
    assertFalse(ClusterExecutor.isAlreadyRunning(untyped));
  }
}

@FlowType(name = "ClusterUnit_NotPersistent", firstStep = "only")
class NotPersistentFlow {
  @SimpleStepFunction
  static Transition only(@Terminal Transition end) {
    return end;
  }
}

@FlowType(name = "ClusterIT_TwoStep ", firstStep = "only")
@Persistent
class TrailingSpaceFlow {
  @SimpleStepFunction
  static Transition only(@Terminal Transition end) {
    return end;
  }
}

@FlowType(name = "ClusterIT_TwoStep\ud800", firstStep = "only")
@Persistent
class UnpairedSurrogateFlow {
  @SimpleStepFunction
  static Transition only(@Terminal Transition end) {
    return end;
  }
}
