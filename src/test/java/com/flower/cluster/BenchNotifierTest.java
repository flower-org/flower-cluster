package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.sqlclient.Pool;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The benchmark's submission notifier, by mode, and its per-executor pick-up line. Executors built but not started:
 * a request is dropped, as there's no node, but counted as received.
 */
class BenchNotifierTest {
  private final List<ClusterExecutor> executors = new ArrayList<>();

  BenchNotifierTest() {
    Pool pool =
        (Pool)
            Proxy.newProxyInstance(
                Pool.class.getClassLoader(),
                new Class<?>[] {Pool.class},
                (proxy, method, args) -> {
                  throw new UnsupportedOperationException(method.toString());
                });
    for (int i = 0; i < 3; i++) {
      executors.add(
          ClusterExecutor.builder(pool, "unit-" + i)
              .flowTypes(ClusterItFlow.class)
              .drainTimeout(Duration.ofSeconds(5))
              .build());
    }
  }

  @AfterEach
  void shutDown() throws Exception {
    for (ClusterExecutor executor : executors) {
      executor.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  @Test
  void eachModeTellsItsRecipients() {
    assertEquals(List.of(5L, 0L, 0L), received("fixed", 5));
    assertEquals(List.of(2L, 2L, 1L), received("one", 5));
    assertEquals(List.of(5L, 5L, 5L), received("all", 5));
    assertEquals(List.of(0L, 0L, 0L), received("off", 5));
  }

  /** None before the executors are known: submissions then aren't counted as received by anyone. */
  @Test
  void nothingIsReceivedBeforeTheExecutorsAreKnown() {
    ClusterBenchmarkIT.BenchNotifier notifier = new ClusterBenchmarkIT.BenchNotifier("fixed");
    notifier.notifyWorkAvailable();
    assertEquals(0, notifier.requests.get());
    assertEquals(0, notifier.received(0));
  }

  @Test
  void thePickUpLineReportsFirstWinAttemptsAndWhatWasReceived() {
    ClusterBenchmarkIT.BenchNotifier notifier = new ClusterBenchmarkIT.BenchNotifier("fixed");
    notifier.executors(executors);
    notifier.notifyWorkAvailable();
    BenchmarkObservers observers = new BenchmarkObservers();
    long windowStart = System.nanoTime();
    Duration latency = Duration.ofMillis(1);
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition("a", ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER, latency, null));
    BenchmarkObservers.Window own = observers.current();
    assertEquals(BenchmarkObservers.NA, own.firstAcquired.get());
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition("b", ClusterObserver.Acquisition.Outcome.ACQUIRED, latency, null));
    long first = own.firstAcquired.get();
    assertTrue(first >= windowStart);
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition("c", ClusterObserver.Acquisition.Outcome.ACQUIRED, latency, null));
    assertEquals(first, own.firstAcquired.get());
    observers.cluster.onCandidatesRead(
        new ClusterObserver.CandidatesRead(ClusterObserver.CandidatesRead.Kind.FIRST, latency, 0, null));

    String line = ClusterBenchmarkIT.pickUpLine(own, windowStart, 0, notifier, null);
    assertTrue(line.contains("ms after the window's start"), line);
    assertTrue(
        line.endsWith(
            "3 attempts, 2 won, 1 lost; 1 empty candidate reads; 1 submission notifications, no peer hints received"),
        line);
    assertEquals(
        "pick-up: 0 submission notifications, no peer hints received",
        ClusterBenchmarkIT.pickUpLine(null, windowStart, 1, notifier, null));
    assertTrue(
        ClusterBenchmarkIT.pickUpLine(new BenchmarkObservers.Window(), windowStart, 2, notifier, null)
            .startsWith("pick-up: first acquisition none; 0 attempts"));
    assertEquals(
        "pick-up: 0 submission notifications, 4 peer wake-ups received",
        ClusterBenchmarkIT.pickUpLine(null, windowStart, 1, notifier, new long[] {0, 4, 0}));
  }

  private List<Long> received(String mode, int submissions) {
    ClusterBenchmarkIT.BenchNotifier notifier = new ClusterBenchmarkIT.BenchNotifier(mode);
    notifier.executors(executors);
    for (int i = 0; i < submissions; i++) {
      notifier.notifyWorkAvailable();
    }
    List<Long> received = new ArrayList<>();
    for (int i = 0; i < executors.size(); i++) {
      received.add(notifier.received(i));
    }
    long total = received.stream().mapToLong(Long::longValue).sum();
    assertEquals(total, notifier.requests.get());
    return received;
  }
}
