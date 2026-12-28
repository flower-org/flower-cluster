package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link ClusterExecutor#requestPickUp}: which rounds requests lead to, without a database. A pool without candidates
 * answers each round's one query when the test says, or at once. The executor isn't started, so it never polls.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RequestPickUpTest {
  private static final ClusterExecutor.Node NODE = new ClusterExecutor.Node("node", 7);

  /** The candidate queries sent and not answered, in order. */
  private final BlockingQueue<Promise<RowSet<Row>>> queries = new LinkedBlockingQueue<>();
  private final AtomicInteger sent = new AtomicInteger();
  private final AtomicInteger unanswered = new AtomicInteger();
  private final AtomicInteger mostUnanswered = new AtomicInteger();
  private volatile boolean answering;
  private final AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
  private final RecordingClusterObserver observer = new RecordingClusterObserver();
  private final ClusterExecutor executor =
      ClusterExecutor.builder(pool(), "unit")
          .flowTypes(ClusterItFlow.class)
          .drainTimeout(Duration.ofSeconds(5))
          .maxRunning(1)
          .clusterObserver(observer)
          .build();

  RequestPickUpTest() {
    executor.requestedAs(node::get);
  }

  @AfterEach
  void shutDown() throws Exception {
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }

  @Test
  void aRequestRunsOneRound() throws Exception {
    executor.requestPickUp();
    answer(query());
    awaitRounds(1);
    assertNoQuery();
    assertTrue(rounds().get(0).requested());

    // A round of its own, as a poll's is, isn't requested
    executor.pickUp(() -> NODE);
    answer(query());
    awaitRounds(2);
    assertEquals(false, rounds().get(1).requested());
  }

  /** A burst while a round runs is one more round, once it has ended; and then no more. */
  @Test
  void aBurstDuringARoundIsOneMoreRound() throws Exception {
    executor.requestPickUp();
    Promise<RowSet<Row>> running = query();
    for (int i = 0; i < 1_000; i++) {
      executor.requestPickUp();
    }
    assertNoQuery();
    answer(running);
    answer(query());
    awaitRounds(2);
    assertNoQuery();
    assertEquals(2, sent.get());
  }

  /** Also when the running round is a poll's, and its query fails. */
  @Test
  void aRequestDuringAPollsRoundIsKept() throws Exception {
    executor.pickUp(() -> NODE);
    Promise<RowSet<Row>> poll = query();
    executor.requestPickUp();
    assertNoQuery();
    unanswered.decrementAndGet();
    poll.fail("no database");
    answer(query());
    awaitRounds(2);
    assertTrue(rounds().get(1).requested());
    assertNotNull(rounds().get(0).failure());
    // The failure isn't retried
    assertNoQuery();
  }

  /** Not kept for when there is a node: polling finds the Flow. */
  @Test
  void aRequestThatFoundNoNodeIsDropped() throws Exception {
    node.set(null);
    executor.requestPickUp();
    // Time for its task to find no node
    assertNoQuery();
    node.set(NODE);
    assertNoQuery();
    executor.requestPickUp();
    answer(query());
    awaitRounds(1);
  }

  /** Not kept until there's room, nor retried in a loop: polling finds the Flow. */
  @Test
  void aRequestWithoutCapacityIsDropped() throws Exception {
    Reservations.Reservation held = executor.reservations().tryReserve("held");
    assertNotNull(held);
    executor.requestPickUp();
    while (rounds().isEmpty()) {
      Thread.sleep(5);
    }
    assertNoQuery();
    assertEquals(1, rounds().size());
    assertTrue(rounds().get(0).capacityFull() && rounds().get(0).requested());

    executor.reservations().remove(held);
    executor.requestPickUp();
    answer(query());
    awaitRounds(1);
  }

  /** Unlike a plain one, an adaptive executor runs the round it had no room for once a Flow ends: no poll needed. */
  @Test
  void aFullAdaptiveExecutorResumesOnceCapacityReturns() throws Exception {
    ClusterExecutor adaptive = adaptive();
    try {
      Reservations.Reservation held = adaptive.reservations().tryReserve("held");
      assertNotNull(held);
      adaptive.requestPickUp();
      awaitSignal(ClusterObserver.PickUpSignal.Kind.RESUME_PENDING);
      assertNoQuery();
      assertEquals(List.of(), signals(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED));

      adaptive.removeReservation(held);
      assertEquals(1, signals(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED).size());
      answer(query());
      while (adaptive.pickUpRounds() < 1) {
        Thread.sleep(5);
      }
      assertTrue(rounds().get(rounds().size() - 1).requested());
      // An empty round acquired nothing: it doesn't go on by itself
      assertNoQuery();
    } finally {
      adaptive.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  /** A round deferred for capacity belongs to its node: once that's gone, capacity returning starts nothing. */
  @Test
  void aDeferredAdaptiveRoundIsDroppedWithItsNode() throws Exception {
    ClusterExecutor adaptive = adaptive();
    try {
      Reservations.Reservation held = adaptive.reservations().tryReserve("held");
      assertNotNull(held);
      adaptive.requestPickUp();
      awaitSignal(ClusterObserver.PickUpSignal.Kind.RESUME_PENDING);
      node.set(new ClusterExecutor.Node("successor", 8));
      adaptive.removeReservation(held);
      assertNoQuery();
      assertEquals(List.of(), signals(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED));
      // Nor later, by the successor's next completion
      Reservations.Reservation again = adaptive.reservations().tryReserve("again");
      assertNotNull(again);
      adaptive.removeReservation(again);
      assertNoQuery();
    } finally {
      adaptive.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  @Test
  void aRequestAfterShutdownIsHarmless() throws Exception {
    executor.shutdown().get(30, TimeUnit.SECONDS);
    executor.requestPickUp();
    executor.requestPickUp();
    assertNoQuery();
  }

  /** One made while a round runs, that a shutdown then ends, isn't followed by another. */
  @Test
  void aRequestPendingAtShutdownIsHarmless() throws Exception {
    executor.requestPickUp();
    Promise<RowSet<Row>> running = query();
    executor.requestPickUp();
    executor.shutdown().get(30, TimeUnit.SECONDS);
    answer(running);
    awaitRounds(1);
    assertNoQuery();
  }

  /**
   * From many threads, with rounds running all along: rounds never overlap, there are no more than requests, and after
   * every request a query is sent, so whatever it was about is seen.
   */
  @Test
  void noRequestIsLost() throws Exception {
    answering = true;
    int threads = 4;
    int each = 5_000;
    AtomicInteger lost = new AtomicInteger();
    List<Thread> requesting = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      Thread thread =
          new Thread(
              () -> {
                for (int i = 0; i < each; i++) {
                  int before = sent.get();
                  executor.requestPickUp();
                  if (i % 50 == 0) {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (sent.get() == before) {
                      if (System.nanoTime() > deadline) {
                        lost.incrementAndGet();
                        return;
                      }
                      Thread.onSpinWait();
                    }
                  }
                }
              });
      requesting.add(thread);
      thread.start();
    }
    for (Thread thread : requesting) {
      thread.join();
    }
    assertEquals(0, lost.get());
    assertEquals(1, mostUnanswered.get(), "overlapping rounds");
    assertTrue(sent.get() <= threads * each, sent + " rounds");
    // And they stop once nobody asks
    Thread.sleep(100);
    int settled = sent.get();
    Thread.sleep(200);
    assertEquals(settled, sent.get());
  }

  private ClusterExecutor adaptive() {
    ClusterExecutor adaptive =
        ClusterExecutor.builder(pool(), "unit-adaptive")
            .flowTypes(ClusterItFlow.class)
            .drainTimeout(Duration.ofSeconds(5))
            .maxRunning(1)
            .clusterObserver(observer)
            .adaptivePickUp((id, members) -> new PickUpPeers.Position(0, 1))
            .build();
    adaptive.requestedAs(node::get);
    return adaptive;
  }

  private List<ClusterObserver.PickUpSignal> signals(ClusterObserver.PickUpSignal.Kind kind) {
    List<ClusterObserver.PickUpSignal> found = new ArrayList<>();
    for (ClusterObserver.PickUpSignal signal : observer.of(ClusterObserver.PickUpSignal.class)) {
      if (signal.kind() == kind) {
        found.add(signal);
      }
    }
    return found;
  }

  private void awaitSignal(ClusterObserver.PickUpSignal.Kind kind) throws InterruptedException {
    while (signals(kind).isEmpty()) {
      Thread.sleep(5);
    }
  }

  private List<ClusterObserver.PickUpRound> rounds() {
    return observer.of(ClusterObserver.PickUpRound.class);
  }

  private Promise<RowSet<Row>> query() throws InterruptedException {
    Promise<RowSet<Row>> query = queries.poll(10, TimeUnit.SECONDS);
    if (query == null) {
      throw new AssertionError("no candidate query");
    }
    return query;
  }

  private void assertNoQuery() throws InterruptedException {
    assertNull(queries.poll(150, TimeUnit.MILLISECONDS), "a candidate query");
  }

  private void answer(Promise<RowSet<Row>> query) {
    unanswered.decrementAndGet();
    query.complete(empty());
  }

  private void awaitRounds(long rounds) throws InterruptedException {
    while (executor.pickUpRounds() < rounds) {
      Thread.sleep(5);
    }
    assertEquals(rounds, executor.pickUpRounds());
  }

  private Pool pool() {
    return fake(
        Pool.class,
        (proxy, method, args) -> {
          if (!method.getName().equals("preparedQuery")) {
            throw new UnsupportedOperationException(method.toString());
          }
          return fake(PreparedQuery.class, (query, execute, values) -> send());
        });
  }

  private Future<RowSet<Row>> send() {
    mostUnanswered.accumulateAndGet(unanswered.incrementAndGet(), Math::max);
    sent.incrementAndGet();
    Promise<RowSet<Row>> query = Promise.promise();
    if (answering) {
      answer(query);
    } else {
      queries.add(query);
    }
    return query.future();
  }

  @SuppressWarnings("unchecked")
  private static RowSet<Row> empty() {
    return fake(
        RowSet.class,
        (proxy, method, args) ->
            method.getName().equals("size") ? (Object) 0 : fake(RowIterator.class, (p, m, a) -> (Object) false));
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
