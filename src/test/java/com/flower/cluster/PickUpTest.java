package com.flower.cluster;

import static com.flower.cluster.ClusterObserver.CandidatesRead.Kind.FIRST;
import static com.flower.cluster.ClusterObserver.CandidatesRead.Kind.REFRESH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Pick-up's paging, order, capacity and accounting, with each page's candidates tried in due order and in random
 * order. Without a database: {@link FakeDatabase} answers the candidate query, and holds each acquisition at its
 * connection's checkout until the test fails it. The random order is a seeded one, so each test knows it.
 *
 * <p>That executors racing for the same Flows own each exclusively is the database's doing: {@code
 * ClusterExecutorIT.manyFlowsUnderContentionEachFinishOnce}.
 */
public class PickUpTest {
  private static final ClusterExecutor.Node NODE = new ClusterExecutor.Node("node", 7);
  private static final LocalDateTime DUE = LocalDateTime.of(2026, 1, 1, 0, 0);
  private static final long SEED = 42;

  /** {@code shufflePickUpPage(false)}. */
  @Nested
  class DueOrder extends Cases {
    DueOrder() {
      super(false);
    }

    @Test
    void neverAsksForRandomness() {
      database.candidates(8, i -> DUE.plusSeconds(i));
      ClusterExecutor executor =
          start(
              builder(100, 4)
                  .shufflePickUpPage(false)
                  .pageRandom(
                      () -> {
                        throw new AssertionError("shuffled");
                      }));
      executor.pickUp(() -> NODE);
      assertRound(executor, 8, 8, false);
      assertEquals(flowIds(1, 8), tried());
    }
  }

  /** {@code shufflePickUpPage(true)}. */
  @Nested
  class RandomOrder extends Cases {
    RandomOrder() {
      super(true);
    }

    /** Without the option set: shuffled by the given source, so not in due order. */
    @Test
    void isTheDefault() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(100, 10).pageRandom(() -> random));
      executor.pickUp(() -> NODE);

      assertRound(executor, 10, 10, false);
      List<String> shuffled = flowIds(1, 10);
      Collections.shuffle(shuffled, new Random(SEED));
      assertNotEquals(flowIds(1, 10), shuffled, "this seed doesn't shuffle: use another");
      assertEquals(shuffled, tried());
    }

    /** With the source it has in production: every candidate still tried once, in whatever order. */
    @Test
    void worksWithItsOwnRandomness() {
      database.candidates(10, i -> DUE);
      ClusterExecutor executor = start(builder(100, 4));
      executor.pickUp(() -> NODE);

      assertEquals(List.of("first", "after 4", "after 8"), database.pages);
      assertRound(executor, 10, 10, false);
      assertEquals(10, tried().size());
      assertEquals(new HashSet<>(flowIds(1, 10)), new HashSet<>(tried()));
    }
  }

  /** What holds in either order. */
  abstract static class Cases {
    private final boolean shuffle;
    final FakeDatabase database = new FakeDatabase();
    final RecordingClusterObserver observer = new RecordingClusterObserver();
    private final List<ClusterExecutor> executors = new ArrayList<>();
    /** Gives what the executor's own source gives: both are seeded alike, and asked for the same pages in turn. */
    private final Random expected = new Random(SEED);

    Cases(boolean shuffle) {
      this.shuffle = shuffle;
    }

    @AfterEach
    void shutDown() throws Exception {
      // No more candidates: a round that wouldn't end by itself, as one that never moves on, ends once they're failed
      database.onPage = () -> {};
      database.candidates = List.of();
      database.failAcquisitions();
      for (ClusterExecutor executor : executors) {
        executor.shutdown().get(30, TimeUnit.SECONDS);
      }
    }

    @Test
    void everyCandidateIsTriedOnceAcrossPages() {
      // Three to a due time, so pages of 4 end within one: the cursor needs both its parts
      database.candidates(10, i -> DUE.plusSeconds(i / 3));
      ClusterExecutor executor = executor(100, 4);
      executor.pickUp(() -> NODE);

      // Each page starts after the last row of the one before, as read, whatever order that one was tried in
      assertEquals(List.of("first", "after 4", "after 8"), database.pages);
      assertEquals(10, database.checkouts.size());
      assertRound(executor, 10, 10, false);
      assertTried(flowIds(1, 10), inOrder(flowIds(1, 4), flowIds(5, 8), flowIds(9, 10)));
    }

    @Test
    void everyRoundTriesEveryCandidate() {
      database.candidates(30, i -> DUE.plusSeconds(i / 4));
      ClusterExecutor executor = executor(100, 7);
      for (int round = 1; round <= 5; round++) {
        database.pages.clear();
        executor.pickUp(() -> NODE);
        assertEquals(List.of("first", "after 7", "after 14", "after 21", "after 28"), database.pages);
        database.failAcquisitions();
        assertEquals(round, executor.pickUpRounds());
        // Each page shuffled anew
        assertEquals(
            inOrder(flowIds(1, 7), flowIds(8, 14), flowIds(15, 21), flowIds(22, 28), flowIds(29, 30)),
            tried().subList((round - 1) * 30, tried().size()));
      }
    }

    @Test
    void aFullLastPageIsFollowedByAnEmptyOne() {
      database.candidates(8, i -> DUE);
      ClusterExecutor executor = executor(100, 4);
      executor.pickUp(() -> NODE);

      assertEquals(List.of("first", "after 4", "after 8"), database.pages);
      assertRound(executor, 8, 8, false);
      assertTried(flowIds(1, 8), inOrder(flowIds(1, 4), flowIds(5, 8)));
    }

    @Test
    void noMoreThanTheCapacityIsTriedFromAPage() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = executor(3, 10);
      executor.pickUp(() -> NODE);

      assertEquals(3, executor.reservedFlows());
      assertEquals(List.of("first"), database.pages);
      assertRound(executor, 10, 3, true);
      assertTried(flowIds(1, 3), inOrder(flowIds(1, 10)).subList(0, 3));
    }

    @Test
    void theCapacityLeftCarriesOverToTheNextPage() {
      database.candidates(20, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = executor(6, 4);
      executor.pickUp(() -> NODE);

      assertEquals(6, executor.reservedFlows());
      assertEquals(List.of("first", "after 4"), database.pages);
      assertRound(executor, 8, 6, true);
      // The first page whole, and two of the second: due order holds between pages
      assertTried(flowIds(1, 6), inOrder(flowIds(1, 4), flowIds(5, 8)).subList(0, 6));
      assertEquals(Set.copyOf(flowIds(1, 4)), Set.copyOf(tried().subList(0, 4)));
    }

    @Test
    void skippedCandidatesTakeNoCapacity() {
      database.candidates(8, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = executor(5, 4);
      // Reserved already, which takes one of the 5; and run here by an execution, which takes none
      Reservations.Reservation reserved = executor.reservations().tryReserve("flow-2");
      assertNotNull(reserved);
      executor.executionReserved("flow-4");
      executor.executionReserved("flow-5");
      executor.pickUp(() -> NODE);

      // Of the second page's three left, two fit
      assertEquals(5, executor.reservedFlows());
      assertRound(executor, 8, 4, true);
      List<String> eligible = inOrder(flowIds(1, 4), flowIds(5, 8));
      eligible.removeAll(List.of("flow-2", "flow-4", "flow-5"));
      assertTried(List.of("flow-1", "flow-3", "flow-6", "flow-7"), eligible.subList(0, 4));
      executor.reservations().remove(reserved);
    }

    @Test
    void aPageOfOnlySkippedCandidatesDoesntHideTheNext() {
      database.candidates(3, i -> DUE);
      ClusterExecutor executor = executor(1, 2);
      executor.executionReserved("flow-1");
      executor.executionReserved("flow-2");
      executor.pickUp(() -> NODE);

      assertEquals(List.of("first", "after 2"), database.pages);
      assertRound(executor, 3, 1, true);
      assertEquals(List.of("flow-3"), tried());
    }

    @Test
    void noCandidates() {
      ClusterExecutor executor = executor(5, 4);
      executor.pickUp(() -> NODE);

      assertEquals(List.of("first"), database.pages);
      assertRound(executor, 0, 0, false);
      assertEquals(List.of(), tried());
    }

    @Test
    void pagesOfOneKeepDueOrder() {
      database.candidates(3, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = executor(100, 1);
      executor.pickUp(() -> NODE);

      assertEquals(List.of("first", "after 1", "after 2", "after 3"), database.pages);
      assertRound(executor, 3, 3, false);
      assertEquals(flowIds(1, 3), tried());
    }

    @Test
    void withoutALimitAllAreTriedAtOnce() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = executor(100, 4);
      executor.pickUp(() -> NODE);

      assertEquals(10, database.checkouts.size());
      assertEquals(10, executor.health().acquiring());
      assertEquals(List.of("first", "after 4", "after 8"), database.pages);
      assertRound(executor, 10, 10, false);
      assertEquals(10, peakAcquiring());
      assertEquals(0, executor.health().acquiring());
    }

    @Test
    void sequentialNeverHasTwoOutstandingAcrossPages() {
      database.candidates(10, i -> DUE.plusSeconds(i / 3));
      ClusterExecutor executor = limited(1, 100, 4);
      executor.pickUp(() -> NODE);
      for (int ended = 0; ended < 10; ended++) {
        assertEquals(1, database.checkouts.size());
        assertEquals(1, executor.reservedFlows(), "reserved before its turn");
        assertEquals(1, executor.health().acquiring());
        // Pages are read as they're needed, each after the last row of the one before as read
        assertEquals(List.of("first", "after 4", "after 8").subList(0, 1 + ended / 4), database.pages);
        assertEquals(0, executor.pickUpRounds());
        database.failAcquisition(0);
      }
      assertEnded(executor, 10, 10, false);
      assertEquals(1, peakAcquiring());
      assertTried(flowIds(1, 10), inOrder(flowIds(1, 4), flowIds(5, 8), flowIds(9, 10)));
    }

    @Test
    void aLimitHoldsAcrossPagesWhicheverEndsFirst() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(3, 100, 4);
      executor.pickUp(() -> NODE);
      for (int ended = 0; ended < 10; ended++) {
        assertEquals(Math.min(3, 10 - ended), database.checkouts.size());
        assertEquals(database.checkouts.size(), executor.health().acquiring());
        // The newest first, so the oldest stays outstanding while the pages go by
        database.failAcquisition(database.checkouts.size() - 1);
      }
      assertEnded(executor, 10, 10, false);
      assertEquals(3, peakAcquiring());
      assertEquals(new HashSet<>(flowIds(1, 10)), new HashSet<>(tried()));
      assertEquals(inOrder(flowIds(1, 4)).get(0), tried().get(9));
    }

    @Test
    void aLimitsFailedAcquisitionsGiveTheirCapacityBack() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(4, 2, 4);
      executor.pickUp(() -> NODE);
      for (int ended = 0; ended < 10; ended++) {
        assertEquals(Math.min(2, 10 - ended), executor.reservedFlows());
        database.failAcquisition(0);
      }
      assertEnded(executor, 10, 10, false);
      assertEquals(2, peakAcquiring());
      assertTried(flowIds(1, 10), inOrder(flowIds(1, 4), flowIds(5, 8), flowIds(9, 10)));
    }

    @Test
    void aLimitStopsAtMaxRunning() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(1, 3, 4);
      executor.pickUp(() -> NODE);
      // Flows started here, which maxRunning doesn't stop, while the first is outstanding
      List<Reservations.Reservation> started = new ArrayList<>();
      for (String flowId : List.of("started-1", "started-2", "started-3")) {
        Reservations.Reservation reservation = executor.reservations().tryReserve(flowId);
        assertNotNull(reservation);
        started.add(reservation);
      }
      database.failAcquisition(0);
      assertEnded(executor, 4, 1, true);
      started.forEach(executor.reservations()::remove);
    }

    @Test
    void aCandidateIsCheckedWhenItsTurnComes() {
      database.candidates(3, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(1, 100, 1);
      executor.pickUp(() -> NODE);
      executor.executionReserved("flow-2");
      database.failAcquisition(0);
      assertEquals(1, database.checkouts.size());
      database.failAcquisition(0);
      assertEnded(executor, 3, 2, false);
      assertEquals(List.of("flow-1", "flow-3"), tried());
    }

    @Test
    void roundsWithALimitDontOverlap() {
      database.candidates(3, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(1, 100, 4);
      executor.pickUp(() -> NODE);
      executor.pickUp(() -> NODE);
      assertEquals(1, database.checkouts.size());
      assertEquals(List.of("first"), database.pages);
      assertRound(executor, 3, 3, false);
      executor.pickUp(() -> NODE);
      assertEquals(List.of("first", "first"), database.pages);
    }

    @Test
    void aShutdownStartsNoMoreAcquisitionsAndWaitsForThoseOutstanding() throws Exception {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(2, 100, 4);
      executor.pickUp(() -> NODE);
      CompletableFuture<Void> shutdown = executor.shutdown();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!executor.reservations().isClosed()) {
        assertTrue(System.nanoTime() < deadline, "the shutdown didn't close the reservations");
        Thread.sleep(1);
      }
      assertEquals(2, database.checkouts.size());
      database.failAcquisition(1);
      assertEquals(1, database.checkouts.size());
      assertEquals(0, executor.pickUpRounds());
      assertFalse(shutdown.isDone());
      database.failAcquisition(0);

      assertEnded(executor, 4, 2, false);
      shutdown.get(30, TimeUnit.SECONDS);
      assertEquals(0, executor.reservedFlows());
      assertEquals(0, executor.health().acquiring());
    }

    @Test
    void aRoundWithALimitEndsWithItsNode() {
      // Lost, replaced by another instance, or the same instance with another lock
      for (ClusterExecutor.Node next :
          Arrays.asList(null, new ClusterExecutor.Node("node-2", 8), new ClusterExecutor.Node("node", 8))) {
        database.pages.clear();
        database.candidates(10, i -> DUE.plusSeconds(i));
        ClusterExecutor executor = limited(2, 100, 2);
        AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
        executor.pickUp(node::get);
        assertEquals(2, database.checkouts.size());
        node.set(next);

        // Those outstanding end as they would; nothing more is tried or read
        database.failAcquisition(0);
        assertEquals(1, database.checkouts.size());
        assertEquals(0, executor.pickUpRounds());
        database.failAcquisition(0);
        assertEquals(List.of(), database.checkouts);
        assertEquals(List.of("first"), database.pages);
        assertEquals(1, executor.pickUpRounds());
        assertEquals(0, executor.reservedFlows());

        // The next round is the new node's, if there's one
        executor.pickUp(node::get);
        assertEquals(next == null ? 0 : 2, database.checkouts.size());
        node.set(null);
        database.failAcquisitions();
      }
    }

    @Test
    void aNodeLostWhileAPageIsReadStartsNothingFromIt() {
      database.candidates(4, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(1, 100, 2);
      AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
      executor.pickUp(node::get);
      database.failAcquisition(0);
      database.onPage = () -> node.set(null);
      database.failAcquisition(0);
      assertEquals(List.of("first", "after 2"), database.pages);
      assertEnded(executor, 4, 2, false);
    }

    @Test
    void thePeakIsKnownBeforeTheRoundEnds() {
      database.candidates(5, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = limited(3, 100, 5);
      assertEquals(0, executor.peakAcquiring());
      executor.pickUp(() -> NODE);
      assertEquals(0, executor.pickUpRounds());
      assertEquals(3, executor.peakAcquiring());
      database.failAcquisitions();
      assertEquals(3, executor.peakAcquiring());
    }

    @Test
    void aLimitMustBePositive() {
      for (int limit : new int[] {0, -1}) {
        assertThrows(IllegalArgumentException.class, () -> builder(1, 1).maxConcurrentAcquisitions(limit));
      }
    }

    @Test
    void aPageIsReadAgainOnceEnoughOfItWasTried() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(3, 1, 100, 10);
      executor.pickUp(() -> NODE);
      for (int ended = 0; ended < 10; ended++) {
        // Read again only when the next is to be tried, and from where it started
        assertEquals(Collections.nCopies(1 + ended / 3, "first"), database.pages);
        assertEquals(1, database.checkouts.size());
        database.failAcquisition(0);
      }
      // Each tried once, though every page had them all. Used up, it's followed by the next
      assertEquals(List.of("first", "first", "first", "first", "after 10"), database.pages);
      assertEnded(executor, 40, 10, false);
      // Each query reported, with what it returned: the last page is empty
      List<ClusterObserver.CandidatesRead> queries = observer.of(ClusterObserver.CandidatesRead.class);
      assertEquals(
          List.of(10, 10, 10, 10, 0),
          queries.stream().map(ClusterObserver.CandidatesRead::candidates).collect(Collectors.toList()));
      assertTrue(queries.stream().allMatch(q -> q.failure() == null && !q.latency().isNegative()));
      assertEquals(new HashSet<>(flowIds(1, 10)), new HashSet<>(tried()));
      if (!shuffle) {
        assertEquals(flowIds(1, 10), tried());
      }
    }

    @Test
    void aPageReadAgainLeavesOutTheFlowsTakenAndHasThoseNew() {
      database.candidates(6, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(2, 1, 100, 6);
      executor.pickUp(() -> NODE);
      database.failAcquisition(0);
      // Taken by others while the second is outstanding, but for one; and one more is due
      Set<Long> left = new HashSet<>(Set.of(6L, 7L));
      database.candidates(7, i -> DUE.plusSeconds(i));
      database.candidates = database.candidates.stream().filter(c -> left.contains(c.key)).collect(Collectors.toList());
      database.failAcquisition(0);
      List<String> before = tried();
      database.failAcquisitions();
      Set<String> after = new HashSet<>(tried().subList(2, tried().size()));
      Set<String> expected = new HashSet<>(Set.of("flow-6", "flow-7"));
      expected.removeAll(before);
      assertEquals(expected, after);
      assertEquals(tried().size(), new HashSet<>(tried()).size(), "tried twice: " + tried());
    }

    @Test
    void pagesReadAgainStillMoveOn() {
      database.candidates(8, i -> DUE.plusSeconds(i / 3));
      ClusterExecutor executor = refreshing(2, 1, 100, 4);
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(List.of("first", "first", "after 4", "after 4", "after 8"), database.pages);
      assertEnded(executor, 16, 8, false);
      assertEquals(new HashSet<>(flowIds(1, 4)), new HashSet<>(tried().subList(0, 4)));
      assertEquals(new HashSet<>(flowIds(5, 8)), new HashSet<>(tried().subList(4, 8)));
    }

    @Test
    void skippedCandidatesDontCountTowardsReadingAgainNorHideLaterOnes() {
      database.candidates(6, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(1, 1, 100, 3);
      for (String flowId : flowIds(1, 3)) {
        executor.executionReserved(flowId);
      }
      executor.pickUp(() -> NODE);
      assertEquals(List.of("first", "after 3"), database.pages);
      database.failAcquisitions();
      assertEquals(new HashSet<>(flowIds(4, 6)), new HashSet<>(tried()));
      assertEquals(List.of("first", "after 3", "after 3", "after 3", "after 6"), database.pages);
    }

    @Test
    void aPageReadAgainWithNothingLeftToTryIsFollowedByTheNext() {
      database.candidates(6, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(1, 1, 100, 3);
      executor.pickUp(() -> NODE);
      // The page's other two started here meanwhile: read again, it has only them and the one tried
      flowIds(1, 3).stream().filter(id -> !executor.reservations().isReserved(id)).forEach(executor::executionReserved);
      database.failAcquisition(0);
      assertEquals(List.of("first", "first", "after 3"), database.pages);
      assertEquals(1, database.checkouts.size());
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(4, tried().size());
      assertEquals(new HashSet<>(flowIds(4, 6)), new HashSet<>(tried().subList(1, 4)));
    }

    @Test
    void aShutdownWhileRefreshingReadsAndStartsNoMore() throws Exception {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(2, 2, 100, 10);
      executor.pickUp(() -> NODE);
      assertEquals(2, database.checkouts.size());
      CompletableFuture<Void> shutdown = executor.shutdown();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!executor.reservations().isClosed()) {
        assertTrue(System.nanoTime() < deadline, "the shutdown didn't close the reservations");
        Thread.sleep(1);
      }
      // Both of the page's two tried, so the next would read it again
      database.failAcquisition(0);
      assertEquals(1, database.checkouts.size());
      assertFalse(shutdown.isDone());
      database.failAcquisition(0);
      assertEquals(List.of("first"), database.pages);
      assertEnded(executor, 10, 2, false);
      shutdown.get(30, TimeUnit.SECONDS);
      assertEquals(0, executor.reservedFlows());
    }

    @Test
    void aFailedRefreshIsTheRoundsFailure() {
      database.candidates(4, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(1, 1, 100, 4);
      executor.pickUp(() -> NODE);
      database.readFailure = new IllegalStateException("no database");
      database.failAcquisition(0);
      assertEquals(1, executor.pickUpRounds());
      assertEquals(database.readFailure, observer.of(ClusterObserver.PickUpRound.class).get(0).failure());
      List<ClusterObserver.CandidatesRead> queries = observer.of(ClusterObserver.CandidatesRead.class);
      assertEquals(2, queries.size());
      assertEquals(database.readFailure, queries.get(1).failure());
      assertEquals(0, queries.get(1).candidates());
      // The next round starts afresh
      database.readFailure = null;
      executor.pickUp(() -> NODE);
      assertEquals(1, database.checkouts.size());
    }

    @Test
    void readingAgainKeepsTheLimitAndSkipsThoseOutstanding() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(2, 3, 100, 9);
      executor.pickUp(() -> NODE);
      // The third is from the page read again, the first two still outstanding and still in it
      assertEquals(List.of("first", "first"), database.pages);
      for (int ended = 0; ended < 9; ended++) {
        assertEquals(Math.min(3, 9 - ended), database.checkouts.size());
        assertEquals(database.checkouts.size(), executor.reservedFlows());
        database.failAcquisition(database.checkouts.size() - 1);
      }
      assertEquals(3, peakAcquiring());
      assertEquals(9, tried().size());
      assertEquals(new HashSet<>(flowIds(1, 9)), new HashSet<>(tried()));
    }

    @Test
    void nothingIsReadAgainWithoutCapacityOrANode() {
      database.candidates(6, i -> DUE.plusSeconds(i));
      ClusterExecutor full = refreshing(1, 1, 1, 6);
      full.pickUp(() -> NODE);
      Reservations.Reservation started = full.reservations().tryReserve("started");
      assertNotNull(started);
      database.failAcquisition(0);
      assertEquals(List.of("first"), database.pages);
      assertEquals(1, full.pickUpRounds());
      full.reservations().remove(started);

      database.pages.clear();
      ClusterExecutor lost = refreshing(1, 1, 100, 6);
      AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
      lost.pickUp(node::get);
      node.set(null);
      database.failAcquisition(0);
      assertEquals(List.of("first"), database.pages);
      assertEquals(1, lost.pickUpRounds());
    }

    @Test
    void readingAgainAfterAWholePageChangesNothing() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(4, 1, 100, 4);
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(List.of("first", "after 4", "after 8"), database.pages);
      assertEnded(executor, 10, 10, false);
      assertTried(flowIds(1, 10), inOrder(flowIds(1, 4), flowIds(5, 8), flowIds(9, 10)));
    }

    // ---------------- What a round reading again remembers, and that it moves on (FIX-09) ----------------

    /** Fails the round's acquisitions as they start, at most {@code most}: for a round that may not end by itself. */
    private void failUpTo(int most) {
      for (int i = 0; i < most && !database.checkouts.isEmpty(); i++) {
        database.failAcquisition(0);
      }
    }

    /**
     * Two Flows take turns being free and owned elsewhere, a third always free: [1, 3], [2, 3], [1, 3]... Forgotten
     * once out of a read, the first two could be tried in turn for ever. The cursor's budget, a page's worth of
     * attempts, makes the round try the third, and move on.
     */
    @Test
    void aFlowAlwaysFreeIsTriedThoughOthersComeAndGo() {
      List<Candidate> odd = List.of(new Candidate(1, DUE.plusSeconds(1)), new Candidate(3, DUE.plusSeconds(3)));
      List<Candidate> even = List.of(new Candidate(2, DUE.plusSeconds(2)), new Candidate(3, DUE.plusSeconds(3)));
      int[] reads = {0};
      database.onPage = () -> database.candidates = reads[0]++ % 2 == 0 ? odd : even;
      ClusterExecutor executor = refreshing(1, 1, 100, 2);
      executor.pickUp(() -> NODE);
      failUpTo(100);
      assertTrue(tried().contains("flow-3"), "never tried: " + tried());
      assertTrue(database.pages.contains("after 3"), "never moved on: " + database.pages);
      assertEquals(1, executor.pickUpRounds(), "ended");
      assertTrue(executor.peakRemembered() <= 2, String.valueOf(executor.peakRemembered()));
    }

    /**
     * The first page replenished with each read, by a Flow due before all the others, the one before it taken
     * elsewhere meanwhile; every acquisition lost. Each read has one new to try, so without the cursor's budget the
     * round would try them for ever. It still moves past the page, and through the rest, remembering no more than a
     * page at any time.
     */
    @Test
    void aReplenishedFirstPageIsLeftBehindAndLittleIsRemembered() {
      database.candidates(20, i -> DUE.plusSeconds(i));
      List<Candidate> backlog = database.candidates;
      long[] arrivals = {1_000};
      database.onPage =
          () -> {
            List<Candidate> page = new ArrayList<>();
            // Due earlier than any yet: first in the first page. The last arrival is gone, taken elsewhere
            page.add(new Candidate(arrivals[0], DUE.minusSeconds(arrivals[0])));
            arrivals[0]++;
            page.addAll(backlog);
            database.candidates = page;
          };
      ClusterExecutor executor = refreshing(1, 1, 100, 5);
      executor.pickUp(() -> NODE);
      failUpTo(10_000);
      assertEquals(1, executor.pickUpRounds(), "ended");
      assertTrue(database.pages.stream().anyMatch(page -> page.startsWith("after")), database.pages.toString());
      assertTrue(tried().containsAll(flowIds(6, 20)), "the rest, after the first page: " + tried());
      assertTrue(executor.peakRemembered() <= 5, String.valueOf(executor.peakRemembered()));
    }

    /**
     * {@link #aReplenishedFirstPageIsLeftBehindAndLittleIsRemembered}'s round, in due order, cursor by cursor: at
     * each, a page's worth of attempts, one a read, then the rest of the page as last read, untried; the budget starts
     * over at the next. The first page has a new Flow each read: five reads, five of them tried, then its other four.
     * The pages after it don't change: five reads, five tried. The last has one.
     */
    @Test
    void eachCursorGetsAPagesWorthOfAttemptsAndThenTheRestOfItsPage() {
      org.junit.jupiter.api.Assumptions.assumeFalse(shuffle, "the order decides what's left of a page");
      database.candidates(20, i -> DUE.plusSeconds(i));
      List<Candidate> backlog = database.candidates;
      long[] arrivals = {1_000};
      database.onPage =
          () -> {
            List<Candidate> page = new ArrayList<>();
            page.add(new Candidate(arrivals[0], DUE.minusSeconds(arrivals[0])));
            arrivals[0]++;
            page.addAll(backlog);
            database.candidates = page;
          };
      ClusterExecutor executor = refreshing(1, 1, 100, 5);
      executor.pickUp(() -> NODE);
      failUpTo(1_000);
      assertEquals(1, executor.pickUpRounds(), "ended");
      Map<String, Long> reads = counted(database.pages);
      Map<String, Long> attempts = counted(database.attemptedAt);
      Map<String, Long> expectedReads = new LinkedHashMap<>();
      Map<String, Long> expectedAttempts = new LinkedHashMap<>();
      for (String cursor : List.of("first", "after 4", "after 9", "after 14", "after 19")) {
        boolean last = cursor.equals("after 19");
        expectedReads.put(cursor, last ? 1L : 5L);
        expectedAttempts.put(cursor, last ? 1L : cursor.equals("first") ? 9L : 5L);
      }
      assertEquals(expectedReads, reads, "reads per cursor");
      assertEquals(expectedAttempts, attempts, "attempts per cursor");
    }

    /** How many times each of {@code values} occurs, in the order each first does. */
    private Map<String, Long> counted(List<String> values) {
      Map<String, Long> counts = new LinkedHashMap<>();
      for (String value : values) {
        counts.merge(value, 1L, Long::sum);
      }
      return counts;
    }

    /**
     * The budget spent while acquisitions are outstanding: the page as last read is used up within the limit, those
     * outstanding skipped, and the round moves on; each tried once, as the backlog doesn't change.
     */
    @Test
    void aSpentBudgetKeepsTheLimitAndSkipsThoseOutstanding() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(1, 2, 100, 3);
      executor.pickUp(() -> NODE);
      while (!database.checkouts.isEmpty()) {
        assertTrue(database.checkouts.size() <= 2, "over the limit");
        database.failAcquisition(0);
      }
      assertEquals(1, executor.pickUpRounds());
      assertEquals(new HashSet<>(flowIds(1, 9)), new HashSet<>(tried()));
      assertEquals(9, tried().size(), "tried twice: " + tried());
      assertTrue(peakAcquiring() <= 2);
      assertTrue(executor.peakRemembered() <= 3, String.valueOf(executor.peakRemembered()));
    }

    /** A large page that doesn't change: read again as before, each tried once, the budget spent as it's used up. */
    @Test
    void aLargeStablePageIsReadAgainAsBefore() {
      database.candidates(50, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = refreshing(5, 1, 100, 50);
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      List<String> pages = new ArrayList<>(Collections.nCopies(10, "first"));
      pages.add("after 50");
      assertEquals(pages, database.pages);
      assertEquals(new HashSet<>(flowIds(1, 50)), new HashSet<>(tried()));
      assertEquals(50, tried().size());
      assertTrue(executor.peakRemembered() <= 50);
    }

    /** A Flow that leaves the page and comes back is tried again: forgotten once a read didn't have it. */
    @Test
    void aFlowThatLeftThePageAndCameBackIsTriedAgain() {
      database.candidates(3, i -> DUE.plusSeconds(i));
      List<Candidate> all = database.candidates;
      List<Candidate> withoutTheFirst = all.subList(1, 3);
      int[] reads = {0};
      // Gone from the second read only, as if taken, then released
      database.onPage = () -> database.candidates = reads[0]++ == 1 ? withoutTheFirst : all;
      ClusterExecutor executor = refreshing(1, 1, 100, 3);
      executor.pickUp(() -> NODE);
      // Reported as it ends
      database.failAcquisition(0);
      String first = tried().get(0);
      failUpTo(100);
      assertEquals(1, executor.pickUpRounds());
      if (first.equals("flow-1")) {
        assertEquals(2, tried().stream().filter("flow-1"::equals).count(), "tried again: " + tried());
      }
      // Never twice while it stayed
      for (String other : List.of("flow-2", "flow-3")) {
        assertTrue(tried().stream().filter(other::equals).count() <= 1, tried().toString());
      }
    }

    @Test
    void readingAgainNeedsALimit() {
      assertThrows(IllegalStateException.class, () -> builder(1, 1).refreshCandidatesAfter(1).build());
      for (int after : new int[] {0, -1}) {
        assertThrows(IllegalArgumentException.class, () -> builder(1, 1).refreshCandidatesAfter(after));
      }
    }

    // ---------------- Adaptive: each read is all there is to choose from ----------------

    /**
     * Each Flow tried is gone from the reads after, as if another executor won it and committed: a round of lost races
     * then ends. Runs after what {@link FakeDatabase#onPage} did until now, as each page is read.
     */
    private void triedAreTaken() {
      Runnable before = database.onPage;
      int[] seen = {0};
      database.onPage = () -> {
        before.run();
        List<String> tried = tried();
        Set<String> taken = new HashSet<>(tried.subList(seen[0], tried.size()));
        seen[0] = tried.size();
        database.candidates = database.candidates.stream()
            .filter(candidate -> !taken.contains("flow-" + candidate.key))
            .collect(Collectors.toList());
      };
    }

    /** Each read has the next of {@code reads}, then none: Flow keys, each due as many seconds after DUE. */
    private void readsAre(List<List<Integer>> reads) {
      int[] read = {0};
      database.onPage = () -> {
        int index = read[0]++;
        database.candidates = index >= reads.size()
            ? List.of()
            : reads.get(index).stream()
                .map(key -> new Candidate(key, DUE.plusSeconds(key)))
                .collect(Collectors.toList());
      };
    }

    /** Rank 0 of three, the default offset −0.5, a page of 9: batches of ceil(9 / 3.5) = 3, its segment the first 3. */
    private ClusterExecutor firstOfThree() {
      return firstOfThree(50);
    }

    private ClusterExecutor firstOfThree(int maxRunning) {
      Random random = new Random(SEED);
      return start(builder(maxRunning, 9).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 3)));
    }

    /** The FlowIds tried, as a set for each batch of {@code size} in turn: within one, the order is the shuffle's. */
    private List<Set<String>> batchesOf(int size) {
      List<String> tried = tried();
      List<Set<String>> batches = new ArrayList<>();
      for (int from = 0; from < tried.size(); from += size) {
        batches.add(new HashSet<>(tried.subList(from, Math.min(tried.size(), from + size))));
      }
      return batches;
    }

    private static Set<String> flows(int... keys) {
      return Arrays.stream(keys).mapToObj(key -> "flow-" + key).collect(Collectors.toSet());
    }

    private static List<Integer> keys(int first, int last) {
      return IntStream.rangeClosed(first, last).boxed().collect(Collectors.toList());
    }

    /**
     * The reference example: rank 0 of three, offset −0.5, five claims. ✓ is a Flow won, gone from the reads after;
     * ✗ one lost, still in them. The fake database fails every acquisition: a win shows only as the Flow leaving.
     *
     * <pre>
     * LOAD     [01 02 03 | 04 05 06 | 07 08 09]   ATTEMPT [01 02 03]  ✓ ✓ ✓
     * RELOAD   [11 12 13 | 14 15 16 | 17 18 19]   ATTEMPT [11 12 13]  ✓ ✓ ✗
     * RELOAD   [13 16 20 | 21 22 23 | 24 25 26]   ATTEMPT [13 16 20]
     * RELOAD   [22 30 31 | 32 33 34 | 35 36 37]   ATTEMPT [22 30 31]
     * </pre>
     *
     * Flow 13 is tried again, in its own segment: nothing tried is remembered from one read to the next.
     */
    @Test
    void adaptiveReferenceExampleTriesALostFlowAgain() {
      readsAre(List.of(
          keys(1, 9),
          keys(11, 19),
          List.of(13, 16, 20, 21, 22, 23, 24, 25, 26),
          List.of(22, 30, 31, 32, 33, 34, 35, 36, 37)));
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(() -> NODE);
      for (int read = 1; read <= 4; read++) {
        // The batch whole, and settled before the next read
        assertEquals(read, database.pages.size());
        assertEquals(3, database.checkouts.size());
        database.failAcquisition(0);
        database.failAcquisition(0);
        assertEquals(read, database.pages.size());
        database.failAcquisition(0);
      }
      // The fifth read has none: the round ends
      assertEquals(Collections.nCopies(5, "first"), database.pages);
      assertEquals(1, executor.pickUpRounds());
      assertEquals(List.of(flows(1, 2, 3), flows(11, 12, 13), flows(13, 16, 20), flows(22, 30, 31)), batchesOf(3));
      if (!shuffle) {
        assertEquals(
            List.of("flow-1", "flow-2", "flow-3", "flow-11", "flow-12", "flow-13", "flow-13", "flow-16", "flow-20",
                "flow-22", "flow-30", "flow-31"),
            tried());
      }
      assertEquals(0, executor.peakRemembered());
    }

    /**
     * Flows that stay in the reads and keep failing, as under persistent contention or a database problem: the same
     * three are tried at every read, 20 reads, never another segment's. The round reads on as long as that lasts, and
     * ends once the reads have none.
     */
    @Test
    void adaptiveTriesFailingFlowsAgainAtEveryRead() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(() -> NODE);
      failUpTo(60);
      assertEquals(0, executor.pickUpRounds());
      assertEquals(Collections.nCopies(21, "first"), database.pages);
      assertEquals(Collections.nCopies(20, flows(1, 2, 3)), batchesOf(3));
      assertEquals(0, executor.peakRemembered());
      database.candidates = List.of();
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(22, "first"), database.pages);
    }

    /** A Flow lost, then won at its next attempt: tried at each read it's in, and gone from the read after its win. */
    @Test
    void adaptiveTriesAFlowAgainUntilItIsWon() {
      readsAre(List.of(keys(1, 9), keys(1, 9), List.of(1, 3, 4, 5, 6, 7, 8, 9, 10)));
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      // Flow 2 tried at both reads with it; gone from the third, as won, so 4 is in the segment
      assertEquals(List.of(flows(1, 2, 3), flows(1, 2, 3), flows(1, 3, 4)), batchesOf(3));
      assertEquals(Collections.nCopies(4, "first"), database.pages);
    }

    /** A Flow gone from a read, and back in the next: tried again, as if it had never been. */
    @Test
    void adaptiveTriesAFlowThatLeftAndCameBack() {
      readsAre(List.of(keys(1, 9), List.of(1, 3, 4, 5, 6, 7, 8, 9, 10), keys(1, 9)));
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(List.of(flows(1, 2, 3), flows(1, 3, 4), flows(1, 2, 3)), batchesOf(3));
      assertEquals(0, executor.peakRemembered());
    }

    /**
     * Two claims at a time, batches of five, Flows that keep failing: the window slides within the batch, which settles
     * whole before the next read, which tries the same five again.
     */
    @Test
    void adaptiveKeepsTheLimitAndSettlesEachBatchWhileFlowsKeepFailing() {
      database.candidates(10, i -> DUE.plusSeconds(i));
      Random random = new Random(SEED);
      // Rank 0 of two, offset 0, a page of 10: batches of ceil(10 / 2) = 5
      ClusterExecutor executor = start(builder(50, 10).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .maxConcurrentAcquisitions(2).adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 2), 0));
      executor.pickUp(() -> NODE);
      for (int read = 1; read <= 3; read++) {
        for (int ended = 0; ended < 4; ended++) {
          assertEquals(read, database.pages.size());
          assertEquals(2, database.checkouts.size());
          database.failAcquisition(0);
        }
        // The fifth and last of the batch alone: only once it ends, the next read
        assertEquals(1, database.checkouts.size());
        assertEquals(read, database.pages.size());
        database.failAcquisition(0);
      }
      assertEquals(Collections.nCopies(3, flows(1, 2, 3, 4, 5)), batchesOf(5).subList(0, 3));
      database.candidates = List.of();
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(2, executor.peakAcquiring());
      assertEquals(0, executor.peakRemembered());
    }

    /** Flows that keep failing, and the membership lost at the eleventh read: nothing of it is tried. */
    @Test
    void adaptiveStopsWithTheMembershipWhileFlowsKeepFailing() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      AtomicReference<ClusterExecutor.Node> current = new AtomicReference<>(NODE);
      int[] reads = {0};
      database.onPage = () -> {
        if (reads[0]++ == 10) {
          current.set(null);
        }
      };
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(current::get);
      failUpTo(1000);
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(11, "first"), database.pages);
      assertEquals(Collections.nCopies(10, flows(1, 2, 3)), batchesOf(3));
      assertEquals(List.of(), database.checkouts);
    }

    /** Flows that keep failing, and a shutdown at the eleventh read: as with the membership lost. */
    @Test
    void adaptiveStopsWithShutdownWhileFlowsKeepFailing() throws Exception {
      database.candidates(9, i -> DUE.plusSeconds(i));
      ClusterExecutor executor = firstOfThree();
      AtomicReference<CompletableFuture<?>> shutdown = new AtomicReference<>();
      int[] reads = {0};
      database.onPage = () -> {
        if (reads[0]++ == 10) {
          shutdown.set(executor.shutdown());
          // Shutdown closes the reservations on its own thread: the read completes once they are
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
          while (!executor.reservations().isClosed() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
          }
        }
      };
      executor.pickUp(() -> NODE);
      failUpTo(1000);
      assertNotNull(shutdown.get());
      assertTrue(executor.reservations().isClosed());
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(11, "first"), database.pages);
      assertEquals(30, tried().size());
      shutdown.get().get(30, TimeUnit.SECONDS);
    }

    /** Flows that keep failing, and capacity full after 20 reads: the round ends there, as full. */
    @Test
    void adaptiveStopsAtCapacityWhileFlowsKeepFailing() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      // Capacity 2: batches of min(9, 2, 3) = 2, a read each
      ClusterExecutor executor = firstOfThree(2);
      executor.pickUp(() -> NODE);
      // 40 attempts fail, giving their capacity back: 20 batches, and the 21st started
      failUpTo(40);
      assertEquals(Collections.nCopies(21, "first"), database.pages);
      assertEquals(2, database.checkouts.size());
      // Others take the room it has
      List<Reservations.Reservation> others = new ArrayList<>();
      for (String flowId : List.of("started-1", "started-2")) {
        Reservations.Reservation reservation = executor.reservations().tryReserve(flowId);
        assertNotNull(reservation);
        others.add(reservation);
      }
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(21, database.pages.size());
      assertEquals(42, tried().size());
      assertTrue(observer.of(ClusterObserver.PickUpRound.class).get(0).capacityFull());
      others.forEach(executor::removeReservation);
    }

    /**
     * On each read, the Flows of the reads before are gone, taken by this executor's peers or by it: each read at the
     * first cursor has the next 9 of the Flows there were. 22 reads, 66 attempts at one cursor, over seven pages'
     * worth: no limit on them. The round ends once a read has none.
     */
    @Test
    void adaptiveReadsAgainFromTheSameCursorWithoutALimitOnAttempts() {
      database.candidates(198, i -> DUE.plusSeconds(i));
      List<Candidate> original = database.candidates;
      int[] reads = {0};
      database.onPage = () -> database.candidates =
          original.subList(Math.min(original.size(), 9 * reads[0]++), original.size());
      ClusterExecutor executor = firstOfThree();
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(23, "first"), database.pages);
      List<Set<String>> batches = batchesOf(3);
      assertEquals(22, batches.size());
      for (int page = 0; page < 22; page++) {
        // Its own segment only, never another executor's
        assertEquals(new HashSet<>(flowIds(9 * page + 1, 9 * page + 3)), batches.get(page));
      }
      // Every batch has its own read
      List<ClusterObserver.PickUpBatch> reported = observer.of(ClusterObserver.PickUpBatch.class);
      assertEquals(23, reported.size());
      assertEquals(new ClusterObserver.PickUpBatch(FIRST, 9, 3, 3, 0), reported.get(0));
      for (ClusterObserver.PickUpBatch batch : reported.subList(1, 22)) {
        assertEquals(new ClusterObserver.PickUpBatch(REFRESH, 9, 3, 3, 0), batch);
      }
      assertEquals(new ClusterObserver.PickUpBatch(REFRESH, 0, 0, 0, 0), reported.get(22));
      assertEquals(0, executor.peakRemembered());
    }

    /**
     * Flows coming and going, every attempt failing, and a membership estimate that changes with every read, stale or
     * not: within the limit, nothing remembered, and the round ends once the reads have none.
     */
    @Test
    void adaptiveKeepsTheLimitAsCandidatesAndEstimatesChange() {
      database.candidates(30, i -> DUE.plusSeconds(i));
      List<Candidate> original = database.candidates;
      long[] key = {1000};
      int[] reads = {0};
      database.onPage = () -> {
        int read = reads[0]++;
        List<Candidate> changing = new ArrayList<>();
        if (read < 60) {
          // One new in front, the one before it taken; a third of the others gone, as if taken for a while, then back
          changing.add(new Candidate(++key[0], DUE.minusSeconds(key[0])));
          for (Candidate candidate : original) {
            if ((candidate.key + read) % 3 != 0) {
              changing.add(candidate);
            }
          }
        }
        database.candidates = changing;
      };
      int[] counts = {1, 4, 9, 2};
      int[] estimates = {0};
      PickUpPeers stale = (id, snapshot) -> {
        int count = counts[estimates[0]++ % counts.length];
        return new PickUpPeers.Position(count - 1, count);
      };
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(50, 10).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .adaptivePickUp(stale));
      executor.pickUp(() -> NODE);
      for (int i = 0; i < 2000 && !database.checkouts.isEmpty(); i++) {
        assertTrue(database.checkouts.size() <= ClusterExecutor.Builder.ADAPTIVE_CONCURRENCY, "over the limit");
        database.failAcquisition(0);
      }
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(61, "first"), database.pages);
      assertTrue(executor.peakAcquiring() <= ClusterExecutor.Builder.ADAPTIVE_CONCURRENCY);
      assertEquals(0, executor.peakRemembered());
    }

    @Test
    void adaptiveWaitsForTheWholeBatch() {
      database.candidates(12, i -> DUE);
      triedAreTaken();
      ClusterExecutor executor = start(builder(100, 8).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(1, 4), 0));
      executor.pickUp(() -> NODE);
      assertEquals(2, database.checkouts.size());
      database.failAcquisition(0);
      assertEquals(1, database.checkouts.size());
      assertEquals(1, database.pages.size());
      database.failAcquisition(0);
      assertEquals(new HashSet<>(flowIds(3, 4)), new HashSet<>(tried()));
      assertEquals(2, database.pages.size());
      database.failAcquisitions();
      assertEquals(new HashSet<>(flowIds(1, 12)), new HashSet<>(tried()));
      assertEquals(12, tried().size());
      List<ClusterObserver.CandidatesRead> reads = observer.of(ClusterObserver.CandidatesRead.class);
      assertEquals(ClusterObserver.CandidatesRead.Kind.FIRST, reads.get(0).kind());
      assertEquals(ClusterObserver.CandidatesRead.Kind.REFRESH, reads.get(1).kind());
    }

    /** {@code flowIds} reserved here, as if running here: pick-up skips them without an attempt. */
    private List<Reservations.Reservation> reservedHere(ClusterExecutor executor, List<String> flowIds) {
      List<Reservations.Reservation> reserved = new ArrayList<>();
      for (String flowId : flowIds) {
        Reservations.Reservation reservation = executor.reservations().tryReserve(flowId);
        assertNotNull(reservation);
        reserved.add(reservation);
      }
      return reserved;
    }

    /**
     * The read used up by a batch that attempted its one Flow, lost: read again at once, in the same round, and tried
     * again, until a read has none.
     *
     * <pre>
     * LOAD     [13]   ATTEMPT [13]  ✗
     * RELOAD   [13]   ATTEMPT [13]  ✗
     * RELOAD   [13]   ATTEMPT [13]  ✓
     * RELOAD   []     the round ends
     * </pre>
     */
    @Test
    void adaptiveReadsAgainAfterABatchThatUsedUpItsRead() {
      readsAre(List.of(List.of(13), List.of(13), List.of(13)));
      ClusterExecutor executor = start(builder(10, 8).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1)));
      executor.pickUp(() -> NODE);
      for (int read = 1; read <= 3; read++) {
        assertEquals(Collections.nCopies(read, "first"), database.pages);
        assertEquals(1, database.checkouts.size());
        database.failAcquisition(0);
      }
      assertEquals(1, executor.pickUpRounds());
      assertEquals(Collections.nCopies(4, "first"), database.pages);
      assertEquals(Collections.nCopies(3, "flow-13"), tried());
    }

    /** A short read whose every candidate is skipped here, with nothing attempted: the round ends, not reading again. */
    @Test
    void adaptiveEndsWhenAShortReadIsAllSkippedHere() {
      database.candidates(3, i -> DUE);
      ClusterExecutor executor = start(builder(10, 8).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1)));
      List<Reservations.Reservation> here = reservedHere(executor, flowIds(1, 3));
      executor.pickUp(() -> NODE);
      assertEquals(1, executor.pickUpRounds());
      assertEquals(List.of("first"), database.pages);
      assertEquals(List.of(), tried());
      here.forEach(executor::removeReservation);
    }

    /**
     * A full read whose every candidate is skipped here: the page after it, read from the original SQL cursor, not the
     * shuffled order's last. Its batch attempted, so it's read again, and the round ends once that read has none.
     */
    @Test
    void adaptiveMovesOnFromAFullReadAllSkippedHereFromTheOriginalSqlCursor() {
      database.candidates(12, i -> DUE);
      triedAreTaken();
      ClusterExecutor executor = start(builder(100, 8).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1), 0));
      List<Reservations.Reservation> here = reservedHere(executor, flowIds(1, 8));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(List.of("first", "after 8", "after 8"), database.pages);
      assertEquals(new HashSet<>(flowIds(9, 12)), new HashSet<>(tried()));
      assertEquals(4, tried().size());
      List<ClusterObserver.CandidatesRead> reads = observer.of(ClusterObserver.CandidatesRead.class);
      assertEquals(
          List.of(FIRST, ClusterObserver.CandidatesRead.Kind.NEXT, REFRESH),
          reads.stream().map(ClusterObserver.CandidatesRead::kind).toList());
      here.forEach(executor::removeReservation);
    }

    /** Interleaved, the benchmark's experiment: the same read and cursor as v1, whatever the preferred candidates. */
    @Test
    void interleavedMovesOnFromAFullReadAllSkippedHereFromTheOriginalSqlCursor() {
      database.candidates(12, i -> DUE);
      triedAreTaken();
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(100, 8).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .pickUpPartition(PickUpPartition.INTERLEAVED)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(1, 3), 0));
      List<Reservations.Reservation> here = reservedHere(executor, flowIds(1, 8));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      // Rank 1 of three, unshuffled, would end its reordered page with 7: the cursor is the read's last row, 8.
      // Batches of 2, 1 and 1 from it, each read again from the same cursor, until it has none
      assertEquals(List.of("first", "after 8", "after 8", "after 8", "after 8"), database.pages);
      assertEquals(new HashSet<>(flowIds(9, 12)), new HashSet<>(tried()));
      here.forEach(executor::removeReservation);
    }

    /**
     * Interleaved, rank 0 of three: each batch is the read's positions 0, 3, 6…, as many as the batch takes, from
     * every read again. Nothing is taken from the rest while there are preferred candidates to take.
     */
    @Test
    void interleavedTakesEveryThirdPositionOfEachRead() {
      database.candidates(9, i -> DUE.plusSeconds(i));
      triedAreTaken();
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(50, 9).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .pickUpPartition(PickUpPartition.INTERLEAVED)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 3)));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      // Read 9: 1 4 7; then 2 3 5 6 8 9: 2 6, a batch of two; then 3 5 8 9: 3 9; then 5 8: 5; then 8
      List<String> tried = tried();
      assertEquals(9, tried.size());
      List<Set<String>> batches = new ArrayList<>();
      int from = 0;
      for (int size : List.of(3, 2, 2, 1, 1)) {
        batches.add(new HashSet<>(tried.subList(from, from += size)));
      }
      assertEquals(List.of(flows(1, 4, 7), flows(2, 6), flows(3, 9), flows(5), flows(8)), batches);
      assertEquals(0, executor.fallbackAttempts());
    }

    /** Fewer candidates than executors: rank 3 of four prefers none when interleaved, so it attempts from the rest. */
    @Test
    void interleavedCountsAttemptsFromTheRestAsFallback() {
      database.candidates(2, i -> DUE.plusSeconds(i));
      triedAreTaken();
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(50, 9).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .pickUpPartition(PickUpPartition.INTERLEAVED)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(3, 4)));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertEquals(2, tried().size());
      assertEquals(2, executor.fallbackAttempts());
    }

    /** The default is v1's contiguous slice: rank 3 of four prefers the last of two, then the only one left. */
    @Test
    void contiguousByDefaultCountsNoFallbackWhereItsSliceHasTheCandidates() {
      database.candidates(2, i -> DUE.plusSeconds(i));
      triedAreTaken();
      Random random = new Random(SEED);
      ClusterExecutor executor = start(builder(50, 9).shufflePickUpPage(shuffle).pageRandom(() -> random)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(3, 4)));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(List.of("flow-2", "flow-1"), tried());
      assertEquals(0, executor.fallbackAttempts());
    }

    @Test
    void adaptiveDefaultHasFiveSlotsAndTwentyThreeAttemptsOnAFullPage() {
      database.candidates(100, i -> DUE);
      triedAreTaken();
      ClusterExecutor executor = start(builder(50, 100).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 4)));
      executor.pickUp(() -> NODE);
      assertEquals(5, database.checkouts.size());
      failUpTo(22);
      assertEquals(23, database.attemptedAt.size());
      assertEquals(1, database.checkouts.size());
      assertEquals(1, database.pages.size());
      database.failAcquisition(0);
      assertEquals(2, database.pages.size());
      assertEquals(5, database.checkouts.size());
      database.failAcquisitions();
      assertEquals(100, tried().size());
      assertEquals(1, executor.pickUpRounds());
    }

    @Test
    void adaptiveDoesNotRefreshAfterMembershipLoss() {
      database.candidates(10, i -> DUE);
      AtomicReference<ClusterExecutor.Node> current = new AtomicReference<>(NODE);
      ClusterExecutor executor = start(builder(10, 10).adaptivePickUp((id, view) -> new PickUpPeers.Position(0, 4)));
      executor.pickUp(current::get);
      assertEquals(3, database.checkouts.size());
      current.set(null);
      database.failAcquisitions();
      assertEquals(List.of("first"), database.pages);
      assertEquals(1, executor.pickUpRounds());
    }

    @Test
    void adaptiveStillTriesWorkIfPeerCallbacksFail() {
      database.candidates(6, i -> DUE);
      triedAreTaken();
      PickUpPeers broken = new PickUpPeers() {
        @Override
        public Position position(String id, List<com.flower.ephemra.NodeConfig> snapshot) {
          throw new IllegalStateException("missing peer view");
        }

        @Override
        public int notifyOthers(String id) {
          throw new IllegalStateException("notifier offline");
        }
      };
      ClusterExecutor executor = start(builder(10, 10).adaptivePickUp(broken));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(new HashSet<>(flowIds(1, 6)), new HashSet<>(tried()));
      assertEquals(1, executor.pickUpRounds());
      // Once failed, it isn't tried again until a win: the later reads are held back
      List<ClusterObserver.PickUpSignal> signals = observer.of(ClusterObserver.PickUpSignal.class);
      assertEquals(ClusterObserver.PickUpSignal.Kind.HINT_FAILED, signals.get(0).kind());
      for (ClusterObserver.PickUpSignal held : signals.subList(1, signals.size())) {
        assertEquals(ClusterObserver.PickUpSignal.Kind.HINT_SKIPPED_NO_WIN, held.kind());
      }
    }

    @Test
    void adaptiveHintsPeersOnceWithoutAWinAndAgainAfterAPoll() throws Exception {
      AtomicInteger hints = new AtomicInteger();
      PickUpPeers peers = new PickUpPeers() {
        @Override
        public Position position(String id, List<com.flower.ephemra.NodeConfig> snapshot) {
          return new Position(0, 4);
        }

        @Override
        public int notifyOthers(String id) {
          hints.incrementAndGet();
          return 3;
        }
      };
      database.candidates(12, i -> DUE);
      // Reads further apart than the hint interval: only the lack of a win holds the next hint back
      spaceReadsApart();
      triedAreTaken();
      ClusterExecutor executor = start(builder(100, 8).shufflePickUpPage(shuffle).adaptivePickUp(peers, 0));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      // Several nonempty reads, none after a win: one hint, so an unclaimable page can't bounce between peers
      assertTrue(database.pages.size() > 2, database.pages.toString());
      assertEquals(1, hints.get());
      List<ClusterObserver.PickUpSignal> signals = observer.of(ClusterObserver.PickUpSignal.class);
      assertEquals(new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.HINT_SENT, 3), signals.get(0));
      // Every later read with candidates was held back for want of a win, none merely for the interval; the last read,
      // empty, ends the round without a signal
      assertEquals(List.of(), database.candidates);
      assertEquals(database.pages.size() - 2, signals.size() - 1);
      for (ClusterObserver.PickUpSignal held : signals.subList(1, signals.size())) {
        assertEquals(ClusterObserver.PickUpSignal.Kind.HINT_SKIPPED_NO_WIN, held.kind());
      }
      // A poll round may hint again
      database.candidates(12, i -> DUE);
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(2, executor.pickUpRounds());
      assertEquals(2, hints.get());
    }

    /** A round that stopped full but acquired nothing, as others took the room, doesn't wait to go on. */
    @Test
    void adaptiveDoesNotResumeARoundThatAcquiredNothing() {
      database.candidates(10, i -> DUE);
      ClusterExecutor executor = start(builder(2, 10)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1)));
      executor.pickUp(() -> NODE);
      assertEquals(2, database.checkouts.size());
      List<Reservations.Reservation> others = new ArrayList<>();
      for (String flowId : List.of("started-1", "started-2")) {
        Reservations.Reservation reservation = executor.reservations().tryReserve(flowId);
        assertNotNull(reservation);
        others.add(reservation);
      }
      database.failAcquisitions();
      assertEquals(1, executor.pickUpRounds());
      assertTrue(observer.of(ClusterObserver.PickUpRound.class).get(0).capacityFull());
      others.forEach(executor::removeReservation);
      for (ClusterObserver.PickUpSignal signal : observer.of(ClusterObserver.PickUpSignal.class)) {
        assertNotEquals(ClusterObserver.PickUpSignal.Kind.RESUME_PENDING, signal.kind());
        assertNotEquals(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED, signal.kind());
      }
      assertEquals(List.of("first"), database.pages);
    }

    /** Disabled delivery, the default, is no broadcast: nothing is reported, nor held back. */
    @Test
    void adaptiveReportsNoHintsWhenThePeersDeliverNone() {
      database.candidates(12, i -> DUE);
      spaceReadsApart();
      triedAreTaken();
      ClusterExecutor executor = start(builder(100, 8).shufflePickUpPage(shuffle)
          .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 4), 0));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      database.candidates(12, i -> DUE);
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(2, executor.pickUpRounds());
      assertTrue(database.pages.size() > 2, database.pages.toString());
      assertEquals(List.of(), observer.of(ClusterObserver.PickUpSignal.class));
    }

    /** Unlike disabled delivery, a broadcast that found no eligible peer is one, with nobody asked. */
    @Test
    void adaptiveReportsABroadcastToNobody() {
      AtomicInteger calls = new AtomicInteger();
      PickUpPeers alone = new PickUpPeers() {
        @Override
        public Position position(String id, List<com.flower.ephemra.NodeConfig> snapshot) {
          return new Position(0, 1);
        }

        @Override
        public int notifyOthers(String id) {
          calls.incrementAndGet();
          return 0;
        }
      };
      database.candidates(3, i -> DUE);
      triedAreTaken();
      ClusterExecutor executor = start(builder(100, 8).adaptivePickUp(alone));
      executor.pickUp(() -> NODE);
      database.failAcquisitions();
      assertEquals(1, calls.get());
      assertEquals(
          new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.HINT_SENT, 0),
          observer.of(ClusterObserver.PickUpSignal.class).get(0));
    }

    /** Reads further apart than the hint interval: only what the rule under test holds a hint back. */
    private void spaceReadsApart() {
      database.onPage = () -> {
        try {
          Thread.sleep(120);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      };
    }

    @Test
    void adaptiveRejectsAmbiguousRefreshAndInvalidOffsets() {
      assertThrows(IllegalStateException.class, () -> builder(10, 5).maxConcurrentAcquisitions(1)
          .refreshCandidatesAfter(2).adaptivePickUp(PickUpPeers.EPHEMRA).build());
      for (double k : new double[] {1, Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY}) {
        assertThrows(IllegalArgumentException.class, () -> builder(10, 5).adaptivePickUp(PickUpPeers.EPHEMRA, k));
      }
    }

    private ClusterExecutor executor(int maxRunning, int pageSize) {
      Random random = new Random(SEED);
      return start(builder(maxRunning, pageSize).shufflePickUpPage(shuffle).pageRandom(() -> random));
    }

    /** {@link #executor} with {@code maxConcurrentAcquisitions(limit)}. */
    private ClusterExecutor limited(int limit, int maxRunning, int pageSize) {
      Random random = new Random(SEED);
      return start(
          builder(maxRunning, pageSize)
              .shufflePickUpPage(shuffle)
              .pageRandom(() -> random)
              .maxConcurrentAcquisitions(limit));
    }

    /** {@link #limited} with {@code refreshCandidatesAfter(after)}. */
    private ClusterExecutor refreshing(int after, int limit, int maxRunning, int pageSize) {
      Random random = new Random(SEED);
      return start(
          builder(maxRunning, pageSize)
              .shufflePickUpPage(shuffle)
              .pageRandom(() -> random)
              .maxConcurrentAcquisitions(limit)
              .refreshCandidatesAfter(after));
    }

    /** The only round's. */
    private int peakAcquiring() {
      return observer.of(ClusterObserver.PickUpRound.class).get(0).peakAcquiring();
    }

    /**
     * Adaptive pick-up as v1 had it, which these cases pin down: contiguous slices, no failure backoff, so a round
     * runs on the caller's thread, and no per-Flow deferral, so a Flow that keeps failing is tried at every read. {@code
     * PickUpFailuresTest} and the interleaved cases here set their own.
     */
    ClusterExecutor.Builder builder(int maxRunning, int pageSize) {
      return ClusterExecutor.builder(database.pool, "unit")
          .flowTypes(ClusterItFlow.class)
          .drainTimeout(Duration.ofSeconds(5))
          .maxRunning(maxRunning)
          .pickUpPageSize(pageSize)
          .pickUpPartition(PickUpPartition.CONTIGUOUS)
          .firstFailureWait(Duration.ZERO)
          .perFlowDeferral(Duration.ZERO, Duration.ZERO, Duration.ZERO)
          .clusterObserver(observer);
    }

    ClusterExecutor start(ClusterExecutor.Builder builder) {
      ClusterExecutor executor = builder.build();
      executors.add(executor);
      return executor;
    }

    /** {@code pages}, one after the other, each in the order it should be tried in. Each call goes on from the last. */
    @SafeVarargs
    private List<String> inOrder(List<String>... pages) {
      List<String> all = new ArrayList<>();
      for (List<String> page : pages) {
        List<String> ordered = new ArrayList<>(page);
        if (shuffle) {
          Collections.shuffle(ordered, expected);
        }
        all.addAll(ordered);
      }
      return all;
    }

    /** Exactly {@code inOrder} were tried, each once, in that order: {@code due}, if it's due order. */
    private void assertTried(List<String> due, List<String> inOrder) {
      assertEquals(inOrder, tried());
      if (!shuffle) {
        assertEquals(due, tried());
      }
    }

    /** Ends the round's acquisitions, and checks what it reported: it completes only once they have. */
    void assertRound(ClusterExecutor executor, int read, int reserved, boolean capacityFull) {
      if (reserved > 0) {
        assertEquals(0, executor.pickUpRounds(), "completed before its acquisitions");
      }
      database.failAcquisitions();
      assertEnded(executor, read, reserved, capacityFull);
    }

    /** What the only round reported, its acquisitions having ended. */
    private void assertEnded(ClusterExecutor executor, int read, int reserved, boolean capacityFull) {
      assertEquals(List.of(), database.checkouts);
      assertEquals(1, executor.pickUpRounds());
      List<ClusterObserver.PickUpRound> rounds = observer.of(ClusterObserver.PickUpRound.class);
      assertEquals(1, rounds.size());
      ClusterObserver.PickUpRound round = rounds.get(0);
      assertEquals(read, round.candidatesRead());
      assertEquals(reserved, round.reserved());
      assertEquals(0, round.acquired());
      assertEquals(capacityFull, round.capacityFull());
      assertNull(round.failure());
    }

    /** The FlowIds acquisitions were reported of, in the order they were tried: they're failed in that order. */
    List<String> tried() {
      return observer.of(ClusterObserver.Acquisition.class).stream()
          .map(ClusterObserver.Acquisition::flowId)
          .collect(Collectors.toList());
    }
  }

  private static List<String> flowIds(int first, int last) {
    return IntStream.rangeClosed(first, last).mapToObj(key -> "flow-" + key).collect(Collectors.toList());
  }

  record Candidate(long key, LocalDateTime due) {}

  /**
   * A pool answering pick-up's query from a list of candidates in due order, on the caller's thread. Safe to use
   * from the test's thread while the executor's timer reads, as after a failure backoff's wait.
   */
  static final class FakeDatabase {
    volatile List<Candidate> candidates = List.of();
    /** The pages asked for: the first, or after which flow_key. */
    final List<String> pages = Collections.synchronizedList(new ArrayList<>());
    /** What reading a page fails with; null if it doesn't. */
    @Nullable volatile Throwable readFailure;
    /** Run as each page is read. */
    volatile Runnable onPage = () -> {};
    /** The acquisitions waiting for a connection, in the order they were started. */
    final List<Promise<SqlConnection>> checkouts = Collections.synchronizedList(new ArrayList<>());
    /** For each acquisition, as it started: the page read last, as {@link #pages} has it. */
    final List<String> attemptedAt = Collections.synchronizedList(new ArrayList<>());
    /**
     * The FlowIds the executor has reserved, if the test needs to know which Flow each checkout is for: an acquisition
     * reserves its Flow, then asks for its connection at once.
     */
    @Nullable volatile java.util.function.Supplier<List<String>> reserved;
    /** For each of {@link #checkouts}, its Flow: known with {@link #reserved}, otherwise null. */
    private final List<String> checkoutFlows = new ArrayList<>();

    final Pool pool =
        fake(
            Pool.class,
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "preparedQuery":
                  return query();
                case "getConnection":
                  synchronized (this) {
                    attemptedAt.add(pages.isEmpty() ? "none" : pages.get(pages.size() - 1));
                    Promise<SqlConnection> checkout = Promise.promise();
                    checkoutFlows.add(newlyReserved());
                    checkouts.add(checkout);
                    return checkout.future();
                  }
                default:
                  throw new UnsupportedOperationException(method.toString());
              }
            });

    /** The one Flow reserved that no checkout is for yet; null without {@link #reserved}. */
    @Nullable
    private String newlyReserved() {
      java.util.function.Supplier<List<String>> flows = reserved;
      if (flows == null) {
        return null;
      }
      for (String flowId : flows.get()) {
        if (!checkoutFlows.contains(flowId)) {
          return flowId;
        }
      }
      throw new AssertionError("A checkout for no new reservation");
    }

    /**
     * Fails the checkout at {@code index} with what {@code cause} gives for its Flow (see {@link #reserved}), or with
     * "no connection" if it gives null.
     */
    void failAcquisition(int index, Function<String, Throwable> cause) {
      Promise<SqlConnection> checkout;
      String flowId;
      synchronized (this) {
        checkout = checkouts.remove(index);
        flowId = checkoutFlows.remove(index);
      }
      Throwable failure = cause.apply(flowId);
      if (failure == null) {
        checkout.fail("no connection");
      } else {
        checkout.fail(failure);
      }
    }

    /** {@code count} candidates, flow-1 on, in order of their due times: {@code due} of 0 on, never decreasing. */
    void candidates(int count, Function<Integer, LocalDateTime> due) {
      candidates =
          IntStream.range(0, count).mapToObj(i -> new Candidate(i + 1, due.apply(i))).collect(Collectors.toList());
    }

    /** All of them, and those started as they end: a round that doesn't end so fails the test, rather than hang. */
    void failAcquisitions() {
      for (int failed = 0; !checkouts.isEmpty(); failed++) {
        if (failed == 100_000) {
          throw new AssertionError("Acquisitions keep starting: the round doesn't end");
        }
        failAcquisition(0);
      }
    }

    void failAcquisition(int index) {
      failAcquisition(index, flowId -> null);
    }

    private Object query() {
      return fake(
          PreparedQuery.class,
          (proxy, method, args) -> {
            if (!method.getName().equals("execute") || args.length != 1) {
              throw new UnsupportedOperationException(method.toString());
            }
            onPage.run();
            if (readFailure != null) {
              return Future.failedFuture(readFailure);
            }
            return Future.succeededFuture(page((Tuple) args[0]));
          });
    }

    /** As {@link CandidateQuery}'s: a page after another has the due time and key to start from, together. */
    private RowSet<Row> page(Tuple args) {
      List<Candidate> after = candidates;
      int from = 0;
      while (from < args.size()
          && !(args.getValue(from) instanceof LocalDateTime && args.getValue(from + 1) instanceof Long)) {
        from++;
      }
      if (from == args.size()) {
        pages.add("first");
      } else {
        LocalDateTime due = args.getLocalDateTime(from);
        long key = args.getLong(from + 1);
        pages.add("after " + key);
        after =
            candidates.stream()
                .filter(c -> c.due.isAfter(due) || (c.due.equals(due) && c.key > key))
                .collect(Collectors.toList());
      }
      List<Row> rows =
          after.stream().limit(args.getInteger(args.size() - 1)).map(FakeDatabase::row).collect(Collectors.toList());
      return rowSet(rows);
    }

    @SuppressWarnings("unchecked")
    private static RowSet<Row> rowSet(List<Row> rows) {
      return fake(
          RowSet.class,
          (proxy, method, args) -> {
            switch (method.getName()) {
              case "size":
                return rows.size();
              case "iterator":
                // A RowIterator, not only an Iterator
                Iterator<Row> iterator = rows.iterator();
                return fake(
                    RowIterator.class,
                    (p, m, a) -> m.getName().equals("hasNext") ? (Object) iterator.hasNext() : iterator.next());
              default:
                throw new UnsupportedOperationException(method.toString());
            }
          });
    }

    private static Row row(Candidate candidate) {
      return fake(
          Row.class,
          (proxy, method, args) -> {
            switch (args[0].toString()) {
              case "due":
                return candidate.due;
              case "flow_key":
                return candidate.key;
              case "3": // resource_id
                return candidate.key;
              case "flow_id":
                return "flow-" + candidate.key;
              default:
                throw new UnsupportedOperationException(method.toString());
            }
          });
    }

    private static <T> T fake(Class<T> type, InvocationHandler handler) {
      return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }
  }
}
