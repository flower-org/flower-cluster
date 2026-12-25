package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.cluster.ClusterObserver.Acquisition.Outcome;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A round with a limit on its acquisitions, each ended by the test as it chooses, wins included. {@link PickUpTest}
 * has the executor's own rounds, whose acquisitions fail.
 */
public class AcquisitionWindowTest {
  private final Deque<List<Integer>> pages = new ArrayDeque<>();
  /** The acquisitions outstanding, by candidate, in the order they were started. */
  private final Map<Integer, Promise<Outcome>> outstanding = new LinkedHashMap<>();
  private final List<Integer> tried = new ArrayList<>();
  private final Set<Integer> skipped = new HashSet<>();
  private int pagesRead;
  private boolean stopped;
  private boolean full;

  @Test
  void oneAtATime() {
    pages.add(List.of(1, 2));
    pages.add(List.of(3));
    Future<Boolean> round = run(1, 100);
    for (int candidate = 1; candidate <= 3; candidate++) {
      assertEquals(Set.of(candidate), outstanding.keySet());
      // A page is read only once the last is used up
      assertEquals(candidate <= 2 ? 1 : 2, pagesRead);
      assertFalse(round.isComplete());
      end(candidate, Outcome.ACQUIRED);
    }
    assertEquals(false, round.result());
    assertEquals(List.of(1, 2, 3), tried);
  }

  @Test
  void theWindowSlidesAcrossPagesInWhateverOrderTheyEnd() {
    pages.add(List.of(1, 2, 3, 4));
    pages.add(List.of(5, 6));
    Future<Boolean> round = run(3, 100);
    assertEquals(Set.of(1, 2, 3), outstanding.keySet());
    end(2, Outcome.TAKEN_BY_ANOTHER);
    assertEquals(Set.of(1, 3, 4), outstanding.keySet());
    assertEquals(1, pagesRead);
    // The first page's last ones still outstanding, the limit holds for the next
    end(4, Outcome.ACQUIRED);
    assertEquals(Set.of(1, 3, 5), outstanding.keySet());
    end(1, Outcome.FAILED);
    assertEquals(Set.of(3, 5, 6), outstanding.keySet());
    end(6, Outcome.ACQUIRED);
    end(5, Outcome.ACQUIRED);
    assertFalse(round.isComplete(), "completed before its last acquisition");
    end(3, Outcome.ACQUIRED);
    assertEquals(false, round.result());
  }

  @Test
  void everyOutcomeFreesItsSlot() {
    for (Outcome outcome : Outcome.values()) {
      if (outcome != Outcome.LOCK_GONE) {
        pages.add(List.of(1, 2));
        Future<Boolean> round = run(1, 100);
        end(1, outcome);
        assertEquals(Set.of(2), outstanding.keySet(), outcome.toString());
        end(2, outcome);
        assertTrue(round.succeeded(), outcome.toString());
      }
    }
  }

  @Test
  void onlyFlowsItMayHoldUseCapacity() {
    pages.add(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9));
    Future<Boolean> round = run(8, 3);
    // Never more than the capacity left, though the limit is higher: all of them may be won
    assertEquals(Set.of(1, 2, 3), outstanding.keySet());
    end(1, Outcome.ACQUIRED);
    assertEquals(Set.of(2, 3), outstanding.keySet());
    end(2, Outcome.TAKEN_BY_ANOTHER);
    assertEquals(Set.of(3, 4), outstanding.keySet());
    // Maybe acquired, so it counts
    end(3, Outcome.OUTCOME_UNKNOWN);
    assertEquals(Set.of(4), outstanding.keySet());
    end(4, Outcome.CONFLICT);
    assertEquals(Set.of(5), outstanding.keySet());
    end(5, Outcome.ACQUIRED);
    assertEquals(true, round.result());
    assertEquals(List.of(1, 2, 3, 4, 5), tried);
  }

  @Test
  void stopsOnceTheExecutorIsFullOtherwise() {
    pages.add(List.of(1, 2, 3));
    Future<Boolean> round = run(1, 100);
    // Flows started here meanwhile took the rest
    full = true;
    end(1, Outcome.ACQUIRED);
    assertEquals(true, round.result());
    assertEquals(List.of(1), tried);
  }

  @Test
  void skippedCandidatesUseNeitherSlotNorCapacity() {
    pages.add(List.of(1, 2, 3, 4, 5));
    skipped.addAll(Set.of(1, 3));
    Future<Boolean> round = run(2, 2);
    assertEquals(Set.of(2, 4), outstanding.keySet());
    // Looked at only when its turn comes
    skipped.add(5);
    end(2, Outcome.FAILED);
    assertEquals(Set.of(4), outstanding.keySet());
    end(4, Outcome.ACQUIRED);
    assertEquals(false, round.result());
  }

  @Test
  void stoppingWaitsForTheOutstandingAndStartsNoMore() {
    pages.add(List.of(1, 2, 3, 4));
    pages.add(List.of(5));
    Future<Boolean> round = run(2, 100);
    stopped = true;
    end(1, Outcome.ACQUIRED);
    assertEquals(Set.of(2), outstanding.keySet());
    assertFalse(round.isComplete());
    end(2, Outcome.FAILED);
    assertEquals(false, round.result());
    assertEquals(1, pagesRead);
  }

  @Test
  void aLockGoneEndsTheRound() {
    pages.add(List.of(1, 2, 3, 4));
    Future<Boolean> round = run(2, 100);
    end(1, Outcome.LOCK_GONE);
    assertEquals(Set.of(2), outstanding.keySet());
    end(2, Outcome.LOCK_GONE);
    assertEquals(false, round.result());
    assertEquals(List.of(1, 2), tried);
  }

  @Test
  void aFailedReadIsTheRoundsFailureOnceItsAcquisitionsEnded() {
    RuntimeException failure = new RuntimeException("no database");
    pages.add(List.of(1));
    Future<Boolean> round = run(2, 100, () -> Future.failedFuture(failure));
    assertEquals(Set.of(1), outstanding.keySet());
    assertFalse(round.isComplete());
    end(1, Outcome.ACQUIRED);
    assertSame(failure, round.cause());
  }

  @Test
  void whateverIsThrownFailsTheRoundRatherThanLeavingItOpen() {
    for (Throwable thrown : List.of(new IllegalStateException("exception"), new AssertionError("error"))) {
      Future<Boolean> round =
          new AcquisitionWindow<Integer>(
                  1,
                  1,
                  () -> false,
                  () -> false,
                  () -> Future.succeededFuture(List.of(1).iterator()),
                  candidate -> {
                    if (thrown instanceof Error) {
                      throw (Error) thrown;
                    }
                    throw (RuntimeException) thrown;
                  })
              .run();
      assertSame(thrown, round.cause());
    }
  }

  @Test
  void acquisitionsEndingAtOnceDontOverflowTheStack() {
    AtomicInteger acquired = new AtomicInteger();
    Iterator<List<Integer>> many =
        List.of(IntStream.range(0, 200_000).boxed().collect(Collectors.toList())).iterator();
    Future<Boolean> round =
        new AcquisitionWindow<Integer>(
                1,
                Integer.MAX_VALUE,
                () -> false,
                () -> false,
                () -> many.hasNext() ? Future.succeededFuture(many.next().iterator()) : null,
                candidate -> {
                  acquired.incrementAndGet();
                  return Future.succeededFuture(Outcome.ACQUIRED);
                })
            .run();
    assertEquals(false, round.result());
    assertEquals(200_000, acquired.get());
  }

  /** Completions from several threads at once: whatever their order, the limit holds, and each is tried once. */
  @Test
  void theLimitHoldsWithCompletionsOnManyThreads() throws Exception {
    int limit = 4;
    ExecutorService threads = Executors.newFixedThreadPool(8);
    try {
      AtomicInteger now = new AtomicInteger();
      AtomicInteger peak = new AtomicInteger();
      AtomicInteger page = new AtomicInteger();
      Queue<Integer> seen = new ConcurrentLinkedQueue<>();
      Future<Boolean> round =
          new AcquisitionWindow<Integer>(
                  limit,
                  Integer.MAX_VALUE,
                  () -> false,
                  () -> false,
                  () -> {
                    int first = page.getAndIncrement() * 10;
                    if (first >= 20_000) {
                      return null;
                    }
                    Promise<Iterator<Integer>> read = Promise.promise();
                    threads.execute(() -> read.complete(IntStream.range(first, first + 10).iterator()));
                    return read.future();
                  },
                  candidate -> {
                    peak.accumulateAndGet(now.incrementAndGet(), Math::max);
                    seen.add(candidate);
                    Promise<Outcome> acquisition = Promise.promise();
                    threads.execute(
                        () -> {
                          now.decrementAndGet();
                          acquisition.complete(candidate % 3 == 0 ? Outcome.ACQUIRED : Outcome.TAKEN_BY_ANOTHER);
                        });
                    return acquisition.future();
                  })
              .run();
      assertEquals(false, round.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS));
      assertTrue(peak.get() <= limit, "outstanding at once: " + peak);
      assertEquals(IntStream.range(0, 20_000).boxed().collect(Collectors.toList()), new ArrayList<>(seen));
    } finally {
      threads.shutdownNow();
    }
  }

  private Future<Boolean> run(int limit, int capacity) {
    return run(limit, capacity, () -> null);
  }

  /** {@code afterPages}: what reading a page gives once {@link #pages} is used up. */
  private Future<Boolean> run(
      int limit, int capacity, Supplier<Future<Iterator<Integer>>> afterPages) {
    return new AcquisitionWindow<Integer>(
            limit,
            capacity,
            () -> stopped,
            () -> full,
            () -> {
              List<Integer> page = pages.poll();
              if (page == null) {
                return afterPages.get();
              }
              pagesRead++;
              return Future.succeededFuture(page.iterator());
            },
            candidate -> {
              if (skipped.contains(candidate)) {
                return null;
              }
              tried.add(candidate);
              Promise<Outcome> acquisition = Promise.promise();
              outstanding.put(candidate, acquisition);
              return acquisition.future();
            })
        .run();
  }

  private void end(int candidate, Outcome outcome) {
    Promise<Outcome> acquisition = outstanding.remove(candidate);
    assertTrue(acquisition != null, candidate + " isn't outstanding: " + outstanding.keySet());
    acquisition.complete(outcome);
  }
}
