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
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Pick-up's paging, capacity and accounting, with its candidates tried in random order within a page. Without a
 * database: {@link FakeDatabase} answers the candidate query, and holds each acquisition at its connection's
 * checkout until the test fails it. No assertion depends on the order the shuffle gives.
 *
 * <p>That executors racing for the same Flows own each exclusively is the database's doing: {@code
 * ClusterExecutorIT.manyFlowsUnderContentionEachFinishOnce}.
 */
public class PickUpTest {
  private static final ClusterExecutor.Node NODE = new ClusterExecutor.Node("node", 7);
  private static final LocalDateTime DUE = LocalDateTime.of(2026, 1, 1, 0, 0);

  private final FakeDatabase database = new FakeDatabase();
  private final RecordingClusterObserver observer = new RecordingClusterObserver();
  private final List<ClusterExecutor> executors = new ArrayList<>();

  @AfterEach
  void shutDown() throws Exception {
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
    executor.pickUp(NODE);

    // Each page starts after the last row of the one before, as read, whatever order that one was tried in
    assertEquals(List.of("first", "after 4", "after 8"), database.pages);
    assertEquals(10, database.checkouts.size());
    assertRound(executor, 10, 10, false);
    assertTried(flowIds(1, 10));
  }

  @Test
  void pagingIsUnaffectedByTheShuffleRoundAfterRound() {
    database.candidates(30, i -> DUE.plusSeconds(i / 4));
    ClusterExecutor executor = executor(100, 7);
    for (int round = 1; round <= 50; round++) {
      database.pages.clear();
      executor.pickUp(NODE);
      assertEquals(List.of("first", "after 7", "after 14", "after 21", "after 28"), database.pages);
      database.failAcquisitions();
      assertEquals(round, executor.pickUpRounds());
      List<ClusterObserver.Acquisition> all = observer.of(ClusterObserver.Acquisition.class);
      List<String> tried =
          all.subList((round - 1) * 30, all.size()).stream()
              .map(ClusterObserver.Acquisition::flowId)
              .collect(Collectors.toList());
      assertEquals(30, tried.size());
      assertEquals(flowIds(1, 30), new HashSet<>(tried));
    }
  }

  @Test
  void aFullLastPageIsFollowedByAnEmptyOne() {
    database.candidates(8, i -> DUE);
    ClusterExecutor executor = executor(100, 4);
    executor.pickUp(NODE);

    assertEquals(List.of("first", "after 4", "after 8"), database.pages);
    assertRound(executor, 8, 8, false);
    assertTried(flowIds(1, 8));
  }

  @Test
  void noMoreThanTheCapacityIsTriedFromAPage() {
    database.candidates(10, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = executor(3, 10);
    executor.pickUp(NODE);

    assertEquals(3, executor.reservedFlows());
    assertEquals(List.of("first"), database.pages);
    assertRound(executor, 10, 3, true);
    assertEquals(3, tried().size());
    assertTrue(flowIds(1, 10).containsAll(tried()), tried().toString());
  }

  @Test
  void theCapacityLeftCarriesOverToTheNextPage() {
    database.candidates(20, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = executor(6, 4);
    executor.pickUp(NODE);

    assertEquals(6, executor.reservedFlows());
    assertEquals(List.of("first", "after 4"), database.pages);
    assertRound(executor, 8, 6, true);
    // The first page whole, and two of the second: due order holds between pages
    Set<String> tried = new HashSet<>(tried());
    assertEquals(6, tried.size());
    assertTrue(tried.containsAll(flowIds(1, 4)), tried.toString());
    assertTrue(flowIds(1, 8).containsAll(tried), tried.toString());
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
    executor.pickUp(NODE);

    // Of the second page's three left, two fit
    assertEquals(5, executor.reservedFlows());
    assertRound(executor, 8, 4, true);
    Set<String> tried = new HashSet<>(tried());
    assertEquals(4, tried.size());
    assertTrue(tried.containsAll(Set.of("flow-1", "flow-3")), tried.toString());
    assertTrue(Set.of("flow-1", "flow-3", "flow-6", "flow-7", "flow-8").containsAll(tried), tried.toString());
    executor.reservations().remove(reserved);
  }

  @Test
  void aPageOfOnlySkippedCandidatesDoesntHideTheNext() {
    database.candidates(3, i -> DUE);
    ClusterExecutor executor = executor(1, 2);
    executor.executionReserved("flow-1");
    executor.executionReserved("flow-2");
    executor.pickUp(NODE);

    assertEquals(List.of("first", "after 2"), database.pages);
    assertRound(executor, 3, 1, true);
    assertTried(Set.of("flow-3"));
  }

  @Test
  void noCandidates() {
    ClusterExecutor executor = executor(5, 4);
    executor.pickUp(NODE);

    assertEquals(List.of("first"), database.pages);
    assertRound(executor, 0, 0, false);
    assertTried(Set.of());
  }

  @Test
  void pagesOfOneKeepDueOrder() {
    database.candidates(3, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = executor(100, 1);
    executor.pickUp(NODE);

    assertEquals(List.of("first", "after 1", "after 2", "after 3"), database.pages);
    assertRound(executor, 3, 3, false);
    assertEquals(List.of("flow-1", "flow-2", "flow-3"), tried());
  }

  private ClusterExecutor executor(int maxRunning, int pageSize) {
    ClusterExecutor executor =
        ClusterExecutor.builder(database.pool, "unit")
            .flowTypes(ClusterItFlow.class)
            .drainTimeout(Duration.ofSeconds(5))
            .maxRunning(maxRunning)
            .pickUpPageSize(pageSize)
            .clusterObserver(observer)
            .build();
    executors.add(executor);
    return executor;
  }

  /** Ends the round's acquisitions, and checks what it reported: it completes only once they have. */
  private void assertRound(ClusterExecutor executor, int read, int reserved, boolean capacityFull) {
    if (reserved > 0) {
      assertEquals(0, executor.pickUpRounds(), "completed before its acquisitions");
    }
    database.failAcquisitions();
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
  private List<String> tried() {
    return observer.of(ClusterObserver.Acquisition.class).stream()
        .map(ClusterObserver.Acquisition::flowId)
        .collect(Collectors.toList());
  }

  /** Exactly {@code expected} were tried, each once. */
  private void assertTried(Set<String> expected) {
    assertEquals(expected.size(), tried().size(), tried().toString());
    assertEquals(expected, new HashSet<>(tried()));
  }

  private static Set<String> flowIds(int first, int last) {
    return IntStream.rangeClosed(first, last).mapToObj(key -> "flow-" + key).collect(Collectors.toSet());
  }

  private record Candidate(long key, LocalDateTime due) {}

  /** A pool answering pick-up's query from a list of candidates in due order, on the caller's thread. */
  private static final class FakeDatabase {
    private List<Candidate> candidates = List.of();
    /** The pages asked for: the first, or after which flow_key. */
    final List<String> pages = new ArrayList<>();
    /** The acquisitions waiting for a connection, in the order they were started. */
    final List<Promise<SqlConnection>> checkouts = new ArrayList<>();

    final Pool pool =
        fake(
            Pool.class,
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "preparedQuery":
                  return query();
                case "getConnection":
                  Promise<SqlConnection> checkout = Promise.promise();
                  checkouts.add(checkout);
                  return checkout.future();
                default:
                  throw new UnsupportedOperationException(method.toString());
              }
            });

    /** {@code count} candidates, flow-1 on, in order of their due times: {@code due} of 0 on, never decreasing. */
    void candidates(int count, Function<Integer, LocalDateTime> due) {
      candidates =
          IntStream.range(0, count).mapToObj(i -> new Candidate(i + 1, due.apply(i))).collect(Collectors.toList());
    }

    void failAcquisitions() {
      List<Promise<SqlConnection>> failing = new ArrayList<>(checkouts);
      checkouts.clear();
      failing.forEach(checkout -> checkout.fail("no connection"));
    }

    private Object query() {
      return fake(
          PreparedQuery.class,
          (proxy, method, args) -> {
            if (!method.getName().equals("execute") || args.length != 1) {
              throw new UnsupportedOperationException(method.toString());
            }
            return Future.succeededFuture(page((Tuple) args[0]));
          });
    }

    /** As the SQL's: (flowType, limit), or (flowType, due, due, flow_key, limit) for a page after another. */
    private RowSet<Row> page(Tuple args) {
      List<Candidate> after = candidates;
      if (args.size() == 2) {
        pages.add("first");
      } else {
        assertEquals(5, args.size());
        LocalDateTime due = args.getLocalDateTime(1);
        long key = args.getLong(3);
        assertEquals(due, args.getLocalDateTime(2));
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
            switch ((String) args[0]) {
              case "due":
                return candidate.due;
              case "flow_key":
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
