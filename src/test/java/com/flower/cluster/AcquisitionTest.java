package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flocker.mysql.LockNotFoundException;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.StoredFlow;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The statements of a pick-up's acquisition that doesn't get its Flow, what it's reported as, and its reservation,
 * without a database: a pool with one candidate, answering each statement as told. Acquisitions that commit, and
 * competing ones, are {@code ClusterExecutorIT}'s.
 */
public class AcquisitionTest {
  private static final String TRY_LOCK = "UPDATE `flocker_resource` SET lock_id = ?,";
  private static final String CREATE_LOCKED = "INSERT INTO `flocker_resource` (resource_id, lock_id,";
  private static final String FLOW_ROW = "SELECT flow_id,";

  private final List<String> statements = new ArrayList<>();
  private final RecordingClusterObserver observer = new RecordingClusterObserver();
  private final RecordingObserver transactions = new RecordingObserver();
  private boolean lockExists = true;
  private boolean free = true;
  /** Whether the candidate has a resource: not if it was never acquired. */
  private boolean hasResource = true;
  /** The Flow's row, read once it's locked; null if it's gone. */
  @Nullable private Row flowRow;
  private boolean inTransaction;

  private final ClusterExecutor executor =
      ClusterExecutor.builder(pool(), "unit")
          .flowTypes(ClusterItFlow.class)
          .drainTimeout(Duration.ofSeconds(5))
          .clusterObserver(observer)
          .transactionObserver(transactions)
          .build();

  @AfterEach
  void shutDown() throws Exception {
    executor.shutdown().get(30, TimeUnit.SECONDS);
  }

  /** The Flow is held, or gone: nothing is read after the UPDATE, and nothing committed. */
  @Test
  void aFlowTakenByAnotherCostsOneStatementAndARollback() {
    free = false;
    ClusterObserver.Acquisition lost = acquire();

    assertEquals(
        List.of(
            "SET autocommit = 0",
            "BEGIN",
            "SAVEPOINT flower_tx_guard",
            TRY_LOCK,
            "ROLLBACK",
            "SET autocommit = 1"),
        withoutConfirmedRollback());
    assertEquals(ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER, lost.outcome());
    // Expected under contention, so cheap
    assertEquals(0, assertNotNullFailure(lost).getStackTrace().length);
    assertRolledBack();
  }

  @Test
  void aLockGoneIsFoundByTheClaim() {
    lockExists = false;
    ClusterObserver.Acquisition refused = acquire();

    assertEquals(List.of(TRY_LOCK), body());
    assertEquals(ClusterObserver.Acquisition.Outcome.LOCK_GONE, refused.outcome());
    assertInstanceOf(LockNotFoundException.class, refused.failure());
    assertRolledBack();
  }

  /** Its lock gone too, but the Flow is held: only the loss is found, not the missing lock. */
  @Test
  void aFlowTakenByAnotherHidesThatTheLockIsGone() {
    lockExists = false;
    free = false;
    assertEquals(ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER, acquire().outcome());
    assertRolledBack();
  }

  /** Locked, but its Flow's row is gone: the lock is rolled back with it. The most an acquisition's body runs. */
  @Test
  void aFlowLockedButNotRunningIsRolledBack() {
    ClusterObserver.Acquisition refused = acquire();

    assertEquals(List.of(TRY_LOCK, FLOW_ROW), body());
    assertEquals(ClusterObserver.Acquisition.Outcome.NOT_RUNNING, refused.outcome());
    assertRolledBack();
  }

  /** A submitted Flow's first acquisition that finds its resource created: another executor was first. */
  @Test
  void aFirstAcquisitionTakenByAnotherCostsOneStatementAndARollback() {
    hasResource = false;
    free = false;
    ClusterObserver.Acquisition lost = acquire();

    assertEquals(List.of(CREATE_LOCKED), body());
    assertEquals(ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER, lost.outcome());
    assertEquals(0, assertNotNullFailure(lost).getStackTrace().length);
    assertRolledBack();
  }

  @Test
  void aFirstAcquisitionWithItsLockGoneCreatesNothing() {
    hasResource = false;
    lockExists = false;
    assertEquals(ClusterObserver.Acquisition.Outcome.LOCK_GONE, acquire().outcome());
    assertEquals(List.of(CREATE_LOCKED), body());
    assertRolledBack();
  }

  /** Read as submitted, but it ran and finished since, which deleted its resource: the new one is rolled back. */
  @Test
  void aFirstAcquisitionOfAFinishedFlowIsRolledBack() {
    hasResource = false;
    flowRow = flowRow("FINISHED", "AFTER_FLOW");
    assertEquals(ClusterObserver.Acquisition.Outcome.NOT_RUNNING, acquire().outcome());
    assertEquals(List.of(CREATE_LOCKED, FLOW_ROW), body());
    assertRolledBack();
  }

  /** It ran, so its resource should exist: a failure, told apart, and never a new resource. */
  @Test
  void aCheckpointedFlowsMissingResourceIsntCreated() {
    hasResource = false;
    flowRow = flowRow("RUNNING", "BEFORE_STEP");
    ClusterObserver.Acquisition refused = acquire();
    assertEquals(ClusterObserver.Acquisition.Outcome.FAILED, refused.outcome());
    assertTrue(String.valueOf(refused.failure()).contains("resource is missing"), String.valueOf(refused.failure()));
    assertEquals(List.of(CREATE_LOCKED, FLOW_ROW), body());
    assertRolledBack();
  }

  /** What may be run once locked, by whether its resource was just created. */
  @Test
  void whichFlowsCanBeAcquired() {
    StoredFlow submitted = StoredFlow.submitted("f", "T", 1, null, new byte[0]);
    StoredFlow running = StoredFlow.saved("f", "T", 2, Checkpoint.BEFORE_FLOW, null, new byte[0]);
    assertEquals(submitted, ClusterExecutor.acquirable(submitted, "f", true).result());
    // Released before its first save: it has its resource, and never ran
    assertEquals(submitted, ClusterExecutor.acquirable(submitted, "f", false).result());
    assertEquals(running, ClusterExecutor.acquirable(running, "f", false).result());
    assertTrue(ClusterExecutor.acquirable(running, "f", true).failed());
    for (boolean first : new boolean[] {true, false}) {
      assertTrue(ClusterExecutor.acquirable(StoredFlow.failed("f", "T", 2, "e"), "f", first).failed());
      assertTrue(ClusterExecutor.acquirable(submitted, "g", first).failed());
      assertTrue(ClusterExecutor.acquirable(null, "f", first).failed());
    }
  }

  private ClusterObserver.Acquisition acquire() {
    executor.pickUp(() -> new ClusterExecutor.Node("node", 7));
    assertEquals(1, executor.pickUpRounds());
    List<ClusterObserver.Acquisition> acquisitions = observer.of(ClusterObserver.Acquisition.class);
    assertEquals(1, acquisitions.size());
    assertEquals("flow-1", acquisitions.get(0).flowId());
    return acquisitions.get(0);
  }

  private static Throwable assertNotNullFailure(ClusterObserver.Acquisition acquisition) {
    assertNotNull(acquisition.failure());
    return acquisition.failure();
  }

  /** Rolled back, its connection returned, and its reservation removed: the next round may try the Flow again. */
  private void assertRolledBack() {
    assertEquals(0, executor.reservedFlows());
    assertEquals(0, executor.acquisitions());
    assertEquals(List.of(ClusterExecutor.OP_ACQUIRE), transactions.operations());
    TransactionEvent event = transactions.events().get(0);
    assertEquals(TransactionEvent.Outcome.ROLLED_BACK, event.outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection());
  }

  /** The statements between the guard's savepoint and the first ROLLBACK. */
  private List<String> body() {
    return statements.subList(statements.indexOf("SAVEPOINT flower_tx_guard") + 1, statements.indexOf("ROLLBACK"));
  }

  /**
   * The statements, a second ROLLBACK in a row as one: the guard before FIX-11 sent one confirming Vert.x's, the
   * baseline still does.
   */
  private List<String> withoutConfirmedRollback() {
    List<String> once = new ArrayList<>();
    for (String statement : statements) {
      if (!statement.equals("ROLLBACK") || !once.contains("ROLLBACK")) {
        once.add(statement);
      }
    }
    return once;
  }

  private Pool pool() {
    return fake(
        Pool.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "preparedQuery":
              return reply(PreparedQuery.class, List.of(candidate()), 0);
            case "getConnection":
              return Future.succeededFuture(connection());
            default:
              return unexpected(proxy, method, args);
          }
        });
  }

  private SqlConnection connection() {
    Transaction transaction =
        fake(
            Transaction.class,
            (proxy, method, args) -> {
              if (!method.getName().equals("rollback")) {
                return unexpected(proxy, method, args);
              }
              statements.add("ROLLBACK");
              inTransaction = false;
              return Future.succeededFuture();
            });
    return fake(
        SqlConnection.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "query":
              // The guard's queries hold several statements (FIX-11): each recorded on its own
              for (String part : ((String) args[0]).split(";")) {
                String statement = part.strip();
                statements.add(statement);
                if (statement.equals("BEGIN")) {
                  inTransaction = true;
                } else if (statement.equals("COMMIT") || statement.equals("ROLLBACK")) {
                  inTransaction = false;
                }
              }
              return reply(Query.class, List.of(), 0);
            case "preparedQuery":
              return prepared((String) args[0]);
            case "begin":
              statements.add("BEGIN");
              inTransaction = true;
              return Future.succeededFuture(transaction);
            case "transaction":
              return inTransaction ? transaction : null;
            case "close":
              return Future.succeededFuture();
            default:
              return unexpected(proxy, method, args);
          }
        });
  }

  private Object prepared(String sql) {
    for (String known : List.of(TRY_LOCK, CREATE_LOCKED, FLOW_ROW)) {
      if (sql.startsWith(known)) {
        statements.add(known);
        if (known.equals(CREATE_LOCKED) && !free) {
          MySQLException duplicate = new MySQLException("duplicate", 1062, "23000");
          return fake(PreparedQuery.class, (proxy, method, args) -> Future.failedFuture(duplicate));
        }
        if (!known.equals(FLOW_ROW) && free && !lockExists) {
          MySQLException missing = new MySQLException("a foreign key constraint fails", 1452, "23000");
          return fake(PreparedQuery.class, (proxy, method, args) -> Future.failedFuture(missing));
        }
        Row stored = flowRow;
        return reply(
            PreparedQuery.class,
            known.equals(FLOW_ROW) && stored != null ? List.of(stored) : List.of(),
            known.equals(TRY_LOCK) && free ? 1 : 0);
      }
    }
    throw new AssertionError("unexpected statement: " + sql);
  }

  /** A query whose reply has {@code rows}, and an update count, with a generation of 1. */
  private static <T> T reply(Class<T> query, List<Row> rows, int updated) {
    RowSet<?> result =
        fake(
            RowSet.class,
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "size":
                  return rows.size();
                case "rowCount":
                  return updated;
                case "property":
                  return 1L;
                case "iterator":
                  Iterator<Row> iterator = rows.iterator();
                  return fake(
                      RowIterator.class,
                      (p, m, a) -> m.getName().equals("hasNext") ? (Object) iterator.hasNext() : iterator.next());
                default:
                  return unexpected(proxy, method, args);
              }
            });
    return fake(query, (proxy, method, args) -> Future.succeededFuture(result));
  }

  private static Row flowRow(String status, String at) {
    return fake(
        Row.class,
        (proxy, method, args) -> {
          switch ((String) args[0]) {
            case "flow_id":
              return "flow-1";
            case "flow_type_name":
              return "ClusterIT_TwoStep";
            case "status":
              return status;
            case "version":
              return 2L;
            case "at":
              return at;
            case "execute_at":
            case "failure":
              return null;
            case "checkpoint":
              return Buffer.buffer();
            default:
              return unexpected(proxy, method, args);
          }
        });
  }

  private Row candidate() {
    return fake(
        Row.class,
        (proxy, method, args) -> {
          switch (args[0].toString()) {
            case "due":
              return LocalDateTime.of(2026, 1, 1, 0, 0);
            case "flow_key":
              return 1L;
            case "flow_id":
              return "flow-1";
            case "3": // resource_id
              return hasResource ? 1L : null;
            default:
              return unexpected(proxy, method, args);
          }
        });
  }

  private static Object unexpected(Object proxy, Method method, Object[] args) {
    throw new UnsupportedOperationException(method.toString());
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
