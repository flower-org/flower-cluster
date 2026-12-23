package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLConnection;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * How a transaction's rollback can go unreported, with Vert.x's MySQL client, and nothing of Flower's: the database
 * behaviour the cluster's transactions must guard against.
 *
 * <p>On Galera, a commit on one member rolls back a conflicting transaction open on another member, and that
 * member reports it to the client's next command, with error 1213. Reported to the COMMIT, it fails it. But
 * reported to a prepared statement's close, which has no reply, it's lost: the session is left outside any
 * transaction, the client's later statements each commit on their own, and its COMMIT succeeds, with nothing to
 * commit. Vert.x closes each prepared statement it doesn't cache right after running it.
 *
 * <p>The Galera tests need {@code FLOWER_GALERA_HOST_2}, as {@link ClusterExecutorIT}'s. The others check, on any
 * database, that {@link FaultProxy}'s {@link FaultProxy.Fault#HIDDEN_ROLLBACK} and {@link
 * FaultProxy.Fault#SILENT_ROLLBACK} do the same, so tests can reproduce it anywhere.
 *
 * <p>Uses {@link ClusterExecutorIT}'s environment, and two tables of its own, {@code cluster_it_hidden_row} and
 * {@code cluster_it_hidden_insert}.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class HiddenRollbackIT {
  private static final String ROW = "`cluster_it_hidden_row`";
  private static final String INSERTED = "`cluster_it_hidden_insert`";
  private static final String UPDATE = "UPDATE " + ROW + " SET v = ? WHERE id = 1";

  @Nullable private static Vertx vertx;
  @Nullable private static MySQLConnectOptions member1;

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    member1 = ClusterExecutorIT.connectOptions(host);
    SqlConnection conn = connect(member1);
    try {
      for (String table : new String[] {ROW, INSERTED}) {
        await(conn.query("DROP TABLE IF EXISTS " + table).execute());
      }
      await(conn.query("CREATE TABLE " + ROW + " (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB").execute());
      await(conn.query("CREATE TABLE " + INSERTED + " (id INT PRIMARY KEY) ENGINE=InnoDB").execute());
    } finally {
      await(conn.close());
    }
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (vertx != null) {
      await(vertx.close());
    }
  }

  /** The row at 0, nothing inserted. */
  @BeforeEach
  void reset() throws Exception {
    SqlConnection conn = connect(member1());
    try {
      await(conn.query("DELETE FROM " + INSERTED).execute());
      await(conn.query("REPLACE INTO " + ROW + " VALUES (1, 0)").execute());
    } finally {
      await(conn.close());
    }
  }

  // ---------------- Galera ----------------

  /** Control: a conflict reported to the COMMIT fails it, with 1213. */
  @Test
  void onGaleraAConflictReportedToTheCommitFailsIt() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      ExecutionException e = assertThrows(ExecutionException.class, () -> await(tx.commit()));
      assertConflict(e);
      await(update.close());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's");
  }

  /** The conflict reported to the statement's close is lost: the COMMIT succeeds, and nothing of it committed. */
  @Test
  void onGaleraAConflictSwallowedByAStatementCloseLetsTheCommitSucceed() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      await(tx.commit());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's: the loser's update didn't commit, though its COMMIT succeeded");
  }

  /**
   * After the conflict is swallowed, the transaction's next statement runs on its own, and commits at once: before
   * the COMMIT, which then succeeds. The transaction committed in part.
   */
  @Test
  void onGaleraAfterASwallowedConflictLaterStatementsCommitOnTheirOwn() throws Exception {
    MySQLConnectOptions member2 = member2();
    SqlConnection loser = connect(member2);
    try {
      awaitSeen(member2, 0, 0);
      Transaction tx = await(loser.begin());
      PreparedStatement update = await(loser.prepare(UPDATE));
      await(update.query().execute(Tuple.of(2)));

      conflictingCommitOnMember1(member2);
      await(update.close());
      await(loser.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
      assertEquals(1, inserted(member2), "committed already, before the COMMIT");
      await(tx.commit());
    } finally {
      await(loser.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(1, inserted(member2), "the loser's insert, committed without its update");
  }

  // ---------------- The proxy's faults, on any database ----------------

  /** As on Galera: after a hidden rollback, the next statement commits on its own, and the COMMIT succeeds. */
  @Test
  void theProxysHiddenRollbackLetsLaterStatementsCommitOnTheirOwn() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "UPDATE " + ROW);
      SqlConnection client = connect(proxied(direct, proxy));
      try {
        Transaction tx = await(client.begin());
        await(client.preparedQuery(UPDATE).execute(Tuple.of(2)));
        await(client.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
        applied.get(30, TimeUnit.SECONDS);
        assertEquals(1, inserted(direct), "committed already, before the COMMIT");
        await(tx.commit());
      } finally {
        await(client.close());
      }
    }
    assertEquals(0, value(direct), "the update rolled back, though the COMMIT succeeded");
    assertEquals(1, inserted(direct), "the insert, committed without the update");
  }

  /** A silent rollback: the COMMIT succeeds, and nothing of the transaction committed. */
  @Test
  void theProxysSilentRollbackLetsTheCommitSucceedWithNothingCommitted() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.SILENT_ROLLBACK, "UPDATE " + ROW);
      SqlConnection client = connect(proxied(direct, proxy));
      try {
        Transaction tx = await(client.begin());
        await(client.preparedQuery(UPDATE).execute(Tuple.of(2)));
        await(client.preparedQuery("INSERT INTO " + INSERTED + " VALUES (?)").execute(Tuple.of(1)));
        await(tx.commit());
        applied.get(30, TimeUnit.SECONDS);
      } finally {
        await(client.close());
      }
    }
    assertEquals(0, value(direct));
    assertEquals(0, inserted(direct));
  }

  // ---------------- Helpers ----------------

  /**
   * Commits a conflicting update of the row on member 1, and waits until member 2 has applied it: by then the
   * loser's transaction there has been rolled back.
   */
  private static void conflictingCommitOnMember1(MySQLConnectOptions member2) throws Exception {
    SqlConnection winner = connect(member1());
    try {
      Transaction tx = await(winner.begin());
      await(winner.preparedQuery(UPDATE).execute(Tuple.of(1)));
      await(tx.commit());
    } finally {
      await(winner.close());
    }
    awaitSeen(member2, 1, -1);
  }

  /** Waits until {@code member} reads the row at {@code value}, and {@code inserted} rows, unless negative. */
  private static void awaitSeen(MySQLConnectOptions member, int value, int inserted) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (value(member) != value || (inserted >= 0 && inserted(member) != inserted)) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("member " + member.getHost() + ":" + member.getPort() + " didn't catch up");
      }
      Thread.sleep(20);
    }
  }

  private static void assertConflict(ExecutionException e) {
    MySQLException error = assertInstanceOf(MySQLException.class, e.getCause(), String.valueOf(e.getCause()));
    assertEquals(1213, error.getErrorCode(), error.getMessage());
  }

  private static int value(MySQLConnectOptions member) throws Exception {
    return single(member, "SELECT v FROM " + ROW + " WHERE id = 1");
  }

  private static int inserted(MySQLConnectOptions member) throws Exception {
    return single(member, "SELECT COUNT(*) FROM " + INSERTED);
  }

  private static int single(MySQLConnectOptions member, String sql) throws Exception {
    SqlConnection conn = connect(member);
    try {
      return await(conn.query(sql).execute()).iterator().next().getInteger(0);
    } finally {
      await(conn.close());
    }
  }

  private static MySQLConnectOptions member1() {
    return Objects.requireNonNull(member1);
  }

  /** The second Galera member's options; skips the test unless {@code FLOWER_GALERA_HOST_2} is set. */
  private static MySQLConnectOptions member2() {
    String host2 = System.getenv("FLOWER_GALERA_HOST_2");
    assumeTrue(host2 != null, "FLOWER_GALERA_HOST_2 not set");
    String port2 = ClusterExecutorIT.env("FLOWER_GALERA_PORT_2", String.valueOf(member1().getPort()));
    return ClusterExecutorIT.connectOptions(host2).setPort(Integer.parseInt(port2));
  }

  private static MySQLConnectOptions proxied(MySQLConnectOptions direct, FaultProxy proxy) {
    return new MySQLConnectOptions(direct).setHost("127.0.0.1").setPort(proxy.port());
  }

  private static SqlConnection connect(MySQLConnectOptions options) throws Exception {
    return await(MySQLConnection.connect(Objects.requireNonNull(vertx), options));
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }
}
