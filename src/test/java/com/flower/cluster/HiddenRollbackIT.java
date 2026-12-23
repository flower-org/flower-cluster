package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLConnection;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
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
 * <p>Then the guard of flower-cluster's transactions ({@link Transactions#run}), against both: a hidden rollback
 * fails the transaction, and nothing of it commits.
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

  // ---------------- The guard of flower-cluster's transactions ----------------

  private static final String INSERT = "INSERT INTO " + INSERTED + " VALUES (?)";
  private static final String GUARD_RELEASE = "Q:RELEASE SAVEPOINT " + Transactions.GUARD;

  /** Updates the row to 2, then inserts 1: two statements, prepared and closed one after the other. */
  private static Future<Void> updateThenInsert(SqlConnection conn) {
    return conn.preparedQuery(UPDATE)
        .execute(Tuple.of(2))
        .compose(ignored -> conn.preparedQuery(INSERT).execute(Tuple.of(1)))
        .mapEmpty();
  }

  /** Undisturbed, both statements commit; the COMMIT comes right after the guard's release. */
  @Test
  void theGuardCommitsAnUndisturbedTransaction() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      Pool pool = onePool(proxied(direct, proxy));
      try {
        await(Transactions.run(pool, HiddenRollbackIT::updateThenInsert));
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      assertEquals("Q:BEGIN", commands.get(1), commands.toString());
      assertEquals("Q:SAVEPOINT " + Transactions.GUARD, commands.get(2), commands.toString());
      int release = commands.indexOf(GUARD_RELEASE);
      assertEquals(
          List.of(GUARD_RELEASE, "Q:COMMIT", "Q:SET autocommit = 1"),
          commands.subList(release, release + 3),
          "nothing between the release and the COMMIT: " + commands);
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * A rollback hidden after the first statement: the second runs in a transaction of its own, autocommit being off,
   * and the guard's release finds its savepoint gone. The transaction fails with {@link HiddenRollbackException},
   * and nothing of it commits: neither the update, rolled back unseen, nor the insert, rolled back by the guard.
   */
  @Test
  void theGuardFailsATransactionRolledBackUnseenAndCommitsNothingOfIt() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "UPDATE " + ROW);
      Pool pool = onePool(proxied(direct, proxy));
      try {
        ExecutionException e =
            assertThrows(
                ExecutionException.class, () -> await(Transactions.run(pool, HiddenRollbackIT::updateThenInsert)));
        assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
        applied.get(30, TimeUnit.SECONDS);
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      int release = commands.indexOf(GUARD_RELEASE);
      assertTrue(commands.indexOf("E:" + INSERT) < release, "the insert ran before the release: " + commands);
      List<String> after = commands.subList(release + 1, commands.size());
      assertTrue(after.contains("Q:ROLLBACK"), "rolled back after the release: " + commands);
      assertFalse(after.contains("Q:COMMIT"), "never committed: " + commands);
      assertEquals(
          "Q:SET autocommit = 1", after.get(after.size() - 1), "autocommit restored last: " + commands);
    }
    assertEquals(0, value(direct), "the update rolled back unseen");
    assertEquals(0, inserted(direct), "the insert after it rolled back by the guard: not committed on its own");
  }

  /**
   * A real swallowed conflict, on Galera: the transaction's update on member 2 is rolled back by a commit on member
   * 1, reported to its statement's close, then it inserts. The guard fails it, and commits nothing of it.
   */
  @Test
  void onGaleraTheGuardFailsATransactionWhoseConflictWasSwallowed() throws Exception {
    MySQLConnectOptions member2 = member2();
    awaitSeen(member2, 0, 0);
    Pool pool = onePool(member2);
    try {
      ExecutionException e =
          assertThrows(
              ExecutionException.class,
              () ->
                  await(Transactions.run(pool, conn -> swallowedConflictThenInsert(conn, member2))));
      assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
      assertAutocommit(pool);
    } finally {
      await(pool.close());
    }
    assertEquals(1, value(member2), "the winner's");
    assertEquals(0, inserted(member2), "nothing of the loser's committed");
  }

  /**
   * Updates the row to 2, with a statement kept open while member 1 commits a conflicting update, then closed:
   * the close swallows the conflict. Then inserts 1.
   */
  private static Future<Void> swallowedConflictThenInsert(SqlConnection conn, MySQLConnectOptions member2) {
    return conn.prepare(UPDATE)
        .compose(
            update ->
                update
                    .query()
                    .execute(Tuple.of(2))
                    .compose(ignored -> offEventLoop(() -> conflictingCommitOnMember1(member2)))
                    .compose(ignored -> update.close()))
        .compose(ignored -> conn.preparedQuery(INSERT).execute(Tuple.of(1)))
        .mapEmpty();
  }

  private static Future<Void> offEventLoop(Blocking work) {
    return Future.fromCompletionStage(
        CompletableFuture.runAsync(
            () -> {
              try {
                work.run();
              } catch (Exception e) {
                throw new CompletionException(e);
              }
            }));
  }

  private interface Blocking {
    void run() throws Exception;
  }

  /** The guarded transaction's commands, up to its connection's next use, {@link #assertAutocommit}'s query. */
  private static List<String> guardsCommands(FaultProxy proxy) {
    List<String> commands = proxy.forwardedFrom("SET autocommit = 0");
    int next = commands.indexOf("Q:" + AUTOCOMMIT);
    return next < 0 ? commands : commands.subList(0, next);
  }

  // ---------------- The guard's cleanup ----------------

  private static final String FAILURE = "the body's failure";

  /** Inserts 1, then fails. */
  private static Future<Void> insertThenFail(SqlConnection conn) {
    return conn.preparedQuery(INSERT)
        .execute(Tuple.of(1))
        .compose(ignored -> Future.failedFuture(new IllegalStateException(FAILURE)));
  }

  /**
   * The body fails, and the server rejects every ROLLBACK, its connection staying open: the guard never restores
   * autocommit, which would commit the insert outstanding, but discards the connection, and the server rolls it
   * back. The caller gets the body's failure; the pool's next connection is a new one, with autocommit.
   */
  @Test
  void aRollbackThatFailsDiscardsTheConnectionAndCommitsNothing() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("ROLLBACK");
      Pool pool = onePool(proxied(direct, proxy));
      try {
        long before = connectionId(pool);
        ExecutionException e =
            assertThrows(
                ExecutionException.class, () -> await(Transactions.run(pool, HiddenRollbackIT::insertThenFail)));
        assertEquals(FAILURE, e.getCause().getMessage());
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
      List<String> commands = guardsCommands(proxy);
      assertTrue(commands.contains("Q:" + FaultProxy.REJECTS + "ROLLBACK"), commands.toString());
      assertFalse(commands.contains("Q:SET autocommit = 1"), "autocommit never restored: " + commands);
    }
    assertEquals(0, inserted(direct), "the insert rolled back by the server, not committed by a restore");
  }

  /**
   * The transaction commits, and the server rejects restoring autocommit: the guard discards the connection, so the
   * pool never gives it out with autocommit off, and the caller gets the acknowledged COMMIT's success.
   */
  @Test
  void aRestoreThatFailsDiscardsTheConnectionAndKeepsTheCommit() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("SET autocommit = 1");
      Pool pool = onePool(proxied(direct, proxy));
      try {
        long before = connectionId(pool);
        await(Transactions.run(pool, HiddenRollbackIT::updateThenInsert));
        assertNotEquals(before, connectionId(pool), "the connection was discarded");
        assertAutocommit(pool);
      } finally {
        await(pool.close());
      }
    }
    assertEquals(2, value(direct));
    assertEquals(1, inserted(direct));
  }

  /**
   * As {@link #aRollbackThatFailsDiscardsTheConnectionAndCommitsNothing}, and the physical connection can't be closed
   * either: it fails closed. The connection never goes back to the pool, so the pool of one has none to give, and
   * restoring autocommit is never tried: the insert stays outstanding, uncommitted, until the connection closes.
   */
  @Test
  void aConnectionThatCantBeDiscardedStaysOutOfThePool() throws Exception {
    MySQLConnectOptions direct = member1();
    try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
      proxy.reject("ROLLBACK");
      Pool pool =
          MySQLBuilder.pool()
              .with(new PoolOptions().setMaxSize(1).setConnectionTimeout(2).setConnectionTimeoutUnit(TimeUnit.SECONDS))
              .connectingTo(proxied(direct, proxy))
              .using(Objects.requireNonNull(vertx))
              .build();
      try {
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () ->
                    await(
                        Transactions.run(
                            pool,
                            HiddenRollbackIT::insertThenFail,
                            conn -> Future.failedFuture(new IllegalStateException("can't close it")))));
        assertEquals(FAILURE, e.getCause().getMessage());
        assertThrows(ExecutionException.class, () -> await(pool.getConnection()), "none to give");
        assertEquals(0, inserted(direct), "outstanding, not committed");
      } finally {
        await(pool.close());
      }
      assertFalse(guardsCommands(proxy).contains("Q:SET autocommit = 1"), "autocommit never restored");
    }
    assertEquals(0, inserted(direct), "rolled back by the server once the connection closed");
  }

  private static long connectionId(Pool pool) throws Exception {
    return await(pool.query("SELECT CONNECTION_ID()").execute()).iterator().next().getLong(0);
  }

  private static final String AUTOCOMMIT = "SELECT @@autocommit";

  /** The pool's connection is back to autocommit. */
  private static void assertAutocommit(Pool pool) throws Exception {
    assertEquals(1, await(pool.query(AUTOCOMMIT).execute()).iterator().next().getInteger(0));
  }

  /** A pool of one connection: each use reuses the last one's. */
  private static Pool onePool(MySQLConnectOptions options) {
    return MySQLBuilder.pool()
        .with(new PoolOptions().setMaxSize(1))
        .connectingTo(options)
        .using(Objects.requireNonNull(vertx))
        .build();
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
