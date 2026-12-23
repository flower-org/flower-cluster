package com.flower.cluster;

import com.flower.persistence.mysql.CommitOutcomeUnknownException;
import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.TransactionRollbackException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/** flower-cluster's own transactions: pick-up, release, the sweep's read, and the Ephemra hooks' conversions. */
final class Transactions {
  private static final Logger LOGGER = Logger.getLogger(Transactions.class.getName());

  /** The guard's savepoint: set first in each transaction, released right before its COMMIT. */
  static final String GUARD = "flower_tx_guard";

  /** {@code ER_SP_DOES_NOT_EXIST}: the savepoint doesn't exist, as after the transaction rolled back. */
  static final int ER_SP_DOES_NOT_EXIST = 1305;

  private Transactions() {}

  /**
   * Runs {@code body} in a transaction of its own, and commits it. Fails with {@link CommitOutcomeUnknownException}
   * if the commit wasn't acknowledged; any other failure means nothing was committed.
   *
   * <p>Guarded against a rollback the database didn't report (see {@link HiddenRollbackException}): on Galera, a
   * conflicting commit on another member rolls the transaction back, and reports it to the next command, which may
   * be a prepared statement's close, whose reply there isn't. Then:
   *
   * <ul>
   *   <li>Autocommit is off for the transaction, so statements after such a rollback don't each commit on their own:
   *       they start a new transaction, which the guard rolls back.
   *   <li>A savepoint is set right after it begins, and released right before the COMMIT, both as plain queries: a
   *       rollback removes it, so its release fails, and the transaction fails with {@link HiddenRollbackException},
   *       nothing of it committed. Nothing is sent between the release and the COMMIT: a rollback after the release
   *       is reported to the COMMIT.
   *   <li>Autocommit is restored once the transaction has ended: after its COMMIT, or a ROLLBACK that succeeded,
   *       never with work outstanding, which restoring it would commit. A connection that can't be cleaned up so is
   *       discarded, never given back to the pool.
   * </ul>
   */
  static <T> Future<T> run(Pool pool, Function<SqlConnection, Future<T>> body) {
    return run(pool, body, PhysicalConnections::close);
  }

  /** {@link #run}, with {@code discard} closing a connection's physical connection, e.g. for tests. */
  static <T> Future<T> run(
      Pool pool, Function<SqlConnection, Future<T>> body, Function<SqlConnection, Future<Void>> discard) {
    try {
      return pool.getConnection().compose(conn -> guarded(conn, body, discard));
    } catch (RuntimeException e) {
      return Future.failedFuture(e);
    }
  }

  /**
   * Runs the guarded transaction, then cleans the session up, and gives the connection back to the pool only if
   * it's clean: the transaction ended, by its COMMIT or a ROLLBACK that succeeded, and autocommit restored.
   * Otherwise the connection is discarded: the server rolls back what's open. Restoring autocommit with work
   * outstanding would commit it, so it's never tried after a ROLLBACK that didn't succeed. The transaction's outcome
   * is kept either way: an acknowledged COMMIT stays a success.
   */
  private static <T> Future<T> guarded(
      SqlConnection conn,
      Function<SqlConnection, Future<T>> body,
      Function<SqlConnection, Future<Void>> discard) {
    return conn.query("SET autocommit = 0")
        .execute()
        .compose(ignored -> inTransaction(conn, body))
        .transform(
            done ->
                (done.succeeded() ? Future.<Void>succeededFuture() : confirmedRollback(conn))
                    .compose(ignored -> conn.query("SET autocommit = 1").execute())
                    .transform(
                        cleaned ->
                            (cleaned.succeeded()
                                    ? conn.close().recover(ignored -> Future.succeededFuture())
                                    : discard(conn, discard, cleaned.cause()))
                                .transform(
                                    ignored ->
                                        done.succeeded()
                                            ? Future.succeededFuture(done.result())
                                            : Future.<T>failedFuture(done.cause()))));
  }

  /** A ROLLBACK, whatever the session's state: none, the guarded one, or one begun after a hidden rollback. */
  private static Future<Void> confirmedRollback(SqlConnection conn) {
    try {
      return conn.query("ROLLBACK").execute().mapEmpty();
    } catch (RuntimeException e) {
      return Future.failedFuture(e);
    }
  }

  /**
   * Closes {@code conn}'s physical connection, so the pool can't reuse it, and the server rolls back what's open.
   * If that can't be confirmed, nothing else is tried: the connection stays out of the pool, never given back,
   * until it closes otherwise, e.g. by the idle timeout.
   */
  private static Future<Void> discard(
      SqlConnection conn, Function<SqlConnection, Future<Void>> discard, Throwable why) {
    LOGGER.log(Level.WARNING, "Couldn't clean this transaction's session up; discarding its connection", why);
    Future<Void> closed;
    try {
      closed = discard.apply(conn);
    } catch (RuntimeException e) {
      closed = Future.failedFuture(e);
    }
    return closed.transform(
        done -> {
          if (done.succeeded()) {
            // Its physical connection is closed, and the pool removes it. Not given back with close(): the pool
            // could hand it out before it's removed, closed
            return Future.succeededFuture();
          }
          LOGGER.log(
              Level.SEVERE,
              "Couldn't close the physical connection of a transaction not cleaned up: it stays out of the pool,"
                  + " its transaction open, until it closes otherwise, e.g. by the idle timeout",
              done.cause());
          return Future.succeededFuture();
        });
  }

  private static <T> Future<T> inTransaction(SqlConnection conn, Function<SqlConnection, Future<T>> body) {
    return conn.begin()
        .compose(
            tx ->
                conn.query("SAVEPOINT " + GUARD)
                    .execute()
                    .compose(
                        ignored -> {
                          try {
                            return body.apply(conn);
                          } catch (RuntimeException e) {
                            return Future.<T>failedFuture(e);
                          }
                        })
                    .transform(
                        ran ->
                            ran.succeeded()
                                ? releaseGuardAndCommit(conn, tx, ran.result())
                                : rollback(tx).transform(ignored -> Future.<T>failedFuture(ran.cause()))));
  }

  /** Releases the guard, then at once commits: nothing in between. */
  private static <T> Future<T> releaseGuardAndCommit(SqlConnection conn, Transaction tx, T value) {
    return conn.query("RELEASE SAVEPOINT " + GUARD)
        .execute()
        .transform(
            released -> {
              if (released.succeeded()) {
                return commit(tx, value);
              }
              Throwable error = unwrap(released.cause());
              Throwable failure = isSavepointGone(error) ? new HiddenRollbackException(error) : error;
              return rollback(tx).transform(ignored -> Future.<T>failedFuture(failure));
            });
  }

  private static boolean isSavepointGone(Throwable error) {
    return error instanceof MySQLException && ((MySQLException) error).getErrorCode() == ER_SP_DOES_NOT_EXIST;
  }

  private static <T> Future<T> commit(Transaction tx, T value) {
    return tx.commit()
        .transform(
            committed -> {
              if (committed.succeeded()) {
                return Future.succeededFuture(value);
              }
              Throwable error = unwrap(committed.cause());
              boolean knownRollback = error instanceof MySQLException || error instanceof TransactionRollbackException;
              return Future.failedFuture(knownRollback ? error : new CommitOutcomeUnknownException(error));
            });
  }

  private static Future<Void> rollback(Transaction tx) {
    try {
      return tx.rollback().recover(ignored -> Future.succeededFuture());
    } catch (RuntimeException e) {
      return Future.succeededFuture();
    }
  }


  static Throwable unwrap(Throwable error) {
    Throwable cause = error;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  static <T> CompletableFuture<T> toCompletable(Future<T> future) {
    CompletableFuture<T> result = new CompletableFuture<>();
    future.onComplete(
        done -> {
          if (done.succeeded()) {
            result.complete(done.result());
          } else {
            result.completeExceptionally(done.cause());
          }
        });
    return result;
  }
}
