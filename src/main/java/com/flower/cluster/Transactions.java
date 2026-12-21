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

/** flower-cluster's own transactions: pick-up, release, the sweep's read, and the Ephemra hooks' conversions. */
final class Transactions {
  private Transactions() {}

  /**
   * Runs {@code body} in a transaction of its own, and commits it. Fails with {@link CommitOutcomeUnknownException}
   * if the commit wasn't acknowledged; any other failure means nothing was committed.
   */
  static <T> Future<T> run(Pool pool, Function<SqlConnection, Future<T>> body) {
    try {
      return pool.getConnection()
          .compose(conn -> inTransaction(conn, body).eventually(() -> conn.close()));
    } catch (RuntimeException e) {
      return Future.failedFuture(e);
    }
  }

  private static <T> Future<T> inTransaction(SqlConnection conn, Function<SqlConnection, Future<T>> body) {
    return conn.begin()
        .compose(
            tx -> {
              Future<T> run;
              try {
                run = body.apply(conn);
              } catch (RuntimeException e) {
                run = Future.failedFuture(e);
              }
              return run.transform(
                  ran ->
                      ran.succeeded()
                          ? commit(tx, ran.result())
                          : rollback(tx).transform(ignored -> Future.<T>failedFuture(ran.cause())));
            });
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
