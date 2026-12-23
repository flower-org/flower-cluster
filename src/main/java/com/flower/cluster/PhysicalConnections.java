package com.flower.cluster;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.impl.Connection;
import io.vertx.sqlclient.impl.SocketConnectionBase;
import io.vertx.sqlclient.impl.SqlConnectionInternal;

/**
 * Closes the database connection underneath a pooled {@link SqlConnection}, so the pool can't reuse it. A copy of
 * Ephemra's, for {@link Transactions}' cleanup, until both use one shared implementation.
 *
 * <p>Uses Vert.x internals ({@code io.vertx.sqlclient.impl}): Vert.x has no public API to discard one pooled
 * connection, as {@link SqlConnection#close()} returns it to the pool. Written against Vert.x
 * 4.5.38: a pooled connection unwraps to the pool's {@code PooledConnection}, which unwraps to the physical {@link
 * SocketConnectionBase}. Its {@code close} rejects every command sent after it, so neither a late hook statement
 * nor a {@code COMMIT} can reach the server, and quits once the statement in flight, if any, completes. The server
 * then rolls the transaction back: a client that quits or disconnects never commits. The socket closes, and the
 * pool removes the connection.
 *
 * <p>Ending the session with {@code KILL CONNECTION} isn't an alternative: on Galera (MariaDB 11.4.5, Galera 4.23), a
 * session that kills itself commits its open transaction. A {@code KILL} from another connection must reach the same
 * member, which a proxy or load balancer doesn't guarantee. So if the connection can't be closed here, nothing else
 * is tried: the caller keeps it out of the pool until it closes otherwise, e.g. by the idle timeout.
 *
 * <p>Any Vert.x upgrade must re-run {@code MySqlEphemraStoreIT}'s timeout tests, and {@code HiddenRollbackIT}'s
 * cleanup tests, on MariaDB and on Galera.
 */
final class PhysicalConnections {
  private PhysicalConnections() {}

  /**
   * Starts closing {@code connection}'s physical connection; its {@code closeHandler} runs once it's closed. The
   * future completes then too, or fails if it couldn't be closed.
   *
   * @throws IllegalStateException if {@code connection} isn't a pooled connection over a physical one, as in Vert.x
   *     4.5.38; nothing was closed
   */
  static Future<Void> close(SqlConnection connection) {
    if (!(connection instanceof SqlConnectionInternal)) {
      throw unsupported("connection", connection);
    }
    SqlConnectionInternal handle = (SqlConnectionInternal) connection;
    Connection pooled = handle.unwrap();
    Connection physical = pooled.unwrap();
    if (physical == pooled || !(physical instanceof SocketConnectionBase)) {
      throw unsupported("physical connection", physical);
    }
    Promise<Void> closed = Promise.promise();
    physical.close(handle, closed);
    return closed.future();
  }

  private static IllegalStateException unsupported(String what, Object found) {
    return new IllegalStateException(
        "can't close the physical connection: unexpected " + what + " " + found.getClass().getName()
            + "; written against Vert.x 4.5.38's internals");
  }
}
