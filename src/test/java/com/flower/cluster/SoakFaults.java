package com.flower.cluster;

import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

/**
 * The soak's acquisition faults (SOAK-01), aimed at fixed Flows: an executor's pool whose statements binding one of
 * the targets' {@code flow_key}s, which is also their F-Locker {@code resource_id}, are sent as a query of a table that
 * doesn't exist instead. The server refuses it, 1146, a real {@code MySQLException}, so the acquisition fails as it
 * would on a failing statement, and nothing of it commits.
 *
 * <ul>
 *   <li>{@link Mode#CHECKOUT}: every such statement. The target's acquisition fails at its first statement that
 *       names it, before anything is locked: F50 and F90.
 *   <li>{@link Mode#REFUSED_INSERTS}: only an {@code INSERT} naming it, the first acquisition's resource insert: the
 *       resource is refused as a SUBMITTED Flow's first acquisition creates it.
 * </ul>
 *
 * <p>Pick-up's candidate query, a {@code UNION}, is never faulted: its cursor may bind a target's key. A value is
 * taken as a key only at or above {@link #KEY_FLOOR}, so lock ids, generations and limits, all small, can't match: the
 * soak checks its targets' keys are above it.
 */
final class SoakFaults {
  /** What's faulted. */
  enum Mode {
    CHECKOUT,
    REFUSED_INSERTS
  }

  static final long KEY_FLOOR = 10_000;
  private static final String MISSING_TABLE = "SELECT 1 FROM soak_no_such_table";

  private record Armed(Mode mode, Set<Long> keys) {}

  @Nullable private volatile Armed armed;
  final AtomicLong injected = new AtomicLong();

  /** Faults {@code keys}' statements as {@code mode} has it, until {@link #heal}. */
  void arm(Mode mode, Set<Long> keys) {
    for (long key : keys) {
      if (key < KEY_FLOOR) {
        throw new IllegalArgumentException("target key " + key + " is below " + KEY_FLOOR);
      }
    }
    armed = new Armed(mode, Set.copyOf(keys));
  }

  void heal() {
    armed = null;
  }

  /** Whether {@code sql}, bound to {@code args}, is to fail now. */
  boolean faulted(String sql, @Nullable Tuple args) {
    Armed now = armed;
    if (now == null || args == null || sql.contains("UNION")) {
      return false;
    }
    if (now.mode == Mode.REFUSED_INSERTS && !sql.trim().regionMatches(true, 0, "INSERT", 0, 6)) {
      return false;
    }
    for (int i = 0; i < args.size(); i++) {
      Object value = args.getValue(i);
      if (value instanceof Number number && !(value instanceof Double) && !(value instanceof Float)) {
        long n = number.longValue();
        if (n >= KEY_FLOOR && now.keys.contains(n)) {
          return true;
        }
      }
    }
    return false;
  }

  /** {@code pool}, with its connections' statements faulted as armed. */
  Pool wrap(Pool pool) {
    return (Pool)
        Proxy.newProxyInstance(
            Pool.class.getClassLoader(),
            new Class<?>[] {Pool.class},
            (proxy, method, args) -> {
              Object result = invoke(pool, method, args);
              if (method.getName().equals("getConnection") && (args == null || args.length == 0)) {
                @SuppressWarnings("unchecked")
                Future<SqlConnection> connection = (Future<SqlConnection>) result;
                return connection.map(this::faulty);
              }
              return result;
            });
  }

  private SqlConnection faulty(SqlConnection conn) {
    return (SqlConnection)
        Proxy.newProxyInstance(
            SqlConnection.class.getClassLoader(),
            new Class<?>[] {SqlConnection.class},
            (proxy, method, args) -> {
              Object result = invoke(conn, method, args);
              if (method.getName().equals("preparedQuery")
                  && args != null
                  && args.length == 1
                  && args[0] instanceof String sql) {
                return faulty(conn, sql, (PreparedQuery<?>) result);
              }
              return result;
            });
  }

  private PreparedQuery<?> faulty(SqlConnection conn, String sql, PreparedQuery<?> query) {
    return (PreparedQuery<?>)
        Proxy.newProxyInstance(
            PreparedQuery.class.getClassLoader(),
            new Class<?>[] {PreparedQuery.class},
            (proxy, method, args) -> {
              if (method.getName().equals("execute")
                  && args != null
                  && args.length == 1
                  && args[0] instanceof Tuple tuple
                  && faulted(sql, tuple)) {
                injected.incrementAndGet();
                return conn.query(MISSING_TABLE).execute();
              }
              return invoke(query, method, args);
            });
  }

  private static Object invoke(Object target, Method method, @Nullable Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
