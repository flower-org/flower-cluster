package com.flower.cluster;

import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.annotation.Nullable;

/**
 * What one database server did, from its status counters and its {@code performance_schema}: a snapshot, and the
 * difference between two, broken down for the benchmark's report. Rates are over the time between the two snapshots,
 * which isn't the throughput window: heartbeats, sweeps and pick-up queries run before the Flows are due too.
 *
 * <ul>
 *   <li>Prepared executions, server-wide, from the {@code Com_stmt_execute} status counter: always available. And
 *       prepares, from {@code Com_stmt_prepare}: about as many without a statement cache, and few with a warm one.
 *   <li>Transactions, server-wide: every client's, autocommitted statements included, so Ephemra's heartbeats too;
 *       read-write and read-only. From {@code events_transactions_summary_global_by_event_name}.
 *   <li>Statements run in the benchmark's schema, by kind: each statement digest is labelled by what sends it (Ephemra,
 *       F-Locker, the store, the executor, the guard, the benchmark itself); one no label matches is reported with its
 *       text, so none goes uncounted. From {@code events_statements_summary_by_digest}. Some servers, MariaDB among
 *       them, don't digest prepared executions, which are most of what Flows send: the report then says so, and
 *       breaks down only plain queries. On Galera, a member's digests also count a BEGIN for each writeset it
 *       applies from another: its BEGINs aren't only its own clients', and summing members' statements counts
 *       replication twice.
 *   <li>Row operations on the benchmark's tables: fetches, inserts, updates and deletes, counted by the storage
 *       engine's handler, whatever protocol sent the statement: the measurement independent of the statements'. On
 *       Galera, they include the rows this member applied from the other's writesets, which aren't statements here.
 *       From {@code table_io_waits_summary_by_table}.
 * </ul>
 *
 * <p>Each {@code performance_schema} part is reported only if the instruments and consumers it needs were enabled at
 * both snapshots: otherwise it's unavailable, never a count of zero. {@link #enable} turns them on, until the server
 * restarts, as far as the benchmark's user may.
 */
final class BenchmarkDatabaseActivity {
  private static final long TIMEOUT_SECONDS = 60;

  /**
   * A statement kind: a label, whether it's sent as a prepared statement, and what its digest text, normalized,
   * matches.
   */
  record Kind(String label, boolean prepared, Predicate<String> matches) {}

  private final List<Kind> kinds;
  private final String tablePrefix;

  BenchmarkDatabaseActivity(ClusterTables tables, String tablePrefix) {
    this.tablePrefix = tablePrefix;
    List<Kind> all = new ArrayList<>();
    // Plain queries: the transactions' own, and the savepoints of the guard and of the store's hook
    all.add(plain("guard: SET autocommit", "SET autocommit"));
    all.add(plain("transactions: BEGIN", "BEGIN"));
    all.add(plain("transactions: BEGIN", "START TRANSACTION"));
    all.add(plain("transactions: COMMIT", "COMMIT"));
    all.add(plain("store hook: ROLLBACK TO SAVEPOINT", "ROLLBACK TO SAVEPOINT flower_store_hook"));
    all.add(plain("guard: ROLLBACK TO SAVEPOINT", "ROLLBACK TO SAVEPOINT flower_tx_guard"));
    all.add(plain("transactions: ROLLBACK TO SAVEPOINT, other", "ROLLBACK TO"));
    all.add(plain("transactions: ROLLBACK", "ROLLBACK"));
    all.add(plain("guard: SAVEPOINT", "SAVEPOINT flower_tx_guard"));
    all.add(plain("guard: RELEASE SAVEPOINT", "RELEASE SAVEPOINT flower_tx_guard"));
    all.add(plain("store hook: SAVEPOINT", "SAVEPOINT flower_store_hook"));
    all.add(plain("store hook: RELEASE SAVEPOINT", "RELEASE SAVEPOINT flower_store_hook"));
    all.add(plain("transactions: SAVEPOINT, other", "SAVEPOINT"));
    all.add(plain("transactions: RELEASE SAVEPOINT, other", "RELEASE SAVEPOINT"));
    // Ephemra
    all.add(prepared("Ephemra: heartbeats", tables, "UPDATE {ephemeral_node} SET heartbeat_version"));
    all.add(prepared("Ephemra: node fences", tables, "UPDATE {ephemeral_node} SET fence_count"));
    all.add(prepared("Ephemra: node inserts (joins)", tables, "INSERT INTO {ephemeral_node}"));
    all.add(prepared("Ephemra: node deletes", tables, "DELETE FROM {ephemeral_node}"));
    all.add(plain("Ephemra: membership reads", "SELECT n.ephemeral_node_id, n.owner_entity_id"));
    all.add(prepared("Ephemra: node locks for delete", tables, "SELECT n.ephemeral_node_id FROM {ephemeral_node}"));
    all.add(prepared("Ephemra: mark upserts", tables, "INSERT INTO {ephemeral_mark}"));
    all.add(prepared("Ephemra: mark deletes", tables, "DELETE FROM {ephemeral_mark}"));
    // F-Locker
    all.add(prepared("F-Locker: locks (reacquisitions, tried)", tables, "UPDATE {flocker_resource} SET lock_id = ?,"));
    all.add(prepared("F-Locker: unlocks (releases)", tables, "UPDATE {flocker_resource} SET lock_id = NULL"));
    all.add(prepared("F-Locker: resource fences", tables, "UPDATE {flocker_resource} SET fence_count"));
    all.add(prepared("F-Locker: hierarchy bumps", tables, "UPDATE {flocker_resource} SET hierarchy_version"));
    all.add(prepared("F-Locker: resource creates (first acquisitions, tried)", tables, "INSERT INTO {flocker_resource}"));
    all.add(prepared("F-Locker: resource deletes (finalizations)", tables, "DELETE FROM {flocker_resource}"));
    all.add(prepared("F-Locker: resource reads", tables, "SELECT resource_id, lock_id, ownership_generation"));
    all.add(prepared("F-Locker: resources of a lock", tables, "SELECT resource_id FROM {flocker_resource}"));
    all.add(prepared("F-Locker: edge reads", tables, "SELECT parent_resource_id, child_resource_id"));
    all.add(prepared("F-Locker: edge inserts", tables, "INSERT INTO {flocker_parenthood}"));
    all.add(prepared("F-Locker: edge deletes", tables, "DELETE FROM {flocker_parenthood}"));
    all.add(prepared("F-Locker: lock checks", tables, "SELECT lock_id FROM {flocker_lock}"));
    all.add(prepared("F-Locker: lock creates", tables, "INSERT INTO {flocker_lock}"));
    all.add(prepared("F-Locker: lock deletes", tables, "DELETE FROM {flocker_lock}"));
    // The store
    all.add(prepared("store: checkpoints (finalizations included)", tables, "UPDATE {flow} SET"));
    all.add(prepared("store: Flow submissions", tables, "INSERT INTO {flow}"));
    all.add(
        new Kind(
            "store: Flow rows read FOR UPDATE (acquisitions)",
            true,
            text -> text.startsWith(normalize("SELECT flow_id,")) && text.contains(normalize("FOR UPDATE"))));
    all.add(prepared("store: version reads before a write", tables, "SELECT flow_key, flow_type_name"));
    all.add(prepared("store: Flow reads", tables, "SELECT flow_id,"));
    // The executor
    all.add(prepared("executor: pick-up queries", tables, "SELECT f.flow_key, f.flow_id"));
    all.add(prepared("executor: sweeps of owned Flows", tables, "SELECT r.resource_id, r.ownership_generation"));
    all.add(prepared("executor: node inserts", tables, "INSERT INTO {executor_node}"));
    all.add(prepared("executor: node reads", tables, "SELECT lock_id FROM {executor_node}"));
    all.add(prepared("executor: node deletes", tables, "DELETE FROM {executor_node}"));
    // The benchmark's own: prepared or plain
    all.add(plain("benchmark: its own queries", "SELECT COUNT"));
    all.add(plain("benchmark: its own queries", "SELECT COALESCE"));
    all.add(plain("benchmark: its own queries", "SELECT @@"));
    all.add(plain("benchmark: its own queries", "SHOW"));
    all.add(new Kind("benchmark: its own queries", false, text -> text.contains("performance_schema")));
    this.kinds = List.copyOf(all);
  }

  /**
   * What a server did so far, when: parts it can't report are null, with why in {@link #missing}. Prepared
   * executions are {@code Com_stmt_execute}, and prepares {@code Com_stmt_prepare}, server-wide.
   */
  record Snapshot(
      long takenAtNanos,
      @Nullable Long preparedExecutions,
      @Nullable Long prepares,
      @Nullable long[] transactions,
      @Nullable Map<String, Digest> digests,
      @Nullable Map<String, long[]> rows,
      List<String> missing) {}

  /** A statement digest's text, and how many times it ran. */
  record Digest(String text, long count) {}

  /**
   * Turns on, until the server restarts, the instruments and consumers the snapshots need, as far as this user may.
   * Their overhead applies to every build measured on the server alike. Whether they're on is checked at each
   * snapshot.
   */
  static void enable(Pool member) {
    tryRun(
        member,
        "UPDATE performance_schema.setup_instruments SET ENABLED = 'YES' "
            + "WHERE NAME = 'transaction' OR NAME = 'wait/io/table/sql/handler'");
    tryRun(
        member,
        "UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' "
            + "WHERE NAME IN ('global_instrumentation', 'thread_instrumentation', 'statements_digest')");
  }

  Snapshot snapshot(Pool member) {
    long takenAt = System.nanoTime();
    List<String> missing = new ArrayList<>();
    Long prepared = null;
    Long prepares = null;
    try {
      Map<String, Long> status = new HashMap<>();
      for (Row row :
          rows(member, "SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_stmt_execute', 'Com_stmt_prepare')")) {
        status.put(
            String.valueOf(row.getValue(0)).toLowerCase(Locale.ROOT), Long.parseLong(String.valueOf(row.getValue(1))));
      }
      prepared = status.get("com_stmt_execute");
      prepares = status.get("com_stmt_prepare");
      if (prepared == null) {
        missing.add("prepared executions: no Com_stmt_execute");
      }
      if (prepares == null) {
        missing.add("statements prepared: no Com_stmt_prepare");
      }
    } catch (Exception e) {
      missing.add("prepared executions, and statements prepared: " + e.getMessage());
    }

    Long on = scalar(member, "SELECT @@performance_schema");
    if (on == null || on == 0) {
      missing.add("transactions, statements and rows: performance_schema is off");
      return new Snapshot(takenAt, prepared, prepares, null, null, null, missing);
    }
    Map<String, Boolean> enabled = new HashMap<>();
    try {
      for (Row row :
          rows(
              member,
              "SELECT NAME, ENABLED FROM performance_schema.setup_consumers WHERE NAME IN "
                  + "('global_instrumentation', 'thread_instrumentation', 'statements_digest') "
                  + "UNION ALL SELECT NAME, ENABLED FROM performance_schema.setup_instruments "
                  + "WHERE NAME IN ('transaction', 'wait/io/table/sql/handler')")) {
        enabled.put(String.valueOf(row.getValue(0)), "YES".equals(String.valueOf(row.getValue(1))));
      }
    } catch (Exception e) {
      missing.add("transactions, statements and rows: their setup unreadable: " + e.getMessage());
      return new Snapshot(takenAt, prepared, prepares, null, null, null, missing);
    }

    long[] transactions = null;
    List<String> off = off(enabled, "global_instrumentation", "thread_instrumentation", "transaction");
    if (!off.isEmpty()) {
      missing.add("transactions: disabled " + off);
    } else {
      try {
        List<Row> rows =
            rows(
                member,
                "SELECT COUNT_STAR, COUNT_READ_WRITE, COUNT_READ_ONLY "
                    + "FROM performance_schema.events_transactions_summary_global_by_event_name "
                    + "WHERE EVENT_NAME = 'transaction'");
        if (rows.isEmpty()) {
          missing.add("transactions: no summary");
        } else {
          Row row = rows.get(0);
          transactions = new long[] {number(row, 0), number(row, 1), number(row, 2)};
        }
      } catch (Exception e) {
        missing.add("transactions: " + e.getMessage());
      }
    }

    Map<String, Digest> digests = null;
    off = off(enabled, "global_instrumentation", "thread_instrumentation", "statements_digest");
    if (!off.isEmpty()) {
      missing.add("statements: disabled " + off);
    } else {
      try {
        Map<String, Digest> read = new HashMap<>();
        for (Row row :
            rows(
                member,
                "SELECT DIGEST, DIGEST_TEXT, COUNT_STAR "
                    + "FROM performance_schema.events_statements_summary_by_digest "
                    + "WHERE SCHEMA_NAME = DATABASE()")) {
          Object digest = row.getValue(0);
          Object text = row.getValue(1);
          read.put(
              digest == null ? "" : digest.toString(),
              new Digest(text == null ? "(digest table full)" : text.toString(), number(row, 2)));
        }
        digests = read;
      } catch (Exception e) {
        missing.add("statements: " + e.getMessage());
      }
    }

    Map<String, long[]> rowOps = null;
    off = off(enabled, "global_instrumentation", "wait/io/table/sql/handler");
    if (!off.isEmpty()) {
      missing.add("rows: disabled " + off);
    } else {
      try {
        Map<String, long[]> read = new LinkedHashMap<>();
        for (Row row :
            rows(
                member,
                "SELECT OBJECT_NAME, COUNT_FETCH, COUNT_INSERT, COUNT_UPDATE, COUNT_DELETE "
                    + "FROM performance_schema.table_io_waits_summary_by_table "
                    + "WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME LIKE '"
                    + tablePrefix.replace("_", "\\_")
                    + "%' ORDER BY OBJECT_NAME")) {
          read.put(
              String.valueOf(row.getValue(0)),
              new long[] {number(row, 1), number(row, 2), number(row, 3), number(row, 4)});
        }
        rowOps = read;
      } catch (Exception e) {
        missing.add("rows: " + e.getMessage());
      }
    }
    return new Snapshot(takenAt, prepared, prepares, transactions, digests, rowOps, missing);
  }

  /** The report's lines for what happened between {@code before} and {@code after}. */
  List<String> report(Snapshot before, Snapshot after) {
    double seconds = Math.max(1, (after.takenAtNanos() - before.takenAtNanos()) / 1_000_000) / 1000.0;
    List<String> lines = new ArrayList<>();
    lines.add(format("database activity, over %.2f s between its snapshots:", seconds));
    // A part missing at either snapshot is missing: the first's reasons, then the second's new ones
    List<String> missing = new ArrayList<>(before.missing());
    for (String reason : after.missing()) {
      if (!missing.contains(reason)) {
        missing.add(reason);
      }
    }
    for (String reason : missing) {
      lines.add("unavailable: " + reason);
    }

    Long pb = before.preparedExecutions();
    Long pa = after.preparedExecutions();
    long preparedRan = -1;
    if (pb != null && pa != null) {
      preparedRan = pa - pb;
      lines.add(
          format("prepared executions, server-wide: %.1f/s (%d)", preparedRan / seconds, preparedRan));
    }
    Long sb = before.prepares();
    Long sa = after.prepares();
    if (sb != null && sa != null) {
      long sent = sa - sb;
      lines.add(
          format(
              "statements prepared, server-wide: %.1f/s (%d)%s",
              sent / seconds,
              sent,
              preparedRan > 0 ? format(", %.1f%% of the executions", 100.0 * sent / preparedRan) : ""));
    }

    long[] tb = before.transactions();
    long[] ta = after.transactions();
    if (tb != null && ta != null) {
      long all = ta[0] - tb[0];
      lines.add(
          format(
              "transactions, server-wide: %.1f/s (%d): %d read-write, %d read-only",
              all / seconds, all, ta[1] - tb[1], ta[2] - tb[2]));
    }

    Map<String, Digest> db = before.digests();
    Map<String, Digest> da = after.digests();
    if (db != null && da != null) {
      statements(db, da, seconds, preparedRan, lines);
    }

    Map<String, long[]> rb = before.rows();
    Map<String, long[]> ra = after.rows();
    if (rb != null && ra != null) {
      lines.add("rows, by table, whatever sent the statements: fetched, inserted, updated, deleted");
      for (Map.Entry<String, long[]> entry : ra.entrySet()) {
        long[] was = rb.getOrDefault(entry.getKey(), new long[4]);
        long[] now = entry.getValue();
        lines.add(
            format(
                "  %-40s %10d %8d %8d %8d",
                entry.getKey(), now[0] - was[0], now[1] - was[1], now[2] - was[2], now[3] - was[3]));
      }
    }
    return lines;
  }

  private void statements(
      Map<String, Digest> before, Map<String, Digest> after, double seconds, long preparedRan, List<String> lines) {
    Map<String, Long> byKind = new LinkedHashMap<>();
    Map<String, Boolean> preparedKind = new HashMap<>();
    for (Kind kind : kinds) {
      byKind.putIfAbsent(kind.label(), 0L);
      preparedKind.putIfAbsent(kind.label(), kind.prepared());
    }
    Map<String, Long> unlabelled = new HashMap<>();
    long statements = 0;
    long ofPreparedKinds = 0;
    for (Map.Entry<String, Digest> entry : after.entrySet()) {
      Digest was = before.get(entry.getKey());
      long ran = entry.getValue().count() - (was == null ? 0 : was.count());
      if (ran <= 0) {
        continue;
      }
      statements += ran;
      String text = entry.getValue().text();
      Kind kind = kindOf(text);
      if (kind == null) {
        unlabelled.merge(text, ran, Long::sum);
      } else {
        byKind.merge(kind.label(), ran, Long::sum);
        if (kind.prepared()) {
          ofPreparedKinds += ran;
        }
      }
    }
    // Flows' statements are prepared: none digested, while prepared ones ran, is a server that doesn't digest them
    boolean preparedLeftOut = ofPreparedKinds == 0 && preparedRan > 0;
    if (preparedLeftOut) {
      lines.add(
          format(
              "statements in the benchmark's schema, PLAIN QUERIES ONLY: %.1f/s (%d). This server doesn't digest"
                  + " prepared executions, %d server-wide: heartbeats, acquisitions, checkpoints, fences and"
                  + " finalizations are left out here; see rows, by table",
              statements / seconds,
              statements,
              preparedRan));
    } else {
      lines.add(
          format(
              "statements in the benchmark's schema, prepared executions included: %.1f/s (%d)",
              statements / seconds,
              statements));
    }
    for (Map.Entry<String, Long> entry : byKind.entrySet()) {
      if (entry.getValue() > 0 || (!preparedLeftOut && Boolean.TRUE.equals(preparedKind.get(entry.getKey()))
          && isFlowWork(entry.getKey()))) {
        lines.add(format("  %-48s %9d  %8.1f/s", entry.getKey(), entry.getValue(), entry.getValue() / seconds));
      }
    }
    unlabelled.entrySet().stream()
        .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
        .forEach(
            entry ->
                lines.add(
                    format(
                        "  other: %s  %d  %.1f/s",
                        abbreviate(entry.getKey()), entry.getValue(), entry.getValue() / seconds)));
  }

  /** Kinds every run has, shown even at zero when prepared executions are digested: a zero there is news. */
  private static boolean isFlowWork(String label) {
    return label.startsWith("Ephemra: heartbeats")
        || label.startsWith("F-Locker: resource creates")
        || label.startsWith("F-Locker: resource deletes")
        || label.startsWith("store: checkpoints");
  }

  /** Of {@code names}, those not enabled: {@code enabled} has no row for, or says NO. */
  private static List<String> off(Map<String, Boolean> enabled, String... names) {
    List<String> off = new ArrayList<>();
    for (String name : names) {
      if (!Boolean.TRUE.equals(enabled.get(name))) {
        off.add(name);
      }
    }
    return off;
  }

  @Nullable
  private Kind kindOf(String digestText) {
    String text = normalize(digestText);
    for (Kind kind : kinds) {
      if (kind.matches().test(text)) {
        return kind;
      }
    }
    return null;
  }

  /**
   * Digest text, and the statements matched against it, compared without case, backticks or whitespace: servers
   * format digests differently. Literals are {@code ?} in a digest, so a statement is matched up to its first.
   */
  private static String normalize(String sql) {
    return sql.toLowerCase(Locale.ROOT).replace("`", "").replaceAll("\\s+", "");
  }

  private static Kind plain(String label, String prefix) {
    String normalized = normalize(prefix);
    return new Kind(label, false, text -> text.startsWith(normalized));
  }

  private static Kind prepared(String label, ClusterTables tables, String template) {
    String normalized =
        normalize(
            tables.render(
                template
                    .replace("{ephemeral_mark}", ClusterTables.quote(tables.ephemra().mark()))
                    .replace("{flocker_parenthood}", ClusterTables.quote(tables.flocker().parenthood()))));
    return new Kind(label, true, text -> text.startsWith(normalized));
  }

  private static String abbreviate(String text) {
    String flat = text.replaceAll("\\s+", " ");
    return flat.length() <= 100 ? flat : flat.substring(0, 97) + "...";
  }

  private static String format(String format, Object... args) {
    return String.format(Locale.ROOT, format, args);
  }

  private static long number(Row row, int column) {
    Object value = row.getValue(column);
    return value == null ? 0 : ((Number) value).longValue();
  }

  @Nullable
  private static Long scalar(Pool member, String sql) {
    try {
      List<Row> rows = rows(member, sql);
      return rows.isEmpty() ? null : number(rows.get(0), 0);
    } catch (Exception e) {
      return null;
    }
  }

  private static List<Row> rows(Pool member, String sql) throws Exception {
    List<Row> rows = new ArrayList<>();
    for (Row row : await(member.query(sql).execute())) {
      rows.add(row);
    }
    return rows;
  }

  private static void tryRun(Pool member, String sql) {
    try {
      await(member.query(sql).execute());
    } catch (Exception e) {
      // Not allowed, or not this server's: each snapshot checks what's enabled
    }
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }
}
