package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.mysql.transactions.TestDatabases;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Not a test: how many of a Flow's transactions the database, its client and this host can do a second, without the
 * Flower executor. Read next to {@link ClusterBenchmarkIT}, whose transactions it sends: see docs/benchmark-raw.md
 * for how to run it, its settings, and how to read it. Runs only with {@code FLOWER_MYSQL_HOST} and {@code
 * FLOWER_RAW_BENCHMARK} set.
 *
 * <p>Drops and creates tables in a schema of its own, {@code FLOWER_RAW_DATABASE}, and refuses one that holds
 * anything else.
 */
@Timeout(value = 6, unit = TimeUnit.HOURS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class RawDatabaseBenchmarkIT {
  private static final String DEFAULT_CONCURRENCY = "1,2,4,8,16,32,64,72,128,256";
  /** {@link ClusterBenchmarkIT}'s main connections with 4 executors, 20 connections each, 2 for heartbeats. */
  private static final int FLOWER_CONNECTIONS = 72;
  private static final int MONITOR_CONNECTIONS = 2;
  private static final int FIRST_SEED = 2_000;
  private static final int MAX_SEED = 400_000;
  private static final int PROBES = 100;

  /** What a phase's trials take. */
  private record Timing(int warmupSeconds, int seconds) {}

  private final Vertx vertx = Vertx.vertx();
  private final List<RawResults.Trial> trials = new ArrayList<>();
  private final double lossesPerWin =
      Double.parseDouble(TestDatabases.env("FLOWER_RAW_LOSSES", String.valueOf(RawMix.DEFAULT_LOSSES_PER_WIN)));
  private final int executors = Integer.parseInt(TestDatabases.env("FLOWER_RAW_EXECUTORS", "4"));
  @Nullable private final String serverPid = System.getenv("FLOWER_RAW_SERVER_PID");
  @Nullable private final String disk = System.getenv("FLOWER_RAW_DISK");
  /** Completed Flows a second, by workload, of the last trial: how many the next needs seeded. */
  private final Map<RawWorkload.Kind, Double> lastRate = new LinkedHashMap<>();

  @Test
  void throughputCeiling() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    String mode = System.getenv("FLOWER_RAW_BENCHMARK");
    assumeTrue(mode != null, "FLOWER_RAW_BENCHMARK not set");
    assertTrue(mode.equals("quick") || mode.equals("confirm"), "FLOWER_RAW_BENCHMARK must be quick or confirm");
    String storage = TestDatabases.env("FLOWER_RAW_STORAGE", "");
    assertTrue(
        storage.equals("ram") || storage.equals("durable"),
        "FLOWER_RAW_STORAGE must say where the server's data directory is: ram or durable");
    assertTrue(lossesPerWin >= 0 && executors > 0, "FLOWER_RAW_LOSSES and FLOWER_RAW_EXECUTORS");
    List<Integer> levels =
        Arrays.stream(TestDatabases.env("FLOWER_RAW_CONCURRENCY", DEFAULT_CONCURRENCY).split(",", -1))
            .map(level -> Integer.parseInt(level.trim()))
            .sorted()
            .toList();
    List<RawWorkload.Kind> kinds =
        Arrays.stream(
                TestDatabases.env("FLOWER_RAW_WORKLOADS", "independent,mixed,contended").split(",", -1))
            .map(kind -> RawWorkload.Kind.valueOf(kind.trim().toUpperCase(Locale.ROOT)))
            .toList();
    Timing quick = new Timing(intEnv("FLOWER_RAW_WARMUP_SECONDS", 3), intEnv("FLOWER_RAW_SECONDS", 8));
    Timing longer =
        new Timing(intEnv("FLOWER_RAW_CONFIRM_WARMUP_SECONDS", 10), intEnv("FLOWER_RAW_CONFIRM_SECONDS", 30));

    String database = TestDatabases.env("FLOWER_RAW_DATABASE", "flower_raw");
    // The other tests' connection settings, with only the schema changed
    MySQLConnectOptions options = TestDatabases.connectOptions(host).setDatabase(database);
    Path dir = Path.of("build", "benchmark", "raw-" + storage + "-" + System.currentTimeMillis());
    Files.createDirectories(dir);
    Path csv = dir.resolve("trials.csv");
    Files.writeString(csv, RawResults.csvHeader(), StandardCharsets.UTF_8);
    Pool monitor = pool(options, MONITOR_CONNECTIONS);
    try {
      claim(monitor, database);
      Map<String, String> settings = settings(monitor);
      RawResults.Probe probe = probe(options);
      RawCheckpoints checkpoints = RawCheckpoints.capture();

      // Compiles the client's code; not reported
      trial(options, monitor, checkpoints, "jit", RawWorkload.Kind.MIXED, 16, 1, quick, null);
      for (int level : levels) {
        for (RawWorkload.Kind kind : kinds) {
          trial(options, monitor, checkpoints, RawResults.SWEEP, kind, level, 1, quick, csv);
        }
      }
      if (mode.equals("confirm")) {
        List<Object[]> chosen = new ArrayList<>();
        for (RawWorkload.Kind kind : kinds) {
          for (int level :
              RawResults.toConfirm(RawResults.levels(trials, kind, RawResults.SWEEP), FLOWER_CONNECTIONS)) {
            chosen.add(new Object[] {kind, level});
          }
        }
        for (int repeat = 1; repeat <= RawResults.REPEATS; repeat++) {
          // There and back, so a host that slows down doesn't always slow the same ones
          for (Object[] one : chosen) {
            trial(
                options, monitor, checkpoints, RawResults.CONFIRM, (RawWorkload.Kind) one[0], (Integer) one[1],
                repeat, longer, csv);
          }
          Collections.reverse(chosen);
        }
      }

      List<RawResults.Trial> missing = RawResults.incomplete(trials);
      String report = report(host, storage, mode, settings, probe, kinds);
      System.out.print(report);
      Files.writeString(dir.resolve("report.md"), report, StandardCharsets.UTF_8);
      Files.writeString(
          dir.resolve("curves.html"),
          RawResults.html(
              trials,
              settings.getOrDefault("version", "unknown server") + ", " + storage + " storage, "
                  + quick.seconds() + " s a trial, " + Instant.now()
                  + (missing.isEmpty() ? "" : ". INCOMPLETE: " + missing.size() + " trials failed")),
          StandardCharsets.UTF_8);
      System.out.println("Written to " + dir.toAbsolutePath());
      // Last, so an incomplete run fails but keeps all it measured
      assertTrue(
          missing.isEmpty(),
          () ->
              "INCOMPLETE: " + missing.size() + " trials failed. What was measured is in "
                  + dir.toAbsolutePath() + ":\n"
                  + missing.stream().map(RawResults::failure).collect(Collectors.joining("\n")));
    } finally {
      RawWorkload.await(monitor.close());
      RawWorkload.await(vertx.close());
    }
  }

  /** Marks the schema as the benchmark's own, or fails if it can't be. */
  private static void claim(Pool monitor, String database) throws Exception {
    List<String> tables = new ArrayList<>();
    try {
      for (Row row :
          RawWorkload.await(
              monitor
                  .preparedQuery("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?")
                  .execute(Tuple.of(database)))) {
        tables.add(row.getString(0));
      }
    } catch (Exception e) {
      throw new AssertionError(
          "Can't use the schema " + database + ". Create it for the raw benchmark alone, and grant it to its user", e);
    }
    String refusal = RawMix.refusal(database, TestDatabases.env("FLOWER_MYSQL_DATABASE", "flower"), tables);
    assertTrue(refusal == null, () -> "Refusing to run: " + refusal);
    RawWorkload.await(
        monitor.query("CREATE TABLE IF NOT EXISTS `" + RawMix.MARKER + "` (id INT PRIMARY KEY) ENGINE = InnoDB")
            .execute());
  }

  // ---------------- Trials ----------------

  /** Runs one trial, again with more Flows if they ran out, and records each run. */
  private void trial(
      MySQLConnectOptions options, Pool monitor, RawCheckpoints checkpoints, String phase, RawWorkload.Kind kind,
      int concurrency, int repeat, Timing timing, @Nullable Path csv)
      throws IOException {
    int total = timing.warmupSeconds() + timing.seconds();
    // Twice the concurrency can at most double the rate; and some to spare
    int flows = seedFor(lastRate.getOrDefault(kind, 0.0) * 2.5 * total);
    for (int run = 1; ; run++) {
      Map<String, Double> values = new LinkedHashMap<>();
      String problem;
      try {
        problem = measure(options, monitor, checkpoints, kind, concurrency, flows, timing, values);
      } catch (Exception | AssertionError e) {
        problem = describe(e);
      }
      boolean ranOut = OUT_OF_FLOWS.equals(problem);
      if (csv != null) {
        RawResults.Trial trial = new RawResults.Trial(phase, kind, concurrency, repeat, problem, values);
        trials.add(trial);
        Files.writeString(csv, RawResults.csvLine(trial), StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        System.out.println(
            RawResults.text(
                "%s %s %d #%d: %.1f committed/s, %.1f Flows/s, p99 %.1f ms%s",
                phase, kind, concurrency, repeat, values.getOrDefault("committed_tps", 0.0),
                values.getOrDefault("flows_per_s", 0.0), values.getOrDefault("p99_ms", 0.0),
                problem == null ? "" : ", FAILED: " + problem));
      }
      if (values.getOrDefault("flows_per_s", 0.0) > 0 && !ranOut) {
        lastRate.put(kind, values.get("flows_per_s"));
      }
      if (!ranOut || run == 3 || flows == MAX_SEED) {
        return;
      }
      flows = seedFor(flows * 5.0);
    }
  }

  private static final String OUT_OF_FLOWS = "the seeded Flows ran out before the trial's end";

  private static int seedFor(double flows) {
    return (int) Math.min(MAX_SEED, Math.max(FIRST_SEED, flows));
  }

  /** Measures into {@code values}; returns what was wrong with the trial, or null. */
  @Nullable
  private String measure(
      MySQLConnectOptions options, Pool monitor, RawCheckpoints checkpoints, RawWorkload.Kind kind, int concurrency,
      int flows, Timing timing, Map<String, Double> values)
      throws Exception {
    long allowed = Long.parseLong(settings(monitor).getOrDefault("max_connections", "0"));
    if (allowed < concurrency + MONITOR_CONNECTIONS + 1) {
      return "the server's max_connections is " + allowed + ": too few for " + concurrency + " in flight";
    }
    values.put("seeded_flows", (double) flows);
    // A connection for each worker, which has one transaction at a time: none should wait for one
    Pool pool = pool(options, concurrency);
    RawWorkload workload = new RawWorkload(vertx, pool, monitor, kind, concurrency, lossesPerWin, checkpoints);
    try {
      workload.seed(flows, executors);
      Map<String, Long> atStart = RawWorkload.counters(monitor);
      CompletableFuture<Void> stopped = workload.start().toCompletionStage().toCompletableFuture();
      RawWorkload.Counts counts = new RawWorkload.Counts();
      try {
        RawWorkload.await(workload.connected());
        pause(stopped, timing.warmupSeconds() * 1000L);
        measureWindow(monitor, stopped, workload, counts, timing.seconds(), values);
      } finally {
        workload.stop();
      }
      boolean ranOut = workload.exhausted();
      try {
        stopped.get(120, TimeUnit.SECONDS);
      } catch (TimeoutException e) {
        return "the workers didn't stop within 120 s";
      }
      Throwable failure = workload.failure();
      if (failure != null) {
        return describe(failure);
      }
      List<String> wrong = new ArrayList<>(workload.verify());
      if (workload.whole.conflicts.sum() == 0) {
        for (String mismatch :
            RawWorkload.mismatches(workload.whole.transactions(), atStart, RawWorkload.counters(monitor))) {
          wrong.add("the server counted " + mismatch + " (is anything else using it?)");
        }
      }
      if (!wrong.isEmpty()) {
        return String.join("; ", wrong);
      }
      return ranOut ? OUT_OF_FLOWS : null;
    } finally {
      try {
        RawWorkload.await(workload.close());
      } finally {
        RawWorkload.await(pool.close());
      }
    }
  }

  private void measureWindow(
      Pool monitor, CompletableFuture<Void> stopped, RawWorkload workload, RawWorkload.Counts counts, int seconds,
      Map<String, Double> values)
      throws Exception {
    Map<String, Long> before = RawWorkload.counters(monitor);
    RawHost.Snapshot hostBefore = RawHost.snapshot(serverPid);
    long gcBefore = gcMillis();
    long started = System.nanoTime();
    workload.measure(counts);
    long threads = 0;
    long connected = 0;
    int samples = 0;
    while (!stopped.isDone() && System.nanoTime() - started < TimeUnit.SECONDS.toNanos(seconds)) {
      long left = TimeUnit.SECONDS.toNanos(seconds) - (System.nanoTime() - started);
      pause(stopped, Math.min(1000, 1 + left / 1_000_000));
      Map<String, Long> gauges = RawWorkload.counters(monitor);
      threads += gauges.getOrDefault("Threads_running", 0L);
      connected = Math.max(connected, gauges.getOrDefault("Threads_connected", 0L));
      samples++;
    }
    workload.measure(null);
    double took = (System.nanoTime() - started) / 1e9;
    long gc = gcMillis() - gcBefore;
    RawHost.Snapshot hostAfter = RawHost.snapshot(serverPid);
    Map<String, Long> after = RawWorkload.counters(monitor);

    RawMix.Transactions ran = counts.transactions();
    values.put("seconds", took);
    values.put("committed_tps", ran.committed() / took);
    values.put("attempted_tps", (ran.attempted() + counts.conflicts.sum()) / took);
    values.put(
        "rollback_rate",
        (double) (ran.lost() + counts.conflicts.sum()) / Math.max(1, ran.attempted() + counts.conflicts.sum()));
    values.put("flows_per_s", ran.finals() / took);
    values.put("losses_per_win", (double) ran.lost() / Math.max(1, ran.won()));
    values.put("conflicts", (double) counts.conflicts.sum());
    percentiles(values, "", counts.all);
    percentiles(values, "flow_", counts.flow);
    counts.latency.forEach(
        (op, latency) -> percentiles(values, op.name().toLowerCase(Locale.ROOT) + "_", latency));
    values.put("mean_ms", counts.all.meanMillis());
    values.put("checkout_mean_ms", counts.checkout.meanMillis());
    values.put("checkout_p99_ms", counts.checkout.percentileMillis(99));
    values.put("body_mean_ms", counts.body.meanMillis());
    values.put("commit_mean_ms", counts.commit.meanMillis());
    values.put("commit_p99_ms", counts.commit.percentileMillis(99));
    values.put("prepared_per_s", ran.prepared() / took);
    values.put("round_trips_per_tx", (double) ran.roundTrips() / Math.max(1, ran.attempted()));
    Map<String, String> columns = new LinkedHashMap<>();
    columns.put("row_lock_waits", "Innodb_row_lock_waits");
    columns.put("row_lock_wait_ms", "Innodb_row_lock_time");
    columns.put("deadlocks", "Innodb_deadlocks");
    columns.put("redo_log_waits", "Innodb_log_waits");
    columns.put("redo_writes", "Innodb_log_writes");
    columns.put("redo_bytes", "Innodb_os_log_written");
    columns.put("redo_fsyncs", "Innodb_os_log_fsyncs");
    columns.put("data_fsyncs", "Innodb_data_fsyncs");
    columns.put("data_writes", "Innodb_data_writes");
    columns.put("buffer_pool_reads", "Innodb_buffer_pool_reads");
    columns.put("buffer_pool_wait_free", "Innodb_buffer_pool_wait_free");
    columns.put("binlog_commits", "Binlog_commits");
    columns.put("binlog_group_commits", "Binlog_group_commits");
    columns.forEach(
        (column, counter) -> {
          if (before.containsKey(counter) && after.containsKey(counter)) {
            values.put(column, (double) (after.get(counter) - before.get(counter)));
          }
        });
    // The monitor's own query is always one of them
    values.put("threads_running_mean", Math.max(0, (double) threads / Math.max(1, samples) - 1));
    values.put("threads_connected_max", (double) connected);
    values.put("gc_ms", (double) gc);
    if (hostBefore != null && hostAfter != null) {
      RawHost.Usage usage = RawHost.between(hostBefore, hostAfter, disk);
      values.put("host_cpus", (double) usage.cpus());
      values.put("host_busy_cores", usage.busyCores());
      values.put("client_cores", usage.clientCores());
      values.put("server_cores", usage.serverCores());
      values.put("proxy_cores", usage.proxyCores());
      values.put("unrelated_cores", usage.otherCores());
      values.put("busiest_event_loop", usage.busiestEventLoop());
      if (usage.disk() != null) {
        values.put("disk_utilization", usage.diskUtilization());
        values.put("disk_writes_per_s", usage.writesPerSecond());
        values.put("disk_write_ms", usage.writeMillis());
        values.put("disk_flushes_per_s", usage.flushesPerSecond());
        values.put("disk_flush_ms", usage.flushMillis());
      }
    }
  }

  private static void percentiles(Map<String, Double> values, String prefix, RawHistogram histogram) {
    for (int percent : new int[] {50, 95, 99}) {
      values.put(prefix + "p" + percent + "_ms", histogram.percentileMillis(percent));
    }
  }

  /** Waits, but not once the workers have stopped, e.g. because one failed. */
  private static void pause(CompletableFuture<Void> stopped, long millis) throws Exception {
    try {
      stopped.get(millis, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      // Still running, as it should be
    }
  }

  private static long gcMillis() {
    long millis = 0;
    for (GarbageCollectorMXBean collector : ManagementFactory.getGarbageCollectorMXBeans()) {
      millis += Math.max(0, collector.getCollectionTime());
    }
    return millis;
  }

  // ---------------- The server, idle ----------------

  private static Map<String, String> settings(Pool monitor) throws Exception {
    Map<String, String> settings = new TreeMap<>();
    for (Row row :
        RawWorkload.await(
            monitor
                .query(
                    "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'max_connections',"
                        + " 'innodb_flush_log_at_trx_commit', 'innodb_flush_method', 'sync_binlog', 'log_bin',"
                        + " 'innodb_buffer_pool_size', 'innodb_log_file_size', 'innodb_redo_log_capacity',"
                        + " 'innodb_doublewrite', 'innodb_io_capacity', 'performance_schema', 'thread_handling',"
                        + " 'transaction_isolation', 'tx_isolation', 'datadir')")
                .execute())) {
      settings.put(row.getString(0), row.getString(1));
    }
    return settings;
  }

  /** Round trips with one connection and nothing else running: what each costs before any load. */
  private RawResults.Probe probe(MySQLConnectOptions options) throws Exception {
    double[] uncached = new double[3];
    double[] cached = new double[1];
    for (boolean caching : new boolean[] {false, true}) {
      Pool pool = pool(new MySQLConnectOptions(options).setCachePreparedStatements(caching), 1);
      try {
        SqlConnection connection = RawWorkload.await(pool.getConnection());
        Supplier<Future<?>> plain = () -> connection.query("DO 1").execute();
        Supplier<Future<?>> prepared = () -> connection.preparedQuery("SELECT ?").execute(Tuple.of(1));
        long[][] nanos = new long[3][PROBES];
        for (int i = 0; i < PROBES; i++) {
          nanos[1][i] = timed(prepared);
          nanos[2][i] = timed(plain);
          nanos[0][i] = timed(plain);
        }
        for (long[] of : nanos) {
          Arrays.sort(of);
        }
        if (caching) {
          cached[0] = nanos[1][PROBES / 2] / 1e6;
        } else {
          for (int i = 0; i < 3; i++) {
            uncached[i] = nanos[i][PROBES / 2] / 1e6;
          }
        }
        RawWorkload.await(connection.close());
      } finally {
        RawWorkload.await(pool.close());
      }
    }
    return new RawResults.Probe(uncached[0], uncached[1], uncached[2], cached[0]);
  }

  private static long timed(Supplier<Future<?>> query) throws Exception {
    long started = System.nanoTime();
    query.get().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    return System.nanoTime() - started;
  }

  // ---------------- Report ----------------

  private String report(
      String host, String storage, String mode, Map<String, String> settings, RawResults.Probe probe,
      List<RawWorkload.Kind> kinds)
      throws IOException {
    List<String> lines = new ArrayList<>();
    lines.add("# Raw database benchmark, " + Instant.now());
    lines.add("");
    List<RawResults.Trial> missing = RawResults.incomplete(trials);
    if (!missing.isEmpty()) {
      lines.add("**INCOMPLETE: " + missing.size() + " trials failed**, listed at the end.");
      lines.add("");
    }
    lines.add(
        RawResults.text(
            "%s on %s, **%s storage**, %s mode, %.2f lost acquisitions per win, %d executors' locks.",
            settings.getOrDefault("version", "unknown server"), host, storage, mode, lossesPerWin, executors));
    lines.add("");
    settings.forEach((name, value) -> lines.add("- `" + name + "` = `" + value + "`"));
    lines.add(
        "- Server process: "
            + (serverPid == null ? "every mariadbd and mysqld on this host together" : "pid " + serverPid));
    lines.add("");
    lines.add("## Round trips without load");
    lines.add("");
    lines.add(
        RawResults.text(
            "Medians of %d, one connection: plain statement %.2f ms; prepared statement %.2f ms, or %.2f ms with the"
                + " statement cache; plain statement right after a prepared one %.2f ms.",
            PROBES, probe.plain(), probe.prepared(), probe.cached(), probe.afterPrepared()));
    lines.add("");
    lines.add(
        "For reference only. They were measured at another moment than the trials, so they aren't a share of a"
            + " transaction's latency.");
    if (probe.stalls()) {
      lines.add("");
      lines.add(
          "**Prepared statements stall.** Far longer than their round trips take: consistent with delayed TCP"
              + " acknowledgements. Compare with a connection that doesn't go through port forwarding.");
    }
    for (RawWorkload.Kind kind : kinds) {
      lines.add("");
      lines.add("## " + kind.name().toLowerCase(Locale.ROOT));
      lines.add("");
      lines.addAll(RawResults.conclude(trials, kind, probe, storage));
    }
    List<RawMix.FlowerRun> runs = flowerRuns();
    if (!runs.isEmpty()) {
      lines.add("");
      lines.add("## Against Flower");
      lines.add("");
      lines.add(
          "From FLOWER_RAW_COMPARE. This can't check that they ran on this host, server and " + storage + " storage.");
      lines.add("");
      for (RawMix.FlowerRun run : runs) {
        lines.addAll(RawResults.compare(trials, run));
      }
    }
    long failed = trials.stream().filter(trial -> trial.problem() != null).count();
    long rerun = failed - missing.size();
    lines.add("");
    lines.add("## Trials");
    lines.add("");
    lines.add(trials.size() + " recorded, " + failed + " failed, " + rerun
        + " of them run again successfully. Every one is in trials.csv.");
    for (RawResults.Trial trial : trials) {
      if (trial.problem() != null) {
        lines.add("- " + RawResults.failure(trial));
      }
    }
    return String.join("\n", lines) + "\n";
  }

  /** The {@link ClusterBenchmarkIT} reports in {@code FLOWER_RAW_COMPARE}: files or directories, split by colons. */
  private static List<RawMix.FlowerRun> flowerRuns() throws IOException {
    List<RawMix.FlowerRun> runs = new ArrayList<>();
    for (String path : TestDatabases.env("FLOWER_RAW_COMPARE", "").split(":", -1)) {
      if (path.isBlank()) {
        continue;
      }
      try (Stream<Path> files = Files.walk(Path.of(path))) {
        for (Path file :
            files.filter(f -> f.getFileName().toString().matches("cluster-benchmark-.*\\.txt")).sorted().toList()) {
          RawMix.FlowerRun run =
              RawMix.parse(file.getFileName().toString(), Files.readString(file, StandardCharsets.UTF_8));
          if (run == null) {
            System.out.println("Not compared, no report with observers: " + file);
          } else {
            runs.add(run);
          }
        }
      }
    }
    return runs;
  }

  private Pool pool(MySQLConnectOptions options, int size) {
    return MySQLBuilder.pool().with(new PoolOptions().setMaxSize(size)).connectingTo(options).using(vertx).build();
  }

  private static String describe(Throwable error) {
    Throwable cause = error;
    while (cause.getCause() != null
        && (cause instanceof java.util.concurrent.CompletionException
            || cause instanceof java.util.concurrent.ExecutionException)) {
      cause = cause.getCause();
    }
    return cause.getClass().getSimpleName() + ": " + cause.getMessage();
  }

  private static int intEnv(String name, int fallback) {
    return Integer.parseInt(TestDatabases.env(name, String.valueOf(fallback)));
  }
}
