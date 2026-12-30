package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.NodeConfig;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.Writer;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.function.IntSupplier;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/**
 * SOAK-01: the release candidate under continuous load for hours, in one coordinator JVM, through four phases: healthy
 * (A), injected failures (B), executor churn (C) and healthy again (D), D being A's degradation comparison. Test-only:
 * nothing in the executor is changed or tuned for it. Needs {@code FLOWER_MYSQL_HOST} and {@code FLOWER_SOAK=1};
 * skipped otherwise. It drops and recreates the tables prefixed {@code cluster_soak_}.
 *
 * <p>Settings, from the environment:
 *
 * <ul>
 *   <li>{@code FLOWER_SOAK_PHASE_SECONDS}: each phase's length, 3600 by default. Shorter phases, for pilots, scale
 *       the fault, churn and burst schedules ({@link SoakSchedule}); backoff and membership timings are production's
 *       always.
 *   <li>{@code FLOWER_SOAK_RATE}: steady submissions a second, 300. Every phase has a burst at twice the rate for 10 s
 *       every five minutes, scaled.
 *   <li>{@code FLOWER_SOAK_REPORT_SECONDS}: the interval of {@code intervals.csv}'s rows, 60.
 *   <li>{@code FLOWER_SOAK_BACKLOG_LIMIT}: outstanding Flows at which submission pauses, 50,000. Load offered while
 *       paused is counted as missed, never submitted later.
 *   <li>{@code FLOWER_SOAK_GRACEFUL_SECONDS}, {@code FLOWER_SOAK_KILL_SECONDS}: phase C's graceful restarts and forced
 *       terminations, 300 and 900, scaled for shorter phases.
 *   <li>{@code FLOWER_SOAK_SEED}: which executor phase C restarts first, 20261228.
 *   <li>{@code FLOWER_SOAK_OUTPUT}: the artifact directory, {@code build/soak/soak-<epoch millis>} by default.
 *   <li>{@code FLOWER_SOAK_DRAIN_SECONDS}: the final drain's bound, 600.
 *   <li>{@code FLOWER_SOAK_EXECUTORS}: executors, 4; the last slot is the child.
 *   <li>The database, {@link BenchmarkEndpoints}': {@code FLOWER_DB_ENDPOINTS=host:port,...}, any number, submissions
 *       spread by Flow index, executors round-robin from {@code FLOWER_DB_EXECUTOR_OFFSET}; or the legacy {@code
 *       FLOWER_MYSQL_*}, and {@code FLOWER_GALERA_HOST_2}/{@code FLOWER_GALERA_PORT_2} for a second member, submitting
 *       through the first alone, executors 2+2, as before SOAK-02.
 * </ul>
 *
 * <p>Executors, as REL-03e's: four by default, each with 200 slots, a pool of 20 connections with the statement cache on, five
 * concurrent acquisitions, adaptive pick-up at offset −0.5, interleaved shuffled pages of 100, one-second polls, the
 * shipped checkpoint optimizations and failure handling, Ephemra's default timings. Every slot but the last
 * runs here ({@code soak-0} to {@code soak-2} by default); the last ({@code soak-3}) runs in a child process ({@link
 * SoakChild}) so that phase C can kill it.
 *
 * <p><b>Ranking and hints across the process boundary.</b> A {@link LocalPickUpGroup} can't include another process,
 * so every executor, both sides, ranks itself among its own Ephemra snapshot by executor id ({@link SoakPeers}, as
 * {@link OwnerRankedPeers}): REL-03e's runs used a local group's roster instead. The ranks agree once the snapshots
 * do. Peer hints are relayed: one here wakes the other two here and writes {@code WAKE} to the child; the child's
 * writes {@code HINT}, which wakes the three here. Submissions wake all four, at most once each 50 ms.
 *
 * <p>Artifacts, flushed as they're written, so an interrupted run leaves them: {@code settings.txt}, {@code
 * intervals.csv} (one row per report interval), {@code events.csv} (faults, recoveries, churn, losses, anomalies),
 * {@code summary.txt} and {@code summary.csv} (each check PASS, FAIL or UNVERIFIED), and {@code diagnostics-*.txt},
 * captured before teardown on a failure. See {@code docs/soak.md} for the columns, the checks and their limits.
 */
public class ClusterSoakIT {
  static final String PREFIX = "cluster_soak_";
  static final ClusterTables TABLES = ClusterTables.withPrefix(PREFIX);
  /** Executors by default, as REL-03e's: {@code FLOWER_SOAK_EXECUTORS} sets another count. */
  static final int DEFAULT_EXECUTORS = 4;
  /** Each endpoint's creator's connections, when submissions are spread over the endpoints. */
  static final int CREATOR_POOL = 8;
  static final int CAPACITY = 200;
  static final int POOL = 20;
  static final int CONCURRENCY = 5;
  static final int PAGE = 100;
  static final double OFFSET = -0.5;
  static final Duration POLL = Duration.ofSeconds(1);
  /** How long after a fault, a churn event or a loss a replay or loss is still attributed to it. */
  static final long GRACE_NANOS = TimeUnit.SECONDS.toNanos(120);
  /** Completed records older than this are verified and purged. */
  static final int RETENTION_SECONDS = 300;
  static final int PURGE_BATCH = 2000;
  static final long NOTIFY_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
  /** {@link SoakFlow}'s steps each commit one. */
  static final long TRANSITIONS_PER_FLOW = 3;
  /**
   * The first checkpoint, written by the acquisition; one after each of steps a and b; the final save, merged with
   * step c's.
   */
  static final long CHECKPOINTS_PER_FLOW = 4;

  // ---------------- Configuration shared with the child ----------------

  /** An executor as REL-03e's, ranked and hinting through {@code peers}. */
  static ClusterExecutor.Builder configured(Pool pool, String executorId, PickUpPeers peers) {
    return ClusterExecutor.builder(pool, executorId)
        .tables(TABLES)
        .flowTypes(SoakFlow.class)
        .ephemraConfig(EphemraConfig.DEFAULTS)
        .maxRunning(CAPACITY)
        .pickUpPageSize(PAGE)
        .shufflePickUpPage(true)
        .mergeLastStepSave(true)
        .firstCheckpointInAcquisition(true)
        .pollInterval(POLL)
        .sweepInterval(ClusterExecutor.Builder.SWEEP_INTERVAL)
        .drainTimeout(Duration.ofSeconds(60))
        .maxConcurrentAcquisitions(CONCURRENCY)
        .adaptivePickUp(peers, OFFSET)
        .pickUpPartition(PickUpPartition.INTERLEAVED);
  }

  /** A database member's options, with the statement cache on. */
  static MySQLConnectOptions member(String host, int port) {
    return TestDatabases.connectOptions(host).setPort(port).setCachePreparedStatements(true);
  }

  /** An executor's pool: {@link #POOL} connections, heartbeats included. */
  static Pool executorPool(Vertx vertx, MySQLConnectOptions options) {
    return TestDatabases.pool().with(new PoolOptions().setMaxSize(POOL)).connectingTo(options).using(vertx).build();
  }

  /** {@link OwnerRankedPeers}' ranks, and hints sent through {@code hint}, which returns how many it asked. */
  static final class SoakPeers implements PickUpPeers {
    private final OwnerRankedPeers ranks;
    private final IntSupplier hint;

    SoakPeers(String executorId, IntSupplier hint) {
      this.ranks = new OwnerRankedPeers(executorId);
      this.hint = hint;
    }

    @Override
    public Position position(String nodeId, List<NodeConfig> members) {
      return ranks.position(nodeId, members);
    }

    @Override
    public int notifyOthers(String nodeId) {
      return hint.getAsInt();
    }
  }

  /** An executor's longest time without starting an execution, per report interval. */
  static final class Progress {
    private long last = System.nanoTime();
    private long maxGap;

    synchronized void progressed(long now) {
      maxGap = Math.max(maxGap, now - last);
      last = now;
    }

    /** The longest gap since the last call, the one still open included; starts over. */
    synchronized long takeMaxGap(long now) {
      long gap = Math.max(maxGap, now - last);
      maxGap = 0;
      return gap;
    }
  }

  /** An executor's gauges for a report. */
  static Map<String, Long> gauges(ClusterExecutor executor, long starts, long maxGapNanos) {
    Map<String, Long> gauges = new LinkedHashMap<>();
    ClusterHealth health = executor.health();
    gauges.put("starts", starts);
    gauges.put("acquisitions", executor.acquisitions());
    gauges.put("max_gap_ms", maxGapNanos / 1_000_000);
    gauges.put("running", (long) health.running());
    gauges.put("reserved", (long) health.reserved());
    gauges.put("failing_deferred", (long) executor.failingDeferred());
    gauges.put("failure_streaks", (long) executor.failureStreaks());
    gauges.put("peak_failing_deferred", (long) executor.peakFailingDeferred());
    gauges.put("peak_failure_streaks", (long) executor.peakFailureStreaks());
    gauges.put("invalid_deferred", (long) executor.deferredFlows());
    gauges.put("fallback_attempts", executor.fallbackAttempts());
    gauges.put("flow_deferrals", executor.flowDeferrals());
    gauges.put("has_node", executor.currentNode() == null ? 0L : 1L);
    return gauges;
  }

  /** An observer of {@code type} telling both {@code first} and {@code second}, in that order. */
  @SuppressWarnings("unchecked")
  static <T> T both(Class<T> type, T first, T second) {
    return (T)
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                  case "equals" -> proxy == args[0];
                  case "hashCode" -> System.identityHashCode(proxy);
                  default -> type.getSimpleName() + " of two";
                };
              }
              Object result = call(first, method, args);
              call(second, method, args);
              return result;
            });
  }

  private static @Nullable Object call(Object target, Method method, @Nullable Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (java.lang.reflect.InvocationTargetException e) {
      throw e.getCause();
    }
  }

  // ---------------- The test ----------------

  @Test
  void soak() throws Exception {
    assumeTrue(BenchmarkEndpoints.configured(), "neither FLOWER_MYSQL_HOST nor " + BenchmarkEndpoints.ENDPOINTS + " set");
    assumeTrue("1".equals(System.getenv("FLOWER_SOAK")), "FLOWER_SOAK=1 not set");
    Settings settings = Settings.fromEnvironment();
    List<Check> checks;
    try (Run run = new Run(settings)) {
      checks = run.execute();
    }
    List<String> failed = new ArrayList<>();
    for (Check check : checks) {
      if (check.status() == Status.FAIL) {
        failed.add(check.name() + ": " + check.detail());
      }
    }
    assertTrue(failed.isEmpty(), "correctness checks failed: " + failed);
  }

  record Settings(
      double phaseSeconds,
      double rate,
      int reportSeconds,
      long backlogLimit,
      double gracefulSeconds,
      double killSeconds,
      long seed,
      Path output,
      int drainSeconds,
      BenchmarkEndpoints endpoints,
      int executors) {
    static Settings fromEnvironment() {
      return new Settings(
          Double.parseDouble(TestDatabases.env("FLOWER_SOAK_PHASE_SECONDS", "3600")),
          Double.parseDouble(TestDatabases.env("FLOWER_SOAK_RATE", "300")),
          Integer.parseInt(TestDatabases.env("FLOWER_SOAK_REPORT_SECONDS", "60")),
          Long.parseLong(TestDatabases.env("FLOWER_SOAK_BACKLOG_LIMIT", "50000")),
          Double.parseDouble(TestDatabases.env("FLOWER_SOAK_GRACEFUL_SECONDS", "300")),
          Double.parseDouble(TestDatabases.env("FLOWER_SOAK_KILL_SECONDS", "900")),
          Long.parseLong(TestDatabases.env("FLOWER_SOAK_SEED", "20261228")),
          Path.of(TestDatabases.env("FLOWER_SOAK_OUTPUT", "build/soak/soak-" + System.currentTimeMillis())),
          Integer.parseInt(TestDatabases.env("FLOWER_SOAK_DRAIN_SECONDS", "600")),
          BenchmarkEndpoints.fromEnvironment(),
          executors(System.getenv("FLOWER_SOAK_EXECUTORS")));
    }

    /** {@code FLOWER_SOAK_EXECUTORS}: 2 to 64, one of them the child; {@value #DEFAULT_EXECUTORS} if unset. */
    static int executors(@Nullable String setting) {
      if (setting == null) {
        return DEFAULT_EXECUTORS;
      }
      String s = setting.trim();
      if (!s.matches("[0-9]{1,3}")) {
        throw new IllegalArgumentException("FLOWER_SOAK_EXECUTORS must be a whole number, not '" + setting + "'");
      }
      int n = Integer.parseInt(s);
      if (n < 2 || n > 64) {
        throw new IllegalArgumentException(
            "FLOWER_SOAK_EXECUTORS must be from 2 to 64: one or more here and the child, not " + n);
      }
      return n;
    }

    /** The child's slot: the last. */
    int child() {
      return executors - 1;
    }

    int members() {
      return endpoints.size();
    }

    /** The endpoint of executor slot {@code slot}, the child's replacements included: round-robin from the offset. */
    int memberOfSlot(int slot) {
      return endpoints.memberOfExecutor(slot);
    }

    /** The connect options of executor slot {@code slot}'s endpoint, the statement cache on. */
    MySQLConnectOptions memberOf(int slot) {
      return endpoints.options(memberOfSlot(slot)).setCachePreparedStatements(true);
    }

    /**
     * Whether submissions are spread over every endpoint: with {@value BenchmarkEndpoints#ENDPOINTS}. The legacy
     * settings submit through the first member alone, as before SOAK-02, for runs to reproduce.
     */
    boolean distributed() {
      return !endpoints.legacy();
    }

    /** The endpoint that creates the Flow {@code id}, its every attempt and existence check: by its stable index. */
    int submitMember(long id) {
      return distributed() ? (int) Math.floorMod(id, (long) endpoints.size()) : 0;
    }

    /** Whether endpoint {@code member} has a creator. */
    boolean creates(int member) {
      return distributed() || member == 0;
    }
  }

  enum Status {
    PASS,
    FAIL,
    UNVERIFIED
  }

  record Check(String name, Status status, String detail) {}

  // ---------------- Latencies ----------------

  /** Bounded latency histograms: from due to the first step, and to the final save. */
  static final class Latencies {
    final RawHistogram firstStep = new RawHistogram();
    final RawHistogram finish = new RawHistogram();
    final LongAccumulator firstStepMax = new LongAccumulator(Math::max, 0);
    final LongAccumulator finishMax = new LongAccumulator(Math::max, 0);

    void firstStep(long nanos) {
      firstStep.record(nanos);
      firstStepMax.accumulate(nanos);
    }

    void finish(long nanos) {
      finish.record(nanos);
      finishMax.accumulate(nanos);
    }
  }

  // ---------------- One report from an executor ----------------

  /** A report interval's statistics, as count, sum, max by key, and the executor's gauges. */
  static final class Report {
    final Map<String, long[]> stats = new HashMap<>();
    final Map<String, Long> gauges = new HashMap<>();
    /**
     * Each generation's gauges, oldest first: one, or more when a stopped child's last report is merged into its
     * replacement's. Its counters ({@code starts}, {@code fallback_attempts}) are cumulative per {@code generation}.
     */
    final List<Map<String, Long>> generations = new ArrayList<>();
    boolean available = true;

    long sum(String key) {
      long[] s = stats.get(key);
      return s == null ? 0 : s[1];
    }

    long count(String key) {
      long[] s = stats.get(key);
      return s == null ? 0 : s[0];
    }

    long sumOf(String prefix) {
      long n = 0;
      for (Map.Entry<String, long[]> e : stats.entrySet()) {
        if (e.getKey().startsWith(prefix)) {
          n += e.getValue()[1];
        }
      }
      return n;
    }

    long countWhere(java.util.function.Predicate<String> key) {
      long n = 0;
      for (Map.Entry<String, long[]> e : stats.entrySet()) {
        if (key.test(e.getKey())) {
          n += e.getValue()[0];
        }
      }
      return n;
    }

    long gauge(String name) {
      return gauges.getOrDefault(name, 0L);
    }

    /**
     * {@code earlier}'s counts added to {@code later}'s; {@code later}'s gauges; both reports' generations, in order, so
     * each generation's counters are taken separately ({@link SoakCounter}).
     */
    static Report merge(Report earlier, Report later) {
      Report merged = new Report();
      for (Report r : List.of(earlier, later)) {
        for (Map.Entry<String, long[]> e : r.stats.entrySet()) {
          long[] m = merged.stats.computeIfAbsent(e.getKey(), k -> new long[] {0, 0, Long.MIN_VALUE});
          m[0] += e.getValue()[0];
          m[1] += e.getValue()[1];
          m[2] = Math.max(m[2], e.getValue()[2]);
        }
      }
      merged.gauges.putAll(later.gauges);
      merged.generations.addAll(earlier.generations);
      merged.generations.addAll(later.generations);
      merged.available = earlier.available && later.available;
      return merged;
    }

    static Report of(BenchmarkObservers.Window window, Map<String, Long> gauges) {
      Report report = new Report();
      for (Map.Entry<String, BenchmarkObservers.Stat> e : window.sorted().entrySet()) {
        BenchmarkObservers.Stat s = e.getValue();
        report.stats.put(e.getKey(), new long[] {s.count.sum(), s.sum.sum(), s.max.get()});
      }
      report.gauges.putAll(gauges);
      report.generations.add(Map.copyOf(gauges));
      return report;
    }
  }

  // ---------------- The run ----------------

  /** One soak, from tables to summary. */
  static final class Run implements AutoCloseable {
    final Settings settings;
    final SoakSchedule schedule;
    final SoakLedger ledger = new SoakLedger();
    final Vertx vertx = Vertx.vertx();
    final List<Pool> pools = new ArrayList<>();
    final long origin = System.nanoTime();
    final Writer intervals;
    final Writer events;
    final AtomicBoolean finished = new AtomicBoolean();
    final AtomicBoolean stopSubmitting = new AtomicBoolean();
    final SoakFaults localFaults = new SoakFaults();
    final ScheduledExecutorService timer = Executors.newScheduledThreadPool(4, daemon("soak-timer"));
    final Semaphore creating = new Semaphore(512);
    /** Failed creations' checks and retries: off {@link #timer}, which times reports and recoveries. */
    final ScheduledExecutorService retries = Executors.newScheduledThreadPool(4, daemon("soak-create-retry"));
    final AtomicLong nextId = new AtomicLong();
    final SoakCreations creations =
        new SoakCreations(
            this::attemptCreate,
            this::recordExists,
            (millis, task) -> {
              var unused = retries.schedule(task, millis, TimeUnit.MILLISECONDS);
            },
            ledger,
            stopSubmitting::get,
            this::event);

    Pool admin;
    final List<Pool> memberAdmins = new ArrayList<>();
    final List<Pool> killerPools = new ArrayList<>();
    /** By endpoint: its creator and that creator's pool, which its existence checks use too; null without one. */
    final @Nullable ClusterFlowCreator[] creators;
    final @Nullable Pool[] creatorPools;
    final Slot[] slots;
    /** intervals.csv's columns: per executor and per endpoint, so they depend on the settings. */
    final List<String> columns;
    // Per endpoint, creator side: first attempts, every attempt, failed attempts
    final AtomicLongArray firstAttempts;
    final AtomicLongArray createAttempts;
    final AtomicLongArray failedAttempts;
    /** Per executor slot, executor side: final saves committed, as their events arrived. */
    final AtomicLongArray finalSaves;
    /** Per endpoint: connections the connection cuts killed there. */
    final AtomicLongArray killedByMember;

    volatile int phaseIndex = -1;
    volatile long phaseStart = origin;
    volatile String activeFault = "";
    final AtomicInteger disturbances = new AtomicInteger();
    volatile long disturbedUntil;

    final AtomicReference<Latencies> intervalLatency = new AtomicReference<>(new Latencies());
    final Map<SoakSchedule.Phase, Latencies> phaseLatency = new ConcurrentHashMap<>();
    final AtomicLong unexplainedReplays = new AtomicLong();
    final AtomicLong unexplainedLosses = new AtomicLong();
    final AtomicLong losses = new AtomicLong();
    final AtomicLong reconciled = new AtomicLong();
    final AtomicLong purged = new AtomicLong();
    final AtomicLong purgeNanos = new AtomicLong();
    /** Finished records past retention the purge left: a pending creation's, or one not verified as completed. */
    final AtomicLong purgeSkipped = new AtomicLong();
    /** Resumes, run to run, where the last run's deadline stopped it. */
    final SoakPurge purger = new SoakPurge();
    final AtomicLong killed = new AtomicLong();
    final AtomicLong connectionsKilled = new AtomicLong();
    final AtomicLong childReportsMissed = new AtomicLong();
    volatile long lastNotify;
    final List<IntervalRecord> records = Collections.synchronizedList(new ArrayList<>());
    // Cumulative over the run, as intervals.csv's cumulative columns
    final Map<String, Long> cumulative = new ConcurrentHashMap<>();
    long offeredBefore;
    long missedBefore;
    double pausedBefore;
    long pausesBefore;
    volatile SoakPacer pacer;
    final List<String> invalidRemovalFailures = Collections.synchronizedList(new ArrayList<>());
    final List<String> leakFailures = Collections.synchronizedList(new ArrayList<>());
    @Nullable Thread shutdownHook;

    Run(Settings settings) throws IOException {
      this.settings = settings;
      int members = settings.members();
      creators = new ClusterFlowCreator[members];
      creatorPools = new Pool[members];
      slots = new Slot[settings.executors()];
      columns = columns(settings.executors(), members);
      firstAttempts = new AtomicLongArray(members);
      createAttempts = new AtomicLongArray(members);
      failedAttempts = new AtomicLongArray(members);
      killedByMember = new AtomicLongArray(members);
      finalSaves = new AtomicLongArray(settings.executors());
      startCounters = new SoakCounter[settings.executors()];
      fallbackCounters = new SoakCounter[settings.executors()];
      for (int i = 0; i < settings.executors(); i++) {
        startCounters[i] = new SoakCounter();
        fallbackCounters[i] = new SoakCounter();
      }
      this.schedule = new SoakSchedule(settings.phaseSeconds(), settings.gracefulSeconds(), settings.killSeconds());
      Files.createDirectories(settings.output());
      intervals = writer("intervals.csv");
      events = writer("events.csv");
      intervals.write(String.join(",", columns) + "\n");
      intervals.flush();
      events.write("time_utc,elapsed_s,phase,phase_t_s,kind,detail\n");
      events.flush();
      writeSettings();
      shutdownHook = new Thread(this::interrupted, "soak-interrupted");
      Runtime.getRuntime().addShutdownHook(shutdownHook);
    }

    Writer writer(String name) throws IOException {
      return new BufferedWriter(
          new OutputStreamWriter(
              Files.newOutputStream(settings.output().resolve(name)), StandardCharsets.UTF_8));
    }

    void writeSettings() throws IOException {
      try (Writer w = writer("settings.txt")) {
        w.write("phase_seconds=" + settings.phaseSeconds() + "\n");
        w.write("rate=" + settings.rate() + "\n");
        w.write("report_seconds=" + settings.reportSeconds() + "\n");
        w.write("backlog_limit=" + settings.backlogLimit() + "\n");
        w.write("graceful_seconds=" + settings.gracefulSeconds() + " effective " + schedule.gracefulInterval() + "\n");
        w.write("kill_seconds=" + settings.killSeconds() + " effective " + schedule.killInterval() + "\n");
        w.write("burst_interval_seconds=" + schedule.burstInterval() + "\n");
        w.write("scale=" + schedule.scale() + "\n");
        w.write("seed=" + settings.seed() + "\n");
        w.write("drain_seconds=" + settings.drainSeconds() + "\n");
        for (String line : settings.endpoints().describe(settings.executors())) {
          w.write(line + "\n");
        }
        w.write(
            "submissions="
                + (settings.distributed()
                    ? "spread over every endpoint by Flow index (id mod " + settings.members() + "), a creator of "
                        + CREATOR_POOL + " connections each"
                    : "through endpoint 0 alone (legacy settings), a creator of " + CREATOR_POOL + " connections")
                + "; retries and existence checks on the Flow's own endpoint; rate, backlog limit and the 512"
                + " creations in flight global\n");
        w.write(
            "admin=endpoint 0: tables, purge, reconciliation, fault targets' updates, invalid records, counts, leak"
                + " checks; on every endpoint: row-lock holders, connection-cut killers, connection and conflict"
                + " counters, connection limits\n");
        w.write("child=slot " + settings.child() + " on endpoint " + settings.memberOfSlot(settings.child()) + "\n");
        w.write(
            "executors=" + settings.executors() + " capacity=" + CAPACITY + " pool=" + POOL + " concurrency=" + CONCURRENCY
                + " page=" + PAGE + " offset=" + OFFSET + " poll=" + POLL + " partition=INTERLEAVED shuffle=true"
                + " cache=true mergeLastStepSave=true firstCheckpointInAcquisition=true ephemra=DEFAULTS"
                + " ranking=OwnerRankedPeers hints=relayed\n");
        for (SoakSchedule.Fault fault : schedule.faults()) {
          w.write("fault " + fault + "\n");
        }
        for (SoakSchedule.Churn churn : schedule.churn()) {
          w.write("churn " + churn + "\n");
        }
        w.write("java=" + System.getProperty("java.version") + " max_heap_mb=" + Runtime.getRuntime().maxMemory() / 1048576 + "\n");
      }
    }

    // ---------------- Lifecycle ----------------

    List<Check> execute() throws Exception {
      admin = pool(settings.endpoints().options(0).setCachePreparedStatements(true), 4);
      for (int m = 0; m < settings.members(); m++) {
        MySQLConnectOptions options = settings.endpoints().options(m).setCachePreparedStatements(true);
        memberAdmins.add(pool(options, 2));
        killerPools.add(pool(options, 1));
      }
      createTables();
      checkConnectionLimits();
      baselineStatus();
      SoakFlow.onStep = (id, step) -> onStep(id, step, System.nanoTime());
      for (int i = 0; i < settings.executors(); i++) {
        slots[i] = i == settings.child() ? new ChildSlot(i) : new LocalSlot(i);
      }
      for (Slot slot : slots) {
        slot.start();
      }
      event("start", "executors started");
      for (int m = 0; m < settings.members(); m++) {
        if (settings.creates(m)) {
          Pool creatorPool = pool(settings.endpoints().options(m).setCachePreparedStatements(true), CREATOR_POOL);
          creatorPools[m] = creatorPool;
          creators[m] =
              ClusterFlowCreator.builder(creatorPool)
                  .tables(TABLES)
                  .flowTypes(SoakFlow.class)
                  .notifier(this::notifyExecutors)
                  .build();
        }
      }
      Thread submitter = new Thread(this::submitLoop, "soak-submitter");
      submitter.setDaemon(true);
      var reporting = timer.scheduleAtFixedRate(this::reportSafely, settings.reportSeconds(), settings.reportSeconds(), TimeUnit.SECONDS);
      var purging = timer.scheduleWithFixedDelay(this::purgeSafely, 30, 30, TimeUnit.SECONDS);
      startPhase(0);
      submitter.start();
      List<Check> checks;
      try {
        runPhaseA(SoakSchedule.Phase.A_HEALTHY);
        startPhase(1);
        runPhaseB();
        startPhase(2);
        runPhaseC();
        startPhase(3);
        runPhaseA(SoakSchedule.Phase.D_ENDURANCE);
        stopSubmitting.set(true);
        submitter.join(10_000);
        event("submissions-stopped", "offered " + offered() + ", submitted " + ledger.submitted.get());
        boolean drained = drain();
        reportSafely();
        if (!drained) {
          diagnostics("drain");
        }
        for (Slot slot : slots) {
          slot.stop();
        }
        event("executors-stopped", "");
        // What was counted since the last report, the child's last included
        reportSafely();
        checks = checks(drained);
      } catch (Throwable e) {
        event("failure", String.valueOf(e));
        diagnostics("failure");
        try {
          // Before the shutdown hook's INTERRUPTED: the harness itself failed, and nothing after it was checked
          summary(
              List.of(
                  new Check("run", Status.FAIL, "the harness failed in " + phaseName() + " at " + fmt(phaseT()) + " s: " + e),
                  new Check("correctness after the failure", Status.UNVERIFIED, "not checked: the run didn't finish")),
              "FAILED");
          finished.set(true);
        } catch (Exception summaryFailure) {
          e.addSuppressed(summaryFailure);
        }
        throw e;
      } finally {
        stopSubmitting.set(true);
      }
      summary(checks, "COMPLETED");
      finished.set(true);
      return checks;
    }

    @Override
    public void close() throws Exception {
      stopSubmitting.set(true);
      timer.shutdownNow();
      retries.shutdownNow();
      for (Slot slot : slots) {
        if (slot != null) {
          try {
            slot.forceClose();
          } catch (Exception e) {
            // Best effort
          }
        }
      }
      SoakFlow.onStep = null;
      for (Pool pool : pools) {
        try {
          pool.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
          // Best effort
        }
      }
      vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
      intervals.close();
      events.close();
      if (shutdownHook != null) {
        try {
          Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException e) {
          // Shutting down already
        }
      }
    }

    /** On the JVM's shutdown before the run finished: what's known so far, marked interrupted. */
    void interrupted() {
      if (finished.get()) {
        return;
      }
      try {
        event("interrupted", "the JVM is shutting down");
        summary(List.of(new Check("run", Status.UNVERIFIED, "interrupted before its end")), "INTERRUPTED");
      } catch (Exception e) {
        // Nothing more to do
      }
    }

    Pool pool(MySQLConnectOptions options, int size) {
      Pool pool = TestDatabases.pool().with(new PoolOptions().setMaxSize(size)).connectingTo(options).using(vertx).build();
      pools.add(pool);
      return pool;
    }

    void createTables() throws Exception {
      for (String table :
          List.of(
              TABLES.executorNode(),
              TABLES.flows().flow(),
              TABLES.flocker().parenthood(),
              TABLES.flocker().resource(),
              TABLES.flocker().lock(),
              TABLES.ephemra().mark(),
              TABLES.ephemra().node(),
              TABLES.ephemra().entity())) {
        await(admin.query("DROP TABLE IF EXISTS " + ClusterTables.quote(table)).execute());
      }
      List<String> creates = new ArrayList<>(TABLES.ephemra().createStatements());
      creates.addAll(TABLES.flocker().createStatements());
      creates.addAll(TABLES.flows().createStatements());
      creates.addAll(TABLES.createStatements());
      for (String statement : creates) {
        await(admin.query(statement).execute());
      }
    }

    // ---------------- Clocks and events ----------------

    double elapsed() {
      return (System.nanoTime() - origin) / 1e9;
    }

    double phaseT() {
      return (System.nanoTime() - phaseStart) / 1e9;
    }

    String phaseName() {
      return phaseIndex < 0 ? "-" : SoakSchedule.Phase.values()[phaseIndex].name();
    }

    /** Never under {@link #report}'s lock: steps and losses write events from executor threads. */
    void event(String kind, String detail) {
      synchronized (events) {
        writeEvent(kind, detail);
      }
    }

    private void writeEvent(String kind, String detail) {
      try {
        events.write(
            Instant.now() + "," + fmt(elapsed()) + "," + phaseName() + "," + fmt(phaseT()) + "," + kind + ","
                + csvQuote(detail) + "\n");
        events.flush();
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    void startPhase(int index) {
      phaseStart = System.nanoTime();
      phaseIndex = index;
      event("phase-start", SoakSchedule.Phase.values()[index].name());
    }

    void sleepUntilPhase(double t) throws InterruptedException {
      while (phaseT() < t) {
        Thread.sleep(Math.max(1, Math.min(1000, (long) ((t - phaseT()) * 1000))));
      }
    }

    /** A disturbance begins: replays and losses until {@link #endDisturbance} and its grace are attributed to it. */
    void beginDisturbance() {
      disturbances.incrementAndGet();
    }

    void endDisturbance() {
      disturbedUntil = Math.max(disturbedUntil, System.nanoTime() + GRACE_NANOS);
      disturbances.decrementAndGet();
    }

    /** After a membership loss: until then, replays are attributed to it. Losses never are: see {@link #injected}. */
    volatile long lossUntil;

    /** Within an injected fault or churn event, or its grace: what explains a membership loss. */
    boolean injected(long now) {
      return disturbances.get() > 0 || now <= disturbedUntil;
    }

    /** Within an injected disturbance or a membership loss, or their grace: what explains a replay. */
    boolean disturbed(long now) {
      return injected(now) || now <= lossUntil;
    }

    // ---------------- Flow events ----------------

    void onStep(long id, int step, long now) {
      Latencies interval = intervalLatency.get();
      boolean replay =
          ledger.step(
              id,
              step,
              now,
              latency -> {
                interval.firstStep(latency);
                Latencies phase = postWarmup();
                if (phase != null) {
                  phase.firstStep(latency);
                }
              });
      if (replay && !disturbed(now)) {
        if (unexplainedReplays.incrementAndGet() <= 100) {
          event("unexplained-replay", "flow " + id + " step " + step);
        }
      }
    }

    void onFinal(String flowId, long now, int slot) {
      finalSaves.incrementAndGet(slot);
      long id = SoakFlow.idOf(flowId);
      Latencies interval = intervalLatency.get();
      SoakLedger.Completion completion =
          ledger.completed(
              id,
              now,
              latency -> {
                interval.finish(latency);
                Latencies phase = postWarmup();
                if (phase != null) {
                  phase.finish(latency);
                }
              });
      if (completion != SoakLedger.Completion.FIRST && completion != SoakLedger.Completion.CONFIRMED) {
        event("completion-" + completion, flowId);
      }
    }

    /** The current phase's post-warm-up latencies, for A and D; null otherwise. */
    @Nullable Latencies postWarmup() {
      int index = phaseIndex;
      if (index != 0 && index != 3) {
        return null;
      }
      double t = phaseT();
      // The comparison's samples: after warm-up, before the phase's end and its drain, outside any disturbance
      if (t < warmup() || t > settings.phaseSeconds() || stopSubmitting.get() || disturbed(System.nanoTime())) {
        return null;
      }
      return phaseLatency.computeIfAbsent(SoakSchedule.Phase.values()[index], p -> new Latencies());
    }

    double warmup() {
      return Math.max(60, 300 * schedule.scale());
    }

    void onLost(String executor, String reason) {
      long now = System.nanoTime();
      if (reason.equals("CLOSED")) {
        event("node-closed", executor);
        return;
      }
      losses.incrementAndGet();
      // Only an injected fault or churn event explains a loss: otherwise each loss would explain the next
      boolean explained = injected(now);
      if (!explained) {
        unexplainedLosses.incrementAndGet();
      }
      // Replays follow a loss: the new owner resumes from the last checkpoint
      lossUntil = Math.max(lossUntil, now + GRACE_NANOS);
      event(explained ? "membership-lost" : "unexplained-membership-lost", executor + " " + reason);
    }

    /** Wakes every executor, at most once each {@link #NOTIFY_INTERVAL_NANOS}. */
    void notifyExecutors() {
      long now = System.nanoTime();
      if (now - lastNotify < NOTIFY_INTERVAL_NANOS) {
        return;
      }
      lastNotify = now;
      for (Slot slot : slots) {
        if (slot != null) {
          slot.wake();
        }
      }
    }

    /** A hint from {@code from}: wakes the other executors. Returns how many. */
    int hint(int from) {
      int asked = 0;
      for (Slot slot : slots) {
        if (slot != null && slot.index != from) {
          slot.wake();
          asked++;
        }
      }
      return asked;
    }

    // ---------------- Submissions ----------------

    void submitLoop() {
      int pacerPhase = -1;
      long episodeStart = -1;
      long lastPaused = 0;
      while (!stopSubmitting.get()) {
        int index = phaseIndex;
        if (index != pacerPhase) {
          SoakPacer old = pacer;
          if (old != null) {
            offeredBefore += old.offered();
            missedBefore += old.missed();
            pausedBefore += old.pausedSeconds();
            pausesBefore += old.pauses();
          }
          pacer = new SoakPacer(schedule, settings.rate(), settings.backlogLimit());
          pacerPhase = index;
        }
        int n = pacer.tick(phaseT(), ledger.outstanding(null));
        // An episode, not each tick: at the limit, submission stops and starts every few milliseconds
        long now = System.nanoTime();
        if (pacer.paused()) {
          if (episodeStart < 0) {
            episodeStart = now;
            event("submission-paused", "outstanding " + ledger.outstanding(null));
          }
          lastPaused = now;
        } else if (episodeStart >= 0 && now - lastPaused >= TimeUnit.SECONDS.toNanos(1)) {
          event(
              "submission-resumed",
              "after " + fmt((lastPaused - episodeStart) / 1e9) + " s, outstanding " + ledger.outstanding(null));
          episodeStart = -1;
        }
        for (int i = 0; i < n && !stopSubmitting.get(); i++) {
          long id = nextId.getAndIncrement();
          ledger.submitted(id, SoakLedger.Kind.HEALTHY, System.nanoTime());
          var unused = create(id, Instant.now());
        }
        try {
          Thread.sleep(10);
        } catch (InterruptedException e) {
          return;
        }
      }
    }

    long offered() {
      SoakPacer p = pacer;
      return offeredBefore + (p == null ? 0 : p.offered());
    }

    long missed() {
      SoakPacer p = pacer;
      return missedBefore + (p == null ? 0 : p.missed());
    }

    double paused() {
      SoakPacer p = pacer;
      return pausedBefore + (p == null ? 0 : p.pausedSeconds());
    }

    /**
     * Whether the Flow {@code id}'s record exists, asked of the endpoint its attempts used, through its creator's pool.
     * On Galera, a commit is visible at once on the member that committed it; another may not have applied it yet, and
     * would answer no for a Flow stored. An unknown outcome there leaves the INSERT committed on that member or not at
     * all, so its answer decides; a retry then goes to the same member, where a stored Flow fails it on the duplicate
     * key.
     */
    boolean recordExists(long id) throws Exception {
      return countOn(
              Objects.requireNonNull(creatorPools[settings.submitMember(id)]),
              "SELECT COUNT(*) FROM {flow} WHERE flow_id = '" + SoakFlow.flowId(id).id() + "'")
          > 0;
    }

    /** Creates the Flow {@code id}, due at {@code dueAt}: see {@link SoakCreations}. */
    CompletableFuture<Void> create(long id, Instant dueAt) {
      return creations.create(id, dueAt);
    }

    /**
     * One attempt of a creation, holding one of {@link #creating}'s permits while it lasts: through the creator of the
     * Flow's own endpoint ({@link Settings#submitMember}), every attempt alike, so a retry never moves.
     */
    CompletableFuture<?> attemptCreate(long id, Instant dueAt, int attempt) {
      int member = settings.submitMember(id);
      ClusterFlowCreator creator = Objects.requireNonNull(creators[member], "endpoint " + member + " has no creator");
      try {
        creating.acquire();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return CompletableFuture.failedFuture(e);
      }
      createAttempts.incrementAndGet(member);
      if (attempt == 0) {
        firstAttempts.incrementAndGet(member);
      }
      try {
        return creator
            .create(SoakFlow.flowId(id), new SoakFlow(id), dueAt)
            .whenComplete(
                (f, e) -> {
                  creating.release();
                  if (e != null) {
                    failedAttempts.incrementAndGet(member);
                  }
                });
      } catch (RuntimeException e) {
        creating.release();
        failedAttempts.incrementAndGet(member);
        throw e;
      }
    }

    // ---------------- Phases ----------------

    void runPhaseA(SoakSchedule.Phase phase) throws InterruptedException {
      sleepUntilPhase(settings.phaseSeconds());
      event("phase-end", phase.name());
    }

    /**
     * The coverage gap of a recovery measured over {@code cohort} Flows, or null if there is none: with no Flow held
     * off, its recovery would measure nothing, e.g. 0.1 s for row locks over targets all acquired before the lock.
     */
    static @Nullable String cohortGap(String what, long cohort) {
      return cohort > 0 ? null : what + ": no Flow in its cohort; recovery not measured";
    }

    /** Faults and churn events that didn't happen as specified, for the summary's coverage check. */
    final List<String> coverageGaps = Collections.synchronizedList(new ArrayList<>());

    void gap(String detail) {
      coverageGaps.add(phaseName() + " " + fmt(phaseT()) + " s: " + detail);
      event("coverage-gap", detail);
    }

    /** Each fault's reach, endpoint by endpoint, for the summary: partial coverage stays visible. */
    final List<String> memberCoverage = Collections.synchronizedList(new ArrayList<>());

    void coverage(String detail) {
      memberCoverage.add(phaseName() + " " + fmt(phaseT()) + " s: " + detail);
      event("fault-coverage", detail);
    }

    String executorReach() {
      return ClusterSoakIT.executorReach(settings);
    }

    void skipFault(String detail) {
      event("fault-skipped", detail);
      gap("skipped " + detail);
    }

    /** The last fault's recovery: true once recovered, false if it wasn't in 10 min. */
    volatile CompletableFuture<Boolean> recovery = CompletableFuture.completedFuture(true);

    void runPhaseB() throws Exception {
      for (SoakSchedule.Fault fault : schedule.faults()) {
        sleepUntilPhase(fault.start());
        // Never a fault before the last one's recovery: faults neither overlap nor compound
        if (!recovery.isDone() || !recovery.getNow(false)) {
          skipFault(
              fault.scenario() + " #" + fault.repetition() + ": the previous fault "
                  + (recovery.isDone() ? "didn't recover" : "hasn't recovered yet"));
          continue;
        }
        runFault(fault);
      }
      sleepUntilPhase(settings.phaseSeconds());
      event("phase-end", SoakSchedule.Phase.B_FAULTS.name());
    }

    /** Runs {@code fault}; returns its targets, which must complete, or null if it has none. */
    @Nullable long[] runFault(SoakSchedule.Fault fault) throws Exception {
      String name = fault.scenario() + " #" + fault.repetition();
      long durationMillis = (long) (fault.duration() * 1000);
      switch (fault.scenario()) {
        case F50_CHECKOUT, F90_CHECKOUT, REFUSED_INSERTS -> {
          SoakFaults.Mode mode =
              fault.scenario() == SoakSchedule.Scenario.REFUSED_INSERTS
                  ? SoakFaults.Mode.REFUSED_INSERTS
                  : SoakFaults.Mode.CHECKOUT;
          Targets targets = createTargets(fault.scenario().targets, SoakLedger.Kind.TARGET);
          if (targets.lowestKey < SoakFaults.KEY_FLOOR) {
            makeDue(targets);
            skipFault(name + ": target keys below " + SoakFaults.KEY_FLOOR + "; targets run unfaulted");
            recovery = watchRecovery(name, targets.ids);
            return targets.ids;
          }
          localFaults.arm(mode, targets.keys);
          ((ChildSlot) slots[settings.child()]).command("FAULT " + mode + " " + join(targets.keys));
          beginDisturbance();
          activeFault = fault.scenario().name();
          makeDue(targets);
          event("fault-start", name + ": " + targets.ids.length + " targets, " + mode);
          coverage(name + ": executor-side, every executor; " + executorReach());
          Thread.sleep(durationMillis);
          localFaults.heal();
          ((ChildSlot) slots[settings.child()]).command("HEAL");
          activeFault = "";
          endDisturbance();
          event("fault-end", name + ": " + localFaults.injected.get() + " statements faulted here so far");
          recovery = watchRecovery(name, targets.ids);
          return targets.ids;
        }
        case ROW_LOCKS -> {
          Targets targets = createTargets(fault.scenario().targets, SoakLedger.Kind.TARGET);
          beginDisturbance();
          activeFault = fault.scenario().name();
          makeDue(targets);
          RowLocks locks = lockRows(targets);
          if (locks == null) {
            activeFault = "";
            endDisturbance();
            skipFault(name + ": the rows couldn't be locked in " + LOCK_ATTEMPTS + " attempts; targets run unfaulted");
            recovery = watchRecovery(name, targets.ids);
            return targets.ids;
          }
          long[] heldMillis = new long[locks.holders().size()];
          boolean[] lost = new boolean[heldMillis.length];
          try {
            event(
                "fault-start",
                name + ": " + locks.rows() + " target rows locked on " + locks.holders().size() + " member(s) at attempt "
                    + locks.attempt() + "; " + locks.covered() + " of " + targets.ids.length
                    + " still SUBMITTED and unowned when locked");
            // Each holder is checked each second: on Galera a write certified on another member aborts it
            long start = System.nanoTime();
            long end = start + TimeUnit.MILLISECONDS.toNanos(durationMillis);
            while (System.nanoTime() < end) {
              Thread.sleep(Math.min(1000, Math.max(1, TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime()))));
              for (int i = 0; i < lost.length; i++) {
                if (lost[i]) {
                  continue;
                }
                try {
                  await(locks.holders().get(i).query(lockQuery(targets)).execute());
                  heldMillis[i] = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                } catch (Exception e) {
                  lost[i] = true;
                  event(
                      "row-lock-holder-lost",
                      name + ": member " + i + (heldMillis[i] == 0 ? " before its first check" : " after " + heldMillis[i] + " ms")
                          + ": " + e);
                }
              }
            }
          } finally {
            for (SqlConnection conn : locks.holders()) {
              try {
                await(conn.query("ROLLBACK").execute());
              } catch (Exception e) {
                // Lost already: recorded above
              }
              conn.close();
            }
            activeFault = "";
            endDisturbance();
          }
          StringBuilder heldFor = new StringBuilder();
          for (int i = 0; i < heldMillis.length; i++) {
            heldFor.append(i == 0 ? "" : ", ").append("member ").append(i).append(' ').append(heldMillis[i]).append(" ms");
          }
          // Held throughout on every member, over targets still eligible, or the fault wasn't what's specified: its
          // recovery isn't measured
          boolean held = true;
          for (boolean l : lost) {
            held &= !l;
          }
          // Locked rows of targets acquired already hold nothing off
          String empty =
              cohortGap(
                  name + " (" + locks.covered() + " of " + targets.ids.length + " targets still eligible when locked)",
                  locks.covered());
          boolean covered = held && empty == null;
          event("fault-end", name + ": held for " + heldFor + " of " + durationMillis + " ms" + (covered ? "" : "; incomplete"));
          coverage(name + ": row locks held on " + heldFor + (held ? ", every endpoint throughout" : "; PARTIAL"));
          if (!held) {
            gap(name + ": row locks not held throughout (" + heldFor + " of " + durationMillis + " ms); recovery not measured");
          }
          if (empty != null) {
            gap(empty);
          }
          recovery = watchRecovery(name, targets.ids, covered);
          return targets.ids;
        }
        case INVALID_RECORDS -> {
          Targets targets = createTargets(fault.scenario().targets, SoakLedger.Kind.INVALID);
          beginDisturbance();
          activeFault = fault.scenario().name();
          long made =
              await(
                      admin
                          .query(
                              TABLES.render(
                                  "UPDATE {flow} SET `at` = 'BEFORE_FLOW', execute_at = UTC_TIMESTAMP(3) - INTERVAL 1 HOUR"
                                      + " WHERE `status` = 'SUBMITTED' AND flow_key IN (" + join(targets.keys) + ")"))
                          .execute())
                  .rowCount();
          event("fault-start", name + ": " + made + " of " + targets.ids.length + " records made invalid, due first");
          long stepsBefore = ledger.invalidSteps.get();
          Thread.sleep(durationMillis);
          long unchanged =
              count(
                  "SELECT COUNT(*) FROM {flow} WHERE `status` = 'SUBMITTED' AND `at` = 'BEFORE_FLOW' AND `version` = 1"
                      + " AND flow_key IN (" + join(targets.keys) + ")");
          long locked =
              count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id IN (" + join(targets.keys) + ")");
          if (unchanged != targets.ids.length || locked != 0 || ledger.invalidSteps.get() != stepsBefore) {
            invalidRemovalFailures.add(
                "unchanged " + unchanged + " of " + targets.ids.length + ", resources " + locked + ", steps run "
                    + (ledger.invalidSteps.get() - stepsBefore));
          }
          long deleted =
              await(
                      admin
                          .query(
                              TABLES.render(
                                  "DELETE FROM {flow} WHERE `status` = 'SUBMITTED' AND `at` = 'BEFORE_FLOW' AND `version` = 1"
                                      + " AND flow_key IN (" + join(targets.keys) + ")"))
                          .execute())
                  .rowCount();
          for (long id : targets.ids) {
            ledger.removedInvalid(id);
          }
          activeFault = "";
          endDisturbance();
          event(
              "fault-end",
              name + ": verified unchanged " + unchanged + ", resources " + locked + ", removed " + deleted);
          recovery = CompletableFuture.completedFuture(true);
          return null;
        }
        case CONNECTION_CUT -> {
          // The killers' connections first, each verified: the fault is active only once they are
          List<SqlConnection> killers = killers();
          if (killers == null) {
            skipFault(name + ": no control connection to every member");
            return null;
          }
          beginDisturbance();
          activeFault = fault.scenario().name();
          event("fault-start", name + ": every connection of the soak's user killed, every 250 ms, on " + killers.size() + " member(s)");
          long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(durationMillis);
          long before = connectionsKilled.get();
          long[] killedBefore = new long[killers.size()];
          for (int m = 0; m < killers.size(); m++) {
            killedBefore[m] = killedByMember.get(m);
          }
          try {
            while (System.nanoTime() < end) {
              for (int m = 0; m < killers.size(); m++) {
                killOthers(killers.get(m), m);
              }
              Thread.sleep(250);
            }
          } finally {
            for (SqlConnection killer : killers) {
              killer.close();
            }
            activeFault = "";
            endDisturbance();
          }
          event("fault-end", name + ": " + (connectionsKilled.get() - before) + " connections killed");
          StringBuilder perMember = new StringBuilder();
          long[] killedNow = new long[killers.size()];
          for (int m = 0; m < killers.size(); m++) {
            killedNow[m] = killedByMember.get(m) - killedBefore[m];
            perMember.append(m == 0 ? "" : ", ").append("endpoint ").append(m).append(' ').append(killedNow[m]);
          }
          List<Integer> untouched = uncut(settings, killedNow);
          coverage(name + ": connections killed " + perMember + (untouched.isEmpty() ? "" : "; PARTIAL"));
          if (!untouched.isEmpty()) {
            gap(name + ": no connection killed on endpoints " + untouched + ", which the soak uses");
          }
          recovery = watchConnectionRecovery(name);
          return null;
        }
        default -> throw new IllegalStateException(fault.scenario().name());
      }
    }

    void killOthers(SqlConnection killer, int member) {
      try {
        RowSet<Row> rows =
            await(
                killer
                    .query(
                        "SELECT ID FROM information_schema.PROCESSLIST WHERE USER = SUBSTRING_INDEX(CURRENT_USER(), '@', 1)"
                            + " AND ID <> CONNECTION_ID()")
                    .execute());
        for (Row row : rows) {
          try {
            await(killer.query("KILL CONNECTION " + row.getLong(0)).execute());
            connectionsKilled.incrementAndGet();
            killedByMember.incrementAndGet(member);
          } catch (Exception e) {
            // Gone already
          }
        }
      } catch (Exception e) {
        event("anomaly", "killing connections: " + e);
      }
    }

    /** Fault targets: created not yet due, so nothing acquires them before the fault is armed. */
    record Targets(long[] ids, Set<Long> keys, long lowestKey) {}

    Targets createTargets(int n, SoakLedger.Kind kind) throws Exception {
      long[] ids = new long[n];
      List<CompletableFuture<Void>> created = new ArrayList<>();
      Instant later = Instant.now().plus(Duration.ofDays(1));
      for (int i = 0; i < n; i++) {
        ids[i] = nextId.getAndIncrement();
        created.add(create(ids[i], later));
      }
      CompletableFuture.allOf(created.toArray(new CompletableFuture<?>[0])).get(120, TimeUnit.SECONDS);
      List<String> flowIds = new ArrayList<>();
      for (long id : ids) {
        flowIds.add("'" + SoakFlow.flowId(id).id() + "'");
      }
      String in = String.join(",", flowIds);
      // Created through every endpoint, read on endpoint 0: on Galera, another member's may not be applied there yet
      long waited =
          BenchmarkEndpoints.awaitVisible(
              kind.name().toLowerCase(Locale.ROOT) + " targets",
              () -> count("SELECT COUNT(*) FROM {flow} WHERE flow_id IN (" + in + ")"),
              n);
      if (waited > 0) {
        event("targets-visibility-wait", n + " targets visible on endpoint 0 after " + waited + " ms");
      }
      RowSet<Row> rows =
          await(admin.query(TABLES.render("SELECT flow_key FROM {flow} WHERE flow_id IN (" + in + ")")).execute());
      Set<Long> keys = new HashSet<>();
      long lowest = Long.MAX_VALUE;
      for (Row row : rows) {
        long key = row.getLong(0);
        keys.add(key);
        lowest = Math.min(lowest, key);
      }
      if (keys.size() != n) {
        throw new IllegalStateException("created " + keys.size() + " of " + n + " targets");
      }
      long now = System.nanoTime();
      for (long id : ids) {
        ledger.submitted(id, kind, now);
      }
      return new Targets(ids, keys, lowest);
    }

    /** Makes {@code targets} due an hour ago: before every other Flow due, at the front of pick-up's order. */
    void makeDue(Targets targets) throws Exception {
      await(
          admin
              .query(
                  TABLES.render(
                      "UPDATE {flow} SET execute_at = UTC_TIMESTAMP(3) - INTERVAL 1 HOUR WHERE flow_key IN ("
                          + join(targets.keys) + ")"))
              .execute());
    }

    /** Records, in the background, when every target has completed. */
    CompletableFuture<Boolean> watchRecovery(String name, long[] ids) {
      return watchRecovery(name, ids, true);
    }

    /** As above; an unmeasured recovery, of a fault not fully applied, still gates the next fault. */
    CompletableFuture<Boolean> watchRecovery(String name, long[] ids, boolean measured) {
      CompletableFuture<Boolean> recovered = new CompletableFuture<>();
      long healed = System.nanoTime();
      AtomicReference<java.util.concurrent.ScheduledFuture<?>> self = new AtomicReference<>();
      self.set(
          timer.scheduleWithFixedDelay(
              () -> {
                long now = System.nanoTime();
                if (ledger.allCompleted(ids)) {
                  event(
                      measured ? "fault-recovered" : "fault-recovered-excluded",
                      name + ": every target completed " + fmt((now - healed) / 1e9) + " s after the fault ended"
                          + (measured ? "" : "; not a measurement: the fault wasn't fully applied"));
                  recovered.complete(true);
                  self.get().cancel(false);
                } else if (now - healed > TimeUnit.MINUTES.toNanos(10)) {
                  event("fault-not-recovered", name + ": targets outstanding 10 min after the fault ended");
                  recovered.complete(false);
                  self.get().cancel(false);
                }
              },
              100,
              100,
              TimeUnit.MILLISECONDS));
      return recovered;
    }

    static final long STABLE_NANOS = TimeUnit.SECONDS.toNanos(5);

    /**
     * Records, in the background, when the cluster is whole again: for {@link #STABLE_NANOS} without a break, every
     * executor has a node, every endpoint answers, the database has exactly one node mapping an executor (the lost
     * nodes' cleaned up), and Flows complete.
     */
    CompletableFuture<Boolean> watchConnectionRecovery(String name) {
      CompletableFuture<Boolean> recovered = new CompletableFuture<>();
      long healed = System.nanoTime();
      AtomicLong stableSince = new AtomicLong(-1);
      AtomicLong completionsAt = new AtomicLong();
      AtomicReference<java.util.concurrent.ScheduledFuture<?>> self = new AtomicReference<>();
      self.set(
          timer.scheduleWithFixedDelay(
              () -> {
                long now = System.nanoTime();
                boolean whole = true;
                for (Slot slot : slots) {
                  whole &= slot.hasNode();
                }
                if (whole) {
                  try {
                    whole = count("SELECT COUNT(*) FROM {executor_node}") == settings.executors();
                    for (Pool member : memberAdmins) {
                      whole &= await(member.query("SELECT 1").execute()).size() == 1;
                    }
                  } catch (Exception e) {
                    whole = false;
                  }
                }
                if (!whole) {
                  stableSince.set(-1);
                } else if (stableSince.get() < 0) {
                  stableSince.set(now);
                  completionsAt.set(ledger.completions.get());
                } else if (now - stableSince.get() >= STABLE_NANOS && ledger.completions.get() > completionsAt.get()) {
                  event(
                      "fault-recovered",
                      name + ": every executor has a node, every one of " + settings.members() + " endpoints answers, "
                          + settings.executors() + " node mappings and Flows complete, stable"
                          + " for 5 s from " + fmt((stableSince.get() - healed) / 1e9) + " s after the cut");
                  recovered.complete(true);
                  self.get().cancel(false);
                  return;
                }
                if (now - healed > TimeUnit.MINUTES.toNanos(10)) {
                  event("fault-not-recovered", name + ": 10 min after the cut");
                  recovered.complete(false);
                  self.get().cancel(false);
                }
              },
              500,
              500,
              TimeUnit.MILLISECONDS));
      return recovered;
    }

    static final int LOCK_ATTEMPTS = 5;

    /** The row-lock holders, one a member, each in a transaction holding every target's row. */
    record RowLocks(List<SqlConnection> holders, int attempt, long rows, long covered) {}

    String lockQuery(Targets targets) {
      return TABLES.render(
          "SELECT flow_key, `status` FROM {flow} WHERE flow_key IN (" + join(targets.keys) + ") ORDER BY flow_key FOR UPDATE");
    }

    /**
     * Locks every target's row on every member, all or nothing: an attempt that fails, e.g. chosen as a deadlock's
     * victim (1213) by an executor's acquisition, releases every holder before the next. Null after {@link
     * #LOCK_ATTEMPTS} attempts.
     */
    @Nullable RowLocks lockRows(Targets targets) throws InterruptedException {
      for (int attempt = 1; attempt <= LOCK_ATTEMPTS; attempt++) {
        List<SqlConnection> holders = new ArrayList<>();
        try {
          long rows = 0;
          long submitted = 0;
          for (Pool member : memberAdmins) {
            SqlConnection conn = await(member.getConnection());
            holders.add(conn);
            await(conn.query("SET SESSION innodb_lock_wait_timeout = 5").execute());
            await(conn.query("BEGIN").execute());
            RowSet<Row> locked = await(conn.query(lockQuery(targets)).execute());
            if (holders.size() == 1) {
              Set<Long> free = new HashSet<>();
              for (Row row : locked) {
                rows++;
                if ("SUBMITTED".equals(row.getString(1))) {
                  free.add(row.getLong(0));
                }
              }
              // Acquired between being made due and being locked: owned already, so not held off
              long owned =
                  free.isEmpty()
                      ? 0
                      : count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id IN (" + join(free) + ")");
              submitted = free.size() - owned;
            }
          }
          return new RowLocks(holders, attempt, rows, submitted);
        } catch (Exception e) {
          for (SqlConnection conn : holders) {
            try {
              await(conn.query("ROLLBACK").execute());
            } catch (Exception ignored) {
              // Its transaction ended with the failure
            }
            conn.close();
          }
          event("row-lock-attempt-failed", "attempt " + attempt + ": " + e);
          Thread.sleep(250L * attempt);
        }
      }
      return null;
    }

    /** One verified connection a member, opened in up to 10 attempts a second apart; null if any can't be. */
    @Nullable List<SqlConnection> killers() throws InterruptedException {
      List<SqlConnection> killers = new ArrayList<>();
      for (Pool member : killerPools) {
        SqlConnection killer = null;
        for (int attempt = 1; attempt <= 10 && killer == null; attempt++) {
          try {
            SqlConnection conn = await(member.getConnection());
            try {
              await(conn.query("SELECT CONNECTION_ID()").execute());
              killer = conn;
            } catch (Exception e) {
              conn.close();
              throw e;
            }
          } catch (Exception e) {
            event("control-connection-failed", "attempt " + attempt + ": " + e);
            Thread.sleep(1000);
          }
        }
        if (killer == null) {
          for (SqlConnection conn : killers) {
            conn.close();
          }
          return null;
        }
        killers.add(killer);
      }
      return killers;
    }

    void runPhaseC() throws Exception {
      int executors = settings.executors();
      int[] order = new int[executors];
      int first = new Random(settings.seed()).nextInt(executors);
      for (int i = 0; i < executors; i++) {
        order[i] = (first + i) % executors;
      }
      int graceful = 0;
      for (SoakSchedule.Churn churn : schedule.churn()) {
        sleepUntilPhase(churn.at());
        if (churn.forced()) {
          kill();
        } else {
          Slot slot = slots[order[graceful++ % executors]];
          beginDisturbance();
          long started = System.nanoTime();
          try {
            slot.restart();
          } finally {
            endDisturbance();
          }
          event("graceful-restart", slot.name() + " in " + fmt((System.nanoTime() - started) / 1e9) + " s");
        }
      }
      sleepUntilPhase(settings.phaseSeconds());
      event("phase-end", SoakSchedule.Phase.C_CHURN.name());
    }

    /** Forced termination of the child, once it owns work; then a new child, at once. */
    void kill() throws Exception {
      ChildSlot child = (ChildSlot) slots[settings.child()];
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      ChildSlot.Identity identity = ChildSlot.NONE;
      boolean established = false;
      while (System.nanoTime() < deadline) {
        identity = child.identity();
        // The node and its lock as last announced, current only if the child's state names the same node
        boolean current = !identity.equals(ChildSlot.NONE) && identity.nodeId().equals(child.stateNodeId());
        long owned =
            current ? count("SELECT COUNT(*) FROM {flocker_resource} WHERE lock_id = " + identity.lockId()) : 0;
        if (current && child.running() > 0 && owned > 0 && identity.equals(child.identity())) {
          established = true;
          break;
        }
        Thread.sleep(50);
      }
      if (!established) {
        // Never a kill whose victim's work can't be named: its recovery couldn't be measured
        gap(
            "forced termination skipped: no live identity owning work in 30 s (announced " + identity + ", state node "
                + child.stateNodeId() + ", running " + child.running() + ")");
        event("forced-termination-skipped", child.name() + ": no live identity owning work in 30 s");
        return;
      }
      long lockId = identity.lockId();
      String nodeId = identity.nodeId();
      List<Long> keys = new ArrayList<>();
      if (lockId != 0) {
        for (Row row :
            await(
                admin
                    .query(TABLES.render("SELECT resource_id FROM {flocker_resource} WHERE lock_id = " + lockId))
                    .execute())) {
          keys.add(row.getLong(0));
        }
      }
      int running = child.running();
      beginDisturbance();
      long at = System.nanoTime();
      child.kill();
      killed.incrementAndGet();
      event(
          keys.isEmpty() ? "forced-termination-idle" : "forced-termination",
          child.name() + " node " + nodeId + " lock " + lockId + ", running " + running + ", owned " + keys.size());
      child.start();
      event(
          "child-restarted",
          child.name() + " in " + fmt((System.nanoTime() - at) / 1e9) + " s, node " + child.identity().nodeId());
      // The Flows it owned finished before it was killed: no reacquisition to measure
      String empty = cohortGap("forced termination of " + nodeId, keys.size());
      if (empty != null) {
        gap(empty);
      }
      watchKillRecovery(nodeId, lockId, keys, at, empty == null);
    }

    /** Records, in the background, the voters' cleanup of the killed node, the reacquisition and completion of its Flows. */
    void watchKillRecovery(String nodeId, long lockId, List<Long> keys, long at, boolean measured) {
      AtomicReference<java.util.concurrent.ScheduledFuture<?>> self = new AtomicReference<>();
      AtomicBoolean cleaned = new AtomicBoolean();
      AtomicBoolean reacquired = new AtomicBoolean();
      String in = keys.isEmpty() ? "-1" : join(keys);
      self.set(
          timer.scheduleWithFixedDelay(
              () -> {
                try {
                  long now = System.nanoTime();
                  if (!cleaned.get()
                      && count("SELECT COUNT(*) FROM {executor_node} WHERE ephemeral_node_id = '" + nodeId + "'") == 0
                      && count("SELECT COUNT(*) FROM {flocker_resource} WHERE lock_id = " + lockId) == 0) {
                    cleaned.set(true);
                    event("voter-cleanup", nodeId + " " + fmt((now - at) / 1e9) + " s after the termination");
                  }
                  if (cleaned.get()
                      && !reacquired.get()
                      && count("SELECT COUNT(*) FROM {flocker_resource} WHERE lock_id IS NULL AND resource_id IN (" + in + ")") == 0) {
                    reacquired.set(true);
                    event(measured ? "reacquired" : "reacquired-excluded", nodeId + "'s " + keys.size() + " Flows owned or finished " + fmt((now - at) / 1e9) + " s after");
                  }
                  if (reacquired.get()
                      && count("SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id IN (" + in + ")") == 0) {
                    event(measured ? "kill-recovered" : "kill-recovered-excluded", nodeId + "'s Flows all finished " + fmt((now - at) / 1e9) + " s after");
                    endDisturbance();
                    self.get().cancel(false);
                  } else if (now - at > TimeUnit.MINUTES.toNanos(10)) {
                    event("kill-not-recovered", nodeId + ": 10 min after the termination");
                    endDisturbance();
                    self.get().cancel(false);
                  }
                } catch (Exception e) {
                  // The next tick tries again
                }
              },
              250,
              250,
              TimeUnit.MILLISECONDS));
    }

    // ---------------- Drain ----------------

    /** Waits, bounded, for every Flow that must complete to complete; returns whether they did. */
    boolean drain() throws Exception {
      long started = System.nanoTime();
      long deadline = started + TimeUnit.SECONDS.toNanos(settings.drainSeconds());
      long lastReconcile = 0;
      while (System.nanoTime() < deadline) {
        long left = ledger.outstanding(SoakLedger.Kind.HEALTHY) + ledger.outstanding(SoakLedger.Kind.TARGET);
        if (left == 0) {
          event("drained", "in " + fmt((System.nanoTime() - started) / 1e9) + " s");
          return true;
        }
        if (System.nanoTime() - lastReconcile > TimeUnit.SECONDS.toNanos(10)) {
          reconcileOutstanding();
          lastReconcile = System.nanoTime();
        }
        Thread.sleep(500);
      }
      reconcileOutstanding();
      long left = ledger.outstanding(SoakLedger.Kind.HEALTHY) + ledger.outstanding(SoakLedger.Kind.TARGET);
      event(left == 0 ? "drained" : "drain-timeout", left + " outstanding after " + settings.drainSeconds() + " s");
      return left == 0;
    }

    /** Outstanding Flows the database has FINISHED, whose final save's event was lost, e.g. its outcome unknown. */
    void reconcileOutstanding() {
      for (SoakLedger.Kind kind : List.of(SoakLedger.Kind.HEALTHY, SoakLedger.Kind.TARGET)) {
        List<Long> ids = ledger.outstandingIds(kind, 1000);
        if (ids.isEmpty()) {
          continue;
        }
        List<String> flowIds = new ArrayList<>();
        for (long id : ids) {
          flowIds.add("'" + SoakFlow.flowId(id).id() + "'");
        }
        try {
          for (Row row :
              await(
                  admin
                      .query(
                          TABLES.render(
                              "SELECT flow_id FROM {flow} WHERE `status` = 'FINISHED' AND flow_id IN ("
                                  + String.join(",", flowIds) + ")"))
                      .execute())) {
            reconcile(row.getString(0));
          }
        } catch (Exception e) {
          event("anomaly", "reconciling: " + e);
        }
      }
    }

    void reconcile(String flowId) {
      long id = SoakFlow.idOf(flowId);
      SoakLedger.Completion completion = id < 0 ? null : ledger.reconciled(id, System.nanoTime());
      if (completion == SoakLedger.Completion.UNEXPECTED) {
        event("completion-UNEXPECTED", flowId + " FINISHED by its record");
      }
      if (completion == SoakLedger.Completion.FIRST) {
        reconciled.incrementAndGet();
      }
    }

    // ---------------- Purge ----------------

    void purgeSafely() {
      try {
        purge();
      } catch (Exception e) {
        event("anomaly", "purge: " + e);
      }
    }

    /**
     * Deletes, in bounded batches, finished records past retention, each verified as completed first. Skips the records
     * of Flows whose creation is still pending ({@link SoakCreations#isPending}): its next existence check must find
     * the record, or the Flow would be created again.
     */
    void purge() throws Exception {
      long started = System.nanoTime();
      SoakPurge.Result result =
          purger.run(
              (afterKey, limit) -> {
                List<SoakPurge.Candidate> candidates = new ArrayList<>();
                for (Row row :
                    await(
                        admin
                            .query(
                                TABLES.render(
                                    "SELECT flow_key, flow_id FROM {flow} WHERE flow_key > " + afterKey
                                        + " AND `status` = 'FINISHED' AND updated_at < UTC_TIMESTAMP(3) - INTERVAL "
                                        + RETENTION_SECONDS + " SECOND ORDER BY flow_key LIMIT " + limit))
                            .execute())) {
                  candidates.add(new SoakPurge.Candidate(row.getLong(0), row.getString(1)));
                }
                return candidates;
              },
              candidate -> SoakPurge.deletable(candidate, creations, ledger, this::reconcile),
              keys ->
                  await(
                          admin
                              .query(
                                  TABLES.render(
                                      "DELETE FROM {flow} WHERE `status` = 'FINISHED' AND flow_key IN (" + join(keys) + ")"))
                              .execute())
                      .rowCount(),
              PURGE_BATCH,
              System::nanoTime,
              started + TimeUnit.SECONDS.toNanos(10));
      purged.addAndGet(result.deleted());
      purgeSkipped.addAndGet(result.skipped());
      purgeNanos.addAndGet(System.nanoTime() - started);
    }

    // ---------------- Reports ----------------

    void reportSafely() {
      try {
        report();
      } catch (Exception e) {
        event("anomaly", "report: " + e);
      }
    }

    long lastReport = origin;
    long lastGcCount;
    long lastGcMillis;
    long lastCompletions;
    long lastSubmitted;
    long lastOffered;
    long lastMissed;
    double lastPaused;
    long lastPurged;
    long lastPurgeNanos;
    long lastFallback;
    long lastLosses;
    /** Per slot, its executors' starts and fallback attempts, by generation. */
    final SoakCounter[] startCounters;
    final SoakCounter[] fallbackCounters;
    final Map<Integer, Long> lastWins = new HashMap<>();

    synchronized void report() throws Exception {
      long now = System.nanoTime();
      double interval = Math.max(1e-3, (now - lastReport) / 1e9);
      lastReport = now;
      Report merged = new Report();
      Report[] perSlot = new Report[settings.executors()];
      boolean complete = true;
      for (Slot slot : slots) {
        Report r = slot.report();
        perSlot[slot.index] = r;
        complete &= r.available;
        for (Map.Entry<String, long[]> e : r.stats.entrySet()) {
          long[] m = merged.stats.computeIfAbsent(e.getKey(), k -> new long[] {0, 0, Long.MIN_VALUE});
          m[0] += e.getValue()[0];
          m[1] += e.getValue()[1];
          m[2] = Math.max(m[2], e.getValue()[2]);
        }
      }
      if (!complete) {
        childReportsMissed.incrementAndGet();
      }
      Latencies latency = intervalLatency.getAndSet(new Latencies());
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("time_utc", Instant.now());
      row.put("elapsed_s", fmt(elapsed()));
      row.put("phase", phaseName());
      row.put("phase_t_s", fmt(phaseT()));
      row.put("warmup", phaseT() < warmup() ? 1 : 0);
      row.put("interval_s", fmt(interval));
      row.put("reports_complete", complete ? 1 : 0);
      long offered = offered();
      long submitted = ledger.submitted.get();
      long completions = ledger.completions.get();
      long missed = missed();
      double paused = paused();
      row.put("offered", offered - lastOffered);
      row.put("offered_per_s", fmt((offered - lastOffered) / interval));
      row.put("submitted", submitted - lastSubmitted);
      row.put("submitted_per_s", fmt((submitted - lastSubmitted) / interval));
      row.put("missed", missed - lastMissed);
      row.put("paused_s", fmt(paused - lastPaused));
      row.put("completed", completions - lastCompletions);
      row.put("completed_per_s", fmt((completions - lastCompletions) / interval));
      long transitions = merged.count("write-transition");
      long checkpoints =
          merged.count("write|UPDATE|COMMITTED")
              + merged.count("write|FINAL|COMMITTED")
              + merged.count("acquisition-first-checkpoint|ACQUIRED");
      row.put("transitions", transitions);
      row.put("transitions_unknown", merged.count("write-transition-unknown"));
      row.put("transitions_per_s", fmt(transitions / interval));
      row.put("checkpoints", checkpoints);
      row.put("checkpoints_per_s", fmt(checkpoints / interval));
      add("transitions", transitions);
      add("transitions_unknown", merged.count("write-transition-unknown"));
      long checkpointsUnknown =
          merged.count("write|UPDATE|OUTCOME_UNKNOWN")
              + merged.count("write|FINAL|OUTCOME_UNKNOWN")
              + merged.count("acquisition-first-checkpoint|OUTCOME_UNKNOWN");
      add("checkpoints_unknown", checkpointsUnknown);
      add("checkpoints", checkpoints);
      long outstanding = ledger.outstanding(null);
      row.put("outstanding", outstanding);
      row.put("outstanding_targets", ledger.outstanding(SoakLedger.Kind.TARGET));
      row.put("outstanding_invalid", ledger.outstanding(SoakLedger.Kind.INVALID));
      long oldest = ledger.oldestDue();
      row.put("oldest_outstanding_s", oldest == Long.MAX_VALUE ? "0" : fmt((now - oldest) / 1e9));
      percentiles(row, "first_step", latency.firstStep, latency.firstStepMax.get());
      percentiles(row, "finish", latency.finish, latency.finishMax.get());
      int members = settings.members();
      long[] memberStarts = new long[members];
      boolean[] memberStartsKnown = new boolean[members];
      Arrays.fill(memberStartsKnown, true);
      for (int i = 0; i < settings.executors(); i++) {
        Report r = perSlot[i];
        long wins = r.count("acquisition|ACQUIRED");
        long startsNow = increase(startCounters[i], r, "starts");
        int m = settings.memberOfSlot(i);
        if (r.available) {
          memberStarts[m] += startsNow;
        } else {
          memberStartsKnown[m] = false;
        }
        row.put("e" + i + "_starts", r.available ? startsNow : "");
        row.put("e" + i + "_wins", r.available ? wins : "");
        row.put("e" + i + "_max_gap_s", r.available ? fmt(r.gauge("max_gap_ms") / 1000.0) : "");
        row.put("e" + i + "_running", r.available ? r.gauge("running") : "");
      }
      // Per endpoint: creator side by the Flow's endpoint, executor side by the executor's
      int[] placed = settings.endpoints().executorsPerMember(settings.executors());
      long[] finals = new long[members];
      for (int i = 0; i < settings.executors(); i++) {
        long f = finalSaves.get(i);
        finals[settings.memberOfSlot(i)] += f - lastFinalSaves.getOrDefault(i, 0L);
        lastFinalSaves.put(i, f);
      }
      for (int m = 0; m < members; m++) {
        long first = firstAttempts.get(m);
        long failed = failedAttempts.get(m);
        row.put("m" + m + "_executors", placed[m]);
        row.put("m" + m + "_submitted", first - lastFirstAttempts.getOrDefault(m, 0L));
        row.put("m" + m + "_create_failures", failed - lastFailedAttempts.getOrDefault(m, 0L));
        row.put("m" + m + "_starts", memberStartsKnown[m] ? memberStarts[m] : "");
        row.put("m" + m + "_completions", finals[m]);
        lastFirstAttempts.put(m, first);
        lastFailedAttempts.put(m, failed);
        memberCumulative(m, "starts", memberStarts[m]);
        if (!memberStartsKnown[m]) {
          memberCumulative(m, "starts_missing_reports", 1);
        }
      }
      // Writes that didn't commit, every kind: a step whose save failed runs again from its checkpoint
      for (String outcome : WRITE_FAILURES) {
        String suffix = "|" + outcome;
        row.put(
            "write_" + outcome.toLowerCase(Locale.ROOT),
            merged.countWhere(k -> k.startsWith("write|") && k.endsWith(suffix)));
      }
      row.put("candidate_reads", merged.countWhere(k -> k.startsWith("candidate-query|")));
      row.put("candidate_read_failures", merged.count("candidate-query|FAILED"));
      row.put("acquisition_attempts", merged.countWhere(k -> k.startsWith("acquisition|")));
      for (String outcome :
          List.of("ACQUIRED", "TAKEN_BY_ANOTHER", "NOT_RUNNING", "FAILED", "CONFLICT", "OUTCOME_UNKNOWN", "LOCK_GONE")) {
        row.put("acq_" + outcome.toLowerCase(Locale.ROOT), merged.count("acquisition|" + outcome));
      }
      for (String failureClass : List.of("INFRASTRUCTURE", "INVALID_RECORD", "UNCLASSIFIED")) {
        row.put("failure_" + failureClass.toLowerCase(Locale.ROOT), merged.count("acquisition-failure|" + failureClass));
      }
      long fallback = 0;
      for (int i = 0; i < settings.executors(); i++) {
        if (perSlot[i].available) {
          fallback += increase(fallbackCounters[i], perSlot[i], "fallback_attempts");
        }
      }
      row.put("fallback_attempts", fallback);
      row.put(
          "discarded_connections",
          merged.countWhere(k -> k.startsWith("tx-connection|") && !k.endsWith("|RETURNED")));
      row.put("backoff_waits", merged.count("pickup-backoff"));
      row.put("backoff_ms", merged.sum("pickup-backoff-millis"));
      add("backoff_ms", merged.sum("pickup-backoff-millis"));
      row.put("cum_backoff_ms", cumulative.getOrDefault("backoff_ms", 0L));
      row.put("flow_deferrals", merged.count("flow-deferral"));
      long deferred = 0;
      long deferredPeak = 0;
      long streaks = 0;
      long streakPeak = 0;
      long invalidDeferred = 0;
      for (Report r : perSlot) {
        deferred += r.gauge("failing_deferred");
        deferredPeak = Math.max(deferredPeak, r.gauge("peak_failing_deferred"));
        streaks += r.gauge("failure_streaks");
        streakPeak = Math.max(streakPeak, r.gauge("peak_failure_streaks"));
        invalidDeferred += r.gauge("invalid_deferred");
      }
      row.put("deferral_map", deferred);
      row.put("deferral_map_peak", deferredPeak);
      row.put("failure_streaks", streaks);
      row.put("failure_streaks_peak", streakPeak);
      row.put("invalid_deferred", invalidDeferred);
      long lostNow = losses.get();
      row.put("membership_losses", lostNow - lastLosses);
      lastLosses = lostNow;
      row.put("cum_membership_losses", lostNow);
      row.put("abandoned", merged.countWhere(k -> k.contains("abandon") || k.contains("ABANDON")));
      row.put("anomalies", merged.countWhere(k -> k.startsWith("anomaly|")));
      row.put("ownership_lost", merged.countWhere(k -> k.startsWith("ownership-lost|")));
      row.put("cum_replays", ledger.replays.get());
      row.put("cum_unexplained_replays", unexplainedReplays.get());
      row.put("cum_late_steps", ledger.lateSteps.get());
      row.put("cum_duplicates", ledger.duplicates.get());
      row.put("cum_unexpected", ledger.unexpected.get());
      row.put("cum_invalid_steps", ledger.invalidSteps.get());
      row.put("cum_reconciled", reconciled.get());
      row.put("cum_submitted", submitted);
      row.put("cum_completed", completions);
      row.put("cum_offered", offered);
      row.put("cum_missed", missed);
      row.put("cum_submit_failures", creations.failures.get());
      row.put("cum_submit_retries", creations.retries.get());
      row.put("creations_pending", creations.pending());
      row.put("cum_recreations_prevented", creations.recreationsPrevented.get());
      MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
      row.put("heap_used_mb", heap.getUsed() / 1048576);
      row.put("heap_committed_mb", heap.getCommitted() / 1048576);
      long afterGc = afterGcBytes();
      row.put("old_gen_after_gc_mb", afterGc < 0 ? "" : afterGc / 1048576);
      long gcCount = 0;
      long gcMillis = 0;
      for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
        gcCount += Math.max(0, gc.getCollectionCount());
        gcMillis += Math.max(0, gc.getCollectionTime());
      }
      row.put("gc_count", gcCount - lastGcCount);
      row.put("gc_ms", gcMillis - lastGcMillis);
      lastGcCount = gcCount;
      lastGcMillis = gcMillis;
      long checkoutMax = 0;
      for (Map.Entry<String, long[]> e : merged.stats.entrySet()) {
        if (e.getKey().startsWith("tx-checkout|")) {
          checkoutMax = Math.max(checkoutMax, e.getValue()[2]);
        }
      }
      row.put("tx_checkout_max_ms", fmt(checkoutMax / 1e6));
      row.put("tx_checkout_mean_ms", fmt(meanOf(merged, "tx-checkout|") / 1e6));
      databaseRow(row);
      long purgedNow = purged.get();
      long purgeNanosNow = purgeNanos.get();
      row.put("purged", purgedNow - lastPurged);
      row.put("cum_purged", purgedNow);
      row.put("cum_purge_skipped", purgeSkipped.get());
      row.put("purge_ms", fmt((purgeNanosNow - lastPurgeNanos) / 1e6));
      lastPurged = purgedNow;
      lastPurgeNanos = purgeNanosNow;
      row.put("fault_active", activeFault);
      row.put("disturbed", disturbed(now) ? 1 : 0);
      row.put("children_killed", killed.get());
      writeRow(row);
      records.add(
          new IntervalRecord(
              phaseIndex,
              // Wholly inside the phase after its warm-up: never a drain's or shutdown's interval
              phaseT() - interval >= warmup() && phaseT() <= settings.phaseSeconds() + 1 && !stopSubmitting.get(),
              completions - lastCompletions,
              offered - lastOffered,
              interval,
              outstanding,
              afterGc,
              maxGap(perSlot),
              checkoutMax,
              disturbed(now),
              complete));
      lastCompletions = completions;
      lastSubmitted = submitted;
      lastOffered = offered;
      lastMissed = missed;
      lastPaused = paused;
    }

    void add(String key, long amount) {
      cumulative.merge(key, amount, Long::sum);
    }

    /** Endpoint {@code member}'s cumulative {@code key}, for the summary. */
    void memberCumulative(int member, String key, long amount) {
      cumulative.merge("m" + member + "_" + key, amount, Long::sum);
    }

    long memberTotal(int member, String key) {
      return cumulative.getOrDefault("m" + member + "_" + key, 0L);
    }

    final Map<Integer, Long> lastFirstAttempts = new HashMap<>();
    final Map<Integer, Long> lastFailedAttempts = new HashMap<>();
    final Map<Integer, Long> lastFinalSaves = new HashMap<>();

    static long maxGap(Report[] reports) {
      long max = 0;
      for (Report r : reports) {
        if (r.available) {
          max = Math.max(max, r.gauge("max_gap_ms"));
        }
      }
      return max;
    }

    static double meanOf(Report report, String prefix) {
      long count = 0;
      long sum = 0;
      for (Map.Entry<String, long[]> e : report.stats.entrySet()) {
        if (e.getKey().startsWith(prefix)) {
          count += e.getValue()[0];
          sum += e.getValue()[1];
        }
      }
      return count == 0 ? 0 : (double) sum / count;
    }

    void percentiles(Map<String, Object> row, String name, RawHistogram histogram, long max) {
      boolean any = histogram.count() > 0;
      row.put(name + "_p50_ms", any ? fmt(histogram.percentileMillis(50)) : "");
      row.put(name + "_p95_ms", any ? fmt(histogram.percentileMillis(95)) : "");
      row.put(name + "_p99_ms", any ? fmt(histogram.percentileMillis(99)) : "");
      row.put(name + "_max_ms", any ? fmt(max / 1e6) : "");
    }

    /** The tenured pools' usage after their last collection: no collection is forced. -1 if none is observable. */
    static long afterGcBytes() {
      long total = -1;
      for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
        if (pool.getType() != MemoryType.HEAP) {
          continue;
        }
        String name = pool.getName().toLowerCase(Locale.ROOT);
        if (!(name.contains("old") || name.contains("tenured"))) {
          continue;
        }
        MemoryUsage usage = pool.getCollectionUsage();
        if (usage != null) {
          total = Math.max(0, total) + usage.getUsed();
        }
      }
      return total;
    }

    void databaseRow(Map<String, Object> row) {
      Map<String, Long> status = new TreeMap<>();
      try {
        for (Row r :
            await(admin.query(TABLES.render("SELECT `status`, COUNT(*) FROM {flow} GROUP BY `status`")).execute())) {
          status.put(r.getString(0), r.getLong(1));
        }
        Row resources =
            await(
                    admin
                        .query(TABLES.render("SELECT COUNT(*), COALESCE(SUM(lock_id IS NOT NULL), 0) FROM {flocker_resource}"))
                        .execute())
                .iterator()
                .next();
        row.put("db_ok", 1);
        row.put("db_submitted", status.getOrDefault("SUBMITTED", 0L));
        row.put("db_running", status.getOrDefault("RUNNING", 0L));
        row.put("db_finished", status.getOrDefault("FINISHED", 0L));
        row.put("db_failed", status.getOrDefault("FAILED", 0L));
        row.put("db_resources", resources.getLong(0));
        row.put("db_locked_resources", resources.getLong(1));
        row.put("db_locks", count("SELECT COUNT(*) FROM {flocker_lock}"));
        row.put("db_node_mappings", count("SELECT COUNT(*) FROM {executor_node}"));
      } catch (Exception e) {
        row.put("db_ok", 0);
        for (String c :
            List.of(
                "db_submitted", "db_running", "db_finished", "db_failed", "db_resources", "db_locked_resources",
                "db_locks", "db_node_mappings")) {
          row.put(c, "");
        }
      }
      connectionsRow(row);
    }

    /** Each endpoint's last status counters, by name, for the interval's increase. */
    final Map<Integer, Map<String, Long>> lastStatus = new HashMap<>();

    static final List<String> MEMBER_STATUS_COLUMNS =
        List.of("threads_connected", "connection_limit_errors", "cert_failures", "bf_aborts");

    /**
     * Connections on every endpoint, the connections each refused at its limit in the interval, and on Galera its
     * certification failures and brute-force aborts: a refused connection fails whatever needed it, a write among
     * them, whose step then runs again. An endpoint that doesn't answer, or isn't Galera, leaves its cells empty; a
     * counter that went down, the server restarted, counts from the restart.
     */
    /** Endpoint {@code i}'s connection and conflict counters, by lower-case name; those it has. */
    Map<String, Long> memberStatus(int i) throws Exception {
      Map<String, Long> status = new HashMap<>();
      for (Row r :
          await(
              memberAdmins
                  .get(i)
                  .query(
                      "SHOW GLOBAL STATUS WHERE Variable_name IN ('Threads_connected',"
                          + " 'Connection_errors_max_connections', 'wsrep_local_cert_failures',"
                          + " 'wsrep_local_bf_aborts')")
                  .execute())) {
        status.put(r.getString(0).toLowerCase(Locale.ROOT), Long.parseLong(r.getString(1)));
      }
      return status;
    }

    /**
     * Every endpoint's counters before any executor or submission starts: the first interval's increases count from
     * here, startup's included. An endpoint that doesn't answer has no baseline: its first increases are unknown.
     */
    void baselineStatus() {
      for (int i = 0; i < memberAdmins.size(); i++) {
        try {
          lastStatus.put(i, memberStatus(i));
        } catch (Exception e) {
          event("status-baseline-missing", "endpoint " + i + ": " + e);
        }
      }
    }

    void connectionsRow(Map<String, Object> row) {
      long threads = 0;
      long refused = 0;
      boolean all = true;
      boolean refusedKnown = true;
      for (int i = 0; i < memberAdmins.size(); i++) {
        Map<String, Long> status;
        try {
          status = memberStatus(i);
        } catch (Exception e) {
          all = false;
          refusedKnown = false;
          for (String c : MEMBER_STATUS_COLUMNS) {
            row.put("m" + i + "_" + c, "");
          }
          // Its increase over this interval is counted in the next it answers, from the last values it gave
          continue;
        }
        Map<String, Long> previous = lastStatus.put(i, status);
        long connected = status.getOrDefault("threads_connected", 0L);
        threads += connected;
        row.put("m" + i + "_threads_connected", connected);
        String[][] counters = {
          {"connection_errors_max_connections", "connection_limit_errors"},
          {"wsrep_local_cert_failures", "cert_failures"},
          {"wsrep_local_bf_aborts", "bf_aborts"}
        };
        for (String[] c : counters) {
          Long now = status.get(c[0]);
          if (now == null) {
            row.put("m" + i + "_" + c[1], "");
            continue;
          }
          Long before = previous == null ? null : previous.get(c[0]);
          Long increase = counterIncrease(before, now);
          if (increase == null) {
            // No baseline: what happened before now isn't known, which 0 would hide
            row.put("m" + i + "_" + c[1], "");
            memberCumulative(i, c[1] + "_unknown", 1);
            if (c[1].equals("connection_limit_errors")) {
              refusedKnown = false;
            }
            continue;
          }
          row.put("m" + i + "_" + c[1], increase);
          memberCumulative(i, c[1], increase);
          if (c[1].equals("connection_limit_errors")) {
            refused += increase;
          }
        }
      }
      row.put("db_threads_connected", all ? threads : "");
      row.put("db_connection_limit_errors", refusedKnown ? refused : "");
    }

    /** {@code member}'s total of {@code counter}, with "at least" when an interval's increase wasn't known. */
    String counterTotal(int member, String counter) {
      long unknown = memberTotal(member, counter + "_unknown");
      return memberTotal(member, counter) + (unknown > 0 ? " (at least: " + unknown + " intervals unknown)" : "");
    }

    int plannedConnections(int member) {
      return ClusterSoakIT.plannedConnections(settings, member);
    }

    /** Each member's connection limits, in settings.txt, and an event if a limit leaves little room. */
    void checkConnectionLimits() throws Exception {
      try (Writer w =
          new BufferedWriter(
              new OutputStreamWriter(
                  Files.newOutputStream(
                      settings.output().resolve("settings.txt"), java.nio.file.StandardOpenOption.APPEND),
                  StandardCharsets.UTF_8))) {
        for (int i = 0; i < memberAdmins.size(); i++) {
          Row r =
              await(memberAdmins.get(i).query("SELECT @@max_connections, @@max_user_connections").execute())
                  .iterator()
                  .next();
          long max = r.getLong(0);
          long perUser = r.getLong(1);
          int planned = plannedConnections(i);
          w.write(
              "member " + i + ": max_connections=" + max + " max_user_connections=" + perUser
                  + " soak_connections_at_most=" + planned + "\n");
          long limit = perUser > 0 ? Math.min(max, perUser) : max;
          if (limit < 2L * planned) {
            event(
                "connection-limit-low",
                "member " + i + ": limit " + limit + " for at most " + planned + " soak connections; reconnections"
                    + " after a cut or a restart can exceed it, and each refused connection fails what needed it");
          }
        }
      }
    }

    void writeRow(Map<String, Object> row) throws IOException {
      if (!row.keySet().equals(new java.util.LinkedHashSet<>(columns))) {
        Set<String> missing = new HashSet<>(columns);
        missing.removeAll(row.keySet());
        Set<String> extra = new HashSet<>(row.keySet());
        extra.removeAll(columns);
        throw new IllegalStateException("columns differ: missing " + missing + ", extra " + extra);
      }
      List<String> values = new ArrayList<>();
      for (String column : columns) {
        values.add(csvQuote(String.valueOf(row.get(column))));
      }
      intervals.write(String.join(",", values) + "\n");
      intervals.flush();
    }

    // ---------------- Checks and summary ----------------

    List<Check> checks(boolean drained) throws Exception {
      List<Check> checks = new ArrayList<>();
      long left = ledger.outstanding(SoakLedger.Kind.HEALTHY) + ledger.outstanding(SoakLedger.Kind.TARGET);
      checks.add(
          new Check(
              "no lost Flows",
              left == 0 && drained ? Status.PASS : Status.FAIL,
              left + " healthy or target Flows outstanding after the drain; " + ledger.completions.get() + " completed, "
                  + reconciled.get() + " of them by their record, " + ledger.confirmedLate.get()
                  + " of those confirmed by their final save's event afterwards"));
      checks.add(
          new Check(
              "no duplicate completions",
              ledger.duplicates.get() == 0 ? Status.PASS : Status.FAIL,
              ledger.duplicates.get() + " duplicate final saves committed"));
      checks.add(
          new Check(
              "no unexpected completions",
              ledger.unexpected.get() == 0 ? Status.PASS : Status.FAIL,
              ledger.unexpected.get() + " final saves of invalid records or unknown ids"));
      checks.add(
          new Check(
              "invalid records never ran",
              ledger.invalidSteps.get() == 0 && invalidRemovalFailures.isEmpty() ? Status.PASS : Status.FAIL,
              ledger.invalidSteps.get() + " steps of invalid records; " + ledger.removedInvalid.get() + " removed; "
                  + invalidRemovalFailures));
      checks.add(
          new Check(
              "every submission accounted for",
              ledger.submitted.get() == ledger.completions.get() + ledger.removedInvalid.get() + ledger.outstanding(null)
                  ? Status.PASS
                  : Status.FAIL,
              ledger.submitted.get() + " submitted = " + ledger.completions.get() + " completed + "
                  + ledger.removedInvalid.get() + " invalid removed + " + ledger.outstanding(null) + " outstanding; "
                  + creations.failures.get() + " submissions known to have failed, not counted"));
      checks.add(
          new Check(
              "replays attributable",
              unexplainedReplays.get() == 0 ? Status.PASS : Status.FAIL,
              ledger.replays.get() + " replays, " + unexplainedReplays.get() + " outside every fault, churn event and"
                  + " loss and their " + GRACE_NANOS / 1_000_000_000 + " s grace; " + ledger.lateSteps.get()
                  + " steps of Flows already complete"));
      checks.add(
          new Check(
              "no unexplained membership losses",
              unexplainedLosses.get() == 0 ? Status.PASS : Status.FAIL,
              losses.get() + " losses, " + unexplainedLosses.get() + " outside every disturbance; a killed child's own"
                  + " loss isn't reported"));
      long transitions = cumulative.getOrDefault("transitions", 0L);
      long checkpoints = cumulative.getOrDefault("checkpoints", 0L);
      long completed = ledger.completions.get();
      if (killed.get() > 0 || childReportsMissed.get() > 0) {
        checks.add(
            new Check(
                "committed Transitions and checkpoints",
                Status.UNVERIFIED,
                transitions + " Transitions and " + checkpoints + " checkpoints observed for " + completed
                    + " completed: a killed child's unreported counts are lost (" + killed.get() + " killed, "
                    + childReportsMissed.get() + " reports missed), so the totals are lower bounds"));
      } else {
        // A write whose commit wasn't acknowledged may have committed: it counts toward the lower bound only.
        // A replayed step commits its Transition and checkpoint again: the excess is bounded by the replays.
        long replays = ledger.replays.get();
        long unknown = cumulative.getOrDefault("transitions_unknown", 0L);
        long expected = TRANSITIONS_PER_FLOW * completed;
        long checkpointsUnknown = cumulative.getOrDefault("checkpoints_unknown", 0L);
        long expectedCheckpoints = CHECKPOINTS_PER_FLOW * completed;
        boolean transitionsOk = transitions + unknown >= expected && transitions - expected <= replays;
        boolean checkpointsOk =
            checkpoints + checkpointsUnknown >= expectedCheckpoints && checkpoints - expectedCheckpoints <= replays;
        checks.add(
            new Check(
                "committed Transitions and checkpoints",
                transitionsOk && checkpointsOk ? Status.PASS : Status.FAIL,
                "Transitions: " + transitions + " committed and " + unknown + " of unknown outcome, " + expected
                    + " expected (" + TRANSITIONS_PER_FLOW + " each), " + (transitionsOk ? "within" : "outside")
                    + " bounds; checkpoints: " + checkpoints + " committed and " + checkpointsUnknown
                    + " of unknown outcome, " + expectedCheckpoints + " expected (" + CHECKPOINTS_PER_FLOW
                    + " each), " + (checkpointsOk ? "within" : "outside") + " bounds; " + replays + " replays"));
      }
      checks.add(leaks());
      checks.add(coverage());
      return checks;
    }

    /** Whether every fault and churn event happened as specified: what wasn't is unverified, never passed. */
    Check coverage() {
      List<String> gaps;
      synchronized (coverageGaps) {
        gaps = new ArrayList<>(coverageGaps);
      }
      if (gaps.isEmpty()) {
        return new Check("fault and churn coverage", Status.PASS, "every scheduled fault and forced termination applied");
      }
      List<String> shown = gaps.subList(0, Math.min(20, gaps.size()));
      return new Check(
          "fault and churn coverage",
          Status.UNVERIFIED,
          gaps.size() + " gaps, their recoveries unmeasured: " + String.join("; ", shown)
              + (gaps.size() > shown.size() ? "; ..." : ""));
    }

    /** After every executor stopped: nothing owned, no node mappings or locks, no resources left. */
    Check leaks() {
      try {
        long locked = count("SELECT COUNT(*) FROM {flocker_resource} WHERE lock_id IS NOT NULL");
        long resources = count("SELECT COUNT(*) FROM {flocker_resource}");
        long mappings = count("SELECT COUNT(*) FROM {executor_node}");
        long locks = count("SELECT COUNT(*) FROM {flocker_lock}");
        long unfinished = count("SELECT COUNT(*) FROM {flow} WHERE `status` <> 'FINISHED'");
        String detail =
            "locked resources " + locked + ", resources " + resources + ", node mappings " + mappings + ", locks " + locks
                + ", records not FINISHED " + unfinished;
        boolean clean = locked == 0 && resources == 0 && mappings == 0 && locks == 0 && unfinished == 0;
        return new Check("no leaks after shutdown", clean ? Status.PASS : Status.FAIL, detail);
      } catch (Exception e) {
        return new Check("no leaks after shutdown", Status.UNVERIFIED, "couldn't query: " + e);
      }
    }

    /** Provisional performance warnings: A against D, after warm-up. Not assertions. */
    List<String> warnings() {
      List<String> warnings = new ArrayList<>();
      // Offered load is open-loop and bursty: completions are compared with what was offered in the same intervals
      double a = completionRatio(0);
      double d = completionRatio(3);
      for (int phase : new int[] {0, 3}) {
        if (measured(phase).isEmpty()) {
          warnings.add(
              SoakSchedule.Phase.values()[phase] + ": no interval after warm-up outside every disturbance; A and D"
                  + " aren't compared");
        }
      }
      if (measured(0).isEmpty() || measured(3).isEmpty()) {
        a = 0;
      }
      if (a > 0 && d < a * 0.95) {
        warnings.add(
            String.format(
                Locale.ROOT,
                "healthy throughput fell %.1f%%: completed/offered %.3f in A, %.3f in D",
                100 * (1 - d / a),
                a,
                d));
      }
      Latencies la = phaseLatency.get(SoakSchedule.Phase.A_HEALTHY);
      Latencies ld = phaseLatency.get(SoakSchedule.Phase.D_ENDURANCE);
      if (la != null && ld != null && la.finish.count() > 0 && ld.finish.count() > 0) {
        double pa = la.finish.percentileMillis(99);
        double pd = ld.finish.percentileMillis(99);
        if (pd > pa * 1.2) {
          warnings.add(String.format(Locale.ROOT, "healthy p99 due-to-finish rose %.1f%% from A (%.1f ms) to D (%.1f ms)", 100 * (pd / pa - 1), pa, pd));
        }
      }
      long heapA = lastAfterGc(0);
      long heapD = lastAfterGc(3);
      if (heapA > 0 && heapD > heapA * 1.25) {
        warnings.add("old generation after GC grew from " + heapA / 1048576 + " MB at A's end to " + heapD / 1048576 + " MB at D's");
      }
      for (int phase : new int[] {0, 3}) {
        List<IntervalRecord> measured = measured(phase);
        if (measured.size() >= 3) {
          long firstBacklog = measured.get(0).outstanding();
          long lastBacklog = measured.get(measured.size() - 1).outstanding();
          if (lastBacklog > Math.max(1000, firstBacklog * 1.5)) {
            warnings.add(SoakSchedule.Phase.values()[phase] + ": backlog grew from " + firstBacklog + " to " + lastBacklog);
          }
        }
        for (IntervalRecord r : measured) {
          if (r.maxGapMillis() > 30_000) {
            warnings.add(SoakSchedule.Phase.values()[phase] + ": an executor started nothing for " + r.maxGapMillis() / 1000 + " s");
            break;
          }
        }
        for (IntervalRecord r : measured) {
          if (r.checkoutMaxNanos() > TimeUnit.SECONDS.toNanos(1)) {
            warnings.add(SoakSchedule.Phase.values()[phase] + ": a connection checkout waited " + r.checkoutMaxNanos() / 1_000_000 + " ms (pool exhaustion?)");
            break;
          }
        }
      }
      warnings.add(
          "note: submissions are rate-limited, so equal throughput in A and D doesn't show unchanged capacity; compare"
              + " latency, backlog and database activity too");
      return warnings;
    }

    List<IntervalRecord> measured(int phase) {
      List<IntervalRecord> measured = new ArrayList<>();
      synchronized (records) {
        for (IntervalRecord r : records) {
          if (r.phase() == phase && r.postWarmup() && !r.disturbed()) {
            measured.add(r);
          }
        }
      }
      return measured;
    }

    /** Completed over offered in {@code phase}'s measured intervals: 1 when every Flow offered completes as quickly. */
    double completionRatio(int phase) {
      long completed = 0;
      long offered = 0;
      for (IntervalRecord r : measured(phase)) {
        completed += r.completed();
        offered += r.offered();
      }
      return offered == 0 ? 0 : (double) completed / offered;
    }

    /** Completions a second over {@code phase}'s measured intervals, weighted by their lengths. */
    double meanRate(int phase) {
      long completed = 0;
      double seconds = 0;
      for (IntervalRecord r : measured(phase)) {
        completed += r.completed();
        seconds += r.seconds();
      }
      return seconds == 0 ? 0 : completed / seconds;
    }

    long lastAfterGc(int phase) {
      List<IntervalRecord> measured = measured(phase);
      for (int i = measured.size() - 1; i >= 0; i--) {
        if (measured.get(i).oldGenAfterGc() > 0) {
          return measured.get(i).oldGenAfterGc();
        }
      }
      return -1;
    }

    synchronized void summary(List<Check> checks, String outcome) throws IOException {
      try (PrintWriter text = new PrintWriter(writer("summary.txt"));
          PrintWriter csv = new PrintWriter(writer("summary.csv"))) {
        text.println("SOAK-01 " + outcome + " after " + fmt(elapsed()) + " s");
        text.println(
            "submitted " + ledger.submitted.get() + " (healthy " + ledger.submittedHealthy.get() + ", targets "
                + ledger.submittedTargets.get() + ", invalid " + ledger.submittedInvalid.get() + "), completed "
                + ledger.completions.get() + ", offered " + offered() + ", missed " + missed() + ", paused "
                + fmt(paused()) + " s, purged " + purged.get() + ", peak outstanding " + ledger.peakOutstanding.get());
        text.println(
            "creations: " + creations.retries.get() + " failed attempts, " + creations.failures.get() + " abandoned, "
                + creations.recreationsPrevented.get() + " re-creations prevented (a record deleted while its"
                + " creation was pending: a harness defect); purge skipped " + purgeSkipped.get() + " records");
        text.println();
        for (String line : endpointSummary()) {
          text.println(line);
        }
        text.println();
        text.println("Correctness:");
        csv.println("check,status,detail");
        for (Check check : checks) {
          text.println("  " + check.status() + "  " + check.name() + ": " + check.detail());
          csv.println(csvQuote(check.name()) + "," + check.status() + "," + csvQuote(check.detail()));
        }
        text.println();
        text.println("Performance (provisional warnings, not assertions):");
        List<String> warnings = outcome.equals("COMPLETED") ? warnings() : List.of("not evaluated: " + outcome);
        for (String warning : warnings) {
          text.println("  " + warning);
          csv.println(csvQuote("warning") + ",WARNING," + csvQuote(warning));
        }
        for (int phase : new int[] {0, 3}) {
          Latencies l = phaseLatency.get(SoakSchedule.Phase.values()[phase]);
          text.println(
              String.format(
                  Locale.ROOT,
                  "  %s after warm-up: %.1f completed/s, completed/offered %.3f over %d intervals; due-to-finish p50"
                      + " %s ms, p99 %s ms",
                  SoakSchedule.Phase.values()[phase],
                  meanRate(phase),
                  completionRatio(phase),
                  measured(phase).size(),
                  l == null ? "-" : fmt(l.finish.percentileMillis(50)),
                  l == null ? "-" : fmt(l.finish.percentileMillis(99))));
        }
      }
    }

    /**
     * Endpoint by endpoint: executors placed, the creator side (first attempts and failed attempts, by the Flow's
     * endpoint), the executor side (starts and final saves, by the executor's endpoint), conflicts, refused
     * connections and each fault's reach. Executor-side totals are lower bounds after a kill or a missed report.
     */
    List<String> endpointSummary() {
      List<String> lines = new ArrayList<>();
      int[] placed = settings.endpoints().executorsPerMember(settings.executors());
      lines.add(
          "Endpoints (" + settings.members() + ", submissions "
              + (settings.distributed() ? "spread by Flow index" : "through endpoint 0 alone, legacy settings") + "):");
      long finalsAttributed = 0;
      for (int m = 0; m < settings.members(); m++) {
        long finals = 0;
        for (int i = 0; i < settings.executors(); i++) {
          if (settings.memberOfSlot(i) == m) {
            finals += finalSaves.get(i);
          }
        }
        finalsAttributed += finals;
        lines.add(
            "  endpoint " + m + " " + settings.endpoints().get(m).address() + ": " + placed[m] + " executors"
                + (placed[m] == 0 ? " (none: more endpoints than executors)" : "")
                + (m == settings.memberOfSlot(settings.child()) ? ", the child's" : "") + "; creator side "
                + firstAttempts.get(m) + " submitted, " + failedAttempts.get(m) + " failed attempts of "
                + createAttempts.get(m) + "; executor side " + memberTotal(m, "starts") + " starts"
                + (memberTotal(m, "starts_missing_reports") > 0
                    ? " (at least: " + memberTotal(m, "starts_missing_reports") + " reports missed)"
                    : "")
                + ", " + finals + " final saves; " + counterTotal(m, "cert_failures") + " certification failures, "
                + counterTotal(m, "bf_aborts") + " brute-force aborts (0 if not Galera), "
                + counterTotal(m, "connection_limit_errors") + " connections refused at the limit, "
                + killedByMember.get(m) + " connections killed by cuts");
      }
      lines.add(
          "  final saves attributed " + finalsAttributed + "; " + reconciled.get() + " completions known only by their"
              + " record" + (killed.get() > 0 ? ", the killed children's unreported events among them" : "")
              + (killed.get() > 0 || childReportsMissed.get() > 0
                  ? "; per-endpoint starts and final saves are lower bounds (" + killed.get() + " kills, "
                      + childReportsMissed.get() + " reports missed)"
                  : ""));
      synchronized (memberCoverage) {
        if (!memberCoverage.isEmpty()) {
          lines.add("  fault reach by endpoint:");
          for (String c : memberCoverage) {
            lines.add("    " + c);
          }
        }
      }
      return lines;
    }

    /** What's known now, before teardown: outstanding Flows, records, ownership and threads. */
    void diagnostics(String reason) {
      try (PrintWriter w = new PrintWriter(writer("diagnostics-" + reason + "-" + System.currentTimeMillis() + ".txt"))) {
        w.println("reason " + reason + " at " + Instant.now() + ", phase " + phaseName() + " t " + fmt(phaseT()));
        w.println("outstanding " + ledger.outstanding(null) + ":");
        for (String line : ledger.sample(200, System.nanoTime())) {
          w.println("  " + line);
        }
        for (Slot slot : slots) {
          w.println("slot " + slot.describe());
        }
        try {
          for (Row r :
              await(
                  admin
                      .query(TABLES.render("SELECT `status`, `at`, COUNT(*) FROM {flow} GROUP BY `status`, `at`"))
                      .execute())) {
            w.println("records " + r.getString(0) + " " + r.getString(1) + " " + r.getLong(2));
          }
          for (Row r :
              await(
                  admin
                      .query(TABLES.render("SELECT lock_id, COUNT(*) FROM {flocker_resource} GROUP BY lock_id"))
                      .execute())) {
            w.println("resources lock " + r.getValue(0) + " " + r.getLong(1));
          }
          for (Row r : await(admin.query(TABLES.render("SELECT * FROM {executor_node}")).execute())) {
            w.println("node mapping " + r.deepToString());
          }
        } catch (Exception e) {
          w.println("database unavailable: " + e);
        }
        w.println("threads:");
        for (ThreadInfo info : ManagementFactory.getThreadMXBean().dumpAllThreads(false, false)) {
          w.print(info);
        }
      } catch (Exception e) {
        event("anomaly", "diagnostics: " + e);
      }
      event("diagnostics", reason);
    }

    long count(String sql) throws Exception {
      return countOn(admin, sql);
    }

    static long countOn(Pool pool, String sql) throws Exception {
      return await(pool.query(TABLES.render(sql)).execute()).iterator().next().getLong(0);
    }

    // ---------------- Executors ----------------

    /** One of the four executors' places: here, or in the child process. */
    abstract static class Slot {
      final int index;

      Slot(int index) {
        this.index = index;
      }

      String name() {
        return "soak-" + index;
      }

      abstract void start() throws Exception;

      abstract void stop() throws Exception;

      void restart() throws Exception {
        stop();
        start();
      }

      abstract void forceClose() throws Exception;

      abstract void wake();

      abstract Report report();

      abstract boolean hasNode();

      abstract String describe();
    }

    final class LocalSlot extends Slot {
      final BenchmarkObservers observers;
      final Progress progress = new Progress();
      final SoakSlotCounts<ClusterExecutor> counts = new SoakSlotCounts<>();
      final Pool pool;
      volatile @Nullable ClusterExecutor executor;

      LocalSlot(int index) {
        super(index);
        observers = new BenchmarkObservers(name());
        Pool raw = executorPool(vertx, settings.memberOf(index));
        pools.add(raw);
        pool = localFaults.wrap(raw);
      }

      @Override
      void start() throws Exception {
        SoakPeers peers = new SoakPeers(name(), () -> hint(index));
        ClusterExecutor.Builder builder = observers.observing(configured(pool, name(), peers));
        builder
            .flowStoreObserver(
                both(
                    FlowStoreObserver.class,
                    observers.flowStore,
                    new FlowStoreObserver() {
                      @Override
                      public void onWrite(FlowWriteEvent event) {
                        if (event.kind() == HookedWrite.Kind.FINAL
                            && event.outcome() == FlowWriteEvent.Outcome.COMMITTED) {
                          onFinal(event.flowId(), System.nanoTime(), index);
                        }
                      }
                    }))
            .ephemraObserver(
                both(
                    EphemraObserver.class,
                    observers.ephemra,
                    new EphemraObserver() {
                      @Override
                      public void onLost(Lost event) {
                        Run.this.onLost(name(), String.valueOf(event.reason()));
                      }
                    }))
            .onExecution(
                execution -> {
                  counts.executed();
                  progress.progressed(System.nanoTime());
                });
        ClusterExecutor built = builder.build();
        counts.started(built);
        built.start().get(60, TimeUnit.SECONDS);
        executor = built;
      }

      @Override
      void stop() throws Exception {
        ClusterExecutor current = executor;
        if (current != null) {
          current.shutdown().get(120, TimeUnit.SECONDS);
          // What it counted since the last report, kept for the next
          counts.stopped(ClusterExecutor::fallbackAttempts);
          executor = null;
        }
      }

      @Override
      void forceClose() throws Exception {
        stop();
      }

      @Override
      void wake() {
        ClusterExecutor current = executor;
        if (current != null) {
          current.requestPickUp();
        }
      }

      @Override
      Report report() {
        BenchmarkObservers.Window window = observers.endWindow();
        long now = System.nanoTime();
        // The executor, and its gauges, read with its generation
        List<Map<String, Long>> generations =
            counts.report(current -> current == null ? Map.of() : gauges(current, 0, progress.takeMaxGap(now)));
        Report report = Report.of(window, generations.get(generations.size() - 1));
        report.generations.clear();
        report.generations.addAll(generations);
        return report;
      }

      @Override
      boolean hasNode() {
        ClusterExecutor current = executor;
        return current != null && current.currentNode() != null;
      }

      @Override
      String describe() {
        ClusterExecutor current = executor;
        return name() + " " + (current == null ? "stopped" : current.health());
      }
    }

    final class ChildSlot extends Slot {
      /** The child's node and that node's lock, as its last {@code NODE} line announced them: always together. */
      record Identity(String nodeId, long lockId) {}

      static final Identity NONE = new Identity("-", 0);

      /**
       * One child process and everything of it: its futures, replies and state are its own, so a process ending never
       * touches its successor's. Lines it wrote before it ended, read late, are still its evidence.
       */
      final class Incarnation {
        final Process process;
        final PrintWriter stdin;
        final CompletableFuture<Void> ready = new CompletableFuture<>();
        final CompletableFuture<Void> stopped = new CompletableFuture<>();
        final BlockingQueue<String> replies = new LinkedBlockingQueue<>();
        volatile Identity identity = NONE;
        /** The node its last {@code STATE} line named, or {@code -}. */
        volatile String stateNodeId = "-";
        volatile int running;
        @Nullable Thread reader;

        /** The slot's processes started so far, this one included. */
        final long generation;

        Incarnation(Process process, long generation) {
          this.process = process;
          this.generation = generation;
          this.stdin = new PrintWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8), true);
        }

        void command(String line) {
          synchronized (stdin) {
            stdin.println(line);
          }
        }

        /** Waits for its reader to have read everything the process wrote. */
        void join() throws InterruptedException {
          Thread r = reader;
          if (r != null) {
            r.join(TimeUnit.SECONDS.toMillis(30));
            if (r.isAlive()) {
              event("anomaly", name() + " pid " + process.pid() + ": its reader still runs 30 s after it ended");
            }
          }
        }
      }

      volatile @Nullable Incarnation current;
      /** The child processes started in this slot. */
      long generations;
      /** The stopped child's last report, merged into the next: a graceful restart loses no counts. */
      @Nullable Report carried;

      ChildSlot(int index) {
        super(index);
      }

      Identity identity() {
        Incarnation c = current;
        return c == null ? NONE : c.identity;
      }

      String stateNodeId() {
        Incarnation c = current;
        return c == null ? "-" : c.stateNodeId;
      }

      int running() {
        Incarnation c = current;
        return c == null ? 0 : c.running;
      }

      @Override
      void start() throws Exception {
        if (current != null) {
          throw new IllegalStateException(name() + " already has a child");
        }
        MySQLConnectOptions m = settings.memberOf(index);
        String java = ProcessHandle.current().info().command().orElse("java");
        List<String> command =
            new ArrayList<>(
                List.of(
                    java,
                    "-Xmx512m",
                    "-cp",
                    System.getProperty("java.class.path"),
                    SoakChild.class.getName(),
                    name(),
                    m.getHost(),
                    String.valueOf(m.getPort())));
        Process p =
            new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.PIPE)
                .start();
        Incarnation inc = new Incarnation(p, ++generations);
        File log = settings.output().resolve("child-" + p.pid() + ".log").toFile();
        Thread reader =
            new Thread(
                () -> {
                  try (BufferedReader in =
                          new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
                      PrintWriter other = new PrintWriter(Files.newBufferedWriter(log.toPath()))) {
                    for (String line = in.readLine(); line != null; line = in.readLine()) {
                      handle(inc, line, other);
                    }
                  } catch (Exception e) {
                    // Killed: whatever arrived is what it reported
                  } finally {
                    inc.stopped.complete(null);
                    inc.ready.completeExceptionally(new IllegalStateException("child ended before READY"));
                  }
                },
                "soak-child-reader-" + p.pid());
        reader.setDaemon(true);
        inc.reader = reader;
        current = inc;
        reader.start();
        try {
          inc.ready.get(120, TimeUnit.SECONDS);
        } catch (Exception e) {
          end(inc);
          throw e;
        }
      }

      void handle(Incarnation inc, String line, PrintWriter other) {
        long now = System.nanoTime();
        int space = line.indexOf(' ');
        String kind = space < 0 ? line : line.substring(0, space);
        switch (kind) {
          case "STEP" -> {
            String[] parts = line.split(" ");
            onStep(Long.parseLong(parts[1]), Integer.parseInt(parts[2]), now);
          }
          case "FINAL" -> onFinal(line.substring(space + 1), now, index);
          case "STARTED" -> {
            // Counted by the child, reported with its gauges
          }
          case "HINT" -> {
            if (inc == current) {
              hint(index);
            }
          }
          case "LOST" -> onLost(name(), line.substring(space + 1));
          case "STATE" -> {
            String[] parts = line.split(" ");
            inc.running = Integer.parseInt(parts[1]);
            inc.stateNodeId = parts[3];
          }
          case "NODE" -> {
            String[] parts = line.split(" ");
            Identity previous = inc.identity;
            inc.identity = new Identity(parts[1], Long.parseLong(parts[2]));
            if (!previous.equals(NONE)) {
              event("child-node-changed", previous + " to " + inc.identity);
            }
          }
          case "READY" -> inc.ready.complete(null);
          case "STAT", "GAUGE", "END" -> inc.replies.add(line);
          case "STOPPED" -> inc.stopped.complete(null);
          default -> other.println(line);
        }
      }

      void command(String line) {
        Incarnation c = current;
        if (c != null) {
          c.command(line);
        }
      }

      @Override
      void stop() throws Exception {
        Incarnation inc = current;
        if (inc == null) {
          return;
        }
        Report last = report();
        if (last.available) {
          synchronized (this) {
            carried = carried == null ? last : Report.merge(carried, last);
          }
        } else {
          childReportsMissed.incrementAndGet();
        }
        inc.command("STOP");
        if (!inc.process.waitFor(150, TimeUnit.SECONDS)) {
          event("anomaly", name() + " didn't stop in 150 s; killed");
        }
        end(inc);
      }

      /** Ends {@code inc}'s process if it still runs, reads what it wrote, and frees the slot. */
      private void end(Incarnation inc) throws InterruptedException {
        if (inc.process.isAlive()) {
          inc.process.destroyForcibly();
          inc.process.waitFor(30, TimeUnit.SECONDS);
        }
        inc.join();
        synchronized (fetching) {
          if (current == inc) {
            current = null;
          }
        }
      }

      void kill() throws Exception {
        Incarnation inc = current;
        if (inc != null) {
          end(inc);
        }
      }

      @Override
      void forceClose() throws Exception {
        if (current != null) {
          try {
            stop();
          } finally {
            kill();
          }
        }
      }

      @Override
      void wake() {
        command("WAKE");
      }

      @Override
      Report report() {
        synchronized (fetching) {
          Report report = fetch(current);
          synchronized (this) {
            if (carried != null) {
              // A stopped child's last report is its whole report until a new child reports
              report = report.available ? Report.merge(carried, report) : current == null ? carried : report;
              if (report.available) {
                carried = null;
              }
            }
          }
          return report;
        }
      }

      /** One REPORT at a time, and the slot's child changes only between them. */
      private final Object fetching = new Object();

      private Report fetch(@Nullable Incarnation inc) {
        Report report = new Report();
        if (inc == null) {
          report.available = false;
          return report;
        }
        inc.replies.clear();
        inc.command("REPORT");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
          while (true) {
            long left = deadline - System.nanoTime();
            String line = left <= 0 ? null : inc.replies.poll(left, TimeUnit.NANOSECONDS);
            if (line == null) {
              report.available = false;
              return report;
            }
            String[] parts = line.split(" ");
            switch (parts[0]) {
              case "STAT" ->
                  report.stats.put(
                      parts[1],
                      new long[] {Long.parseLong(parts[2]), Long.parseLong(parts[3]), Long.parseLong(parts[4])});
              case "GAUGE" -> report.gauges.put(parts[1], Long.parseLong(parts[2]));
              default -> {
                report.gauges.put("generation", inc.generation);
                report.generations.add(Map.copyOf(report.gauges));
                return report;
              }
            }
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          report.available = false;
          return report;
        }
      }

      @Override
      boolean hasNode() {
        Incarnation c = current;
        return c != null && !c.stateNodeId.equals("-");
      }

      @Override
      String describe() {
        Incarnation c = current;
        if (c == null) {
          return name() + " child none";
        }
        Process p = c.process;
        return name() + " child pid " + p.pid() + (p.isAlive() ? " alive" : " ended") + " " + c.identity
            + " state node " + c.stateNodeId + " running " + c.running;
      }
    }
  }

  /** One report interval, kept for the summary's comparisons: a few numbers, a few hundred of them a night. */
  record IntervalRecord(
      int phase,
      boolean postWarmup,
      long completed,
      long offered,
      double seconds,
      long outstanding,
      long oldGenAfterGc,
      long maxGapMillis,
      long checkoutMaxNanos,
      boolean disturbed,
      boolean complete) {}

  static final List<String> WRITE_FAILURES =
      List.of("CONFLICT", "REFUSED_BY_HOOK", "RETRIES_EXHAUSTED", "OUTCOME_UNKNOWN", "INVALID", "FAILED");

  /** intervals.csv's columns for {@code executors} executors and {@code members} endpoints. */
  static List<String> columns(int executors, int members) {
    List<String> c =
        new ArrayList<>(
            List.of(
                "time_utc", "elapsed_s", "phase", "phase_t_s", "warmup", "interval_s", "reports_complete",
                "offered", "offered_per_s", "submitted", "submitted_per_s", "missed", "paused_s", "completed",
                "completed_per_s", "transitions", "transitions_unknown", "transitions_per_s", "checkpoints", "checkpoints_per_s",
                "outstanding", "outstanding_targets", "outstanding_invalid", "oldest_outstanding_s"));
    for (String latency : List.of("first_step", "finish")) {
      for (String p : List.of("p50", "p95", "p99", "max")) {
        c.add(latency + "_" + p + "_ms");
      }
    }
    for (int i = 0; i < executors; i++) {
      c.addAll(List.of("e" + i + "_starts", "e" + i + "_wins", "e" + i + "_max_gap_s", "e" + i + "_running"));
    }
    for (int m = 0; m < members; m++) {
      for (String name : List.of("executors", "submitted", "create_failures", "starts", "completions")) {
        c.add("m" + m + "_" + name);
      }
    }
    for (String outcome : WRITE_FAILURES) {
      c.add("write_" + outcome.toLowerCase(Locale.ROOT));
    }
    c.addAll(List.of("candidate_reads", "candidate_read_failures", "acquisition_attempts"));
    for (String outcome :
        List.of("ACQUIRED", "TAKEN_BY_ANOTHER", "NOT_RUNNING", "FAILED", "CONFLICT", "OUTCOME_UNKNOWN", "LOCK_GONE")) {
      c.add("acq_" + outcome.toLowerCase(Locale.ROOT));
    }
    for (String failureClass : List.of("INFRASTRUCTURE", "INVALID_RECORD", "UNCLASSIFIED")) {
      c.add("failure_" + failureClass.toLowerCase(Locale.ROOT));
    }
    c.addAll(
        List.of(
            "fallback_attempts", "discarded_connections", "backoff_waits", "backoff_ms", "cum_backoff_ms",
            "flow_deferrals", "deferral_map", "deferral_map_peak", "failure_streaks", "failure_streaks_peak",
            "invalid_deferred", "membership_losses", "cum_membership_losses", "abandoned", "anomalies",
            "ownership_lost", "cum_replays", "cum_unexplained_replays", "cum_late_steps", "cum_duplicates",
            "cum_unexpected", "cum_invalid_steps", "cum_reconciled", "cum_submitted", "cum_completed", "cum_offered",
            "cum_missed", "cum_submit_failures", "cum_submit_retries", "creations_pending",
            "cum_recreations_prevented", "heap_used_mb", "heap_committed_mb",
            "old_gen_after_gc_mb", "gc_count", "gc_ms", "tx_checkout_max_ms", "tx_checkout_mean_ms", "db_ok",
            "db_submitted", "db_running", "db_finished", "db_failed", "db_resources", "db_locked_resources",
            "db_locks", "db_node_mappings", "db_threads_connected", "db_connection_limit_errors"));
    for (int m = 0; m < members; m++) {
      for (String name : Run.MEMBER_STATUS_COLUMNS) {
        c.add("m" + m + "_" + name);
      }
    }
    c.addAll(
        List.of(
            "purged", "cum_purged", "cum_purge_skipped", "purge_ms", "fault_active", "disturbed",
            "children_killed"));
    return List.copyOf(c);
  }

  /** {@code report}'s increase in {@code counter}'s gauge, over every generation it carries, oldest first. */
  static long increase(SoakCounter counter, Report report, String gauge) {
    long increase = 0;
    if (report.available) {
      for (Map<String, Long> generation : report.generations) {
        increase += counter.increase(generation.getOrDefault("generation", 0L), generation.getOrDefault(gauge, 0L));
      }
    }
    return increase;
  }

  /**
   * A server counter's increase from {@code before}, or null when there's no baseline. A counter that went down was
   * reset by a server restart: its value is what came since.
   */
  static @Nullable Long counterIncrease(@Nullable Long before, long now) {
    if (before == null) {
      return null;
    }
    return now >= before ? now - before : now;
  }

  // ---------------- Endpoints ----------------

  /** The connections the soak opens at most on endpoint {@code member}: every pool full. */
  static int plannedConnections(Settings settings, int member) {
    int executors = settings.endpoints().executorsPerMember(settings.executors())[member] * POOL;
    // Admin (4) on the first endpoint; a creator on each that submits; a row-lock holder pool (2) and a killer (1)
    // on each
    return executors + (member == 0 ? 4 : 0) + (settings.creates(member) ? CREATOR_POOL : 0) + 2 + 1;
  }

  /**
   * The endpoints a connection cut didn't reach: none of their connections killed although the soak uses them beyond
   * its own control connections, the row-lock holders' and the killer's (3).
   */
  static List<Integer> uncut(Settings settings, long[] killed) {
    List<Integer> untouched = new ArrayList<>();
    for (int m = 0; m < killed.length; m++) {
      if (killed[m] == 0 && plannedConnections(settings, m) > 3) {
        untouched.add(m);
      }
    }
    return untouched;
  }

  /** What executor-side faults reach: the endpoints with executors, as placed; those without, if any. */
  static String executorReach(Settings settings) {
    List<Integer> idle = settings.endpoints().membersWithoutExecutors(settings.executors());
    return "executors per endpoint " + Arrays.toString(settings.endpoints().executorsPerMember(settings.executors()))
        + (idle.isEmpty() ? "" : "; PARTIAL: none on endpoints " + idle + ", which it doesn't reach");
  }

  // ---------------- Helpers ----------------

  static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(60, TimeUnit.SECONDS);
  }

  static String join(Iterable<Long> values) {
    StringBuilder s = new StringBuilder();
    for (long v : values) {
      if (s.length() > 0) {
        s.append(',');
      }
      s.append(v);
    }
    return s.toString();
  }

  static String fmt(double value) {
    return String.format(Locale.ROOT, "%.3f", value);
  }

  static String csvQuote(String value) {
    if (value.contains(",") || value.contains("\"") || value.contains("\n")) {
      return "\"" + value.replace("\"", "\"\"") + "\"";
    }
    return value;
  }

  static java.util.concurrent.ThreadFactory daemon(String name) {
    AtomicInteger n = new AtomicInteger();
    return r -> {
      Thread t = new Thread(r, name + "-" + n.incrementAndGet());
      t.setDaemon(true);
      return t;
    };
  }
}
