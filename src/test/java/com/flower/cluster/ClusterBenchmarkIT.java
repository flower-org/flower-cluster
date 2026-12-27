package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.ephemra.EphemraConfig;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.engine.FlowerId;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The cluster's throughput: Flows submitted by {@link ClusterFlowCreator}s, which are no part of the cluster, and run
 * by competing executors. Each Flow is three steps without delays, doing next to nothing, so the time goes to
 * persistence and coordination. Asserts only correctness (each Flow finishes once, with all its checkpoints); the
 * numbers are reported, never asserted, so a slow machine can't fail it.
 *
 * <p>Two workloads, by {@code FLOWER_BENCHMARK_WORKLOAD}:
 *
 * <ul>
 *   <li>{@code backlog}, the default: every Flow is submitted before any executor starts, all due at the same later
 *       time. The rates are the executors' alone. Executors find the Flows by polling: when Flows become due, nothing
 *       notifies anyone.
 *   <li>{@code immediate}: executors are running, idle, when the Flows are submitted, due at once. Submission and
 *       execution share the window, and the database.
 * </ul>
 *
 * <p>Opt-in: runs only when {@code FLOWER_BENCHMARK} is set, besides {@link TestDatabases}' {@code FLOWER_MYSQL_HOST}.
 * With {@code FLOWER_GALERA_HOST_2}, executors alternate between the two members. Tuned by:
 *
 * <ul>
 *   <li>{@code FLOWER_BENCHMARK_FLOWS}: Flows, 2000
 *   <li>{@code FLOWER_BENCHMARK_NOTIFY}: for {@code immediate}, whom each submission notifies: {@code one}, the
 *       default, an executor, in turn; {@code all}, every executor; {@code off}, none: they only poll
 *   <li>{@code FLOWER_BENCHMARK_POLL_MILLIS}: the competing executors' poll interval, 100
 *   <li>{@code FLOWER_BENCHMARK_SUBMIT_CONCURRENCY}: submissions outstanding at once, 16, each on a connection of its
 *       own: the creators have their own pools, one a member, Flows alternating between them
 *   <li>{@code FLOWER_BENCHMARK_SUBMIT_RATE}: submissions started a second, at most, evenly spaced; as fast as the
 *       concurrency allows if unset. Below what the executors sustain, the latencies are of an idle cluster's response;
 *       above it, mostly of the queue that builds up
 *   <li>{@code FLOWER_BENCHMARK_EXECUTORS}: competing executors, 4
 *   <li>{@code FLOWER_BENCHMARK_CAPACITY}: each executor's maxRunning, 50
 *   <li>{@code FLOWER_BENCHMARK_PAGE}: each executor's pick-up page size, 20
 *   <li>{@code FLOWER_BENCHMARK_POOL}: each executor's connections, 20
 *   <li>{@code FLOWER_BENCHMARK_HEARTBEAT_POOL}: of those, how many each competing executor reserves for its
 *       Ephemra node's establishment and heartbeats, in a pool of their own; 0, the default, shares one pool
 *   <li>{@code FLOWER_BENCHMARK_AGGRESSIVE}: if {@code 1}, a stress run: heartbeats every 250 ms, expiry after 5 s,
 *       in place of Ephemra's defaults (3 s and 10 s). Twelve times the heartbeats, with less tolerance for a slow
 *       database: not representative throughput
 *   <li>{@code FLOWER_BENCHMARK_LEAD_SECONDS}: for {@code backlog}, from the first submission to when every Flow
 *       is due, 120: submitting must finish, and the executors join, within it
 *   <li>{@code FLOWER_BENCHMARK_SHUFFLE}: {@code 1} for the competing executors to try each pick-up page's Flows in
 *       random order, {@code 0} for due order; the executor's default otherwise. The report says which
 *   <li>{@code FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY}: each competing executor's maxConcurrentAcquisitions; no
 *       limit, the executor's default, if unset. The report says which, and the most any had outstanding at once
 *       since it started: more than the limit fails the benchmark
 *   <li>{@code FLOWER_BENCHMARK_REFRESH_AFTER}: each competing executor's refreshCandidatesAfter, which needs {@code
 *       FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY}; pages aren't read again, the executor's default, if unset
 *   <li>{@code FLOWER_BENCHMARK_CACHE_STATEMENTS}: {@code 1} for each connection of the competing executors, those for
 *       heartbeats included, to keep its prepared statements and reuse them; {@code 0}, the default and the driver's,
 *       to prepare each anew for every execution. The creators' connections never keep any
 *   <li>{@code FLOWER_BENCHMARK_MERGE_LAST_SAVE}: {@code 1} for each Flow's final save to be made in place of step c's
 *       ({@code mergeLastStepSave}), one checkpoint less, the default as in {@link ClusterExecutor}; {@code 0} for both. The report says which
 *   <li>{@code FLOWER_BENCHMARK_FIRST_CHECKPOINT}: {@code 1} for each Flow's {@code BEFORE_FLOW} checkpoint to be
 *       written by its acquisition ({@code firstCheckpointInAcquisition}, FIX-12C), one transaction less, though
 *       still a checkpoint, the default as in {@link ClusterExecutor}; {@code 0} for its own save. The report says
 *       which
 *   <li>{@code FLOWER_BENCHMARK_OBSERVERS}: if {@code 0}, the competing executors run without observers, as every
 *       run did before them: compare the two for the observers' cost. Otherwise each has {@link
 *       BenchmarkObservers}, every module's, counting
 * </ul>
 *
 * <p>Reports, apart from each other: creation, as Flows submitted per second and each submission's latency; and four
 * rates over one window, from the Flows' due time, or the first submission if {@code immediate}, until every Flow is
 * confirmed FINISHED in the database: committed Transitions per second, the primary one; committed checkpoints per
 * second; successful acquisitions per second, overall and per executor, with those lost; and finished Flows per second.
 * Checkpoints are counted from the Flows' versions: 1 as submitted, which isn't a checkpoint, then one more for each.
 * A Flow's first checkpoint, before its first step, and its last, its completion, have no Transition: Transitions are
 * checkpoints less two a Flow, or less one with {@code FLOWER_BENCHMARK_MERGE_LAST_SAVE}. Also reports, each as p50, p90, p99 and max: from calling {@code create} to step a
 * first running, if {@code immediate}; from the Flow being eligible (due, or for {@code immediate} its submission
 * acknowledged) to that; and to step c first running. And notifications, the pick-ups requested by them, and the
 * rounds run; steps run again; executors that lost their membership; and on Galera, each member's certification
 * failures and brute-force aborts over the window.
 * Per member, from its status counters and its {@code performance_schema} where it has one, from the window's
 * start snapshot, just before the due time, to its end: prepared executions, prepares, transactions, statements by kind
 * (heartbeats, acquisitions, checkpoints, finalizations, the guard's, ...), and row operations by table: see {@link
 * BenchmarkDatabaseActivity}. For {@code backlog}, the same over the submissions alone. The benchmark turns on the instruments that needs, where it may.
 *
 * <p>With observers, also what the competing executors' observers counted over the same window, together and per
 * executor (see {@link BenchmarkObservers}), its cross-checks against the database's counts, and each executor's
 * {@code health()} at the window's end. The observers' window closes once their counts
 * caught up with the database's, or after a few seconds: an event follows its commit's reply.
 *
 * <p>To standard output, and to {@code build/benchmark/}, with the observers' counts as CSV, and their heartbeat
 * timeline: each executor's heartbeat attempts, the abandoned ones' completions, the Ephemra store's statements,
 * attempts to establish a node and losses, one row each, in milliseconds since the window's start (see {@link
 * BenchmarkObservers#timelineCsv}). An abandoned operation ending after the window isn't in it. Uses its own tables,
 * prefixed {@code cluster_bench_}.
 *
 * <p>Until December 2026 Flows were seeded by executors, which ran step a and released them: the window then had
 * reacquisitions, two Transitions and three checkpoints a Flow. It now has first acquisitions, which create the Flows'
 * F-Locker resources, three Transitions and five checkpoints: rates of the two don't compare.
 *
 * <p>Executors sweep for orphaned Flows as often as by default, every minute. Runs whose report doesn't give the
 * interval swept every second, the first ones of this workload included.
 */
@Timeout(value = 60, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ClusterBenchmarkIT {
  private static final String PREFIX = "cluster_bench_";
  private static final ClusterTables TABLES = ClusterTables.withPrefix(PREFIX);
  /** How long before the Flows' due time the window's start is snapshotted. */
  private static final long SNAPSHOT_LEAD_MILLIS = 500;
  /** A Flow's Transitions: those of a, b and c. */
  private static final int TRANSITIONS = 3;
  /** A stress run's, with {@code FLOWER_BENCHMARK_AGGRESSIVE=1}: heartbeats every 250 ms, expiry after 5 s. */
  private static final EphemraConfig AGGRESSIVE =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(250))
          .expiryThreshold(Duration.ofSeconds(5))
          .tickInterval(Duration.ofMillis(250))
          .safetyMargin(Duration.ofSeconds(1))
          .build();
  /** Whether this is a stress run, with {@link #AGGRESSIVE} timings, rather than Ephemra's defaults. */
  private static final boolean STRESS = "1".equals(System.getenv("FLOWER_BENCHMARK_AGGRESSIVE"));
  /** The timings the run uses: Ephemra's defaults, those production uses, unless it's a stress run. */
  private static final EphemraConfig EPHEMRA = STRESS ? AGGRESSIVE : EphemraConfig.DEFAULTS;
  /** Whether the competing executors have observers: unless {@code FLOWER_BENCHMARK_OBSERVERS=0}. */
  private static final boolean OBSERVING = !"0".equals(System.getenv("FLOWER_BENCHMARK_OBSERVERS"));
  /** How often each executor sweeps for Flows it holds without running them: its own default, as in production. */
  private static final Duration SWEEP_INTERVAL = ClusterExecutor.Builder.SWEEP_INTERVAL;
  /** The executor's own default, as {@code FLOWER_BENCHMARK_SHUFFLE} has it. */
  private static final String SHUFFLE_DEFAULT = ClusterExecutor.Builder.SHUFFLE_PICK_UP_PAGE ? "1" : "0";
  /** How long the observers' window may stay open after the database's, for their counts to catch up. */
  private static final Duration OBSERVER_SETTLE = Duration.ofSeconds(5);

  @Test
  void throughput() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    assumeTrue(System.getenv("FLOWER_BENCHMARK") != null, "FLOWER_BENCHMARK not set");
    int flowCount = intEnv("FLOWER_BENCHMARK_FLOWS", 2000);
    String workload = TestDatabases.env("FLOWER_BENCHMARK_WORKLOAD", "backlog");
    assertTrue(
        workload.equals("backlog") || workload.equals("immediate"),
        "FLOWER_BENCHMARK_WORKLOAD must be backlog or immediate, not " + workload);
    boolean immediate = workload.equals("immediate");
    String notify = TestDatabases.env("FLOWER_BENCHMARK_NOTIFY", immediate ? "one" : "off");
    assertTrue(
        List.of("off", "one", "all").contains(notify), "FLOWER_BENCHMARK_NOTIFY must be off, one or all, not " + notify);
    assertTrue(
        immediate || notify.equals("off"),
        "FLOWER_BENCHMARK_NOTIFY needs FLOWER_BENCHMARK_WORKLOAD=immediate: a backlog is submitted before there's any"
            + " executor to notify");
    int pollMillis = intEnv("FLOWER_BENCHMARK_POLL_MILLIS", 100);
    int submitConcurrency = intEnv("FLOWER_BENCHMARK_SUBMIT_CONCURRENCY", 16);
    int submitRate = intEnv("FLOWER_BENCHMARK_SUBMIT_RATE", 0);
    assertTrue(
        pollMillis > 0 && submitConcurrency > 0 && submitRate >= 0,
        "FLOWER_BENCHMARK_POLL_MILLIS and _SUBMIT_CONCURRENCY must be positive, _SUBMIT_RATE not negative");
    int executorCount = intEnv("FLOWER_BENCHMARK_EXECUTORS", 4);
    int capacity = intEnv("FLOWER_BENCHMARK_CAPACITY", 50);
    int pageSize = intEnv("FLOWER_BENCHMARK_PAGE", 20);
    int poolSize = intEnv("FLOWER_BENCHMARK_POOL", 20);
    int heartbeatConnections = intEnv("FLOWER_BENCHMARK_HEARTBEAT_POOL", 0);
    assertTrue(
        heartbeatConnections >= 0 && heartbeatConnections < poolSize,
        "FLOWER_BENCHMARK_HEARTBEAT_POOL must be at least 0, and less than FLOWER_BENCHMARK_POOL");
    String shuffleSetting = TestDatabases.env("FLOWER_BENCHMARK_SHUFFLE", SHUFFLE_DEFAULT);
    assertTrue(
        shuffleSetting.equals("0") || shuffleSetting.equals("1"),
        "FLOWER_BENCHMARK_SHUFFLE must be 0 or 1, not " + shuffleSetting);
    boolean shuffle = shuffleSetting.equals("1");
    boolean limited = System.getenv("FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY") != null;
    int acquisitionLimit =
        limited
            ? intEnv("FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY", 0)
            : ClusterExecutor.Builder.UNLIMITED_ACQUISITIONS;
    assertTrue(!limited || acquisitionLimit > 0, "FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY must be positive");
    boolean refreshing = System.getenv("FLOWER_BENCHMARK_REFRESH_AFTER") != null;
    int refreshAfter =
        refreshing ? intEnv("FLOWER_BENCHMARK_REFRESH_AFTER", 0) : ClusterExecutor.Builder.NO_REFRESH;
    assertTrue(!refreshing || refreshAfter > 0, "FLOWER_BENCHMARK_REFRESH_AFTER must be positive");
    assertTrue(
        !refreshing || limited,
        "FLOWER_BENCHMARK_REFRESH_AFTER needs FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY");
    String cacheSetting = TestDatabases.env("FLOWER_BENCHMARK_CACHE_STATEMENTS", "0");
    assertTrue(
        cacheSetting.equals("0") || cacheSetting.equals("1"),
        "FLOWER_BENCHMARK_CACHE_STATEMENTS must be 0 or 1, not " + cacheSetting);
    boolean cacheStatements = cacheSetting.equals("1");
    String mergeSetting = TestDatabases.env("FLOWER_BENCHMARK_MERGE_LAST_SAVE", "1");
    assertTrue(
        mergeSetting.equals("0") || mergeSetting.equals("1"),
        "FLOWER_BENCHMARK_MERGE_LAST_SAVE must be 0 or 1, not " + mergeSetting);
    boolean mergeLastSave = mergeSetting.equals("1");
    String firstCheckpointSetting = TestDatabases.env("FLOWER_BENCHMARK_FIRST_CHECKPOINT", "1");
    assertTrue(
        firstCheckpointSetting.equals("0") || firstCheckpointSetting.equals("1"),
        "FLOWER_BENCHMARK_FIRST_CHECKPOINT must be 0 or 1, not " + firstCheckpointSetting);
    boolean firstCheckpoint = firstCheckpointSetting.equals("1");
    // The first, before step a, and the last, unless it's made in place of c's
    int checkpointsWithoutTransition = mergeLastSave ? 1 : 2;
    long leadMillis = TimeUnit.SECONDS.toMillis(intEnv("FLOWER_BENCHMARK_LEAD_SECONDS", 120));

    List<MySQLConnectOptions> members = new ArrayList<>();
    members.add(TestDatabases.connectOptions(host));
    String host2 = System.getenv("FLOWER_GALERA_HOST_2");
    if (host2 != null) {
      String port2 = TestDatabases.env("FLOWER_GALERA_PORT_2", String.valueOf(members.get(0).getPort()));
      members.add(TestDatabases.connectOptions(host2).setPort(Integer.parseInt(port2)));
    }

    Vertx vertx = Vertx.vertx();
    List<Pool> pools = new ArrayList<>();
    List<ClusterExecutor> running = new ArrayList<>();
    try {
      Pool admin = pool(vertx, members.get(0), 4, pools);
      createTables(admin);
      List<Pool> memberPools = new ArrayList<>();
      for (MySQLConnectOptions member : members) {
        memberPools.add(pool(vertx, member, 4, pools));
      }
      BenchmarkDatabaseActivity activity = new BenchmarkDatabaseActivity(TABLES, PREFIX);
      for (Pool member : memberPools) {
        BenchmarkDatabaseActivity.enable(member);
      }
      BenchFlow.reset(flowCount);

      BenchNotifier notifier = new BenchNotifier(notify);
      List<ClusterFlowCreator> creators = new ArrayList<>();
      for (MySQLConnectOptions member : members) {
        creators.add(
            ClusterFlowCreator.builder(pool(vertx, member, submitConcurrency, pools))
                .tables(TABLES)
                .flowTypes(BenchFlow.class)
                .notifier(notifier)
                .build());
      }

      // A Flow run without interruption: its version, 1 as submitted, counts its committed checkpoints
      String referenceId = creators.get(0).create(new BenchFlow(-1)).get(60, TimeUnit.SECONDS).toString();
      ClusterExecutor first =
          executor(
              pool(vertx, members.get(0), poolSize, pools),
              null,
              null,
              "bench-reference",
              1,
              1,
              shuffle,
              mergeLastSave,
              firstCheckpoint,
              0,
              0,
              pollMillis,
              running);
      // Whatever its poll interval
      first.requestPickUp();
      awaitTrue(
          () -> Objects.requireNonNull(stored(first, referenceId)).status() == FlowStatus.FINISHED,
          "the reference Flow finished",
          Duration.ofSeconds(60));
      long finalVersion = Objects.requireNonNull(stored(first, referenceId)).version();
      assertEquals(
          1 + TRANSITIONS + checkpointsWithoutTransition, finalVersion, "the reference Flow's version, as configured");
      stop(first, running);

      Submissions submissions = new Submissions(flowCount, submitConcurrency, submitRate);
      long dueAt = 0;
      List<BenchmarkDatabaseActivity.Snapshot> submittingBefore = new ArrayList<>();
      List<BenchmarkDatabaseActivity.Snapshot> submittingAfter = new ArrayList<>();
      if (!immediate) {
        dueAt = System.currentTimeMillis() + leadMillis;
        for (Pool member : memberPools) {
          submittingBefore.add(activity.snapshot(member));
        }
        submissions.run(creators, Instant.ofEpochMilli(dueAt));
        for (Pool member : memberPools) {
          submittingAfter.add(activity.snapshot(member));
        }
      }

      List<ClusterExecutor> pickers = new ArrayList<>();
      List<String> joinedAs = new ArrayList<>();
      List<BenchmarkObservers> observers = new ArrayList<>();
      for (int i = 0; i < executorCount; i++) {
        MySQLConnectOptions member =
            new MySQLConnectOptions(members.get(i % members.size())).setCachePreparedStatements(cacheStatements);
        BenchmarkObservers observed = OBSERVING ? new BenchmarkObservers("bench-" + i) : null;
        if (observed != null) {
          observers.add(observed);
        }
        // The reserved connections come out of the executor's budget
        ClusterExecutor picker =
            executor(
                pool(vertx, member, poolSize - heartbeatConnections, pools),
                heartbeatConnections == 0 ? null : pool(vertx, member, heartbeatConnections, pools),
                observed,
                "bench-" + i,
                capacity,
                pageSize,
                shuffle,
                mergeLastSave,
                firstCheckpoint,
                acquisitionLimit,
                refreshAfter,
                pollMillis,
                running);
        pickers.add(picker);
        joinedAs.add(Objects.requireNonNull(picker.currentNode()).nodeId());
      }
      notifier.executors = List.copyOf(pickers);
      assertTrue(
          immediate || System.currentTimeMillis() < dueAt,
          "submitting took " + submissions.millis() + " ms, and the executors joined, after the Flows were due: raise "
              + "FLOWER_BENCHMARK_LEAD_SECONDS");
      // The window's start, snapshotted just before it: no Flow is due yet, or even submitted, so no checkpoint or acquisition is
      // missed, and the idle lead's Galera conflicts aren't counted
      long untilSnapshot = dueAt - SNAPSHOT_LEAD_MILLIS - System.currentTimeMillis();
      if (untilSnapshot > 0) {
        Thread.sleep(untilSnapshot);
      }
      long[] conflictsBefore = galeraConflicts(memberPools);
      // Each committed checkpoint bumps its Flow's version by one
      String versionsSql = "SELECT COALESCE(SUM(`version`), 0) FROM {flow} WHERE flow_type_name = ?";
      long versionsBefore = count(admin, versionsSql, BenchFlow.NAME);
      long acquisitionsBefore = acquisitions(pickers);
      long roundsBefore = pickers.stream().mapToLong(ClusterExecutor::pickUpRounds).sum();
      List<BenchmarkDatabaseActivity.Snapshot> activityBefore = new ArrayList<>();
      for (Pool member : memberPools) {
        activityBefore.add(activity.snapshot(member));
      }
      for (BenchmarkObservers observed : observers) {
        observed.startWindow();
      }
      // The heartbeat timeline's origin: its rows' monotonic clock, and where that is on the wall clock
      BenchmarkObservers.TimeAnchor timelineStart = BenchmarkObservers.TimeAnchor.now();
      assertTrue(
          immediate || System.currentTimeMillis() < dueAt,
          "the window's start snapshotted after the Flows were due: raise FLOWER_BENCHMARK_LEAD_SECONDS");
      // On the clock the steps' and submissions' times are on
      long windowStart = System.nanoTime();
      if (immediate) {
        submissions.run(creators, null);
      } else {
        windowStart += TimeUnit.MILLISECONDS.toNanos(dueAt - System.currentTimeMillis());
      }

      long deadline = System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(30);
      while (BenchFlow.finished() < flowCount) {
        assertTrue(
            System.currentTimeMillis() < deadline, BenchFlow.finished() + " of " + flowCount + " Flows finished");
        Thread.sleep(50);
      }

      // The window's end: every Flow FINISHED, with every checkpoint committed. Step c ran first; its checkpoint, and
      // the Flow's last, commit after it
      String finishedSql = "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = ? AND `version` = ?";
      awaitTrue(
          () ->
              count(admin, finishedSql, BenchFlow.NAME, FlowStatus.FINISHED.name(), finalVersion)
                  == flowCount + 1L,
          "every Flow FINISHED with " + (finalVersion - 1) + " committed checkpoints, the reference included",
          Duration.ofSeconds(60));
      long windowEnd = System.nanoTime();
      long[] conflictsAfter = galeraConflicts(memberPools);
      List<BenchmarkDatabaseActivity.Snapshot> activityAfter = new ArrayList<>();
      for (Pool member : memberPools) {
        activityAfter.add(activity.snapshot(member));
      }
      // Submitted within the window, a Flow brings its first version, which is no checkpoint
      long checkpoints = count(admin, versionsSql, BenchFlow.NAME) - versionsBefore - (immediate ? flowCount : 0);
      long rounds = pickers.stream().mapToLong(ClusterExecutor::pickUpRounds).sum() - roundsBefore;
      long acquisitions = acquisitions(pickers) - acquisitionsBefore;
      // Each write's event follows its commit's reply: the observers' window closes once they've caught up
      long settleDeadline = System.nanoTime() + OBSERVER_SETTLE.toNanos();
      while (!observers.isEmpty()
          && committedWrites(observers.stream().map(BenchmarkObservers::current).toList()) < checkpoints
          && System.nanoTime() < settleDeadline) {
        Thread.sleep(10);
      }
      List<BenchmarkObservers.Window> observedWindows = new ArrayList<>();
      for (BenchmarkObservers observed : observers) {
        observedWindows.add(observed.endWindow());
      }
      List<ClusterHealth> health = new ArrayList<>();
      for (ClusterExecutor picker : pickers) {
        health.add(picker.health());
      }
      // From the executors, not their rounds' events: a round still running hasn't reported yet
      int peakAcquiring = pickers.stream().mapToInt(ClusterExecutor::peakAcquiring).max().orElse(0);
      assertEquals(0, count(admin, "SELECT COUNT(*) FROM {flocker_resource}"), "Flows' resources left");
      long transitions = checkpoints - (long) checkpointsWithoutTransition * flowCount;
      int replays = 0;
      for (int id = 0; id < flowCount; id++) {
        int[] runs = BenchFlow.runs(id);
        assertTrue(runs[0] >= 1 && runs[1] >= 1 && runs[2] >= 1, "steps of Flow " + id);
        replays += runs[0] - 1 + runs[1] - 1 + runs[2] - 1;
      }

      long[] submitting = new long[flowCount];
      long[] submittedToStarted = new long[flowCount];
      long[] eligibleToStarted = new long[flowCount];
      long[] eligibleToLastStep = new long[flowCount];
      for (int id = 0; id < flowCount; id++) {
        submitting[id] = submissions.acknowledgedAt.get(id) - submissions.calledAt.get(id);
        submittedToStarted[id] = BenchFlow.startedAt.get(id) - submissions.calledAt.get(id);
        long eligibleAt = immediate ? submissions.acknowledgedAt.get(id) : windowStart;
        // An executor may see the committed Flow before the creator hears of its commit
        eligibleToStarted[id] = Math.max(0, BenchFlow.startedAt.get(id) - eligibleAt);
        eligibleToLastStep[id] = Math.max(0, BenchFlow.finishedAt.get(id) - eligibleAt);
      }
      double seconds = Math.max(1_000_000, windowEnd - windowStart) / 1e9;

      StringBuilder report = new StringBuilder();
      line(report, "flower-cluster benchmark, %s", Instant.now());
      line(report, "database: %s%s", host, host2 == null ? "" : " and " + host2 + " (Galera, executors alternating)");
      line(
          report,
          "flows %d, executors %d, capacity %d, page size %d, connections %d each",
          flowCount,
          executorCount,
          capacity,
          pageSize,
          poolSize);
      line(
          report,
          "heartbeats: %s",
          heartbeatConnections == 0
              ? "sharing each executor's pool"
              : "a pool of their own, " + heartbeatConnections + " of each executor's " + poolSize + " connections");
      line(
          report,
          "prepared statements, competing executors: %s (FLOWER_BENCHMARK_CACHE_STATEMENTS=%s)",
          cacheStatements
              ? "kept by each connection and reused, after it prepared them once"
              : "prepared anew for every execution",
          cacheSetting);
      line(
          report,
          "final save: %s (FLOWER_BENCHMARK_MERGE_LAST_SAVE=%s)",
          mergeLastSave ? "in place of the last step's" : "after the last step's own",
          mergeSetting);
      line(
          report,
          "first checkpoint: %s (FLOWER_BENCHMARK_FIRST_CHECKPOINT=%s)",
          firstCheckpoint ? "written by the acquisition, when it can be" : "the Flow's own save",
          firstCheckpointSetting);
      line(
          report,
          "pick-up order within a page: %s (FLOWER_BENCHMARK_SHUFFLE=%s%s)",
          shuffle ? "random" : "due",
          shuffleSetting,
          System.getenv("FLOWER_BENCHMARK_SHUFFLE") == null ? ", the executor's default" : "");
      line(
          report,
          "acquisition concurrency, each executor: %s",
          limited
              ? "at most " + acquisitionLimit + " (FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY)"
              : "unrestricted, the executor's default");
      line(
          report,
          "pages read again: %s",
          refreshing
              ? "after " + refreshAfter + " candidates tried (FLOWER_BENCHMARK_REFRESH_AFTER)"
              : "never, the executor's default");
      line(
          report,
          "most acquisitions outstanding at once in one executor: %d%s",
          peakAcquiring,
          !limited ? "" : peakAcquiring <= acquisitionLimit ? ", within the limit" : ": OVER THE LIMIT");
      line(
          report,
          "workload: %s",
          immediate
              ? "immediate: submitted to running, idle executors, due at once"
              : "backlog: submitted before any executor started, due together");
      line(report, "notifications: %s", notifier.describe());
      line(report, "poll interval: %d ms", pollMillis);
      line(report, "orphan sweep interval: %d s, the executor's default", SWEEP_INTERVAL.toSeconds());
      line(
          report,
          "submissions: %d at once, %s, by %d creator(s) with pools of their own",
          submitConcurrency,
          submitRate == 0 ? "as fast as they complete" : "at most " + submitRate + "/s",
          creators.size());
      line(
          report,
          "observers: %s",
          OBSERVING
              ? "counting, on each competing executor, every module's"
              : "none (FLOWER_BENCHMARK_OBSERVERS=0)");
      line(
          report,
          "Ephemra timings: %s",
          STRESS
              ? "AGGRESSIVE, a stress run: 250 ms heartbeats, 5 s expiry"
              : "Ephemra's defaults: 3 s heartbeats, 10 s expiry");
      line(
          report,
          "creation: %.1f Flows/s (%d in %d ms)",
          flowCount * 1000.0 / Math.max(1, submissions.millis()),
          flowCount,
          submissions.millis());
      line(report, "submission latency, create() to its acknowledgement: %s", percentiles(submitting));
      line(report, "window, from %s until every Flow is confirmed FINISHED: %.2f s", immediate ? "the first submission" : "due", seconds);
      line(report, "committed Transitions: %.1f/s (%d)", transitions / seconds, transitions);
      line(report, "committed checkpoints: %.1f/s (%d)", checkpoints / seconds, checkpoints);
      line(report, "successful acquisitions: %.1f/s (%d)", acquisitions / seconds, acquisitions);
      line(report, "finished Flows: %.1f/s (%d)", flowCount / seconds, flowCount);
      if (immediate) {
        line(report, "create() to step a's first run: %s", percentiles(submittedToStarted));
      }
      line(report, "eligible to step a's first run: %s", percentiles(eligibleToStarted));
      line(report, "eligible to step c's first run: %s", percentiles(eligibleToLastStep));
      line(
          report,
          "notifications sent: %d, pick-ups requested by them: %d; rounds that read candidates: %d%s",
          notifier.notifications.get(),
          notifier.requests.get(),
          rounds,
          OBSERVING
              ? ", of all rounds " + requestedRounds(observedWindows) + " requested, the others polls"
              : "");
      line(report, "steps run again: %d", replays);
      for (int i = 0; i < pickers.size(); i++) {
        ClusterExecutor picker = pickers.get(i);
        ClusterExecutor.Node node = picker.currentNode();
        boolean rejoined = node == null || !node.nodeId().equals(joinedAs.get(i));
        line(
            report,
            "  bench-%d: %d acquisitions, %.1f/s%s",
            i,
            picker.acquisitions(),
            picker.acquisitions() / seconds,
            rejoined ? ", LOST ITS MEMBERSHIP" : "");
        if (OBSERVING) {
          BenchmarkObservers.Window own = observedWindows.get(i);
          line(report, "    observed: %s", summary(own, "acquisition|"));
          line(report, "    observed: %s", summary(own, "heartbeat|"));
          String losses = summary(own, "lost|");
          line(report, "    observed: %s", losses.isEmpty() ? "no loss" : losses);
          line(report, "    health at the window's end: %s", health.get(i));
        }
      }
      for (int m = 0; m < members.size(); m++) {
        line(
            report,
            "  member %s: %s",
            members.get(m).getHost(),
            conflictsBefore[m] < 0
                ? "not Galera"
                : (conflictsAfter[m] - conflictsBefore[m]) + " certification failures and brute-force aborts");
        for (String activityLine : activity.report(activityBefore.get(m), activityAfter.get(m))) {
          line(report, "    %s", activityLine);
        }
      }
      if (host2 != null) {
        line(
            report,
            "  on Galera, each member's BEGINs include one for each writeset it applied from the other, and its"
                + " rows the rows applied: don't sum members' statements or rows");
      }
      if (!immediate) {
        line(report, "the submissions alone, before any executor started:");
        for (int m = 0; m < members.size(); m++) {
          line(report, "  member %s:", members.get(m).getHost());
          for (String activityLine : activity.report(submittingBefore.get(m), submittingAfter.get(m))) {
            line(report, "    %s", activityLine);
          }
        }
      }
      BenchmarkObservers.Window together = BenchmarkObservers.Window.merged(observedWindows);
      if (OBSERVING) {
        long writes = committedWrites(observedWindows);
        long acquired = together.sum("acquisition|ACQUIRED");
        line(report, "observed, by the competing executors together, over the window:");
        line(
            report,
            "  heartbeat timeline: its 0 ms, the window's start, is %d ms since the epoch on this host's clock",
            timelineStart.epochMillis());
        line(
            report,
            "  cross-check: committed checkpoints %d by the database, %d observed: committed UPDATE and FINAL"
                + " writes, and acquisitions that wrote one%s",
            checkpoints,
            writes,
            writes == checkpoints ? "" : ": DIFFERENT");
        line(
            report,
            "  first checkpoints written by acquisitions: %d of %d acquired",
            together.sum("acquisition-first-checkpoint|ACQUIRED"),
            acquired);
        long observedTransitions = together.sum("write-transition");
        line(
            report,
            "  cross-check: committed Transitions %d from the checkpoints, %d observed%s",
            transitions,
            observedTransitions,
            observedTransitions == transitions ? "" : ": DIFFERENT");
        line(
            report,
            "  cross-check: successful acquisitions %d by the executors' counters, %d observed ACQUIRED%s",
            acquisitions,
            acquired,
            acquired == acquisitions ? "" : ": DIFFERENT");
        long tried = together.sumOf("acquisition|");
        line(
            report,
            "  acquisitions tried: %d, %.3f a Flow; lost to another executor %d, otherwise not made %d",
            tried,
            tried / (double) flowCount,
            together.sum("acquisition|TAKEN_BY_ANOTHER"),
            tried - acquired - together.sum("acquisition|TAKEN_BY_ANOTHER"));
        line(
            report,
            "  heartbeats: %d decided, %d statements observed; compare the database's heartbeat statements above",
            together.sumOf("heartbeat|"),
            countOf(together, "statement-query|HEARTBEAT|"));
        for (String observedLine : BenchmarkObservers.report(together)) {
          line(report, "  %s", observedLine);
        }
      }
      System.out.print(report);
      Path dir = Path.of("build", "benchmark");
      Files.createDirectories(dir);
      long stamp = System.currentTimeMillis();
      Files.writeString(
          dir.resolve("cluster-benchmark-" + stamp + ".txt"), report.toString(), StandardCharsets.UTF_8);
      if (OBSERVING) {
        Files.writeString(
            dir.resolve("cluster-benchmark-" + stamp + "-observers.csv"),
            BenchmarkObservers.csv(together),
            StandardCharsets.UTF_8);
        Files.writeString(
            dir.resolve("cluster-benchmark-" + stamp + "-heartbeats.csv"),
            BenchmarkObservers.timelineCsv(together, timelineStart),
            StandardCharsets.UTF_8);
      }
      // After the report, which says more
      assertTrue(
          !limited || peakAcquiring <= acquisitionLimit,
          peakAcquiring + " acquisitions outstanding at once: more than FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY");
    } finally {
      for (ClusterExecutor executor : new ArrayList<>(running)) {
        executor.shutdown().get(120, TimeUnit.SECONDS);
      }
      for (Pool pool : pools) {
        await(pool.close());
      }
      await(vertx.close());
    }
  }

  private static ClusterExecutor executor(
      Pool pool,
      @Nullable Pool heartbeatPool,
      @Nullable BenchmarkObservers observed,
      String executorId,
      int capacity,
      int pageSize,
      boolean shuffle,
      boolean mergeLastSave,
      boolean firstCheckpoint,
      int acquisitionLimit,
      int refreshAfter,
      int pollMillis,
      List<ClusterExecutor> running)
      throws Exception {
    ClusterExecutor.Builder builder =
        ClusterExecutor.builder(pool, executorId)
            .tables(TABLES)
            .flowTypes(BenchFlow.class)
            .ephemraConfig(EPHEMRA)
            .maxRunning(capacity)
            .pickUpPageSize(pageSize)
            .shufflePickUpPage(shuffle)
            .mergeLastStepSave(mergeLastSave)
            .firstCheckpointInAcquisition(firstCheckpoint)
            .pollInterval(Duration.ofMillis(pollMillis))
            .sweepInterval(SWEEP_INTERVAL)
            .drainTimeout(Duration.ofSeconds(60));
    if (acquisitionLimit != ClusterExecutor.Builder.UNLIMITED_ACQUISITIONS) {
      builder.maxConcurrentAcquisitions(acquisitionLimit);
    }
    if (refreshAfter != ClusterExecutor.Builder.NO_REFRESH) {
      builder.refreshCandidatesAfter(refreshAfter);
    }
    if (heartbeatPool != null) {
      builder.heartbeatPool(heartbeatPool);
    }
    if (observed != null) {
      observed.observing(builder);
    }
    ClusterExecutor executor = builder.build();
    running.add(executor);
    executor.start().get(60, TimeUnit.SECONDS);
    return executor;
  }

  private static void stop(ClusterExecutor executor, List<ClusterExecutor> running) throws Exception {
    executor.shutdown().get(120, TimeUnit.SECONDS);
    running.remove(executor);
  }

  private static Pool pool(Vertx vertx, MySQLConnectOptions options, int size, List<Pool> pools) {
    Pool pool = TestDatabases.pool().with(new PoolOptions().setMaxSize(size)).connectingTo(options).using(vertx).build();
    pools.add(pool);
    return pool;
  }

  private static void createTables(Pool admin) throws Exception {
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

  /**
   * The committed checkpoints {@code windows} observed: committed UPDATE and FINAL writes, and acquisitions that wrote a
   * Flow's BEFORE_FLOW checkpoint (FIX-12C). Not one whose outcome is unknown: the database counts it if it committed.
   */
  static long committedWrites(List<BenchmarkObservers.Window> windows) {
    long sum = 0;
    for (BenchmarkObservers.Window window : windows) {
      sum +=
          window.sum("write|UPDATE|COMMITTED")
              + window.sum("write|FINAL|COMMITTED")
              + window.sum("acquisition-first-checkpoint|ACQUIRED");
    }
    return sum;
  }

  /** How many values the keys starting with {@code prefix} have: events, for durations. */
  private static long countOf(BenchmarkObservers.Window window, String prefix) {
    long count = 0;
    for (var entry : window.sorted().entrySet()) {
      if (entry.getKey().startsWith(prefix)) {
        count += entry.getValue().count.sum();
      }
    }
    return count;
  }

  /** The counts of the keys starting with {@code prefix}, as {@code KEY n, ...}; empty without any. */
  private static String summary(BenchmarkObservers.Window window, String prefix) {
    List<String> parts = new ArrayList<>();
    for (var entry : window.sorted().entrySet()) {
      if (entry.getKey().startsWith(prefix)) {
        parts.add(entry.getKey() + " " + entry.getValue().sum.sum());
      }
    }
    return String.join(", ", parts);
  }

  /** Successful acquisitions so far, by all of {@code pickers}. */
  private static long acquisitions(List<ClusterExecutor> pickers) {
    long sum = 0;
    for (ClusterExecutor picker : pickers) {
      sum += picker.acquisitions();
    }
    return sum;
  }

  /** Per member: certification failures and brute-force aborts so far; -1 if it isn't Galera. */
  private static long[] galeraConflicts(List<Pool> members) throws Exception {
    long[] counts = new long[members.size()];
    for (int m = 0; m < members.size(); m++) {
      long sum = -1;
      for (Row row :
          await(
              members
                  .get(m)
                  .query(
                      "SHOW GLOBAL STATUS WHERE Variable_name IN "
                          + "('wsrep_local_cert_failures', 'wsrep_local_bf_aborts')")
                  .execute())) {
        sum = Math.max(sum, 0) + Long.parseLong(row.getString(1));
      }
      counts[m] = sum;
    }
    return counts;
  }

  private static long count(Pool pool, String template, Object... args) throws Exception {
    return await(pool.preparedQuery(TABLES.render(template)).execute(Tuple.from(args))).iterator().next().getLong(0);
  }

  private static long requestedRounds(List<BenchmarkObservers.Window> windows) {
    return windows.stream().mapToLong(window -> window.sum("round-requested")).sum();
  }

  @Nullable
  private static StoredFlow stored(ClusterExecutor executor, String flowId) {
    try {
      return executor.store().get(flowId).get().orElse(null);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private interface Condition {
    boolean holds() throws Exception;
  }

  private static void awaitTrue(Condition condition, String what, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.holds()) {
      assertTrue(System.nanoTime() < deadline, what);
      Thread.sleep(10);
    }
  }

  private static long percentile(long[] sorted, int percent) {
    int index = (int) Math.ceil(percent / 100.0 * sorted.length) - 1;
    return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
  }

  /** {@code nanos}, sorted here, as percentiles in milliseconds. */
  private static String percentiles(long[] nanos) {
    Arrays.sort(nanos);
    return String.format(
        Locale.ROOT,
        "p50 %.1f ms, p90 %.1f ms, p99 %.1f ms, max %.1f ms",
        percentile(nanos, 50) / 1e6,
        percentile(nanos, 90) / 1e6,
        percentile(nanos, 99) / 1e6,
        nanos[nanos.length - 1] / 1e6);
  }

  private static void line(StringBuilder report, String format, Object... args) {
    report.append(String.format(Locale.ROOT, format, args)).append('\n');
  }

  private static int intEnv(String name, int fallback) {
    return Integer.parseInt(TestDatabases.env(name, String.valueOf(fallback)));
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(60, TimeUnit.SECONDS);
  }

  /** The benchmark's Flows, submitted: when each {@code create} was called, and acknowledged, in nanoTime. */
  private static final class Submissions {
    private final int flowCount;
    private final int concurrency;
    private final int rate;
    final AtomicLongArray calledAt;
    final AtomicLongArray acknowledgedAt;
    private long startedAt;
    private long endedAt;

    Submissions(int flowCount, int concurrency, int rate) {
      this.flowCount = flowCount;
      this.concurrency = concurrency;
      this.rate = rate;
      this.calledAt = new AtomicLongArray(flowCount);
      this.acknowledgedAt = new AtomicLongArray(flowCount);
    }

    /** Submits every Flow, due at {@code dueAt}, at once if null; returns once all are acknowledged. */
    void run(List<ClusterFlowCreator> creators, @Nullable Instant dueAt) throws Exception {
      Semaphore free = new Semaphore(concurrency);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      startedAt = System.nanoTime();
      for (int id = 0; id < flowCount; id++) {
        if (rate > 0) {
          long wait = startedAt + id * 1_000_000_000L / rate - System.nanoTime();
          if (wait > 0) {
            TimeUnit.NANOSECONDS.sleep(wait);
          }
        }
        assertTrue(free.tryAcquire(60, TimeUnit.SECONDS), "a submission unanswered for 60 s");
        int flow = id;
        calledAt.set(flow, System.nanoTime());
        CompletableFuture<?> unused =
            creators
                .get(flow % creators.size())
                .create(new FlowerId(), new BenchFlow(flow), dueAt)
                .whenComplete(
                    (flowId, error) -> {
                      acknowledgedAt.set(flow, System.nanoTime());
                      if (error != null) {
                        failure.compareAndSet(null, error);
                      }
                      free.release();
                    });
      }
      assertTrue(free.tryAcquire(concurrency, 60, TimeUnit.SECONDS), "submissions unanswered for 60 s");
      endedAt = System.nanoTime();
      if (failure.get() != null) {
        throw new AssertionError("a submission failed", failure.get());
      }
    }

    long millis() {
      return TimeUnit.NANOSECONDS.toMillis(endedAt - startedAt);
    }
  }

  /** Tells executors of this JVM directly: one, in turn, or all. */
  private static final class BenchNotifier implements FlowSubmissionNotifier {
    private final String mode;
    /** Those to tell; none until they've started. */
    volatile List<ClusterExecutor> executors = List.of();
    final AtomicLong notifications = new AtomicLong();
    final AtomicLong requests = new AtomicLong();

    BenchNotifier(String mode) {
      this.mode = mode;
    }

    @Override
    public void notifyWorkAvailable() {
      List<ClusterExecutor> told = executors;
      if (mode.equals("off") || told.isEmpty()) {
        return;
      }
      long turn = notifications.getAndIncrement();
      if (mode.equals("one")) {
        told = List.of(told.get((int) (turn % told.size())));
      }
      for (ClusterExecutor executor : told) {
        requests.incrementAndGet();
        executor.requestPickUp();
      }
    }

    String describe() {
      return switch (mode) {
        case "one" -> "one executor for each submission, in turn, besides polling";
        case "all" -> "every executor for each submission, besides polling";
        default -> "none: executors poll";
      };
    }
  }
}

/**
 * The benchmark's Flow: steps a, b and c, one after another at once. Each step adds its letter to the state, and counts
 * its runs by the Flow's id; a and c also record when they first ran.
 */
@FlowType(name = BenchFlow.NAME, firstStep = "a")
@Persistent
class BenchFlow {
  static final String NAME = "ClusterBench_ThreeStep";
  /** By the Flow's id: runs of a, b and c, in this JVM. */
  private static volatile AtomicIntegerArray[] stepRuns = new AtomicIntegerArray[0];
  /** By the Flow's id: when a first ran, in nanoTime. */
  static volatile AtomicLongArray startedAt = new AtomicLongArray(0);
  /** By the Flow's id: when c first ran, in nanoTime; its checkpoint, and the Flow's last, commit after. */
  static volatile AtomicLongArray finishedAt = new AtomicLongArray(0);
  private static final AtomicInteger FINISHED = new AtomicInteger();

  @State @Persist long id;
  @State @Persist String trail = "";

  BenchFlow() {}

  BenchFlow(long id) {
    this.id = id;
  }

  static void reset(int flowCount) {
    AtomicIntegerArray[] fresh = new AtomicIntegerArray[flowCount];
    for (int i = 0; i < flowCount; i++) {
      fresh[i] = new AtomicIntegerArray(3);
    }
    stepRuns = fresh;
    startedAt = new AtomicLongArray(flowCount);
    finishedAt = new AtomicLongArray(flowCount);
    FINISHED.set(0);
  }

  /** How many Flows ran c. */
  static int finished() {
    return FINISHED.get();
  }

  /** Runs of a, b and c of the Flow {@code id}. */
  static int[] runs(int id) {
    AtomicIntegerArray of = stepRuns[id];
    return new int[] {of.get(0), of.get(1), of.get(2)};
  }

  /** Counts step {@code step}'s run of the Flow {@code id}; returns how many times it ran. -1 for the reference. */
  private static int ran(long id, int step, String letter, InOutPrm<String> trail) {
    trail.setOutValue(trail.getInValue() + letter);
    return id < 0 ? -1 : stepRuns[(int) id].incrementAndGet(step);
  }

  @SimpleStepFunction
  static Transition a(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition b) {
    long now = System.nanoTime();
    if (ran(id, 0, "a", trail) == 1) {
      startedAt.set((int) id, now);
    }
    return b;
  }

  @SimpleStepFunction
  static Transition b(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition c) {
    ran(id, 1, "b", trail);
    return c;
  }

  @SimpleStepFunction
  static Transition c(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    if (ran(id, 2, "c", trail) == 1) {
      finishedAt.set((int) id, System.nanoTime());
      FINISHED.incrementAndGet();
    }
    return end;
  }
}
