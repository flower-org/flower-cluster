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
import com.flower.conf.FlowFuture;
import com.flower.conf.FlowId;
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.NodeConfig;
import com.flower.mysql.transactions.TestDatabases;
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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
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
 *   <li>{@code burst}: as {@code immediate}, but submitted in bursts on a fixed schedule: {@code
 *       FLOWER_BENCHMARK_BURST_SIZE} Flows (100) every {@code FLOWER_BENCHMARK_BURST_INTERVAL_MILLIS} (2000), each
 *       burst at its time whatever is left of earlier ones, and late only if submitting the one before took longer
 *       than the interval. Each burst is reported apart: its lateness, what earlier ones left waiting at its start,
 *       how many executors ran its Flows, its first steps and its drain time. Not with {@code
 *       FLOWER_BENCHMARK_SUBMIT_RATE}: the schedule sets the rate.
 * </ul>
 *
 * <p>Opt-in: runs only when {@code FLOWER_BENCHMARK} is set, besides {@link TestDatabases}' {@code FLOWER_MYSQL_HOST}.
 * The database endpoints, one list for this and {@link ClusterSoakIT}, are {@link BenchmarkEndpoints}': {@code
 * FLOWER_DB_ENDPOINTS=host:port,...}, any number, or the legacy {@code FLOWER_MYSQL_HOST} and {@code
 * FLOWER_GALERA_HOST_2}. Flow i is submitted through endpoint i mod N, by a creator of its own; executor i connects
 * to endpoint (i + {@code FLOWER_DB_EXECUTOR_OFFSET}) mod N; the reference Flow, the tables, the counts and the
 * invalid records are on endpoint 0. With one or two legacy members, all of it is as before. The report gives each
 * endpoint's executors, Flows submitted, Flows first started by its executors, final saves, conflicts and refused
 * connections. Tuned by:
 *
 * <ul>
 *   <li>{@code FLOWER_BENCHMARK_FLOWS}: Flows, 2000
 *   <li>{@code FLOWER_BENCHMARK_NOTIFY}: for {@code immediate}, whom each submission notifies: {@code one}, the
 *       default without adaptive pick-up, an executor, in turn; {@code fixed}, always the same one, bench-0, so that
 *       the others learn of work only by polling or from their peers; {@code all}, every executor; {@code off}, none:
 *       they only poll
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
 *   <li>{@code FLOWER_BENCHMARK_INVALID}: for {@code backlog}, how many of the first Flows submitted to make invalid
 *       records during the lead, before they're due: SUBMITTED but saved at a checkpoint, so every acquisition fails
 *       with {@code InvalidFlowRecordException}, {@code INVALID_RECORD} (REL-01 C, REL-03a). 0 by default. They never
 *       run: they're left out of the completion wait, the checkpoint and Transition counts, the replay check and the
 *       latencies, which are of the healthy Flows; their acquisitions stay in the observers' counts, by executor and
 *       class. The benchmark checks they're still SUBMITTED, at version 1, and never ran
 *   <li>{@code FLOWER_BENCHMARK_SHUFFLE}: {@code 1} for the competing executors to try each pick-up page's Flows in
 *       random order, {@code 0} for due order; the executor's default otherwise. The report says which
 *   <li>{@code FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY}: each competing executor's maxConcurrentAcquisitions; no
 *       limit, the executor's default, if unset. The report says which, and the most any had outstanding at once
 *       since it started: more than the limit fails the benchmark
 *   <li>{@code FLOWER_BENCHMARK_ADAPTIVE_OFFSET}: enable adaptive pick-up with this offset (e.g. -0.5),
 *       five concurrent claims by default, a shared local peer group, immediate notifications to all by default
 *       and no fixed refresh threshold
 *   <li>{@code FLOWER_BENCHMARK_RANK_ROTATION}: with adaptive pick-up, 0, the default, to rank bench-i i in the local
 *       group, or r to rank it (i + r) mod the executor count. Only the preferred segments change: identities, pools,
 *       start order, notification recipients and counts stay by bench-i. The report gives each executor's rank
 *   <li>{@code FLOWER_BENCHMARK_PARTITION}: with adaptive pick-up, which of a page's candidates each executor
 *       prefers: {@code contiguous}, adaptive pick-up v1's slice and the default, or {@code interleaved}, the read's
 *       positions {@code rank}, {@code rank + count}… (REL-01, section 10). The report says which, and each
 *       executor's attempts on candidates it didn't prefer
 *   <li>{@code FLOWER_BENCHMARK_ELIGIBLE_BATCHES}: with adaptive pick-up, {@code 1}, the default, to size each batch
 *       from the rows read that the executor would try (C1); {@code 0} from every row read, as before, for matched
 *       pairs on one build. The report says which
 *   <li>{@code FLOWER_BENCHMARK_PEER_HINTS}: with adaptive pick-up, {@code 1}, the default, for executors to wake
 *       their peers as reads find work; {@code 0} for none. Independent of {@code FLOWER_BENCHMARK_NOTIFY}, which is
 *       the creator's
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
  /** C1: adaptive batches sized from eligible rows; 0 for every row read, as before, for matched pairs. */
  private static final boolean ELIGIBLE_BATCHES = !"0".equals(System.getenv("FLOWER_BENCHMARK_ELIGIBLE_BATCHES"));
  /** How often each executor sweeps for Flows it holds without running them: its own default, as in production. */
  private static final Duration SWEEP_INTERVAL = ClusterExecutor.Builder.SWEEP_INTERVAL;
  /** The executor's own default, as {@code FLOWER_BENCHMARK_SHUFFLE} has it. */
  private static final String SHUFFLE_DEFAULT = ClusterExecutor.Builder.SHUFFLE_PICK_UP_PAGE ? "1" : "0";
  /** The waiting timeline's interval. */
  private static final long WAITING_STEP_MILLIS = 100;

  /** How long the observers' window may stay open after the database's, for their counts to catch up. */
  private static final Duration OBSERVER_SETTLE = Duration.ofSeconds(5);

  @Test
  void throughput() throws Exception {
    assumeTrue(BenchmarkEndpoints.configured(), "neither FLOWER_MYSQL_HOST nor " + BenchmarkEndpoints.ENDPOINTS + " set");
    assumeTrue(System.getenv("FLOWER_BENCHMARK") != null, "FLOWER_BENCHMARK not set");
    // Refused before anything connects if malformed, duplicated or ambiguous
    BenchmarkEndpoints endpoints = BenchmarkEndpoints.fromEnvironment();
    int flowCount = intEnv("FLOWER_BENCHMARK_FLOWS", 2000);
    String workload = TestDatabases.env("FLOWER_BENCHMARK_WORKLOAD", "backlog");
    assertTrue(
        workload.equals("backlog") || workload.equals("immediate") || workload.equals("burst"),
        "FLOWER_BENCHMARK_WORKLOAD must be backlog, immediate or burst, not " + workload);
    boolean burst = workload.equals("burst");
    // Submitted to running executors, due at once: bursts too, only on a schedule
    boolean immediate = workload.equals("immediate") || burst;
    int invalid = intEnv("FLOWER_BENCHMARK_INVALID", 0);
    assertTrue(
        invalid == 0 || (!immediate && invalid > 0 && invalid < flowCount),
        "FLOWER_BENCHMARK_INVALID needs FLOWER_BENCHMARK_WORKLOAD=backlog, and fewer than FLOWER_BENCHMARK_FLOWS");
    // The Flows that run, and are measured: those after the invalid ones
    int healthy = flowCount - invalid;
    int burstSize = burst ? intEnv("FLOWER_BENCHMARK_BURST_SIZE", 100) : 0;
    int burstIntervalMillis = burst ? intEnv("FLOWER_BENCHMARK_BURST_INTERVAL_MILLIS", 2000) : 0;
    assertTrue(
        !burst || (burstSize > 0 && burstIntervalMillis > 0),
        "FLOWER_BENCHMARK_BURST_SIZE and FLOWER_BENCHMARK_BURST_INTERVAL_MILLIS must be positive");
    String offset = System.getenv("FLOWER_BENCHMARK_ADAPTIVE_OFFSET");
    String immediateDefault = offset == null ? "one" : "all";
    String notify = TestDatabases.env("FLOWER_BENCHMARK_NOTIFY", immediate ? immediateDefault : "off");
    assertTrue(
        List.of("off", "one", "fixed", "all").contains(notify),
        "FLOWER_BENCHMARK_NOTIFY must be off, one, fixed or all, not " + notify);
    assertTrue(
        immediate || notify.equals("off"),
        "FLOWER_BENCHMARK_NOTIFY needs FLOWER_BENCHMARK_WORKLOAD=immediate: a backlog is submitted before there's any"
            + " executor to notify");
    int pollMillis = intEnv("FLOWER_BENCHMARK_POLL_MILLIS", 100);
    int submitConcurrency = intEnv("FLOWER_BENCHMARK_SUBMIT_CONCURRENCY", 16);
    int submitRate = intEnv("FLOWER_BENCHMARK_SUBMIT_RATE", 0);
    assertTrue(
        !burst || submitRate == 0, "FLOWER_BENCHMARK_SUBMIT_RATE can't be combined with bursts: their schedule sets the rate");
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
    LocalPickUpGroup group = offset == null ? null : new LocalPickUpGroup();
    int rankRotation = intEnv("FLOWER_BENCHMARK_RANK_ROTATION", 0);
    assertTrue(
        rankRotation >= 0 && rankRotation < executorCount,
        "FLOWER_BENCHMARK_RANK_ROTATION must be from 0 to the executor count less one, not " + rankRotation);
    assertTrue(
        rankRotation == 0 || group != null, "FLOWER_BENCHMARK_RANK_ROTATION needs FLOWER_BENCHMARK_ADAPTIVE_OFFSET");
    PickUpPartition partition =
        PickUpPartition.named(TestDatabases.env("FLOWER_BENCHMARK_PARTITION", PickUpPartition.CONTIGUOUS.settingName()));
    assertTrue(
        partition == PickUpPartition.CONTIGUOUS || group != null,
        "FLOWER_BENCHMARK_PARTITION needs FLOWER_BENCHMARK_ADAPTIVE_OFFSET");
    String hintSetting = TestDatabases.env("FLOWER_BENCHMARK_PEER_HINTS", "1");
    assertTrue(
        hintSetting.equals("0") || hintSetting.equals("1"),
        "FLOWER_BENCHMARK_PEER_HINTS must be 0 or 1, not " + hintSetting);
    // The group ranks either way; without hints, executors only rank themselves in it, and nobody is woken by a peer
    CountingPeers counting = group == null || !hintSetting.equals("1") ? null : new CountingPeers(group);
    PickUpPeers peers = group == null ? null : counting != null ? counting : group::position;
    double adaptiveOffset = offset == null ? 0 : Double.parseDouble(offset);
    assertTrue(Double.isFinite(adaptiveOffset) && adaptiveOffset < 1, "Invalid adaptive offset");
    boolean limited = peers != null || System.getenv("FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY") != null;
    int acquisitionLimit =
        limited
            ? intEnv("FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY", ClusterExecutor.Builder.ADAPTIVE_CONCURRENCY)
            : ClusterExecutor.Builder.UNLIMITED_ACQUISITIONS;
    assertTrue(!limited || acquisitionLimit > 0, "FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY must be positive");
    boolean refreshing = System.getenv("FLOWER_BENCHMARK_REFRESH_AFTER") != null;
    assertTrue(!refreshing || peers == null, "Choose fixed refresh or adaptive pick-up");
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
    for (int m = 0; m < endpoints.size(); m++) {
      members.add(endpoints.options(m));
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
              null,
              0,
              PickUpPartition.CONTIGUOUS,
              1,
              1,
              shuffle,
              mergeLastSave,
              firstCheckpoint,
              0,
              0,
              pollMillis,
              running,
              null);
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

      Submissions submissions =
          new Submissions(
              flowCount, submitConcurrency, submitRate, burstSize, TimeUnit.MILLISECONDS.toNanos(burstIntervalMillis));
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
        // Submitted through every endpoint; read and changed on endpoint 0, where on Galera another member's rows
        // may not be applied yet. The invalid records' update and the window's version baseline need them all
        long visibleAfter =
            BenchmarkEndpoints.awaitVisible(
                "submitted Flows",
                () -> count(admin, "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ?", BenchFlow.NAME),
                flowCount + 1L);
        if (visibleAfter > 0) {
          System.out.println("submitted Flows visible on endpoint 0 after " + visibleAfter + " ms");
        }
        makeInvalid(admin, submissions, invalid);
      }

      List<ClusterExecutor> pickers = new ArrayList<>();
      List<String> joinedAs = new ArrayList<>();
      List<BenchmarkObservers> observers = new ArrayList<>();
      for (int i = 0; i < executorCount; i++) {
        MySQLConnectOptions member =
            new MySQLConnectOptions(members.get(endpoints.memberOfExecutor(i))).setCachePreparedStatements(cacheStatements);
        BenchmarkObservers observed = OBSERVING ? new BenchmarkObservers("bench-" + i) : null;
        int executorIndex = i;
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
                peers,
                adaptiveOffset,
                partition,
                capacity,
                pageSize,
                shuffle,
                mergeLastSave,
                firstCheckpoint,
                acquisitionLimit,
                refreshAfter,
                pollMillis,
                running,
                execution -> submissions.ran(execution.getFlowId(), executorIndex));
        pickers.add(picker);
        joinedAs.add(Objects.requireNonNull(picker.currentNode()).nodeId());
      }
      if (group != null) {
        // Ranks alone: identities, pools, start order, notifications and hint counts stay by bench-i
        group.setExecutors(rotated(pickers, rankRotation));
      }
      if (counting != null) {
        counting.executors(pickers);
      }
      notifier.executors(pickers);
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
      long[] refusedBefore = connectionLimitErrors(memberPools);
      // Each committed checkpoint bumps its Flow's version by one
      String versionsSql = "SELECT COALESCE(SUM(`version`), 0) FROM {flow} WHERE flow_type_name = ?";
      long versionsBefore = count(admin, versionsSql, BenchFlow.NAME);
      long acquisitionsBefore = acquisitions(pickers);
      long roundsBefore = pickers.stream().mapToLong(ClusterExecutor::pickUpRounds).sum();
      List<BenchmarkDatabaseActivity.Snapshot> activityBefore = new ArrayList<>();
      for (Pool member : memberPools) {
        activityBefore.add(activity.snapshot(member));
      }
      // Peer wake-ups over the same window as the observers': counted on, as the executors keep running after it
      long[] hintsAtStart = counting == null ? null : counting.snapshot();
      long[] fallbackAtStart = pickers.stream().mapToLong(ClusterExecutor::fallbackAttempts).toArray();
      long[][] skippedAtStart = pickers.stream().map(ClusterExecutor::skippedRows).toArray(long[][]::new);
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
      while (BenchFlow.finished() < healthy) {
        assertTrue(
            System.currentTimeMillis() < deadline, BenchFlow.finished() + " of " + healthy + " Flows finished");
        Thread.sleep(50);
      }

      // The window's end: every Flow FINISHED, with every checkpoint committed. Step c ran first; its checkpoint, and
      // the Flow's last, commit after it
      String finishedSql = "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = ? AND `version` = ?";
      awaitTrue(
          () ->
              count(admin, finishedSql, BenchFlow.NAME, FlowStatus.FINISHED.name(), finalVersion)
                  == healthy + 1L,
          "every Flow FINISHED with " + (finalVersion - 1) + " committed checkpoints, the reference included",
          Duration.ofSeconds(60));
      long windowEnd = System.nanoTime();
      long[] conflictsAfter = galeraConflicts(memberPools);
      long[] refusedAfter = connectionLimitErrors(memberPools);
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
      long[] hintsInWindow = null;
      if (counting != null) {
        hintsInWindow = counting.snapshot();
        for (int i = 0; i < hintsInWindow.length; i++) {
          hintsInWindow[i] -= hintsAtStart[i];
        }
      }
      long[] fallbackInWindow = new long[pickers.size()];
      for (int i = 0; i < fallbackInWindow.length; i++) {
        fallbackInWindow[i] = pickers.get(i).fallbackAttempts() - fallbackAtStart[i];
      }
      long[][] skippedInWindow = new long[pickers.size()][];
      for (int i = 0; i < skippedInWindow.length; i++) {
        skippedInWindow[i] = pickers.get(i).skippedRows();
        for (int k = 0; k < skippedInWindow[i].length; k++) {
          skippedInWindow[i][k] -= skippedAtStart[i][k];
        }
      }
      List<ClusterHealth> health = new ArrayList<>();
      for (ClusterExecutor picker : pickers) {
        health.add(picker.health());
      }
      // From the executors, not their rounds' events: a round still running hasn't reported yet
      int peakAcquiring = pickers.stream().mapToInt(ClusterExecutor::peakAcquiring).max().orElse(0);
      assertEquals(0, count(admin, "SELECT COUNT(*) FROM {flocker_resource}"), "Flows' resources left");
      long transitions = checkpoints - (long) checkpointsWithoutTransition * healthy;
      if (invalid > 0) {
        assertEquals(
            invalid,
            count(
                admin,
                "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = 'SUBMITTED' AND `version` = 1"
                    + " AND `at` = 'BEFORE_FLOW'",
                BenchFlow.NAME),
            "invalid records changed");
        for (int id = 0; id < invalid; id++) {
          assertTrue(Arrays.equals(new int[] {0, 0, 0}, BenchFlow.runs(id)), "invalid record " + id + " ran");
        }
      }
      int replays = 0;
      for (int id = invalid; id < flowCount; id++) {
        int[] runs = BenchFlow.runs(id);
        assertTrue(runs[0] >= 1 && runs[1] >= 1 && runs[2] >= 1, "steps of Flow " + id);
        replays += runs[0] - 1 + runs[1] - 1 + runs[2] - 1;
      }

      long[] submitting = new long[flowCount];
      for (int id = 0; id < flowCount; id++) {
        submitting[id] = submissions.acknowledgedAt.get(id) - submissions.calledAt.get(id);
      }
      // Of the healthy Flows, by their id less the invalid ones'
      long[] submittedToStarted = new long[healthy];
      long[] eligibleToStarted = new long[healthy];
      long[] eligibleToLastStep = new long[healthy];
      long[] eligibleAts = new long[healthy];
      for (int id = invalid; id < flowCount; id++) {
        int at = id - invalid;
        submittedToStarted[at] = BenchFlow.startedAt.get(id) - submissions.calledAt.get(id);
        long eligibleAt = immediate ? submissions.acknowledgedAt.get(id) : windowStart;
        eligibleAts[at] = eligibleAt;
        // An executor may see the committed Flow before the creator hears of its commit
        eligibleToStarted[at] = Math.max(0, BenchFlow.startedAt.get(id) - eligibleAt);
        eligibleToLastStep[at] = Math.max(0, BenchFlow.finishedAt.get(id) - eligibleAt);
      }
      double seconds = Math.max(1_000_000, windowEnd - windowStart) / 1e9;

      StringBuilder report = new StringBuilder();
      line(report, "flower-cluster benchmark, %s", Instant.now());
      for (String endpointLine : endpoints.describe(executorCount)) {
        line(report, "%s", endpointLine);
      }
      line(
          report,
          "submissions: Flow i through endpoint i mod %d, a creator of %d connections each, %d in flight in all; the"
              + " reference Flow, the tables and the counts on endpoint 0",
          members.size(),
          submitConcurrency,
          submitConcurrency);
      line(
          report,
          "flows %d%s, executors %d, capacity %d, page size %d, connections %d each",
          flowCount,
          invalid == 0 ? "" : " (" + invalid + " of them invalid records)",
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
          peers != null
              ? "adaptive, offset " + adaptiveOffset + ", preferred segments, peer hints "
                  + (hintSetting.equals("1") ? "on" : "off (FLOWER_BENCHMARK_PEER_HINTS)")
                  + ", after every batch, from the same cursor"
              : refreshing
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
          burst
              ? "burst: " + burstSize + " Flows every " + burstIntervalMillis + " ms, to running executors, due at once"
              : immediate
                  ? "immediate: submitted to running, idle executors, due at once"
                  : "backlog: submitted before any executor started, due together");
      line(report, "notifications: %s", notifier.describe());
      line(
          report,
          "partitioning: %s (FLOWER_BENCHMARK_PARTITION)%s",
          peers == null ? "none, not adaptive" : partition.settingName(),
          peers == null
              ? ""
              : partition == PickUpPartition.CONTIGUOUS
                  ? ": contiguous slices of each read, adaptive pick-up v1's"
                  : ": each read's positions rank, rank + count…, before shuffling");
      if (peers != null) {
        line(
            report,
            "batch sizing: from %s (FLOWER_BENCHMARK_ELIGIBLE_BATCHES)",
            ELIGIBLE_BATCHES ? "the eligible rows of each read, C1" : "every row read, before C1");
        line(
            report,
            "fallback attempts in the window, on candidates not preferred: %d",
            Arrays.stream(fallbackInWindow).sum());
      }
      if (group != null) {
        line(
            report,
            "preferred segments: rank rotation %d (FLOWER_BENCHMARK_RANK_ROTATION): bench-i has rank (i + %d) mod %d",
            rankRotation,
            rankRotation,
            executorCount);
      }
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
      line(report, "finished Flows: %.1f/s (%d)", healthy / seconds, healthy);
      if (invalid > 0) {
        line(
            report,
            "invalid records: the first %d submitted, never run, left out of the figures above and the latencies;"
                + " deferred by each executor at the end: %s",
            invalid,
            pickers.stream().map(picker -> String.valueOf(picker.deferredFlows())).toList());
      }
      if (immediate) {
        line(report, "create() to step a's first run: %s", percentiles(submittedToStarted));
      }
      List<BurstRow> bursts = List.of();
      if (burst) {
        int[] ranBy = new int[flowCount];
        for (int id = 0; id < flowCount; id++) {
          ranBy[id] = submissions.ranBy.get(id);
        }
        bursts =
            BurstRow.of(
                executorCount,
                burstSize,
                submissions.startedAt(),
                TimeUnit.MILLISECONDS.toNanos(burstIntervalMillis),
                toArray(submissions.calledAt),
                toArray(submissions.acknowledgedAt),
                toArray(BenchFlow.startedAt),
                toArray(BenchFlow.finishedAt),
                ranBy);
        for (String burstLine : BurstRow.summary(bursts, executorCount)) {
          line(report, "%s", burstLine);
        }
      }
      line(report, "eligible to step a's first run: %s", percentiles(eligibleToStarted));
      line(report, "eligible to step c's first run: %s", percentiles(eligibleToLastStep));
      Waiting waiting =
          Waiting.of(
              windowStart,
              immediate ? submissions.endedAt() : windowStart,
              eligibleAts,
              Arrays.copyOfRange(toArray(BenchFlow.startedAt), invalid, flowCount),
              Arrays.copyOfRange(toArray(BenchFlow.finishedAt), invalid, flowCount),
              TimeUnit.MILLISECONDS.toNanos(WAITING_STEP_MILLIS));
      for (String waitingLine : waiting.lines()) {
        line(report, "%s", waitingLine);
      }
      line(
          report,
          "notifications sent: %d, pick-ups requested by them: %d; rounds that read candidates: %d%s",
          notifier.notifications.get(),
          notifier.requests.get(),
          rounds,
          OBSERVING
              ? ", of all rounds " + requestedRounds(observedWindows) + " requested, the others polls"
              : "");
      if (hintsInWindow != null) {
        line(
            report,
            "peer wake-ups received in the window: %d%s",
            Arrays.stream(hintsInWindow).sum(),
            OBSERVING
                ? ", " + BenchmarkObservers.Window.merged(observedWindows).sum("pickup-hint-recipients")
                    + " observed sent: both over the window, equal but for hints under way as it opened or closed"
                : "");
      }
      line(report, "steps run again: %d", replays);
      for (int i = 0; i < pickers.size(); i++) {
        ClusterExecutor picker = pickers.get(i);
        ClusterExecutor.Node node = picker.currentNode();
        boolean rejoined = node == null || !node.nodeId().equals(joinedAs.get(i));
        line(
            report,
            "  bench-%d: %d acquisitions, %.1f/s%s%s",
            i,
            picker.acquisitions(),
            picker.acquisitions() / seconds,
            group == null || node == null
                ? ""
                // As the group ranks it now, not as configured: a check of the rotation
                : ", rank " + group.position(node.nodeId(), List.of()).rank(),
            rejoined ? ", LOST ITS MEMBERSHIP" : "");
        if (peers != null) {
          line(report, "    fallback attempts in the window: %d", fallbackInWindow[i]);
          // Benchmark-only counters: rows read and skipped without an attempt, by why
          line(
              report,
              "    rows skipped in the window: %d as unusable (C), %d as failing (E), %d as reserved or run here",
              skippedInWindow[i][ClusterExecutor.Skip.UNUSABLE.ordinal()],
              skippedInWindow[i][ClusterExecutor.Skip.FAILING.ordinal()],
              skippedInWindow[i][ClusterExecutor.Skip.HERE.ordinal()]);
        }
        if (OBSERVING) {
          BenchmarkObservers.Window own = observedWindows.get(i);
          line(report, "    observed: %s", summary(own, "acquisition|"));
          String failureClasses = summary(own, "acquisition-failure|");
          line(
              report,
              "    failed by class: %s; failure backoff: %d waits, %d ms in all",
              failureClasses.isEmpty() ? "none" : failureClasses, own.sum("pickup-backoff"),
              own.sum("pickup-backoff-millis"));
          line(
              report,
              "    per-Flow deferral: %d deferrals in the window; at the end %d deferred, %d streaks; at most %d and %d",
              own.sum("flow-deferral"), picker.failingDeferred(), picker.failureStreaks(),
              picker.peakFailingDeferred(), picker.peakFailureStreaks());
          line(report, "    observed: %s", summary(own, "heartbeat|"));
          String losses = summary(own, "lost|");
          line(report, "    observed: %s", losses.isEmpty() ? "no loss" : losses);
          line(report, "    health at the window's end: %s", health.get(i));
        }
        line(report, "    %s", pickUpLine(OBSERVING ? observedWindows.get(i) : null, windowStart, i, notifier, hintsInWindow));
      }
      // Per endpoint: the creator side by the Flow's endpoint, the executor side by the executor's
      int[] placed = endpoints.executorsPerMember(executorCount);
      long[] submittedTo = new long[members.size()];
      for (int id = 0; id < flowCount; id++) {
        submittedTo[id % members.size()]++;
      }
      long[] startedOn = new long[members.size()];
      for (int id = invalid; id < flowCount; id++) {
        int executor = submissions.ranBy.get(id);
        if (executor >= 0 && executor < executorCount) {
          startedOn[endpoints.memberOfExecutor(executor)]++;
        }
      }
      long[] finalsOn = new long[members.size()];
      for (int i = 0; OBSERVING && i < executorCount; i++) {
        finalsOn[endpoints.memberOfExecutor(i)] += observedWindows.get(i).sum("write|FINAL|COMMITTED");
      }
      for (int m = 0; m < members.size(); m++) {
        line(
            report,
            "  endpoint %d %s: %d executors%s; creator side %d Flows submitted; executor side %d Flows first started"
                + " here%s; %s; %s",
            m,
            endpoints.get(m).address(),
            placed[m],
            placed[m] == 0 ? " (none: more endpoints than executors)" : "",
            submittedTo[m],
            startedOn[m],
            OBSERVING ? ", " + finalsOn[m] + " final saves committed here in the window" : "",
            conflictsBefore[m] < 0
                ? "not Galera"
                : (conflictsAfter[m] - conflictsBefore[m]) + " certification failures and brute-force aborts",
            refusedBefore[m] < 0
                ? "connections refused at the limit unknown"
                : (refusedAfter[m] - refusedBefore[m]) + " connections refused at the limit");
        for (String activityLine : activity.report(activityBefore.get(m), activityAfter.get(m))) {
          line(report, "    %s", activityLine);
        }
      }
      if (members.size() > 1) {
        line(
            report,
            "  on Galera, each member's BEGINs include one for each writeset it applied from the others, and its"
                + " rows the rows applied: don't sum members' statements or rows");
      }
      if (!immediate) {
        line(report, "the submissions alone, before any executor started:");
        for (int m = 0; m < members.size(); m++) {
          line(report, "  endpoint %d %s:", m, endpoints.get(m).address());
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
      Files.writeString(
          dir.resolve("cluster-benchmark-" + stamp + "-waiting.csv"), waiting.csv(), StandardCharsets.UTF_8);
      if (burst) {
        Files.writeString(
            dir.resolve("cluster-benchmark-" + stamp + "-bursts.csv"), BurstRow.csv(bursts, executorCount), StandardCharsets.UTF_8);
      }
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
      @Nullable PickUpPeers peers,
      double adaptiveOffset,
      PickUpPartition partition,
      int capacity,
      int pageSize,
      boolean shuffle,
      boolean mergeLastSave,
      boolean firstCheckpoint,
      int acquisitionLimit,
      int refreshAfter,
      int pollMillis,
      List<ClusterExecutor> running,
      @Nullable Consumer<FlowFuture<?>> onExecution)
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
    if (peers != null) {
      builder
          .adaptivePickUp(peers, adaptiveOffset)
          .pickUpPartition(partition)
          .countSkippedRows()
          .eligibleBatchSizing(ELIGIBLE_BATCHES);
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
    if (onExecution != null) {
      builder.onExecution(onExecution);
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

  /**
   * One executor's pick-up over the window, to tell how fast work reached it, how it was shared and what it cost: when
   * it first acquired, from the window's start (the first submission, or when the backlog was due), its attempts, wins
   * and losses, its empty candidate reads, and the submission notifications and peer wake-ups it received. Without
   * observers, only what's counted outside them.
   *
   * @param peerWakeUps by executor, those received within the window; null without peer hints
   */
  static String pickUpLine(
      @Nullable BenchmarkObservers.Window own,
      long windowStart,
      int executor,
      BenchNotifier notifier,
      @Nullable long[] peerWakeUps) {
    String received =
        notifier.received(executor)
            + " submission notifications, "
            + (peerWakeUps == null ? "no peer hints" : peerWakeUps[executor] + " peer wake-ups")
            + " received";
    if (own == null) {
      return "pick-up: " + received;
    }
    long first = own.firstAcquired.get();
    long attempts = own.sumOf("acquisition|");
    long won = own.sum("acquisition|" + ClusterObserver.Acquisition.Outcome.ACQUIRED);
    return String.format(
        Locale.ROOT,
        "pick-up: first acquisition %s; %d attempts, %d won, %d lost; %d empty candidate reads; %s",
        first == BenchmarkObservers.NA
            ? "none"
            : String.format(Locale.ROOT, "%.1f ms after the window's start", (first - windowStart) / 1e6),
        attempts,
        won,
        attempts - won,
        own.sumOf("candidate-page-empty|"),
        received);
  }

  /**
   * The bursts of a burst workload, each from its Flows' times on the monotonic clock: Flows {@code b * size} on are
   * burst {@code b}, scheduled {@code b * interval} after {@code start}.
   *
   * <ul>
   *   <li>{@code lateMs}: from its scheduled time to its first {@code create()}
   *   <li>{@code submitMs}: from its first {@code create()} to its last acknowledgement
   *   <li>{@code waitingAtStart}, {@code unfinishedAtStart}: earlier bursts' Flows whose step a hadn't run, or c, as it
   *       started
   *   <li>{@code executors}: how many competing executors ran its Flows; {@code unattributed} those not known to have
   *       run anywhere, which should be none
   *   <li>{@code firstStepP50Ms}, {@code firstStepP99Ms}: {@code create()} to step a's first run, nearest rank
   *   <li>{@code drainMs}: from its first {@code create()} until its last Flow ran step c
   *   <li>{@code joinedMs}: by executor, from its first {@code create()} to that executor's first step a of one of its
   *       Flows; null if the executor ran none of them
   * </ul>
   */
  record BurstRow(
      int burst,
      int flows,
      double lateMs,
      double submitMs,
      int waitingAtStart,
      int unfinishedAtStart,
      int executors,
      int unattributed,
      double firstStepP50Ms,
      double firstStepP99Ms,
      double drainMs,
      List<Double> joinedMs) {

    static List<BurstRow> of(
        int executorCount,
        int size,
        long start,
        long interval,
        long[] calledAt,
        long[] acknowledgedAt,
        long[] startedAt,
        long[] finishedAt,
        int[] ranBy) {
      List<BurstRow> rows = new ArrayList<>();
      for (int first = 0, b = 0; first < calledAt.length; first += size, b++) {
        int end = Math.min(calledAt.length, first + size);
        long opened = calledAt[first];
        long lastAck = opened;
        long lastFinish = opened;
        long[] toStep = new long[end - first];
        Set<Integer> executors = new HashSet<>();
        int unattributed = 0;
        Double[] joined = new Double[executorCount];
        for (int id = first; id < end; id++) {
          lastAck = Math.max(lastAck, acknowledgedAt[id]);
          lastFinish = Math.max(lastFinish, finishedAt[id]);
          toStep[id - first] = startedAt[id] - calledAt[id];
          if (ranBy[id] < 0) {
            unattributed++;
          } else {
            executors.add(ranBy[id]);
            double at = (startedAt[id] - opened) / 1e6;
            if (ranBy[id] < executorCount && (joined[ranBy[id]] == null || at < joined[ranBy[id]])) {
              joined[ranBy[id]] = at;
            }
          }
        }
        int waiting = 0;
        int unfinished = 0;
        for (int id = 0; id < first; id++) {
          if (startedAt[id] > opened) {
            waiting++;
          }
          if (finishedAt[id] > opened) {
            unfinished++;
          }
        }
        Arrays.sort(toStep);
        rows.add(
            new BurstRow(
                b,
                end - first,
                (opened - (start + b * interval)) / 1e6,
                (lastAck - opened) / 1e6,
                waiting,
                unfinished,
                executors.size(),
                unattributed,
                nearestRank(toStep, 50) / 1e6,
                nearestRank(toStep, 99) / 1e6,
                (lastFinish - opened) / 1e6,
                Collections.unmodifiableList(Arrays.asList(joined))));
      }
      return rows;
    }

    private static long nearestRank(long[] sorted, int percentile) {
      int rank = (int) Math.ceil(percentile / 100.0 * sorted.length);
      return sorted[Math.max(0, rank - 1)];
    }

    /** One row per burst; {@code joined_ms_i} columns empty for an executor that ran none of its Flows. */
    static String csv(List<BurstRow> rows, int executorCount) {
      StringBuilder csv =
          new StringBuilder(
              "burst,flows,late_ms,submit_ms,waiting_at_start,unfinished_at_start,executors,unattributed,"
                  + "first_step_p50_ms,first_step_p99_ms,drain_ms");
      for (int i = 0; i < executorCount; i++) {
        csv.append(",joined_ms_").append(i);
      }
      csv.append('\n');
      for (BurstRow row : rows) {
        csv.append(
            String.format(
                Locale.ROOT,
                "%d,%d,%.1f,%.1f,%d,%d,%d,%d,%.1f,%.1f,%.1f",
                row.burst,
                row.flows,
                row.lateMs,
                row.submitMs,
                row.waitingAtStart,
                row.unfinishedAtStart,
                row.executors,
                row.unattributed,
                row.firstStepP50Ms,
                row.firstStepP99Ms,
                row.drainMs));
        for (Double joined : row.joinedMs) {
          csv.append(',').append(joined == null ? "" : String.format(Locale.ROOT, "%.1f", joined));
        }
        csv.append('\n');
      }
      return csv.toString();
    }

    /** The report's summary of {@code rows}, over {@code executorCount} competing executors. */
    static List<String> summary(List<BurstRow> rows, int executorCount) {
      int[] byExecutors = new int[executorCount + 1];
      double maxLate = 0;
      int withWaiting = 0;
      int maxWaiting = 0;
      int unattributed = 0;
      long[] drains = new long[rows.size()];
      // Of bursts every executor took part in: when the last of them joined
      List<Long> lastJoins = new ArrayList<>();
      for (int i = 0; i < rows.size(); i++) {
        BurstRow row = rows.get(i);
        if (row.joinedMs.stream().allMatch(Objects::nonNull)) {
          lastJoins.add(Math.round(row.joinedMs.stream().mapToDouble(Double::doubleValue).max().orElse(0) * 1000));
        }
        byExecutors[Math.min(executorCount, row.executors)]++;
        maxLate = Math.max(maxLate, row.lateMs);
        if (row.waitingAtStart > 0) {
          withWaiting++;
        }
        maxWaiting = Math.max(maxWaiting, row.waitingAtStart);
        unattributed += row.unattributed;
        drains[i] = Math.round(row.drainMs * 1000);
      }
      Arrays.sort(drains);
      StringBuilder spread = new StringBuilder();
      for (int n = 1; n <= executorCount; n++) {
        spread.append(n == 1 ? "" : ", ").append(n).append(": ").append(byExecutors[n]);
      }
      return List.of(
          String.format(Locale.ROOT, "bursts: %d, latest %.1f ms after its scheduled time", rows.size(), maxLate),
          "bursts by how many executors ran their Flows: " + spread,
          String.format(
              Locale.ROOT,
              "burst drain, first create() to last step c, ms: p50 %.1f, p99 %.1f, max %.1f",
              nearestRank(drains, 50) / 1000.0,
              nearestRank(drains, 99) / 1000.0,
              drains[drains.length - 1] / 1000.0),
          String.format(
              Locale.ROOT,
              "left waiting by earlier bursts as one started: in %d of %d bursts, at most %d Flows",
              withWaiting,
              rows.size(),
              maxWaiting),
          lastJoinLine(lastJoins, rows.size()),
          "Flows not attributed to an executor: " + unattributed + (unattributed == 0 ? "" : ": CHECK onExecution"));
    }
  }

  /** When the last executor joined, in bursts all of them took part in; {@code bursts} in all. */
  private static String lastJoinLine(List<Long> lastJoins, int bursts) {
    if (lastJoins.isEmpty()) {
      return "last executor's first step after a burst's start: no burst had every executor take part";
    }
    long[] sorted = lastJoins.stream().mapToLong(Long::longValue).sorted().toArray();
    return String.format(
        Locale.ROOT,
        "last executor's first step after a burst's start, ms, in the %d of %d bursts all took part in: p50 %.1f, p99"
            + " %.1f, max %.1f",
        sorted.length,
        bursts,
        sorted[Math.max(0, (int) Math.ceil(0.5 * sorted.length) - 1)] / 1000.0,
        sorted[Math.max(0, (int) Math.ceil(0.99 * sorted.length) - 1)] / 1000.0,
        sorted[sorted.length - 1] / 1000.0);
  }

  /**
   * Eligible Flows waiting for step a's first run, over the window: whether some wait on while others keep arriving.
   * A Flow waits from when it was eligible until step a first ran. "Submissions' end" is when the last was
   * acknowledged, or the window's start for a backlog, all eligible then. Times in ms from it, but for {@code
   * submittedMs}, from the window's start.
   *
   * <ul>
   *   <li>{@code waitingAtSubmitted}, {@code oldestAtSubmittedMs}: Flows waiting as submissions ended, and how long
   *       the one waiting longest had waited then
   *   <li>{@code oldestWhileSubmittingMs}: the longest any Flow had waited, at any time until submissions ended
   *   <li>{@code oldestMs}: the longest any Flow waited
   *   <li>{@code lastStartAfterMs}, {@code lastFinishAfterMs}: from submissions' end until the last step a first ran,
   *       and step c; zero if before it
   *   <li>{@code timeline}: every {@code stepMs}, from the window's start until the last step a: ms, Flows waiting, the
   *       oldest's wait in ms
   * </ul>
   */
  record Waiting(
      double submittedMs,
      int waitingAtSubmitted,
      double oldestAtSubmittedMs,
      double oldestWhileSubmittingMs,
      double oldestMs,
      double lastStartAfterMs,
      double lastFinishAfterMs,
      List<double[]> timeline) {

    static Waiting of(
        long windowStart, long submittedAt, long[] eligibleAt, long[] startedAt, long[] finishedAt, long stepNanos) {
      long end = Math.max(windowStart, submittedAt);
      int waiting = 0;
      long firstWaiting = Long.MAX_VALUE;
      long oldestWhileSubmitting = 0;
      long oldest = 0;
      long lastStart = Long.MIN_VALUE;
      long lastFinish = Long.MIN_VALUE;
      for (int id = 0; id < eligibleAt.length; id++) {
        long eligible = eligibleAt[id];
        long started = startedAt[id];
        // An executor may start a Flow before its creator hears of the commit: no wait
        oldest = Math.max(oldest, started - eligible);
        if (eligible <= end) {
          oldestWhileSubmitting = Math.max(oldestWhileSubmitting, Math.min(started, end) - eligible);
          if (started > end) {
            waiting++;
            firstWaiting = Math.min(firstWaiting, eligible);
          }
        }
        lastStart = Math.max(lastStart, started);
        lastFinish = Math.max(lastFinish, finishedAt[id]);
      }
      List<double[]> timeline = new ArrayList<>();
      for (long at = windowStart; at <= lastStart; at += stepNanos) {
        int count = 0;
        long first = Long.MAX_VALUE;
        for (int id = 0; id < eligibleAt.length; id++) {
          if (eligibleAt[id] <= at && startedAt[id] > at) {
            count++;
            first = Math.min(first, eligibleAt[id]);
          }
        }
        timeline.add(new double[] {(at - windowStart) / 1e6, count, count == 0 ? 0 : (at - first) / 1e6});
      }
      return new Waiting(
          (end - windowStart) / 1e6,
          waiting,
          waiting == 0 ? 0 : (end - firstWaiting) / 1e6,
          oldestWhileSubmitting / 1e6,
          oldest / 1e6,
          Math.max(0, lastStart - end) / 1e6,
          Math.max(0, lastFinish - end) / 1e6,
          timeline);
    }

    List<String> lines() {
      return List.of(
          String.format(
              Locale.ROOT,
              "eligible Flows waiting for step a as submissions ended, %.1f ms into the window: %d, the oldest for %.1f"
                  + " ms",
              submittedMs,
              waitingAtSubmitted,
              oldestAtSubmittedMs),
          String.format(
              Locale.ROOT,
              "longest wait for step a: %.1f ms until submissions ended, %.1f ms in all",
              oldestWhileSubmittingMs,
              oldestMs),
          String.format(
              Locale.ROOT,
              "after submissions ended: the last step a first ran %.1f ms later, the last step c %.1f ms later",
              lastStartAfterMs,
              lastFinishAfterMs));
    }

    String csv() {
      StringBuilder csv = new StringBuilder("ms,waiting,oldest_ms\n");
      for (double[] row : timeline) {
        csv.append(String.format(Locale.ROOT, "%.0f,%.0f,%.1f%n", row[0], row[1], row[2]));
      }
      return csv.toString();
    }
  }

  /**
   * Makes the first {@code invalid} Flows submitted invalid records, before they're due: SUBMITTED, saved at a
   * checkpoint, which the store refuses to read as a Flow (REL-03a).
   */
  private static void makeInvalid(Pool admin, Submissions submissions, int invalid) throws Exception {
    String update = TABLES.render("UPDATE {flow} SET `at` = 'BEFORE_FLOW' WHERE `status` = 'SUBMITTED' AND flow_id = ?");
    List<Tuple> batch = new ArrayList<>();
    for (int id = 0; id < invalid; id++) {
      batch.add(Tuple.of(Objects.requireNonNull(submissions.flowIds.get(id))));
    }
    if (!batch.isEmpty()) {
      await(admin.preparedQuery(update).executeBatch(batch));
      assertEquals(
          invalid,
          count(
              admin,
              "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = 'SUBMITTED' AND `at` = 'BEFORE_FLOW'",
              BenchFlow.NAME),
          "invalid records made");
    }
  }

  private static long[] toArray(AtomicLongArray values) {
    long[] array = new long[values.length()];
    for (int i = 0; i < array.length; i++) {
      array[i] = values.get(i);
    }
    return array;
  }

  /**
   * {@code executors} in rank order for a local group, rotated by {@code rotation}: the one at {@code i} gets rank
   * {@code (i + rotation) mod n}. Unchanged at 0.
   */
  static <T> List<T> rotated(List<T> executors, int rotation) {
    int n = executors.size();
    List<T> ranked = new ArrayList<>(n);
    for (int rank = 0; rank < n; rank++) {
      ranked.add(executors.get(Math.floorMod(rank - rotation, n)));
    }
    return ranked;
  }

  /** Successful acquisitions so far, by all of {@code pickers}. */
  private static long acquisitions(List<ClusterExecutor> pickers) {
    long sum = 0;
    for (ClusterExecutor picker : pickers) {
      sum += picker.acquisitions();
    }
    return sum;
  }

  /** Per member: connections refused at its connection limit so far ({@code Connection_errors_max_connections}). */
  private static long[] connectionLimitErrors(List<Pool> members) throws Exception {
    long[] counts = new long[members.size()];
    for (int m = 0; m < members.size(); m++) {
      counts[m] = -1;
      for (Row row :
          await(
              members.get(m).query("SHOW GLOBAL STATUS WHERE Variable_name = 'Connection_errors_max_connections'").execute())) {
        counts[m] = Long.parseLong(row.getString(1));
      }
    }
    return counts;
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
    /** Flows a burst, on a schedule of one every {@link #burstInterval} from the start; 0 for no bursts. */
    private final int burstSize;
    private final long burstInterval;
    final AtomicLongArray calledAt;
    final AtomicLongArray acknowledgedAt;
    /** Each Flow's id, to know it by when it runs. */
    private final Map<String, Integer> byFlowId = new ConcurrentHashMap<>();
    /** By the Flow's id: its FlowId. */
    final AtomicReferenceArray<String> flowIds;
    /** By the Flow's id: the competing executor that ran it, by position; -1 for none yet. */
    final AtomicIntegerArray ranBy;
    private long startedAt;
    private long endedAt;

    Submissions(int flowCount, int concurrency, int rate, int burstSize, long burstInterval) {
      this.flowCount = flowCount;
      this.concurrency = concurrency;
      this.rate = rate;
      this.burstSize = burstSize;
      this.burstInterval = burstInterval;
      this.calledAt = new AtomicLongArray(flowCount);
      this.acknowledgedAt = new AtomicLongArray(flowCount);
      this.ranBy = new AtomicIntegerArray(flowCount);
      this.flowIds = new AtomicReferenceArray<>(flowCount);
      for (int i = 0; i < flowCount; i++) {
        ranBy.set(i, -1);
      }
    }

    /** The executor at {@code executor} started running {@code flowId}: the first one that does is kept. */
    void ran(FlowId flowId, int executor) {
      Integer flow = byFlowId.get(flowId.toString());
      if (flow != null) {
        ranBy.compareAndSet(flow, -1, executor);
      }
    }

    /** When the schedule started, in nanoTime. */
    long startedAt() {
      return startedAt;
    }

    /** Submits every Flow, due at {@code dueAt}, at once if null; returns once all are acknowledged. */
    void run(List<ClusterFlowCreator> creators, @Nullable Instant dueAt) throws Exception {
      Semaphore free = new Semaphore(concurrency);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      startedAt = System.nanoTime();
      for (int id = 0; id < flowCount; id++) {
        if (burstSize > 0 && id % burstSize == 0) {
          // On schedule, whatever earlier bursts left: late only if submitting the last one took longer
          long wait = startedAt + (id / burstSize) * burstInterval - System.nanoTime();
          if (wait > 0) {
            TimeUnit.NANOSECONDS.sleep(wait);
          }
        }
        if (rate > 0) {
          long wait = startedAt + id * 1_000_000_000L / rate - System.nanoTime();
          if (wait > 0) {
            TimeUnit.NANOSECONDS.sleep(wait);
          }
        }
        assertTrue(free.tryAcquire(60, TimeUnit.SECONDS), "a submission unanswered for 60 s");
        int flow = id;
        FlowerId flowerId = new FlowerId();
        // Known before it's created: an executor may run it before the creator hears of its commit
        byFlowId.put(flowerId.toString(), flow);
        flowIds.set(flow, flowerId.toString());
        calledAt.set(flow, System.nanoTime());
        CompletableFuture<?> unused =
            creators
                .get(flow % creators.size())
                .create(flowerId, new BenchFlow(flow), dueAt)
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

    /** When the last submission was acknowledged, in nanoTime. */
    long endedAt() {
      return endedAt;
    }
  }

  /**
   * A local group's ranking, with its hints delivered here instead, as {@link LocalPickUpGroup#notifyOthers} does, so
   * that each executor's received wake-ups are counted: the executor can't count them without production changes.
   */
  static final class CountingPeers implements PickUpPeers {
    private final LocalPickUpGroup group;
    private volatile List<ClusterExecutor> executors = List.of();
    private volatile AtomicLongArray received = new AtomicLongArray(0);

    CountingPeers(LocalPickUpGroup group) {
      this.group = group;
    }

    void executors(List<ClusterExecutor> members) {
      received = new AtomicLongArray(members.size());
      executors = List.copyOf(members);
    }

    /** The peer wake-ups each executor got so far, by position. */
    long[] snapshot() {
      AtomicLongArray counts = received;
      long[] copy = new long[counts.length()];
      for (int i = 0; i < copy.length; i++) {
        copy[i] = counts.get(i);
      }
      return copy;
    }

    @Override
    public Position position(String nodeId, List<NodeConfig> members) {
      return group.position(nodeId, members);
    }

    @Override
    public int notifyOthers(String nodeId) {
      List<ClusterExecutor> current = executors;
      AtomicLongArray counts = received;
      int asked = 0;
      for (int i = 0; i < current.size(); i++) {
        ClusterExecutor executor = current.get(i);
        ClusterExecutor.Node node = executor.currentNode();
        if (node != null && !node.nodeId().equals(nodeId)) {
          if (i < counts.length()) {
            counts.incrementAndGet(i);
          }
          executor.requestPickUp();
          asked++;
        }
      }
      return asked;
    }
  }

  /** Tells executors of this JVM directly: one, in turn; always the first; or all. */
  static final class BenchNotifier implements FlowSubmissionNotifier {
    private final String mode;
    /** Those to tell, and how often each was told, by position; none until they've started. */
    private volatile Recipients recipients = new Recipients(List.of(), new AtomicLongArray(0));
    final AtomicLong notifications = new AtomicLong();
    final AtomicLong requests = new AtomicLong();

    private record Recipients(List<ClusterExecutor> executors, AtomicLongArray received) {}

    BenchNotifier(String mode) {
      this.mode = mode;
    }

    void executors(List<ClusterExecutor> executors) {
      recipients = new Recipients(List.copyOf(executors), new AtomicLongArray(executors.size()));
    }

    /** The requests the executor at {@code index} got from submissions. */
    long received(int index) {
      Recipients current = recipients;
      return index < current.received.length() ? current.received.get(index) : 0;
    }

    @Override
    public void notifyWorkAvailable() {
      Recipients current = recipients;
      int count = current.executors.size();
      if (mode.equals("off") || count == 0) {
        return;
      }
      long turn = notifications.getAndIncrement();
      int from = 0;
      int to = count;
      if (mode.equals("one")) {
        from = (int) (turn % count);
        to = from + 1;
      } else if (mode.equals("fixed")) {
        to = 1;
      }
      for (int i = from; i < to; i++) {
        requests.incrementAndGet();
        current.received.incrementAndGet(i);
        current.executors.get(i).requestPickUp();
      }
    }

    String describe() {
      return switch (mode) {
        case "one" -> "one executor for each submission, in turn, besides polling";
        case "fixed" -> "the same executor, bench-0, for each submission, besides polling";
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
  /** Told of each step's run, by the Flow's id and the step's index: the executor-death benchmark's victim reports them. */
  @Nullable static volatile BiConsumer<Long, Integer> onStep;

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
    if (id < 0) {
      return -1;
    }
    BiConsumer<Long, Integer> listener = onStep;
    if (listener != null) {
      listener.accept(id, step);
    }
    return stepRuns[(int) id].incrementAndGet(step);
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
