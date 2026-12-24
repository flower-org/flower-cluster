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
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.ephemra.EphemraConfig;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The cluster's throughput: executors competing for many Flows due at once, each three steps with no delay between
 * b and c, so the time goes to persistence and coordination. Asserts only correctness (each Flow finishes once, with
 * all its checkpoints); the numbers are reported, never asserted, so a slow machine can't fail it.
 *
 * <p>Opt-in: runs only when {@code FLOWER_BENCHMARK} is set, besides {@link TestDatabases}' {@code FLOWER_MYSQL_HOST}.
 * With {@code FLOWER_GALERA_HOST_2}, executors alternate between the two members. Tuned by:
 *
 * <ul>
 *   <li>{@code FLOWER_BENCHMARK_FLOWS}: Flows, 2000
 *   <li>{@code FLOWER_BENCHMARK_EXECUTORS}: competing executors, 4
 *   <li>{@code FLOWER_BENCHMARK_CAPACITY}: each executor's maxRunning, 50
 *   <li>{@code FLOWER_BENCHMARK_PAGE}: each executor's pick-up page size, 20
 *   <li>{@code FLOWER_BENCHMARK_POOL}: each executor's connections, 20
 *   <li>{@code FLOWER_BENCHMARK_HEARTBEAT_POOL}: of those, how many each competing executor reserves for its
 *       Ephemra node's establishment and heartbeats, in a pool of their own; 0, the default, shares one pool
 *   <li>{@code FLOWER_BENCHMARK_AGGRESSIVE}: if {@code 1}, a stress run: heartbeats every 250 ms, expiry after 5 s,
 *       in place of Ephemra's defaults (3 s and 10 s). Twelve times the heartbeats, with less tolerance for a slow
 *       database: not representative throughput
 *   <li>{@code FLOWER_BENCHMARK_LEAD_SECONDS}: from seeding's start to when every Flow is due, 120: seeding must
 *       finish, and the executors join, within it
 * </ul>
 *
 * <p>Reports four rates over one window, from the Flows' due time until every Flow is confirmed FINISHED in the
 * database: committed Transitions per second, the primary one; committed checkpoints per second; successful
 * acquisitions per second, overall and per executor; and finished Flows per second. Checkpoints are counted from
 * the Flows' versions, each committed checkpoint bumping its Flow's by one. A Flow's last checkpoint, after it
 * finishes, records its completion and has no Transition: Transitions are checkpoints less one a Flow. Also reports
 * the time from due to each Flow's step c first running (p50, p90, p99, max), steps run again, executors that lost
 * their membership, and on Galera, each member's certification failures and brute-force aborts over the window.
 * Per member, from its status counters and its {@code performance_schema} where it has one, from the window's
 * start snapshot, just before the due time, to its end: prepared executions, transactions, statements by kind
 * (heartbeats, acquisitions, checkpoints, finalizations, the guard's, ...), and row operations by table: see {@link
 * BenchmarkDatabaseActivity}. The benchmark turns on the instruments that needs, where it may.
 * To standard output, and to {@code build/benchmark/}. Uses its own tables, prefixed {@code cluster_bench_}.
 *
 * <p>Flows are seeded by short-lived executors, {@value #PER_SEEDER} each, which release them as they shut down:
 * one seeder releasing every Flow at once would measure that release, not the cluster.
 */
@Timeout(value = 60, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ClusterBenchmarkIT {
  private static final String PREFIX = "cluster_bench_";
  private static final ClusterTables TABLES = ClusterTables.withPrefix(PREFIX);
  /** How long before the Flows' due time the window's start is snapshotted. */
  private static final long SNAPSHOT_LEAD_MILLIS = 500;
  /** How many Flows each seeder starts, then releases as it shuts down. */
  private static final int PER_SEEDER = 100;
  /** How many Flows a seeder starts at once, before waiting for them to be saved. */
  private static final int SEED_BATCH = 10;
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

  @Test
  void throughput() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    assumeTrue(System.getenv("FLOWER_BENCHMARK") != null, "FLOWER_BENCHMARK not set");
    int flowCount = intEnv("FLOWER_BENCHMARK_FLOWS", 2000);
    int executorCount = intEnv("FLOWER_BENCHMARK_EXECUTORS", 4);
    int capacity = intEnv("FLOWER_BENCHMARK_CAPACITY", 50);
    int pageSize = intEnv("FLOWER_BENCHMARK_PAGE", 20);
    int poolSize = intEnv("FLOWER_BENCHMARK_POOL", 20);
    int heartbeatConnections = intEnv("FLOWER_BENCHMARK_HEARTBEAT_POOL", 0);
    assertTrue(
        heartbeatConnections >= 0 && heartbeatConnections < poolSize,
        "FLOWER_BENCHMARK_HEARTBEAT_POOL must be at least 0, and less than FLOWER_BENCHMARK_POOL");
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

      // A Flow run without interruption: its version counts its committed checkpoints
      ClusterExecutor first =
          executor(pool(vertx, members.get(0), poolSize, pools), null, "bench-seed-0", 1, 1, running);
      FlowFuture<BenchFlow> reference = first.start(new BenchFlow(-1, 0));
      assertEquals("abc", reference.getFuture().get(60, TimeUnit.SECONDS).trail);
      long checkpointsPerFlow = Objects.requireNonNull(stored(first, reference.getFlowId().toString())).version();
      stop(first, running);

      long seedingStarted = System.currentTimeMillis();
      long dueAt = seedingStarted + leadMillis;
      int seeders = 0;
      for (int from = 0; from < flowCount; from += PER_SEEDER) {
        seeders++;
        Pool seedPool = pool(vertx, members.get(seeders % members.size()), poolSize, pools);
        ClusterExecutor seeder = executor(seedPool, null, "bench-seed-" + seeders, 1, 1, running);
        for (int batch = from; batch < Math.min(flowCount, from + PER_SEEDER); batch += SEED_BATCH) {
          List<String> seeding = new ArrayList<>();
          for (int id = batch; id < Math.min(flowCount, batch + SEED_BATCH); id++) {
            seeding.add(seeder.start(new BenchFlow(id, dueAt)).getFlowId().toString());
          }
          for (String flowId : seeding) {
            awaitTrue(() -> delayed(seeder, flowId), "Flow " + flowId + " seeded", Duration.ofSeconds(60));
          }
        }
        stop(seeder, running);
        // Its connections closed now, not at the end: seeders' idle connections would add up
        await(seedPool.close());
        pools.remove(seedPool);
      }
      long seedingMillis = System.currentTimeMillis() - seedingStarted;

      List<ClusterExecutor> pickers = new ArrayList<>();
      List<String> joinedAs = new ArrayList<>();
      for (int i = 0; i < executorCount; i++) {
        MySQLConnectOptions member = members.get(i % members.size());
        // The reserved connections come out of the executor's budget
        ClusterExecutor picker =
            executor(
                pool(vertx, member, poolSize - heartbeatConnections, pools),
                heartbeatConnections == 0 ? null : pool(vertx, member, heartbeatConnections, pools),
                "bench-" + i,
                capacity,
                pageSize,
                running);
        pickers.add(picker);
        joinedAs.add(Objects.requireNonNull(picker.currentNode()).nodeId());
      }
      assertTrue(
          System.currentTimeMillis() < dueAt,
          "seeding took " + seedingMillis + " ms, and the executors joined, after the Flows were due: raise "
              + "FLOWER_BENCHMARK_LEAD_SECONDS");
      // The window's start, snapshotted just before it: no Flow is due yet, so no checkpoint or acquisition is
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
      List<BenchmarkDatabaseActivity.Snapshot> activityBefore = new ArrayList<>();
      for (Pool member : memberPools) {
        activityBefore.add(activity.snapshot(member));
      }
      assertTrue(
          System.currentTimeMillis() < dueAt,
          "the window's start snapshotted after the Flows were due: raise FLOWER_BENCHMARK_LEAD_SECONDS");

      long deadline = dueAt + TimeUnit.MINUTES.toMillis(30);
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
              count(admin, finishedSql, BenchFlow.NAME, FlowStatus.FINISHED.name(), checkpointsPerFlow)
                  == flowCount + 1L,
          "every Flow FINISHED with " + checkpointsPerFlow + " committed checkpoints, the reference included",
          Duration.ofSeconds(60));
      long windowEnd = System.currentTimeMillis();
      long[] conflictsAfter = galeraConflicts(memberPools);
      List<BenchmarkDatabaseActivity.Snapshot> activityAfter = new ArrayList<>();
      for (Pool member : memberPools) {
        activityAfter.add(activity.snapshot(member));
      }
      long checkpoints = count(admin, versionsSql, BenchFlow.NAME) - versionsBefore;
      long acquisitions = acquisitions(pickers) - acquisitionsBefore;
      assertEquals(0, count(admin, "SELECT COUNT(*) FROM {flocker_resource}"), "Flows' resources left");
      // Each Flow's last checkpoint records its completion, without a Transition
      long transitions = checkpoints - flowCount;
      int replays = 0;
      for (int id = 0; id < flowCount; id++) {
        int[] runs = BenchFlow.runs(id);
        assertEquals(1, runs[0], "step a of Flow " + id);
        assertTrue(runs[1] >= 1 && runs[2] >= 1, "steps b and c of Flow " + id);
        replays += runs[1] - 1 + runs[2] - 1;
      }

      long[] latencies = new long[flowCount];
      for (int id = 0; id < flowCount; id++) {
        latencies[id] = BenchFlow.finishedAt.get(id) - dueAt;
      }
      Arrays.sort(latencies);
      double seconds = Math.max(1, windowEnd - dueAt) / 1000.0;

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
      line(report, "seeding: %d ms, by %d seeders", seedingMillis, seeders);
      line(
          report,
          "Ephemra timings: %s",
          STRESS
              ? "AGGRESSIVE, a stress run: 250 ms heartbeats, 5 s expiry"
              : "Ephemra's defaults: 3 s heartbeats, 10 s expiry");
      line(report, "window, from due until every Flow is confirmed FINISHED: %.2f s", seconds);
      line(report, "committed Transitions: %.1f/s (%d)", transitions / seconds, transitions);
      line(report, "committed checkpoints: %.1f/s (%d)", checkpoints / seconds, checkpoints);
      line(report, "successful acquisitions: %.1f/s (%d)", acquisitions / seconds, acquisitions);
      line(report, "finished Flows: %.1f/s (%d)", flowCount / seconds, flowCount);
      line(
          report,
          "due to step c's first run: p50 %d ms, p90 %d ms, p99 %d ms, max %d ms",
          percentile(latencies, 50),
          percentile(latencies, 90),
          percentile(latencies, 99),
          latencies[latencies.length - 1]);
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
      System.out.print(report);
      Path dir = Path.of("build", "benchmark");
      Files.createDirectories(dir);
      Files.writeString(
          dir.resolve("cluster-benchmark-" + System.currentTimeMillis() + ".txt"),
          report.toString(),
          StandardCharsets.UTF_8);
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
      String executorId,
      int capacity,
      int pageSize,
      List<ClusterExecutor> running)
      throws Exception {
    ClusterExecutor.Builder builder =
        ClusterExecutor.builder(pool, executorId)
            .tables(TABLES)
            .flowTypes(BenchFlow.class)
            .ephemraConfig(EPHEMRA)
            .maxRunning(capacity)
            .pickUpPageSize(pageSize)
            .pollInterval(Duration.ofMillis(100))
            .sweepInterval(Duration.ofSeconds(1))
            .drainTimeout(Duration.ofSeconds(60));
    if (heartbeatPool != null) {
      builder.heartbeatPool(heartbeatPool);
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
    Pool pool = MySQLBuilder.pool().with(new PoolOptions().setMaxSize(size)).connectingTo(options).using(vertx).build();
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

  private static boolean delayed(ClusterExecutor executor, String flowId) {
    StoredFlow stored = stored(executor, flowId);
    return stored != null && stored.status() == FlowStatus.RUNNING && stored.executeAt() != null;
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

  private static void line(StringBuilder report, String format, Object... args) {
    report.append(String.format(Locale.ROOT, format, args)).append('\n');
  }

  private static int intEnv(String name, int fallback) {
    return Integer.parseInt(TestDatabases.env(name, String.valueOf(fallback)));
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(60, TimeUnit.SECONDS);
  }
}

/**
 * The benchmark's Flow: step a, then b once its due time comes, then c at once. Each step adds its letter to the
 * state, and counts its runs by the Flow's id; c also records when it finished.
 */
@FlowType(name = BenchFlow.NAME, firstStep = "a")
@Persistent
class BenchFlow {
  static final String NAME = "ClusterBench_ThreeStep";
  /** By the Flow's id: runs of a, b and c, in this JVM. */
  private static volatile AtomicIntegerArray[] stepRuns = new AtomicIntegerArray[0];
  /** By the Flow's id: when c first ran, in epoch milliseconds; its checkpoint, and the Flow's last, commit after. */
  static volatile AtomicLongArray finishedAt = new AtomicLongArray(0);
  private static final AtomicInteger FINISHED = new AtomicInteger();

  @State @Persist long id;
  /** When b is due, in epoch milliseconds. */
  @State @Persist long dueAtMillis;
  @State @Persist String trail = "";

  BenchFlow() {}

  BenchFlow(long id, long dueAtMillis) {
    this.id = id;
    this.dueAtMillis = dueAtMillis;
  }

  static void reset(int flowCount) {
    AtomicIntegerArray[] fresh = new AtomicIntegerArray[flowCount];
    for (int i = 0; i < flowCount; i++) {
      fresh[i] = new AtomicIntegerArray(3);
    }
    stepRuns = fresh;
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
  static Transition a(
      @In long id,
      @In long dueAtMillis,
      @InOut(throwIfNull = true) InOutPrm<String> trail,
      @StepRef Transition b) {
    ran(id, 0, "a", trail);
    return b.setDelay(Duration.ofMillis(Math.max(1, dueAtMillis - System.currentTimeMillis())));
  }

  @SimpleStepFunction
  static Transition b(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition c) {
    ran(id, 1, "b", trail);
    return c;
  }

  @SimpleStepFunction
  static Transition c(@In long id, @InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    if (ran(id, 2, "c", trail) == 1) {
      finishedAt.set((int) id, System.currentTimeMillis());
      FINISHED.incrementAndGet();
    }
    return end;
  }
}
