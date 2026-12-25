package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.persistence.FlowStatus;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** What {@link RawDatabaseBenchmarkIT} does without a database: its mix, its checks and its conclusions. */
class RawDatabaseBenchmarkTest {
  private static final RawResults.Probe FAST = new RawResults.Probe(0.1, 0.2, 0.1, 0.1);

  /** Lines of the 2,000-Flow report of 1807ab8, 25 December 2026. */
  private static final String REPORT =
      """
      flower-cluster benchmark, 2026-12-25T10:36:03.775633352Z
      flows 2000, executors 4, capacity 200, page size 20, connections 20 each
      heartbeats: a pool of their own, 2 of each executor's 20 connections
      window, from due until every Flow is confirmed FINISHED: 54.55 s
      committed Transitions: 73.3/s (4000)
      committed checkpoints: 110.0/s (6000)
      successful acquisitions: 36.7/s (2000)
        bench-0: 510 acquisitions, 9.3/s
          observed: acquisition|ACQUIRED 510, acquisition|TAKEN_BY_ANOTHER 1135
          prepared executions, server-wide: 764.9/s (42105)
        acquisition-latency|TAKEN_BY_ANOTHER: 4701, min 134.6 ms, p50 671.1 ms
        acquisition|ACQUIRED: 2000
        acquisition|TAKEN_BY_ANOTHER: 4701
      """;

  @Test
  void mixMatchesTheFlowerReport() {
    RawMix.FlowerRun run = RawMix.parse("D201", REPORT);
    assertNotNull(run);
    assertEquals(new RawMix.Transactions(2000, 4701, 4000, 2000), run.transactions());
    assertEquals(RawMix.of(2000, 4701), run.transactions());
    assertEquals(72, run.mainConnections());
    assertEquals(146.7, run.committedPerSecond(), 0.05);
    // The rest are polls, sweeps and heartbeats: a few for each of its 91 polls and 92 sweeps
    long others = run.reportedPrepared() - run.transactions().prepared();
    assertEquals(41_402, run.transactions().prepared());
    assertTrue(others > 0 && others < 0.02 * run.reportedPrepared(), "others: " + others);
    assertNull(RawMix.parse("empty", ""));
    assertNull(RawMix.parse("no observers", REPORT.replaceAll("(?m)^ +acquisition\\|.*\n", "")));
  }

  @Test
  void countsStatementsAndRoundTrips() {
    RawMix.Transactions flow = RawMix.of(1, 0);
    assertEquals(16, flow.prepared());
    assertEquals(4, flow.committed());
    assertEquals(7, flow.savepoints());
    assertEquals(0, flow.rollbacks());
    assertEquals(62, flow.roundTrips());
    RawMix.Transactions lost = new RawMix.Transactions(0, 1, 0, 0);
    assertEquals(2, lost.prepared());
    assertEquals(2, lost.rollbacks());
    assertEquals(10, lost.roundTrips());
    assertEquals(0, lost.committed());
  }

  @Test
  void lossesKeepTheRatio() {
    long total = 0;
    for (int i = 0; i < 1000; i++) {
      int losses = RawMix.losses(i, 2.32);
      assertTrue(losses == 2 || losses == 3, "losses: " + losses);
      total += losses;
      assertEquals((long) Math.floor((i + 1) * 2.32), total);
      assertEquals(0, RawMix.losses(i, 0));
    }
    assertArrayEquals(new int[] {0, 0, 1, 1, 1, 2, 2}, RawWorkload.attempts(3, 1.5));
  }

  @Test
  void refusesASchemaThatIsNotItsOwn() {
    assertNull(RawMix.refusal("flower_raw", "flower", List.of()));
    assertNull(RawMix.refusal("flower_raw", "flower", List.of(RawMix.MARKER, "raw_bench_flower_flow")));
    assertNotNull(RawMix.refusal("flower", "flower", List.of()));
    assertNotNull(RawMix.refusal("flower_raw", "flower", List.of("raw_bench_flower_flow")));
    assertNotNull(RawMix.refusal("flower_raw", "flower", List.of(RawMix.MARKER, "flower_flow")));
    assertNotNull(RawMix.refusal("a`b", "flower", List.of()));
    // All it drops is what the check covers
    for (String table : RawWorkload.tableNames()) {
      assertTrue(table.startsWith(RawMix.TABLE_PREFIX), table);
    }
  }

  @Test
  void capturesFlowersOwnCheckpoints() throws Exception {
    RawCheckpoints saves = RawCheckpoints.capture();
    assertEquals(saves.waitingVersion(), saves.second().expectedVersion());
    assertEquals(saves.waitingVersion() + 2, saves.last().expectedVersion());
    assertEquals(FlowStatus.RUNNING, saves.third().status());
    assertEquals(FlowStatus.FINISHED, saves.last().status());
    assertTrue(saves.second().checkpoint().length > 0);
    // Seeded ids are of the same length and randomness, as the index sees them
    assertEquals(UUID.randomUUID().toString().length(), saves.waiting().flowId().length());
  }

  @Test
  void findsStatementsThatDoNotAddUp() {
    RawMix.Transactions ran = RawMix.of(10, 5);
    Map<String, Long> before = new HashMap<>();
    Map<String, Long> after = new HashMap<>();
    long[] counts = {ran.prepared(), ran.attempted(), ran.committed(), ran.rollbacks(), ran.savepoints()};
    String[] names = {"Com_stmt_execute", "Com_begin", "Com_commit", "Com_rollback", "Com_savepoint"};
    for (int i = 0; i < names.length; i++) {
      before.put(names[i], 100L);
      after.put(names[i], 100 + counts[i]);
    }
    assertEquals(List.of(), RawWorkload.mismatches(ran, before, after));
    after.merge("Com_commit", 1L, Long::sum);
    assertEquals(List.of("Com_commit 41, expected 40"), RawWorkload.mismatches(ran, before, after));
    after.remove("Com_commit");
    assertEquals(List.of("Com_commit isn't reported"), RawWorkload.mismatches(ran, before, after));
  }

  @Test
  void histogramIsCloseAbove() {
    RawHistogram histogram = new RawHistogram();
    for (int i = 1; i <= 1000; i++) {
      histogram.record(i * 1_000_000L);
    }
    assertEquals(500.5, histogram.meanMillis(), 1e-6);
    for (int percent : new int[] {50, 95, 99}) {
      double exact = percent * 10;
      double got = histogram.percentileMillis(percent);
      assertTrue(got >= exact && got <= exact * 1.04, percent + ": " + got);
    }
    for (long value : new long[] {0, 31, 32, 33, 1_000_003, Long.MAX_VALUE}) {
      int index = RawHistogram.index(value);
      assertTrue(value <= RawHistogram.upperBound(index) || value == Long.MAX_VALUE, "above " + value);
      assertTrue(index == 0 || value > RawHistogram.upperBound(index - 1), "below " + value);
    }
    assertEquals(0, new RawHistogram().percentileMillis(99));
  }

  @Test
  void readsProc() {
    assertArrayEquals(new long[] {160, 1000}, RawHost.cpuTicks("cpu  100 10 40 800 40 2 3 5 7 9"));
    String nvme = "259 0 nvme0n1 1 2 3 4 50 6 7 80 9 100 11 12 13 14 15 16 170";
    Map<String, long[]> disks = RawHost.disks(List.of(nvme, nvme.replace("nvme0n1", "nvme0n1p1")));
    assertEquals(1, disks.size());
    assertEquals(RawHost.Owner.SERVER, RawHost.owner("5", "mariadbd", "1", null));
    assertEquals(RawHost.Owner.OTHER, RawHost.owner("5", "mariadbd", "1", "6"));
    assertEquals(RawHost.Owner.PROXY, RawHost.owner("5", "pasta.avx2", "1", null));
    assertEquals(RawHost.Owner.CLIENT, RawHost.owner("1", "java", "1", null));
  }

  private static RawResults.Trial trial(
      String phase, RawWorkload.Kind kind, int level, double tps, Map<String, Double> more) {
    return trial(phase, kind, level, 1, tps, more);
  }

  private static RawResults.Trial trial(
      String phase, RawWorkload.Kind kind, int level, int repeat, double tps, Map<String, Double> more) {
    Map<String, Double> values =
        new HashMap<>(Map.of("committed_tps", tps, "seconds", 10.0, "mean_ms", 10.0, "losses_per_win", 2.35));
    // A quiet host, nothing at its limit
    values.putAll(
        Map.of(
            "host_cpus", 8.0, "host_busy_cores", 2.0, "server_cores", 1.0, "client_cores", 0.5, "proxy_cores", 0.1,
            "unrelated_cores", 0.4, "busiest_event_loop", 0.2));
    values.putAll(more);
    return new RawResults.Trial(phase, kind, level, repeat, null, values);
  }

  private static RawResults.Trial failed(String phase, int level) {
    return new RawResults.Trial(
        phase, RawWorkload.Kind.MIXED, level, 1, "it failed", Map.of("committed_tps", 9000.0));
  }

  /** Levels 8 to 256, the peak at 64: each swept once, and repeated three times. */
  private static List<RawResults.Trial> plateau(Map<String, Double> more) {
    List<RawResults.Trial> trials = new ArrayList<>();
    double[] tps = {100, 200, 390, 400, 395, 380};
    for (int i = 0; i < tps.length; i++) {
      trials.add(trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, 8 << i, tps[i], more));
      for (int repeat = 1; repeat <= 3; repeat++) {
        trials.add(trial(RawResults.CONFIRM, RawWorkload.Kind.MIXED, 8 << i, repeat, tps[i] + repeat, more));
      }
    }
    return trials;
  }

  private static final Map<String, Double> LOCKS = Map.of("row_lock_wait_ms", 200_000.0);

  private static String conclusion(List<RawResults.Trial> trials, RawResults.Probe probe) {
    return String.join("\n", RawResults.conclude(trials, RawWorkload.Kind.MIXED, probe, "ram"));
  }

  private static void assertNoCeiling(String conclusion, String because) {
    assertTrue(conclusion.contains(because), conclusion);
    assertTrue(conclusion.contains("Not the server's ceiling"), conclusion);
    assertFalse(conclusion.contains("This is a ceiling"), conclusion);
  }

  @Test
  void findsThePeak() {
    List<RawResults.Trial> trials = plateau(Map.of());
    var sweep = RawResults.levels(trials, RawWorkload.Kind.MIXED, RawResults.SWEEP);
    assertEquals(64, RawResults.peak(sweep));
    assertEquals(32, RawResults.enough(sweep));
    assertEquals(List.of(16, 32, 64, 72, 128), RawResults.toConfirm(sweep, 72));
    // A failed trial counts for nothing
    trials.add(failed(RawResults.SWEEP, 512));
    assertEquals(64, RawResults.peak(RawResults.levels(trials, RawWorkload.Kind.MIXED, RawResults.SWEEP)));
  }

  @Test
  void aPlateauNeedsSuccessfulLevelsPastThePeak() {
    RawWorkload.Kind mixed = RawWorkload.Kind.MIXED;
    List<RawResults.Trial> all = plateau(Map.of());
    assertNull(RawResults.noPlateau(all, mixed, 64));
    // One level past it, and none
    assertNotNull(RawResults.noPlateau(all, mixed, 128));
    assertNotNull(RawResults.noPlateau(all, mixed, 256));

    // Two past it, but a higher one failed
    List<RawResults.Trial> withFailure = new ArrayList<>(all);
    withFailure.add(failed(RawResults.SWEEP, 512));
    assertEquals("trials past the peak failed, at [512]", RawResults.noPlateau(withFailure, mixed, 64));
    // Below the peak, a failure doesn't hide a higher rate past it
    List<RawResults.Trial> below = new ArrayList<>(all);
    below.add(failed(RawResults.SWEEP, 4));
    assertNull(RawResults.noPlateau(below, mixed, 64));

    // Swept past it, but nothing past it repeated
    List<RawResults.Trial> unrepeated = new ArrayList<>(all);
    unrepeated.removeIf(t -> t.phase().equals(RawResults.CONFIRM) && t.concurrency() > 64);
    assertNotNull(RawResults.noPlateau(unrepeated, mixed, 64));
  }

  @Test
  void aTrialRunAgainSuccessfullyIsNotMissing() {
    List<RawResults.Trial> trials = new ArrayList<>(List.of(failed(RawResults.SWEEP, 64)));
    assertEquals(1, RawResults.incomplete(trials).size());
    trials.add(trial(RawResults.SWEEP, RawWorkload.Kind.CONTENDED, 64, 100, Map.of()));
    trials.add(trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, 64, 2, 100, Map.of()));
    assertEquals(1, RawResults.incomplete(trials).size());
    trials.add(trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, 64, 100, Map.of()));
    assertEquals(List.of(), RawResults.incomplete(trials));
  }

  @Test
  void onlyClaimsACeilingTheServerSet() {
    String server = conclusion(plateau(LOCKS), FAST);
    assertTrue(server.contains("with 32 in flight: **row locks") && server.contains("This is a ceiling"), server);

    // The same, with the driver full too
    String client = conclusion(plateau(Map.of("row_lock_wait_ms", 200_000.0, "busiest_event_loop", 0.97)), FAST);
    assertNoCeiling(client, "with 32 in flight: **the driver");
    assertNoCeiling(conclusion(plateau(Map.of()), FAST), "**not identified**");
    // On a host busy with something else, though not full
    assertNoCeiling(
        conclusion(plateau(Map.of("row_lock_wait_ms", 200_000.0, "unrelated_cores", 4.0)), FAST),
        "busy with unrelated work: up to 4.0 of its 8 cores");

    // A trial failed, wherever it was
    List<RawResults.Trial> incomplete = plateau(LOCKS);
    incomplete.add(failed(RawResults.SWEEP, 4));
    assertNoCeiling(conclusion(incomplete, FAST), "incomplete: 1 of its trials failed");

    // One trial a level, still rising at the last
    List<RawResults.Trial> rising = new ArrayList<>();
    for (int level = 1; level <= 256; level *= 2) {
      rising.add(trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, level, 10 * level, LOCKS));
    }
    assertNoCeiling(conclusion(rising, FAST), "no plateau shown");
    assertNoCeiling(conclusion(rising, FAST), "not confirmed");
    assertFalse(conclusion(rising, FAST).contains("First bottleneck"));
  }

  /** {@code trials}, with {@code change} made to the values of those at {@code level} in {@code phase}. */
  private static List<RawResults.Trial> changed(
      List<RawResults.Trial> trials, String phase, int level, Consumer<Map<String, Double>> change) {
    List<RawResults.Trial> changed = new ArrayList<>();
    for (RawResults.Trial trial : trials) {
      Map<String, Double> values = new HashMap<>(trial.values());
      if (trial.phase().equals(phase) && trial.concurrency() == level) {
        change.accept(values);
      }
      changed.add(
          new RawResults.Trial(
              trial.phase(), trial.kind(), trial.concurrency(), trial.repeat(), trial.problem(), values));
    }
    return changed;
  }

  @Test
  void claimsNoCeilingWithoutTheHostsFigures() {
    String missing = "wasn't measured in every trial";
    for (String column :
        List.of(
            "host_cpus", "host_busy_cores", "server_cores", "client_cores", "proxy_cores", "unrelated_cores",
            "busiest_event_loop")) {
      // Missing at the peak, and at the smallest sufficient level
      for (int level : new int[] {64, 32}) {
        assertNoCeiling(
            conclusion(changed(plateau(LOCKS), RawResults.CONFIRM, level, v -> v.remove(column)), FAST), missing);
      }
      assertNoCeiling(
          conclusion(changed(plateau(LOCKS), RawResults.CONFIRM, 64, v -> v.put(column, Double.NaN)), FAST), missing);
    }
    // The server's process wasn't found
    assertNoCeiling(
        conclusion(changed(plateau(LOCKS), RawResults.CONFIRM, 64, v -> v.put("server_cores", 0.0)), FAST), missing);
    // No figures at all, as when it isn't Linux
    assertNoCeiling(
        conclusion(
            changed(
                plateau(LOCKS),
                RawResults.CONFIRM,
                64,
                v -> v.keySet().removeIf(c -> c.endsWith("_cores") || c.equals("host_cpus"))),
            FAST),
        missing);
  }

  @Test
  void looksForBottlenecksAtThePeakToo() {
    // Row locks with 32 in flight, enough for 95%; at the peak, 64, the client was full
    String conclusion =
        conclusion(changed(plateau(LOCKS), RawResults.CONFIRM, 64, v -> v.put("busiest_event_loop", 0.97)), FAST);
    assertTrue(conclusion.contains("with 32 in flight: **row locks"), conclusion);
    assertNoCeiling(conclusion, "At the highest, with 64 in flight: **the driver");
    assertNoCeiling(conclusion, "other than the server was at its limit with 64 in flight");
    // Nothing found at the peak
    assertNoCeiling(
        conclusion(changed(plateau(LOCKS), RawResults.CONFIRM, 64, v -> v.remove("row_lock_wait_ms")), FAST),
        "no bottleneck was identified with 64 in flight");
  }

  @Test
  void theSweepMustAgreeWithTheConfirmedPeak() {
    // 256 swept faster than the confirmed peak of 402/s, though not repeated; and as fast, within 5%
    List<RawResults.Trial> unrepeated = plateau(LOCKS);
    unrepeated.removeIf(t -> t.phase().equals(RawResults.CONFIRM) && t.concurrency() == 256);
    assertNoCeiling(
        conclusion(changed(unrepeated, RawResults.SWEEP, 256, v -> v.put("committed_tps", 600.0)), FAST),
        "the sweep measured more, 600/s at 256 against 402/s");
    assertNull(
        RawResults.noPlateau(
            changed(unrepeated, RawResults.SWEEP, 256, v -> v.put("committed_tps", 415.0)),
            RawWorkload.Kind.MIXED,
            64));
    // Faster below the peak
    assertNoCeiling(
        conclusion(changed(plateau(LOCKS), RawResults.SWEEP, 16, v -> v.put("committed_tps", 600.0)), FAST),
        "the sweep measured more, 600/s at 16");
    // Slower than when repeated
    assertNoCeiling(
        conclusion(changed(plateau(LOCKS), RawResults.SWEEP, 128, v -> v.put("committed_tps", 200.0)), FAST),
        "disagree at 128: 200/s and 397/s");
  }

  @Test
  void aBusyHostPastThePeakShowsNoPlateau() {
    for (String phase : List.of(RawResults.SWEEP, RawResults.CONFIRM)) {
      assertNoCeiling(
          conclusion(changed(plateau(LOCKS), phase, 128, v -> v.put("unrelated_cores", 4.0)), FAST),
          "affected the higher levels [128]");
      assertNoCeiling(
          conclusion(changed(plateau(LOCKS), phase, 256, v -> v.remove("unrelated_cores")), FAST),
          "affected the higher levels [256]");
    }
    // One busy trial of three is enough, though their median isn't
    List<RawResults.Trial> once = plateau(LOCKS);
    once.removeIf(t -> t.phase().equals(RawResults.CONFIRM) && t.concurrency() == 128 && t.repeat() == 2);
    once.add(
        trial(
            RawResults.CONFIRM,
            RawWorkload.Kind.MIXED,
            128,
            2,
            397,
            Map.of("row_lock_wait_ms", 200_000.0, "unrelated_cores", 4.0)));
    assertNoCeiling(conclusion(once, FAST), "affected the higher levels [128]");
    // Below the smallest sufficient level it says nothing about the plateau
    assertNull(
        RawResults.noPlateau(
            changed(plateau(LOCKS), RawResults.SWEEP, 8, v -> v.put("unrelated_cores", 4.0)),
            RawWorkload.Kind.MIXED,
            64));
  }

  @Test
  void idleRoundTripsNeverExplainLatency() {
    // The first quick run's mixed workload at 2 in flight: 1.84 ms idle, 13.6 round trips, 8.4 ms in all
    Map<String, Double> quick = Map.of("mean_ms", 8.4, "round_trips_per_tx", 13.6, "commit_mean_ms", 1.0);
    String conclusion = conclusion(plateau(quick), new RawResults.Probe(1.84, 5.22, 2.14, 1.53));
    assertNoCeiling(conclusion, "**not identified**");
    assertFalse(conclusion.contains("round trip"), conclusion);
    // Stalls without load are a reason for doubt, not a bottleneck
    String stalls = conclusion(plateau(LOCKS), new RawResults.Probe(0.3, 41, 0.3, 0.3));
    assertNoCeiling(stalls, "with 32 in flight: **row locks");
    assertNoCeiling(stalls, "stalled even without load");
  }

  @Test
  void commitsShareLatencyWithTheTransactionsThatHaveNone() {
    Map<String, Double> values = Map.of("commit_mean_ms", 5.0, "mean_ms", 10.0);
    assertEquals(1, RawResults.limits(List.of(trial("sweep", RawWorkload.Kind.MIXED, 8, 100, values))).size());
    Map<String, Double> withLosses = Map.of("commit_mean_ms", 5.0, "mean_ms", 10.0, "rollback_rate", 0.4);
    assertEquals(0, RawResults.limits(List.of(trial("sweep", RawWorkload.Kind.MIXED, 8, 100, withLosses))).size());
  }

  @Test
  void comparesOnlyTheMeasuredMixAndRepeatableTrials() {
    RawMix.FlowerRun run = RawMix.parse("D201", REPORT);
    assertNotNull(run);
    List<RawResults.Trial> trials = plateau(Map.of());
    for (int repeat = 1; repeat <= 3; repeat++) {
      trials.add(trial(RawResults.CONFIRM, RawWorkload.Kind.MIXED, 72, repeat, 293.3, Map.of()));
    }
    String compared = String.join("\n", RawResults.compare(trials, run));
    assertTrue(compared.contains("mixed: Flower committed **36%** of the highest raw result"), compared);
    assertTrue(compared.contains("**50%** of the raw 293/s at its own 72 connections"), compared);
    assertTrue(compared.contains("contended: no repeatable raw result"), compared);

    // 72 measured another mix, as in the first quick run: no percentage for it, though the rest have theirs
    trials.removeIf(trial -> trial.concurrency() == 72);
    for (int repeat = 1; repeat <= 3; repeat++) {
      double losses = repeat == 1 ? 1.67 : 2.35;
      trials.add(
          trial(RawResults.CONFIRM, RawWorkload.Kind.MIXED, 72, repeat, 900, Map.of("losses_per_win", losses)));
    }
    String without = String.join("\n", RawResults.compare(trials, run));
    assertTrue(without.contains("measured differ: 72 (2.35)"), without);
    assertTrue(without.contains("**36%**") && !without.contains("its own 72"), without);

    // None measured it
    String none =
        String.join("\n", RawResults.compare(plateau(Map.of("losses_per_win", 1.67)), run));
    assertFalse(none.contains("Flower committed"), none);
  }

  /** Every worker has a connection open before any starts, and they're opened a few at a time. */
  @Test
  void opensEveryConnectionBeforeStarting() throws Exception {
    Vertx vertx = Vertx.vertx();
    try {
      AtomicInteger opening = new AtomicInteger();
      AtomicInteger open = new AtomicInteger();
      AtomicInteger mostOpening = new AtomicInteger();
      AtomicInteger mostOpen = new AtomicInteger();
      SqlConnection connection =
          fake(
              SqlConnection.class,
              () -> {
                open.decrementAndGet();
                return Future.succeededFuture();
              });
      Pool pool =
          fake(
              Pool.class,
              () -> {
                mostOpening.accumulateAndGet(opening.incrementAndGet(), Math::max);
                Promise<SqlConnection> opened = Promise.promise();
                vertx.setTimer(
                    5,
                    timer -> {
                      opening.decrementAndGet();
                      mostOpen.accumulateAndGet(open.incrementAndGet(), Math::max);
                      opened.complete(connection);
                    });
                return opened.future();
              });
      RawWorkload workload =
          new RawWorkload(vertx, pool, pool, RawWorkload.Kind.MIXED, 100, 2, RawCheckpoints.capture());
      workload.plan(10, new long[] {1});
      // They connect, then find there's nothing to do
      workload.stop();
      Future<Void> stopped = workload.start();
      RawWorkload.await(workload.connected());
      RawWorkload.await(stopped);
      RawWorkload.await(workload.close());
      assertNull(workload.failure());
      assertEquals(100, mostOpen.get());
      assertEquals(0, open.get());
      assertTrue(mostOpening.get() <= 16, "opened at once: " + mostOpening.get());
    } finally {
      RawWorkload.await(vertx.close());
    }
  }

  /** A {@code type} answering {@code getConnection} and {@code close}, the only calls expected. */
  private static <T> T fake(Class<T> type, Supplier<Object> answer) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection") || method.getName().equals("close")) {
                return answer.get();
              }
              throw new UnsupportedOperationException(method.toString());
            }));
  }

  /** Workers whose connections are refused at once: what a trial does when its server is gone. */
  @Test
  void aTrialLeavesNoWorkersDeployed() throws Exception {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    Vertx vertx = Vertx.vertx();
    try {
      Pool pool =
          MySQLBuilder.pool()
              .with(new PoolOptions().setMaxSize(40))
              .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(closedPort))
              .using(vertx)
              .build();
      for (int trial = 0; trial < 3; trial++) {
        RawWorkload workload =
            new RawWorkload(vertx, pool, pool, RawWorkload.Kind.MIXED, 40, 2, RawCheckpoints.capture());
        workload.plan(10, new long[] {1, 2});
        Future<Void> stopped = workload.start();
        assertThrows(ExecutionException.class, () -> RawWorkload.await(workload.connected()));
        RawWorkload.await(stopped);
        assertNotNull(workload.failure());
        assertEquals(1, vertx.deploymentIDs().size());
        RawWorkload.await(workload.close());
        assertEquals(0, vertx.deploymentIDs().size());
      }
      // Never started: nothing to undeploy
      RawWorkload.await(
          new RawWorkload(vertx, pool, pool, RawWorkload.Kind.MIXED, 1, 2, RawCheckpoints.capture()).close());
    } finally {
      RawWorkload.await(vertx.close());
    }
  }

  @Test
  void writesEveryTrial() {
    RawResults.Trial ok = trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, 8, 100, Map.of());
    RawResults.Trial failed =
        new RawResults.Trial(RawResults.SWEEP, RawWorkload.Kind.MIXED, 16, 1, "a \"b\",\nc", Map.of());
    int columns = RawResults.csvHeader().split(",", -1).length;
    assertEquals(columns, RawResults.csvLine(ok).split(",", -1).length);
    assertTrue(RawResults.csvLine(failed).endsWith(",\"a 'b', c\"\n"), RawResults.csvLine(failed));
    assertTrue(RawResults.csvLine(failed).startsWith("sweep,mixed,16,1,failed,"));
    String html = RawResults.html(List.of(ok, failed), "a <server>");
    assertTrue(html.contains("a &lt;server&gt;"));
    assertFalse(html.contains("NaN"));
    assertEquals(200, RawResults.tickStep(1000));
    assertEquals(1, RawResults.tickStep(0));
  }
}
