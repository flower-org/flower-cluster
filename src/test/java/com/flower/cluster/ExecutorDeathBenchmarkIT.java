package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.engine.FlowerId;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.NodeConfig;
import com.flower.mysql.transactions.TestDatabases;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Executor death under sustained load, for REL-01's partitioning comparison (docs/rel-01-design.md, section 10).
 * Needs {@code FLOWER_MYSQL_HOST} and {@code FLOWER_BENCHMARK}; skipped otherwise.
 *
 * <p>Four executors, {@code bench-0} to {@code bench-3}, serve one backlog with adaptive pick-up. The victim, {@code
 * bench-<FLOWER_BENCHMARK_DEAD_RANK>}, runs in a process of its own ({@link DeathVictim}); the survivors run here.
 * Each ranks the members of its own Ephemra snapshot by executor id ({@link OwnerRankedPeers}), so the victim's rank is
 * the one chosen, and nobody sends hints: no executor is woken by a peer, in either process. Membership is Ephemra's
 * own: the survivors keep counting the victim until their voters delete its node, after its heartbeats stop.
 *
 * <ol>
 *   <li>Every executor agrees on the four members and its rank; only then are the Flows submitted, due together
 *       {@code FLOWER_BENCHMARK_LEAD_SECONDS} (30) later. Submission must end before then, and the agreement still
 *       hold.
 *   <li>Once {@code FLOWER_BENCHMARK_KILL_AFTER} (1,000) distinct Flows were seen to start, anywhere, the victim is
 *       killed with SIGKILL. Its death is confirmed once its process has exited.
 *   <li>Each survivor's first adaptive read after the death is kept, in SQL order, with its position: the rows its
 *       view leaves to the dead rank are that survivor's neglected Flows; their union, the run's, less those
 *       acquired by anyone by the death and those the victim owned. Their waits end at their {@code ACQUIRED} event;
 *       execution starts are reported apart.
 *   <li>Once every survivor's snapshot has dropped the victim, a replacement {@code bench-<rank>} starts here, and the
 *       run waits until every executor's snapshot has all four.
 *   <li>The run ends when every Flow is FINISHED.
 * </ol>
 *
 * <p>Everything is timed on this JVM's monotonic clock, the victim's events as its lines arrive: no {@code nanoTime}
 * from another JVM is compared. Snapshot changes are polled every 5 ms from each executor's last snapshot, apart from
 * the first read that sees the new membership. Phases: before the death; stale, until every survivor's snapshot
 * dropped the victim; three, until every executor's snapshot has the replacement's members; four, until the end.
 *
 * <p>Settings, with the partition benchmark's defaults: {@code FLOWER_BENCHMARK_PARTITION} ({@code contiguous}),
 * {@code _DEAD_RANK} (0), {@code _FLOWS} (5,000), {@code _EXECUTORS} (4), {@code _CAPACITY} (200), {@code _PAGE}
 * (100), {@code _POOL} (20), {@code _ACQUISITION_CONCURRENCY} (5), {@code _ADAPTIVE_OFFSET} (-0.5), {@code
 * _POLL_MILLIS} (1,000), {@code _SHUFFLE} (1). Ephemra's default timings, as in production. Last saves merged and first
 * checkpoints in the acquisition, as by default in the throughput benchmark.
 *
 * <p>Reports to standard output and {@code build/benchmark/executor-death-<stamp>}: {@code .txt}, and as CSV each
 * Flow, each snapshot change and each phase. Uses its own tables, prefixed {@code cluster_death_}.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ExecutorDeathBenchmarkIT {
  static final String PREFIX = "cluster_death_";
  static final ClusterTables TABLES = ClusterTables.withPrefix(PREFIX);
  /** A Flow's committed checkpoints, its version less one: before a, then a, b and c, with c's merged with the last. */
  private static final int FINAL_VERSION = 1 + 1 + 3;
  private static final long[] UNCLAIMED_AFTER_MS = {1_000, 3_000, 5_000, 7_000};
  private static final int SUBMIT_CONCURRENCY = 16;
  private static final Duration WAIT = Duration.ofMinutes(2);

  /** The executor at {@code rank}'s id: the victim's and its replacement's are the same. */
  static String executorId(int rank) {
    return "bench-" + rank;
  }

  /** What every executor is configured with, the victim's process too. */
  record Settings(
      int flows,
      String partition,
      int deadRank,
      int executors,
      int capacity,
      int page,
      int pool,
      int concurrency,
      double offset,
      int pollMillis,
      boolean shuffle) {
    Settings {
      PickUpPartition.named(partition);
      if (executors < 2 || deadRank < 0 || deadRank >= executors) {
        throw new IllegalArgumentException("need at least two executors, and a dead rank among them");
      }
    }

    PickUpPartition partitionValue() {
      return PickUpPartition.named(partition);
    }

    String[] toArgs() {
      return new String[] {
        Integer.toString(flows), partition, Integer.toString(deadRank), Integer.toString(executors),
        Integer.toString(capacity), Integer.toString(page), Integer.toString(pool), Integer.toString(concurrency),
        Double.toString(offset), Integer.toString(pollMillis), Boolean.toString(shuffle)
      };
    }

    static Settings fromArgs(String[] args) {
      return new Settings(
          Integer.parseInt(args[0]), args[1], Integer.parseInt(args[2]), Integer.parseInt(args[3]),
          Integer.parseInt(args[4]), Integer.parseInt(args[5]), Integer.parseInt(args[6]), Integer.parseInt(args[7]),
          Double.parseDouble(args[8]), Integer.parseInt(args[9]), Boolean.parseBoolean(args[10]));
    }

    static Settings fromEnv() {
      return new Settings(
          intEnv("FLOWER_BENCHMARK_FLOWS", 5000),
          TestDatabases.env("FLOWER_BENCHMARK_PARTITION", PickUpPartition.CONTIGUOUS.settingName()),
          intEnv("FLOWER_BENCHMARK_DEAD_RANK", 0),
          intEnv("FLOWER_BENCHMARK_EXECUTORS", 4),
          intEnv("FLOWER_BENCHMARK_CAPACITY", 200),
          intEnv("FLOWER_BENCHMARK_PAGE", 100),
          intEnv("FLOWER_BENCHMARK_POOL", 20),
          intEnv("FLOWER_BENCHMARK_ACQUISITION_CONCURRENCY", ClusterExecutor.Builder.ADAPTIVE_CONCURRENCY),
          Double.parseDouble(TestDatabases.env("FLOWER_BENCHMARK_ADAPTIVE_OFFSET", "-0.5")),
          intEnv("FLOWER_BENCHMARK_POLL_MILLIS", 1000),
          !"0".equals(TestDatabases.env("FLOWER_BENCHMARK_SHUFFLE", "1")));
    }
  }

  /** {@code executorId}'s executor, as every one in the run is configured. */
  static ClusterExecutor.Builder configured(Pool pool, String executorId, Settings settings, PickUpPeers peers) {
    return ClusterExecutor.builder(pool, executorId)
        .tables(TABLES)
        .flowTypes(BenchFlow.class)
        .ephemraConfig(EphemraConfig.DEFAULTS)
        .maxRunning(settings.capacity())
        .pickUpPageSize(settings.page())
        .shufflePickUpPage(settings.shuffle())
        .mergeLastStepSave(true)
        .firstCheckpointInAcquisition(true)
        .pollInterval(Duration.ofMillis(settings.pollMillis()))
        .sweepInterval(ClusterExecutor.Builder.SWEEP_INTERVAL)
        .drainTimeout(Duration.ofSeconds(60))
        .maxConcurrentAcquisitions(settings.concurrency())
        .adaptivePickUp(peers, settings.offset())
        .pickUpPartition(settings.partitionValue());
  }

  /** The run's moments, on this JVM's clock; 0 until they happen. */
  private static final class Moments {
    volatile long death;
    volatile long replacement;
  }

  /** An acquisition won, or an execution started or resumed: by the executor labelled so, or by the victim. */
  private record Event(long at, String executor, boolean victim, String flowId) {}

  /** An adaptive read, as it completed. */
  private record Read(long at, PickUpPeers.Position position, List<String> flowIds) {}

  /** A change in an executor's snapshot. */
  private record SnapshotChange(String executor, long at, int members, boolean victim, boolean replacement) {}

  /** A phase's boundary. */
  private record Boundary(String name, long at, long epochMillis, long jvmCpuNanos, long backlog) {}

  /** An executor running here: a survivor or the replacement. */
  private static final class Live {
    final String label;
    final OwnerRankedPeers peers;
    final BenchmarkObservers observers;
    final AtomicReference<Read> firstAfterDeath = new AtomicReference<>();
    final AtomicLong firstReadWithoutVictim = new AtomicLong();
    final AtomicLong firstReadWithAll = new AtomicLong();
    final AtomicLong snapshotWithoutVictim = new AtomicLong();
    final AtomicLong snapshotWithAll = new AtomicLong();
    /** By the phase it closed: what the observers counted. */
    final Map<Integer, BenchmarkObservers.Window> windows = new ConcurrentHashMap<>();
    volatile Set<String> lastSnapshot = Set.of();
    @Nullable volatile ClusterExecutor executor;

    Live(String label, String executorId) {
      this.label = label;
      this.peers = new OwnerRankedPeers(executorId);
      this.observers = new BenchmarkObservers(label);
    }

    ClusterExecutor executor() {
      return Objects.requireNonNull(executor);
    }

    /** Its position from its last snapshot, as its next read would have it; null without a node. */
    @Nullable
    PickUpPeers.Position position() {
      ClusterExecutor.Node node = executor().currentNode();
      return node == null ? null : peers.position(node.nodeId(), executor().lastSeenMembers());
    }
  }

  /** The victim's process and what it reported, each line timed as it arrived. */
  private static final class Victim {
    final Process process;
    final CountDownLatch ready = new CountDownLatch(1);
    final CountDownLatch ended = new CountDownLatch(1);
    final AtomicIntegerArray steps;
    final Map<String, Long> started = new ConcurrentHashMap<>();
    final Deque<String> tail = new ArrayDeque<>();
    volatile String nodeId = "";
    volatile long lockId;
    volatile int rank = -1;
    volatile int count;
    volatile String state = "";
    volatile long stateAt;
    volatile long lastHeartbeat;
    volatile long lastSucceededHeartbeat;
    volatile long lastLine;

    Victim(Process process, int flows) {
      this.process = process;
      this.steps = new AtomicIntegerArray(flows * 3);
    }

    synchronized String tail() {
      return String.join("\n", tail);
    }

    synchronized void keep(String line) {
      tail.addLast(line);
      if (tail.size() > 40) {
        tail.removeFirst();
      }
    }
  }

  @Test
  void executorDeath() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    assumeTrue(System.getenv("FLOWER_BENCHMARK") != null, "FLOWER_BENCHMARK not set");
    Settings settings = Settings.fromEnv();
    int killAfter = intEnv("FLOWER_BENCHMARK_KILL_AFTER", 1000);
    assertTrue(killAfter > 0 && killAfter < settings.flows(), "FLOWER_BENCHMARK_KILL_AFTER must be within the Flows");
    long leadMillis = TimeUnit.SECONDS.toMillis(intEnv("FLOWER_BENCHMARK_LEAD_SECONDS", 30));
    int executors = settings.executors();
    int deadRank = settings.deadRank();
    String victimLabel = executorId(deadRank) + " (victim)";
    String replacementLabel = executorId(deadRank) + " (replacement)";
    MySQLConnectOptions connect = TestDatabases.connectOptions(host).setCachePreparedStatements(false);

    Moments moments = new Moments();
    EventLog starts = new EventLog();
    EventLog acquisitions = new EventLog();
    Set<String> observedStarts = ConcurrentHashMap.newKeySet();
    List<Live> lives = new CopyOnWriteArrayList<>();
    List<SnapshotChange> snapshotChanges = new CopyOnWriteArrayList<>();
    List<Boundary> boundaries = new ArrayList<>();
    Vertx vertx = Vertx.vertx();
    List<Pool> pools = new ArrayList<>();
    List<ClusterExecutor> running = new ArrayList<>();
    Victim victim = null;
    Thread poller = null;
    try {
      Pool admin = pool(vertx, connect, 4, pools);
      createTables(admin);
      BenchFlow.reset(settings.flows());

      victim = launchVictim(settings, starts, acquisitions, observedStarts, victimLabel);
      Victim dying = victim;
      for (int rank = 0; rank < executors; rank++) {
        if (rank != deadRank) {
          lives.add(
              startLive(
                  vertx, connect, pools, running, settings, executorId(rank), executorId(rank), moments, starts,
                  acquisitions, observedStarts));
        }
      }
      AtomicReference<String> replacementNode = new AtomicReference<>();
      poller = pollSnapshots(lives, dying, replacementNode, moments, snapshotChanges);

      // 1. Every executor agrees on the members and its rank before there's anything to pick up
      long agreeingSince = System.nanoTime();
      awaitTrue(() -> agreed(lives, dying, settings), "every executor agreed on " + executors + " members and its rank");
      long agreementMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - agreeingSince);

      ClusterFlowCreator creator =
          ClusterFlowCreator.builder(pool(vertx, connect, SUBMIT_CONCURRENCY, pools))
              .tables(TABLES)
              .flowTypes(BenchFlow.class)
              .build();
      long dueMillis = System.currentTimeMillis() + leadMillis;
      long due = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(dueMillis - System.currentTimeMillis());
      Map<String, Integer> byFlowId = submit(creator, settings.flows(), Instant.ofEpochMilli(dueMillis));
      long submittedBeforeDue = TimeUnit.NANOSECONDS.toMillis(due - System.nanoTime());
      assertTrue(submittedBeforeDue > 0, "every Flow submitted before the due time: raise FLOWER_BENCHMARK_LEAD_SECONDS");
      assertEquals(0, observedStarts.size(), "a Flow started before its due time");
      sleepUntil(due);
      assertTrue(agreed(lives, dying, settings), "the agreement held at the due time");
      for (Live live : lives) {
        live.observers.startWindow();
      }
      boundaries.add(boundary("due", due, admin));

      // 2. The kill, once enough distinct Flows were seen to start
      awaitTrue(() -> observedStarts.size() >= killAfter || !dying.process.isAlive(), killAfter + " Flows started");
      assertTrue(dying.process.isAlive(), "the victim died before it was killed:\n" + dying.tail());
      long killIssued = System.nanoTime();
      int startsAtKill = observedStarts.size();
      dying.process.destroyForcibly();
      assertTrue(dying.process.waitFor(30, TimeUnit.SECONDS), "the victim's process exited");
      long death = System.nanoTime();
      moments.death = death;
      int startsAtDeath = observedStarts.size();
      int victimStartsAtDeath = dying.started.size();
      Map<String, Integer> acquiringAtDeath = new LinkedHashMap<>();
      for (Live live : lives) {
        acquiringAtDeath.put(live.label, live.executor().health().acquiring());
      }
      String victimStateAtDeath = dying.state;
      long victimStateAge = dying.stateAt == 0 ? -1 : death - dying.stateAt;
      long sinceHeartbeat = dying.lastSucceededHeartbeat == 0 ? -1 : death - dying.lastSucceededHeartbeat;
      long sinceLastLine = death - dying.lastLine;
      List<String> ownedAtDeath =
          strings(
              admin,
              "SELECT f.flow_id FROM {flow} f JOIN {flocker_resource} r ON r.resource_id = f.flow_key"
                  + " WHERE r.lock_id = ?",
              dying.lockId);
      boundaries.add(boundary("death", death, admin));
      closeWindows(lives, 0);
      // Whatever it wrote before it died, as far as it arrived
      boolean drained = dying.ended.await(10, TimeUnit.SECONDS);
      int victimStartsDrained = dying.started.size();

      // 3. Convergence: every survivor's snapshot without the victim
      awaitTrue(() -> lives.stream().allMatch(live -> live.snapshotWithoutVictim.get() != 0), "every survivor converged");
      long converged = lives.stream().mapToLong(live -> live.snapshotWithoutVictim.get()).max().orElseThrow();
      boundaries.add(boundary("converged", converged, admin));
      closeWindows(lives, 1);

      // 4. The replacement, and every executor's snapshot with all of them
      moments.replacement = System.nanoTime();
      Live replacement =
          startLive(
              vertx, connect, pools, running, settings, executorId(deadRank), replacementLabel, moments, starts,
              acquisitions, observedStarts);
      replacementNode.set(Objects.requireNonNull(replacement.executor().currentNode()).nodeId());
      lives.add(replacement);
      replacement.observers.startWindow();
      awaitTrue(() -> lives.stream().allMatch(live -> live.snapshotWithAll.get() != 0), "every executor saw all " + executors);
      long rejoined = lives.stream().mapToLong(live -> live.snapshotWithAll.get()).max().orElseThrow();
      boundaries.add(boundary("rejoined", rejoined, admin));
      closeWindows(lives, 2);

      // 5. The end
      awaitTrue(
          () -> count(admin, "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = 'FINISHED'", BenchFlow.NAME)
              == settings.flows(),
          "every Flow finished",
          Duration.ofMinutes(15));
      boundaries.add(boundary("finished", System.nanoTime(), admin));
      closeWindows(lives, 3);
      poller.interrupt();

      // Safety
      awaitTrue(() -> count(admin, "SELECT COUNT(*) FROM {flocker_resource}") == 0, "no F-Locker resource left");
      long wrongVersion =
          count(
              admin,
              "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND (`status` <> 'FINISHED' OR version <> ?)",
              BenchFlow.NAME,
              FINAL_VERSION);
      assertEquals(0, wrongVersion, "Flows not FINISHED at version " + FINAL_VERSION + ": a lost or stale save");

      Set<String> acquiredByDeath = acquiredBy(acquisitions.all(), death);
      Neglect neglect = neglected(lives, settings, acquiredByDeath, new HashSet<>(ownedAtDeath));
      String report =
          report(
              settings, killAfter, leadMillis, agreementMillis, submittedBeforeDue, due, killIssued, death,
              startsAtKill, startsAtDeath, victimStartsAtDeath, victimStartsDrained, drained, acquiringAtDeath,
              victimStateAtDeath, victimStateAge, sinceHeartbeat, sinceLastLine, ownedAtDeath, boundaries, lives,
              starts, acquisitions, neglect, dying, byFlowId, victimLabel, replacementLabel, converged, rejoined,
              moments);
      System.out.print(report);
      Path dir = Path.of("build", "benchmark");
      Files.createDirectories(dir);
      String stamp = "executor-death-" + System.currentTimeMillis();
      Files.writeString(dir.resolve(stamp + ".txt"), report, StandardCharsets.UTF_8);
      Files.writeString(
          dir.resolve(stamp + "-flows.csv"),
          flowsCsv(settings, byFlowId, starts, acquisitions, dying, ownedAtDeath, acquiredByDeath, neglect, due, death),
          StandardCharsets.UTF_8);
      Files.writeString(dir.resolve(stamp + "-snapshots.csv"), snapshotsCsv(snapshotChanges, death), StandardCharsets.UTF_8);
      Files.writeString(dir.resolve(stamp + "-phases.csv"), phasesCsv(boundaries, lives, starts, due), StandardCharsets.UTF_8);
    } finally {
      if (poller != null) {
        poller.interrupt();
      }
      if (victim != null) {
        victim.process.destroyForcibly();
      }
      for (ClusterExecutor executor : running) {
        try {
          executor.shutdown().get(120, TimeUnit.SECONDS);
        } catch (Exception e) {
          // Reported by the test's own failure, if any
        }
      }
      for (Pool pool : pools) {
        pool.close();
      }
      vertx.close();
    }
  }

  /** Events of one kind, acquisitions or execution starts, in the order they were seen. */
  private static final class EventLog {
    final ConcurrentLinkedQueue<Event> starts = new ConcurrentLinkedQueue<>();

    void add(Event start) {
      starts.add(start);
    }

    List<Event> all() {
      return new ArrayList<>(starts);
    }
  }

  // ---------------- Executors ----------------

  private static Live startLive(
      Vertx vertx,
      MySQLConnectOptions connect,
      List<Pool> pools,
      List<ClusterExecutor> running,
      Settings settings,
      String executorId,
      String label,
      Moments moments,
      EventLog starts,
      EventLog acquisitions,
      Set<String> observedStarts)
      throws Exception {
    Live live = new Live(label, executorId);
    live.observers.onAcquired = flowId -> acquisitions.add(new Event(System.nanoTime(), label, false, flowId));
    int all = settings.executors();
    ClusterExecutor.Builder builder =
        configured(pool(vertx, connect, settings.pool(), pools), executorId, settings, live.peers)
            .adaptiveReads(
                (position, flowIds) -> {
                  long now = System.nanoTime();
                  long death = moments.death;
                  if (death != 0 && now > death) {
                    live.firstAfterDeath.compareAndSet(null, new Read(now, position, flowIds));
                    if (position.count() == all - 1) {
                      live.firstReadWithoutVictim.compareAndSet(0, now);
                    }
                  }
                  long replacement = moments.replacement;
                  if (replacement != 0 && now > replacement && position.count() == all) {
                    live.firstReadWithAll.compareAndSet(0, now);
                  }
                })
            .onExecution(
                execution -> {
                  String flowId = execution.getFlowId().toString();
                  starts.add(new Event(System.nanoTime(), label, false, flowId));
                  observedStarts.add(flowId);
                });
    live.observers.observing(builder);
    ClusterExecutor executor = builder.build();
    running.add(executor);
    live.executor = executor;
    executor.start().get(60, TimeUnit.SECONDS);
    return live;
  }

  private static Victim launchVictim(
      Settings settings, EventLog starts, EventLog acquisitions, Set<String> observedStarts, String label)
      throws Exception {
    String java = ProcessHandle.current().info().command().orElse("java");
    List<String> command = new ArrayList<>(List.of(java, "-cp", System.getProperty("java.class.path"), DeathVictim.class.getName()));
    command.addAll(Arrays.asList(settings.toArgs()));
    Process process =
        new ProcessBuilder(command)
            .redirectErrorStream(true)
            .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
            .start();
    Victim victim = new Victim(process, settings.flows());
    Thread reader =
        new Thread(
            () -> {
              try (BufferedReader in =
                  new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                for (String line = in.readLine(); line != null; line = in.readLine()) {
                  long now = System.nanoTime();
                  victim.lastLine = now;
                  handle(victim, line, now, starts, acquisitions, observedStarts, label);
                }
              } catch (Exception e) {
                // Killed: whatever arrived is what it reported
              } finally {
                victim.ended.countDown();
              }
            },
            "death-victim-output");
    reader.setDaemon(true);
    reader.start();
    if (!victim.ready.await(90, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new AssertionError("The victim wasn't ready within 90 s. Its output:\n" + victim.tail());
    }
    return victim;
  }

  private static void handle(
      Victim victim,
      String line,
      long now,
      EventLog starts,
      EventLog acquisitions,
      Set<String> observedStarts,
      String label) {
    String[] parts = line.split(" ");
    switch (parts[0]) {
      case "ACQUIRED" -> acquisitions.add(new Event(now, label, true, parts[1]));
      case "STARTED" -> {
        victim.started.putIfAbsent(parts[1], now);
        starts.add(new Event(now, label, true, parts[1]));
        observedStarts.add(parts[1]);
      }
      case "STEP" -> victim.steps.incrementAndGet(Integer.parseInt(parts[1]) * 3 + Integer.parseInt(parts[2]));
      case "HB" -> {
        victim.lastHeartbeat = now;
        if (parts[1].equals("SUCCEEDED")) {
          victim.lastSucceededHeartbeat = now;
        }
      }
      case "STATE" -> {
        victim.rank = Integer.parseInt(parts[1]);
        victim.count = Integer.parseInt(parts[2]);
        victim.state = "running " + parts[3] + ", reserved " + parts[4] + ", acquiring " + parts[5];
        victim.stateAt = now;
      }
      case "NODE" -> {
        victim.nodeId = parts[1];
        victim.lockId = Long.parseLong(parts[2]);
      }
      case "READY" -> victim.ready.countDown();
      default -> victim.keep(line);
    }
  }

  /** Whether every executor's own snapshot gives it its rank among all of them, the victim's included. */
  private static boolean agreed(List<Live> lives, Victim victim, Settings settings) {
    for (Live live : lives) {
      PickUpPeers.Position position = live.position();
      ClusterExecutor.Node node = live.executor().currentNode();
      if (position == null || node == null || position.count() != settings.executors()) {
        return false;
      }
      int rank = Integer.parseInt(live.label.substring("bench-".length()));
      if (position.rank() != rank) {
        return false;
      }
    }
    return victim.count == settings.executors() && victim.rank == settings.deadRank();
  }

  /**
   * Polls each executor's last snapshot every 5 ms: when it dropped the victim's node, and when it had all of the
   * replacement's members, the replacement's own included. Each change is kept.
   */
  private static Thread pollSnapshots(
      List<Live> lives,
      Victim victim,
      AtomicReference<String> replacementNode,
      Moments moments,
      List<SnapshotChange> changes) {
    Thread poller =
        new Thread(
            () -> {
              while (!Thread.currentThread().isInterrupted()) {
                long now = System.nanoTime();
                String replacement = replacementNode.get();
                for (Live live : lives) {
                  ClusterExecutor executor = live.executor;
                  if (executor == null) {
                    continue;
                  }
                  Set<String> members = new HashSet<>();
                  for (NodeConfig member : executor.lastSeenMembers()) {
                    members.add(member.nodeId());
                  }
                  ClusterExecutor.Node own = executor.currentNode();
                  if (own != null) {
                    members.add(own.nodeId());
                  }
                  boolean hasVictim = members.contains(victim.nodeId);
                  boolean hasReplacement = replacement != null && members.contains(replacement);
                  if (!members.equals(live.lastSnapshot)) {
                    live.lastSnapshot = members;
                    changes.add(new SnapshotChange(live.label, now, members.size(), hasVictim, hasReplacement));
                  }
                  if (moments.death != 0 && !hasVictim) {
                    live.snapshotWithoutVictim.compareAndSet(0, now);
                  }
                  if (hasReplacement && !hasVictim && members.size() == lives.size()) {
                    live.snapshotWithAll.compareAndSet(0, now);
                  }
                }
                try {
                  Thread.sleep(5);
                } catch (InterruptedException e) {
                  return;
                }
              }
            },
            "death-snapshots");
    poller.setDaemon(true);
    poller.start();
    return poller;
  }

  private static Map<String, Integer> submit(ClusterFlowCreator creator, int flows, Instant dueAt) throws Exception {
    Map<String, Integer> byFlowId = new ConcurrentHashMap<>();
    Semaphore free = new Semaphore(SUBMIT_CONCURRENCY);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    for (int id = 0; id < flows; id++) {
      assertTrue(free.tryAcquire(60, TimeUnit.SECONDS), "a submission unanswered for 60 s");
      FlowerId flowId = new FlowerId();
      byFlowId.put(flowId.toString(), id);
      CompletableFuture<?> unused =
          creator
              .create(flowId, new BenchFlow(id), dueAt)
              .whenComplete(
                  (created, error) -> {
                    if (error != null) {
                      failure.compareAndSet(null, error);
                    }
                    free.release();
                  });
    }
    assertTrue(free.tryAcquire(SUBMIT_CONCURRENCY, 60, TimeUnit.SECONDS), "submissions unanswered for 60 s");
    if (failure.get() != null) {
      throw new AssertionError("a submission failed", failure.get());
    }
    return byFlowId;
  }

  private static void closeWindows(List<Live> lives, int phase) {
    for (Live live : lives) {
      live.windows.put(phase, live.observers.endWindow());
    }
  }

  private static Boundary boundary(String name, long at, Pool admin) throws Exception {
    long backlog =
        count(admin, "SELECT COUNT(*) FROM {flow} WHERE flow_type_name = ? AND `status` = 'SUBMITTED'", BenchFlow.NAME);
    return new Boundary(name, at, System.currentTimeMillis(), jvmCpuNanos(), backlog);
  }

  private static long jvmCpuNanos() {
    return ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
        .getProcessCpuTime();
  }

  // ---------------- Results ----------------

  /**
   * The run's neglected Flows: by FlowId, which survivors' first reads after the death left it to the dead rank,
   * deduplicated, in the order first seen. Not those that weren't waiting: a read under way at the death may have
   * Flows already acquired by then, by anyone, and the victim's own are its recovery's, not neglect.
   *
   * @param flows those waiting at the death
   * @param fromReads all the reads left to the dead rank, before either is taken out
   * @param acquiredBefore how many of those had been acquired by the death
   * @param owned how many of the rest the victim owned at its death
   */
  private record Neglect(
      Map<String, List<String>> flows, Map<String, List<String>> fromReads, int acquiredBefore, int owned) {}

  private static Neglect neglected(
      List<Live> lives, Settings settings, Set<String> acquiredByDeath, Set<String> ownedAtDeath) {
    Map<String, List<String>> fromReads = new LinkedHashMap<>();
    for (Live live : lives) {
      Read read = live.firstAfterDeath.get();
      if (read == null) {
        continue;
      }
      for (String flowId :
          DeathMetrics.deadRankPreferred(
              settings.partitionValue(), read.position().count(), settings.executors(), settings.deadRank(),
              read.flowIds())) {
        fromReads.computeIfAbsent(flowId, unused -> new ArrayList<>()).add(live.label);
      }
    }
    Map<String, List<String>> waiting = new LinkedHashMap<>();
    int acquiredBefore = 0;
    int owned = 0;
    for (Map.Entry<String, List<String>> flow : fromReads.entrySet()) {
      if (acquiredByDeath.contains(flow.getKey())) {
        acquiredBefore++;
      } else if (ownedAtDeath.contains(flow.getKey())) {
        owned++;
      } else {
        waiting.put(flow.getKey(), flow.getValue());
      }
    }
    return new Neglect(waiting, fromReads, acquiredBefore, owned);
  }

  /** The FlowIds acquired by anyone, the victim included, by the death: as far as its events arrived. */
  private static Set<String> acquiredBy(List<Event> acquisitions, long death) {
    Set<String> acquired = new HashSet<>();
    for (Event acquisition : acquisitions) {
      if (acquisition.at() <= death) {
        acquired.add(acquisition.flowId());
      }
    }
    return acquired;
  }

  /** By FlowId, the first of {@code events} at an executor here after the death. */
  private static Map<String, Long> firstAfter(List<Event> events, long death) {
    Map<String, Long> first = new HashMap<>();
    for (Event event : events) {
      if (!event.victim() && event.at() > death) {
        first.merge(event.flowId(), event.at(), Math::min);
      }
    }
    return first;
  }

  /** Each Flow's wait from the death, by {@code first}; {@link DeathMetrics#NEVER} if it never came. */
  private static long[] waits(Iterable<String> flowIds, int size, Map<String, Long> first, long death) {
    long[] waits = new long[size];
    int at = 0;
    for (String flowId : flowIds) {
      Long when = first.get(flowId);
      waits[at++] = when == null ? DeathMetrics.NEVER : when - death;
    }
    return waits;
  }

  /** First, median and last of {@code waits}. */
  private static String spread(long[] waits) {
    if (waits.length == 0) {
      return "-";
    }
    long[] sorted = waits.clone();
    Arrays.sort(sorted);
    return "first " + waitText(sorted[0]) + ", median " + waitText(sorted[sorted.length / 2]) + ", last "
        + waitText(sorted[sorted.length - 1]);
  }

  private static String report(
      Settings settings,
      int killAfter,
      long leadMillis,
      long agreementMillis,
      long submittedBeforeDue,
      long due,
      long killIssued,
      long death,
      int startsAtKill,
      int startsAtDeath,
      int victimStartsAtDeath,
      int victimStartsDrained,
      boolean drained,
      Map<String, Integer> acquiringAtDeath,
      String victimStateAtDeath,
      long victimStateAge,
      long sinceHeartbeat,
      long sinceLastLine,
      List<String> ownedAtDeath,
      List<Boundary> boundaries,
      List<Live> lives,
      EventLog queue,
      EventLog acquisitionLog,
      Neglect neglect,
      Victim victim,
      Map<String, Integer> byFlowId,
      String victimLabel,
      String replacementLabel,
      long converged,
      long rejoined,
      Moments moments) {
    StringBuilder report = new StringBuilder();
    List<Event> starts = queue.all();
    List<Event> acquisitions = acquisitionLog.all();
    long end = boundaries.get(boundaries.size() - 1).at();
    line(report, "Executor death, %s partitioning, rank %d of %d dies", settings.partition(), settings.deadRank(), settings.executors());
    line(
        report,
        "settings: %d Flows, page %d, capacity %d, pool %d, %d concurrent claims, offset %s, poll %d ms, shuffle %s,"
            + " no peer hints, Ephemra's default timings",
        settings.flows(), settings.page(), settings.capacity(), settings.pool(), settings.concurrency(),
        settings.offset(), settings.pollMillis(), settings.shuffle() ? "on" : "off");
    line(
        report,
        "membership agreed in %d ms; submitted %d ms before the common due time (lead %d ms)",
        agreementMillis, submittedBeforeDue, leadMillis);
    line(report, "");
    line(report, "Kill");
    line(report, "  trigger: %d distinct Flows started; %d at the kill, %.1f ms after the due time", killAfter, startsAtKill, ms(killIssued - due));
    line(report, "  death confirmed %.1f ms after the kill, with %d distinct starts seen", ms(death - killIssued), startsAtDeath);
    line(
        report,
        "  the victim's own starts: %d at the death, %d once its output %s",
        victimStartsAtDeath, victimStartsDrained, drained ? "ended" : "was still open after 10 s");
    line(
        report,
        "  the victim's last reported state: %s, %s; its last successful heartbeat %s, last line %.1f ms before the death",
        victimStateAtDeath.isEmpty() ? "none" : victimStateAtDeath,
        victimStateAge < 0 ? "never" : String.format(Locale.ROOT, "%.1f ms before the death", ms(victimStateAge)),
        sinceHeartbeat < 0 ? "never" : String.format(Locale.ROOT, "%.1f ms before the death", ms(sinceHeartbeat)),
        ms(sinceLastLine));
    line(report, "  survivors acquiring at the death: %s", acquiringAtDeath);
    line(report, "  backlog at the death: %d SUBMITTED; owned by the victim: %d", boundaries.get(1).backlog(), ownedAtDeath.size());
    line(report, "");
    line(report, "Membership, ms after the death");
    for (Live live : lives) {
      if (live.label.equals(replacementLabel)) {
        continue;
      }
      line(
          report,
          "  %s: snapshot without the victim %s, first read without it %s; snapshot with the replacement %s, first read"
              + " with all %d %s",
          live.label, after(live.snapshotWithoutVictim.get(), death), after(live.firstReadWithoutVictim.get(), death),
          after(live.snapshotWithAll.get(), death), settings.executors(), after(live.firstReadWithAll.get(), death));
    }
    for (Live live : lives) {
      if (live.label.equals(replacementLabel)) {
        line(
            report,
            "  %s: started %s; its snapshot with all %s, first read with all %d %s",
            live.label, after(moments.replacement, death), after(live.snapshotWithAll.get(), death),
            settings.executors(), after(live.firstReadWithAll.get(), death));
      }
    }
    line(report, "  every survivor converged %s; every executor saw all %d %s", after(converged, death), settings.executors(), after(rejoined, death));
    line(report, "");

    // Neglected: the dead rank's rows in each survivor's first read after the death
    Map<String, List<String>> neglected = neglect.flows();
    Map<String, Long> claimed = firstAfter(acquisitions, death);
    Map<String, Long> resumed = firstAfter(starts, death);
    line(report, "Neglected Flows: the dead rank's rows in each survivor's first read after the death");
    for (Live live : lives) {
      Read read = live.firstAfterDeath.get();
      if (live.label.equals(replacementLabel)) {
        continue;
      }
      line(
          report,
          "  %s: %s",
          live.label,
          read == null
              ? "no read after the death"
              : String.format(
                  Locale.ROOT,
                  "read %.1f ms after the death, %d rows, rank %d of %d: %d left to the dead rank",
                  ms(read.at() - death), read.flowIds().size(), read.position().rank(), read.position().count(),
                  DeathMetrics.deadRankPreferred(
                          settings.partitionValue(), read.position().count(), settings.executors(), settings.deadRank(),
              read.flowIds())
                      .size()));
    }
    long[] claimWaits = waits(neglected.keySet(), neglected.size(), claimed, death);
    long[] startWaits = waits(neglected.keySet(), neglected.size(), resumed, death);
    long[] stepWaits = new long[neglected.size()];
    int at = 0;
    for (String flowId : neglected.keySet()) {
      Integer id = byFlowId.get(flowId);
      long step = id == null ? 0 : BenchFlow.startedAt.get(id);
      stepWaits[at++] = step > death ? step - death : DeathMetrics.NEVER;
    }
    long[] thresholds = Arrays.stream(UNCLAIMED_AFTER_MS).map(TimeUnit.MILLISECONDS::toNanos).toArray();
    long[] unclaimed = DeathMetrics.unclaimedAfter(claimWaits, thresholds);
    line(
        report,
        "  distinct: %d waiting; of %d the reads left to the dead rank, %d already acquired by the death and %d owned"
            + " by the victim are left out",
        neglected.size(), neglect.fromReads().size(), neglect.acquiredBefore(), neglect.owned());
    line(
        report,
        "  accumulated waiting from the death to their acquisition: %.1f s; longest %s",
        DeathMetrics.accumulated(claimWaits, end - death) / 1e9, waitText(DeathMetrics.longest(claimWaits)));
    line(
        report,
        "  their execution's start: accumulated %.1f s, longest %s; first step's longest %s",
        DeathMetrics.accumulated(startWaits, end - death) / 1e9, waitText(DeathMetrics.longest(startWaits)),
        waitText(DeathMetrics.longest(stepWaits)));
    StringBuilder counts = new StringBuilder();
    for (int t = 0; t < thresholds.length; t++) {
      counts.append(t == 0 ? "" : ", ").append(unclaimed[t]).append(" at ").append(UNCLAIMED_AFTER_MS[t] / 1000).append(" s");
    }
    line(report, "  not yet acquired after the death: %s", counts);
    line(report, "");

    // Recovery: the Flows the victim owned
    line(report, "Recovery of the %d Flows the victim owned at its death", ownedAtDeath.size());
    line(report, "  acquired again after the death: %s", spread(waits(ownedAtDeath, ownedAtDeath.size(), claimed, death)));
    line(report, "  resumed after the death: %s", spread(waits(ownedAtDeath, ownedAtDeath.size(), resumed, death)));
    Set<String> owned = new HashSet<>(ownedAtDeath);
    long[] replays = new long[2];
    long[] unseen = new long[2];
    for (Map.Entry<String, Integer> flow : byFlowId.entrySet()) {
      int id = flow.getValue();
      int group = owned.contains(flow.getKey()) ? 0 : 1;
      int[] here = BenchFlow.runs(id);
      for (int step = 0; step < 3; step++) {
        int runs = here[step] + victim.steps.get(id * 3 + step);
        replays[group] += Math.max(0, runs - 1);
        unseen[group] += runs == 0 ? 1 : 0;
      }
    }
    line(
        report,
        "  steps run again: %d of the owned Flows', %d of the others'; steps seen to run nowhere: %d and %d,"
            + " the victim's lines lost at its death",
        replays[0], replays[1], unseen[0], unseen[1]);
    long ownershipLost = 0;
    for (Live live : lives) {
      for (BenchmarkObservers.Window window : live.windows.values()) {
        ownershipLost += window.sumOf("ownership-lost|");
      }
    }
    line(
        report,
        "  every Flow FINISHED at version %d, no F-Locker resource left; ownership lost here: %d",
        FINAL_VERSION, ownershipLost);
    line(report, "");

    // Phases
    line(report, "Phases: Flows started, and per executor started, lost claims (taken by another, not running) and attempts");
    for (int phase = 0; phase + 1 < boundaries.size(); phase++) {
      Boundary from = boundaries.get(phase);
      Boundary to = boundaries.get(phase + 1);
      Map<String, Integer> started = new LinkedHashMap<>();
      for (Event start : starts) {
        if (start.at() > from.at() && start.at() <= to.at()) {
          started.merge(start.executor(), 1, Integer::sum);
        }
      }
      line(
          report,
          "  %s to %s: %.1f s, %d started (%.1f/s), backlog %d to %d, JVM CPU %.2f s, wall clock %d to %d",
          from.name(), to.name(), ms(to.at() - from.at()) / 1000, started.values().stream().mapToInt(Integer::intValue).sum(),
          started.values().stream().mapToInt(Integer::intValue).sum() / Math.max(1e-9, (to.at() - from.at()) / 1e9),
          from.backlog(), to.backlog(), (to.jvmCpuNanos() - from.jvmCpuNanos()) / 1e9, from.epochMillis(), to.epochMillis());
      if (phase == 0) {
        line(report, "    %s: %d started", victimLabel, started.getOrDefault(victimLabel, 0));
      }
      for (Live live : lives) {
        BenchmarkObservers.Window window = live.windows.get(phase);
        if (window == null) {
          continue;
        }
        long taken = window.sum("acquisition|" + ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER);
        long notRunning = window.sum("acquisition|" + ClusterObserver.Acquisition.Outcome.NOT_RUNNING);
        line(
            report,
            "    %s: %d started, %d lost (%d + %d), %d attempts",
            live.label, started.getOrDefault(live.label, 0), taken + notRunning, taken, notRunning,
            window.sumOf("acquisition|"));
      }
    }
    return report.toString();
  }

  private static String flowsCsv(
      Settings settings,
      Map<String, Integer> byFlowId,
      EventLog queue,
      EventLog acquisitionLog,
      Victim victim,
      List<String> ownedAtDeath,
      Set<String> acquiredByDeath,
      Neglect neglect,
      long due,
      long death) {
    List<Event> starts = queue.all();
    Map<String, List<String>> neglected = neglect.flows();
    Map<String, Long> acquired = firstAfter(acquisitionLog.all(), death);
    Map<String, Event> first = new HashMap<>();
    for (Event start : starts) {
      first.merge(start.flowId(), start, (a, b) -> a.at() <= b.at() ? a : b);
    }
    Map<String, Long> resumed = firstAfter(starts, death);
    Set<String> owned = new HashSet<>(ownedAtDeath);
    String[] byId = new String[settings.flows()];
    byFlowId.forEach((flowId, id) -> byId[id] = flowId);
    StringBuilder csv =
        new StringBuilder(
            "id,flow_id,first_started_by,first_started_ms_after_due,acquired_ms_after_death,started_ms_after_death,"
                + "step_a_ms_after_death,left_to_dead_rank_by,neglected,excluded,owned_at_death,runs_a,runs_b,runs_c,"
                + "victim_runs_a,victim_runs_b,victim_runs_c\n");
    for (int id = 0; id < settings.flows(); id++) {
      String flowId = byId[id];
      Event start = flowId == null ? null : first.get(flowId);
      Long acquisition = flowId == null ? null : acquired.get(flowId);
      Long execution = flowId == null ? null : resumed.get(flowId);
      long step = BenchFlow.startedAt.get(id);
      int[] here = BenchFlow.runs(id);
      List<String> leftBy = flowId == null ? List.of() : neglect.fromReads().getOrDefault(flowId, List.of());
      String excluded =
          leftBy.isEmpty() || neglected.containsKey(flowId)
              ? ""
              : acquiredByDeath.contains(flowId) ? "acquired_before_death" : "owned_at_death";
      csv.append(id).append(',').append(flowId).append(',')
          .append(start == null ? "" : start.executor()).append(',')
          .append(start == null ? "" : String.format(Locale.ROOT, "%.3f", ms(start.at() - due))).append(',')
          .append(acquisition == null ? "" : String.format(Locale.ROOT, "%.3f", ms(acquisition - death))).append(',')
          .append(execution == null ? "" : String.format(Locale.ROOT, "%.3f", ms(execution - death))).append(',')
          .append(step > death ? String.format(Locale.ROOT, "%.3f", ms(step - death)) : "").append(',')
          .append(String.join(" ", leftBy)).append(',')
          .append(neglected.containsKey(flowId) ? 1 : 0).append(',')
          .append(excluded).append(',')
          .append(owned.contains(flowId) ? 1 : 0).append(',')
          .append(here[0]).append(',').append(here[1]).append(',').append(here[2]).append(',')
          .append(victim.steps.get(id * 3)).append(',').append(victim.steps.get(id * 3 + 1)).append(',')
          .append(victim.steps.get(id * 3 + 2)).append('\n');
    }
    return csv.toString();
  }

  private static String snapshotsCsv(List<SnapshotChange> changes, long death) {
    StringBuilder csv = new StringBuilder("executor,ms_after_death,members,has_victim,has_replacement\n");
    for (SnapshotChange change : changes) {
      csv.append(change.executor()).append(',')
          .append(String.format(Locale.ROOT, "%.3f", ms(change.at() - death))).append(',')
          .append(change.members()).append(',').append(change.victim() ? 1 : 0).append(',')
          .append(change.replacement() ? 1 : 0).append('\n');
    }
    return csv.toString();
  }

  private static String phasesCsv(List<Boundary> boundaries, List<Live> lives, EventLog queue, long due) {
    List<Event> starts = queue.all();
    Set<String> executors = new LinkedHashSet<>();
    for (Event start : starts) {
      executors.add(start.executor());
    }
    StringBuilder csv =
        new StringBuilder(
            "phase,from,to,from_ms_after_due,to_ms_after_due,from_epoch_ms,to_epoch_ms,backlog_from,backlog_to,"
                + "jvm_cpu_s,executor,started,taken_by_another,not_running,attempts\n");
    for (int phase = 0; phase + 1 < boundaries.size(); phase++) {
      Boundary from = boundaries.get(phase);
      Boundary to = boundaries.get(phase + 1);
      for (String executor : executors) {
        long started =
            starts.stream()
                .filter(start -> start.executor().equals(executor) && start.at() > from.at() && start.at() <= to.at())
                .count();
        BenchmarkObservers.Window window = null;
        for (Live live : lives) {
          if (live.label.equals(executor)) {
            window = live.windows.get(phase);
          }
        }
        csv.append(phase).append(',').append(from.name()).append(',').append(to.name()).append(',')
            .append(String.format(Locale.ROOT, "%.3f", ms(from.at() - due))).append(',')
            .append(String.format(Locale.ROOT, "%.3f", ms(to.at() - due))).append(',')
            .append(from.epochMillis()).append(',').append(to.epochMillis()).append(',')
            .append(from.backlog()).append(',').append(to.backlog()).append(',')
            .append(String.format(Locale.ROOT, "%.3f", (to.jvmCpuNanos() - from.jvmCpuNanos()) / 1e9)).append(',')
            .append(executor).append(',').append(started).append(',')
            .append(window == null ? "" : window.sum("acquisition|" + ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER)).append(',')
            .append(window == null ? "" : window.sum("acquisition|" + ClusterObserver.Acquisition.Outcome.NOT_RUNNING)).append(',')
            .append(window == null ? "" : window.sumOf("acquisition|")).append('\n');
      }
    }
    return csv.toString();
  }

  // ---------------- Helpers ----------------

  private static double ms(long nanos) {
    return nanos / 1e6;
  }

  private static String after(long at, long death) {
    return at == 0 ? "never" : String.format(Locale.ROOT, "%.1f", ms(at - death));
  }

  private static String waitText(long nanos) {
    return nanos == DeathMetrics.NEVER ? "never" : String.format(Locale.ROOT, "%.1f ms", ms(nanos));
  }

  private static void line(StringBuilder report, String format, Object... args) {
    report.append(String.format(Locale.ROOT, format, args)).append('\n');
  }

  private static void sleepUntil(long nanoTime) throws InterruptedException {
    long left = nanoTime - System.nanoTime();
    if (left > 0) {
      TimeUnit.NANOSECONDS.sleep(left);
    }
  }

  @FunctionalInterface
  private interface Condition {
    boolean holds() throws Exception;
  }

  private static void awaitTrue(Condition condition, String what) throws Exception {
    awaitTrue(condition, what, WAIT);
  }

  private static void awaitTrue(Condition condition, String what, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.holds()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting until " + what);
      }
      Thread.sleep(1);
    }
  }

  static int intEnv(String name, int fallback) {
    return Integer.parseInt(TestDatabases.env(name, Integer.toString(fallback)));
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

  private static long count(Pool pool, String template, Object... args) throws Exception {
    return await(pool.preparedQuery(TABLES.render(template)).execute(Tuple.from(args))).iterator().next().getLong(0);
  }

  private static List<String> strings(Pool pool, String template, Object... args) throws Exception {
    List<String> values = new ArrayList<>();
    for (Row row : await(pool.preparedQuery(TABLES.render(template)).execute(Tuple.from(args)))) {
      values.add(row.getString(0));
    }
    return values;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(60, TimeUnit.SECONDS);
  }
}
