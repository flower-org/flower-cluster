package com.flower.cluster;

import com.flower.mysql.transactions.TestDatabases;
import com.flower.ephemra.EphemraConfig;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.StoredFlow;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * An executor in a process of its own, for {@link ClusterExecutorIT} to kill, or to pause and resume: it submits and runs
 * Flows of {@link ClusterItFlow} that wait for their due time, reports its node, lock and Flows on stdout, then how
 * each of those executions ends, and runs until it's killed. Its executor votes with a quorum of two, like the
 * others in the tests.
 */
final class CrashingExecutor {
  private static final String NODE = "CRASHING-NODE ";
  private static final String FLOW = "CRASHING-FLOW ";
  private static final String READY = "CRASHING-READY";
  /** {@code CRASHING-ENDED <flowId> OK}, or {@code FAILED} with the exception's causes, outermost first. */
  static final String ENDED = "CRASHING-ENDED ";

  private CrashingExecutor() {}

  /** Arguments: how many Flows to submit, and their delay in milliseconds. Reads the database from the env. */
  public static void main(String[] args) throws Exception {
    int flows = Integer.parseInt(args[0]);
    long delayMillis = Long.parseLong(args[1]);
    Vertx vertx = Vertx.vertx();
    Pool pool =
        TestDatabases.pool()
            .with(new PoolOptions().setMaxSize(8))
            .connectingTo(
                ClusterExecutorIT.connectOptions(Objects.requireNonNull(System.getenv("FLOWER_MYSQL_HOST"))))
            .using(vertx)
            .build();
    EphemraConfig quorumOfTwo = ClusterExecutorIT.FAST.toBuilder().minQuorum(2).build();
    ClusterExecutor executor = ClusterExecutorIT.configured(pool, "it-crash").ephemraConfig(quorumOfTwo).build();
    executor.start().get(30, TimeUnit.SECONDS);

    List<String> flowIds = new ArrayList<>();
    for (int i = 0; i < flows; i++) {
      ClusterExecutorIT.Execution<ClusterItFlow> running =
          ClusterExecutorIT.run(pool, executor, new ClusterItFlow(delayMillis));
      String flowId = running.getFlowId().toString();
      flowIds.add(flowId);
      CompletableFuture<ClusterItFlow> unused =
          running
              .getFuture()
              .whenComplete(
                  (result, error) ->
                      System.out.println(ENDED + flowId + (error == null ? " OK" : " FAILED " + causes(error))));
    }
    // Saved, owned and waiting for their due time: killed now, they're left mid-Flow
    for (String flowId : flowIds) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!waiting(executor.store().get(flowId).get())) {
        if (System.nanoTime() > deadline) {
          throw new IllegalStateException("Flow " + flowId + " wasn't saved with a due time");
        }
        Thread.sleep(20);
      }
      System.out.println(FLOW + flowId);
    }
    // Only now: a stall while starting up can lose the first node, and the executor then goes on as another
    ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode());
    System.out.println(NODE + node.nodeId() + " " + node.lockId());
    System.out.println(READY);
    System.out.flush();
    Thread.sleep(Long.MAX_VALUE);
  }

  /** The classes of {@code error} and its causes, outermost first, separated by {@code >}. */
  private static String causes(Throwable error) {
    List<String> names = new ArrayList<>();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      names.add(cause.getClass().getSimpleName());
    }
    return String.join(">", names);
  }

  private static boolean waiting(Optional<StoredFlow> stored) {
    return stored.isPresent() && stored.get().status() == FlowStatus.RUNNING && stored.get().executeAt() != null;
  }

  /** A launched process, ready: its executor's node and lock, and the Flows it owns. */
  static final class Started {
    final Process process;
    final String nodeId;
    final long lockId;
    final List<String> flowIds;
    private final BlockingQueue<String> lines;
    private final List<String> output;

    Started(
        Process process,
        String nodeId,
        long lockId,
        List<String> flowIds,
        BlockingQueue<String> lines,
        List<String> output) {
      this.process = process;
      this.nodeId = nodeId;
      this.lockId = lockId;
      this.flowIds = Collections.unmodifiableList(flowIds);
      this.lines = lines;
      this.output = output;
    }

    /** Freezes it (SIGSTOP): it runs nothing, its connections stay open, as in a long pause. */
    void pause() throws Exception {
      signal("-STOP");
    }

    /** Thaws it (SIGCONT): it goes on where it was, its timers overdue. */
    void resume() throws Exception {
      signal("-CONT");
    }

    private void signal(String signal) throws Exception {
      Process kill = new ProcessBuilder("kill", signal, Long.toString(process.pid())).inheritIO().start();
      if (!kill.waitFor(10, TimeUnit.SECONDS) || kill.exitValue() != 0) {
        throw new IllegalStateException("kill " + signal + " " + process.pid() + " failed");
      }
    }

    /** The next {@code count} lines starting with {@code prefix}, without it, read within {@code timeout}. */
    List<String> awaitLines(String prefix, int count, Duration timeout) throws InterruptedException {
      List<String> found = new ArrayList<>();
      long deadline = System.nanoTime() + timeout.toNanos();
      while (found.size() < count) {
        long left = deadline - System.nanoTime();
        String line = left > 0 ? lines.poll(left, TimeUnit.NANOSECONDS) : null;
        if (line == null) {
          throw new AssertionError(
              "Got " + found.size() + " of " + count + " lines '" + prefix + "' within " + timeout + ". Output:\n"
                  + String.join("\n", output));
        }
        output.add(line);
        if (line.startsWith(prefix)) {
          found.add(line.substring(prefix.length()));
        }
      }
      return found;
    }

    /** Kills it outright, as SIGKILL: no shutdown hook, no close, its connections just drop. */
    void kill() throws InterruptedException {
      process.destroyForcibly();
      if (!process.waitFor(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("The crashing executor didn't die");
      }
    }
  }

  /**
   * Starts the process with this JVM's classpath and environment, and waits until it's ready. Kills it if it isn't
   * ready within a minute, and fails with its output.
   */
  static Started launch(int flows, long delayMillis) throws Exception {
    String java = ProcessHandle.current().info().command().orElse("java");
    Process process =
        new ProcessBuilder(
                java,
                "-cp",
                System.getProperty("java.class.path"),
                CrashingExecutor.class.getName(),
                Integer.toString(flows),
                Long.toString(delayMillis))
            .redirectErrorStream(true)
            .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
            .start();
    // Read all along, so the process never blocks on a full pipe
    BlockingQueue<String> lines = new LinkedBlockingQueue<>();
    Thread reader =
        new Thread(
            () -> {
              try (BufferedReader in =
                  new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                for (String line = in.readLine(); line != null; line = in.readLine()) {
                  lines.add(line);
                }
              } catch (Exception e) {
                // The process died: whatever was read is reported
              }
            },
            "crashing-executor-output");
    reader.setDaemon(true);
    reader.start();

    List<String> output = Collections.synchronizedList(new ArrayList<>());
    String nodeId = null;
    long lockId = 0;
    List<String> flowIds = new ArrayList<>();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    try {
      while (true) {
        long left = deadline - System.nanoTime();
        String line = left > 0 ? lines.poll(left, TimeUnit.NANOSECONDS) : null;
        if (line == null) {
          throw new AssertionError(
              "The crashing executor wasn't ready within 60 s"
                  + (process.isAlive() ? "" : ", it exited with " + process.exitValue())
                  + ". Its output:\n" + String.join("\n", output));
        }
        output.add(line);
        if (line.startsWith(NODE)) {
          String[] parts = line.substring(NODE.length()).split(" ", -1);
          nodeId = parts[0];
          lockId = Long.parseLong(parts[1]);
        } else if (line.startsWith(FLOW)) {
          flowIds.add(line.substring(FLOW.length()));
        } else if (line.equals(READY)) {
          return new Started(
              process, Objects.requireNonNull(nodeId, "no node reported"), lockId, flowIds, lines, output);
        }
      }
    } catch (Throwable e) {
      process.destroyForcibly();
      throw e;
    }
  }
}
