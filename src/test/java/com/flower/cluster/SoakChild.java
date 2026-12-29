package com.flower.cluster;

import com.flower.ephemra.EphemraObserver;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The soak's child executor (SOAK-01): one of the four, in a process of its own so that it can be killed. It's
 * configured by {@link ClusterSoakIT#configured}, as the coordinator's three are, with the same pool size, statement
 * cache and fault injection. Arguments: its executor id, then the database member's host and port; the rest of the
 * connection from the environment.
 *
 * <p>Writes one line an event on stdout: {@code NODE <nodeId> <lockId>} at start and on each new node, {@code READY}, {@code STEP <id> <step>}, {@code
 * FINAL <flowId>} for each final save committed, {@code STARTED}, {@code HINT} when it would wake its peers, {@code LOST
 * <reason>}, {@code STATE <running> <reserved> <nodeId or ->} when any changes, and a report on request. Reads commands on stdin:
 * {@code WAKE}, {@code FAULT <mode> <key,key,...>}, {@code HEAL}, {@code REPORT}, {@code STOP}. Lines written as it's
 * killed may never arrive: what it reports is a lower bound.
 */
final class SoakChild {
  private SoakChild() {}

  public static void main(String[] args) throws Exception {
    String executorId = args[0];
    String host = args[1];
    int port = Integer.parseInt(args[2]);
    PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
    Vertx vertx = Vertx.vertx();
    SoakFaults faults = new SoakFaults();
    Pool pool = faults.wrap(ClusterSoakIT.executorPool(vertx, ClusterSoakIT.member(host, port)));
    SoakFlow.onStep = (id, step) -> out.println("STEP " + id + " " + step);
    BenchmarkObservers observers = new BenchmarkObservers(executorId);
    AtomicLong starts = new AtomicLong();
    ClusterSoakIT.Progress progress = new ClusterSoakIT.Progress();
    ClusterSoakIT.SoakPeers peers =
        new ClusterSoakIT.SoakPeers(
            executorId,
            () -> {
              out.println("HINT");
              return 1;
            });
    ClusterExecutor.Builder builder = observers.observing(ClusterSoakIT.configured(pool, executorId, peers));
    builder
        .flowStoreObserver(
            ClusterSoakIT.both(
                FlowStoreObserver.class,
                observers.flowStore,
                new FlowStoreObserver() {
                  @Override
                  public void onWrite(FlowWriteEvent event) {
                    if (event.kind() == HookedWrite.Kind.FINAL
                        && event.outcome() == FlowWriteEvent.Outcome.COMMITTED) {
                      out.println("FINAL " + event.flowId());
                    }
                  }
                }))
        .ephemraObserver(
            ClusterSoakIT.both(
                EphemraObserver.class,
                observers.ephemra,
                new EphemraObserver() {
                  @Override
                  public void onLost(Lost event) {
                    out.println("LOST " + event.reason());
                  }
                }))
        .onExecution(
            execution -> {
              starts.incrementAndGet();
              progress.progressed(System.nanoTime());
              out.println("STARTED");
            });
    ClusterExecutor executor = builder.build();
    executor.start().get(60, TimeUnit.SECONDS);
    ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode(), "no node after start");
    out.println("NODE " + node.nodeId() + " " + node.lockId());
    out.println("READY");

    Thread commands =
        new Thread(
            () -> {
              try (BufferedReader in =
                  new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                for (String line = in.readLine(); line != null; line = in.readLine()) {
                  String[] parts = line.split(" ");
                  switch (parts[0]) {
                    case "WAKE" -> executor.requestPickUp();
                    case "FAULT" -> {
                      Set<Long> keys = new HashSet<>();
                      for (String key : parts[2].split(",")) {
                        keys.add(Long.parseLong(key));
                      }
                      faults.arm(SoakFaults.Mode.valueOf(parts[1]), keys);
                    }
                    case "HEAL" -> faults.heal();
                    case "REPORT" -> report(out, observers, executor, starts, progress);
                    case "STOP" -> {
                      executor.shutdown().get(120, TimeUnit.SECONDS);
                      out.println("STOPPED");
                      System.exit(0);
                    }
                    default -> out.println("UNKNOWN " + line);
                  }
                }
              } catch (Exception e) {
                out.println("COMMANDS-FAILED " + e);
              }
              // The coordinator is gone: so is this process
              System.exit(2);
            },
            "soak-child-commands");
    commands.setDaemon(true);
    commands.start();

    String last = "";
    String lastNode = "NODE " + node.nodeId() + " " + node.lockId();
    while (true) {
      // A new node after a loss has a new lock: the coordinator finds the child's Flows by it
      ClusterExecutor.Node current = executor.currentNode();
      if (current != null) {
        String nodeLine = "NODE " + current.nodeId() + " " + current.lockId();
        if (!nodeLine.equals(lastNode)) {
          out.println(nodeLine);
          lastNode = nodeLine;
        }
      }
      ClusterHealth health = executor.health();
      String state =
          "STATE " + health.running() + " " + health.reserved() + " " + (health.nodeId() == null ? "-" : health.nodeId());
      if (!state.equals(last)) {
        out.println(state);
        last = state;
      }
      Thread.sleep(50);
    }
  }

  /** The window's statistics since the last report, and the executor's gauges, then {@code END}. */
  private static void report(
      PrintStream out,
      BenchmarkObservers observers,
      ClusterExecutor executor,
      AtomicLong starts,
      ClusterSoakIT.Progress progress) {
    StringBuilder lines = new StringBuilder();
    for (Map.Entry<String, BenchmarkObservers.Stat> stat : observers.endWindow().sorted().entrySet()) {
      BenchmarkObservers.Stat s = stat.getValue();
      lines
          .append("STAT ")
          .append(stat.getKey().replace(' ', '_'))
          .append(' ')
          .append(s.count.sum())
          .append(' ')
          .append(s.sum.sum())
          .append(' ')
          .append(s.max.get())
          .append('\n');
    }
    long now = System.nanoTime();
    for (Map.Entry<String, Long> gauge : ClusterSoakIT.gauges(executor, starts.get(), progress.takeMaxGap(now)).entrySet()) {
      lines.append("GAUGE ").append(gauge.getKey()).append(' ').append(gauge.getValue()).append('\n');
    }
    lines.append("END");
    out.println(lines);
  }
}
