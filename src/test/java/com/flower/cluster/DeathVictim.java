package com.flower.cluster;

import com.flower.ephemra.EphemraObserver;
import com.flower.mysql.transactions.TestDatabases;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The executor-death benchmark's victim: one executor in a process of its own, configured as the survivors are, that
 * runs until {@link ExecutorDeathBenchmarkIT} kills it. It reports on stdout, one line an event, for the benchmark to
 * time on its own clock as it receives them:
 *
 * <ul>
 *   <li>{@code NODE <nodeId> <lockId>}, then {@code READY}
 *   <li>{@code STATE <rank> <count> <running> <reserved> <acquiring>}: its position, from its own snapshot, and its
 *       health, whenever either changes
 *   <li>{@code HB <decision>}: each heartbeat decided
 *   <li>{@code ACQUIRED <flowId>}: each acquisition won, as its event arrives
 *   <li>{@code STARTED <flowId>}: each execution started or resumed
 *   <li>{@code STEP <id> <step>}: each run of a step of the Flow {@code id}
 * </ul>
 *
 * <p>Lines written when it's killed may never arrive: what it reports is a lower bound.
 */
final class DeathVictim {
  private DeathVictim() {}

  /** Arguments: {@link ExecutorDeathBenchmarkIT.Settings#toArgs}. Reads the database from the environment. */
  public static void main(String[] args) throws Exception {
    ExecutorDeathBenchmarkIT.Settings settings = ExecutorDeathBenchmarkIT.Settings.fromArgs(args);
    PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
    Vertx vertx = Vertx.vertx();
    Pool pool =
        TestDatabases.pool()
            .with(new PoolOptions().setMaxSize(settings.pool()))
            .connectingTo(
                TestDatabases.connectOptions(Objects.requireNonNull(System.getenv("FLOWER_MYSQL_HOST")))
                    .setCachePreparedStatements(false))
            .using(vertx)
            .build();
    BenchFlow.reset(settings.flows());
    BenchFlow.onStep = (id, step) -> out.println("STEP " + id + " " + step);
    String executorId = ExecutorDeathBenchmarkIT.executorId(settings.deadRank());
    OwnerRankedPeers peers = new OwnerRankedPeers(executorId);
    ClusterExecutor executor =
        ExecutorDeathBenchmarkIT.configured(pool, executorId, settings, peers)
            .ephemraObserver(
                new EphemraObserver() {
                  @Override
                  public void onHeartbeat(Heartbeat event) {
                    out.println("HB " + event.decision());
                  }
                })
            .clusterObserver(
                new ClusterObserver() {
                  @Override
                  public void onAcquisition(Acquisition event) {
                    if (event.outcome() == Acquisition.Outcome.ACQUIRED) {
                      out.println("ACQUIRED " + event.flowId());
                    }
                  }
                })
            .onExecution(execution -> out.println("STARTED " + execution.getFlowId()))
            .build();
    executor.start().get(60, TimeUnit.SECONDS);
    ClusterExecutor.Node node = Objects.requireNonNull(executor.currentNode(), "no node after start");
    out.println("NODE " + node.nodeId() + " " + node.lockId());
    out.println("READY");
    String last = "";
    while (true) {
      ClusterExecutor.Node current = executor.currentNode();
      PickUpPeers.Position position =
          current == null ? null : peers.position(current.nodeId(), executor.lastSeenMembers());
      ClusterHealth health = executor.health();
      String state =
          "STATE " + (position == null ? "-1 0" : position.rank() + " " + position.count()) + " " + health.running()
              + " " + health.reserved() + " " + health.acquiring();
      if (!state.equals(last)) {
        out.println(state);
        last = state;
      }
      Thread.sleep(5);
    }
  }
}
