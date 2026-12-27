package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.EphemraObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The benchmark's counting observers, without a database. */
public class BenchmarkObserversTest {
  @Test
  void eachValueFallsInABucketWithinAQuarterOfIt() {
    for (long value : new long[] {0, 1, 3, 4, 5, 7, 8, 1_000, 999_999, 1_000_000_007L, Long.MAX_VALUE / 3}) {
      int bucket = BenchmarkObservers.Stat.bucket(value);
      long upper = BenchmarkObservers.Stat.upperBound(bucket);
      assertTrue(upper >= value, value + " above its bucket's bound " + upper);
      assertTrue(upper <= value + value / 4 + 1, value + "'s bucket's bound " + upper + " too far above it");
      if (bucket > 0) {
        assertTrue(BenchmarkObservers.Stat.upperBound(bucket - 1) < value, value + " in too high a bucket");
      }
    }
  }

  @Test
  void percentilesComeFromTheHistogram() {
    BenchmarkObservers.Stat stat = new BenchmarkObservers.Stat();
    assertEquals(0, stat.percentile(50));
    for (long value = 1; value <= 1_000; value++) {
      stat.record(value * 1_000);
    }
    assertEquals(1_000, stat.count.sum());
    assertEquals(1_000, stat.min.get());
    assertEquals(1_000_000, stat.max.get());
    long p50 = stat.percentile(50);
    assertTrue(p50 >= 500_000 && p50 <= 625_000, "p50 " + p50);
    assertEquals(1_000_000, stat.percentile(100));
  }

  @Test
  void negativeValuesKeepTheirSign() {
    BenchmarkObservers.Stat stat = new BenchmarkObservers.Stat();
    for (long value = -500; value <= 500; value++) {
      stat.record(value * 1_000);
    }
    assertEquals(-500_000, stat.min.get());
    // Its bucket's largest value: within a quarter of it
    long lowest = stat.percentile(0.01);
    assertTrue(lowest >= -500_000 && lowest <= -375_000, "lowest " + lowest);
    long p25 = stat.percentile(25);
    assertTrue(p25 >= -250_000 && p25 <= -187_500, "p25 " + p25);
    long p50 = stat.percentile(50);
    assertTrue(p50 >= -1_000 && p50 <= 0, "p50 " + p50);
    for (long value : new long[] {-1, -3, -4, -5, -1_000_007, Long.MIN_VALUE}) {
      long upper = BenchmarkObservers.Stat.upperBoundAt(BenchmarkObservers.Stat.index(value));
      assertTrue(upper >= value, value + " above its bucket's bound " + upper);
      assertTrue(upper < 0, value + "'s bucket's bound " + upper);
    }
  }

  @Test
  void aHeartbeatPastItsValidityIsReportedAsSuch() {
    BenchmarkObservers observers = new BenchmarkObservers();
    observers.ephemra.onHeartbeat(heartbeat(Duration.ofMillis(-1_200)));
    observers.ephemra.onHeartbeat(heartbeat(Duration.ofSeconds(3)));
    BenchmarkObservers.Window window = observers.current();
    BenchmarkObservers.Stat validity = window.sorted().get("heartbeat-validity-at-decision");
    assertEquals(-1_200_000_000L, validity.min.get());
    BenchmarkObservers.Stat past = window.sorted().get("heartbeat-past-validity");
    assertEquals(1, past.count.sum());
    assertEquals(1_200_000_000L, past.max.get());
    // The median is the negative one's bucket's largest value
    assertTrue(validity.percentile(50) <= -900_000_000L, "p50 " + validity.percentile(50));
    assertTrue(
        BenchmarkObservers.report(window).stream()
            .anyMatch(
                line -> line.startsWith("heartbeat-validity-at-decision: 2, min -1200.0 ms, p50 -")
                    && line.endsWith("max 3000.0 ms")),
        BenchmarkObservers.report(window).toString());
  }

  @Test
  void onlyAttemptsThatReachedTheirCommitPhaseHaveACommitLatency() {
    BenchmarkObservers observers = new BenchmarkObservers();
    observers.transactions.onTransaction(committed("cluster.release"));
    observers.transactions.onTransaction(
        event("cluster.release", TransactionEvent.Outcome.ROLLED_BACK, Duration.ofMillis(2), Duration.ZERO));
    // Rolled back at its COMMIT, e.g. a certification conflict: it got there
    observers.transactions.onTransaction(
        event("cluster.release", TransactionEvent.Outcome.ROLLED_BACK, Duration.ofMillis(2), Duration.ofMillis(4)));
    observers.transactions.onTransaction(
        event("cluster.release", TransactionEvent.Outcome.NOT_STARTED, Duration.ZERO, Duration.ZERO));
    BenchmarkObservers.Window window = observers.current();
    assertEquals(4, window.sumOf("tx|"));
    assertEquals(3, window.sorted().get("tx-body|cluster.release").count.sum());
    BenchmarkObservers.Stat commit = window.sorted().get("tx-commit|cluster.release");
    assertEquals(2, commit.count.sum());
    assertEquals(3_000_000, commit.min.get());
  }

  @Test
  void aWindowCountsOnlyWhatComesWhileItsOpen() {
    BenchmarkObservers observers = new BenchmarkObservers();
    observers.transactions.onTransaction(committed("cluster.acquire"));
    observers.startWindow();
    observers.transactions.onTransaction(committed("cluster.acquire"));
    observers.transactions.onTransaction(committed("cluster.release"));
    observers.flowStore.onWrite(
        write(HookedWrite.Kind.UPDATE, Map.of(FlowWriteEvent.RetryReason.SNAPSHOT_CONFLICT, 2)));
    BenchmarkObservers.Window window = observers.endWindow();
    observers.transactions.onTransaction(committed("cluster.acquire"));

    assertEquals(1, window.sum("tx|cluster.acquire|COMMITTED"));
    assertEquals(2, window.sumOf("tx|"));
    assertEquals(1, window.sum("write|UPDATE|COMMITTED"));
    assertEquals(0, window.sum("write-transition"));
    observers.flowStore.onWrite(write(HookedWrite.Kind.FINAL, Map.of()));
    assertEquals(1, observers.current().sum("write-transition"), "merged into the final save");
    assertEquals(2, window.sum("write-retry|SNAPSHOT_CONFLICT"));
    assertEquals(3, window.sum("write-attempts|UPDATE"));

    BenchmarkObservers.Window merged = BenchmarkObservers.Window.merged(List.of(window, window));
    assertEquals(4, merged.sumOf("tx|"));
    List<String> report = BenchmarkObservers.report(merged);
    assertTrue(report.contains("tx|cluster.acquire|COMMITTED: 2"), report.toString());
    assertTrue(
        report.stream().anyMatch(line -> line.startsWith("tx-checkout|cluster.acquire: 2, min 1.0 ms")),
        report.toString());
    assertTrue(BenchmarkObservers.csv(merged).startsWith("key,count,sum,min,p50,p90,p99,max\n"));
  }

  private static TransactionEvent committed(String operation) {
    return event(operation, TransactionEvent.Outcome.COMMITTED, Duration.ofMillis(2), Duration.ofMillis(3));
  }

  private static TransactionEvent event(
      String operation, TransactionEvent.Outcome outcome, Duration body, Duration commit) {
    return new TransactionEvent(
        operation,
        outcome,
        Duration.ofMillis(1),
        body,
        commit,
        null,
        TransactionEvent.ConnectionDisposition.RETURNED,
        Duration.ZERO,
        null,
        null);
  }

  private static EphemraObserver.Heartbeat heartbeat(Duration validityAtDecision) {
    return new EphemraObserver.Heartbeat(
        "node",
        validityAtDecision.isNegative()
            ? EphemraObserver.Heartbeat.Decision.SUCCEEDED_PROCESSED_LATE
            : EphemraObserver.Heartbeat.Decision.SUCCEEDED,
        Duration.ZERO,
        Duration.ofSeconds(5),
        validityAtDecision,
        Duration.ofMillis(10),
        null);
  }

  private static FlowWriteEvent write(HookedWrite.Kind kind, Map<FlowWriteEvent.RetryReason, Integer> retries) {
    return new FlowWriteEvent(
        "Bench",
        "flow",
        kind,
        null,
        kind == HookedWrite.Kind.FINAL,
        FlowStatus.RUNNING,
        FlowWriteEvent.Outcome.COMMITTED,
        3,
        retries,
        Duration.ofMillis(5),
        null);
  }
}
