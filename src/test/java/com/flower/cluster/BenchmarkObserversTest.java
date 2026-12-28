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

  /**
   * An acquisition that wrote a Flow's first checkpoint counts as a committed checkpoint, as the database counts it: in
   * the observers' catch-up and in the cross-check. One whose outcome is unknown doesn't.
   */
  @Test
  void anAcquisitionsFirstCheckpointIsACommittedCheckpoint() {
    BenchmarkObservers observers = new BenchmarkObservers();
    Duration latency = Duration.ofMillis(5);
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition("a", ClusterObserver.Acquisition.Outcome.ACQUIRED, latency, null, true));
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition("b", ClusterObserver.Acquisition.Outcome.ACQUIRED, latency, null));
    observers.cluster.onAcquisition(
        new ClusterObserver.Acquisition(
            "c", ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN, latency, new IllegalStateException(), true));
    BenchmarkObservers.Window window = observers.current();
    assertEquals(1, window.sum("acquisition-first-checkpoint|ACQUIRED"));
    assertEquals(1, window.sum("acquisition-first-checkpoint|OUTCOME_UNKNOWN"));
    assertEquals(2, window.sum("acquisition|ACQUIRED"));
    assertEquals(1, ClusterBenchmarkIT.committedWrites(List.of(window)));
  }

  @Test
  void candidateReadsKeepTheirTotalsAndReportPageKind() {
    BenchmarkObservers observers = new BenchmarkObservers();
    Duration latency = Duration.ofMillis(2);
    observers.cluster.onCandidatesRead(new ClusterObserver.CandidatesRead(latency, 5, null));
    observers.cluster.onCandidatesRead(
        new ClusterObserver.CandidatesRead(ClusterObserver.CandidatesRead.Kind.REFRESH, latency, 3, null));
    BenchmarkObservers.Window window = observers.current();
    assertEquals(2, window.sum("candidate-query|SUCCEEDED"));
    assertEquals(8, window.sum("candidate-query-returned"));
    assertEquals(5, window.sum("candidate-page-returned|UNKNOWN"));
    assertEquals(3, window.sum("candidate-page-returned|REFRESH"));
    assertEquals(latency.toNanos(), window.sum("candidate-page-latency|REFRESH"));
  }

  @Test
  void adaptiveSignalsAndBatchesAreCountedByKind() {
    BenchmarkObservers observers = new BenchmarkObservers();
    ClusterObserver cluster = observers.cluster;
    cluster.onPickUpSignal(new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.HINT_SENT, 3));
    cluster.onPickUpSignal(new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.HINT_SENT, 2));
    cluster.onPickUpSignal(new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.HINT_SKIPPED_NO_WIN, 0));
    cluster.onPickUpSignal(new ClusterObserver.PickUpSignal(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED, 0));
    cluster.onPickUpBatch(new ClusterObserver.PickUpBatch(ClusterObserver.CandidatesRead.Kind.FIRST, 100, 23, 23, 20));
    cluster.onPickUpBatch(new ClusterObserver.PickUpBatch(ClusterObserver.CandidatesRead.Kind.REFRESH, 40, 10, 10, 0));
    cluster.onPickUpBatch(new ClusterObserver.PickUpBatch(ClusterObserver.CandidatesRead.Kind.NEXT, 30, 7, 7, 1));
    cluster.onCandidatesRead(
        new ClusterObserver.CandidatesRead(ClusterObserver.CandidatesRead.Kind.NEXT, Duration.ofMillis(1), 0, null));
    BenchmarkObservers.Window window = observers.current();
    assertEquals(2, window.sum("pickup-signal|HINT_SENT"));
    assertEquals(5, window.sum("pickup-hint-recipients"));
    assertEquals(1, window.sum("pickup-signal|HINT_SKIPPED_NO_WIN"));
    assertEquals(1, window.sum("pickup-signal|RESUME_REQUESTED"));
    assertEquals(1, window.sum("pickup-batch|FIRST|WON"));
    assertEquals(1, window.sum("pickup-batch|REFRESH|NONE"));
    assertEquals(1, window.sum("pickup-batch|NEXT|WON"));
    assertEquals(3, window.sum("pickup-batch-lost|FIRST"));
    assertEquals(10, window.sum("pickup-batch-lost|REFRESH"));
    assertEquals(7, window.sum("pickup-batch-attempted|NEXT"));
    assertEquals(6, window.sum("pickup-batch-lost|NEXT"));
    assertEquals(1, window.sum("candidate-page-empty|NEXT"));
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

  /**
   * The inferred sequence of the FIX-12 Galera loss, on the old schedule. The last success before it was sent at 0 s,
   * so the deadline stood at 7 s. A heartbeat sent at 3 s with 4 s left completes at 4.85 s, is decided at 4.86 s, and
   * moves the deadline to 10 s. The next is sent H after that decision, at 7.86 s, with 2.14 s left, and is abandoned
   * at 10 s; the loss follows, 7.001 s after the last successful send. The abandoned attempt's statement ends at
   * 10.5 s. Start times and the decision lag come from each row's own durations.
   */
  @Test
  void theTimelineHasEachEventWithItsDerivedStart() {
    long s = 1_000_000_000L;
    long ms = 1_000_000L;
    BenchmarkObservers.Window window = new BenchmarkObservers.Window();
    long na = BenchmarkObservers.NA;
    // Added out of order: the timeline sorts by time
    window.add(row(10_001 * ms, BenchmarkObservers.TimelineRow.Kind.LOST, "ABANDON", na, na, na, na, na, 7_001 * ms));
    window.add(
        row(4_860 * ms, BenchmarkObservers.TimelineRow.Kind.HEARTBEAT, "SUCCEEDED", 4 * s, 2_140 * ms,
            1_850 * ms, na, na, na));
    window.add(
        row(10 * s, BenchmarkObservers.TimelineRow.Kind.HEARTBEAT, "ABANDONED", 2_140 * ms, 0, 2_140 * ms, na, na,
            na));
    window.add(
        row(10_500 * ms, BenchmarkObservers.TimelineRow.Kind.STATEMENT, "HEARTBEAT|HEARTBEAT", na, na, na,
            900 * ms, 1_740 * ms, na));
    BenchmarkObservers.TimelineRow abandoned =
        row(10_510 * ms, BenchmarkObservers.TimelineRow.Kind.ABANDONED_COMPLETED, "SUCCEEDED|AFTER_DEADLINE", na,
            na, na, na, na, 2_650 * ms);
    // It ran, but matched no row
    window.add(
        new BenchmarkObservers.TimelineRow(
            abandoned.executor(), abandoned.atNanos(), abandoned.kind(), abandoned.nodeId(), abandoned.outcome(),
            abandoned.schedulingDelay(), abandoned.validityAtSend(), abandoned.validityAtDecision(),
            abandoned.latency(), abandoned.checkout(), abandoned.query(), abandoned.since(), abandoned.failure(),
            "UNMATCHED"));

    BenchmarkObservers.TimeAnchor anchor = new BenchmarkObservers.TimeAnchor(2 * s, 1_000_000L);
    List<String> lines = BenchmarkObservers.timelineCsv(window, anchor).lines().toList();
    assertEquals(
        List.of(
            "executor,event,node,outcome,at_ms,at_epoch_ms,start_ms,scheduling_delay_ms,validity_at_send_ms,"
                + "validity_at_decision_ms,latency_ms,decision_lag_ms,checkout_ms,query_ms,since_ms,failure,matched",
            // Sent at 3 s: its decision less the 4 s - 2.14 s of validity used; completed 10 ms before the decision
            "bench-0,HEARTBEAT,n,SUCCEEDED,2860.000,1002860.000,1000.000,0.000,4000.000,2140.000,1850.000,10.000,,,,,",
            "bench-0,HEARTBEAT,n,ABANDONED,8000.000,1008000.000,5860.000,0.000,2140.000,0.000,2140.000,,,,,,",
            // Its last successful send: the heartbeat at 3 s
            "bench-0,LOST,n,ABANDON,8001.000,1008001.000,1000.000,,,,,,,,7001.000,,",
            // The abandoned attempt's statement and operation: their starts match its send
            "bench-0,STATEMENT,n,HEARTBEAT|HEARTBEAT,8500.000,1008500.000,5860.000,,,,,,900.000,1740.000,,,",
            "bench-0,ABANDONED_COMPLETED,n,SUCCEEDED|AFTER_DEADLINE,8510.000,1008510.000,5860.000,,,,,,,,2650.000,,"
                + "UNMATCHED"),
        lines);
  }

  private static BenchmarkObservers.TimelineRow row(
      long at,
      BenchmarkObservers.TimelineRow.Kind kind,
      String outcome,
      long validityAtSend,
      long validityAtDecision,
      long latency,
      long checkout,
      long query,
      long since) {
    long na = BenchmarkObservers.NA;
    return new BenchmarkObservers.TimelineRow(
        "bench-0", at, kind, "n", outcome, kind == BenchmarkObservers.TimelineRow.Kind.HEARTBEAT ? 0 : na,
        validityAtSend, validityAtDecision, latency, checkout, query, since, null);
  }

  /** The observers add a row per event, alongside the counts, which don't change; merged windows keep both. */
  @Test
  void eachHeartbeatPathEventIsATimelineRowToo() {
    BenchmarkObservers observers = new BenchmarkObservers("bench-1");
    observers.ephemra.onHeartbeat(heartbeat(Duration.ofSeconds(3)));
    observers.ephemra.onAbandonedHeartbeatCompleted(
        new EphemraObserver.AbandonedHeartbeatCompleted(
            "node", true, EphemraObserver.AbandonedHeartbeatCompleted.Matched.MATCHED, true, Duration.ofSeconds(4),
            null));
    observers.ephemra.onAbandonedHeartbeatCompleted(
        new EphemraObserver.AbandonedHeartbeatCompleted(
            "node", true, EphemraObserver.AbandonedHeartbeatCompleted.Matched.UNMATCHED, false, Duration.ofSeconds(1),
            null));
    observers.ephemra.onAbandonedHeartbeatCompleted(
        new EphemraObserver.AbandonedHeartbeatCompleted(
            "node", true, EphemraObserver.AbandonedHeartbeatCompleted.Matched.MATCHED, true, false,
            Duration.ofMillis(3_500), null));
    observers.ephemra.onAbandonedHeartbeatCompleted(
        new EphemraObserver.AbandonedHeartbeatCompleted(
            "node", false, EphemraObserver.AbandonedHeartbeatCompleted.Matched.UNAVAILABLE, true,
            Duration.ofSeconds(5), new IllegalStateException("db")));
    observers.ephemra.onLost(
        new EphemraObserver.Lost("node", com.flower.ephemra.LossReason.ABANDON, Duration.ofSeconds(7)));
    observers.ephemra.onEstablishAttempt(
        new EphemraObserver.EstablishAttempt(
            "node2", EphemraObserver.EstablishAttempt.Outcome.ESTABLISHED, Duration.ofMillis(80), null));
    observers.ephemraStore.onStatement(
        new com.flower.ephemra.mysql.EphemraStoreObserver.StoreStatement(
            com.flower.ephemra.mysql.EphemraStoreObserver.StoreStatement.Operation.HEARTBEAT,
            com.flower.ephemra.mysql.EphemraStoreObserver.StoreStatement.PoolRole.HEARTBEAT,
            Duration.ofMillis(900), Duration.ofMillis(1_800), false, new IllegalStateException("x")));
    BenchmarkObservers.Window window = observers.current();

    List<BenchmarkObservers.TimelineRow> rows = window.timeline();
    assertEquals(
        List.of(
            BenchmarkObservers.TimelineRow.Kind.HEARTBEAT,
            BenchmarkObservers.TimelineRow.Kind.ABANDONED_COMPLETED,
            BenchmarkObservers.TimelineRow.Kind.ABANDONED_COMPLETED,
            BenchmarkObservers.TimelineRow.Kind.ABANDONED_COMPLETED,
            BenchmarkObservers.TimelineRow.Kind.ABANDONED_COMPLETED,
            BenchmarkObservers.TimelineRow.Kind.LOST,
            BenchmarkObservers.TimelineRow.Kind.ESTABLISH,
            BenchmarkObservers.TimelineRow.Kind.STATEMENT),
        rows.stream().map(BenchmarkObservers.TimelineRow::kind).toList());
    rows.forEach(row -> assertEquals("bench-1", row.executor()));
    BenchmarkObservers.TimelineRow statement = rows.get(7);
    assertEquals(null, statement.matched());
    assertEquals("HEARTBEAT|HEARTBEAT|FAILED", statement.outcome());
    assertEquals("IllegalStateException", statement.failure());
    assertEquals(statement.atNanos() - 2_700_000_000L, statement.startNanos());
    assertEquals("SUCCEEDED|AFTER_DEADLINE", rows.get(1).outcome());
    assertEquals(4_000_000_000L, rows.get(1).since());
    // Whether each updated the node's row, apart from whether it ran
    assertEquals("MATCHED", rows.get(1).matched());
    assertEquals("SUCCEEDED", rows.get(2).outcome());
    assertEquals("UNMATCHED", rows.get(2).matched());
    // One that renewed the instance
    assertEquals("SUCCEEDED", rows.get(3).outcome());
    assertEquals("MATCHED|RENEWED", rows.get(3).matched());
    assertEquals("FAILED|AFTER_DEADLINE", rows.get(4).outcome());
    assertEquals("UNAVAILABLE", rows.get(4).matched());
    assertEquals(1, window.sum("abandoned-heartbeat-renewed"));
    assertEquals(1, window.sum("abandoned-heartbeat-matched|MATCHED"));
    assertEquals(1, window.sum("abandoned-heartbeat-matched|MATCHED|AFTER_DEADLINE"));
    assertEquals(1, window.sum("abandoned-heartbeat-matched|UNMATCHED"));
    assertEquals(1, window.sum("abandoned-heartbeat-matched|UNAVAILABLE|AFTER_DEADLINE"));
    // The counts, as before
    assertEquals(1, window.sum("heartbeat|SUCCEEDED"));
    assertEquals(1, window.sum("abandoned-heartbeat-completed|SUCCEEDED|AFTER_DEADLINE"));
    assertEquals(1, window.sum("lost|ABANDON"));
    assertEquals(1, window.sum("statement-failed|HEARTBEAT|HEARTBEAT"));
    assertEquals(16, BenchmarkObservers.Window.merged(List.of(window, window)).timeline().size());
    // A new window starts its timeline empty
    observers.startWindow();
    assertEquals(List.of(), observers.current().timeline());
  }

  @Test
  void aTimelineKeepsAtMostItsLimitAndCountsTheRest() {
    BenchmarkObservers.Window window = new BenchmarkObservers.Window();
    long na = BenchmarkObservers.NA;
    for (int i = 0; i < BenchmarkObservers.TIMELINE_LIMIT + 3; i++) {
      window.add(row(i, BenchmarkObservers.TimelineRow.Kind.LOST, "LOST", na, na, na, na, na, 0));
    }
    assertEquals(BenchmarkObservers.TIMELINE_LIMIT, window.timeline().size());
    assertEquals(3, window.sum("timeline-dropped"));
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
