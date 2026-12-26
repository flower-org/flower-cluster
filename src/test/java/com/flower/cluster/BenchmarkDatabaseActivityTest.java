package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/** The report of the server's prepared statement counters, without a server. */
class BenchmarkDatabaseActivityTest {
  private final BenchmarkDatabaseActivity activity =
      new BenchmarkDatabaseActivity(ClusterTables.withPrefix("t_"), "t_");

  @Test
  void preparesAreReportedBesideExecutions() {
    List<String> lines = activity.report(snapshot(0, 100L, 90L), snapshot(10, 1100L, 140L));
    assertEquals(
        List.of(
            "prepared executions, server-wide: 100.0/s (1000)",
            "statements prepared, server-wide: 5.0/s (50), 5.0% of the executions"),
        lines.subList(1, lines.size()));
  }

  @Test
  void aCounterMissingLeavesTheOther() {
    List<String> lines = activity.report(snapshot(0, 100L, null), snapshot(10, 1100L, null));
    assertEquals(List.of("prepared executions, server-wide: 100.0/s (1000)"), lines.subList(1, lines.size()));

    lines = activity.report(snapshot(0, null, 90L), snapshot(10, null, 140L));
    assertEquals(List.of("statements prepared, server-wide: 5.0/s (50)"), lines.subList(1, lines.size()));
  }

  @Test
  void nothingExecutedHasNoShare() {
    List<String> lines = activity.report(snapshot(0, 100L, 90L), snapshot(10, 100L, 90L));
    assertTrue(lines.contains("statements prepared, server-wide: 0.0/s (0)"), lines.toString());
  }

  private static BenchmarkDatabaseActivity.Snapshot snapshot(
      long seconds, @Nullable Long executions, @Nullable Long prepares) {
    return new BenchmarkDatabaseActivity.Snapshot(
        TimeUnit.SECONDS.toNanos(seconds), executions, prepares, null, null, null, List.of());
  }
}
