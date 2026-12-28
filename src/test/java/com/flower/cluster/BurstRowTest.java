package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The burst workload's per-burst figures, from hand-made times: milliseconds as nanoseconds. */
class BurstRowTest {
  private static final long MS = 1_000_000;

  /**
   * Two bursts of three every 100 ms, the second 5 ms late. Flow 2 of the first is still waiting when the second
   * opens, and flow 1 unfinished; executors 0 and 1 ran the first burst, executor 2 alone the second, one of whose
   * Flows isn't attributed.
   */
  @Test
  void eachBurstIsMeasuredFromItsOwnFirstSubmission() {
    long start = 1_000 * MS;
    long[] called = {start, start + 1 * MS, start + 2 * MS, start + 105 * MS, start + 106 * MS, start + 107 * MS};
    long[] acked = {start + 3 * MS, start + 4 * MS, start + 9 * MS, start + 108 * MS, start + 109 * MS, start + 110 * MS};
    long[] stepA = {start + 10 * MS, start + 21 * MS, start + 140 * MS, start + 115 * MS, start + 125 * MS, start + 135 * MS};
    long[] stepC = {start + 50 * MS, start + 120 * MS, start + 160 * MS, start + 150 * MS, start + 155 * MS, start + 205 * MS};
    int[] ranBy = {0, 1, 0, 2, 2, -1};

    List<ClusterBenchmarkIT.BurstRow> rows =
        ClusterBenchmarkIT.BurstRow.of(4, 3, start, 100 * MS, called, acked, stepA, stepC, ranBy);

    // Each executor joins at its earliest first step of the burst's Flows: executor 0 at 10 ms, not 140
    assertEquals(
        new ClusterBenchmarkIT.BurstRow(
            0, 3, 0.0, 9.0, 0, 0, 2, 0, 20.0, 138.0, 160.0, Arrays.asList(10.0, 21.0, null, null)),
        rows.get(0));
    assertEquals(
        new ClusterBenchmarkIT.BurstRow(
            1, 3, 5.0, 5.0, 1, 2, 1, 1, 19.0, 28.0, 100.0, Arrays.asList(null, null, 10.0, null)),
        rows.get(1));
  }

  @Test
  void aShortLastBurstAndTheSummary() {
    long start = 0;
    long[] called = {0, 1 * MS, 50 * MS};
    long[] acked = {2 * MS, 3 * MS, 52 * MS};
    long[] stepA = {5 * MS, 6 * MS, 55 * MS};
    long[] stepC = {10 * MS, 12 * MS, 60 * MS};
    int[] ranBy = {0, 1, 1};

    List<ClusterBenchmarkIT.BurstRow> rows =
        ClusterBenchmarkIT.BurstRow.of(4, 2, start, 50 * MS, called, acked, stepA, stepC, ranBy);
    assertEquals(2, rows.size());
    assertEquals(1, rows.get(1).flows());
    assertEquals(1, rows.get(1).executors());

    List<String> summary = ClusterBenchmarkIT.BurstRow.summary(rows, 4);
    assertEquals("bursts: 2, latest 0.0 ms after its scheduled time", summary.get(0));
    assertEquals("bursts by how many executors ran their Flows: 1: 1, 2: 1, 3: 0, 4: 0", summary.get(1));
    assertEquals("burst drain, first create() to last step c, ms: p50 10.0, p99 12.0, max 12.0", summary.get(2));
    assertEquals("left waiting by earlier bursts as one started: in 0 of 2 bursts, at most 0 Flows", summary.get(3));
    assertEquals(
        "last executor's first step after a burst's start: no burst had every executor take part", summary.get(4));
    assertEquals("Flows not attributed to an executor: 0", summary.get(5));
    String csv = ClusterBenchmarkIT.BurstRow.csv(rows, 4);
    assertTrue(csv.startsWith("burst,flows,late_ms,"), csv);
    assertTrue(csv.contains(",drain_ms,joined_ms_0,joined_ms_1,joined_ms_2,joined_ms_3\n"), csv);
    // Empty for the executors that ran none of its Flows
    assertTrue(csv.contains("\n1,1,0.0,2.0,0,0,1,0,5.0,5.0,10.0,,5.0,,\n"), csv);

    // With two executors, both took part in the first burst: the later joined 6 ms after it opened
    List<ClusterBenchmarkIT.BurstRow> two =
        ClusterBenchmarkIT.BurstRow.of(2, 2, start, 50 * MS, called, acked, stepA, stepC, ranBy);
    assertEquals(
        "last executor's first step after a burst's start, ms, in the 1 of 2 bursts all took part in: p50 6.0, p99"
            + " 6.0, max 6.0",
        ClusterBenchmarkIT.BurstRow.summary(two, 2).get(4));
  }
}
