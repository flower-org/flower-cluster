package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

/** The benchmark's waiting measures: eligible Flows that have yet to run step a, as submissions end and over time. */
class WaitingTest {
  private static final long MS = 1_000_000;

  private static long[] ms(long... values) {
    long[] nanos = new long[values.length];
    for (int i = 0; i < values.length; i++) {
      nanos[i] = values[i] * MS;
    }
    return nanos;
  }

  @Test
  void flowsStillWaitingAsSubmissionsEndAreCountedWithTheOldest() {
    // Eligible at 0, 10 and 20 ms; the second waits until 50 ms, after submissions ended at 20 ms
    ClusterBenchmarkIT.Waiting waiting =
        ClusterBenchmarkIT.Waiting.of(0, 20 * MS, ms(0, 10, 20), ms(5, 50, 25), ms(6, 60, 30), 10 * MS);
    assertEquals(20.0, waiting.submittedMs());
    assertEquals(2, waiting.waitingAtSubmitted());
    assertEquals(10.0, waiting.oldestAtSubmittedMs());
    assertEquals(10.0, waiting.oldestWhileSubmittingMs());
    assertEquals(40.0, waiting.oldestMs());
    assertEquals(30.0, waiting.lastStartAfterMs());
    assertEquals(40.0, waiting.lastFinishAfterMs());
    List<double[]> timeline = waiting.timeline();
    assertEquals(6, timeline.size());
    double[][] expected = {{0, 1, 0}, {10, 1, 0}, {20, 2, 10}, {30, 1, 20}, {40, 1, 30}, {50, 0, 0}};
    for (int i = 0; i < expected.length; i++) {
      assertArrayEquals(expected[i], timeline.get(i), 1e-9, "at " + expected[i][0] + " ms");
    }
    assertEquals("ms,waiting,oldest_ms\n0,1,0.0\n10,1,0.0\n20,2,10.0\n30,1,20.0\n40,1,30.0\n50,0,0.0\n",
        waiting.csv().replace(System.lineSeparator(), "\n"));
    assertEquals(3, waiting.lines().size());
  }

  @Test
  void aBacklogIsAllWaitingAtTheWindowsStart() {
    // Submitted before the window, all eligible as it starts at 100 ms
    long start = 100 * MS;
    ClusterBenchmarkIT.Waiting waiting =
        ClusterBenchmarkIT.Waiting.of(start, 40 * MS, ms(100, 100, 100), ms(110, 130, 120), ms(140, 150, 145), 10 * MS);
    assertEquals(0.0, waiting.submittedMs());
    assertEquals(3, waiting.waitingAtSubmitted());
    assertEquals(0.0, waiting.oldestAtSubmittedMs());
    assertEquals(0.0, waiting.oldestWhileSubmittingMs());
    assertEquals(30.0, waiting.oldestMs());
    assertEquals(30.0, waiting.lastStartAfterMs());
    assertEquals(50.0, waiting.lastFinishAfterMs());
  }

  @Test
  void aFlowStartedBeforeItsAcknowledgementNeverWaited() {
    ClusterBenchmarkIT.Waiting waiting =
        ClusterBenchmarkIT.Waiting.of(0, 10 * MS, ms(10), ms(8), ms(9), 5 * MS);
    assertEquals(0, waiting.waitingAtSubmitted());
    assertEquals(0.0, waiting.oldestMs());
    assertEquals(0.0, waiting.oldestWhileSubmittingMs());
    assertEquals(0.0, waiting.lastStartAfterMs());
    // Nothing eligible yet at 0 and 5 ms
    assertEquals(2, waiting.timeline().size());
    assertEquals(0.0, waiting.timeline().get(1)[1]);
  }
}
