package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

/** The benchmark's rank rotation: the rank order it gives a local group. */
class RankRotationTest {
  private static final List<String> BENCH = List.of("bench-0", "bench-1", "bench-2", "bench-3");

  /** The planned experiment's table: bench-i has rank (i + r) mod 4. */
  @Test
  void eachRotationGivesThePlannedRanks() {
    int[][] ranks = {{0, 1, 2, 3}, {1, 2, 3, 0}, {2, 3, 0, 1}, {3, 0, 1, 2}};
    for (int rotation = 0; rotation < 4; rotation++) {
      List<String> ranked = ClusterBenchmarkIT.rotated(BENCH, rotation);
      for (int i = 0; i < 4; i++) {
        assertEquals(ranks[rotation][i], ranked.indexOf(BENCH.get(i)), "rotation " + rotation + ", bench-" + i);
      }
    }
  }

  @Test
  void rotationZeroLeavesTheOrderAndOthersGeneralize() {
    assertEquals(BENCH, ClusterBenchmarkIT.rotated(BENCH, 0));
    assertEquals(List.of("c", "a", "b"), ClusterBenchmarkIT.rotated(List.of("a", "b", "c"), 1));
    assertEquals(List.of("b", "c", "a"), ClusterBenchmarkIT.rotated(List.of("a", "b", "c"), 2));
  }
}
