package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.flower.ephemra.NodeConfig;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The executor-death benchmark's calculations and ranking, without a database. */
class DeathMetricsTest {
  private static List<String> ids(int size) {
    return IntStream.range(0, size).mapToObj(i -> "f" + i).toList();
  }

  /** The 25-against-1 case: rank 0 of four dies; its rows under each partition, as a survivor's view has them. */
  @Test
  void deadRankZerosRowsAreTheFrontQuarterOrEveryFourthRow() {
    List<String> contiguous = DeathMetrics.deadRankPreferred(PickUpPartition.CONTIGUOUS, 4, 4, 0, ids(100));
    assertEquals(ids(25), contiguous);
    List<String> interleaved = DeathMetrics.deadRankPreferred(PickUpPartition.INTERLEAVED, 4, 4, 0, ids(100));
    assertEquals(IntStream.range(0, 25).mapToObj(i -> "f" + (4 * i)).toList(), interleaved);
  }

  @Test
  void deadRankThreesRowsAreTheLastQuarterOrEveryFourthFromThree() {
    assertEquals(ids(100).subList(75, 100), DeathMetrics.deadRankPreferred(PickUpPartition.CONTIGUOUS, 4, 4, 3, ids(100)));
    assertEquals(
        IntStream.range(0, 25).mapToObj(i -> "f" + (4 * i + 3)).toList(),
        DeathMetrics.deadRankPreferred(PickUpPartition.INTERLEAVED, 4, 4, 3, ids(100)));
  }

  /**
   * A view that no longer counts the victim leaves it nothing, whatever its rank was: its rank is a survivor's now. A
   * short read leaves it what that rank would have.
   */
  @Test
  void aConvergedViewOrAShortReadGivesTheDeadRankNothingOrLess() {
    for (int deadRank = 0; deadRank < 4; deadRank++) {
      for (PickUpPartition partition : PickUpPartition.values()) {
        assertEquals(List.of(), DeathMetrics.deadRankPreferred(partition, 3, 4, deadRank, ids(100)));
      }
    }
    assertEquals(List.of(), DeathMetrics.deadRankPreferred(PickUpPartition.INTERLEAVED, 4, 4, 3, ids(3)));
    assertEquals(List.of("f2"), DeathMetrics.deadRankPreferred(PickUpPartition.CONTIGUOUS, 4, 4, 3, ids(3)));
    assertEquals(List.of(), DeathMetrics.deadRankPreferred(PickUpPartition.CONTIGUOUS, 4, 4, 0, ids(3)));
  }

  @Test
  void waitsGiveUnclaimedCountsTheirSumAndTheLongest() {
    long[] waits = {500, 1_500, 4_000, DeathMetrics.NEVER};
    assertArrayEquals(new long[] {3, 2, 1, 1}, DeathMetrics.unclaimedAfter(waits, new long[] {1_000, 3_000, 5_000, 7_000}));
    assertEquals(500 + 1_500 + 4_000 + 10_000, DeathMetrics.accumulated(waits, 10_000));
    assertEquals(DeathMetrics.NEVER, DeathMetrics.longest(waits));
    assertEquals(0, DeathMetrics.longest(new long[0]));
  }

  /** Ranked by executor id over the snapshot, itself included once, whatever the instance ids. */
  @Test
  void ownerRankedPeersRankByExecutorIdAndCountItselfOnce() {
    NodeConfig zero = new NodeConfig("zz-random", "bench-0", true, null);
    NodeConfig two = new NodeConfig("aa-random", "bench-2", true, null);
    NodeConfig three = new NodeConfig("mm-random", "bench-3", true, null);
    OwnerRankedPeers one = new OwnerRankedPeers("bench-1");
    assertEquals(new PickUpPeers.Position(0, 1), one.position("me", List.of()));
    assertEquals(new PickUpPeers.Position(1, 4), one.position("me", List.of(three, zero, two)));
    NodeConfig me = new NodeConfig("me", "bench-1", true, null);
    assertEquals(new PickUpPeers.Position(1, 4), one.position("me", List.of(three, me, zero, two)));
    // A dead instance and its replacement, both bench-3's, until the dead one is voted out
    NodeConfig replacement = new NodeConfig("bb-random", "bench-3", true, null);
    assertEquals(new PickUpPeers.Position(1, 5), one.position("me", List.of(three, zero, two, replacement)));
    assertEquals(
        new PickUpPeers.Position(3, 5),
        new OwnerRankedPeers("bench-3").position("bb-random", List.of(three, zero, two, me)));
    assertEquals(PickUpPeers.NO_DELIVERY, one.notifyOthers("me"));
  }
}
