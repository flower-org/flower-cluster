package com.flower.cluster;

import com.flower.cluster.PickUpPeers.Position;
import java.util.ArrayList;
import java.util.List;

/** The executor-death benchmark's calculations, apart from the database: see {@link ExecutorDeathBenchmarkIT}. */
final class DeathMetrics {
  /** Not claimed by the end of the run. */
  static final long NEVER = Long.MAX_VALUE;

  private DeathMetrics() {}

  /**
   * The FlowIds of a read, in SQL order, that the executor at {@code deadRank} would prefer, as a survivor whose view
   * has {@code count} members partitions it: only while that view still counts all {@code executors}, the dead one
   * among them. A view without it gives its rank to a survivor, and leaves nothing to the dead.
   */
  static List<String> deadRankPreferred(
      PickUpPartition partition, int count, int executors, int deadRank, List<String> sqlOrder) {
    if (count != executors || deadRank >= count) {
      return List.of();
    }
    List<String> ordered = new ArrayList<>(sqlOrder);
    int preferred = partition.order(new Position(deadRank, count), ordered, null);
    return List.copyOf(ordered.subList(0, preferred));
  }

  /** How many of {@code waits} exceed each of {@code thresholds}: those still unclaimed then. {@link #NEVER} counts. */
  static long[] unclaimedAfter(long[] waits, long[] thresholds) {
    long[] unclaimed = new long[thresholds.length];
    for (long wait : waits) {
      for (int t = 0; t < thresholds.length; t++) {
        if (wait > thresholds[t]) {
          unclaimed[t]++;
        }
      }
    }
    return unclaimed;
  }

  /** The sum of {@code waits}; one never claimed counts as {@code cap}, until the run's end. */
  static long accumulated(long[] waits, long cap) {
    long sum = 0;
    for (long wait : waits) {
      sum += Math.min(wait, cap);
    }
    return sum;
  }

  /** The longest of {@code waits}, {@link #NEVER} if one never ended; 0 for none. */
  static long longest(long[] waits) {
    long longest = 0;
    for (long wait : waits) {
      longest = Math.max(longest, wait);
    }
    return longest;
  }
}
