package com.flower.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import javax.annotation.Nullable;

/**
 * Which of an adaptive page's candidates an executor prefers: see {@link ClusterExecutor.Builder#pickUpPartition}.
 * {@link #INTERLEAVED} is the default.
 *
 * <p>Either way the executor's preferred candidates come first, then the rest as fallback, each shuffled on its own
 * if there's a {@code random}, and in the order read otherwise. Positions are those of the page as read, before any
 * shuffle. The SQL cursor is taken from the page as read too, so how it's ordered never changes what the next page
 * is.
 */
public enum PickUpPartition {
  /**
   * Adaptive pick-up v1's: a contiguous slice of the page, the executor's rank's share. Slightly more healthy
   * throughput, as executors' preferred candidates shift less between reads. But the slice of an executor that died
   * waits at the front of the page until its peers see it gone, and failing Flows that share a slice stop its
   * executor.
   */
  CONTIGUOUS {
    @Override
    <T> int order(PickUpPeers.Position position, List<T> candidates, @Nullable Random random) {
      int size = candidates.size();
      int from = (int) ((long) position.rank() * size / position.count());
      int to = (int) (((long) position.rank() + 1) * size / position.count());
      position.order(candidates, random);
      return to - from;
    }
  },

  /**
   * The default: every {@code count}-th candidate of the page as read, from the one at the executor's rank, so
   * position % count. Each executor's preferred candidates are spread over the page. An executor that died leaves one
   * of every {@code count} waiting, not a slice at the front, and failing Flows next to each other fall to different
   * executors.
   */
  INTERLEAVED {
    @Override
    <T> int order(PickUpPeers.Position position, List<T> candidates, @Nullable Random random) {
      List<T> preferred = new ArrayList<>();
      List<T> rest = new ArrayList<>();
      for (int at = 0; at < candidates.size(); at++) {
        (at % position.count() == position.rank() ? preferred : rest).add(candidates.get(at));
      }
      // In the same order as v1's: the preferred first, then the rest, from the same random
      if (random != null) {
        Collections.shuffle(preferred, random);
        Collections.shuffle(rest, random);
      }
      candidates.clear();
      candidates.addAll(preferred);
      candidates.addAll(rest);
      return preferred.size();
    }
  };

  /** The benchmark's setting's name for it. */
  String settingName() {
    return name().toLowerCase(Locale.ROOT);
  }

  /** The partition named {@code name}, as {@code FLOWER_BENCHMARK_PARTITION} has it. */
  static PickUpPartition named(String name) {
    for (PickUpPartition partition : values()) {
      if (partition.settingName().equals(name)) {
        return partition;
      }
    }
    throw new IllegalArgumentException("contiguous or interleaved, not " + name);
  }

  /**
   * Orders {@code candidates}, a page as read, for the executor at {@code position}: its preferred ones first, then
   * the rest.
   *
   * @return how many come first as preferred; the others are fallback
   */
  abstract <T> int order(PickUpPeers.Position position, List<T> candidates, @Nullable Random random);
}
