package com.flower.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import javax.annotation.Nullable;

/**
 * Which of an adaptive page's candidates an executor prefers: an experiment, for the benchmark only (REL-01,
 * section 10). Not public, and not a setting: {@link #CONTIGUOUS}, adaptive pick-up v1's, is the executor's.
 *
 * <p>Either way the executor's preferred candidates come first, then the rest as fallback, each shuffled on its own
 * if there's a {@code random}, and in the order read otherwise. Positions are those of the page as read, before any
 * shuffle. The SQL cursor is taken from the page as read too, so how it's ordered never changes what the next page
 * is.
 */
enum PickUpPartition {
  /** Adaptive pick-up v1: a contiguous slice of the page, {@link PickUpPeers.Position#order}. */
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

  /** Every {@code count}-th candidate of the page as read, from the one at the executor's rank: position % count. */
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
