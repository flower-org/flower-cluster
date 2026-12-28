package com.flower.cluster;

import com.flower.ephemra.NodeConfig;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import javax.annotation.Nullable;

/**
 * Advisory membership and wake-ups for adaptive pick-up. Implementations must be thread-safe and nonblocking.
 * Use a common ordering of the executors serving the same queue. A stale view affects efficiency only. Every
 * executor can still try the entire page and must acquire each Flow in the database.
 */
@FunctionalInterface
public interface PickUpPeers {
  /**
   * Restricted: ranks by Ephemra instance ID among every instance in the last voter snapshot, including this one even
   * before the first snapshot. It can't tell what an instance serves, so it counts instances of other Flow types and
   * stale ones not yet deleted, which shrinks batches and leaves segments nobody prefers. A non-voter has no snapshot
   * and counts itself alone: up to two thirds of each page, from the front, at the default offset. Use it only for
   * voting executors that all serve the same Flow types; otherwise a {@link LocalPickUpGroup} in one JVM, or a custom
   * view. Explicit acquisition groups are planned separately.
   */
  PickUpPeers EPHEMRA =
      (nodeId, members) -> {
        int rank = 0;
        int count = 1;
        for (NodeConfig member : members) {
          int order = member.nodeId().compareTo(nodeId);
          if (order < 0) {
            rank++;
          }
          if (order != 0) {
            count++;
          }
        }
        return new Position(rank, count);
      };

  /** Called with the current instance ID and the last local Ephemra snapshot, without a database query. */
  Position position(String nodeId, List<NodeConfig> members);

  /** {@link #notifyOthers}'s answer when this view delivers no hints: the default. */
  int NO_DELIVERY = -1;

  /**
   * Optionally ask other executors to pick up work. No reply or forwarding is required. By default none are asked.
   *
   * @return how many executors were asked, for observers only, zero if none was eligible; or {@link #NO_DELIVERY}
   *     if this view delivers no hints, as by default: then the executor stops calling it, and reports no hints
   */
  default int notifyOthers(String nodeId) {
    return NO_DELIVERY;
  }

  /** Zero-based rank and number of participants, including this executor. */
  record Position(int rank, int count) {
    public Position {
      if (rank < 0 || rank >= count) {
        throw new IllegalArgumentException("rank must be in [0, count)");
      }
    }

    int batchSize(int visible, int capacity, double offset) {
      return Math.min(Math.min(visible, capacity), (int) Math.ceil(visible / (count - offset)));
    }

    /** Prefer our slice, retaining the rest as fallback. The SQL cursor was captured before this reordering. */
    <T> void order(List<T> candidates, @Nullable Random random) {
      int from = (int) ((long) rank * candidates.size() / count);
      int to = (int) (((long) rank + 1) * candidates.size() / count);
      Collections.rotate(candidates.subList(0, to), to - from);
      if (random != null) {
        Collections.shuffle(candidates.subList(0, to - from), random);
        Collections.shuffle(candidates.subList(to - from, candidates.size()), random);
      }
    }
  }
}
