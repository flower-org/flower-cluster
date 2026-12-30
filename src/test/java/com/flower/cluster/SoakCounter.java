package com.flower.cluster;

/**
 * One executor slot's counter, such as its starts, as increases between reports (SOAK-02). Each generation, an
 * executor or child process the slot started, counts from 0. A new generation's count starts over, whether its first
 * report is above or below its predecessor's last, so neither ordering hides any. A report of a generation older than
 * the newest seen adds nothing: its count was taken, or it was lost with the process.
 */
final class SoakCounter {
  private long generation = -1;
  private long reported;
  private long stale;

  /** The increase since this slot's last report, given {@code generation}'s cumulative count. */
  synchronized long increase(long generation, long cumulative) {
    if (generation < this.generation) {
      stale++;
      return 0;
    }
    if (generation != this.generation) {
      this.generation = generation;
      reported = 0;
    }
    // A count can't fall within a generation; if one did, count nothing rather than a negative
    long increase = Math.max(0, cumulative - reported);
    reported = Math.max(reported, cumulative);
    return increase;
  }

  /** Reports refused as older than the newest generation: 0 unless reports arrive out of order. */
  synchronized long stale() {
    return stale;
  }
}
