package com.flower.cluster;

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/** Durations in nanoseconds: 32 buckets per power of two, so a percentile is within about 3% above its value. */
final class RawHistogram {
  private static final int BITS = 5;
  private static final int PER_POWER = 1 << BITS;
  private final AtomicLongArray buckets = new AtomicLongArray(64 * PER_POWER);
  private final LongAdder count = new LongAdder();
  private final LongAdder sum = new LongAdder();

  void record(long nanos) {
    long value = Math.max(0, nanos);
    buckets.incrementAndGet(index(value));
    count.increment();
    sum.add(value);
  }

  long count() {
    return count.sum();
  }

  double meanMillis() {
    long n = count.sum();
    return n == 0 ? 0 : sum.sum() / 1e6 / n;
  }

  /** The {@code percent} percentile, as its bucket's upper bound; 0 without values. */
  double percentileMillis(double percent) {
    long total = 0;
    for (int i = 0; i < buckets.length(); i++) {
      total += buckets.get(i);
    }
    long rank = Math.max(1, (long) Math.ceil(percent / 100 * total));
    long seen = 0;
    for (int i = 0; i < buckets.length(); i++) {
      seen += buckets.get(i);
      if (total > 0 && seen >= rank) {
        return upperBound(i) / 1e6;
      }
    }
    return 0;
  }

  static int index(long value) {
    if (value < PER_POWER) {
      return (int) value;
    }
    int shift = 63 - Long.numberOfLeadingZeros(value) - BITS;
    return (shift + 1) * PER_POWER + (int) ((value >> shift) - PER_POWER);
  }

  static long upperBound(int index) {
    if (index < PER_POWER) {
      return index;
    }
    int shift = index / PER_POWER - 1;
    return ((long) (PER_POWER + index % PER_POWER + 1) << shift) - 1;
  }
}
