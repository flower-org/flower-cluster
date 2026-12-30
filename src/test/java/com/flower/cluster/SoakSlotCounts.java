package com.flower.cluster;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

/**
 * A local executor slot's counters by generation (SOAK-02): each executor {@code E} it starts is one, counting its
 * starts from 0. A stopped executor's final counts are kept until the next report takes them, so what it counted
 * after the last report isn't lost to its replacement. The current executor, its generation and its gauges change and
 * are read under one lock: a report can't give one executor's gauges another's generation.
 */
final class SoakSlotCounts<E> {
  private final AtomicLong starts = new AtomicLong();
  private long generation;
  private long base;
  private @Nullable E current;
  private final List<Map<String, Long>> finished = new ArrayList<>();

  /** An execution started, by whichever executor runs. */
  void executed() {
    starts.incrementAndGet();
  }

  /** {@code executor} starts: a generation counting from 0. */
  synchronized void started(E executor) {
    generation++;
    base = starts.get();
    current = executor;
  }

  /** The current executor stopped: its final counts, {@code fallbackAttempts} of it, for the next report. */
  synchronized void stopped(ToLongFunction<E> fallbackAttempts) {
    E stopped = current;
    if (stopped == null) {
      return;
    }
    finished.add(
        Map.of(
            "generation", generation,
            "starts", starts.get() - base,
            "fallback_attempts", fallbackAttempts.applyAsLong(stopped)));
    current = null;
  }

  /**
   * The generations for a report, oldest first: the stopped executors' final counts, then the current one's {@code
   * gauges} (given null without one) with its starts. Takes the stopped ones. {@code gauges} runs under the lock.
   */
  synchronized List<Map<String, Long>> report(Function<E, Map<String, Long>> gauges) {
    List<Map<String, Long>> generations = new ArrayList<>(finished);
    finished.clear();
    Map<String, Long> now = new HashMap<>(gauges.apply(current));
    now.put("generation", generation);
    now.put("starts", starts.get() - base);
    generations.add(Map.copyOf(now));
    return generations;
  }
}
