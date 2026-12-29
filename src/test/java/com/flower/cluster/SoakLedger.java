package com.flower.cluster;

import java.util.BitSet;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.function.LongConsumer;
import javax.annotation.Nullable;

/**
 * The soak's correctness evidence (SOAK-01), kept in bounded memory: an entry per outstanding Flow, removed at its
 * completion, and one bit per Flow ever submitted, set at completion, so duplicates and late steps are recognised after
 * the entry, and the Flow's row, are gone. At 300 Flows/s for eight hours the bits take about 1 MB.
 *
 * <p>Ids are the soak's own, from 0 in submission order. Times are {@code System.nanoTime()} on the coordinator's
 * clock, also for steps the child process reports, as they arrive.
 */
final class SoakLedger {
  /** What a Flow is for. */
  enum Kind {
    /** Continuous workload: must complete. */
    HEALTHY,
    /** A fault's target: due first, fails while its fault lasts, then must complete. */
    TARGET,
    /** An invalid record: must never run, nor complete; removed by the soak. */
    INVALID
  }

  /** An outstanding Flow. Mutated only under its own lock. */
  static final class Entry {
    final Kind kind;
    final long dueNanos;
    long firstStepNanos;
    final byte[] runs = new byte[3];

    Entry(Kind kind, long dueNanos) {
      this.kind = kind;
      this.dueNanos = dueNanos;
    }
  }

  /** What a completion was. */
  enum Completion {
    /** Its first, of an outstanding Flow. */
    FIRST,
    /** Another, of a Flow already completed: a correctness failure. */
    DUPLICATE,
    /** Of an invalid record, or an id never submitted: a correctness failure. */
    UNEXPECTED,
    /**
     * The final save's event of a Flow completed already by its record ({@link #reconciled}): the event arrived after
     * the record was read. Its first, not another.
     */
    CONFIRMED,
    /** The record of a Flow its final save's event completed already: nothing new, nothing counted. */
    ALREADY_COMPLETED
  }

  private final Map<Long, Entry> outstanding = new ConcurrentHashMap<>();
  private final BitSet completed = new BitSet();
  private final BitSet invalid = new BitSet();
  /** Flows completed by their record whose final save's event hasn't arrived: it may still. Guarded by completed. */
  private final BitSet reconciledUnconfirmed = new BitSet();
  final AtomicLong reconciledCompletions = new AtomicLong();
  final AtomicLong confirmedLate = new AtomicLong();

  final AtomicLong submitted = new AtomicLong();
  final AtomicLong submittedHealthy = new AtomicLong();
  final AtomicLong submittedTargets = new AtomicLong();
  final AtomicLong submittedInvalid = new AtomicLong();
  final AtomicLong completions = new AtomicLong();
  final AtomicLong duplicates = new AtomicLong();
  final AtomicLong unexpected = new AtomicLong();
  /** Step runs after a step's first, of an outstanding Flow. */
  final AtomicLong replays = new AtomicLong();
  /** Step runs of a Flow already completed: a stale execution, fenced at its next save. */
  final AtomicLong lateSteps = new AtomicLong();
  /** Step runs of invalid records: a correctness failure. */
  final AtomicLong invalidSteps = new AtomicLong();
  /** Step runs of ids never submitted, or removed. */
  final AtomicLong unknownSteps = new AtomicLong();
  final AtomicLong removedInvalid = new AtomicLong();
  final LongAccumulator peakOutstanding = new LongAccumulator(Math::max, 0);

  /** Records the Flow {@code id}, submitted to be due at {@code dueNanos}. */
  void submitted(long id, Kind kind, long dueNanos) {
    if (kind == Kind.INVALID) {
      synchronized (invalid) {
        invalid.set(Math.toIntExact(id));
      }
    }
    outstanding.put(id, new Entry(kind, dueNanos));
    submitted.incrementAndGet();
    (kind == Kind.HEALTHY ? submittedHealthy : kind == Kind.TARGET ? submittedTargets : submittedInvalid)
        .incrementAndGet();
    peakOutstanding.accumulate(outstanding.size());
  }

  /**
   * A run of step {@code step} (0 to 2) of the Flow {@code id}. Calls {@code firstStepLatency} with the time from due
   * to its first step's first run; returns whether this run was a replay.
   */
  boolean step(long id, int step, long nanos, @Nullable LongConsumer firstStepLatency) {
    Entry entry = outstanding.get(id);
    if (entry == null) {
      if (isCompleted(id)) {
        lateSteps.incrementAndGet();
      } else if (isInvalid(id)) {
        invalidSteps.incrementAndGet();
      } else {
        unknownSteps.incrementAndGet();
      }
      return true;
    }
    if (entry.kind == Kind.INVALID) {
      invalidSteps.incrementAndGet();
      return true;
    }
    boolean replay;
    long latency = -1;
    synchronized (entry) {
      replay = entry.runs[step] > 0;
      if (entry.runs[step] < Byte.MAX_VALUE) {
        entry.runs[step]++;
      }
      if (step == 0 && entry.firstStepNanos == 0) {
        entry.firstStepNanos = nanos;
        latency = nanos - entry.dueNanos;
      }
    }
    if (replay) {
      replays.incrementAndGet();
    }
    if (latency >= 0 && firstStepLatency != null) {
      firstStepLatency.accept(latency);
    }
    return replay;
  }

  /**
   * The Flow {@code id}'s final save committed, at {@code nanos}. Calls {@code finishLatency} with the time from due
   * for its first completion.
   */
  Completion completed(long id, long nanos, @Nullable LongConsumer finishLatency) {
    return complete(id, nanos, finishLatency, false);
  }

  /**
   * Completes an outstanding Flow by its record, found FINISHED, when its final save's event hasn't arrived: lost, e.g.
   * to an unknown outcome or a killed child, or still on its way. If it arrives after all, it's {@link
   * Completion#CONFIRMED}, not a duplicate. FIRST if this completed it; {@link Completion#ALREADY_COMPLETED}, and
   * nothing counted, if its event came first.
   */
  Completion reconciled(long id, long nanos) {
    return complete(id, nanos, null, true);
  }

  /** Both completions, each decided wholly under one lock: an event and a record racing are never a duplicate. */
  private Completion complete(long id, long nanos, @Nullable LongConsumer finishLatency, boolean byRecord) {
    Entry entry;
    synchronized (completed) {
      entry = outstanding.get(id);
      if (id >= 0 && id <= Integer.MAX_VALUE && completed.get((int) id)) {
        if (byRecord) {
          // Its record, read after its event: nothing new
          return Completion.ALREADY_COMPLETED;
        }
        if (reconciledUnconfirmed.get((int) id)) {
          reconciledUnconfirmed.clear((int) id);
          confirmedLate.incrementAndGet();
          return Completion.CONFIRMED;
        }
        duplicates.incrementAndGet();
        return Completion.DUPLICATE;
      }
      if (entry == null || entry.kind == Kind.INVALID) {
        unexpected.incrementAndGet();
        return Completion.UNEXPECTED;
      }
      completed.set(Math.toIntExact(id));
      outstanding.remove(id, entry);
      completions.incrementAndGet();
      if (byRecord) {
        reconciledUnconfirmed.set(Math.toIntExact(id));
        reconciledCompletions.incrementAndGet();
      }
    }
    if (finishLatency != null) {
      finishLatency.accept(nanos - entry.dueNanos);
    }
    return Completion.FIRST;
  }

  /** A submission known to have failed: nothing was stored, so the Flow isn't outstanding. */
  void abandoned(long id) {
    Entry entry = outstanding.remove(id);
    if (entry != null) {
      submitted.decrementAndGet();
      (entry.kind == Kind.HEALTHY ? submittedHealthy : entry.kind == Kind.TARGET ? submittedTargets : submittedInvalid)
          .decrementAndGet();
    }
  }

  /** An invalid record removed by the soak: no longer outstanding. Its bit stays, so a late run is still recognised. */
  void removedInvalid(long id) {
    Entry entry = outstanding.get(id);
    if (entry != null && entry.kind == Kind.INVALID && outstanding.remove(id, entry)) {
      removedInvalid.incrementAndGet();
    }
  }

  boolean isCompleted(long id) {
    synchronized (completed) {
      return completed.get(Math.toIntExact(id));
    }
  }

  /** Whether the Flow {@code id} completed, or one of its steps ran: then it was stored. */
  boolean hasRun(long id) {
    Entry entry;
    // Under completion's lock: a completion sets the bit and removes the entry together, so never neither
    synchronized (completed) {
      if (completed.get(Math.toIntExact(id))) {
        return true;
      }
      entry = outstanding.get(id);
    }
    if (entry == null) {
      return false;
    }
    synchronized (entry) {
      return entry.runs[0] > 0 || entry.runs[1] > 0 || entry.runs[2] > 0;
    }
  }

  boolean isInvalid(long id) {
    synchronized (invalid) {
      return invalid.get(Math.toIntExact(id));
    }
  }

  /** Outstanding Flows of {@code kind}; null for all. */
  long outstanding(@Nullable Kind kind) {
    if (kind == null) {
      return outstanding.size();
    }
    long n = 0;
    for (Entry entry : outstanding.values()) {
      if (entry.kind == kind) {
        n++;
      }
    }
    return n;
  }

  /** The earliest due time of an outstanding Flow that must complete; {@link Long#MAX_VALUE} if there's none. */
  long oldestDue() {
    long oldest = Long.MAX_VALUE;
    for (Entry entry : outstanding.values()) {
      if (entry.kind != Kind.INVALID && entry.dueNanos < oldest) {
        oldest = entry.dueNanos;
      }
    }
    return oldest;
  }

  /** Up to {@code limit} outstanding Flows, described, for diagnostics. */
  java.util.List<String> sample(int limit, long nowNanos) {
    java.util.List<String> lines = new java.util.ArrayList<>();
    for (Map.Entry<Long, Entry> e : outstanding.entrySet()) {
      if (lines.size() >= limit) {
        break;
      }
      Entry entry = e.getValue();
      synchronized (entry) {
        lines.add(
            e.getKey() + " " + entry.kind + " due " + (nowNanos - entry.dueNanos) / 1_000_000 + " ms ago, runs "
                + entry.runs[0] + "/" + entry.runs[1] + "/" + entry.runs[2]);
      }
    }
    return lines;
  }

  /** The outstanding Flows of {@code kind}'s ids, at most {@code limit}. */
  java.util.List<Long> outstandingIds(Kind kind, int limit) {
    java.util.List<Long> ids = new java.util.ArrayList<>();
    for (Map.Entry<Long, Entry> e : outstanding.entrySet()) {
      if (ids.size() >= limit) {
        break;
      }
      if (e.getValue().kind == kind) {
        ids.add(e.getKey());
      }
    }
    return ids;
  }

  /** Whether every listed Flow completed. */
  boolean allCompleted(long[] ids) {
    for (long id : ids) {
      if (!isCompleted(id)) {
        return false;
      }
    }
    return true;
  }
}
