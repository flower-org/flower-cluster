package com.flower.cluster;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.mysql.EphemraStoreObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.FlowWriteEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

/**
 * The benchmark's observers of one executor: every module's, counting what they're told into a window. Cheap, as an
 * application's metrics adapter would be: per event, a key, a few counters, and a histogram bucket.
 *
 * <p>Counts go to the current window, replaced by {@link #startWindow()} and {@link #endWindow()}: events before the
 * window's start, or after its end, aren't counted. One racing a replacement may land in either window, or in one
 * discarded: the benchmark replaces them while idle, before the Flows are due, and once all have finished.
 *
 * <p>Keys are {@code |}-separated, starting with the module's event: {@code tx|<operation>|<outcome>}, {@code
 * write|<kind>|<outcome>}, {@code acquisition|<outcome>}, ...; see {@link #report}. A statistic holds a count of its
 * values, their sum, minimum, maximum, and a histogram: a duration's in nanoseconds, others as counted.
 */
final class BenchmarkObservers {
  private volatile Window window = new Window();

  final TransactionObserver transactions =
      new TransactionObserver() {
        @Override
        public void onTransaction(TransactionEvent event) {
          Window w = window;
          String op = event.operation();
          w.count("tx|" + op + "|" + event.outcome());
          w.record("tx-checkout|" + op, event.checkout());
          if (event.outcome() != TransactionEvent.Outcome.NOT_STARTED) {
            w.record("tx-body|" + op, event.body());
          }
          // The commit phase: the guard's RELEASE SAVEPOINT, then the COMMIT. Zero only if the attempt never got to
          // it (a failed body, no connection); one whose release failed, a hidden rollback, has a sample, no COMMIT
          if (!event.commit().isZero()) {
            w.record("tx-commit|" + op, event.commit());
          }
          if (event.connection() != TransactionEvent.ConnectionDisposition.RETURNED) {
            w.count("tx-connection|" + op + "|" + event.connection());
          }
        }
      };

  final EphemraObserver ephemra =
      new EphemraObserver() {
        @Override
        public void onEstablishAttempt(EstablishAttempt event) {
          window.count("establish|" + event.outcome());
        }

        @Override
        public void onLost(Lost event) {
          Window w = window;
          w.count("lost|" + event.reason());
          w.record("lost-since-last-heartbeat", event.sinceLastSuccessfulHeartbeat());
        }

        @Override
        public void onHeartbeat(Heartbeat event) {
          Window w = window;
          w.count("heartbeat|" + event.decision());
          w.record("heartbeat-scheduling-delay", event.schedulingDelay());
          w.record("heartbeat-latency", event.latency());
          // Negative once the node's validity ran out before the decision: kept, and how far past it counted too
          w.record("heartbeat-validity-at-decision", event.validityAtDecision());
          if (event.validityAtDecision().isNegative()) {
            w.record("heartbeat-past-validity", event.validityAtDecision().negated());
          }
        }

        @Override
        public void onAbandonedHeartbeatCompleted(AbandonedHeartbeatCompleted event) {
          window.count(
              "abandoned-heartbeat-completed|" + (event.succeeded() ? "SUCCEEDED" : "FAILED")
                  + (event.completedAfterDeadline() ? "|AFTER_DEADLINE" : ""));
        }

        @Override
        public void onHeartbeatWithheld(HeartbeatWithheld event) {
          window.count("heartbeat-withheld");
        }

        @Override
        public void onSweepTick(SweepTick event) {
          Window w = window;
          w.count("sweep-tick|" + (event.completed() ? "COMPLETED" : "INCOMPLETE"));
          w.record("sweep-snapshot-latency", event.snapshotLatency());
          w.record("sweep-longest-stall", event.longestStall());
          w.record("sweep-deletes", event.deletes());
          w.record("sweep-marks", event.marksWritten());
        }

        @Override
        public void onMembershipChange(MembershipChange event) {
          window.count("membership|" + event.kind());
        }

        @Override
        public void onAnomaly(Anomaly anomaly) {
          window.count("anomaly|" + anomaly.type());
        }
      };

  final EphemraStoreObserver ephemraStore =
      new EphemraStoreObserver() {
        @Override
        public void onStatement(StoreStatement event) {
          Window w = window;
          String key = event.operation() + "|" + event.pool();
          w.record("statement-checkout|" + key, event.checkout());
          w.record("statement-query|" + key, event.query());
          if (!event.succeeded()) {
            w.count("statement-failed|" + key);
          }
        }
      };

  final FlowStoreObserver flowStore =
      new FlowStoreObserver() {
        @Override
        public void onWrite(FlowWriteEvent event) {
          Window w = window;
          // Before the write: the benchmark closes its window once every write is counted
          if (event.outcome() == FlowWriteEvent.Outcome.COMMITTED && event.hasTransition()) {
            w.count("write-transition");
          }
          w.count("write|" + event.kind() + "|" + event.outcome());
          w.record("write-latency|" + event.kind(), event.latency());
          w.record("write-attempts|" + event.kind(), event.attempts());
          for (Map.Entry<FlowWriteEvent.RetryReason, Integer> retry : event.retries().entrySet()) {
            w.add("write-retry|" + retry.getKey(), retry.getValue());
          }
        }
      };

  final ClusterObserver cluster =
      new ClusterObserver() {
        @Override
        public void onPickUpRound(PickUpRound event) {
          Window w = window;
          w.count(
              "round|" + (event.failure() != null ? "FAILED" : event.capacityFull() ? "CAPACITY_FULL" : "OPEN"));
          if (event.candidatesRead() > 0 || event.reserved() > 0 || !event.capacityFull()) {
            w.record("round-duration", event.duration());
          }
          if (event.requested()) {
            w.count("round-requested");
          }
          w.add("round-read", event.candidatesRead());
          w.add("round-reserved", event.reserved());
          w.add("round-acquired", event.acquired());
        }

        @Override
        public void onCandidatesRead(CandidatesRead event) {
          Window w = window;
          w.count("candidate-query|" + (event.failure() == null ? "SUCCEEDED" : "FAILED"));
          w.record("candidate-query-latency", event.latency());
          w.record("candidate-query-returned", event.candidates());
        }

        @Override
        public void onAcquisition(Acquisition event) {
          Window w = window;
          w.count("acquisition|" + event.outcome());
          w.record("acquisition-latency|" + event.outcome(), event.latency());
        }

        @Override
        public void onRelease(Release event) {
          Window w = window;
          w.count("release|" + event.reason() + "|" + event.outcome());
          w.record("release-latency", event.latency());
          for (Map.Entry<RetryReason, Integer> retry : event.retries().entrySet()) {
            w.add("release-retry|" + retry.getKey(), retry.getValue());
          }
        }

        @Override
        public void onOwnershipLost(OwnershipLost event) {
          window.count("ownership-lost|" + event.kind());
        }
      };

  /** {@code builder} reporting to these observers. */
  ClusterExecutor.Builder observing(ClusterExecutor.Builder builder) {
    return builder
        .clusterObserver(cluster)
        .ephemraObserver(ephemra)
        .ephemraStoreObserver(ephemraStore)
        .flowStoreObserver(flowStore)
        .transactionObserver(transactions);
  }

  /** Starts counting anew. */
  void startWindow() {
    window = new Window();
  }

  /** Stops counting; returns what the window counted. */
  Window endWindow() {
    Window ended = window;
    window = new Window();
    return ended;
  }

  /** The counts so far, of the current window. */
  Window current() {
    return window;
  }

  /** One window's statistics, by key. */
  static final class Window {
    private final Map<String, Stat> stats = new ConcurrentHashMap<>();

    private Stat stat(String key) {
      Stat stat = stats.get(key);
      return stat != null ? stat : stats.computeIfAbsent(key, k -> new Stat());
    }

    void count(String key) {
      stat(key).record(1);
    }

    void add(String key, long amount) {
      stat(key).record(amount);
    }

    void record(String key, long value) {
      stat(key).record(value);
    }

    void record(String key, Duration value) {
      Stat stat = stat(key);
      stat.duration = true;
      stat.record(value.toNanos());
    }

    /** The sum of {@code key}'s values: events, for a count. */
    long sum(String key) {
      Stat stat = stats.get(key);
      return stat == null ? 0 : stat.sum.sum();
    }

    /** The sum of the values of every key starting with {@code prefix}. */
    long sumOf(String prefix) {
      long sum = 0;
      for (Map.Entry<String, Stat> entry : stats.entrySet()) {
        if (entry.getKey().startsWith(prefix)) {
          sum += entry.getValue().sum.sum();
        }
      }
      return sum;
    }

    /** The statistics of {@code windows}, together. */
    static Window merged(List<Window> windows) {
      Window merged = new Window();
      for (Window window : windows) {
        for (Map.Entry<String, Stat> entry : window.stats.entrySet()) {
          merged.stat(entry.getKey()).merge(entry.getValue());
        }
      }
      return merged;
    }

    /** Sorted by key. */
    Map<String, Stat> sorted() {
      return new TreeMap<>(stats);
    }
  }

  /**
   * A statistic's values: count, sum, minimum, maximum, and a histogram of four buckets per power of two of the
   * magnitude, so a percentile is within a quarter of its value, rounded up. Negative values, e.g. a heartbeat's
   * validity once it ran out, have buckets of their own, mirroring the positive ones, below them.
   */
  static final class Stat {
    /** Buckets for magnitudes; as many again for negative values. */
    private static final int BUCKETS = 64 * 4;
    final LongAdder count = new LongAdder();
    final LongAdder sum = new LongAdder();
    final LongAccumulator min = new LongAccumulator(Math::min, Long.MAX_VALUE);
    final LongAccumulator max = new LongAccumulator(Math::max, Long.MIN_VALUE);
    /** Negative values from the most negative, at 0, to -1, at {@code BUCKETS - 1}; then zero and up. */
    private final AtomicLongArray buckets = new AtomicLongArray(2 * BUCKETS);
    /** Whether its values are durations, in nanoseconds. */
    volatile boolean duration;

    void record(long value) {
      count.increment();
      sum.add(value);
      min.accumulate(value);
      max.accumulate(value);
      buckets.incrementAndGet(index(value));
    }

    /** {@code value}'s place in the histogram, negative values first. */
    static int index(long value) {
      if (value >= 0) {
        return BUCKETS + bucket(value);
      }
      return BUCKETS - 1 - bucket(value == Long.MIN_VALUE ? Long.MAX_VALUE : -value);
    }

    /** The largest value at {@code index}. */
    static long upperBoundAt(int index) {
      if (index >= BUCKETS) {
        return upperBound(index - BUCKETS);
      }
      // A negative bucket's largest value is its smallest magnitude, negated: one more than the next bucket's bound
      int magnitude = BUCKETS - 1 - index;
      return magnitude == 0 ? 0 : -(upperBound(magnitude - 1) + 1);
    }

    void merge(Stat other) {
      duration |= other.duration;
      count.add(other.count.sum());
      sum.add(other.sum.sum());
      min.accumulate(other.min.get());
      max.accumulate(other.max.get());
      for (int i = 0; i < 2 * BUCKETS; i++) {
        buckets.addAndGet(i, other.buckets.get(i));
      }
    }

    /**
     * A magnitude's bucket. Values 0 to 3 in buckets of their own; above, from 8, four buckets for each power of two;
     * 4 to 7 unused.
     */
    static int bucket(long value) {
      if (value < 4) {
        return (int) Math.max(0, value);
      }
      int exponent = 63 - Long.numberOfLeadingZeros(value);
      int quarter = (int) ((value >> (exponent - 2)) & 3);
      return exponent * 4 + quarter;
    }

    /** The largest value {@code bucket} holds. */
    static long upperBound(int bucket) {
      if (bucket < 8) {
        return Math.min(bucket, 3);
      }
      int exponent = bucket / 4;
      int quarter = bucket % 4;
      long bound = ((4L + quarter + 1) << (exponent - 2)) - 1;
      return bound < 0 ? Long.MAX_VALUE : bound;
    }

    /** The {@code percent} percentile, as its bucket's upper bound, at most the maximum; 0 without values. */
    long percentile(double percent) {
      long total = count.sum();
      if (total == 0) {
        return 0;
      }
      long rank = Math.max(1, (long) Math.ceil(percent / 100.0 * total));
      long seen = 0;
      for (int i = 0; i < 2 * BUCKETS; i++) {
        seen += buckets.get(i);
        if (seen >= rank) {
          return Math.max(min.get(), Math.min(max.get(), upperBoundAt(i)));
        }
      }
      return max.get();
    }
  }

  // ---------------- Report ----------------

  /** The report's lines for {@code window}: every key, sorted, with its count, sum or percentiles. */
  static List<String> report(Window window) {
    List<String> lines = new ArrayList<>();
    for (Map.Entry<String, Stat> entry : window.sorted().entrySet()) {
      String key = entry.getKey();
      Stat stat = entry.getValue();
      long count = stat.count.sum();
      if (stat.duration) {
        lines.add(
            String.format(
                Locale.ROOT,
                "%s: %d, min %s, p50 %s, p90 %s, p99 %s, max %s",
                key,
                count,
                millis(stat.min.get()),
                millis(stat.percentile(50)),
                millis(stat.percentile(90)),
                millis(stat.percentile(99)),
                millis(stat.max.get())));
      } else if (stat.sum.sum() == count) {
        lines.add(String.format(Locale.ROOT, "%s: %d", key, count));
      } else {
        lines.add(
            String.format(
                Locale.ROOT,
                "%s: %d in %d events, p50 %d, p99 %d, max %d",
                key,
                stat.sum.sum(),
                count,
                stat.percentile(50),
                stat.percentile(99),
                stat.max.get()));
      }
    }
    return lines;
  }

  /** {@code window} as CSV: key, count, sum, min, p50, p90, p99, max; durations in nanoseconds. */
  static String csv(Window window) {
    StringBuilder csv = new StringBuilder("key,count,sum,min,p50,p90,p99,max\n");
    for (Map.Entry<String, Stat> entry : window.sorted().entrySet()) {
      Stat stat = entry.getValue();
      csv.append(
          String.format(
              Locale.ROOT,
              "%s,%d,%d,%d,%d,%d,%d,%d%n",
              entry.getKey(),
              stat.count.sum(),
              stat.sum.sum(),
              stat.min.get(),
              stat.percentile(50),
              stat.percentile(90),
              stat.percentile(99),
              stat.max.get()));
    }
    return csv.toString();
  }

  private static String millis(long nanos) {
    return String.format(Locale.ROOT, "%.1f ms", nanos / 1_000_000.0);
  }
}
