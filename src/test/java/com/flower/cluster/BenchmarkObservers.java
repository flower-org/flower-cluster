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
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import javax.annotation.Nullable;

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
  /** The most timeline rows a window keeps; more are counted as {@code timeline-dropped}. */
  static final int TIMELINE_LIMIT = 200_000;

  /** The executor observed, for the timeline's rows. */
  private final String executor;
  private volatile Window window = new Window();
  /** Told of each acquisition won, by FlowId, as its event arrives: the executor-death benchmark times claims by it. */
  @Nullable volatile Consumer<String> onAcquired;

  BenchmarkObservers() {
    this("");
  }

  BenchmarkObservers(String executor) {
    this.executor = executor;
  }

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
          long at = System.nanoTime();
          Window w = window;
          w.count("establish|" + event.outcome());
          w.add(
              new TimelineRow(executor, at, TimelineRow.Kind.ESTABLISH, event.nodeId(), event.outcome().toString(),
                  NA, NA, NA, event.latency().toNanos(), NA, NA, NA, failure(event.failure())));
        }

        @Override
        public void onLost(Lost event) {
          long at = System.nanoTime();
          Window w = window;
          w.count("lost|" + event.reason());
          w.record("lost-since-last-heartbeat", event.sinceLastSuccessfulHeartbeat());
          w.add(
              new TimelineRow(executor, at, TimelineRow.Kind.LOST, event.nodeId(), event.reason().toString(),
                  NA, NA, NA, NA, NA, NA, event.sinceLastSuccessfulHeartbeat().toNanos(), null));
        }

        @Override
        public void onHeartbeat(Heartbeat event) {
          long at = System.nanoTime();
          Window w = window;
          w.add(
              new TimelineRow(executor, at, TimelineRow.Kind.HEARTBEAT, event.nodeId(), event.decision().toString(),
                  event.schedulingDelay().toNanos(), event.validityAtSend().toNanos(),
                  event.validityAtDecision().toNanos(), event.latency().toNanos(), NA, NA, NA,
                  failure(event.failure())));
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
          long at = System.nanoTime();
          Window w = window;
          w.add(
              new TimelineRow(executor, at, TimelineRow.Kind.ABANDONED_COMPLETED, event.nodeId(),
                  (event.succeeded() ? "SUCCEEDED" : "FAILED") + (event.completedAfterDeadline() ? "|AFTER_DEADLINE" : ""),
                  NA, NA, NA, NA, NA, NA, event.sinceSent().toNanos(), failure(event.failure()),
                  event.matched() + (event.renewed() ? "|RENEWED" : "")));
          w.count(
              "abandoned-heartbeat-completed|" + (event.succeeded() ? "SUCCEEDED" : "FAILED")
                  + (event.completedAfterDeadline() ? "|AFTER_DEADLINE" : ""));
          // Whether it updated the node's row: one that ran may have matched none
          w.count(
              "abandoned-heartbeat-matched|" + event.matched()
                  + (event.completedAfterDeadline() ? "|AFTER_DEADLINE" : ""));
          // Whether that renewed the instance: one too late, or for a lost instance, doesn't
          if (event.renewed()) {
            w.count("abandoned-heartbeat-renewed");
          }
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
          long at = System.nanoTime();
          Window w = window;
          w.add(
              new TimelineRow(executor, at, TimelineRow.Kind.STATEMENT, null,
                  event.operation() + "|" + event.pool() + (event.succeeded() ? "" : "|FAILED"),
                  NA, NA, NA, NA, event.checkout().toNanos(), event.query().toNanos(), NA, failure(event.failure())));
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
          } else if (event.outcome() == FlowWriteEvent.Outcome.OUTCOME_UNKNOWN && event.hasTransition()) {
            // It may have committed: the soak's Transition count allows for it
            w.count("write-transition-unknown");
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
          w.record("candidate-page-latency|" + event.kind(), event.latency());
          w.record("candidate-page-returned|" + event.kind(), event.candidates());
          if (event.failure() == null && event.candidates() == 0) {
            w.count("candidate-page-empty|" + event.kind());
          }
        }

        @Override
        public void onPickUpSignal(PickUpSignal event) {
          Window w = window;
          w.count("pickup-signal|" + event.kind());
          if (event.kind() == PickUpSignal.Kind.HINT_SENT) {
            // Each a requestPickUp() of one peer
            w.add("pickup-hint-recipients", event.peers());
          }
        }

        @Override
        public void onPickUpBackoff(PickUpBackoff event) {
          // REL-01 A: each wait before a read, and their total
          Window w = window;
          w.count("pickup-backoff");
          w.add("pickup-backoff-millis", event.delay().toMillis());
        }

        @Override
        public void onFlowDeferred(FlowDeferral event) {
          // Per-Flow deferral: each Flow deferred, the first time and again after one expired
          window.count("flow-deferral");
        }

        @Override
        public void onPickUpBatch(PickUpBatch event) {
          Window w = window;
          String source = event.read().toString();
          w.count("pickup-batch|" + source + "|" + (event.acquired() > 0 ? "WON" : "NONE"));
          w.add("pickup-batch-attempted|" + source, event.attempted());
          w.add("pickup-batch-acquired|" + source, event.acquired());
          w.add("pickup-batch-lost|" + source, event.attempted() - event.acquired());
        }

        @Override
        public void onAcquisition(Acquisition event) {
          Window w = window;
          w.count("acquisition|" + event.outcome());
          w.record("acquisition-latency|" + event.outcome(), event.latency());
          if (event.outcome() == Acquisition.Outcome.ACQUIRED) {
            w.firstAcquired.compareAndSet(NA, System.nanoTime());
            Consumer<String> acquired = onAcquired;
            if (acquired != null) {
              acquired.accept(event.flowId());
            }
          }
          if (event.failureClass() != null) {
            // REL-01: FAILED, by class
            w.count("acquisition-failure|" + event.failureClass());
          }
          if (event.firstCheckpoint()) {
            // A checkpoint, written by the acquisition: FIX-12C
            w.count("acquisition-first-checkpoint|" + event.outcome());
          }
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

  /** Not applicable: a timeline row's field its kind doesn't have. */
  static final long NA = Long.MIN_VALUE;

  private static @Nullable String failure(@Nullable Throwable failure) {
    return failure == null ? null : failure.getClass().getSimpleName();
  }

  /**
   * One event of the heartbeat path, as it was told, for the timeline: when the callback ran, on the monotonic clock,
   * which is when the event happened, Ephemra and the store calling observers synchronously; and the event's own
   * durations, in nanoseconds, {@link #NA} where its kind has none.
   *
   * <ul>
   *   <li>{@code HEARTBEAT}: a heartbeat attempt's decision; {@code outcome} the decision
   *   <li>{@code ABANDONED_COMPLETED}: an abandoned attempt's operation ending; {@code since} from its send
   *   <li>{@code STATEMENT}: one of the Ephemra store's statements, of any attempt, the abandoned ones' included
   *   <li>{@code LOST}: the node's instance lost; {@code since} from the last successful send
   *   <li>{@code ESTABLISH}: an attempt to establish an instance; {@code latency} its insert's
   * </ul>
   */
  record TimelineRow(
      String executor,
      long atNanos,
      Kind kind,
      @Nullable String nodeId,
      String outcome,
      long schedulingDelay,
      long validityAtSend,
      long validityAtDecision,
      long latency,
      long checkout,
      long query,
      long since,
      @Nullable String failure,
      @Nullable String matched) {
    /** Without {@code matched}: for every kind but an abandoned operation's completion. */
    TimelineRow(
        String executor,
        long atNanos,
        Kind kind,
        @Nullable String nodeId,
        String outcome,
        long schedulingDelay,
        long validityAtSend,
        long validityAtDecision,
        long latency,
        long checkout,
        long query,
        long since,
        @Nullable String failure) {
      this(executor, atNanos, kind, nodeId, outcome, schedulingDelay, validityAtSend, validityAtDecision, latency,
          checkout, query, since, failure, null);
    }

    enum Kind {
      HEARTBEAT,
      ABANDONED_COMPLETED,
      STATEMENT,
      LOST,
      ESTABLISH
    }

    /**
     * When it started, derived: a heartbeat's send, from the decision less the validity it used; a statement's
     * request, less its checkout and query; an abandoned operation's send; a loss's last successful send; an insert's
     * send, approximately, as the decision may follow its completion. {@link #NA} for none.
     */
    long startNanos() {
      return switch (kind) {
        case HEARTBEAT -> atNanos - (validityAtSend - validityAtDecision);
        case STATEMENT -> atNanos - checkout - query;
        case ABANDONED_COMPLETED, LOST -> atNanos - since;
        case ESTABLISH -> latency == NA ? NA : atNanos - latency;
      };
    }

    /**
     * A heartbeat's time from completing to being decided: callbacks and the Flow's scheduling. Only for one that
     * completed before its decision; {@link #NA} otherwise.
     */
    long decisionLag() {
      if (kind != Kind.HEARTBEAT || outcome.equals("ABANDONED") || outcome.equals("CLOSED")) {
        return NA;
      }
      return validityAtSend - validityAtDecision - latency;
    }
  }

  /** One window's statistics, by key. */
  static final class Window {
    private final Map<String, Stat> stats = new ConcurrentHashMap<>();
    /** When the window's first ACQUIRED acquisition was told, on the monotonic clock; {@link #NA} for none yet. */
    final AtomicLong firstAcquired = new AtomicLong(NA);
    /** The heartbeat path's events, unordered; appended without blocking. */
    private final ConcurrentLinkedQueue<TimelineRow> timeline = new ConcurrentLinkedQueue<>();
    private final AtomicInteger timelineRows = new AtomicInteger();

    /** Keeps {@code row}, unless the window has {@link #TIMELINE_LIMIT} already. */
    void add(TimelineRow row) {
      if (timelineRows.incrementAndGet() <= TIMELINE_LIMIT) {
        timeline.add(row);
      } else {
        count("timeline-dropped");
      }
    }

    /** The timeline's rows, by time. */
    List<TimelineRow> timeline() {
      List<TimelineRow> rows = new ArrayList<>(timeline);
      rows.sort(Comparator.comparingLong(TimelineRow::atNanos));
      return rows;
    }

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
        merged.timeline.addAll(window.timeline);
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

  /**
   * Where the timeline's monotonic clock is on the wall clock: read together, once, at the window's start. External
   * samples, e.g. a member's {@code wsrep_*} counters, are on the wall clock.
   */
  record TimeAnchor(long nanos, long epochMillis) {
    static TimeAnchor now() {
      long before = System.nanoTime();
      long epochMillis = System.currentTimeMillis();
      long after = System.nanoTime();
      return new TimeAnchor(before + (after - before) / 2, epochMillis);
    }

    /** {@code nanos}, on the monotonic clock, as epoch milliseconds: to the wall clock's millisecond. */
    double epochMillisOf(long monotonicNanos) {
      return epochMillis + (monotonicNanos - nanos) / 1_000_000.0;
    }
  }

  /**
   * The timeline as CSV, one row per event by time: {@code at_ms} in milliseconds since {@code anchor}, on the
   * monotonic clock, and {@code at_epoch_ms} the same on the wall clock, to line up with external samples. An event's
   * time is when its callback ran: Ephemra and the store call observers synchronously, on the thread that decided or
   * completed it. {@code start_ms} is when its operation started, derived (see {@link TimelineRow#startNanos}).
   *
   * <p>Matching a statement to its heartbeat attempt by {@code start_ms} is approximate: within one executor, take the
   * attempt sent closest before the statement's start, not the next by order, as an abandoned attempt's statement can
   * end after the next attempt's. The two starts differ by the hand-off from the Flow to the pool, and by callback
   * overhead: a few milliseconds, more on a busy host. Empty where the kind has no such field.
   */
  static String timelineCsv(Window window, TimeAnchor anchor) {
    StringBuilder csv =
        new StringBuilder(
            "executor,event,node,outcome,at_ms,at_epoch_ms,start_ms,scheduling_delay_ms,validity_at_send_ms,"
                + "validity_at_decision_ms,latency_ms,decision_lag_ms,checkout_ms,query_ms,since_ms,failure,matched\n");
    long originNanos = anchor.nanos();
    for (TimelineRow row : window.timeline()) {
      csv.append(row.executor())
          .append(',').append(row.kind())
          .append(',').append(row.nodeId() == null ? "" : row.nodeId())
          .append(',').append(row.outcome())
          .append(',').append(at(row.atNanos(), originNanos))
          .append(',').append(String.format(Locale.ROOT, "%.3f", anchor.epochMillisOf(row.atNanos())))
          .append(',').append(at(row.startNanos(), originNanos))
          .append(',').append(ms(row.schedulingDelay()))
          .append(',').append(ms(row.validityAtSend()))
          .append(',').append(ms(row.validityAtDecision()))
          .append(',').append(ms(row.latency()))
          .append(',').append(ms(row.decisionLag()))
          .append(',').append(ms(row.checkout()))
          .append(',').append(ms(row.query()))
          .append(',').append(ms(row.since()))
          .append(',').append(row.failure() == null ? "" : row.failure())
          .append(',').append(row.matched() == null ? "" : row.matched())
          .append('\n');
    }
    return csv.toString();
  }

  private static String at(long nanos, long originNanos) {
    return nanos == NA ? "" : ms(nanos - originNanos);
  }

  /** Milliseconds, to the microsecond; empty for {@link #NA}. */
  private static String ms(long nanos) {
    return nanos == NA ? "" : String.format(Locale.ROOT, "%.3f", nanos / 1_000_000.0);
  }

  private static String millis(long nanos) {
    return String.format(Locale.ROOT, "%.1f ms", nanos / 1_000_000.0);
  }
}
