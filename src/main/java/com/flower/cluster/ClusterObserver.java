package com.flower.cluster;

import com.flower.persistence.mysql.HookedWrite;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Told what a {@link ClusterExecutor} does with Flows' ownership: its pick-up rounds, each acquisition and release
 * once with its final outcome, ownership lost under a running execution, and its shutdown's phases. Its stores'
 * transactions and writes, and its Ephemra node, have observers of their own; see {@link ClusterExecutor.Builder}.
 *
 * <p>Called synchronously, on whatever thread completed the work, often a Vert.x event loop or the executor's timer,
 * which waits for it: it must return quickly and never block, nor call back into the executor. An exception it
 * throws is caught and logged, at most once a minute per method, and changes nothing. Events carry FlowIds for logs:
 * never use them as metric labels.
 */
public interface ClusterObserver {
  /** One round of pick-up, ended: its acquisitions are reported apart, each once. */
  default void onPickUpRound(PickUpRound event) {}

  /** One candidate query of a pick-up round, ended: a page read, for the first time or again. */
  default void onCandidatesRead(CandidatesRead event) {}

  /** One acquisition of a Flow by pick-up, once, with its final outcome. */
  default void onAcquisition(Acquisition event) {}

  /** One release of a Flow, once, with its final outcome. */
  default void onRelease(Release event) {}

  /** A write of a Flow an execution here held was refused, as its ownership was gone: the Flow was taken away. */
  default void onOwnershipLost(OwnershipLost event) {}

  /** A phase of the executor's shutdown, ended. */
  default void onShutdownPhase(ShutdownPhase event) {}

  /**
   * Adaptive pick-up only: a peer hint sent or held back, or a round deferred for capacity, or requested as it returned.
   * Nothing about hints if the {@link PickUpPeers} doesn't deliver them.
   */
  default void onPickUpSignal(PickUpSignal event) {}

  /** Adaptive pick-up only: one batch of a round, once its acquisitions have all ended. */
  default void onPickUpBatch(PickUpBatch event) {}

  /**
   * Adaptive pick-up only: after consecutive failing batches, the executor waits before its next read (REL-01). Not
   * called for the first failing batch, which is read again at once.
   */
  default void onPickUpBackoff(PickUpBackoff event) {}

  /**
   * Adaptive pick-up only: a Flow whose acquisition failed here twice or more in a row, other than as an invalid
   * record, is skipped here for a while (per-Flow deferral). Called at each deferral: the first, and each one after a
   * deferral expired and the Flow failed again.
   */
  default void onFlowDeferred(FlowDeferral event) {}

  /** Observes nothing: the default. No event is built for it, and no clock read. */
  ClusterObserver NONE = new ClusterObserver() {};

  /**
   * One round of pick-up. A round that didn't run, as the executor's node isn't established, it's shutting down, or
   * the previous round is still running, isn't reported; one that found no capacity is, with nothing read.
   *
   * <ul>
   *   <li>{@code duration}: from the round's start until its acquisitions all ended
   *   <li>{@code requested}: a {@link ClusterExecutor#requestPickUp} was waiting when it started, one or more; false if
   *       it's only a poll's
   *   <li>{@code candidatesRead}: the candidates its pages read: due, not final, of this executor's FlowTypes, unowned.
   *       One in several pages, read again, counts in each
   *   <li>{@code reserved}: the candidates it reserved, and tried to acquire
   *   <li>{@code acquired}: those it acquired
   *   <li>{@code peakAcquiring}: the most acquisitions it had outstanding at once: never more than the executor's
   *       {@code maxConcurrentAcquisitions}, if it has one
   *   <li>{@code capacityFull}: it stopped, or never started, because the executor holds {@code maxRunning} Flows
   *   <li>{@code failure}: why reading candidates failed; null if it didn't
   * </ul>
   */
  record PickUpRound(
      Duration duration,
      boolean requested,
      int candidatesRead,
      int reserved,
      int acquired,
      int peakAcquiring,
      boolean capacityFull,
      @Nullable Throwable failure) {}

  /**
   * One query of pick-up's candidates, a page of them.
   *
   * <ul>
   *   <li>{@code kind}: first page, next cursor, same-cursor refresh, or unknown for the legacy constructor
   *   <li>{@code latency}: until its rows were here, the wait for a connection included
   *   <li>{@code candidates}: how many it returned; zero if it failed
   *   <li>{@code failure}: why it failed; null if it didn't
   * </ul>
   */
  record CandidatesRead(Kind kind, Duration latency, int candidates, @Nullable Throwable failure) {
    public enum Kind {
      FIRST,
      NEXT,
      REFRESH,
      UNKNOWN
    }

    public CandidatesRead(Duration latency, int candidates, @Nullable Throwable failure) {
      this(Kind.UNKNOWN, latency, candidates, failure);
    }
  }

  /**
   * A signal of adaptive pick-up.
   *
   * <ul>
   *   <li>{@code kind}: what happened
   *   <li>{@code peers}: for {@link Kind#HINT_SENT}, how many executors {@link PickUpPeers#notifyOthers} says it
   *       asked, zero if none was eligible; zero otherwise
   * </ul>
   */
  record PickUpSignal(Kind kind, int peers) {
    public enum Kind {
      /** A read found candidates, and peers were asked to pick up. */
      HINT_SENT,
      /** Held back: no acquisition committed here since the last hint, as on an unclaimable page. */
      HINT_SKIPPED_NO_WIN,
      /** Held back: the last hint was less than 100 ms ago. */
      HINT_SKIPPED_INTERVAL,
      /** {@link PickUpPeers#notifyOthers} threw. Pick-up went on. */
      HINT_FAILED,
      /** A round found the executor full: once capacity returns, another is requested, without a poll. */
      RESUME_PENDING,
      /**
       * Capacity returned and a round was requested for it: a request, not a round. It may share its round with
       * other requests pending, as any {@link ClusterExecutor#requestPickUp} does.
       */
      RESUME_REQUESTED
    }
  }

  /**
   * One batch of an adaptive round: the attempts after one read of candidates. Every batch has its own read.
   *
   * <ul>
   *   <li>{@code read}: the query that started it
   *   <li>{@code visible}: the candidates the query returned
   *   <li>{@code planned}: the most attempts the batch may make
   *   <li>{@code attempted}: the acquisitions it started
   *   <li>{@code acquired}: those committed; {@code attempted - acquired} were lost or failed
   * </ul>
   */
  record PickUpBatch(CandidatesRead.Kind read, int visible, int planned, int attempted, int acquired) {}

  /**
   * An adaptive executor waits before its next read, after consecutive failing batches: batches that acquired
   * nothing, with at least one acquisition {@link Acquisition.Outcome#FAILED}, {@link Acquisition.Outcome#CONFLICT}
   * or {@link Acquisition.Outcome#OUTCOME_UNKNOWN}. A batch lost only to other executors doesn't count, and a win
   * starts the count over. Requests and polls meanwhile don't shorten the wait: they're answered after it.
   *
   * <ul>
   *   <li>{@code failingBatches}: consecutive failing batches so far, two or more
   *   <li>{@code delay}: until the next read; doubling from 10 ms, at most the poll interval, and at most a second
   * </ul>
   */
  record PickUpBackoff(int failingBatches, Duration delay) {
    public PickUpBackoff {
      Objects.requireNonNull(delay, "delay");
    }
  }

  /**
   * A Flow skipped by this executor's pick-up for a while, as its acquisitions here keep failing, for a reason other than
   * an invalid record (per-Flow deferral). Other executors decide for themselves.
   *
   * <ul>
   *   <li>{@code flowId}: the Flow
   *   <li>{@code failures}: its consecutive failures here, two or more
   *   <li>{@code delay}: how long it's skipped here
   *   <li>{@code failureClass}: its last failure's class, {@code INFRASTRUCTURE} or {@code UNCLASSIFIED}
   * </ul>
   */
  record FlowDeferral(String flowId, int failures, Duration delay, Acquisition.FailureClass failureClass) {
    public FlowDeferral {
      Objects.requireNonNull(flowId, "flowId");
      Objects.requireNonNull(delay, "delay");
      Objects.requireNonNull(failureClass, "failureClass");
    }
  }

  /**
   * One acquisition of a Flow by pick-up, its first or a later one: one transaction, never retried, as a Flow not
   * acquired is left to the next round.
   *
   * <ul>
   *   <li>{@code flowId}: for logs only
   *   <li>{@code latency}: from reserving the Flow to the outcome
   *   <li>{@code failure}: why it wasn't acquired; null if it was
   *   <li>{@code failureClass}: for {@link Outcome#FAILED} only, what kind of failure it was; null otherwise
   *   <li>{@code firstCheckpoint}: its transaction wrote the Flow's {@code BEFORE_FLOW} checkpoint too (see {@link
   *       ClusterExecutor.Builder#firstCheckpointInAcquisition}), so the Flow's own save at {@code BEFORE_FLOW}
   *       isn't made. Only if {@link Outcome#ACQUIRED}, or {@link Outcome#OUTCOME_UNKNOWN}: then the checkpoint
   *       committed if the acquisition did
   * </ul>
   */
  record Acquisition(
      String flowId,
      Outcome outcome,
      Duration latency,
      @Nullable Throwable failure,
      boolean firstCheckpoint,
      @Nullable FailureClass failureClass) {
    public Acquisition {
      if ((outcome == Outcome.FAILED) != (failureClass != null)) {
        throw new IllegalArgumentException("A failure class goes with FAILED, and only with it: " + outcome);
      }
    }

    /** As before {@code failureClass} was reported: a {@link Outcome#FAILED} one is {@link FailureClass#UNCLASSIFIED}. */
    public Acquisition(
        String flowId, Outcome outcome, Duration latency, @Nullable Throwable failure, boolean firstCheckpoint) {
      this(
          flowId, outcome, latency, failure, firstCheckpoint,
          outcome == Outcome.FAILED ? FailureClass.UNCLASSIFIED : null);
    }

    /** Without a {@code BEFORE_FLOW} checkpoint: as before {@code firstCheckpoint} was reported. */
    public Acquisition(String flowId, Outcome outcome, Duration latency, @Nullable Throwable failure) {
      this(flowId, outcome, latency, failure, false);
    }

    /** What kind of failure a {@link Outcome#FAILED} acquisition was, by the type of what it failed with. */
    public enum FailureClass {
      /**
       * The database or the connection to it: a server error, a closed connection, an I/O failure. Not the Flow's
       * fault. Adaptive pick-up backs off.
       */
      INFRASTRUCTURE,
      /**
       * The Flow's stored record can't be used: {@link com.flower.persistence.mysql.InvalidFlowRecordException}, e.g.
       * an unknown checkpoint name, or a Flow that ran but has no F-Locker resource. It fails the same way at every
       * attempt until it's repaired. Adaptive pick-up doesn't try it again here for {@link
       * ClusterExecutor.Builder#unresumableBackoff}.
       */
      INVALID_RECORD,
      /** Anything else, e.g. a pool that timed out. Adaptive pick-up backs off, as for {@link #INFRASTRUCTURE}. */
      UNCLASSIFIED
    }

    public enum Outcome {
      /** Acquired, and run here, unless the executor started shutting down meanwhile: then released. */
      ACQUIRED,
      /**
       * Another executor acquired it since this round read it: it holds it, or finished it already. Which of the two
       * isn't read, to keep losing cheap.
       */
      TAKEN_BY_ANOTHER,
      /**
       * It was free, but it finished or failed since this round read it. Seen by a first acquisition: finishing deleted
       * its resource, so its key was free again.
       */
      NOT_RUNNING,
      /**
       * This executor's lock is gone: its node was lost, and cleaned up. Found by claiming a Flow that's free; a claim
       * lost as well is {@link #TAKEN_BY_ANOTHER}.
       */
      LOCK_GONE,
      /** Rolled back by a conflict: a deadlock or Galera certification conflict, or a rollback unreported. */
      CONFLICT,
      /** Its commit wasn't acknowledged: maybe acquired. Its tentative token is released. */
      OUTCOME_UNKNOWN,
      /** Failed otherwise, e.g. no connection, or an unexpected database error: see {@link FailureClass}. */
      FAILED
    }
  }

  /**
   * One release of a Flow this executor held, or may hold: one transaction fencing its token and unlocking it,
   * retried until it's settled or its attempts run out. Never fails: a release given up is left to the sweep.
   *
   * <ul>
   *   <li>{@code flowId}: for logs only
   *   <li>{@code attempts}: its transaction attempts
   *   <li>{@code retries}: the attempts that failed and were retried, by reason; empty if none were
   *   <li>{@code latency}: from its first attempt to the outcome, backoffs included
   *   <li>{@code failure}: the last attempt's failure if it was given up; null otherwise
   * </ul>
   */
  record Release(
      String flowId,
      Reason reason,
      Outcome outcome,
      int attempts,
      Map<RetryReason, Integer> retries,
      Duration latency,
      @Nullable Throwable failure) {
    public Release {
      Objects.requireNonNull(flowId, "flowId");
      Objects.requireNonNull(reason, "reason");
      Objects.requireNonNull(outcome, "outcome");
      Objects.requireNonNull(latency, "latency");
      retries = retries.isEmpty() ? Map.of() : Collections.unmodifiableMap(new EnumMap<>(retries));
    }

    /** The retries for {@code reason}: zero if none. */
    public int retriesFor(RetryReason reason) {
      return retries.getOrDefault(reason, 0);
    }

    /** Why the Flow is released. */
    public enum Reason {
      /** Its execution ended without finishing it, e.g. its save failed. */
      EXECUTION_ENDED,
      /** It was acquired, but running it here failed unexpectedly. */
      RESUME_FAILED,
      /** The executor is shutting down: its executions don't go on. */
      SHUTDOWN,
      /** The sweep found it held by this executor's lock, without an execution. */
      SWEEP,
      /** An acquisition's commit wasn't acknowledged: its tentative token is released. */
      UNKNOWN_OUTCOME_RECOVERY
    }

    /** How a release ended. */
    public enum Outcome {
      /** Unlocked. */
      RELEASED,
      /** The token no longer held: released, taken again or finished since, or never committed. Nothing done. */
      NOTHING_TO_RELEASE,
      /** Its attempts ran out, or the executor stopped retrying as it shut down: left to the sweep, or the node's. */
      GAVE_UP
    }
  }

  /**
   * Why a release's attempt failed, and was retried. Only what the client can establish: MySQL error 1213 alone
   * doesn't tell an InnoDB deadlock from a Galera certification conflict.
   */
  enum RetryReason {
    /** MySQL error 1213: an InnoDB deadlock, or on Galera a certification conflict. */
    DEADLOCK_OR_CERTIFICATION,
    /** MariaDB error 1020, with {@code innodb_snapshot_isolation}: a row changed since the snapshot. */
    SNAPSHOT_CONFLICT,
    /** Rolled back without the database reporting it: a savepoint gone. */
    HIDDEN_ROLLBACK,
    /** Its commit wasn't acknowledged: retried with the same token, a no-op if the first committed. */
    OUTCOME_UNKNOWN,
    /** Failed otherwise, e.g. no connection. */
    FAILED
  }

  /**
   * A write of a Flow an execution here held, refused by the store's hook as its ownership was gone: it was released
   * since, e.g. by the sweep, a shutdown or the voters' cleanup of a lost node, and maybe acquired by another
   * executor. The execution ends; the Flow goes on from its last checkpoint wherever it's picked up.
   *
   * <ul>
   *   <li>{@code flowId}: for logs only
   *   <li>{@code kind}: the write refused: {@code UPDATE}, or {@code FINAL}
   *   <li>{@code failure}: the refusal, as the write failed with it
   * </ul>
   */
  record OwnershipLost(String flowId, HookedWrite.Kind kind, Throwable failure) {}

  /**
   * A phase of the shutdown, ended, in this order; a phase interrupted reports nothing.
   *
   * <ul>
   *   <li>{@code completed}: whether it completed within its bound: the scheduler terminated within the drain
   *       timeout; every reservation settled within it; the node closed, successfully, within the close timeout
   *       (twice the drain timeout) from the start of its close. A close reported later, after a {@code shutdown()}
   *       future timed out, isn't completed, even though it succeeded: its {@code failure} is null
   *   <li>{@code unsettledReservations}: the reservations left when it ended
   *   <li>{@code sinceShutdown}: from the first {@code shutdown()} to the end of the phase
   *   <li>{@code failure}: why the node's close failed; null otherwise
   * </ul>
   */
  record ShutdownPhase(
      Phase phase,
      boolean completed,
      int unsettledReservations,
      Duration sinceShutdown,
      @Nullable Throwable failure) {
    public enum Phase {
      /** The Flows' scheduler stopped: no execution starts a write after it, if it terminated. */
      SCHEDULER_STOPPED,
      /** The reservations drained: acquisitions settled, and the Flows of executions here released. */
      DRAINED,
      /** The executor's Ephemra node closed: its loss hook released whatever was left. */
      NODE_CLOSED
    }
  }
}
