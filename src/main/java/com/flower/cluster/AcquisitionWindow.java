package com.flower.cluster;

import com.flower.cluster.ClusterObserver.Acquisition.Outcome;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * One pick-up round with a limit on its acquisitions: a sliding window of at most {@code limit} outstanding, over
 * every page the round reads. As one ends, the next candidate is tried; as a page runs out, the next is read. See
 * {@link ClusterExecutor.Builder#maxConcurrentAcquisitions}.
 *
 * <p>A candidate is only looked at once there's a slot for it, so what was reserved, deferred or run here meanwhile
 * is seen. An acquisition that didn't get its Flow gives its capacity back, as well as its slot: a round goes on until
 * it has acquired {@code capacity} Flows, or there are no more candidates.
 *
 * <p>Never blocks. {@link #advance} may be called from any thread, by any completion; one caller at a time does the
 * work, for the others too, in a loop rather than by recursion: acquisitions that end at once can't overflow the
 * stack.
 */
final class AcquisitionWindow<C> {
  private final int limit;
  private final int capacity;
  private final BooleanSupplier stopped;
  private final BooleanSupplier full;
  private final IntFunction<Future<Iterator<C>>> nextPage;
  private final boolean settleBeforeRead;
  private final Function<C, Future<Outcome>> acquire;

  private final Promise<Boolean> ended = Promise.promise();
  /** Calls of {@link #advance} not yet acted on: whoever takes it from zero acts, until it's zero again. */
  private final AtomicInteger calls = new AtomicInteger();
  private final AtomicInteger outstanding = new AtomicInteger();
  /** Of the capacity: acquired, maybe acquired, or being acquired. */
  private final AtomicInteger taken = new AtomicInteger();
  /** Nothing more is to be tried: this executor's lock is gone, or something failed. */
  private volatile boolean givenUp;
  @Nullable private volatile Throwable failure;
  private volatile boolean reading;
  /** Written while {@link #reading}, by the read's completion; otherwise only by the caller acting. */
  @Nullable private Iterator<C> page = Collections.emptyIterator();

  /**
   * @param capacity the most Flows to acquire
   * @param stopped whether to try no more, as the executor is shutting down, or its node was lost
   * @param full whether the executor holds all the Flows it may, whoever took the room
   * @param nextPage reads the next page of candidates, in the order to try them in; null once there are no more
   * @param acquire tries a candidate, and says how it ended; null if it's to be skipped
   */
  AcquisitionWindow(
      int limit,
      int capacity,
      BooleanSupplier stopped,
      BooleanSupplier full,
      Supplier<Future<Iterator<C>>> nextPage,
      Function<C, Future<Outcome>> acquire) {
    this(limit, capacity, stopped, full, false, remaining -> nextPage.get(), acquire);
  }

  /** An adaptive batch starts with the remaining capacity after all previous attempts have settled. */
  AcquisitionWindow(
      int limit,
      int capacity,
      BooleanSupplier stopped,
      BooleanSupplier full,
      boolean settleBeforeRead,
      IntFunction<Future<Iterator<C>>> nextPage,
      Function<C, Future<Outcome>> acquire) {
    this.settleBeforeRead = settleBeforeRead;
    this.limit = limit;
    this.capacity = capacity;
    this.stopped = stopped;
    this.full = full;
    this.nextPage = nextPage;
    this.acquire = acquire;
  }

  /**
   * Runs the round. Completes once every acquisition it started has ended: true if it stopped for lack of capacity.
   * Fails, also only then, if reading a page did.
   */
  Future<Boolean> run() {
    advance();
    return ended.future();
  }

  private void advance() {
    if (calls.getAndIncrement() != 0) {
      return;
    }
    int seen = 1;
    do {
      boolean more = true;
      while (more) {
        try {
          more = step();
        } catch (RuntimeException | Error e) {
          // Not thrown on: a round that never ended would be the last
          fail(e);
        }
      }
      seen = calls.addAndGet(-seen);
    } while (seen != 0);
  }

  /** Does the next thing there is to do; false if that's to wait for a completion, or nothing. */
  private boolean step() {
    // First: an acquisition ending later calls advance() again
    int inFlight = outstanding.get();
    if (reading) {
      return false;
    }
    if (givenUp || stopped.getAsBoolean()) {
      return end(inFlight, false);
    }
    if (inFlight >= limit) {
      return false;
    }
    if (taken.get() >= capacity || full.getAsBoolean()) {
      // One in flight may still give its capacity back
      return end(inFlight, true);
    }
    Iterator<C> candidates = page;
    if (candidates == null) {
      return end(inFlight, false);
    }
    if (candidates.hasNext()) {
      tryNext(candidates.next());
    } else {
      if (settleBeforeRead && inFlight != 0) {
        return false;
      }
      read();
    }
    return true;
  }

  private void tryNext(C candidate) {
    Future<Outcome> acquisition = acquire.apply(candidate);
    if (acquisition == null) {
      return;
    }
    taken.incrementAndGet();
    outstanding.incrementAndGet();
    acquisition.onComplete(
        done -> {
          if (done.failed()) {
            fail(done.cause());
          } else if (done.result() == Outcome.LOCK_GONE) {
            // As every other would end: the node was lost. The next round is its successor's
            givenUp = true;
          }
          // Unless it holds the Flow, or may
          if (done.succeeded() && done.result() != Outcome.ACQUIRED && done.result() != Outcome.OUTCOME_UNKNOWN) {
            taken.decrementAndGet();
          }
          outstanding.decrementAndGet();
          advance();
        });
  }

  private void read() {
    Future<Iterator<C>> next = nextPage.apply(capacity - taken.get());
    if (next == null) {
      page = null;
      return;
    }
    reading = true;
    next.onComplete(
        done -> {
          if (done.failed()) {
            fail(done.cause());
          } else {
            page = done.result();
          }
          reading = false;
          advance();
        });
  }

  /** The first failure is the round's. */
  private synchronized void fail(Throwable cause) {
    if (failure == null) {
      failure = cause;
    }
    givenUp = true;
  }

  private boolean end(int inFlight, boolean capacityFull) {
    if (inFlight == 0) {
      Throwable failed = failure;
      if (failed == null) {
        ended.tryComplete(capacityFull);
      } else {
        ended.tryFail(failed);
      }
    }
    return false;
  }
}
