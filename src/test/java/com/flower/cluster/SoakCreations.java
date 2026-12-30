package com.flower.cluster;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * The soak's creations (SOAK-01), each a chain of attempts with the same FlowId: after any failure, whether the record
 * exists decides. A Flow whose record exists was created, e.g. by an attempt whose outcome was unknown, whose retry
 * then failed on the duplicate key; one whose record doesn't is created again. It's abandoned only after {@link
 * #ATTEMPTS} attempts, each known not to have stored it.
 *
 * <p>"No record" means "never stored" only while nothing deletes records. The soak's purge does, so a chain is
 * <em>pending</em> from its first attempt until it ends, its delayed existence checks included, and the purge skips
 * pending Flows' records ({@link #isPending}). Should a record be gone all the same, the ledger decides: a Flow it has
 * seen run, or complete, was stored, and isn't created again ({@link #recreationsPrevented}). In Galera's overnight
 * soak, Flow 614282 most likely ran twice this way: its check, delayed by minutes, found its record purged.
 */
final class SoakCreations {
  static final int ATTEMPTS = 120;
  static final long CHECK_DELAY_MILLIS = 500;

  /**
   * One attempt, {@code attempt} from 0: completes once the Flow is stored, fails if it wasn't, or it's unknown
   * whether it was.
   */
  interface Attempt {
    CompletableFuture<?> create(long id, Instant dueAt, int attempt);
  }

  /** Whether the Flow {@code id}'s record exists; throws if the database didn't answer. */
  interface Exists {
    boolean exists(long id) throws Exception;
  }

  /** Runs {@code task} after {@code millis}. */
  interface Delay {
    void after(long millis, Runnable task);
  }

  interface Events {
    void event(String kind, String detail);
  }

  private final Attempt attempt;
  private final Exists exists;
  private final Delay delay;
  private final SoakLedger ledger;
  private final BooleanSupplier stopped;
  private final Events events;
  private final Set<Long> pending = ConcurrentHashMap.newKeySet();

  /** Failed attempts. */
  final AtomicLong retries = new AtomicLong();
  /** Chains abandoned: every attempt known not to have stored the Flow. */
  final AtomicLong failures = new AtomicLong();
  /** Checks that found no record of a Flow the ledger had seen run or complete: a record deleted while pending. */
  final AtomicLong recreationsPrevented = new AtomicLong();

  SoakCreations(
      Attempt attempt, Exists exists, Delay delay, SoakLedger ledger, BooleanSupplier stopped, Events events) {
    this.attempt = attempt;
    this.exists = exists;
    this.delay = delay;
    this.ledger = ledger;
    this.stopped = stopped;
    this.events = events;
  }

  /** Creates the Flow {@code id}, due at {@code dueAt}: completes once it's stored, fails once it's abandoned. */
  CompletableFuture<Void> create(long id, Instant dueAt) {
    pending.add(id);
    CompletableFuture<Void> done = new CompletableFuture<>();
    // Registered first: however the chain ends, even at once
    CompletableFuture<Void> unused = done.whenComplete((v, e) -> pending.remove(id));
    attempt(id, dueAt, 0, done);
    return done;
  }

  /** Whether the Flow {@code id}'s creation hasn't ended: its record mustn't be deleted. */
  boolean isPending(long id) {
    return pending.contains(id);
  }

  int pending() {
    return pending.size();
  }

  private void attempt(long id, Instant dueAt, int attempt, CompletableFuture<Void> done) {
    CompletableFuture<?> created;
    try {
      created = this.attempt.create(id, dueAt, attempt);
    } catch (RuntimeException e) {
      created = CompletableFuture.failedFuture(e);
    }
    CompletableFuture<?> unused =
        created.whenComplete(
            (v, failure) -> {
              if (failure == null) {
                done.complete(null);
              } else {
                retries.incrementAndGet();
                check(id, dueAt, attempt, failure, done);
              }
            });
  }

  /** After a failed attempt: whether the record exists decides, once the database answers. */
  private void check(long id, Instant dueAt, int attempt, Throwable failure, CompletableFuture<Void> done) {
    delay.after(
        CHECK_DELAY_MILLIS,
        () -> {
          boolean found;
          try {
            found = exists.exists(id);
          } catch (Exception e) {
            // Not known yet: ask again
            check(id, dueAt, attempt, failure, done);
            return;
          }
          if (found) {
            done.complete(null);
          } else if (ledger.hasRun(id)) {
            // Stored once: its record was deleted. Creating it again would run it again
            recreationsPrevented.incrementAndGet();
            events.event(
                "recreation-prevented",
                "flow " + id + " (" + SoakFlow.flowId(id).id() + ") after attempt " + (attempt + 1)
                    + ": no record, but the ledger has seen it " + (ledger.isCompleted(id) ? "complete" : "run"));
            done.complete(null);
          } else if (attempt + 1 < ATTEMPTS && !stopped.getAsBoolean()) {
            attempt(id, dueAt, attempt + 1, done);
          } else {
            failures.incrementAndGet();
            ledger.abandoned(id);
            if (failures.get() <= 100) {
              events.event("submission-failed", "flow " + id + " after " + (attempt + 1) + " attempts: " + failure);
            }
            done.completeExceptionally(failure);
          }
        });
  }
}
