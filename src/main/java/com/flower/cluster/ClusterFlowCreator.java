package com.flower.cluster;

import com.flower.conf.FlowId;
import com.flower.engine.FlowerId;
import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.mysql.FlowStoreHook;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.MySqlFlowStore;
import com.flower.persistence.mysql.RetryPolicy;
import io.vertx.sqlclient.Pool;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * Creates Flows for {@link ClusterExecutor}s to run: stores their initial state, and that's all.
 *
 * <pre>{@code
 * ClusterFlowCreator creator = ClusterFlowCreator.builder(pool)
 *     .flowTypes(OrderFlow.class)
 *     .notifier(notifier)                   // optional: executors poll anyway
 *     .build();
 * FlowId order = creator.create(new OrderFlow(...)).join();
 * }</pre>
 *
 * <p>It's no part of the cluster: it has no node, no lock, no engine and no threads, and never runs a Flow. It needs
 * no executor to be running, nor to exist yet: the Flow waits in the database, {@code SUBMITTED}, until an executor
 * having its FlowType acquires it, and starts it from the very beginning, {@code BEFORE_FLOW} included.
 *
 * <p>Each creation is a single, autocommitted {@code INSERT}, so the pool's connections must have {@code autocommit}
 * on, as they do by default. Once {@code create} completes, the Flow is stored, as durably as the database commits. It
 * says nothing about the Flow's execution.
 *
 * <p>Of the Flow's fields, only the {@code @Persist} ones reach its execution, as with any checkpoint: it's rebuilt
 * there with its no-arg constructor, its saved fields, and its injected ones.
 *
 * <p>Thread-safe. There's nothing to close; the pool is the caller's.
 */
public final class ClusterFlowCreator {
  private static final Logger LOGGER = Logger.getLogger(ClusterFlowCreator.class.getName());
  private static final long LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

  private final MySqlFlowStore store;
  private final Set<Class<?>> flowTypes;
  private final FlowSubmissionNotifier notifier;
  /** When a notifier's failure was last logged. */
  private final AtomicLong lastLogged = new AtomicLong(System.nanoTime() - LOG_INTERVAL_NANOS);

  private ClusterFlowCreator(Builder builder) {
    for (Class<?> flowType : builder.flowTypes) {
      FlowSubmission.requireSubmittable(flowType);
    }
    flowTypes = Set.copyOf(builder.flowTypes);
    notifier = builder.notifier;
    store =
        new MySqlFlowStore(
            builder.pool,
            builder.tables.flows(),
            FlowStoreHook.NONE,
            builder.retry,
            TransactionObserver.NONE,
            builder.flowStoreObserver);
  }

  /**
   * A builder of a creator using {@code pool}: to the same database as the executors', its connections configured by
   * the caller, preferably with the driver's prepared statement cache on, as for {@link ClusterExecutor#builder}.
   */
  public static Builder builder(Pool pool) {
    return new Builder(pool);
  }

  /** Creates {@code flow}, due at once, with a new FlowId: see {@link #create(FlowerId, Object, Instant)}. */
  public CompletableFuture<FlowId> create(Object flow) {
    return create(new FlowerId(), flow, null);
  }

  /** Creates {@code flow}, due at {@code dueAt}, with a new FlowId: see {@link #create(FlowerId, Object, Instant)}. */
  public CompletableFuture<FlowId> create(Object flow, Instant dueAt) {
    return create(new FlowerId(), flow, Objects.requireNonNull(dueAt, "dueAt"));
  }

  /**
   * Creates {@code flow} with the given id, e.g. to try again after an unknown outcome, or not to create it twice.
   * Its state is read before this returns: later changes to {@code flow} aren't seen.
   *
   * @param flowId the Flow's id; new, or no Flow is created
   * @param flow the Flow's initial state
   * @param dueAt not started before this, by the database's clock and the executor's; null - as soon as an executor
   *     acquires it
   * @return completes with {@code flowId} once the Flow is stored, and before the notifier is called; fails with a
   *     {@link FlowCreationException} if it wasn't, or it's unknown whether it was: then the notifier isn't called
   * @throws IllegalArgumentException if {@code flow} isn't of one of this creator's FlowTypes
   */
  public CompletableFuture<FlowId> create(FlowerId flowId, Object flow, @Nullable Instant dueAt) {
    if (!flowTypes.contains(flow.getClass())) {
      throw new IllegalArgumentException(
          flow.getClass().getName() + " isn't one of this creator's FlowTypes: " + flowTypes);
    }
    FlowSubmission submission;
    try {
      submission = FlowSubmission.of(flowId, flow, dueAt);
    } catch (RuntimeException e) {
      return CompletableFuture.failedFuture(new FlowCreationException(flowId, false, e));
    }
    CompletableFuture<FlowId> result = new CompletableFuture<>();
    CompletableFuture<Long> unused =
        store
            .submit(submission)
            .whenComplete(
                (version, error) -> {
                  if (error == null) {
                    // First: the notifier's time isn't the caller's
                    result.complete(flowId);
                    notifySubmitted();
                    return;
                  }
                  Throwable cause = Transactions.unwrap(error);
                  result.completeExceptionally(
                      new FlowCreationException(flowId, cause instanceof CommitOutcomeUnknownException, cause));
                });
    return result;
  }

  private void notifySubmitted() {
    try {
      notifier.notifyWorkAvailable();
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      logFailure(e);
    }
  }

  private void logFailure(Throwable error) {
    try {
      long now = System.nanoTime();
      long previous = lastLogged.get();
      if (now - previous >= LOG_INTERVAL_NANOS && lastLogged.compareAndSet(previous, now)) {
        LOGGER.log(
            Level.WARNING,
            "The FlowSubmissionNotifier failed; ignored, as executors poll, and not logged again for a minute",
            error);
      }
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed too: the Flow is stored all the same
    }
  }

  /** Builds a {@link ClusterFlowCreator}. */
  public static final class Builder {
    private final Pool pool;
    private ClusterTables tables = ClusterTables.DEFAULT;
    private List<Class<?>> flowTypes = List.of();
    private FlowSubmissionNotifier notifier = FlowSubmissionNotifier.NONE;
    private FlowStoreObserver flowStoreObserver = FlowStoreObserver.NONE;
    private RetryPolicy retry = RetryPolicy.DEFAULT;

    private Builder(Pool pool) {
      this.pool = Objects.requireNonNull(pool, "pool");
    }

    /** The executors' tables; only the Flows' one is used. */
    public Builder tables(ClusterTables value) {
      tables = Objects.requireNonNull(value);
      return this;
    }

    /**
     * The FlowTypes it creates Flows of: concrete, {@code @Persistent}, with a no-arg constructor. Whether any executor
     * runs them isn't known here: a Flow none does stays {@code SUBMITTED}.
     */
    public Builder flowTypes(Class<?>... value) {
      flowTypes = List.of(value);
      return this;
    }

    /** Told of each Flow stored: see {@link FlowSubmissionNotifier}. None by default. */
    public Builder notifier(FlowSubmissionNotifier value) {
      notifier = Objects.requireNonNull(value);
      return this;
    }

    /** Told about each submission, once, with its final outcome: a {@code SUBMIT} write. None by default. */
    public Builder flowStoreObserver(FlowStoreObserver value) {
      flowStoreObserver = Objects.requireNonNull(value);
      return this;
    }

    /** How often a submission rolled back by a conflict is tried again. */
    public Builder retry(RetryPolicy value) {
      retry = Objects.requireNonNull(value);
      return this;
    }

    /**
     * The creator, ready to use.
     *
     * @throws IllegalArgumentException if a FlowType can't be submitted
     */
    public ClusterFlowCreator build() {
      return new ClusterFlowCreator(this);
    }
  }
}
