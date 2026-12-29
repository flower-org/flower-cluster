package com.flower.cluster;

import com.flocker.mysql.LockNotFoundException;
import com.flocker.mysql.MySqlFLockerEngine;
import com.flocker.mysql.ResourceJoin;
import com.flower.cluster.ClusterObserver.CandidatesRead.Kind;
import com.flower.conf.FlowAlreadyRunningException;
import com.flower.conf.FlowFuture;
import com.flower.engine.Flower;
import com.flower.ephemra.AbandonedOperations;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.Ephemra;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.NodeConfig;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.mysql.EphemraStoreObserver;
import com.flower.ephemra.mysql.MySqlEphemraStore;
import com.flower.executor.TaskCheckingExecutor;
import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowResumeException;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowerPersistence;
import com.flower.persistence.PersistentStateMapping;
import com.flower.persistence.PreparedStart;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.HookedWrite;
import com.flower.persistence.mysql.InvalidFlowRecordException;
import com.flower.persistence.mysql.MySqlFlowStore;
import com.flower.persistence.mysql.RetryPolicy;
import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.ClosedConnectionException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * An executor of persistent Flows in a cluster: Flows saved in MySQL ({@link MySqlFlowStore}), executor processes'
 * membership in Ephemra, Flow ownership in F-Locker, all in one MySQL, MariaDB or Galera database. See
 * flower-persistence-mysql's docs/design.md.
 *
 * <pre>{@code
 * ClusterExecutor executor = ClusterExecutor.builder(pool, "executor-1")
 *     .flowTypes(OrderFlow.class, ShipmentFlow.class)
 *     .build();
 * executor.start().join();                  // established in the cluster: picks up Flows from now on
 * ...
 * executor.shutdown().join();               // then close the pool
 * }</pre>
 *
 * <p>It creates no Flows: a {@link ClusterFlowCreator} does, in any process, whether executors run or not. They meet
 * in the database only. To pick up a new Flow sooner than the next poll, have its creator's {@link
 * FlowSubmissionNotifier} lead to {@link #requestPickUp()}.
 *
 * <p>Each executor process:
 *
 * <ul>
 *   <li>is an Ephemra node, with an F-Locker lock of its own (a row of {@code cluster_executor_node}). Its
 *       executions own Flows with that lock. Losing the node releases all of them: the voting nodes' delete hook,
 *       and this process's loss hook, unlock everything the lock holds, and delete it.
 *   <li>picks up Flows nobody owns that are due, of its FlowTypes: starts those that never ran, from the very
 *       beginning, and resumes the others from their last checkpoint;
 *   <li>releases a Flow when its execution ends without finishing it, e.g. its save failed;
 *   <li>periodically sweeps Flows its lock holds that no execution of it does, and releases them.
 * </ul>
 *
 * <p>Flows of its FlowTypes can't be started with the engine's own {@code runFlow}: their first write is refused
 * ({@link UnmanagedStartException}), so they're never saved without an owner.
 *
 * <p>The executor owns its Flower engine, {@link #engine()}, and runs Ephemra on an engine of its own, so that it
 * can stop the Flows' scheduler before closing its node on shutdown. The pool's connections need an idle timeout:
 * see {@link MySqlFlowStore}.
 *
 * <p>Observing it: a {@link ClusterObserver} for its pick-up, acquisitions, releases, lost ownership and shutdown,
 * and the observers of its modules, all set on its {@link Builder}; {@link #health()} for gauges.
 */
public final class ClusterExecutor {
  private static final Logger LOGGER = Logger.getLogger(ClusterExecutor.class.getName());
  private static final TimeUnit MILLIS = TimeUnit.MILLISECONDS;

  /** The cleanup contract flower-cluster's delete hook fulfils, required of the voters deleting its nodes. */
  public static final String DELETE_HOOK_VERSION = "flower-cluster-v1";

  /** This process's current Ephemra node instance, with its F-Locker lock. */
  record Node(String nodeId, long lockId) {}

  /**
   * The operation labels of the executor's own transactions, as reported to a {@link TransactionObserver}: acquiring
   * a Flow to run it, and releasing one. The stores' transactions carry their own labels: {@link
   * MySqlFlowStore#OP_SAVE}, {@code MySqlEphemraStore.OP_*} and {@code MySqlFLockerEngine.OP_*}.
   */
  public static final String OP_ACQUIRE = "cluster.acquire";

  public static final String OP_RELEASE = "cluster.release";

  /** {@code ER_LOCK_DEADLOCK}: a deadlock, or on Galera a certification conflict. */
  private static final int ER_LOCK_DEADLOCK = 1213;
  /** {@code ER_CHECKREAD}: with MariaDB's {@code innodb_snapshot_isolation}, a row changed since the snapshot. */
  private static final int ER_CHECKREAD = 1020;
  /** The longest wait of adaptive failure backoff, unless the poll interval is shorter: REL-01 A. */
  private static final long MAX_FAILURE_WAIT_MILLIS = 1_000;
  /** Per-Flow deferral: the consecutive failures here that defer a Flow. The first leaves it eligible at once. */
  static final int FAILURES_TO_DEFER = 2;

  private final Pool pool;
  private final TransactionObserver transactionObserver;
  private final ObserverCalls observer;
  private final ClusterTables tables;
  private final Duration pollInterval;
  private final Duration sweepInterval;
  private final Duration drainTimeout;
  private final Duration unresumableBackoff;
  private final int maxRunning;
  private final int releaseAttempts;
  private final BiConsumer<StoredFlow, FlowResumeException> onUnresumable;

  private final ScheduledExecutorService flowScheduler;
  private final Flower engine;
  private final Flower ephemraEngine;
  private final MySqlFLockerEngine flocker;
  private final MySqlEphemraStore ephemraStore;
  private final MySqlFlowStore store;
  private final FlowerPersistence persistence;
  /** Whether an acquisition writes a SUBMITTED Flow's BEFORE_FLOW checkpoint when it can: FIX-12C. */
  private final boolean firstCheckpointInAcquisition;
  private final Ephemra.NodeBuilder<SqlConnection> nodeBuilder;
  private final List<String> flowTypeNames;
  private final int pickUpPageSize;
  /** Shuffles a page's candidates; null to try them in due order. */
  @Nullable private final Supplier<? extends Random> pageShuffle;
  /** Which of an adaptive page's candidates are preferred: {@link Builder#pickUpPartition}. */
  private final PickUpPartition partition;
  /** For the benchmark: told of each adaptive read, its position and its FlowIds in SQL order; null for none. */
  @Nullable private final BiConsumer<PickUpPeers.Position, List<String>> adaptiveReads;
  /** The most acquisitions outstanding at once; {@link Builder#UNLIMITED_ACQUISITIONS} for no limit. */
  private final int maxConcurrentAcquisitions;
  /** After how many of a page's candidates it's read again; {@link Builder#NO_REFRESH} for never. */
  private final int refreshCandidatesAfter;
  @Nullable private final PickUpPeers adaptivePeers;
  private final double adaptiveOffset;
  private final AtomicReference<Node> pendingDrain = new AtomicReference<>();
  // Only the current pick-up round sends hints, and its reads are sequential.
  private static final long HINT_INTERVAL_NANOS = MILLIS.toNanos(100);
  private long lastHintNanos = System.nanoTime() - HINT_INTERVAL_NANOS;
  private long winsAtHint = -1;
  /** Set once {@link PickUpPeers#notifyOthers} answered {@link PickUpPeers#NO_DELIVERY}: no more hints, nor reports. */
  private volatile boolean hintsDelivered = true;
  private final CandidateQuery candidateQuery;
  private final String sweepSql;
  private final String insertNodeSql;
  private final String selectNodeSql;
  private final String deleteNodeSql;

  private final Reservations reservations = new Reservations();
  /** Acquisitions committed, for tests. */
  private final AtomicLong acquisitions = new AtomicLong();
  /** Pick-up's acquisitions outstanding: started, and their outcome not known yet. */
  private final AtomicInteger acquiring = new AtomicInteger();
  /** The most there ever were, for tests. */
  private final AtomicInteger peakAcquiring = new AtomicInteger();
  /** Locks created by the insert hook, by node instance; an instance uses its own once established. */
  private final Map<String, Long> insertedLocks = new ConcurrentHashMap<>();
  /** Flows that couldn't be resumed here, not to be picked up again before the time given. */
  private final Map<String, Instant> unresumableUntil = new ConcurrentHashMap<>();
  /**
   * This process's executions that haven't ended, by the FlowId of their reservation. A Flow isn't picked up while
   * one still runs it: e.g. an execution whose reservation was lost, and its Flow released by the sweep, runs until
   * its next write fails, as its ownership is gone, and the engine refuses to resume the Flow meanwhile.
   */
  private final Map<String, Integer> liveExecutions = new ConcurrentHashMap<>();
  /** Completes once the first node instance is established, with its lock installed. */
  private final CompletableFuture<Void> ready = new CompletableFuture<>();
  private final AtomicReference<Node> node = new AtomicReference<>();
  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean pickingUp = new AtomicBoolean();
  /**
   * A pick-up was asked for, and no round has started since. Set by {@link #requestPickUp}, and taken by the next round
   * before it reads anything, whoever started it.
   */
  private final AtomicBoolean pickUpRequested = new AtomicBoolean();
  /** Whose node a requested round runs as: {@link #currentNode}, but for tests. */
  private volatile Supplier<Node> requestedAs = this::currentNode;
  /** Told of each execution started or resumed here, for tests. */
  private final Consumer<FlowFuture<?>> onExecution;
  /** Pick-up rounds completed, for tests: that rounds ran while something was held. */
  private final AtomicLong pickUpRounds = new AtomicLong();
  /** The most keys a round with pages read again remembered at once: see {@link RoundCandidates}. */
  private final AtomicInteger peakRemembered = new AtomicInteger();
  /**
   * For the benchmark: adaptive candidates skipped without an attempt, by {@link Skip} ordinal. Null unless {@link
   * Builder#countSkippedRows}, so production pick-up does no counting. Not an observer event.
   */
  @Nullable private final AtomicLongArray skippedRows;
  /** Adaptive attempts on candidates outside this executor's preferred ones, for the benchmark. */
  private final AtomicLong fallbackAttempts = new AtomicLong();
  /**
   * Pick-up's acquisitions that ended {@code FAILED}, {@code CONFLICT} or {@code OUTCOME_UNKNOWN}: an adaptive batch
   * with some of these and no win is a failing batch (REL-01 A). Counted whether or not there's an observer.
   */
  private final AtomicLong failedAcquisitions = new AtomicLong();
  /** Of {@link #failedAcquisitions}, those of invalid records: what A's count is reset for, moving on (option 4). */
  private final AtomicLong invalidAcquisitions = new AtomicLong();
  /**
   * Per-Flow deferral: each Flow's consecutive acquisition failures here, {@code FAILED} other than as an invalid
   * record, and when the last was. Adaptive only. Cleared as the table in {@link #afterAttempt} says; purged once
   * stale, by {@link #purgeFailing}.
   */
  private final Map<String, FailureStreak> failureStreaks = new ConcurrentHashMap<>();
  /** Per-Flow deferral: the Flows pick-up skips here until the {@link System#nanoTime()} given. */
  private final Map<String, Long> failingUntil = new ConcurrentHashMap<>();
  /**
   * P3: the one pending round at the earliest E deferral's expiry, after a round skipped deferred Flows; null if
   * none. Guarded by {@link #expiryWakeLock}.
   */
  @Nullable private ScheduledFuture<?> expiryWake;
  /** The membership instance {@link #expiryWake} is for. Guarded by {@link #expiryWakeLock}. */
  @Nullable private Node expiryWakeNode;
  /** When {@link #expiryWake} fires, in {@link System#nanoTime()}. Guarded by {@link #expiryWakeLock}. */
  private long expiryWakeAt;

  private final Object expiryWakeLock = new Object();
  /** When {@link #purgeFailing} last ran, in {@link System#nanoTime()}. */
  private final AtomicLong lastFailingPurge = new AtomicLong(System.nanoTime());
  /** For tests and the benchmark: per-Flow deferrals so far, and the most the two maps held at once. */
  private final AtomicLong flowDeferrals = new AtomicLong();

  private final AtomicInteger peakFailingDeferred = new AtomicInteger();
  private final AtomicInteger peakFailureStreaks = new AtomicInteger();
  /**
   * C1a: adaptive batches sized from the eligible candidates of each read while batches aren't failing; false, for
   * the benchmark, always from them all.
   */
  private final boolean eligibleBatchSizing;
  /** Per-Flow deferral's timings: {@link Builder#FAILING_DEFERRAL} and the rest, but for tests. */
  private final long failingDeferralNanos;

  private final long streakExpiryNanos;
  private final long failingPurgeNanos;
  /** The current membership instance's adaptive failure backoff, once it had a batch: see {@link FailureBackoff}. */
  private final AtomicReference<FailureBackoff> failureBackoff = new AtomicReference<>();
  /** For tests: how many invalid records the current or last adaptive round remembers, and the most it ever did. */
  private final AtomicInteger invalidRemembered = new AtomicInteger();

  private final AtomicInteger peakInvalidRemembered = new AtomicInteger();
  /** What ends the round's pending failure wait at once, as a membership loss does; null if none is pending. */
  private final AtomicReference<Runnable> pendingFailureWait = new AtomicReference<>();
  /** Adaptive failure backoff's first wait: {@link Builder#FIRST_FAILURE_WAIT}; zero for none, for tests. */
  private final long firstFailureWaitMillis;
  /** Its longest: the poll interval, at most a second. */
  private final long maxFailureWaitMillis;
  private final AtomicBoolean sweeping = new AtomicBoolean();
  /** Guards starting against shutting down: {@link #shuttingDown} and {@link #ephemeralNode}. */
  private final Object lifecycle = new Object();
  private boolean shuttingDown;
  /** Completes once shutdown has drained and asked the node to close. */
  private final CompletableFuture<Void> closing = new CompletableFuture<>();
  /** Completes once the node has closed, however long after a shutdown() timed out, and Ephemra's engine stopped. */
  private final CompletableFuture<Void> terminated = new CompletableFuture<>();
  private final ScheduledExecutorService timer;
  @Nullable private volatile EphemeralNode ephemeralNode;
  /** When the first shutdown() was called, for its phases' events; zero without an observer. */
  private volatile long shutdownStarted;

  /**
   * The releases waiting to be retried, and the adaptive reads waiting out a failure backoff, each by what gives it
   * up: a shutdown cancels their timers, and gives them up, so a release is left to the sweep, and a waiting round
   * ends.
   */
  private final Set<Runnable> pendingRetries = ConcurrentHashMap.newKeySet();

  private ClusterExecutor(Builder builder) {
    pool = builder.pool;
    tables = builder.tables;
    pollInterval = builder.pollInterval;
    sweepInterval = builder.sweepInterval;
    drainTimeout = builder.drainTimeout;
    unresumableBackoff = builder.unresumableBackoff;
    firstFailureWaitMillis = builder.firstFailureWait.toMillis();
    maxFailureWaitMillis = Math.min(pollInterval.toMillis(), MAX_FAILURE_WAIT_MILLIS);
    skippedRows = builder.countSkippedRows ? new AtomicLongArray(Skip.values().length) : null;
    eligibleBatchSizing = builder.eligibleBatchSizing;
    failingDeferralNanos = builder.failingDeferral.toNanos();
    streakExpiryNanos = builder.failureStreakExpiry.toNanos();
    failingPurgeNanos = builder.failingPurgeInterval.toNanos();
    maxRunning = builder.maxRunning;
    releaseAttempts = builder.releaseAttempts;
    onUnresumable = builder.onUnresumable;
    onExecution = builder.onExecution;

    flowScheduler = TaskCheckingExecutor.builder().corePoolSize(builder.threads).build();
    engine = new Flower(flowScheduler);
    ephemraEngine = new Flower(2);
    transactionObserver = builder.transactionObserver;
    observer = new ObserverCalls(builder.clusterObserver);
    flocker = new MySqlFLockerEngine(pool, tables.flocker(), transactionObserver);
    ephemraStore =
        new MySqlEphemraStore(
            builder.heartbeatPool == null ? pool : builder.heartbeatPool,
            pool,
            tables.ephemra(),
            transactionObserver,
            builder.ephemraStoreObserver);
    store =
        new MySqlFlowStore(
            pool,
            tables.flows(),
            new ClusterStoreHook(this, flocker),
            builder.retry,
            transactionObserver,
            builder.flowStoreObserver);
    persistence =
        FlowerPersistence.install(
            engine,
            store,
            builder.checkpoints,
            builder.clock,
            (flowId, flowTypeName) -> {
              throw new UnmanagedStartException(flowId, flowTypeName);
            },
            builder.mergeLastStepSave);
    firstCheckpointInAcquisition = builder.firstCheckpointInAcquisition;
    List<String> names = new ArrayList<>();
    for (Class<?> flowType : builder.flowTypes) {
      requirePersistent(flowType);
      String name = PersistentStateMapping.flowTypeName(flowType);
      // Pick-up asks for each name apart: one the database takes for another would find that one's Flows again
      MySqlFlowStore.requireValidFlowTypeName(name);
      engine.registerFlow(flowType);
      if (!names.contains(name)) {
        names.add(name);
      }
    }
    flowTypeNames = Collections.unmodifiableList(names);
    pickUpPageSize = builder.pickUpPageSize;
    pageShuffle = builder.shufflePickUpPage ? builder.pageRandom : null;
    partition = builder.partition;
    adaptiveReads = builder.adaptiveReads;
    adaptivePeers = builder.adaptivePeers;
    adaptiveOffset = builder.adaptiveOffset;
    maxConcurrentAcquisitions =
        adaptivePeers != null && builder.maxConcurrentAcquisitions == Builder.UNLIMITED_ACQUISITIONS
            ? Builder.ADAPTIVE_CONCURRENCY
            : builder.maxConcurrentAcquisitions;
    refreshCandidatesAfter = builder.refreshCandidatesAfter;

    // Due candidates nobody owns, in a total order (due time, then flow_key), read a page at a time from where
    // the last page ended: candidates skipped in Java (deferred, reserved) never hide the ones after them
    candidateQuery = new CandidateQuery(tables, flowTypeNames, pickUpPageSize);
    ResourceJoin owned = tables.flocker().resourceJoin("r");
    sweepSql =
        tables.render(
            "SELECT " + owned.resourceId() + ", " + owned.ownershipGeneration() + ", f.flow_id FROM " + owned.table()
                + " JOIN {flow} f ON f.flow_key = " + owned.resourceId() + " WHERE " + owned.isLockedBy());
    insertNodeSql = tables.render("INSERT INTO {executor_node} (ephemeral_node_id, lock_id) VALUES (?, ?)");
    selectNodeSql = tables.render("SELECT lock_id FROM {executor_node} WHERE ephemeral_node_id = ? FOR UPDATE");
    deleteNodeSql = tables.render("DELETE FROM {executor_node} WHERE ephemeral_node_id = ?");

    Ephemra.registerFlows(ephemraEngine);
    EphemraConfig config =
        builder
            .ephemraConfig
            .toBuilder()
            .deleteHookVersion(DELETE_HOOK_VERSION)
            // close() must wait for the loss hook: shutdown closes the database after it
            .wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.KEEP_WAITING)
            .build();
    nodeBuilder =
        Ephemra.node(ephemraEngine, ephemraStore, builder.executorId)
            .voting(builder.voting)
            .config(config)
            .storeInsertHook((tx, inserted) -> Transactions.toCompletable(onNodeInserted(tx, inserted.nodeId())))
            .storeDeleteHook((tx, deleted) -> Transactions.toCompletable(releaseNode(tx, deleted.nodeId())))
            .storeLossHook((tx, lost) -> Transactions.toCompletable(releaseNode(tx, lost.nodeId())))
            .listener(new NodeListener())
            .observer(builder.ephemraObserver);
    timer =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "flower-cluster-" + builder.executorId);
              thread.setDaemon(true);
              return thread;
            });
  }

  /**
   * A builder of an executor using {@code pool}, as {@code executorId}: the Ephemra entity id of this executor,
   * stable across its restarts, 1 to 64 characters, not ending in a space.
   *
   * <p>The caller configures the pool's connections: an idle timeout, and preferably the driver's prepared statement
   * cache, {@code MySQLConnectOptions.setCachePreparedStatements(true)}, which is off by default. See "Connections" in
   * the README.
   */
  public static Builder builder(Pool pool, String executorId) {
    return new Builder(pool, executorId);
  }

  /** The executor's Flower engine: register global functions and EventProfiles on it before {@link #start()}. */
  public Flower engine() {
    return engine;
  }

  public FlowerPersistence persistence() {
    return persistence;
  }

  public MySqlFlowStore store() {
    return store;
  }

  public ClusterTables tables() {
    return tables;
  }

  /**
   * Initializes the engines, starts this process's Ephemra node, and once it's established, picking up Flows and
   * sweeping.
   *
   * @return completes once the node is established and the executor can acquire Flows; fails if the node fails,
   *     or the executor is shut down first
   * @throws IllegalStateException if it was started or shut down already
   */
  public CompletableFuture<Void> start() {
    synchronized (lifecycle) {
      if (shuttingDown) {
        throw new IllegalStateException("The executor was shut down");
      }
      if (!started.compareAndSet(false, true)) {
        throw new IllegalStateException("Already started");
      }
      engine.initialize();
      ephemraEngine.initialize();
      ephemeralNode = nodeBuilder.start();
      // Still under the lock: a shutdown stops the timer only after this
      long poll = pollInterval.toMillis();
      long sweep = sweepInterval.toMillis();
      // Never throwing: a periodic task that throws isn't run again
      ScheduledFuture<?> unusedPickUp =
          timer.scheduleWithFixedDelay(() -> periodic(this::pickUp), poll, poll, MILLIS);
      ScheduledFuture<?> unusedSweep =
          timer.scheduleWithFixedDelay(() -> periodic(this::sweep), sweep, sweep, MILLIS);
    }
    return ready.copy();
  }

  /**
   * Refuses a FlowType without a persistence mapping: its Flows would run without being saved, owned or checked.
   */
  private static void requirePersistent(Class<?> flowType) {
    if (PersistentStateMapping.of(flowType) == null) {
      throw new IllegalArgumentException(
          "FlowType " + flowType.getName() + " isn't @Persistent: a cluster executor runs persistent Flows only");
    }
  }

  private static void periodic(Runnable task) {
    try {
      task.run();
    } catch (RuntimeException e) {
      log(Level.WARNING, "A periodic task failed; it runs again", e);
    }
  }

  /**
   * Asks for a round of pick-up now, rather than at the next poll, e.g. as Flows were submitted. Never blocks nor
   * throws, from any thread and at any time.
   *
   * <p>A hint, not a command: the round is an ordinary one, within the executor's capacity and limits, and what it may
   * acquire is decided in the database alone. Rounds never overlap, so requests are coalesced: those made before a
   * round starts share it, and those made while one runs share one more after it, since the running one may have read
   * its candidates before what they're about. Adaptive pick-up also continues after a productive round fills its capacity.
   *
   * <p>Dropped, and left to the next poll, if the executor isn't started or established, is shutting down, or is full.
   * An adaptive executor whose round, requested or polled, finds it full runs that round once a Flow ends here.
   */
  public void requestPickUp() {
    if (pickUpRequested.compareAndSet(false, true)) {
      scheduleRequestedPickUp();
    }
  }

  private void scheduleRequestedPickUp() {
    try {
      timer.execute(
          () ->
              periodic(
                  () -> {
                    // Taken already by a round that started meanwhile
                    if (pickUpRequested.get()) {
                      pickUp(requestedAs);
                    }
                  }));
    } catch (RejectedExecutionException e) {
      // Shut down: other executors, or this one's next start, poll
    }
  }

  /** For tests: whose node requested rounds run as, without an established one. */
  void requestedAs(Supplier<Node> nodes) {
    requestedAs = nodes;
  }

  /** How many Flows this process holds or is acquiring or releasing: its reservations. */
  public int reservedFlows() {
    return reservations.size();
  }

  /**
   * The executor's state, for gauges: its node, its executions and reservations, and its node's abandoned operations
   * and sweep. A best-effort snapshot, never blocking: see {@link ClusterHealth}. Callable at any time, also before
   * {@link #start()} and after shutdown.
   */
  public ClusterHealth health() {
    EphemeralNode ephemeral = ephemeralNode;
    Node current = currentNode();
    int running = 0;
    for (int executions : liveExecutions.values()) {
      running += executions;
    }
    AbandonedOperations none = new AbandonedOperations(0, 0, 0);
    return new ClusterHealth(
        current == null ? null : current.nodeId(),
        current == null || ephemeral == null ? Duration.ZERO : ephemeral.remainingValidity(),
        running,
        reservations.size(),
        acquiring.get(),
        maxRunning,
        ephemeral == null ? none : ephemeral.abandonedHeartbeatOperations(),
        ephemeral == null ? none : ephemeral.abandonedSweepOperations(),
        ephemeral == null ? none : ephemeral.abandonedLossOperations(),
        ephemeral == null ? null : ephemeral.sweepHealth());
  }

  /** How many acquisitions of Flows this process committed: a picked-up Flow's each. */
  long acquisitions() {
    return acquisitions.get();
  }

  /** The most acquisitions this process ever had outstanding at once, those still outstanding included. */
  int peakAcquiring() {
    return peakAcquiring.get();
  }

  // ---------------- Internal: node ----------------

  Reservations reservations() {
    return reservations;
  }

  @Nullable
  Node currentNode() {
    Node current = node.get();
    EphemeralNode ephemeral = ephemeralNode;
    return current != null && ephemeral != null && ephemeral.isCurrent(current.nodeId()) ? current : null;
  }

  /** Insert hook: the new instance gets a lock of its own, recorded in {@code cluster_executor_node}. */
  private Future<Void> onNodeInserted(SqlConnection tx, String nodeId) {
    return flocker
        .createLock(tx)
        .compose(
            lockId ->
                tx.preparedQuery(insertNodeSql)
                    .execute(Tuple.of(nodeId, lockId))
                    .map(
                        ignored -> {
                          insertedLocks.put(nodeId, lockId);
                          return null;
                        }));
  }

  /**
   * Delete and loss hooks: releases everything the node's lock holds, with one {@code UPDATE} (FIX-08), and deletes
   * its row and lock. Whichever hook reads the row first does it; the other finds no row, and does nothing. In one
   * transaction, the hook's: an acquisition locking with the lock either commits first, and is released here, or
   * finds the lock gone. The voters' delete hook is retried at their next sweep if it fails; the loss hook is tried
   * once, and if it fails, the voters' cleanup releases the node's Flows instead. Package visible for tests, which run
   * it as a loss hook on another Galera member.
   */
  Future<Void> releaseNode(SqlConnection tx, String nodeId) {
    return tx.preparedQuery(selectNodeSql)
        .execute(Tuple.of(nodeId))
        .compose(
            rows -> {
              if (rows.size() == 0) {
                return Future.succeededFuture();
              }
              long lockId = rows.iterator().next().getLong("lock_id");
              return flocker
                  .releaseAll(tx, lockId)
                  .compose(released -> tx.preparedQuery(deleteNodeSql).execute(Tuple.of(nodeId)))
                  .compose(ignored -> flocker.deleteLock(tx, lockId))
                  .mapEmpty();
            });
  }

  private final class NodeListener implements EphemeralNodeListener {
    @Override
    public void onEstablished(String nodeId) {
      Long lockId = insertedLocks.get(nodeId);
      if (lockId == null) {
        String message = "Node " + nodeId + " established without a lock: not acquiring Flows";
        IllegalStateException error = new IllegalStateException(message);
        log(Level.SEVERE, message);
        ready.completeExceptionally(error);
        return;
      }
      synchronized (lifecycle) {
        if (shuttingDown) {
          // Shutdown fails ready: start() never reports an executor that's shutting down as ready
          return;
        }
        node.set(new Node(nodeId, lockId));
      }
      // Locks of instances whose insert rolled back after the hook ran: never established
      insertedLocks.keySet().removeIf(other -> !other.equals(nodeId));
      // Only now: Ephemra completes established() before calling this. Outside the lock, as it runs callbacks.
      ready.complete(null);
    }

    @Override
    public CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
      // No more acquisitions as this instance. Its executions stop at their next save: the loss and delete hooks
      // release their Flows, so the fence fails.
      Node current = node.get();
      if (current != null && current.nodeId().equals(nodeId)) {
        node.compareAndSet(current, null);
        pendingDrain.compareAndSet(current, null);
        // After the node is cleared: the round sees it gone
        cancelFailureWait();
      }
      insertedLocks.remove(nodeId);
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void onAttemptFailed(Throwable error) {
      log(Level.WARNING, "Establishing this executor's Ephemra node failed; retrying", error);
    }

    @Override
    public void onFailed(Throwable error) {
      log(Level.SEVERE, "This executor's Ephemra node failed: no more Flows are acquired", error);
      ready.completeExceptionally(error);
    }
  }

  // ---------------- Internal: ending and releasing ----------------

  /** The execution ended: its Flow is released unless it was finished, and its reservation removed. */
  void executionEnded(ClusterExecutionContext execution) {
    Reservations.Reservation reservation = execution.reservation();
    // A final record deleted the resource: nothing left to release
    settle(reservation, !execution.finalRecordWritten(), ClusterObserver.Release.Reason.EXECUTION_ENDED);
    liveExecutions.computeIfPresent(reservation.flowId, (flowId, count) -> count > 1 ? count - 1 : null);
  }

  /** {@code execution} holds a reservation of {@code flowId}, until it ends. */
  void executionReserved(String flowId) {
    liveExecutions.merge(flowId, 1, Integer::sum);
  }

  /**
   * Settles a reservation: releases its token, if {@code release} and there's one, then removes it. Safe to call
   * from several paths (an execution's end, a shutdown's drain): only the first release runs, and removes it.
   *
   * @param reason why it's released, unless its token is uncertain: then it's {@code UNKNOWN_OUTCOME_RECOVERY}
   */
  void settle(Reservations.Reservation reservation, boolean release, ClusterObserver.Release.Reason reason) {
    ClusterObserver.Release.Reason why =
        reservations.state(reservation) == Reservations.State.UNCERTAIN
            ? ClusterObserver.Release.Reason.UNKNOWN_OUTCOME_RECOVERY
            : reason;
    OwnershipToken token = release ? reservations.startRelease(reservation) : null;
    if (token != null) {
      release(reservation.flowId, token, why).onComplete(done -> removeReservation(reservation));
    } else if (!reservations.isReleasing(reservation)) {
      removeReservation(reservation);
    }
  }

  /** Removes an ended reservation, resuming adaptive pick-up if it waited for room. Package visible for tests. */
  void removeReservation(Reservations.Reservation reservation) {
    reservations.remove(reservation);
    if (adaptivePeers != null) {
      resumeDrain();
    }
  }

  private void continueWhenFree(Node current) {
    pendingDrain.set(current);
    signal(ClusterObserver.PickUpSignal.Kind.RESUME_PENDING, 0);
    // Also covers a completion that raced with setting the flag.
    resumeDrain();
  }

  private void resumeDrain() {
    Node pending = pendingDrain.get();
    if (pending != null
        && reservations.size() < maxRunning
        && pendingDrain.compareAndSet(pending, null)
        && !reservations.isClosed()
        // As the round would run: currentNode(), but for tests
        && pending.equals(requestedAs.get())) {
      signal(ClusterObserver.PickUpSignal.Kind.RESUME_REQUESTED, 0);
      requestPickUp();
    }
  }

  private void signal(ClusterObserver.PickUpSignal.Kind kind, int peers) {
    if (observer.enabled()) {
      ClusterObserver.PickUpSignal event = new ClusterObserver.PickUpSignal(kind, peers);
      observer.call("onPickUpSignal", o -> o.onPickUpSignal(event));
    }
  }

  /** A write of {@code write}'s Flow, held by an execution here, was refused as its ownership was gone. */
  void ownershipLost(HookedWrite write, Throwable error) {
    observer.call(
        "onOwnershipLost",
        o ->
            o.onOwnershipLost(
                new ClusterObserver.OwnershipLost(write.write().flowId(), write.kind(), Transactions.unwrap(error))));
  }

  /**
   * Releases exactly {@code token}: one transaction fencing it and unlocking the resource. If the token no longer
   * matches (the Flow was released, acquired again or finished since), there's nothing to release: a no-op. Retried,
   * with the same token, on conflicts and unknown outcomes; after {@code releaseAttempts}, it's given up, and left
   * to the sweep. Never fails.
   */
  Future<Void> release(String flowId, OwnershipToken token, ClusterObserver.Release.Reason reason) {
    io.vertx.core.Promise<Void> done = io.vertx.core.Promise.promise();
    releaseAttempt(token, 1, done, observer.enabled() ? new ReleaseTracking(flowId, reason) : null);
    return done.future();
  }

  /** A release's attempts so far, for its {@link ClusterObserver.Release}: kept only for an observer. */
  private static final class ReleaseTracking {
    final String flowId;
    final ClusterObserver.Release.Reason reason;
    final long started = System.nanoTime();
    final Map<ClusterObserver.RetryReason, Integer> retries = new EnumMap<>(ClusterObserver.RetryReason.class);

    ReleaseTracking(String flowId, ClusterObserver.Release.Reason reason) {
      this.flowId = flowId;
      this.reason = reason;
    }
  }

  private void released(
      @Nullable ReleaseTracking tracking,
      int attempts,
      ClusterObserver.Release.Outcome outcome,
      @Nullable Throwable failure) {
    if (tracking != null) {
      ClusterObserver.Release event =
          new ClusterObserver.Release(
              tracking.flowId,
              tracking.reason,
              outcome,
              attempts,
              tracking.retries,
              Duration.ofNanos(Math.max(0, System.nanoTime() - tracking.started)),
              failure == null ? null : Transactions.unwrap(failure));
      observer.call("onRelease", o -> o.onRelease(event));
    }
  }

  private void releaseAttempt(
      OwnershipToken token, int attempt, io.vertx.core.Promise<Void> done, @Nullable ReleaseTracking tracking) {
    GuardedTransactions.run(
            pool,
            OP_RELEASE,
            transactionObserver,
            // One conditional UPDATE, fencing as it unlocks (FIX-07): a Flow's resource has no parents or children.
            // Not held by the token any more, it writes nothing, and the transaction commits empty
            tx -> flocker.releaseStandalone(tx, token.flowKey(), token.lockId(), token.generation()))
        .onComplete(
            outcome -> {
              Throwable error = outcome.cause();
              if (outcome.succeeded() && outcome.result()) {
                released(tracking, attempt, ClusterObserver.Release.Outcome.RELEASED, null);
                done.complete();
              } else if (outcome.succeeded()) {
                // Only a false result means nothing to release: every failure, whatever it is, is retried
                released(tracking, attempt, ClusterObserver.Release.Outcome.NOTHING_TO_RELEASE, null);
                done.complete();
              } else {
                if (attempt < releaseAttempts) {
                  // Counted before the retry is scheduled, which then sees it; uncounted if it doesn't run
                  ClusterObserver.RetryReason why = retryReason(error);
                  if (tracking != null) {
                    tracking.retries.merge(why, 1, Integer::sum);
                  }
                  // Whichever comes first: the retry, or the shutdown, which cancels it and gives up
                  Runnable givenUp =
                      new Runnable() {
                        @Override
                        public void run() {
                          if (tracking != null) {
                            tracking.retries.computeIfPresent(why, (reason, count) -> count > 1 ? count - 1 : null);
                          }
                          giveUpRelease(token, attempt, done, tracking, error);
                        }
                      };
                  pendingRetries.add(givenUp);
                  Runnable retry =
                      () -> {
                        if (pendingRetries.remove(givenUp)) {
                          releaseAttempt(token, attempt + 1, done, tracking);
                        }
                      };
                  if (retryLater(retry, backoffMillis(attempt)) || !pendingRetries.remove(givenUp)) {
                    return;
                  }
                  givenUp.run();
                  return;
                }
                giveUpRelease(token, attempt, done, tracking, error);
              }
            });
  }

  private void giveUpRelease(
      OwnershipToken token,
      int attempts,
      io.vertx.core.Promise<Void> done,
      @Nullable ReleaseTracking tracking,
      Throwable error) {
    log(Level.WARNING, "Releasing " + token + " failed; left to the sweep", error);
    released(tracking, attempts, ClusterObserver.Release.Outcome.GAVE_UP, error);
    done.complete();
  }

  /**
   * Gives up the releases whose retries the timer's shutdown cancelled: their reservations are removed, and each is
   * reported once, {@code GAVE_UP}. A retry that started first goes on, and gives up on its own if it fails again.
   */
  private void giveUpPendingRetries() {
    for (Runnable givenUp : List.copyOf(pendingRetries)) {
      if (pendingRetries.remove(givenUp)) {
        givenUp.run();
      }
    }
  }

  private static void log(Level level, String message) {
    log(level, message, null);
  }

  /**
   * Every log of the executor's: a logger that throws (a filter, a handler) is ignored, so it can't stop a shutdown,
   * leave a release unsettled, or end a timer's task.
   */
  private static void log(Level level, String message, @Nullable Throwable error) {
    try {
      if (error == null) {
        LOGGER.log(level, message);
      } else {
        LOGGER.log(level, message, error);
      }
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed: nothing more to do, and the executor must go on
    }
  }

  /** Schedules {@code task}; false if it can't be, the timer being shut down. */
  private boolean retryLater(Runnable task, long delayMillis) {
    try {
      ScheduledFuture<?> unused = timer.schedule(task, delayMillis, MILLIS);
      return true;
    } catch (RejectedExecutionException e) {
      return false;
    }
  }

  /** Why a transaction that failed with {@code error} is retried. */
  static ClusterObserver.RetryReason retryReason(Throwable error) {
    Throwable cause = Transactions.unwrap(error);
    if (cause instanceof CommitOutcomeUnknownException) {
      return ClusterObserver.RetryReason.OUTCOME_UNKNOWN;
    }
    if (cause instanceof HiddenRollbackException) {
      return ClusterObserver.RetryReason.HIDDEN_ROLLBACK;
    }
    if (cause instanceof MySQLException) {
      int code = ((MySQLException) cause).getErrorCode();
      if (code == ER_LOCK_DEADLOCK) {
        return ClusterObserver.RetryReason.DEADLOCK_OR_CERTIFICATION;
      }
      if (code == ER_CHECKREAD) {
        return ClusterObserver.RetryReason.SNAPSHOT_CONFLICT;
      }
    }
    return ClusterObserver.RetryReason.FAILED;
  }

  private static long backoffMillis(int attempt) {
    long max = Math.min(2_000L, 50L << Math.min(attempt - 1, 10));
    return ThreadLocalRandom.current().nextLong(max / 2, max + 1);
  }

  // ---------------- Internal: pick-up ----------------

  /**
   * One round of pick-up: due candidates nobody owns, read a page at a time, each acquired in a transaction of its
   * own, until this process's capacity is filled or there are no more candidates. Candidates it skips (deferred
   * after a failed resume, run by an execution here, reserved) don't count, so they never starve the ones after
   * them.
   */
  void pickUp() {
    pickUp(this::currentNode);
  }

  /**
   * {@link #pickUp()} as the node {@code nodes} gives, asked again as the round goes on: {@link #currentNode}. Package
   * visible for tests, which run it without an established node.
   */
  void pickUp(Supplier<Node> nodes) {
    if (!pickingUp.compareAndSet(false, true)) {
      // A request stays set: the running round's end sees it
      return;
    }
    // Taken before anything is read: what a request made from now on is about may not be in this round's pages
    boolean requested = pickUpRequested.getAndSet(false);
    boolean running = false;
    try {
      running = startRound(nodes, requested);
    } finally {
      if (!running) {
        roundEnded();
      }
    }
  }

  /** The next round may start; it does at once if one was asked for since this one started. */
  private void roundEnded() {
    pickingUp.set(false);
    if (pickUpRequested.get()) {
      scheduleRequestedPickUp();
    }
  }

  /** Starts a round, which calls {@link #roundEnded} once it has ended; false if there's none to run. */
  private boolean startRound(Supplier<Node> nodes, boolean requested) {
    Node current = nodes.get();
    if (current == null || reservations.isClosed() || flowTypeNames.isEmpty()) {
      return false;
    }
    int capacity = maxRunning - reservations.size();
    if (capacity <= 0) {
      if (adaptivePeers != null) {
        continueWhenFree(current);
      }
      if (observer.enabled()) {
        ClusterObserver.PickUpRound full =
            new ClusterObserver.PickUpRound(Duration.ZERO, requested, 0, 0, 0, 0, true, null);
        observer.call("onPickUpRound", o -> o.onPickUpRound(full));
      }
      return false;
    }
    if (adaptivePeers != null && deferredByBackoff(current)) {
      return false;
    }
    if (adaptivePeers != null && !requested) {
      winsAtHint = -1;
    }
    RoundTracking round = observer.enabled() ? new RoundTracking() : null;
    // Its acquisitions always end with it, also after a page's read failed, which is then the round's failure
    Future<Void> picked =
        maxConcurrentAcquisitions == Builder.UNLIMITED_ACQUISITIONS
            ? pickUpAtOnce(current, capacity, round)
            : pickUpWithin(maxConcurrentAcquisitions, current, nodes, capacity, round);
    picked.onComplete(
            done -> {
              pickUpRounds.incrementAndGet();
              roundEnded();
              if (done.failed()) {
                log(Level.WARNING, "Picking up Flows failed", done.cause());
              }
              if (round != null) {
                ClusterObserver.PickUpRound event =
                    new ClusterObserver.PickUpRound(
                        Duration.ofNanos(Math.max(0, System.nanoTime() - round.started)),
                        requested,
                        round.read,
                        round.reserved,
                        round.acquired.get(),
                        round.peakAcquiring.get(),
                        round.capacityFull,
                        done.failed() ? Transactions.unwrap(done.cause()) : null);
                observer.call("onPickUpRound", o -> o.onPickUpRound(event));
              }
            });
    return true;
  }

  /**
   * A pick-up round's figures so far, for its {@link ClusterObserver.PickUpRound}: kept only for an observer. Its
   * pages are read one after another, each after the last; acquisitions complete on any thread.
   */
  private static final class RoundTracking {
    final long started = System.nanoTime();
    int read;
    int reserved;
    boolean capacityFull;
    final AtomicInteger acquired = new AtomicInteger();
    final AtomicInteger peakAcquiring = new AtomicInteger();
  }

  /**
   * Adaptive failure backoff (REL-01 A) of one membership instance: how many batches in a row failed, and the earliest
   * its next read may be. A new instance starts with none: its state is a new one, and a timer of the old one's does
   * nothing. Changed by rounds, which don't overlap, and read as a round starts; guarded by itself.
   */
  static final class FailureBackoff {
    final Node node;
    /** Consecutive failing batches: none won, and some failed, conflicted or didn't know. */
    private int failingBatches;
    /** No read before this {@link System#nanoTime()}, if {@link #waits}. */
    long notBefore;
    /** Whether {@link #notBefore} was set since the last win. */
    boolean waits;
    /** A round is requested at {@link #notBefore} already. */
    boolean deadlineArmed;

    FailureBackoff(Node node) {
      this.node = node;
    }

    /** Nanoseconds until a read may be; zero or less if it may now. */
    synchronized long remaining() {
      return waits ? notBefore - System.nanoTime() : 0;
    }

    /**
     * Counts a batch that attempted any: a win starts the count over; none won, but some failed, is one more failing
     * batch; neither, as lost only to others, changes nothing.
     *
     * @return how long to wait before the next read: from the second failing batch in a row, {@link
     *     #failureWaitMillis}; otherwise none
     */
    synchronized long settle(boolean won, boolean failed, long firstMillis, long maxMillis) {
      if (won) {
        failingBatches = 0;
        waits = false;
        return 0;
      }
      if (!failed) {
        return 0;
      }
      long wait = failureWaitMillis(++failingBatches, firstMillis, maxMillis);
      if (wait > 0) {
        notBefore = System.nanoTime() + MILLIS.toNanos(wait);
        waits = true;
      }
      return wait;
    }

    synchronized int failingBatches() {
      return failingBatches;
    }

    /**
     * The round moved past a page that only invalid records failed on: the count goes back to {@code count}, what it
     * was as the round reached the page. Never up: what other failures added since stays.
     */
    synchronized void restore(int count) {
      if (count < failingBatches) {
        failingBatches = count;
        if (count == 0) {
          waits = false;
        }
      }
    }
  }

  /**
   * A Flow's consecutive failures here (per-Flow deferral), and the {@link System#nanoTime()} of the last. While an
   * attempt is in flight ({@code attempting}), {@code attemptNanos} is when it started: the streak goes on if that
   * was within the expiry of the last failure, however long the attempt takes to fail (P4), and isn't purged.
   */
  record FailureStreak(int failures, long lastNanos, boolean attempting, long attemptNanos) {
    FailureStreak(int failures, long lastNanos) {
      this(failures, lastNanos, false, 0);
    }

    FailureStreak attempting(long startNanos) {
      return new FailureStreak(failures, lastNanos, true, startNanos);
    }

    FailureStreak settled() {
      return attempting ? new FailureStreak(failures, lastNanos) : this;
    }
  }

  /** Why adaptive pick-up skips a candidate without trying it. */
  enum Skip {
    /** Deferred here as its record can't be used, or it couldn't be resumed: REL-01 C's deferral. */
    UNUSABLE,
    /** Deferred here as its acquisitions keep failing: per-Flow deferral. */
    FAILING,
    /** Reserved, or run, by this process already. */
    HERE
  }

  /** {@code current}'s failure backoff: a new one if the last was another membership instance's. */
  private FailureBackoff backoffOf(Node current) {
    return failureBackoff.updateAndGet(
        backoff -> backoff != null && backoff.node.equals(current) ? backoff : new FailureBackoff(current));
  }

  /**
   * The wait before the next read after {@code failingBatches} consecutive failing batches: none after the first, then
   * {@code firstMillis}, doubling each time, up to {@code maxMillis}.
   */
  static long failureWaitMillis(int failingBatches, long firstMillis, long maxMillis) {
    if (failingBatches < 2 || firstMillis <= 0) {
      return 0;
    }
    return Math.min(maxMillis, firstMillis << Math.min(failingBatches - 2, 30));
  }

  /**
   * Whether a round of {@code current}'s must wait out its failure backoff: then a round is requested at the end of
   * the wait, once, which answers polls and requests made meanwhile. Every way a round starts comes here.
   */
  private boolean deferredByBackoff(Node current) {
    FailureBackoff backoff = failureBackoff.get();
    if (backoff == null || !backoff.node.equals(current)) {
      return false;
    }
    long remaining;
    synchronized (backoff) {
      remaining = backoff.remaining();
      if (remaining <= 0) {
        return false;
      }
      if (backoff.deadlineArmed) {
        return true;
      }
      backoff.deadlineArmed = true;
    }
    Runnable atDeadline =
        () ->
            periodic(
                () -> {
                  synchronized (backoff) {
                    backoff.deadlineArmed = false;
                  }
                  // Not if its membership instance has gone since
                  if (backoff == failureBackoff.get() && backoff.node.equals(requestedAs.get())) {
                    requestPickUp();
                  }
                });
    if (!retryLater(atDeadline, TimeUnit.NANOSECONDS.toMillis(remaining) + 1)) {
      synchronized (backoff) {
        backoff.deadlineArmed = false;
      }
    }
    return true;
  }

  /**
   * Completes after {@code millis}, on the timer: at once if it's shut down, or once a shutdown or a membership loss
   * gives up what's pending, so a round waiting ends. Also at once if {@code stopped} once the wait is registered: a
   * loss before that found nothing to cancel, but has cleared the node already.
   */
  private Future<Void> waitBeforeRead(long millis, BooleanSupplier stopped) {
    io.vertx.core.Promise<Void> waited = io.vertx.core.Promise.promise();
    Runnable givenUp = waited::tryComplete;
    pendingRetries.add(givenUp);
    pendingFailureWait.set(givenUp);
    Runnable read =
        () -> {
          pendingFailureWait.compareAndSet(givenUp, null);
          if (pendingRetries.remove(givenUp)) {
            waited.tryComplete();
          }
        };
    if (stopped.getAsBoolean() || !retryLater(read, millis)) {
      pendingFailureWait.compareAndSet(givenUp, null);
      pendingRetries.remove(givenUp);
      waited.tryComplete();
    }
    return waited.future();
  }

  /**
   * The membership instance is gone: its failure state is discarded, and a round waiting out its backoff ends now,
   * without reading, rather than at the end of the wait, so the next instance's rounds aren't held back. Package
   * visible for tests.
   */
  void cancelFailureWait() {
    failureBackoff.set(null);
    cancelExpiryWake();
    Runnable pending = pendingFailureWait.getAndSet(null);
    if (pending != null && pendingRetries.remove(pending)) {
      pending.run();
    }
  }

  /** For tests: how many invalid records the current or last adaptive round remembers. */
  int invalidRemembered() {
    return invalidRemembered.get();
  }

  /** For tests: the most invalid records an adaptive round remembered at once. */
  int peakInvalidRemembered() {
    return peakInvalidRemembered.get();
  }

  /** For tests: the Flows pick-up skips here for now, as they couldn't be resumed or their records can't be used. */
  int deferredFlows() {
    return unresumableUntil.size();
  }

  /** For tests and the benchmark: the Flows per-Flow deferral skips here now, expired ones not yet purged included. */
  int failingDeferred() {
    return failingUntil.size();
  }

  /** For tests and the benchmark: the failure streaks kept, stale ones not yet purged included. */
  int failureStreaks() {
    return failureStreaks.size();
  }

  /** For tests and the benchmark: the most Flows per-Flow deferral skipped at once. */
  int peakFailingDeferred() {
    return peakFailingDeferred.get();
  }

  /** For tests and the benchmark: the most failure streaks kept at once. */
  int peakFailureStreaks() {
    return peakFailureStreaks.get();
  }

  /**
   * For the benchmark: adaptive candidates skipped without an attempt so far, by {@link Skip} ordinal; all zero
   * unless {@link Builder#countSkippedRows}.
   */
  long[] skippedRows() {
    long[] counts = new long[Skip.values().length];
    AtomicLongArray counted = skippedRows;
    if (counted != null) {
      for (int i = 0; i < counts.length; i++) {
        counts[i] = counted.get(i);
      }
    }
    return counts;
  }

  /** For tests and the benchmark: per-Flow deferrals so far. */
  long flowDeferrals() {
    return flowDeferrals.get();
  }

  /** For tests: the current membership instance's consecutive failing batches (REL-01 A). */
  int failingBatches() {
    FailureBackoff backoff = failureBackoff.get();
    return backoff == null ? 0 : backoff.failingBatches();
  }

  /** For tests: the most keys a round with pages read again remembered at once, over every round so far. */
  int peakRemembered() {
    return peakRemembered.get();
  }

  /**
   * For the benchmark: adaptive attempts, over every round so far, on candidates the executor didn't prefer, taken
   * from the rest of the page.
   */
  long fallbackAttempts() {
    return fallbackAttempts.get();
  }

  /** For the benchmark: the members of this executor's last Ephemra snapshot, as adaptive pick-up is given them. */
  List<NodeConfig> lastSeenMembers() {
    EphemeralNode ephemeral = ephemeralNode;
    return ephemeral == null ? List.of() : ephemeral.lastSeenConfigs();
  }

  /** How many pick-up rounds have completed, each having read candidates and tried to acquire them. */
  long pickUpRounds() {
    return pickUpRounds.get();
  }

  /** A round without a limit: every acquisition is started as its page is read, without waiting for any. */
  private Future<Void> pickUpAtOnce(Node current, int capacity, @Nullable RoundTracking round) {
    List<Future<?>> acquisitions = new ArrayList<>();
    return pickUpPage(current, capacity, null, acquisitions, round)
        .transform(
            paged ->
                Future.join(new ArrayList<>(acquisitions))
                    .transform(
                        joined ->
                            paged.failed()
                                ? Future.<Void>failedFuture(paged.cause())
                                : joined.failed()
                                    ? Future.<Void>failedFuture(joined.cause())
                                    : Future.<Void>succeededFuture()));
  }

  /**
   * A round with at most {@code limit} acquisitions outstanding, across its pages: see {@link AcquisitionWindow}. It
   * may take long, so it tries no more once {@code current} was lost, or replaced: the next round is the new node's.
   */
  private Future<Void> pickUpWithin(
      int limit, Node current, Supplier<Node> nodes, int capacity, @Nullable RoundTracking round) {
    RoundCandidates candidates =
        new RoundCandidates(round, current, () -> reservations.isClosed() || !current.equals(nodes.get()));
    long winsBefore = adaptivePeers == null ? 0 : acquisitions.get();
    return new AcquisitionWindow<Row>(
            limit,
            capacity,
            () -> reservations.isClosed() || !current.equals(nodes.get()),
            () -> reservations.size() >= maxRunning,
            adaptivePeers != null,
            candidates::nextPage,
            row -> {
              String flowId = row.getString("flow_id");
              Skip skip = candidates.deferredThisRound(flowId);
              if (skip == null) {
                skip = skipped(flowId, Instant.now());
              }
              Reservations.Reservation reservation = skip == null ? reservations.tryReserve(flowId) : null;
              if (reservation == null) {
                candidates.skipped(flowId, skip == null ? Skip.HERE : skip);
                return null;
              }
              candidates.attempted(row);
              attemptStarting(flowId);
              if (round != null) {
                round.reserved++;
              }
              return acquire(current, reservation, row, round, candidates);
            })
        .run()
        .onComplete(
            done -> {
              candidates.settleFailures();
              candidates.endBatch();
              if (!candidates.skippedFailing().isEmpty()) {
                wakeAtExpiry(current, candidates.skippedFailing());
              }
            })
        .map(
            capacityFull -> {
              if (adaptivePeers != null && capacityFull && acquisitions.get() > winsBefore
                  && current.equals(nodes.get()) && !reservations.isClosed()) {
                continueWhenFree(current);
              }
              if (round != null) {
                round.capacityFull = capacityFull;
              }
              return null;
            });
  }

  /**
   * The candidates of a round with a limit, a page at a time: each page after the last, once that's used up. With
   * {@link Builder#refreshCandidatesAfter}, a page ends once that many of its candidates were tried, and if it has
   * more, it's read again, from where it started: those left are in it again, but for the Flows taken since, and with
   * those that became due.
   *
   * <p>With {@link Builder#refreshCandidatesAfter}, a key tried is left out of the reads after it for as long as it's
   * in every one of them: one lost to a transaction that hasn't committed yet still looks free. Once a read doesn't
   * have it, it's forgotten, so what's remembered is never more than a page (FIX-09). If it comes back, it may be tried
   * again; that's no progress.
   *
   * <p>With {@link Builder#refreshCandidatesAfter}, so that the round moves on, whatever comes and goes: once {@link
   * #pickUpPageSize} candidates were tried since the round reached its cursor, reads again included, the page as last
   * read is used up without reading it again, and the next is read after its last row. Then the count starts over.
   *
   * <p>Adaptive pick-up has neither the count nor the keys: each read is all there is to choose from, but for the
   * Flows deferred here, below. A Flow tried and not acquired, and not deferred, may be tried again as soon as a read
   * has it, as any other: whether the next batch takes it depends on where it falls in the segments, and on the
   * shuffle. Each batch settles, and the page is read
   * again from the same cursor after every batch that attempted an acquisition. A read with nothing to attempt, none
   * there or every one skipped here, is followed by the page after it, if there may be one; otherwise the round ends.
   * It ends too once capacity is full, at shutdown, or with the node. Acquisitions that keep failing on Flows that
   * stay in the reads keep it reading, one query a batch, for as long as that lasts: after the second failing batch in
   * a row, each read waits, from 10 ms, doubling, up to the poll interval or a second (REL-01 A, {@link
   * #settleFailures}). A Flow whose record can't be used is skipped here for a while instead (REL-01 C), and so is
   * one whose acquisitions failed here twice in a row (per-Flow deferral): both also while the round's reads still
   * have them, so a page of them is passed whatever the waits. Moving past a page that only invalid records failed on,
   * every row skipped as such, sets A's count back to what it was as the round reached the page ({@link #movedOn}).
   * A round that skipped Flows E deferred schedules one at the earliest expiry (P3), so they don't wait for the poll.
   * A win clears the round's own skips of them (P1): once acquisitions work, they're eligible again as their deferral
   * ends, however long the round.
   *
   * <p>Used by one thread at a time, as {@link AcquisitionWindow} does.
   */
  private final class RoundCandidates implements Iterator<Row> {
    @Nullable private final RoundTracking round;
    /** What the page was read after; null for the first. */
    @Nullable private Page before;
    @Nullable private Page page;
    private Iterator<Row> rest = Collections.emptyIterator();
    /** The next of {@link #rest}, looked at already. */
    @Nullable private Row next;
    /** How many of {@link #rest} were looked at: {@link #next}'s place in the page is one less. */
    private int lookedAt;
    /** The place in the page of the candidate {@link #next()} returned last. */
    private int returnedAt;
    /** How many of the page's were tried, since it was last read. */
    private int attempts;
    /**
     * With {@link Builder#refreshCandidatesAfter}: how many were tried since the round reached its cursor ({@link
     * #before}), in every read from it. Not counted for adaptive pick-up, which has no limit on it.
     */
    private int attemptsAtCursor;
    /**
     * The keys tried in this round that are in every read since: at most a page. Kept only with {@link
     * Builder#refreshCandidatesAfter}; otherwise, adaptive pick-up included, always empty.
     */
    private Set<Long> tried = new HashSet<>();

    private final Node owner;
    /**
     * Adaptive, with an observer: the batch since the last read, reported once it has settled, as the next read
     * starts or the round ends. Null before the first read and once reported.
     */
    @Nullable private BatchTracking batch;
    /** Attempts per read before reading again: unbounded without refresh; zero for an empty adaptive page. */
    private int batchLimit =
        refreshCandidatesAfter == Builder.NO_REFRESH ? Integer.MAX_VALUE : refreshCandidatesAfter;

    /** Whether to try no more: shutting down, or {@link #owner} is no longer the node. */
    private final BooleanSupplier stopped;
    /** Adaptive: a batch was read, and not yet counted toward failure backoff. */
    private boolean batchOpen;
    /** Adaptive: {@link #acquisitions} as the batch was read. */
    private long winsAtRead;
    /** Adaptive: {@link #failedAcquisitions} as the batch was read. */
    private long failuresAtRead;
    /**
     * Adaptive: the Flows this round found invalid records (REL-01 C), skipped while the reads still have them, even if
     * their deferral expires meanwhile: otherwise failure backoff's waits could outlast a short deferral, and the round
     * would try the same records again before getting past them. Each read keeps only those it has, so moving on to
     * the next page forgets them all, and there are never more than a page. Added to as acquisitions end, on any
     * thread.
     */
    private final Set<String> invalid = ConcurrentHashMap.newKeySet();
    /**
     * Adaptive: as {@link #invalid}, the Flows this round deferred as their acquisitions kept failing; but forgotten
     * at a win (P1), so a long round doesn't keep them skipped past their deferral once acquisitions work.
     */
    private final Set<String> failing = ConcurrentHashMap.newKeySet();
    /** Adaptive: {@link #invalidAcquisitions} as the batch was read. */
    private long invalidAtRead;
    /** Adaptive: A's failing batches as the round reached its cursor; -1 before its first read. */
    private int failingAtCursor = -1;
    /** Adaptive: at this cursor, in this round, a failing batch had a failure of an invalid record. */
    private boolean invalidAtCursor;
    /** Adaptive: at this cursor, in this round, a failing batch had a failure that wasn't of an invalid record. */
    private boolean otherFailuresAtCursor;
    /** Adaptive: the last read's rows skipped as {@link Skip#UNUSABLE}. */
    private int skippedUnusable;
    /** Adaptive: the last read had a row skipped for another reason. */
    private boolean skippedOther;
    /**
     * Adaptive: the Flows this round skipped as E deferred them: its end schedules a round for them (P3). At most what
     * E deferred, as the deferral map and the round's own set hold it.
     */
    private final Set<String> skippedFailing = new HashSet<>();

    RoundCandidates(@Nullable RoundTracking round, Node owner, BooleanSupplier stopped) {
      this.owner = owner;
      this.round = round;
      this.stopped = stopped;
    }

    /**
     * Adaptive: counts the batch since the last read toward failure backoff, once, if it attempted any. A win starts the
     * count over; none won, with an attempt {@code FAILED}, {@code CONFLICT} or {@code OUTCOME_UNKNOWN}, is one more
     * failing batch; one lost only to others ({@code TAKEN_BY_ANOTHER}, {@code NOT_RUNNING}) changes nothing.
     * Adaptive batches settle before the next read, and rounds don't overlap: what was counted since the read is the
     * batch's own.
     *
     * @return how long to wait before the next read: none, but after the second failing batch in a row
     */
    long settleFailures() {
      if (!batchOpen) {
        return 0;
      }
      batchOpen = false;
      if (attempts == 0) {
        return 0;
      }
      boolean won = acquisitions.get() > winsAtRead;
      long failures = failedAcquisitions.get() - failuresAtRead;
      boolean failed = failures > 0;
      if (!won && !failed) {
        return 0;
      }
      if (won) {
        // P5: what a restore takes away starts over here, as A's count does
        failingAtCursor = 0;
        invalidAtCursor = false;
        otherFailuresAtCursor = false;
        // P1: acquisitions work, so the Flows E deferred are eligible again once their own deferral is over; while
        // nothing wins, the round keeps skipping them, so a page of them is passed whatever the waits
        failing.clear();
      }
      if (!won) {
        long invalidFailures = invalidAcquisitions.get() - invalidAtRead;
        invalidAtCursor |= invalidFailures > 0;
        otherFailuresAtCursor |= invalidFailures < failures;
      }
      FailureBackoff backoff = backoffOf(owner);
      long wait = backoff.settle(won, failed, firstFailureWaitMillis, maxFailureWaitMillis);
      if (wait > 0 && observer.enabled()) {
        ClusterObserver.PickUpBackoff event =
            new ClusterObserver.PickUpBackoff(backoff.failingBatches(), Duration.ofMillis(wait));
        observer.call("onPickUpBackoff", o -> o.onPickUpBackoff(event));
      }
      return wait;
    }

    /** Reads the page again if it has candidates left, or else the next; null if there's none. */
    @Nullable
    Future<Iterator<Row>> nextPage(int remaining) {
      long wait = settleFailures();
      endBatch();
      Page current = page;
      // Adaptive: a batch that attempted any reads its cursor again, even with its read used up; only a read with
      // nothing attempted, none there or all skipped here, moves on, or ends the round
      if (current != null && !hasLeft() && (adaptivePeers == null || attempts == 0)) {
        if (!current.mayHaveNext()) {
          return null;
        }
        if (adaptivePeers != null) {
          movedOn();
        }
        before = current;
        attemptsAtCursor = 0;
      } else if (current == null && adaptivePeers != null) {
        arrived();
      }
      Kind kind = current == null ? Kind.FIRST : before == current ? Kind.NEXT : Kind.REFRESH;
      if (wait > 0) {
        // Polls and requests meanwhile find the round running: they're answered once it ends
        return waitBeforeRead(wait, stopped)
            .compose(
                waited ->
                    stopped.getAsBoolean()
                        ? Future.succeededFuture(Collections.<Row>emptyIterator())
                        : read(kind, remaining));
      }
      return read(kind, remaining);
    }

    private Future<Iterator<Row>> read(Kind kind, int remaining) {
      if (adaptivePeers != null) {
        purgeFailing(true);
      }
      PickUpPeers.Position position = adaptivePeers == null ? null : position(adaptivePeers);
      return readPage(before, kind, position)
          .map(
              read -> {
                forgetAllBut(read);
                forgetInvalidAllBut(read);
                page = read;
                rest = read.candidates.iterator();
                lookedAt = 0;
                if (position != null && adaptivePeers != null) {
                  // C1a: sized from what this executor would try, not the whole page, while its batches aren't
                  // failing. None eligible: the page's, as before; nothing is tried either way, but every row is
                  // looked at, so its skip is counted
                  int eligible = eligibleBatchSizing && !batchesFailing() ? eligible(read) : read.size;
                  batchLimit = position.batchSize(eligible > 0 ? eligible : read.size, remaining, adaptiveOffset);
                  batchOpen = true;
                  winsAtRead = acquisitions.get();
                  failuresAtRead = failedAcquisitions.get();
                  invalidAtRead = invalidAcquisitions.get();
                  skippedUnusable = 0;
                  skippedOther = false;
                  startBatch(kind, read.size);
                  if (read.size > 0) {
                    notifyPeers(adaptivePeers);
                  } else if (kind == Kind.FIRST) { // An empty later page does not mean the backlog is empty.
                    winsAtHint = -1;
                  }
                }
                next = null;
                attempts = 0;
                if (round != null) {
                  round.read += read.size;
                }
                return this;
              });
    }

    private void startBatch(Kind read, int visible) {
      if (observer.enabled()) {
        batch = new BatchTracking(read, visible, batchLimit, acquisitions.get());
      }
    }

    /**
     * Reports the batch, if one is open. Adaptive batches settle before the next read, and rounds don't overlap, so
     * the acquisitions committed meanwhile are the batch's own; so are the attempts since the read.
     */
    void endBatch() {
      BatchTracking ended = batch;
      if (ended == null) {
        return;
      }
      batch = null;
      ClusterObserver.PickUpBatch event =
          new ClusterObserver.PickUpBatch(
              ended.read,
              ended.visible,
              ended.planned,
              attempts,
              (int) (acquisitions.get() - ended.acquisitionsBefore));
      observer.call("onPickUpBatch", o -> o.onPickUpBatch(event));
    }

    private PickUpPeers.Position position(PickUpPeers peers) {
      EphemeralNode ephemeral = ephemeralNode;
      try {
        return Objects.requireNonNull(
            peers.position(owner.nodeId(), ephemeral == null ? List.of() : ephemeral.lastSeenConfigs()));
      } catch (RuntimeException e) {
        log(Level.WARNING, "Cannot determine pick-up peers, assuming one executor", e);
        return new PickUpPeers.Position(0, 1);
      }
    }

    private void notifyPeers(PickUpPeers peers) {
      long now = System.nanoTime();
      // A hint alone must not keep peers bouncing an unclaimable page back and forth.
      long wins = acquisitions.get();
      if (!hintsDelivered || reservations.isClosed()) {
        return;
      }
      if (wins == winsAtHint) {
        signal(ClusterObserver.PickUpSignal.Kind.HINT_SKIPPED_NO_WIN, 0);
        return;
      }
      if (now - lastHintNanos < HINT_INTERVAL_NANOS) {
        signal(ClusterObserver.PickUpSignal.Kind.HINT_SKIPPED_INTERVAL, 0);
        return;
      }
      int asked;
      try {
        asked = peers.notifyOthers(owner.nodeId());
      } catch (RuntimeException e) {
        lastHintNanos = now;
        winsAtHint = wins;
        log(Level.WARNING, "Peer notification failed, continuing local pick-up", e);
        signal(ClusterObserver.PickUpSignal.Kind.HINT_FAILED, 0);
        return;
      }
      if (asked < 0) {
        // Its first call: nothing was skipped before it, as there's no earlier hint to wait on
        hintsDelivered = false;
        return;
      }
      lastHintNanos = now;
      winsAtHint = wins;
      signal(ClusterObserver.PickUpSignal.Kind.HINT_SENT, asked);
    }

    /**
     * C1a: whether this membership instance's batches are failing: A's count isn't zero. It's counted as each batch
     * settles, before the next read, so the read after the first failing batch already sees it, though A doesn't wait
     * yet. Then batches are sized from the whole page, as before C1: E defers locally, so each executor has to fail
     * every row of a failing page twice itself to pass it, and smaller batches would make that walk many more failing
     * batches, each paced by A. A win, or option 4's restore to none, sets it back to zero; losses to others don't
     * change it.
     */
    private boolean batchesFailing() {
      FailureBackoff backoff = failureBackoff.get();
      return backoff != null && backoff.node.equals(owner) && backoff.failingBatches() > 0;
    }

    /**
     * C1: how many of {@code read}'s candidates this executor would try now: not deferred, here or by this round, nor
     * reserved or run here. As many as were read when nothing is skipped, so healthy batches are sized as before.
     * When most of a page is skipped, every executor's batch would otherwise cover all of the rest, and they'd compete
     * for the same few rows (REL-03c, F90).
     */
    private int eligible(Page read) {
      Instant now = Instant.now();
      int eligible = 0;
      for (Row row : read.candidates) {
        String flowId = row.getString("flow_id");
        if (deferredThisRound(flowId) == null && ClusterExecutor.this.skipped(flowId, now) == null && !reservations.isReserved(flowId)) {
          eligible++;
        }
      }
      return eligible;
    }

    /** Why {@code flowId} is skipped for the rest of this round, as it deferred it while reading this page; or null. */
    @Nullable
    Skip deferredThisRound(String flowId) {
      if (!invalid.isEmpty() && invalid.contains(flowId)) {
        return Skip.UNUSABLE;
      }
      return !failing.isEmpty() && failing.contains(flowId) ? Skip.FAILING : null;
    }

    void foundInvalid(String flowId) {
      invalid.add(flowId);
      remembered();
    }

    void foundFailing(String flowId) {
      failing.add(flowId);
    }

    /** A row of the last read was skipped, for {@code why}. */
    void skipped(String flowId, Skip why) {
      if (skippedRows != null) {
        skippedRows.incrementAndGet(why.ordinal());
      }
      if (why == Skip.UNUSABLE) {
        skippedUnusable++;
      } else {
        skippedOther = true;
        if (why == Skip.FAILING) {
          skippedFailing.add(flowId);
        }
      }
    }

    /** The Flows this round skipped as E deferred them. */
    Set<String> skippedFailing() {
      return skippedFailing;
    }

    /** The round reached its cursor: the first page, or the next. */
    private void arrived() {
      FailureBackoff backoff = failureBackoff.get();
      failingAtCursor = backoff != null && backoff.node.equals(owner) ? backoff.failingBatches() : 0;
      invalidAtCursor = false;
      otherFailuresAtCursor = false;
    }

    /**
     * The round moves on to the next page, its read having skipped every row. If every one was skipped as a Flow C
     * deferred (an invalid record, or one that couldn't be resumed), and the failing batches this round had at the
     * page were only of invalid records, A's count goes back to what it was as the round reached the page: the next
     * page's Flows weren't tried, and invalid records say nothing of them. Otherwise it stays: a page E deferred may
     * be an outage, and A keeps pacing it. A page C had deferred before this round has no failures of its own here, so
     * passing it changes nothing either: it can't undo what other failures added.
     */
    private void movedOn() {
      FailureBackoff backoff = failureBackoff.get();
      if (backoff != null
          && backoff.node.equals(owner)
          && failingAtCursor >= 0
          && skippedUnusable > 0
          && !skippedOther
          && invalidAtCursor
          && !otherFailuresAtCursor) {
        backoff.restore(failingAtCursor);
      }
      arrived();
    }

    private void remembered() {
      int size = invalid.size();
      invalidRemembered.set(size);
      peakInvalidRemembered.accumulateAndGet(size, Math::max);
    }

    /** Forgets the Flows deferred this round that {@code read} doesn't have: those of a page passed, or gone. */
    private void forgetInvalidAllBut(Page read) {
      if (invalid.isEmpty() && failing.isEmpty()) {
        return;
      }
      Set<String> present = new HashSet<>();
      for (Row row : read.candidates) {
        present.add(row.getString("flow_id"));
      }
      invalid.retainAll(present);
      failing.retainAll(present);
      remembered();
    }

    /** {@code row} is being tried, rather than skipped. */
    void attempted(Row row) {
      attempts++;
      // Tried as soon as next() returns it, with nothing looked at in between
      Page current = page;
      if (adaptivePeers != null && current != null && returnedAt >= current.preferred) {
        fallbackAttempts.incrementAndGet();
      }
      if (refreshCandidatesAfter != Builder.NO_REFRESH) {
        attemptsAtCursor++;
        tried.add(row.getLong("flow_key"));
        peakRemembered.accumulateAndGet(tried.size(), Math::max);
      }
    }

    /** Forgets the keys tried that {@code read} doesn't have: one pass over it, whatever was tried. */
    private void forgetAllBut(Page read) {
      if (tried.isEmpty()) {
        return;
      }
      Set<Long> kept = new HashSet<>();
      for (Row row : read.candidates) {
        long key = row.getLong("flow_key");
        if (tried.contains(key)) {
          kept.add(key);
        }
      }
      tried = kept;
    }

    @Override
    public boolean hasNext() {
      // With refreshCandidatesAfter, once the cursor's budget is spent, the page is used up as last read; adaptive
      // pick-up never counts one, and reads again after every batch
      return (attempts < batchLimit || attemptsAtCursor >= pickUpPageSize)
          && hasLeft();
    }

    @Override
    public Row next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      Row row = Objects.requireNonNull(next);
      next = null;
      returnedAt = lookedAt - 1;
      return row;
    }

    /** Whether the page has candidates this round hasn't tried. */
    private boolean hasLeft() {
      while (next == null && rest.hasNext()) {
        Row row = rest.next();
        lookedAt++;
        if (tried.isEmpty() || !tried.contains(row.getLong("flow_key"))) {
          next = row;
        }
      }
      return next != null;
    }
  }

  /** An adaptive batch's figures at its start, for its {@link ClusterObserver.PickUpBatch}. */
  private record BatchTracking(Kind read, int visible, int planned, long acquisitionsBefore) {}

  /** A page of candidates, in the order to try them in, and where it ended, as read. */
  private static final class Page {
    final Iterable<Row> candidates;
    final int size;
    /** How many of {@link #candidates}, from the first, are the executor's preferred; the rest are fallback. */
    final int preferred;
    /** Whether it had all the rows it could: there may be more after it. */
    final boolean full;
    /** The due time and key of the last row as read; null if there was none. */
    @Nullable final LocalDateTime lastDue;
    final long lastKey;

    Page(Iterable<Row> candidates, int size, int preferred, boolean full, @Nullable Row last) {
      this.candidates = candidates;
      this.size = size;
      this.preferred = preferred;
      this.full = full;
      lastDue = last == null ? null : last.getLocalDateTime("due");
      lastKey = last == null ? 0 : last.getLong("flow_key");
    }

    boolean mayHaveNext() {
      return full && lastDue != null;
    }
  }

  /**
   * Reads the page of candidates after {@code previous}, or the first if it's null.
   *
   * <p>A page's candidates are tried in random order, or in due order: see {@link Builder#shufflePickUpPage}. Either
   * way the next page starts after the last row as read: a cursor from any other row would skip candidates, or read
   * them again.
   */
  private Future<Page> readPage(
      @Nullable Page previous, Kind kind, @Nullable PickUpPeers.Position position) {
    LocalDateTime afterDue = previous == null ? null : previous.lastDue;
    CandidateQuery.Statement page =
        previous == null || afterDue == null
            ? candidateQuery.first()
            : candidateQuery.after(afterDue, previous.lastKey);
    long started = observer.nanoTime();
    Future<RowSet<Row>> query = pool.preparedQuery(page.sql()).execute(page.args());
    if (observer.enabled()) {
      query =
          query.andThen(
              done -> {
                ClusterObserver.CandidatesRead event =
                    new ClusterObserver.CandidatesRead(
                        kind,
                        Duration.ofNanos(Math.max(0, System.nanoTime() - started)),
                        done.succeeded() ? done.result().size() : 0,
                        done.failed() ? Transactions.unwrap(done.cause()) : null);
                observer.call("onCandidatesRead", o -> o.onCandidatesRead(event));
              });
    }
    return query
        .map(
            rows -> {
              Row last = null;
              List<Row> ordered = pageShuffle == null && position == null ? null : new ArrayList<>(rows.size());
              BiConsumer<PickUpPeers.Position, List<String>> reads = adaptiveReads;
              List<String> readIds = reads == null || position == null ? null : new ArrayList<>(rows.size());
              for (Row row : rows) {
                last = row;
                if (ordered != null) {
                  ordered.add(row);
                }
                if (readIds != null) {
                  readIds.add(row.getString("flow_id"));
                }
              }
              if (reads != null && position != null && readIds != null) {
                try {
                  reads.accept(position, readIds);
                } catch (RuntimeException e) {
                  log(Level.WARNING, "The adaptive read listener threw; ignored", e);
                }
              }
              // Without a position, every candidate is preferred: there's no fallback
              int preferred = rows.size();
              if (ordered != null && position != null) {
                preferred = partition.order(position, ordered, pageShuffle == null ? null : pageShuffle.get());
              } else if (ordered != null && pageShuffle != null) {
                Collections.shuffle(ordered, pageShuffle.get());
              }
              return new Page(
                  ordered != null ? ordered : rows, rows.size(), preferred, rows.size() == pickUpPageSize, last);
            });
  }

  /**
   * Reads the page after {@code previous}, reserves and starts acquiring up to {@code capacity} of its candidates,
   * and goes on to the next page while there's capacity left and the page was full.
   */
  private Future<Void> pickUpPage(
      Node current,
      int capacity,
      @Nullable Page previous,
      List<Future<?>> acquisitions,
      @Nullable RoundTracking round) {
    return readPage(previous, previous == null ? Kind.FIRST : Kind.NEXT, null)
        .compose(
            page -> {
              int left = capacity;
              Instant now = Instant.now();
              for (Row row : page.candidates) {
                if (left > 0) {
                  Reservations.Reservation reservation = reserve(row, now);
                  if (reservation != null) {
                    acquisitions.add(acquire(current, reservation, row, round, null));
                    left--;
                  }
                }
              }
              if (round != null) {
                round.read += page.size;
                round.reserved += capacity - left;
                round.capacityFull = left == 0;
              }
              return left > 0 && page.mayHaveNext()
                  ? pickUpPage(current, left, page, acquisitions, round)
                  : Future.<Void>succeededFuture();
            });
  }

  /** Reserves a candidate; null if it's to be skipped: not {@link #eligible}, reserved, or shutting down. */
  @Nullable
  private Reservations.Reservation reserve(Row candidate, Instant now) {
    String flowId = candidate.getString("flow_id");
    return eligible(flowId, now) ? reservations.tryReserve(flowId) : null;
  }

  /** Whether pick-up may try {@code flowId} now: not deferred here, nor run by an execution here. */
  private boolean eligible(String flowId, Instant now) {
    return skipped(flowId, now) == null;
  }

  /**
   * Why pick-up may not try {@code flowId} now, before reserving it: deferred after a failed resume or as an invalid
   * record (C), deferred as its acquisitions keep failing (per-Flow deferral), or run by an execution here; null if
   * it may. An expired deferral is forgotten.
   */
  @Nullable
  private Skip skipped(String flowId, Instant now) {
    Instant until = unresumableUntil.get(flowId);
    if (until != null) {
      if (now.isBefore(until)) {
        return Skip.UNUSABLE;
      }
      unresumableUntil.remove(flowId, until);
    }
    Long failingTill = failingUntil.get(flowId);
    if (failingTill != null) {
      if (System.nanoTime() - failingTill < 0) {
        return Skip.FAILING;
      }
      failingUntil.remove(flowId, failingTill);
    }
    return liveExecutions.containsKey(flowId) ? Skip.HERE : null;
  }

  /**
   * Acquires a reserved Flow, and runs it. One transaction: F-Locker's lock of the Flow's resource with this node's
   * lock, and the Flow's row, read {@code FOR UPDATE}, not final. A Flow that was never acquired has no resource: it's
   * created, locked already, and then the row must still be SUBMITTED, so a Flow that ran never gets a new resource,
   * whose generations would start over. Of several creating it, one commits: the others find the key taken, or on
   * Galera fail certification. No fence of the Ephemra node: the lock
   * stands for it (see "Acquiring" in the README). Never fails: a Flow that can't be acquired is left to others, or
   * the next round. Completes with its outcome once an acquired Flow is on its way, not once it has run.
   */
  private Future<ClusterObserver.Acquisition.Outcome> acquire(
      Node current,
      Reservations.Reservation reservation,
      Row candidate,
      @Nullable RoundTracking round,
      @Nullable RoundCandidates candidates) {
    long flowKey = candidate.getLong("flow_key");
    boolean first = !CandidateQuery.hasResource(candidate);
    long started = observer.nanoTime();
    AtomicReference<OwnershipToken> tentative = new AtomicReference<>();
    // The Flow's start, if the transaction writes its BEFORE_FLOW checkpoint too
    AtomicReference<EarlyStart> early = new AtomicReference<>();
    int outstanding = acquiring.incrementAndGet();
    peakAcquiring.accumulateAndGet(outstanding, Math::max);
    if (round != null) {
      round.peakAcquiring.accumulateAndGet(outstanding, Math::max);
    }
    return GuardedTransactions.run(
            pool,
            OP_ACQUIRE,
            transactionObserver,
            tx ->
                // A Flow's resource has no children: only this creates any, without parents
                claim(tx, flowKey, current.lockId(), first)
                    .compose(
                        generation -> {
                          if (generation.isEmpty()) {
                            // Failed, not returned: the transaction then ends with a ROLLBACK, not a guarded COMMIT
                            return Future.failedFuture(NotAcquiredException.INSTANCE);
                          }
                          tentative.set(new OwnershipToken(flowKey, current.lockId(), generation.getAsLong()));
                          return store.getForUpdate(tx, flowKey);
                        })
                    .compose(stored -> acquirable(stored.orElse(null), reservation.flowId, first))
                    .compose(stored -> withFirstCheckpoint(tx, flowKey, stored, early)))
        .transform(
            acquired -> {
              acquiring.decrementAndGet();
              OwnershipToken token = tentative.get();
              boolean committed = acquired.succeeded() && token != null;
              ClusterObserver.Acquisition.Outcome outcome =
                  committed ? ClusterObserver.Acquisition.Outcome.ACQUIRED : acquisitionOutcome(acquired.cause());
              ClusterObserver.Acquisition.FailureClass failureClass =
                  outcome == ClusterObserver.Acquisition.Outcome.FAILED ? failureClass(acquired.cause()) : null;
              if (countsAsFailing(outcome)) {
                failedAcquisitions.incrementAndGet();
              }
              if (adaptivePeers != null) {
                // Before the batch settles: the next read skips what's deferred
                afterAttempt(reservation.flowId, outcome, failureClass, acquired.cause(), candidates);
              }
              // Only a committed acquisition's start uses it; one not committed is dropped
              EarlyStart start = committed ? early.get() : null;
              if (round != null && committed) {
                round.acquired.incrementAndGet();
              }
              if (observer.enabled()) {
                ClusterObserver.Acquisition event =
                    new ClusterObserver.Acquisition(
                        reservation.flowId,
                        outcome,
                        Duration.ofNanos(Math.max(0, System.nanoTime() - started)),
                        committed ? null : Transactions.unwrap(acquired.cause()),
                        early.get() != null
                            && (committed || outcome == ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN),
                        failureClass);
                observer.call("onAcquisition", o -> o.onAcquisition(event));
              }
              if (committed && token != null) {
                acquisitions.incrementAndGet();
                resume(reservation, token, acquired.result(), start);
              } else if (acquired.cause() instanceof CommitOutcomeUnknownException && token != null) {
                // Maybe acquired: release exactly the tentative token, then the reservation
                reservations.uncertain(reservation, token);
                settle(reservation, true, ClusterObserver.Release.Reason.UNKNOWN_OUTCOME_RECOVERY);
              } else {
                removeReservation(reservation);
              }
              return Future.succeededFuture(outcome);
            });
  }

  /**
   * {@code stored}, after writing its BEFORE_FLOW checkpoint in the acquisition's transaction {@code tx}, if it can
   * be: the executor writes them, the Flow is SUBMITTED, and {@link FlowerPersistence#prepareStart} prepares its start,
   * whose checkpoint the store accepts. Its start goes to {@code early}. Otherwise nothing is written, and the Flow is
   * started as usual once acquired: a Flow that can't be reconstructed is then refused by its resume, as without this.
   * A database error of the write fails the transaction.
   */
  private Future<StoredFlow> withFirstCheckpoint(
      SqlConnection tx, long flowKey, StoredFlow stored, AtomicReference<EarlyStart> early) {
    early.set(null);
    if (!firstCheckpointInAcquisition || stored.status() != FlowStatus.SUBMITTED) {
      return Future.succeededFuture(stored);
    }
    PreparedStart start;
    try {
      start = persistence.prepareStart(stored).orElse(null);
    } catch (RuntimeException e) {
      // E.g. it can't be reconstructed: its resume refuses it, as it would without this
      return Future.succeededFuture(stored);
    }
    if (start == null || !MySqlFlowStore.acceptsFirstCheckpoint(start)) {
      return Future.succeededFuture(stored);
    }
    return store.saveFirstCheckpoint(tx, flowKey, start)
        .map(
            version -> {
              early.set(new EarlyStart(start, version));
              return stored;
            });
  }

  /** A Flow's start, and the version its BEFORE_FLOW checkpoint was written at in the acquisition's transaction. */
  record EarlyStart(PreparedStart start, long version) {}

  /** Locks the Flow's resource, creating it if it's its first acquisition; empty if another executor has it. */
  private Future<OptionalLong> claim(SqlConnection tx, long flowKey, long lockId, boolean first) {
    return first ? flocker.createLockedLeaf(tx, flowKey, lockId) : flocker.tryLockLeaf(tx, flowKey, lockId);
  }

  /**
   * The row of the Flow just locked, if it may be run; otherwise fails, which rolls the lock back.
   *
   * @param first whether its resource was just created: then only if it never ran. The candidate was read as such, but
   *     it may have run and finished since, which deleted its resource. One that ran and isn't final has a record that
   *     can't be used: {@link InvalidFlowRecordException}. Found only here, on a Flow read as SUBMITTED: pick-up never
   *     reads a RUNNING Flow without its resource (its query joins the resource), so such a Flow isn't found at all.
   */
  static Future<StoredFlow> acquirable(@Nullable StoredFlow stored, String flowId, boolean first) {
    if (stored == null || stored.status().isFinal() || !stored.flowId().equals(flowId)) {
      return Future.failedFuture(new NotRunningException(flowId));
    }
    if (first && stored.status() != FlowStatus.SUBMITTED) {
      Checkpoint at = stored.at();
      return Future.failedFuture(
          new InvalidFlowRecordException(
              flowId,
              at == null ? null : at.name(),
              "it ran before, but its F-Locker resource is missing: it isn't created anew, as an earlier owner's token"
                  + " might match it",
              null));
    }
    return Future.succeededFuture(stored);
  }

  /**
   * Another execution holds the Flow, or finished it, since the round read it. Expected, and frequent under
   * contention: one instance, without a stack trace, and immutable.
   */
  static final class NotAcquiredException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    static final NotAcquiredException INSTANCE = new NotAcquiredException();

    private NotAcquiredException() {
      super("The Flow is held by another executor, or finished", null, false, false);
    }
  }

  /** The Flow an acquisition locked is final, or isn't the one reserved: finished or failed since it was read. */
  private static final class NotRunningException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    NotRunningException(String flowId) {
      super("Flow " + flowId + " can't be run: it's finished, failed or gone");
    }
  }

  /** How an acquisition that failed with {@code error} ended. */
  static ClusterObserver.Acquisition.Outcome acquisitionOutcome(Throwable error) {
    Throwable cause = Transactions.unwrap(error);
    if (cause instanceof CommitOutcomeUnknownException) {
      return ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN;
    }
    if (cause instanceof NotAcquiredException) {
      return ClusterObserver.Acquisition.Outcome.TAKEN_BY_ANOTHER;
    }
    if (cause instanceof LockNotFoundException) {
      return ClusterObserver.Acquisition.Outcome.LOCK_GONE;
    }
    if (cause instanceof NotRunningException) {
      return ClusterObserver.Acquisition.Outcome.NOT_RUNNING;
    }
    ClusterObserver.RetryReason reason = retryReason(cause);
    if (reason == ClusterObserver.RetryReason.DEADLOCK_OR_CERTIFICATION
        || reason == ClusterObserver.RetryReason.SNAPSHOT_CONFLICT
        || reason == ClusterObserver.RetryReason.HIDDEN_ROLLBACK) {
      return ClusterObserver.Acquisition.Outcome.CONFLICT;
    }
    return ClusterObserver.Acquisition.Outcome.FAILED;
  }

  /**
   * What kind of failure an acquisition that ended {@code FAILED} with {@code error} was: by its type, never its
   * message. A pool that timed out says so only in its message: it's {@code UNCLASSIFIED}.
   */
  static ClusterObserver.Acquisition.FailureClass failureClass(Throwable error) {
    Throwable cause = Transactions.unwrap(error);
    if (cause instanceof InvalidFlowRecordException) {
      return ClusterObserver.Acquisition.FailureClass.INVALID_RECORD;
    }
    if (cause instanceof MySQLException || cause instanceof ClosedConnectionException || cause instanceof IOException) {
      return ClusterObserver.Acquisition.FailureClass.INFRASTRUCTURE;
    }
    return ClusterObserver.Acquisition.FailureClass.UNCLASSIFIED;
  }

  /**
   * Whether an acquisition so ended makes a batch without a win a failing one: nothing shows that another executor
   * got anywhere with it.
   */
  static boolean countsAsFailing(ClusterObserver.Acquisition.Outcome outcome) {
    return outcome == ClusterObserver.Acquisition.Outcome.FAILED
        || outcome == ClusterObserver.Acquisition.Outcome.CONFLICT
        || outcome == ClusterObserver.Acquisition.Outcome.OUTCOME_UNKNOWN;
  }

  /**
   * Adaptive: what an acquisition's outcome does to its Flow's deferrals here.
   *
   * <ul>
   *   <li>{@code FAILED}, an invalid record: deferred by C at once, its streak dropped
   *   <li>{@code FAILED} otherwise: one more failure in its streak; from the second in a row, deferred for {@link
   *       Builder#FAILING_DEFERRAL} ({@link #failedHere})
   *   <li>{@code ACQUIRED}, {@code TAKEN_BY_ANOTHER}, {@code NOT_RUNNING}: its streak cleared, as it was acquired, here
   *       or elsewhere, or finished
   *   <li>{@code CONFLICT}, {@code OUTCOME_UNKNOWN}, {@code LOCK_GONE}: its streak kept as it is. A conflict means
   *       another writer is active on the Flow; an unknown outcome's reservation covers it until recovery; a lock gone
   *       is the membership's
   * </ul>
   */
  private void afterAttempt(
      String flowId,
      ClusterObserver.Acquisition.Outcome outcome,
      @Nullable ClusterObserver.Acquisition.FailureClass failureClass,
      @Nullable Throwable cause,
      @Nullable RoundCandidates candidates) {
    if (failureClass == ClusterObserver.Acquisition.FailureClass.INVALID_RECORD) {
      invalidAcquisitions.incrementAndGet();
      deferInvalidRecord(flowId, Objects.requireNonNull(cause));
      failureStreaks.remove(flowId);
      if (candidates != null) {
        candidates.foundInvalid(flowId);
      }
      return;
    }
    switch (outcome) {
      case ACQUIRED, TAKEN_BY_ANOTHER, NOT_RUNNING -> failureStreaks.remove(flowId);
      case FAILED -> failedHere(flowId, Objects.requireNonNull(failureClass), candidates);
      case CONFLICT, OUTCOME_UNKNOWN, LOCK_GONE -> failureStreaks.computeIfPresent(flowId, (id, s) -> s.settled());
    }
  }

  /** P4: an attempt on {@code flowId} starts: its streak, if it has one, is in flight until the attempt ends. */
  private void attemptStarting(String flowId) {
    if (!failureStreaks.isEmpty()) {
      long now = System.nanoTime();
      failureStreaks.computeIfPresent(flowId, (id, s) -> s.attempting(now));
    }
  }

  /**
   * Per-Flow deferral: {@code flowId}'s acquisition failed here, as {@code failureClass}. A streak that's been quiet for
   * {@link Builder#FAILURE_STREAK_EXPIRY} when this attempt started starts over. From its {@link #FAILURES_TO_DEFER}th failure in a row, the Flow
   * is skipped here for {@link Builder#FAILING_DEFERRAL}; the streak outlives the deferral, so once it expires, the
   * next failure defers the Flow again.
   */
  private void failedHere(
      String flowId, ClusterObserver.Acquisition.FailureClass failureClass, @Nullable RoundCandidates candidates) {
    long now = System.nanoTime();
    // P4: measured to this attempt's start, so a failure that takes longer than the expiry doesn't start it over
    FailureStreak streak =
        failureStreaks.compute(
            flowId,
            (id, last) ->
                new FailureStreak(
                    last == null
                            || (last.attempting() ? last.attemptNanos() : now) - last.lastNanos() > streakExpiryNanos
                        ? 1
                        : last.failures() + 1,
                    now));
    peakFailureStreaks.accumulateAndGet(failureStreaks.size(), Math::max);
    if (streak.failures() < FAILURES_TO_DEFER || failingDeferralNanos == 0) {
      return;
    }
    failingUntil.put(flowId, now + failingDeferralNanos);
    peakFailingDeferred.accumulateAndGet(failingUntil.size(), Math::max);
    flowDeferrals.incrementAndGet();
    if (candidates != null) {
      candidates.foundFailing(flowId);
    }
    if (observer.enabled()) {
      ClusterObserver.FlowDeferral event =
          new ClusterObserver.FlowDeferral(
              flowId, streak.failures(), Duration.ofNanos(failingDeferralNanos), failureClass);
      observer.call("onFlowDeferred", o -> o.onFlowDeferred(event));
    }
    log(Level.FINE, "Flow " + flowId + " failed " + streak.failures() + " times in a row here; skipped for a while");
  }

  /**
   * P3: a round skipped Flows E deferred, {@code skipped}, and ended. A deferral's expiry makes its Flow eligible, but
   * starts nothing, so with a long poll interval it would wait for the poll: requests a round for them instead. At
   * once if one of them is eligible already, as its deferral expired while the round still skipped it; otherwise at
   * the earliest of their expiries. Only the round's own: a deferral whose Flow isn't read here any more, e.g. as
   * another executor took it, doesn't count, expired or not. The round requested skips none of those eligible, so
   * they're tried, and deferred again at once if they fail again: no burst of rounds.
   *
   * <p>One pending at a time: one that would come earlier replaces it, and the round it starts schedules the next.
   * Only for {@code current} while it's the node: a round that ends after its membership was lost schedules nothing,
   * and a wake-up pending for another instance is replaced. Cancelled by a loss and at shutdown ({@link
   * #cancelExpiryWake}).
   */
  private void wakeAtExpiry(Node current, Set<String> skipped) {
    long now = System.nanoTime();
    long earliest = Long.MAX_VALUE;
    for (String flowId : skipped) {
      Long until = failingUntil.get(flowId);
      if (until == null || now - until >= 0) {
        earliest = 0;
        break;
      }
      earliest = Math.min(earliest, until - now);
    }
    // One more millisecond, so the deferral is over when the round reads
    long delayMillis = MILLIS.convert(earliest, TimeUnit.NANOSECONDS) + 1;
    synchronized (expiryWakeLock) {
      // Under the lock: a loss clears the node, then cancels under it, so either this sees it, or the cancel sees this
      if (reservations.isClosed() || !current.equals(requestedAs.get())) {
        return;
      }
      long at = now + MILLIS.toNanos(delayMillis);
      if (expiryWake != null) {
        if (current.equals(expiryWakeNode) && expiryWakeAt - at <= 0) {
          return;
        }
        expiryWake.cancel(false);
        expiryWake = null;
      }
      try {
        ScheduledFuture<?>[] self = new ScheduledFuture<?>[1];
        Runnable wake =
            () -> {
              synchronized (expiryWakeLock) {
                if (expiryWake != self[0]) {
                  return;
                }
                expiryWake = null;
                expiryWakeNode = null;
              }
              if (current.equals(requestedAs.get()) && !reservations.isClosed()) {
                requestPickUp();
              }
            };
        self[0] = timer.schedule(wake, delayMillis, MILLIS);
        expiryWake = self[0];
        expiryWakeNode = current;
        expiryWakeAt = at;
      } catch (RejectedExecutionException e) {
        // Shut down
      }
    }
  }

  /** Cancels the pending round at a deferral's expiry: at a membership loss, and at shutdown. */
  private void cancelExpiryWake() {
    synchronized (expiryWakeLock) {
      if (expiryWake != null) {
        expiryWake.cancel(false);
        expiryWake = null;
        expiryWakeNode = null;
      }
    }
  }

  /** For tests: whether a round at a deferral's expiry is pending. */
  boolean expiryWakePending() {
    synchronized (expiryWakeLock) {
      return expiryWake != null;
    }
  }

  /**
   * Per-Flow deferral: forgets expired deferrals, and streaks quiet for {@link Builder#FAILURE_STREAK_EXPIRY} whose
   * Flow isn't deferred, also of Flows not read here again. At reads, at most once per {@link
   * Builder#FAILING_PURGE_INTERVAL} ({@code whenDue}); and at each sweep.
   */
  private void purgeFailing(boolean whenDue) {
    if (failingUntil.isEmpty() && failureStreaks.isEmpty()) {
      return;
    }
    long now = System.nanoTime();
    long last = lastFailingPurge.get();
    if (whenDue && (now - last < failingPurgeNanos || !lastFailingPurge.compareAndSet(last, now))) {
      return;
    }
    failingUntil.values().removeIf(until -> now - until >= 0);
    // Not a streak whose attempt is in flight (P4): its failure would start it over
    failureStreaks
        .entrySet()
        .removeIf(
            e -> !e.getValue().attempting()
                && now - e.getValue().lastNanos() > streakExpiryNanos
                && !failingUntil.containsKey(e.getKey()));
  }

  /**
   * REL-01 C: {@code flowId}'s record can't be used, and every attempt would fail alike until it's repaired: pick-up
   * here skips it for {@link #unresumableBackoff}, as it does a Flow it couldn't resume. Other executors find it for
   * themselves, each at the cost of an attempt.
   */
  private void deferInvalidRecord(String flowId, Throwable error) {
    Instant until = Instant.now().plus(unresumableBackoff);
    unresumableUntil.put(flowId, until);
    log(
        Level.WARNING,
        "Flow " + flowId + "'s record can't be used; not picked up here again before " + until,
        Transactions.unwrap(error));
  }

  /**
   * Forgets the deferrals that have expired, also of Flows not read here again, e.g. as another executor finished
   * them: what's kept is at most what was deferred in one {@link #unresumableBackoff}.
   */
  private void forgetExpiredDeferrals() {
    Instant now = Instant.now();
    unresumableUntil.values().removeIf(until -> !now.isBefore(until));
  }

  /**
   * Runs an acquired Flow: starts it from {@code start}, whose BEFORE_FLOW checkpoint the acquisition committed, or
   * else resumes {@code stored}, or starts it if it's SUBMITTED.
   */
  private void resume(
      Reservations.Reservation reservation, OwnershipToken token, StoredFlow stored, @Nullable EarlyStart start) {
    if (!reservations.publish(reservation, token)) {
      // Shutting down: no work starts from it
      settle(reservation, true, ClusterObserver.Release.Reason.SHUTDOWN);
      return;
    }
    ClusterExecutionContext execution = new ClusterExecutionContext(this, reservation);
    try {
      // Its end releases the Flow, or not if it finishes it
      onExecution.accept(
          start != null ? start.start().start(start.version(), execution) : persistence.resume(stored, execution));
    } catch (FlowResumeException e) {
      // Ended by the refusal, so released
      if (isAlreadyRunning(e)) {
        // Temporary, not the Flow's fault: an execution of this process still runs it, without its ownership
        // (gone, so its next write fails, and it ends). Not deferred: pick-up skips the Flow until it ends.
        log(Level.INFO, "Flow " + stored.flowId() + " is still run here by an earlier execution; released");
        return;
      }
      // It can't be rebuilt here: not picked up again by this process for a while, nor retried in a loop
      unresumableUntil.put(stored.flowId(), Instant.now().plus(unresumableBackoff));
      try {
        onUnresumable.accept(stored, e);
      } catch (RuntimeException reportFailed) {
        log(Level.WARNING, "onUnresumable threw; ignored", reportFailed);
      }
    } catch (RuntimeException e) {
      log(Level.WARNING, "Resuming Flow " + stored.flowId() + " failed", e);
      settle(reservation, true, ClusterObserver.Release.Reason.RESUME_FAILED);
    }
  }

  /** Whether the engine refused the resume because a Flow with its FlowId is running: a typed refusal. */
  static boolean isAlreadyRunning(Throwable error) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof FlowAlreadyRunningException) {
        return true;
      }
    }
    return false;
  }

  // ---------------- Internal: sweep ----------------

  /**
   * Forgets expired deferrals, then releases Flows this process's lock holds that no reservation covers: releases
   * given up, bookkeeping lost. The
   * rows are read first, the registry checked after: any acquisition that could have produced a row read took its
   * reservation before the row existed.
   */
  void sweep() {
    forgetExpiredDeferrals();
    purgeFailing(false);
    Node current = currentNode();
    if (current == null || reservations.isClosed() || !sweeping.compareAndSet(false, true)) {
      return;
    }
    pool.preparedQuery(sweepSql)
        .execute(Tuple.of(current.lockId()))
        .compose(
            rows -> {
              List<Future<Void>> releases = new ArrayList<>();
              for (Row row : rows) {
                Reservations.Reservation reservation = reservations.tryReserve(row.getString("flow_id"));
                if (reservation == null) {
                  continue;
                }
                // By position, in sweepSql: the columns' names are F-Locker's
                OwnershipToken orphan = new OwnershipToken(row.getLong(0), current.lockId(), row.getLong(1));
                log(Level.INFO, "Sweep: releasing " + reservation.flowId + ", held without an execution");
                releases.add(
                    release(reservation.flowId, orphan, ClusterObserver.Release.Reason.SWEEP)
                        .onComplete(done -> removeReservation(reservation)));
              }
              return Future.join(releases);
            })
        .onComplete(
            done -> {
              sweeping.set(false);
              if (done.failed()) {
                log(Level.WARNING, "Sweep failed", done.cause());
              }
            });
  }

  // ---------------- Shutdown ----------------

  /**
   * Shuts down, in the order of "Shutdown" in flower-persistence-mysql's docs/design.md:
   *
   * <ol>
   *   <li>closes the reservations: no more pick-ups, and an acquisition committing from now on is
   *       released rather than started;
   *   <li>stops the Flows' scheduler, and waits for it to terminate: no execution starts a write after that;
   *   <li>drains the reservations, with the database still needed: waits for acquisitions in flight to settle, and
   *       releases the Flows of executions that haven't ended, up to the drain timeout;
   *   <li>closes this process's Ephemra node, and waits for it: its loss hook releases whatever is left;
   *   <li>stops Ephemra's engine.
   * </ol>
   *
   * <p>Close the pool only once a returned future completes successfully. One fails with {@link
   * IncompleteShutdownException} if the node didn't close within twice the drain timeout: it may still be closing,
   * with its loss hook needing the database. Call {@code shutdown()} again to wait for it anew: once the close
   * completes, Ephemra's engine is stopped, and every call returns a future completing successfully. If the close
   * failed, every call fails. Safe to call any number of times, from any thread, also before {@link #start()}:
   * then the executor can't be started any more.
   */
  public CompletableFuture<Void> shutdown() {
    boolean first;
    synchronized (lifecycle) {
      first = !shuttingDown;
      shuttingDown = true;
      if (first) {
        shutdownStarted = observer.nanoTime();
      }
    }
    if (first) {
      // Outside the lock, worker first: failing ready runs the application's callbacks, which may call shutdown()
      // and wait for it
      Thread thread = new Thread(this::runShutdown, "flower-cluster-shutdown");
      thread.setDaemon(true);
      thread.start();
      // A start() still waiting for the node never gets it now
      ready.completeExceptionally(new IllegalStateException("The executor was shut down before it was ready"));
    }
    // Each call waits for the node's close anew: a later call sees a close that completed after an earlier timeout
    return closing.thenCompose(ignored -> withCloseTimeout(terminated));
  }

  /** {@code terminated}, failing with {@link IncompleteShutdownException} if it isn't done within the close timeout. */
  private CompletableFuture<Void> withCloseTimeout(CompletableFuture<Void> terminated) {
    Duration closeTimeout = drainTimeout.multipliedBy(2);
    CompletableFuture<Void> result = new CompletableFuture<>();
    CompletableFuture<Void> unused =
        terminated
          .copy()
          .orTimeout(closeTimeout.toMillis(), MILLIS)
          .whenComplete(
              (done, error) -> {
                if (error == null) {
                  result.complete(null);
                  return;
                }
                Throwable cause = Transactions.unwrap(error);
                result.completeExceptionally(
                    cause instanceof TimeoutException
                        ? new IncompleteShutdownException(
                            "This executor's Ephemra node didn't close within " + closeTimeout + ": keep the pool"
                                + " open, as its loss hook may still be releasing Flows; call shutdown() again to"
                                + " wait for it",
                            cause)
                        : cause);
              });
    return result;
  }

  private void runShutdown() {
    try {
      drain();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log(Level.WARNING, "Shutdown interrupted while draining; closing the node", e);
    } catch (RuntimeException e) {
      log(Level.WARNING, "Draining failed; closing the node", e);
    }
    cancelExpiryWake();
    timer.shutdownNow();
    giveUpPendingRetries();
    EphemeralNode ephemeral;
    synchronized (lifecycle) {
      ephemeral = ephemeralNode;
    }
    // Before the close: its callback may run at once, on this thread
    long closeStarted = observer.nanoTime();
    CompletableFuture<Void> closed;
    try {
      closed = ephemeral == null ? CompletableFuture.completedFuture(null) : ephemeral.close();
    } catch (RuntimeException e) {
      closed = CompletableFuture.failedFuture(e);
    }
    // Off Ephemra's threads, as it stops Ephemra's engine
    CompletableFuture<Void> unused =
        closed.whenCompleteAsync(
          (done, error) -> {
            // Only once the node closed, however long it took: its wrap-up and loss hook run on Ephemra's engine
            ephemraEngine.shutdownScheduler();
            shutdownPhase(
                ClusterObserver.ShutdownPhase.Phase.NODE_CLOSED,
                error == null && observer.nanoTime() - closeStarted <= drainTimeout.multipliedBy(2).toNanos(),
                error == null ? null : Transactions.unwrap(error));
            if (error == null) {
              terminated.complete(null);
            } else {
              terminated.completeExceptionally(
                  new IncompleteShutdownException(
                      "Closing this executor's Ephemra node failed: its Flows are released once voters delete it",
                      Transactions.unwrap(error)));
            }
          });
    closing.complete(null);
  }

  /**
   * Closes the reservations, stops the Flows' scheduler, and settles the reservations, each step bounded by the
   * drain timeout.
   */
  private void drain() throws InterruptedException {
    reservations.close();
    flowScheduler.shutdownNow();
    boolean terminated = flowScheduler.awaitTermination(drainTimeout.toMillis(), TimeUnit.MILLISECONDS);
    if (!terminated) {
      log(Level.WARNING, "The Flows' scheduler didn't terminate within " + drainTimeout);
    }
    shutdownPhase(ClusterObserver.ShutdownPhase.Phase.SCHEDULER_STOPPED, terminated, null);
    long deadline = System.nanoTime() + drainTimeout.toNanos();
    while (true) {
      for (Reservations.Reservation reservation : reservations.snapshot()) {
        // LIVE ones are executions that won't run again; UNCERTAIN ones are released by their recovery too, and
        // only once. PENDING ones settle on their own, as their acquisitions complete.
        if (reservations.state(reservation) != Reservations.State.PENDING) {
          settle(reservation, true, ClusterObserver.Release.Reason.SHUTDOWN);
        } else if (reservations.token(reservation) != null) {
          // Committed while closing, published for release
          settle(reservation, true, ClusterObserver.Release.Reason.SHUTDOWN);
        }
      }
      long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
      if (left <= 0 || reservations.awaitEmpty(Math.min(left, 100))) {
        break;
      }
    }
    if (reservations.size() > 0) {
      log(
          Level.WARNING,
          reservations.size() + " reservations not settled within " + drainTimeout + ": left to the node's release");
    }
    shutdownPhase(ClusterObserver.ShutdownPhase.Phase.DRAINED, reservations.size() == 0, null);
  }

  private void shutdownPhase(
      ClusterObserver.ShutdownPhase.Phase phase, boolean completed, @Nullable Throwable failure) {
    if (observer.enabled()) {
      ClusterObserver.ShutdownPhase event =
          new ClusterObserver.ShutdownPhase(
              phase,
              completed,
              reservations.size(),
              Duration.ofNanos(Math.max(0, System.nanoTime() - shutdownStarted)),
              failure);
      observer.call("onShutdownPhase", o -> o.onShutdownPhase(event));
    }
  }

  // ---------------- Builder ----------------

  /** Builds a {@link ClusterExecutor}. */
  public static final class Builder {
    private final Pool pool;
    private final String executorId;
    private ClusterTables tables = ClusterTables.DEFAULT;
    private List<Class<?>> flowTypes = List.of();
    private EphemraConfig ephemraConfig = EphemraConfig.DEFAULTS;
    private boolean voting = true;
    private int threads = TaskCheckingExecutor.DEFAULT_CORE_POOL_SIZE;
    private Duration pollInterval = Duration.ofSeconds(1);
    private Duration sweepInterval = SWEEP_INTERVAL;
    private Duration drainTimeout = Duration.ofSeconds(30);
    private Duration unresumableBackoff = Duration.ofMinutes(5);
    /** {@link #sweepInterval}'s default. */
    static final Duration SWEEP_INTERVAL = Duration.ofMinutes(1);
    /** {@link #shufflePickUpPage}'s default. */
    static final boolean SHUFFLE_PICK_UP_PAGE = true;
    /** {@link #maxConcurrentAcquisitions}'s default: no limit. */
    static final int UNLIMITED_ACQUISITIONS = 0;
    /** {@link #refreshCandidatesAfter}'s default: pages aren't read again. */
    static final int NO_REFRESH = 0;

    private int maxRunning = 1_000;
    private int releaseAttempts = 10;
    private int pickUpPageSize = 100;
    private boolean shufflePickUpPage = SHUFFLE_PICK_UP_PAGE;
    private int maxConcurrentAcquisitions = UNLIMITED_ACQUISITIONS;
    private int refreshCandidatesAfter = NO_REFRESH;
    static final int ADAPTIVE_CONCURRENCY = 5;
    @Nullable private PickUpPeers adaptivePeers;
    private double adaptiveOffset = -0.5;
    /** Asked for each page: a {@link ThreadLocalRandom} belongs to the thread using it. */
    private Supplier<? extends Random> pageRandom = ThreadLocalRandom::current;
    private PickUpPartition partition = PickUpPartition.INTERLEAVED;
    /** Adaptive failure backoff's first wait (REL-01 A): about an acquisition's round trip. */
    static final Duration FIRST_FAILURE_WAIT = Duration.ofMillis(10);
    /** Per-Flow deferral: how long a Flow that failed here twice or more in a row is skipped. */
    static final Duration FAILING_DEFERRAL = Duration.ofSeconds(2);
    /** Per-Flow deferral: how long a Flow's streak of failures lasts without another, unless it's deferred. */
    static final Duration FAILURE_STREAK_EXPIRY = Duration.ofSeconds(10);
    /** Per-Flow deferral: the most often reads purge expired deferrals and stale streaks. */
    static final Duration FAILING_PURGE_INTERVAL = Duration.ofSeconds(1);

    private Duration firstFailureWait = FIRST_FAILURE_WAIT;
    private Duration failingDeferral = FAILING_DEFERRAL;
    private Duration failureStreakExpiry = FAILURE_STREAK_EXPIRY;
    private Duration failingPurgeInterval = FAILING_PURGE_INTERVAL;
    private boolean countSkippedRows;
    private boolean eligibleBatchSizing = true;
    @Nullable private BiConsumer<PickUpPeers.Position, List<String>> adaptiveReads;
    private Consumer<FlowFuture<?>> onExecution = execution -> {};
    private Set<Checkpoint> checkpoints = FlowerPersistence.DEFAULT_CHECKPOINTS;
    private boolean mergeLastStepSave = true;
    private boolean firstCheckpointInAcquisition = true;
    private Clock clock = Clock.systemUTC();
    private RetryPolicy retry = RetryPolicy.DEFAULT;
    @Nullable private Pool heartbeatPool;
    private TransactionObserver transactionObserver = TransactionObserver.NONE;
    private ClusterObserver clusterObserver = ClusterObserver.NONE;
    private EphemraObserver ephemraObserver = EphemraObserver.NONE;
    private EphemraStoreObserver ephemraStoreObserver = EphemraStoreObserver.NONE;
    private FlowStoreObserver flowStoreObserver = FlowStoreObserver.NONE;
    private BiConsumer<StoredFlow, FlowResumeException> onUnresumable =
        (stored, error) ->
            log(Level.WARNING, "Flow " + stored.flowId() + " can't be resumed here; released", error);

    private Builder(Pool pool, String executorId) {
      this.pool = Objects.requireNonNull(pool, "pool");
      this.executorId = Objects.requireNonNull(executorId, "executorId");
    }

    /**
     * A pool of its own for Ephemra's establishment of this executor's node and its heartbeats; by default, they
     * share the executor's pool. Under load, Flow work can hold every connection of a shared pool: a heartbeat then
     * waits for one, and if it waits past the node's local loss deadline ({@code expiryThreshold - safetyMargin}),
     * the executor gives its node up, and its Flows with it. A few connections are enough: a node sends one
     * heartbeat at a time, besides at most {@code maxAbandonedOperations} abandoned ones still running. Use the same
     * database as the executor's pool; on Galera, preferably the same member. The caller owns it, as it does the
     * executor's pool: it configures its connections alike, prepared statement cache included, and closes it after
     * {@link ClusterExecutor#shutdown()}. Everything else, Ephemra's expiry
     * sweep and its delete and loss hooks included, stays on the executor's pool.
     */
    public Builder heartbeatPool(Pool value) {
      heartbeatPool = Objects.requireNonNull(value);
      return this;
    }

    /**
     * Told about each attempt of each transaction the executor runs, in its stores included, once its outcome and its
     * connection's disposition are known: see {@link TransactionObserver} for how it's called, and the {@code OP_}
     * constants of this class and the stores for its labels. None by default.
     */
    public Builder transactionObserver(TransactionObserver value) {
      transactionObserver = Objects.requireNonNull(value);
      return this;
    }

    /**
     * Told about the executor's pick-up rounds, each acquisition and release once with its final outcome, ownership
     * lost under a running execution, and the shutdown's phases: see {@link ClusterObserver}. None by default.
     */
    public Builder clusterObserver(ClusterObserver value) {
      clusterObserver = Objects.requireNonNull(value);
      return this;
    }

    /**
     * Told about the executor's Ephemra node: its establishment and losses, each heartbeat, and, if it votes, its
     * sweep: see {@link EphemraObserver}. None by default.
     */
    public Builder ephemraObserver(EphemraObserver value) {
      ephemraObserver = Objects.requireNonNull(value);
      return this;
    }

    /**
     * Told about each heartbeat, snapshot read and mark write of the executor's Ephemra store, with its connection's
     * checkout timed apart: see {@link EphemraStoreObserver}. None by default.
     */
    public Builder ephemraStoreObserver(EphemraStoreObserver value) {
      ephemraStoreObserver = Objects.requireNonNull(value);
      return this;
    }

    /**
     * Told about each logical write of the executor's Flow store, submissions not among them, once, with its final outcome: see {@link
     * FlowStoreObserver}. A write refused as its execution no longer owns the Flow is {@code REFUSED_BY_HOOK}. None
     * by default.
     */
    public Builder flowStoreObserver(FlowStoreObserver value) {
      flowStoreObserver = Objects.requireNonNull(value);
      return this;
    }

    public Builder tables(ClusterTables value) {
      tables = Objects.requireNonNull(value);
      return this;
    }

    /**
     * The FlowTypes this executor runs: registered on its engine, and picked up. Each must be
     * {@code @Persistent}, with a name the store can hold ({@link MySqlFlowStore#requireValidFlowTypeName}): {@link
     * #build()} refuses one that isn't.
     */
    public Builder flowTypes(Class<?>... value) {
      flowTypes = List.of(value);
      return this;
    }

    /**
     * Ephemra's timings. Its {@code deleteHookVersion} is set to {@link #DELETE_HOOK_VERSION}, and its wrap-up
     * policy to {@code KEEP_WAITING}, which shutdown relies on.
     */
    public Builder ephemraConfig(EphemraConfig value) {
      ephemraConfig = Objects.requireNonNull(value);
      return this;
    }

    /** Whether this executor's node votes on expiring other executors' nodes. Defaults to true. */
    public Builder voting(boolean value) {
      voting = value;
      return this;
    }

    /** The Flows' scheduler threads. */
    public Builder threads(int value) {
      threads = requirePositive(value, "threads");
      return this;
    }

    /** How often to look for Flows to pick up. Defaults to 1 second. */
    public Builder pollInterval(Duration value) {
      pollInterval = requirePositive(value, "pollInterval");
      return this;
    }

    /** How often to sweep Flows held without an execution. Defaults to 1 minute. */
    public Builder sweepInterval(Duration value) {
      sweepInterval = requirePositive(value, "sweepInterval");
      return this;
    }

    /** How long shutdown waits for the scheduler, and then for reservations to settle. Defaults to 30 seconds. */
    public Builder drainTimeout(Duration value) {
      drainTimeout = requirePositive(value, "drainTimeout");
      return this;
    }

    /** How long a Flow that couldn't be resumed here isn't picked up again by this process. Defaults to 5 min. */
    public Builder unresumableBackoff(Duration value) {
      unresumableBackoff = requirePositive(value, "unresumableBackoff");
      return this;
    }

    /** The most Flows this process holds at once: pick-up stops at it. Defaults to 1000. */
    public Builder maxRunning(int value) {
      maxRunning = requirePositive(value, "maxRunning");
      return this;
    }

    /** How many candidates pick-up reads per query; it reads more pages while it has capacity. Defaults to 100. */
    public Builder pickUpPageSize(int value) {
      pickUpPageSize = requirePositive(value, "pickUpPageSize");
      return this;
    }

    /**
     * Whether pick-up tries each page's candidates in random order, rather than in due order, those due together by
     * their row key. Defaults to true. Executors polling together read the same pages, so in due order they try the
     * same Flows at the same time. Shuffled, each page is still tried before the next, but within one a Flow due
     * later may go first. Which one contends less depends on how Flows become due: when 2,000 were due at once, due
     * order did, with no clear difference in throughput (see docs/benchmark-comparison.md). Measure it with your own
     * workload. Changes nothing else: what's read, how much, and how a Flow is acquired and owned are the same.
     */
    public Builder shufflePickUpPage(boolean value) {
      shufflePickUpPage = value;
      return this;
    }

    /**
     * The most acquisitions pick-up has outstanding at once, over all the pages it reads: with 1, each is tried once
     * the one before has ended. Defaults to five with adaptive pick-up, otherwise unlimited.
     * Limits only acquiring, not running: a Flow acquired starts at once, next to the others.
     *
     * <p>With a limit, a candidate waits for its turn, and another executor may take it meanwhile: a low limit with a
     * large {@link #pickUpPageSize} tries stale candidates. The next page is read only once the last is used up. An
     * acquisition that didn't get its Flow gives its capacity back within the round, which goes on until the
     * executor holds {@code maxRunning} Flows, or there are no more candidates. Without a limit each one tried uses
     * capacity until the next round, as its outcome isn't awaited.
     */
    public Builder maxConcurrentAcquisitions(int value) {
      maxConcurrentAcquisitions = requirePositive(value, "maxConcurrentAcquisitions");
      return this;
    }

    /**
     * Opt into adaptive batches with offset −0.5. Defaults to five outstanding claims unless overridden with
     * {@link #maxConcurrentAcquisitions}. Incompatible with fixed {@link #refreshCandidatesAfter}.
     * Use {@link PickUpPeers#EPHEMRA} for a homogeneous membership or a {@link LocalPickUpGroup} in one JVM.
     */
    public Builder adaptivePickUp(PickUpPeers peers) {
      return adaptivePickUp(peers, -0.5);
    }

    /**
     * Try up to ceil(eligible rows / (participants − offset)) per batch, within remaining capacity: the rows read that
     * this executor would try, not deferred, reserved or run here; all those read if none is, or while its batches
     * keep failing. Prefer
     * this executor's slice before the rest of the page. Wait for each batch to settle before refreshing.
     * Peer hints are sent at most once per 100 ms when reads find work. The offset must be finite and below one.
     *
     * <p>Each read is all there is to choose from, but for the Flows deferred here: a Flow not acquired is eligible
     * again whenever a read has it, unless its acquisitions here failed twice in a row, other than as an invalid
     * record, which skips it here for 2 s (per-Flow deferral), or its record can't be used, which skips it for {@link
     * #unresumableBackoff}. Whether a batch takes an eligible Flow depends on segment order and the shuffle. The page
     * is read again from the same cursor after every batch that attempted an acquisition, with no limit on how often or
     * on how many are tried from one cursor. A read with nothing to attempt, none there or every one skipped here, is
     * followed by the page after it, or ends the round. It also ends once capacity is full. Batches that keep failing
     * keep the round reading, one query a batch, waiting from the second failing batch in a row: from 10 ms, doubling,
     * up to the poll interval or a second. A round that skipped deferred Flows schedules one at the earliest expiry,
     * so recovery doesn't wait for a long poll interval.
     */
    public Builder adaptivePickUp(PickUpPeers peers, double offset) {
      if (!Double.isFinite(offset) || offset >= 1) {
        throw new IllegalArgumentException("adaptive pick-up offset must be finite and below one");
      }
      adaptivePeers = Objects.requireNonNull(peers, "peers");
      adaptiveOffset = offset;
      return this;
    }

    /**
     * Reads a page of candidates again once this many of them were tried, dropping the rest: they're in it again, but
     * for the Flows other executors took meanwhile. Not by default: a page is used up first. Needs {@link
     * #maxConcurrentAcquisitions}, as without a limit all are tried at once.
     *
     * <p>With a large {@link #pickUpPageSize} and {@link #shufflePickUpPage}, executors choose among many Flows, so
     * seldom the same, and seldom one that's taken already. The cost is more candidate queries, about one for each
     * {@code value} tried; each reads the first rows of each FlowType and status from the due index (FIX-14), so it
     * costs more with more FlowTypes and a larger page, not with more Flows due: measure it with your own workload.
     * Changes only what's tried, not how a Flow is acquired and owned.
     *
     * <p>A Flow is tried at most once while its key is in every read of the round's pages after it was tried. Once a
     * read doesn't have it, it may be tried again if it comes back: that's no progress. What's remembered is never
     * more than a page. Once {@link #pickUpPageSize} candidates were tried from one cursor, reads again included, the
     * page is used up as last read, and the round moves on to the next: so it always moves through the pages.
     */
    public Builder refreshCandidatesAfter(int value) {
      refreshCandidatesAfter = requirePositive(value, "refreshCandidatesAfter");
      return this;
    }

    /** For tests: what shuffles each page, e.g. a seeded {@link Random}, in place of {@link ThreadLocalRandom}. */
    Builder pageRandom(Supplier<? extends Random> value) {
      pageRandom = Objects.requireNonNull(value, "pageRandom");
      return this;
    }

    /**
     * With {@link #adaptivePickUp}: which of a page's candidates each executor prefers, given its {@link
     * PickUpPeers.Position}. {@link PickUpPartition#INTERLEAVED} by default: every {@code count}-th candidate. {@link
     * PickUpPartition#CONTIGUOUS} is adaptive pick-up v1's, a slice of the page. Ignored without adaptive pick-up.
     *
     * <p>REL-01 measured both (docs/adaptive-pickup-paper.md). Interleaving loses about twice as many claims to other
     * executors, and costs some healthy throughput: contiguous slices were faster in 10 of 12 matched pairs, by a
     * median of 0–8% depending on the workload. In exchange it spreads work more evenly over the executors; with 90
     * failing Flows at the front of the queue it kept all four executors starting healthy work, where contiguous
     * slices kept one; and when an executor dies it leaves one Flow of its share waiting for the others to see it
     * gone, where a contiguous slice leaves up to a quarter of a page.
     */
    public Builder pickUpPartition(PickUpPartition value) {
      partition = Objects.requireNonNull(value, "partition");
      return this;
    }

    /** For tests: adaptive failure backoff's first wait; zero for none, as adaptive pick-up v1. */
    Builder firstFailureWait(Duration value) {
      Objects.requireNonNull(value, "firstFailureWait");
      if (value.isNegative()) {
        throw new IllegalArgumentException("firstFailureWait must not be negative: " + value);
      }
      firstFailureWait = value;
      return this;
    }

    /**
     * For the benchmark: told of each adaptive read as it completes, before it's ordered: the executor's position for
     * it, and its FlowIds in SQL order. Called on the read's thread; what it throws is logged and ignored.
     */
    Builder adaptiveReads(BiConsumer<PickUpPeers.Position, List<String>> value) {
      adaptiveReads = Objects.requireNonNull(value, "adaptiveReads");
      return this;
    }

    /**
     * For tests: per-Flow deferral's timings, {@link #FAILING_DEFERRAL}, {@link #FAILURE_STREAK_EXPIRY} and {@link
     * #FAILING_PURGE_INTERVAL}. A zero deferral defers nothing for any time: v1's behavior, for tests of it.
     */
    Builder perFlowDeferral(Duration deferral, Duration streakExpiry, Duration purgeInterval) {
      failingDeferral = requireNonNegative(deferral, "deferral");
      failureStreakExpiry = requireNonNegative(streakExpiry, "streakExpiry");
      failingPurgeInterval = requireNonNegative(purgeInterval, "purgeInterval");
      return this;
    }

    /**
     * For the benchmark's matched pairs: false sizes adaptive batches from every candidate read, as before C1. True,
     * the default, from those this executor would try.
     */
    Builder eligibleBatchSizing(boolean value) {
      eligibleBatchSizing = value;
      return this;
    }

    /** For the benchmark: counts adaptive candidates skipped without an attempt, by why. Off by default. */
    Builder countSkippedRows() {
      countSkippedRows = true;
      return this;
    }

    /** For tests: told of each execution started or resumed, on the acquiring thread. */
    Builder onExecution(Consumer<FlowFuture<?>> value) {
      onExecution = Objects.requireNonNull(value, "onExecution");
      return this;
    }

    /** Attempts at releasing a Flow before leaving it to the sweep. Defaults to 10. */
    public Builder releaseAttempts(int value) {
      releaseAttempts = requirePositive(value, "releaseAttempts");
      return this;
    }

    /** The checkpoints saved; see {@link FlowerPersistence#install}. */
    public Builder checkpoints(Set<Checkpoint> value) {
      checkpoints = Set.copyOf(value);
      return this;
    }

    /**
     * Whether a Flow's final save is made right after its last step, in place of that step's own: one transaction less.
     * True by default; false makes both saves. Only if the last Transition has no delay, no other EventProfile is attached to the Flow, default
     * ones included, and {@link #checkpoints} are the default ones; otherwise both saves are made. See {@link
     * FlowerPersistence#install(com.flower.conf.FlowerEngine, com.flower.persistence.FlowStore, Set, Clock,
     * com.flower.persistence.ExecutionContextFactory, boolean)}.
     */
    public Builder mergeLastStepSave(boolean value) {
      mergeLastStepSave = value;
      return this;
    }

    /**
     * Whether the acquisition of a Flow that never started also writes its {@code BEFORE_FLOW} checkpoint, in the
     * same transaction, when it can: one transaction less per Flow (FIX-12C, see docs/fix-12c-design.md). The Flow
     * then starts as usual, {@code wasResumed()} false, without saving at {@code BEFORE_FLOW} itself. Only if it's
     * due, and no other EventProfile is attached to it, default ones included; see {@link
     * FlowerPersistence#prepareStart}. Otherwise, or if the checkpoint can't be prepared, the acquisition is as
     * without it. True by default: benchmarked faster on MariaDB and Galera, with fewer transactions per Flow.
     */
    public Builder firstCheckpointInAcquisition(boolean value) {
      firstCheckpointInAcquisition = value;
      return this;
    }

    /** The clock Transition due times are computed with. */
    public Builder clock(Clock value) {
      clock = Objects.requireNonNull(value);
      return this;
    }

    /** How the store retries conflicting writes. */
    public Builder retry(RetryPolicy value) {
      retry = Objects.requireNonNull(value);
      return this;
    }

    /** Told of each Flow picked up that couldn't be resumed here. Must not block. Defaults to logging. */
    public Builder onUnresumable(BiConsumer<StoredFlow, FlowResumeException> value) {
      onUnresumable = Objects.requireNonNull(value);
      return this;
    }

    /**
     * The executor, not started yet.
     *
     * @throws IllegalArgumentException if {@code executorId} isn't a valid Ephemra entity id, or a FlowType isn't
     *     {@code @Persistent}
     * @throws IllegalStateException if {@link #refreshCandidatesAfter} is set without {@link
     *     #maxConcurrentAcquisitions} or combined with adaptive pick-up
     */
    public ClusterExecutor build() {
      if (adaptivePeers != null && refreshCandidatesAfter != NO_REFRESH) {
        throw new IllegalStateException("adaptivePickUp cannot be combined with refreshCandidatesAfter");
      }
      if (refreshCandidatesAfter != NO_REFRESH && maxConcurrentAcquisitions == UNLIMITED_ACQUISITIONS) {
        throw new IllegalStateException("refreshCandidatesAfter needs maxConcurrentAcquisitions");
      }
      return new ClusterExecutor(this);
    }

    private static int requirePositive(int value, String name) {
      if (value <= 0) {
        throw new IllegalArgumentException(name + " must be positive: " + value);
      }
      return value;
    }

    private static Duration requireNonNegative(Duration value, String name) {
      if (value.isNegative()) {
        throw new IllegalArgumentException(name + " must not be negative: " + value);
      }
      return value;
    }

    private static Duration requirePositive(Duration value, String name) {
      if (value.isNegative() || value.isZero()) {
        throw new IllegalArgumentException(name + " must be positive: " + value);
      }
      return value;
    }
  }
}
