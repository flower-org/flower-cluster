package com.flower.cluster;

import com.flocker.mysql.MySqlFLockerEngine;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.mysql.FlowStoreHook;
import com.flower.persistence.mysql.MySqlFlowStore;
import com.flower.persistence.mysql.RetryPolicy;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;

/**
 * One trial of {@link RawDatabaseBenchmarkIT}: a fixed number of workers, each with one transaction in flight, sending
 * the transactions of due Flows straight to the store and F-Locker. Their code builds the statements, so they're the
 * ones Flower sends, in the same guarded transactions; no executor, scheduler, serializer or poll is involved.
 */
final class RawWorkload {
  static final ClusterTables TABLES = ClusterTables.withPrefix(RawMix.TABLE_PREFIX);
  private static final long TIMEOUT_SECONDS = 120;
  private static final int SEED_BATCH = 250;
  /** Rows a lost acquisition finds owned, for each worker: its own, so workers don't wait for each other. */
  private static final int OWNED_PER_WORKER = 8;
  /** A picked-up Flow's: created and locked, released, then locked again. */
  private static final long RELEASED_GENERATION = 2;
  private static final int MAX_ACQUISITION_CONFLICTS = 20;
  /** Connections opened at a time: all 256 at once overran the server's and the port forwarding's queues. */
  private static final int CONNECTING = 16;

  enum Kind {
    /** Each Flow acquired by the only one to try. */
    INDEPENDENT,
    /** Also, for each Flow, a fixed number of acquisitions of rows owned already, that nobody else touches. */
    MIXED,
    /** Each Flow tried by several workers at about the same time: one wins, and completes it. */
    CONTENDED
  }

  /** What a transaction was. */
  enum Op {
    WON,
    LOST,
    UPDATE,
    FINAL
  }

  /** The lost acquisition's failure, so that its transaction rolls back; stackless, as the executor's. */
  private static final class Lost extends RuntimeException {
    static final Lost INSTANCE = new Lost();

    private Lost() {
      super("not acquired", null, false, false);
    }
  }

  /** Transactions counted over some time. */
  static final class Counts {
    final Map<Op, RawHistogram> latency = new EnumMap<>(Op.class);
    final RawHistogram all = new RawHistogram();
    final RawHistogram checkout = new RawHistogram();
    final RawHistogram body = new RawHistogram();
    final RawHistogram commit = new RawHistogram();
    /** From a Flow's first attempt by the worker that got it to its final save's acknowledgement. */
    final RawHistogram flow = new RawHistogram();
    /** Deadlocks and other rollbacks to retry, as Flower does. */
    final LongAdder conflicts = new LongAdder();

    Counts() {
      for (Op op : Op.values()) {
        latency.put(op, new RawHistogram());
      }
    }

    long count(Op op) {
      return latency.get(op).count();
    }

    RawMix.Transactions transactions() {
      return new RawMix.Transactions(count(Op.WON), count(Op.LOST), count(Op.UPDATE), count(Op.FINAL));
    }
  }

  private final Vertx vertx;
  private final Pool pool;
  private final Pool monitor;
  private final Kind kind;
  private final int concurrency;
  private final double lossesPerWin;
  private final RawCheckpoints checkpoints;
  private final MySqlFLockerEngine flocker;
  private final MySqlFlowStore updates;
  private final MySqlFlowStore finals;

  private String[] flowIds = new String[0];
  private long[] executorLocks = new long[0];
  /** For {@link Kind#CONTENDED}: the Flow each successive attempt is at. */
  private int[] attempts = new int[0];

  private final AtomicInteger next = new AtomicInteger();
  private volatile boolean stopping;
  private volatile boolean exhausted;
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  /** Completed as each worker gets its connection, and once all have. */
  private final List<Promise<Void>> connections = new ArrayList<>();
  private final Promise<Void> connected = Promise.promise();
  @Nullable private Future<String> deployment;
  final Counts whole = new Counts();
  @Nullable private volatile Counts window;

  /**
   * @param pool the workers' connections, one for each
   * @param monitor other connections, for setup, counters and verification
   */
  RawWorkload(
      Vertx vertx,
      Pool pool,
      Pool monitor,
      Kind kind,
      int concurrency,
      double lossesPerWin,
      RawCheckpoints checkpoints) {
    this.vertx = vertx;
    this.pool = pool;
    this.monitor = monitor;
    this.kind = kind;
    this.concurrency = concurrency;
    this.lossesPerWin = kind == Kind.INDEPENDENT ? 0 : lossesPerWin;
    this.checkpoints = checkpoints;
    flocker = new MySqlFLockerEngine(pool, TABLES.flocker());
    FlowStoreHook<Void> hook =
        (tx, write) -> {
          Owner owner = (Owner) write.write().execution();
          return write.write().status().isFinal()
              ? flocker.deleteResource(tx, write.flowKey(), owner.lockId, owner.generation)
              : flocker.fence(tx, write.flowKey(), owner.lockId, owner.generation);
        };
    updates = new MySqlFlowStore(pool, TABLES.flows(), hook, RetryPolicy.DEFAULT, observer(Op.UPDATE));
    finals = new MySqlFlowStore(pool, TABLES.flows(), hook, RetryPolicy.DEFAULT, observer(Op.FINAL));
  }

  private static final String LOCK_CHECK =
      TABLES.render("SELECT lock_id FROM {flocker_lock} WHERE lock_id = ? LOCK IN SHARE MODE");

  /** The ownership a Flow's saves check, in place of the executor's reservation. */
  private static final class Owner extends ExecutionContext {
    final long lockId;
    final long generation;

    Owner(long lockId, long generation) {
      this.lockId = lockId;
      this.generation = generation;
    }
  }

  private TransactionObserver observer(Op committed) {
    return new TransactionObserver() {
      @Override
      public void onTransaction(TransactionEvent event) {
        count(whole, committed, event);
        Counts measured = window;
        if (measured != null) {
          count(measured, committed, event);
        }
      }
    };
  }

  private static void count(Counts counts, Op committed, TransactionEvent event) {
    Op op;
    if (event.outcome() == TransactionEvent.Outcome.COMMITTED) {
      op = committed;
    } else if (event.outcome() == TransactionEvent.Outcome.ROLLED_BACK && event.failure() == Lost.INSTANCE) {
      op = Op.LOST;
    } else {
      // Retried, or the trial fails
      counts.conflicts.increment();
      return;
    }
    long total =
        event.checkout().toNanos()
            + event.body().toNanos()
            + event.commit().toNanos()
            + event.cleanup().toNanos();
    counts.latency.get(op).record(total);
    counts.all.record(total);
    counts.checkout.record(event.checkout().toNanos());
    counts.body.record(event.body().toNanos());
    if (op != Op.LOST) {
      counts.commit.record(event.commit().toNanos());
    }
  }

  // ---------------- Setup ----------------

  /** Creates the tables again, with {@code flows} due Flows nobody owns, and the rows lost acquisitions try. */
  void seed(int flows, int executors) throws Exception {
    createTables(monitor);
    long[] locks = new long[executors];
    for (int i = 0; i < executors; i++) {
      locks[i] = await(flocker(monitor).createLock());
    }
    long foreignLock = await(flocker(monitor).createLock());
    plan(flows, locks);

    LocalDateTime due = LocalDateTime.ofInstant(checkpoints.waiting().executeAt(), ZoneOffset.UTC);
    Buffer checkpoint = Buffer.buffer(checkpoints.waiting().checkpoint());
    String flowRow =
        "(?, ?, ?, 'RUNNING', " + checkpoints.waitingVersion() + ", ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))";
    for (int from = 0; from < flows; from += SEED_BATCH) {
      int to = Math.min(flows, from + SEED_BATCH);
      Tuple values = Tuple.tuple();
      for (int i = from; i < to; i++) {
        values
            .addLong(flowKey(i))
            .addString(flowIds[i])
            .addString(checkpoints.waiting().flowTypeName())
            .addString(checkpoints.waiting().at().name())
            .addLocalDateTime(due)
            .addBuffer(checkpoint);
      }
      await(
          monitor
              .preparedQuery(
                  TABLES.render(
                      "INSERT INTO {flow} (flow_key, flow_id, flow_type_name, `status`, `version`, `at`, execute_at,"
                          + " `checkpoint`, created_at, updated_at) VALUES "
                          + String.join(", ", Collections.nCopies(to - from, flowRow))))
              .execute(values));
    }
    resources(flows, 1, null, RELEASED_GENERATION);
    resources(concurrency * OWNED_PER_WORKER, flows + 1L, foreignLock, 1);
  }

  /** What the workers will do: {@code flows} Flows, with the executors' {@code locks}. No database involved. */
  void plan(int flows, long[] locks) {
    executorLocks = locks.clone();
    flowIds = new String[flows];
    for (int i = 0; i < flows; i++) {
      flowIds[i] = UUID.randomUUID().toString();
    }
    if (kind == Kind.CONTENDED) {
      attempts = attempts(flows, lossesPerWin);
    }
  }

  /** Each Flow once, and once more for each acquisition it's to lose, one after the other. */
  static int[] attempts(int flows, double lossesPerWin) {
    int total = 0;
    for (int i = 0; i < flows; i++) {
      total += 1 + RawMix.losses(i, lossesPerWin);
    }
    int[] attempts = new int[total];
    int at = 0;
    for (int i = 0; i < flows; i++) {
      for (int n = 1 + RawMix.losses(i, lossesPerWin); n > 0; n--) {
        attempts[at++] = i;
      }
    }
    return attempts;
  }

  private void resources(int count, long firstId, @Nullable Long lockId, long generation) throws Exception {
    for (int from = 0; from < count; from += SEED_BATCH) {
      int to = Math.min(count, from + SEED_BATCH);
      StringBuilder rows = new StringBuilder();
      for (int i = from; i < to; i++) {
        rows.append(i == from ? "" : ", ")
            .append('(').append(firstId + i).append(", ").append(lockId).append(", ").append(generation).append(')');
      }
      await(
          monitor
              .query(
                  TABLES.render(
                      "INSERT INTO {flocker_resource} (resource_id, lock_id, ownership_generation) VALUES " + rows))
              .execute());
    }
  }

  private static long flowKey(int flow) {
    return flow + 1L;
  }

  private static MySqlFLockerEngine flocker(Pool pool) {
    return new MySqlFLockerEngine(pool, TABLES.flocker());
  }

  static List<String> tableNames() {
    return List.of(
        TABLES.executorNode(),
        TABLES.flows().flow(),
        TABLES.flocker().parenthood(),
        TABLES.flocker().resource(),
        TABLES.flocker().lock(),
        TABLES.ephemra().mark(),
        TABLES.ephemra().node(),
        TABLES.ephemra().entity());
  }

  private static void createTables(Pool pool) throws Exception {
    for (String table : tableNames()) {
      await(pool.query("DROP TABLE IF EXISTS " + ClusterTables.quote(table)).execute());
    }
    List<String> creates = new ArrayList<>(TABLES.ephemra().createStatements());
    creates.addAll(TABLES.flocker().createStatements());
    creates.addAll(TABLES.flows().createStatements());
    creates.addAll(TABLES.createStatements());
    for (String statement : creates) {
      await(pool.query(statement).execute());
    }
  }

  // ---------------- The workers ----------------

  /**
   * Starts the workers, each on an event loop of its own turn; completes once all have stopped. They begin once every
   * one has a connection open: see {@link #connected}. Then {@link #close} it.
   */
  Future<Void> start() {
    Promise<Void> stopped = Promise.promise();
    for (int i = 0; i < concurrency; i++) {
      connections.add(Promise.promise());
    }
    Future.all(connections.stream().map(Promise::future).toList()).<Void>mapEmpty().onComplete(connected);
    AtomicInteger running = new AtomicInteger(concurrency);
    AtomicInteger workers = new AtomicInteger();
    // Deployed, not just called: calls from this thread would all share one event loop
    Future<String> deployed =
        vertx.deployVerticle(
            () ->
                new AbstractVerticle() {
                  @Override
                  public void start() {
                    Worker worker = new Worker(workers.getAndIncrement());
                    worker
                        .connect(context)
                        .compose(ignored -> worker.run())
                        .onComplete(
                            done -> {
                              if (done.failed()) {
                                fail(done.cause());
                              }
                              if (running.decrementAndGet() == 0) {
                                stopped.complete();
                              }
                            });
                  }
                },
            new DeploymentOptions().setInstances(concurrency));
    deployment = deployed;
    deployed.onFailure(
        error -> {
          connected.tryFail(error);
          stopped.tryFail(error);
        });
    return stopped.future();
  }

  /** Completes once every worker has had a connection open, so that opening them isn't measured; fails if one can't. */
  Future<Void> connected() {
    return connected.future();
  }

  /** Undeploys the workers, whether or not they've stopped: each trial leaves nothing behind for the next. */
  Future<Void> close() {
    stopping = true;
    Future<String> deployed = deployment;
    return deployed == null
        ? Future.succeededFuture()
        // Vert.x cleans up after a deployment that failed
        : deployed.transform(
            done -> done.succeeded() ? vertx.undeploy(done.result()) : Future.<Void>succeededFuture());
  }

  /** {@code future}, completing on {@code context}: what follows, a connection opened say, stays on its event loop. */
  private static <T> Future<T> on(Context context, Future<T> future) {
    Promise<T> there = Promise.promise();
    future.onComplete(done -> context.runOnContext(ignored -> there.handle(done)));
    return there.future();
  }

  /** Each worker finishes the Flow it has, then stops. */
  void stop() {
    stopping = true;
  }

  private void fail(Throwable error) {
    failure.compareAndSet(null, error);
    stopping = true;
  }

  /** What went wrong, or null. */
  @Nullable
  Throwable failure() {
    return failure.get();
  }

  /** Whether the seeded Flows ran out, so that fewer than {@code concurrency} transactions were in flight. */
  boolean exhausted() {
    return exhausted;
  }

  void measure(@Nullable Counts counts) {
    window = counts;
  }

  private final class Worker {
    private final int number;
    private final long lockId;
    private int ownedTried;

    Worker(int number) {
      this.number = number;
      this.lockId = executorLocks[number % executorLocks.length];
    }

    /** Opens a connection, once the worker {@link #CONNECTING} before has; gives it back once every worker has one. */
    Future<Void> connect(Context context) {
      Promise<Void> mine = connections.get(number);
      Future<Void> turn =
          number < CONNECTING ? Future.succeededFuture() : connections.get(number - CONNECTING).future();
      return on(context, turn)
          .compose(ignored -> pool.getConnection())
          .onFailure(mine::tryFail)
          .compose(
              (SqlConnection connection) -> {
                mine.tryComplete();
                return on(context, connected.future())
                    .transform(all -> connection.close().compose(ignored -> all.succeeded()
                        ? Future.<Void>succeededFuture()
                        : Future.<Void>failedFuture(all.cause())));
              });
    }

    /** One Flow, or one attempt at one, after the other. */
    Future<Void> run() {
      if (stopping) {
        return Future.succeededFuture();
      }
      int turn = next.getAndIncrement();
      if (turn >= (kind == Kind.CONTENDED ? attempts.length : flowIds.length)) {
        exhausted = true;
        return Future.succeededFuture();
      }
      long started = System.nanoTime();
      Future<Void> done;
      if (kind == Kind.CONTENDED) {
        int flow = attempts[turn];
        done =
            acquire(flowKey(flow), 1)
                .compose(won -> won ? complete(flow, started) : Future.succeededFuture());
      } else {
        done =
            lose(RawMix.losses(turn, lossesPerWin))
                .compose(ignored -> acquire(flowKey(turn), 1))
                .compose(
                    won ->
                        won
                            ? complete(turn, started)
                            : Future.failedFuture(new IllegalStateException("Flow " + turn + " was owned already")));
      }
      return done.compose(ignored -> run());
    }

    private Future<Void> lose(int times) {
      if (times == 0) {
        return Future.succeededFuture();
      }
      long owned = flowIds.length + 1L + number * (long) OWNED_PER_WORKER + ownedTried++ % OWNED_PER_WORKER;
      return acquire(owned, 1)
          .compose(
              won ->
                  won
                      ? Future.failedFuture(new IllegalStateException("acquired " + owned + ", another's"))
                      : lose(times - 1));
    }

    /** {@code ClusterExecutor.acquire}'s transaction, and a read of the lock before it: whether this got the Flow. */
    private Future<Boolean> acquire(long flowKey, int attempt) {
      return GuardedTransactions.run(
              pool,
              ClusterExecutor.OP_ACQUIRE,
              acquisitions,
              tx ->
                  // Read first, as F-Locker did until FIX-06: kept, so that results compare with earlier ones
                  tx.preparedQuery(LOCK_CHECK)
                      .execute(Tuple.of(lockId))
                      .compose(ignored -> flocker.tryLockLeaf(tx, flowKey, lockId))
                      .compose(
                          generation -> {
                            if (generation.isEmpty()) {
                              return Future.failedFuture(Lost.INSTANCE);
                            }
                            if (generation.getAsLong() != RELEASED_GENERATION + 1) {
                              return Future.failedFuture(
                                  new IllegalStateException(flowKey + " acquired at generation " + generation));
                            }
                            return updates.getForUpdate(tx, flowKey);
                          })
                      .compose(
                          stored ->
                              stored.isPresent() && stored.get().status() == FlowStatus.RUNNING
                                  ? Future.succeededFuture(true)
                                  : Future.failedFuture(new IllegalStateException(flowKey + " isn't RUNNING"))))
          .recover(
              error -> {
                if (error == Lost.INSTANCE) {
                  return Future.succeededFuture(false);
                }
                return isConflict(error) && attempt < MAX_ACQUISITION_CONFLICTS
                    ? acquire(flowKey, attempt + 1)
                    : Future.failedFuture(error);
              });
    }

    private Future<Void> complete(int flow, long started) {
      Owner owner = new Owner(lockId, RELEASED_GENERATION + 1);
      return save(updates, checkpoints.second(), flow, owner)
          .compose(ignored -> save(updates, checkpoints.third(), flow, owner))
          .compose(ignored -> save(finals, checkpoints.last(), flow, owner))
          .map(
              ignored -> {
                Counts measured = window;
                if (measured != null) {
                  measured.flow.record(System.nanoTime() - started);
                }
                return null;
              });
    }

    private Future<Long> save(MySqlFlowStore store, FlowSave like, int flow, Owner owner) {
      return Future.fromCompletionStage(
          store.save(
              new FlowSave(
                  flowIds[flow],
                  like.flowTypeName(),
                  like.expectedVersion(),
                  like.at(),
                  like.executeAt(),
                  like.checkpoint(),
                  owner)));
    }
  }

  private final TransactionObserver acquisitions = observer(Op.WON);

  private static boolean isConflict(Throwable error) {
    Throwable cause = error;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause instanceof MySQLException
        && (((MySQLException) cause).getErrorCode() == MySqlFlowStore.ER_LOCK_DEADLOCK
            || ((MySQLException) cause).getErrorCode() == MySqlFlowStore.ER_CHECKREAD);
  }

  // ---------------- Counters and verification ----------------

  /** The counters the CSV has; those this server doesn't have are missing. */
  static final List<String> COUNTERS =
      List.of(
          "Com_stmt_execute",
          "Com_begin",
          "Com_commit",
          "Com_rollback",
          "Com_savepoint",
          "Innodb_row_lock_waits",
          "Innodb_row_lock_time",
          "Innodb_deadlocks",
          "Innodb_log_waits",
          "Innodb_log_writes",
          "Innodb_os_log_written",
          "Innodb_os_log_fsyncs",
          "Innodb_data_fsyncs",
          "Innodb_data_writes",
          "Innodb_buffer_pool_reads",
          "Innodb_buffer_pool_wait_free",
          "Binlog_commits",
          "Binlog_group_commits");

  static Map<String, Long> counters(Pool monitor) throws Exception {
    Map<String, Long> counters = new HashMap<>();
    for (Row row :
        await(
            monitor
                .query(
                    "SHOW GLOBAL STATUS WHERE Variable_name IN ('"
                        + String.join("', '", COUNTERS)
                        + "', 'Threads_running', 'Threads_connected')")
                .execute())) {
      counters.put(row.getString(0), Long.parseLong(row.getString(1)));
    }
    return counters;
  }

  /**
   * How {@code executed}, the server's counts over the whole trial, differ from what its transactions should have
   * sent; empty if they don't. Only comparable without conflicts, as those stop anywhere.
   */
  static List<String> mismatches(RawMix.Transactions ran, Map<String, Long> before, Map<String, Long> after) {
    Map<String, Long> expected =
        Map.of(
            "Com_stmt_execute", ran.prepared(),
            "Com_begin", ran.attempted(),
            "Com_commit", ran.committed(),
            "Com_rollback", ran.rollbacks(),
            "Com_savepoint", ran.savepoints());
    List<String> mismatches = new ArrayList<>();
    for (String counter : COUNTERS) {
      Long count = expected.get(counter);
      if (count == null) {
        continue;
      }
      Long was = before.get(counter);
      Long is = after.get(counter);
      if (was == null || is == null) {
        mismatches.add(counter + " isn't reported");
      } else if (is - was != count) {
        mismatches.add(counter + " " + (is - was) + ", expected " + count);
      }
    }
    return mismatches;
  }

  /** What's wrong with the rows the trial left; empty if nothing is. */
  List<String> verify() throws Exception {
    long finished = whole.count(Op.FINAL);
    long untouched = flowIds.length - finished;
    long finalVersion = checkpoints.last().expectedVersion() + 1;
    List<String> wrong = new ArrayList<>();
    if (whole.count(Op.WON) != finished || whole.count(Op.UPDATE) != 2 * finished) {
      wrong.add("Flows left halfway: " + whole.transactions());
    }
    check(wrong, "Flows", flowIds.length, "SELECT COUNT(*) FROM {flow}");
    check(
        wrong,
        "Flows FINISHED at version " + finalVersion,
        finished,
        "SELECT COUNT(*) FROM {flow} WHERE `status` = 'FINISHED' AND `version` = " + finalVersion);
    check(
        wrong,
        "Flows untouched",
        untouched,
        "SELECT COUNT(*) FROM {flow} WHERE `status` = 'RUNNING' AND `version` = " + checkpoints.waitingVersion());
    check(
        wrong,
        "finished Flows' resources",
        0,
        "SELECT COUNT(*) FROM {flocker_resource} r JOIN {flow} f ON f.flow_key = r.resource_id"
            + " WHERE f.`status` <> 'RUNNING'");
    check(
        wrong,
        "untouched Flows' resources, unowned",
        untouched,
        "SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id <= " + flowIds.length
            + " AND lock_id IS NULL AND ownership_generation = " + RELEASED_GENERATION);
    int owned = concurrency * OWNED_PER_WORKER;
    check(
        wrong,
        "resources owned by another, unchanged",
        owned,
        "SELECT COUNT(*) FROM {flocker_resource} WHERE resource_id > " + flowIds.length
            + " AND lock_id IS NOT NULL AND ownership_generation = 1 AND fence_count = 0");
    check(wrong, "resources", untouched + owned, "SELECT COUNT(*) FROM {flocker_resource}");
    return wrong;
  }

  private void check(List<String> wrong, String what, long expected, String sql) throws Exception {
    long count = await(monitor.query(TABLES.render(sql)).execute()).iterator().next().getLong(0);
    if (count != expected) {
      wrong.add(what + ": " + count + ", expected " + expected);
    }
  }

  static <T> T await(Future<T> future) throws Exception {
    return await(future.toCompletionStage().toCompletableFuture());
  }

  private static <T> T await(java.util.concurrent.CompletableFuture<T> future) throws Exception {
    return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }
}
