package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flocker.mysql.LockNotFoundException;
import com.flower.cluster.ClusterObserver.Acquisition.FailureClass;
import com.flower.cluster.ClusterObserver.Acquisition.Outcome;
import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.mysql.InvalidFlowRecordException;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.ClosedConnectionException;
import java.net.ConnectException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * REL-01: what adaptive pick-up does with acquisitions that keep failing. Their classification; failure backoff (A),
 * which spaces a round's reads once its batches keep failing; and the local deferral of invalid records (C), which
 * passes a page of them. Without a database, as {@link PickUpTest}: its fake fails each acquisition at its checkout,
 * with whatever the test chooses.
 *
 * <p>Some of these wait for the executor's timer, as backoff does: they're timed by lower bounds only.
 */
class PickUpFailuresTest {
  private static final ClusterExecutor.Node NODE = new ClusterExecutor.Node("node", 7);
  private static final ClusterExecutor.Node NEXT_NODE = new ClusterExecutor.Node("node-2", 8);
  private static final LocalDateTime DUE = LocalDateTime.of(2026, 1, 1, 0, 0);
  private static final long TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(10);

  private final PickUpTest.FakeDatabase database = new PickUpTest.FakeDatabase();
  private final RecordingClusterObserver observer = new RecordingClusterObserver();
  private final List<ClusterExecutor> executors = new ArrayList<>();
  /** When each page was read, by {@link System#nanoTime()}. */
  private final List<Long> readTimes = Collections.synchronizedList(new ArrayList<>());

  @AfterEach
  void shutDown() throws Exception {
    database.onPage = () -> {};
    database.candidates = List.of();
    database.failAcquisitions();
    for (ClusterExecutor executor : executors) {
      executor.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  // ---------------- Classification ----------------

  @Test
  void failuresAreClassifiedByTheirType() {
    InvalidFlowRecordException invalid = new InvalidFlowRecordException("f", "X", "test", null);
    assertEquals(FailureClass.INVALID_RECORD, ClusterExecutor.failureClass(invalid));
    assertEquals(FailureClass.INVALID_RECORD, ClusterExecutor.failureClass(new CompletionException(invalid)));
    assertEquals(
        FailureClass.INFRASTRUCTURE, ClusterExecutor.failureClass(new MySQLException("timeout", 1205, "HY000")));
    assertEquals(FailureClass.INFRASTRUCTURE, ClusterExecutor.failureClass(ClosedConnectionException.INSTANCE));
    assertEquals(FailureClass.INFRASTRUCTURE, ClusterExecutor.failureClass(new ConnectException("refused")));
    // A pool's timeout says so in its message only; nothing is classified by its message
    assertEquals(FailureClass.UNCLASSIFIED, ClusterExecutor.failureClass(new RuntimeException("Timeout")));
    assertEquals(FailureClass.UNCLASSIFIED, ClusterExecutor.failureClass(new IllegalStateException("record")));
  }

  @Test
  void onlyFailedAcquisitionsHaveAClass() {
    Duration latency = Duration.ofMillis(1);
    // As before the class was reported
    assertEquals(
        FailureClass.UNCLASSIFIED,
        new ClusterObserver.Acquisition("f", Outcome.FAILED, latency, new RuntimeException()).failureClass());
    assertNull(new ClusterObserver.Acquisition("f", Outcome.CONFLICT, latency, null).failureClass());
    assertThrows(
        IllegalArgumentException.class,
        () -> new ClusterObserver.Acquisition("f", Outcome.FAILED, latency, null, false, null));
    assertThrows(
        IllegalArgumentException.class,
        () -> new ClusterObserver.Acquisition(
            "f", Outcome.TAKEN_BY_ANOTHER, latency, null, false, FailureClass.INFRASTRUCTURE));
  }

  @Test
  void onlyFailuresWithoutProgressElsewhereCountAgainstABatch() {
    for (Outcome outcome : Outcome.values()) {
      boolean counts = outcome == Outcome.FAILED || outcome == Outcome.CONFLICT || outcome == Outcome.OUTCOME_UNKNOWN;
      assertEquals(counts, ClusterExecutor.countsAsFailing(outcome), outcome.toString());
    }
  }

  /** A Flow that ran, without its resource: its record can't be used, and it says where it was saved. */
  @Test
  void aFlowThatRanWithoutItsResourceIsAnInvalidRecord() {
    StoredFlow running = StoredFlow.saved("f", "T", 2, Checkpoint.BEFORE_STEP, null, new byte[] {1});
    Throwable refused = ClusterExecutor.acquirable(running, "f", true).cause();
    InvalidFlowRecordException invalid = assertInstanceOf(InvalidFlowRecordException.class, refused);
    assertEquals("f", invalid.flowId());
    assertEquals("BEFORE_STEP", invalid.checkpointName());
    assertEquals(FailureClass.INVALID_RECORD, ClusterExecutor.failureClass(refused));
  }

  // ---------------- A: failure backoff ----------------

  @Test
  void waitsStartAtTheSecondFailingBatchAndDoubleUpToTheCap() {
    long[] expected = {0, 0, 10, 20, 40, 80, 160, 320, 640, 1_000, 1_000};
    for (int failing = 0; failing < expected.length; failing++) {
      assertEquals(expected[failing], ClusterExecutor.failureWaitMillis(failing, 10, 1_000), "after " + failing);
    }
    assertEquals(1_000, ClusterExecutor.failureWaitMillis(Integer.MAX_VALUE, 10, 1_000));
    // A poll interval shorter than a second caps it
    assertEquals(200, ClusterExecutor.failureWaitMillis(7, 10, 200));
    // None configured, as v1
    assertEquals(0, ClusterExecutor.failureWaitMillis(9, 0, 1_000));
  }

  /** The count, batch by batch: a win starts it over, and a batch lost only to others changes nothing. */
  @Test
  void aWinStartsTheCountOverAndLossesToOthersChangeNothing() {
    ClusterExecutor.FailureBackoff backoff = new ClusterExecutor.FailureBackoff(NODE);
    assertEquals(0, backoff.settle(false, true, 10, 1_000));
    assertEquals(1, backoff.failingBatches());
    assertTrue(backoff.remaining() <= 0, "the first failing batch reads again at once");
    assertEquals(0, backoff.settle(false, false, 10, 1_000));
    assertEquals(1, backoff.failingBatches());
    assertEquals(10, backoff.settle(false, true, 10, 1_000));
    assertTrue(backoff.remaining() > 0);
    assertEquals(20, backoff.settle(false, true, 10, 1_000));
    assertEquals(3, backoff.failingBatches());
    // A win, whatever else failed
    assertEquals(0, backoff.settle(true, true, 10, 1_000));
    assertEquals(0, backoff.failingBatches());
    assertTrue(backoff.remaining() <= 0, "a win ends the wait");
    assertEquals(0, backoff.settle(false, true, 10, 1_000));
  }

  /**
   * Flows that keep failing: the same read again after each batch, as v1, but from the second failing batch in a row,
   * each read waits, doubling, up to the poll interval.
   */
  @Test
  void aRoundWaitsBeforeEachReadFromTheSecondFailingBatch() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    timeReads();
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    executor.pickUp(() -> NODE);
    for (int batch = 1; batch <= 7; batch++) {
      failBatch(3, flowId -> null);
    }
    lastBatch(3, flowId -> null);
    awaitRounds(executor, 1);

    List<ClusterObserver.PickUpBackoff> backoffs = observer.of(ClusterObserver.PickUpBackoff.class);
    long[] waits = {10, 20, 40, 80, 160, 200, 200};
    assertEquals(waits.length, backoffs.size(), backoffs.toString());
    for (int i = 0; i < waits.length; i++) {
      assertEquals(new ClusterObserver.PickUpBackoff(i + 2, Duration.ofMillis(waits[i])), backoffs.get(i));
    }
    // Each from the same cursor
    assertEquals(Collections.nCopies(9, "first"), database.pages);
    assertReadsApart(new long[] {0, 10, 20, 40, 80, 160, 200, 200});
  }

  /** Losing to other executors is progress elsewhere: no wait, and no count. */
  @Test
  void lossesToOtherExecutorsDontBackOff() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)));
    executor.pickUp(() -> NODE);
    for (int batch = 1; batch <= 6; batch++) {
      // Read again at once, on this thread: no timer between
      assertEquals(batch, database.pages.size());
      assertEquals(3, database.checkouts.size());
      failBatch(3, flowId -> ClusterExecutor.NotAcquiredException.INSTANCE);
    }
    database.candidates = List.of();
    failBatch(3, flowId -> ClusterExecutor.NotAcquiredException.INSTANCE);
    assertEquals(1, executor.pickUpRounds());
    assertEquals(List.of(), observer.of(ClusterObserver.PickUpBackoff.class));
  }

  /** A recurring conflict, or an unknown outcome, shows no progress elsewhere: it counts, as a failure does. */
  @Test
  void conflictsAndUnknownOutcomesCount() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)));
    executor.pickUp(() -> NODE);
    failBatch(3, flowId -> new MySQLException("Deadlock found", 1213, "40001"));
    // The first is read again at once
    assertEquals(2, database.pages.size());
    failBatch(3, flowId -> new CommitOutcomeUnknownException(new RuntimeException("lost")));
    lastBatch(3, flowId -> new MySQLException("Deadlock found", 1213, "40001"));
    awaitRounds(executor, 1);
    assertEquals(
        List.of(
            new ClusterObserver.PickUpBackoff(2, Duration.ofMillis(10)),
            new ClusterObserver.PickUpBackoff(3, Duration.ofMillis(20))),
        observer.of(ClusterObserver.PickUpBackoff.class));
    List<Outcome> outcomes = acquisitions().stream().map(ClusterObserver.Acquisition::outcome).distinct().toList();
    assertEquals(List.of(Outcome.CONFLICT, Outcome.OUTCOME_UNKNOWN), outcomes);
  }

  /**
   * A round that ended while its backoff ran, here as its lock was found gone: polls and requests meanwhile read
   * nothing, and one round follows at the end of the wait.
   */
  @Test
  void wakeUpsDuringAWaitStartNoReadBeforeItsEnd() throws Exception {
    database.candidates(9, i -> DUE.plusSeconds(i));
    timeReads();
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).firstFailureWait(Duration.ofMillis(300)));
    executor.requestedAs(() -> NODE);
    executor.pickUp(() -> NODE);
    failBatch(3, flowId -> null);
    long beforeSecond = System.nanoTime();
    failBatch(2, flowId -> null);
    failBatch(1, flowId -> new LockNotFoundException(NODE.lockId()));
    assertEquals(1, executor.pickUpRounds());
    assertEquals(2, database.pages.size());

    executor.pickUp(() -> NODE);
    executor.requestPickUp();
    executor.pickUp(() -> NODE);
    Thread.sleep(100);
    assertEquals(2, database.pages.size(), "read during the wait");

    await(() -> database.pages.size() == 3, "the round at the end of the wait");
    assertTrue(readTimes.get(2) - beforeSecond >= TimeUnit.MILLISECONDS.toNanos(300), "read before the wait ended");
    await(() -> database.checkouts.size() == 3, "its batch");
    Thread.sleep(100);
    assertEquals(3, database.pages.size(), "one round, for every wake-up");
  }

  /** The wait is its membership instance's: once the node is replaced, the round ends, and the new one starts anew. */
  @Test
  void aNewMembershipStartsWithoutTheOldOnesFailures() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).firstFailureWait(Duration.ofMillis(300)));
    AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
    executor.pickUp(node::get);
    failBatch(3, flowId -> null);
    failBatch(3, flowId -> null);
    node.set(NEXT_NODE);
    awaitRounds(executor, 1);
    assertEquals(2, database.pages.size(), "read for a node that's gone");

    executor.pickUp(node::get);
    assertEquals(3, database.pages.size());
    failBatch(3, flowId -> null);
    // Its first failing batch: read again at once
    assertEquals(4, database.pages.size());
    database.candidates = List.of();
    failBatch(3, flowId -> null);
    awaitRounds(executor, 2);
    assertEquals(
        List.of(
            new ClusterObserver.PickUpBackoff(2, Duration.ofMillis(300)),
            new ClusterObserver.PickUpBackoff(2, Duration.ofMillis(300))),
        observer.of(ClusterObserver.PickUpBackoff.class));
  }

  /**
   * Losing membership ends a round waiting out its backoff at once, without reading, rather than at the end of the
   * wait: the next membership's rounds aren't held back, and start without the old one's count.
   */
  @Test
  void aMembershipLossEndsTheWaitAtOnce() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofSeconds(10))
                .firstFailureWait(Duration.ofSeconds(1)));
    AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
    executor.pickUp(node::get);
    failBatch(3, flowId -> null);
    failBatch(3, flowId -> null);
    long lost = System.nanoTime();
    // As onLost does
    node.set(null);
    executor.cancelFailureWait();
    awaitRounds(executor, 1);
    assertTrue(System.nanoTime() - lost < TimeUnit.MILLISECONDS.toNanos(500), "waited out the backoff");
    assertEquals(2, database.pages.size(), "read for a node that's gone");

    node.set(NEXT_NODE);
    executor.pickUp(node::get);
    assertEquals(3, database.pages.size());
    failBatch(3, flowId -> null);
    assertEquals(4, database.pages.size(), "the old count carried over");
  }

  /**
   * The other order: membership is lost once the wait is decided, but before it's registered, so the loss finds
   * nothing to cancel. Here as the backoff is reported. The round still ends at once.
   */
  @Test
  void aMembershipLossBeforeTheWaitIsRegisteredEndsItToo() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    AtomicReference<ClusterExecutor.Node> node = new AtomicReference<>(NODE);
    AtomicReference<ClusterExecutor> self = new AtomicReference<>();
    long[] lost = {0};
    java.util.concurrent.atomic.AtomicInteger backoffs = new java.util.concurrent.atomic.AtomicInteger();
    ClusterObserver losing =
        new ClusterObserver() {
          @Override
          public void onPickUpBackoff(PickUpBackoff event) {
            backoffs.incrementAndGet();
            // As onLost does
            lost[0] = System.nanoTime();
            node.set(null);
            self.get().cancelFailureWait();
          }
        };
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofSeconds(10))
                .firstFailureWait(Duration.ofSeconds(1))
                .clusterObserver(losing));
    self.set(executor);
    executor.pickUp(node::get);
    failBatch(3, flowId -> null);
    failBatch(3, flowId -> null);
    awaitRounds(executor, 1);
    assertEquals(1, backoffs.get());
    assertTrue(System.nanoTime() - lost[0] < TimeUnit.MILLISECONDS.toNanos(500), "waited out the backoff");
    assertEquals(2, database.pages.size(), "read for a node that's gone");
  }

  @Test
  void aShutdownDuringAWaitEndsTheRoundWithoutAnotherRead() throws Exception {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofSeconds(10))
                .firstFailureWait(Duration.ofSeconds(1)));
    executor.pickUp(() -> NODE);
    failBatch(3, flowId -> null);
    failBatch(3, flowId -> null);
    executor.shutdown().get(30, TimeUnit.SECONDS);
    awaitRounds(executor, 1);
    Thread.sleep(1_200);
    assertEquals(2, database.pages.size());
    assertEquals(List.of(), database.checkouts);
  }

  /** Counted from the outcomes, not from what's reported: the same waits without an observer. */
  @Test
  void theWaitsDontNeedAnObserver() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    timeReads();
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).clusterObserver(ClusterObserver.NONE));
    executor.pickUp(() -> NODE);
    for (int batch = 1; batch <= 3; batch++) {
      failBatch(3, flowId -> null);
    }
    lastBatch(3, flowId -> null);
    awaitRounds(executor, 1);
    assertReadsApart(new long[] {0, 10, 20, 40});
  }

  // ---------------- C: invalid records deferred ----------------

  /**
   * The release blocker: a full page of invalid records ahead of the healthy Flows. Each is tried once and deferred;
   * once the whole page is, the round reads the next, and tries the Flows behind it.
   */
  @Test
  void aPageOfInvalidRecordsIsPassedAndTheFlowsBehindItAreTried() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)));
    runToTheEnd(executor, key -> key <= 9);

    assertEquals(flows(1, 9), triedOnce(1, 9), "each invalid record tried once");
    assertEquals(flows(10, 18), tried(10, 18), "the healthy ones behind them");
    assertTrue(database.pages.contains("after 9"), database.pages.toString());
    assertEquals(9, executor.deferredFlows());
    for (ClusterObserver.Acquisition invalid : acquisitions()) {
      if (key(invalid.flowId()) <= 9) {
        assertEquals(FailureClass.INVALID_RECORD, invalid.failureClass());
      }
    }
  }

  /**
   * Codex's reproduction: a page of 100 invalid records, deferred for only 50 ms, so the waits between batches outlast
   * the first deferrals before the page is passed. Each is still skipped for the rest of the round, so the round gets
   * past them, and reaches the healthy Flow behind.
   */
  @Test
  void aShortDeferralStillLetsTheRoundPassThePage() {
    database.candidates(101, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(100, new PickUpPeers.Position(0, 4)).unresumableBackoff(Duration.ofMillis(50)));
    runToTheEnd(executor, key -> key <= 100);
    assertEquals(flows(1, 100), triedOnce(1, 100), "each invalid record tried once in the round");
    assertEquals(flows(101, 101), tried(101, 101), "the healthy Flow behind them");
    assertFalse(observer.of(ClusterObserver.PickUpBackoff.class).isEmpty(), "no waits: not the case at issue");
  }

  /**
   * What a round remembers of invalid records is what its reads still have: moving on to the next page forgets those
   * of the page passed, so there are never more than a page.
   */
  @Test
  void invalidRecordsOfAPagePassedAreForgotten() {
    database.candidates(6, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1), 0));
    runToTheEnd(executor, key -> key <= 3);
    assertTrue(database.pages.contains("after 3"), database.pages.toString());
    assertEquals(flows(4, 6), tried(4, 6));
    assertEquals(3, executor.peakInvalidRemembered());
    assertEquals(0, executor.invalidRemembered());
  }

  /**
   * Codex's case against moving on after failing batches: one executor, batches of 6, 6 invalid records and then 3
   * healthy Flows, in due order. Deferral passes the invalid ones and tries all three healthy ones; skipping would not.
   */
  @Test
  void aBatchOfInvalidRecordsDoesntSkipTheHealthyFlowsAfterIt() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 1)));
    runToTheEnd(executor, key -> key <= 6);
    assertEquals(flows(1, 6), triedOnce(1, 6));
    assertEquals(flows(7, 9), tried(7, 9));
  }

  @Test
  void onlyInvalidRecordsAreDeferred() {
    database.candidates(3, i -> DUE.plusSeconds(i));
    // Offset 0: batches of all three, so each is tried at every read
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1), 0)
                .firstFailureWait(Duration.ZERO));
    trackFlows(executor);
    executor.pickUp(() -> NODE);
    Function<String, Throwable> causes =
        flowId ->
            switch (flowId) {
              case "flow-1" -> null;
              case "flow-2" -> new MySQLException("Deadlock found", 1213, "40001");
              default -> new MySQLException("Lock wait timeout exceeded", 1205, "HY000");
            };
    for (int i = 0; i < 12; i++) {
      database.failAcquisition(0, causes);
    }
    database.candidates = List.of();
    while (!database.checkouts.isEmpty()) {
      database.failAcquisition(0, causes);
    }
    awaitRounds(executor, 1);
    assertEquals(0, executor.deferredFlows());
    for (ClusterObserver.Acquisition acquisition : acquisitions()) {
      switch (acquisition.flowId()) {
        case "flow-1" -> assertEquals(FailureClass.UNCLASSIFIED, acquisition.failureClass());
        case "flow-2" -> assertNull(acquisition.failureClass(), "a CONFLICT");
        default -> assertEquals(FailureClass.INFRASTRUCTURE, acquisition.failureClass());
      }
    }
    assertEquals(flows(1, 3), tried(1, 3));
  }

  @Test
  void aDeferralExpiresAndTheFlowIsTriedAgain() throws Exception {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(adaptive(3, new PickUpPeers.Position(0, 1)).unresumableBackoff(Duration.ofMillis(300)));
    runToTheEnd(executor, key -> true);
    assertEquals(1, acquisitions().size());
    // Deferred: a round that has nothing else ends without an attempt
    executor.pickUp(() -> NODE);
    awaitRounds(executor, 2);
    assertEquals(1, acquisitions().size());
    Thread.sleep(400);
    executor.pickUp(() -> NODE);
    await(() -> database.checkouts.size() == 1, "tried again");
    database.failAcquisition(0, flowId -> new InvalidFlowRecordException(flowId, "X", "still", null));
    awaitRounds(executor, 3);
    assertEquals(2, acquisitions().size());
  }

  /** Also of Flows never read here again, e.g. finished by another executor: the sweep's timer forgets them. */
  @Test
  void expiredDeferralsAreForgottenWithoutTheirFlowsBeingReadAgain() throws Exception {
    database.candidates(2, i -> DUE);
    ClusterExecutor executor =
        start(adaptive(3, new PickUpPeers.Position(0, 1)).unresumableBackoff(Duration.ofMillis(300)));
    runToTheEnd(executor, key -> true);
    assertEquals(2, executor.deferredFlows());
    database.candidates = List.of();
    executor.sweep();
    assertEquals(2, executor.deferredFlows(), "forgotten before it expired");
    Thread.sleep(400);
    executor.sweep();
    assertEquals(0, executor.deferredFlows());
  }

  /** Pick-up without peers passes a failing Flow after one attempt anyway: as before, it defers nothing. */
  @Test
  void pickUpWithoutPeersDoesntDefer() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            ClusterExecutor.builder(database.pool, "unit")
                .flowTypes(ClusterItFlow.class)
                .drainTimeout(Duration.ofSeconds(5))
                .clusterObserver(observer));
    trackFlows(executor);
    executor.pickUp(() -> NODE);
    database.failAcquisition(0, flowId -> new InvalidFlowRecordException(flowId, "X", "test", null));
    assertEquals(1, executor.pickUpRounds());
    assertEquals(FailureClass.INVALID_RECORD, acquisitions().get(0).failureClass());
    assertEquals(0, executor.deferredFlows());
  }

  // ---------------- Partition ----------------

  /** Interleaved by default: rank 0 of three prefers every third candidate, from the first. */
  @Test
  void interleavedIsTheDefault() {
    database.candidates(9, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            ClusterExecutor.builder(database.pool, "unit")
                .flowTypes(ClusterItFlow.class)
                .drainTimeout(Duration.ofSeconds(5))
                .pickUpPageSize(9)
                .shufflePickUpPage(false)
                .firstFailureWait(Duration.ZERO)
                .clusterObserver(observer)
                .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 3)));
    executor.pickUp(() -> NODE);
    lastBatch(3, flowId -> null);
    assertEquals(List.of("flow-1", "flow-4", "flow-7"), acquisitions().stream().map(a -> a.flowId()).toList());
  }

  // ---------------- Helpers ----------------

  /** Adaptive, at {@code position}, in due order, with failure backoff as in production. */
  private ClusterExecutor.Builder adaptive(int pageSize, PickUpPeers.Position position) {
    return ClusterExecutor.builder(database.pool, "unit")
        .flowTypes(ClusterItFlow.class)
        .drainTimeout(Duration.ofSeconds(5))
        .maxRunning(50)
        .pickUpPageSize(pageSize)
        .shufflePickUpPage(false)
        .clusterObserver(observer)
        .adaptivePickUp((id, snapshot) -> position);
  }

  private ClusterExecutor start(ClusterExecutor.Builder builder) {
    ClusterExecutor executor = builder.build();
    executors.add(executor);
    return executor;
  }

  private void trackFlows(ClusterExecutor executor) {
    database.reserved =
        () -> executor.reservations().snapshot().stream().map(r -> r.flowId).collect(Collectors.toList());
  }

  private void timeReads() {
    Runnable before = database.onPage;
    database.onPage =
        () -> {
          readTimes.add(System.nanoTime());
          before.run();
        };
  }

  /**
   * Runs a round to its end, failing each acquisition as it starts: an invalid record if {@code invalid} says so of
   * its key, otherwise lost to another executor, which then has it: it's gone from the reads after.
   */
  private void runToTheEnd(ClusterExecutor executor, java.util.function.LongPredicate invalid) {
    trackFlows(executor);
    Set<String> taken = ConcurrentHashMap.newKeySet();
    Runnable before = database.onPage;
    database.onPage =
        () -> {
          before.run();
          database.candidates =
              database.candidates.stream()
                  .filter(candidate -> !taken.contains("flow-" + candidate.key()))
                  .collect(Collectors.toList());
        };
    long rounds = executor.pickUpRounds();
    executor.pickUp(() -> NODE);
    long deadline = System.nanoTime() + TIMEOUT_NANOS;
    while (executor.pickUpRounds() == rounds) {
      assertTrue(System.nanoTime() < deadline, "the round didn't end");
      if (database.checkouts.isEmpty()) {
        Thread.onSpinWait();
        continue;
      }
      database.failAcquisition(
          0,
          flowId -> {
            if (invalid.test(key(flowId))) {
              return new InvalidFlowRecordException(flowId, "BEFORE_SOMETHING_NEW", "test", null);
            }
            taken.add(flowId);
            return ClusterExecutor.NotAcquiredException.INSTANCE;
          });
    }
  }

  /**
   * The round's last batch: once it has started, no candidates are left for the read after it, which may wait. Then
   * fails it, as {@link #failBatch}.
   */
  private void lastBatch(int size, Function<String, Throwable> cause) {
    await(() -> database.checkouts.size() >= size, "a batch of " + size);
    database.candidates = List.of();
    failBatch(size, cause);
  }

  /** Waits for a batch of {@code size} to start, then fails it whole, each by {@code cause}. */
  private void failBatch(int size, Function<String, Throwable> cause) {
    await(() -> database.checkouts.size() >= size, "a batch of " + size);
    for (int i = 0; i < size; i++) {
      database.failAcquisition(0, cause);
    }
  }

  private static void awaitRounds(ClusterExecutor executor, long rounds) {
    await(() -> executor.pickUpRounds() >= rounds, rounds + " rounds");
    assertEquals(rounds, executor.pickUpRounds());
  }

  private static void await(BooleanSupplier condition, String what) {
    long deadline = System.nanoTime() + TIMEOUT_NANOS;
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
      try {
        Thread.sleep(1);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(e);
      }
    }
  }

  /** Read {@code k + 1} came at least {@code waits[k]} ms after read {@code k}. */
  private void assertReadsApart(long[] waits) {
    List<Long> times = List.copyOf(readTimes);
    assertEquals(waits.length + 1, times.size(), "reads");
    for (int k = 0; k < waits.length; k++) {
      long apart = times.get(k + 1) - times.get(k);
      assertTrue(
          apart >= TimeUnit.MILLISECONDS.toNanos(waits[k]),
          "read " + (k + 2) + " came " + apart / 1_000_000.0 + " ms after the one before, not " + waits[k]);
    }
  }

  private List<ClusterObserver.Acquisition> acquisitions() {
    return observer.of(ClusterObserver.Acquisition.class);
  }

  /** Of the Flows {@code first} to {@code last}, those tried, each once. */
  private Set<String> tried(int first, int last) {
    Set<String> range = flows(first, last);
    return acquisitions().stream().map(a -> a.flowId()).filter(range::contains).collect(Collectors.toSet());
  }

  /** {@link #tried}, asserting that none was tried more than once. */
  private Set<String> triedOnce(int first, int last) {
    Set<String> range = flows(first, last);
    List<String> attempts = acquisitions().stream().map(a -> a.flowId()).filter(range::contains).toList();
    assertEquals(attempts.size(), Set.copyOf(attempts).size(), "tried again: " + attempts);
    return Set.copyOf(attempts);
  }

  private static Set<String> flows(int first, int last) {
    return IntStream.rangeClosed(first, last).mapToObj(key -> "flow-" + key).collect(Collectors.toSet());
  }

  private static long key(String flowId) {
    return Long.parseLong(flowId.substring("flow-".length()));
  }
}
