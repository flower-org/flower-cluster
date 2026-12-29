package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
 * which spaces a round's reads once its batches keep failing; the local deferral of invalid records (C), which passes
 * a page of them; per-Flow deferral (E), which passes a page of Flows that keep failing otherwise; and A's count as
 * the round moves past a page (option 4). Without a database, as {@link PickUpTest}: its fake fails each acquisition at its checkout,
 * with whatever the test chooses.
 *
 * <p>Some of these wait for the executor's timer, as backoff does: they're timed by lower bounds only.
 */
class PickUpFailuresTest {
  private static final ClusterExecutor.Node NODE = new ClusterExecutor.Node("node", 7);
  private static final ClusterExecutor.Node NEXT_NODE = new ClusterExecutor.Node("node-2", 8);
  private static final LocalDateTime DUE = LocalDateTime.of(2026, 1, 1, 0, 0);
  private static final long TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(10);
  private static final Duration OFF = Duration.ZERO;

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
    // Without per-Flow deferral: the same Flows fail in every batch
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)).perFlowDeferral(OFF, OFF, OFF));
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
    // Failure backoff alone: E's deferrals, the executor's, would outlive the membership, and C1a sizes the new
    // instance's first batch from the rows left, not yet failing
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .firstFailureWait(Duration.ofMillis(300))
                .perFlowDeferral(OFF, OFF, OFF));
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
                .firstFailureWait(Duration.ofSeconds(1))
                // Failure backoff alone, as aNewMembershipStartsWithoutTheOldOnesFailures
                .perFlowDeferral(OFF, OFF, OFF));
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

  // ---------------- E: per-Flow deferral ----------------

  /** The first failure leaves the Flow eligible at once; the second in a row defers it, for 2 s. Not C's deferral. */
  @Test
  void aFlowThatFailsTwiceInARowIsDeferred() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor = start(adaptive(3, new PickUpPeers.Position(0, 1)));
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(2, acquisitions().size());
    for (ClusterObserver.Acquisition acquisition : acquisitions()) {
      assertEquals(FailureClass.INFRASTRUCTURE, acquisition.failureClass());
    }
    assertEquals(
        List.of(new ClusterObserver.FlowDeferral("flow-1", 2, Duration.ofSeconds(2), FailureClass.INFRASTRUCTURE)),
        observer.of(ClusterObserver.FlowDeferral.class));
    assertEquals(1, executor.failingDeferred());
    assertEquals(0, executor.deferredFlows(), "C's deferral is for invalid records only");
  }

  /** The release blocker's other half: a full page of Flows that fail, not as invalid records, ahead of healthy ones. */
  @Test
  void aPageOfFailingFlowsIsPassedAndTheFlowsBehindItAreTried() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)));
    runFailing(executor, flowId -> key(flowId) <= 9 ? infrastructure(flowId) : null);
    for (int key = 1; key <= 9; key++) {
      assertEquals(2, attempts("flow-" + key), "flow-" + key);
    }
    assertEquals(flows(10, 18), tried(10, 18), "the healthy ones behind them");
    assertTrue(database.pages.contains("after 9"), database.pages.toString());
    assertEquals(9, executor.failingDeferred());
    assertEquals(9, observer.of(ClusterObserver.FlowDeferral.class).size());
  }

  /**
   * As C's {@link #aShortDeferralStillLetsTheRoundPassThePage}: deferrals of 1 ms, outlasted by the waits between
   * batches. Each Flow is still skipped for the rest of the round once deferred, so the round gets past the page.
   */
  @Test
  void aShortDeferralStillLetsTheRoundPassAPageOfFailingFlows() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .perFlowDeferral(Duration.ofMillis(1), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    runFailing(executor, flowId -> key(flowId) <= 9 ? infrastructure(flowId) : null);
    for (int key = 1; key <= 9; key++) {
      assertEquals(2, attempts("flow-" + key), "flow-" + key);
    }
    assertEquals(flows(10, 18), tried(10, 18));
    assertFalse(observer.of(ClusterObserver.PickUpBackoff.class).isEmpty(), "no waits: not the case at issue");
  }

  /**
   * A loss to another executor, or a finished Flow, clears the streak; a conflict keeps it as it is: infrastructure,
   * lost, infrastructure, conflict, infrastructure defers the Flow at its fifth attempt, at two failures in a row.
   */
  @Test
  void progressElsewhereClearsTheStreakAndAConflictKeepsIt() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(adaptive(3, new PickUpPeers.Position(0, 1)).firstFailureWait(Duration.ZERO));
    int[] attempt = {0};
    runFailing(
        executor,
        flowId ->
            switch (++attempt[0]) {
              case 2 -> ClusterExecutor.NotAcquiredException.INSTANCE;
              case 4 -> new MySQLException("Deadlock found", 1213, "40001");
              default -> infrastructure(flowId);
            });
    assertEquals(5, acquisitions().size());
    assertEquals(
        List.of(new ClusterObserver.FlowDeferral("flow-1", 2, Duration.ofSeconds(2), FailureClass.INFRASTRUCTURE)),
        observer.of(ClusterObserver.FlowDeferral.class));
  }

  /**
   * P1: once something is won, the round no longer keeps skipping the Flows E deferred: those whose deferral is over
   * are tried again in the same round. Here, deferred for 100 ms, while the round goes on winning Flows behind them.
   */
  @Test
  void aWinLetsTheRoundRetryFlowsWhoseDeferralIsOver() {
    database.candidates = keys(1, 30);
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .perFlowDeferral(Duration.ofMillis(100), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    runFailing(
        executor,
        flowId -> {
          long key = key(flowId);
          if (key <= 3) {
            return infrastructure(flowId);
          }
          if (key == 10) {
            sleep(150);
          }
          recordWin(executor);
          return null;
        });
    assertEquals(1, executor.pickUpRounds());
    // Without P1, each twice, as the round skipped them to its end
    long tries = attempts("flow-1") + attempts("flow-2") + attempts("flow-3");
    assertTrue(tries > 6, "not tried again after a win: " + tries + " attempts");
  }

  /**
   * P1 keeps the walk without wins: nothing won, so the round still skips the Flows it deferred though their
   * deferral is over, and passes the page. Each is tried twice.
   */
  @Test
  void withoutAWinTheRoundStillSkipsWhatItDeferred() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .perFlowDeferral(Duration.ofMillis(1), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    runFailing(executor, flowId -> key(flowId) <= 9 ? infrastructure(flowId) : null);
    for (int key = 1; key <= 9; key++) {
      assertEquals(2, attempts("flow-" + key), "flow-" + key);
    }
    assertTrue(database.pages.contains("after 9"), database.pages.toString());
  }

  /**
   * P4: a failure that takes longer than the streak's expiry doesn't start it over: measured to the attempt's start.
   * Expiry 100 ms, each failure 200 ms: deferred at the second, as with fast ones.
   */
  @Test
  void aSlowFailureContinuesTheStreak() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofSeconds(2), Duration.ofMillis(100), Duration.ofHours(1)));
    runFailing(
        executor,
        flowId -> {
          sleep(200);
          return infrastructure(flowId);
        });
    assertEquals(2, acquisitions().size());
    assertEquals(
        List.of(new ClusterObserver.FlowDeferral("flow-1", 2, Duration.ofSeconds(2), FailureClass.INFRASTRUCTURE)),
        observer.of(ClusterObserver.FlowDeferral.class));
  }

  /** P4: a purge while an attempt is in flight keeps its streak, though the last failure is older than the expiry. */
  @Test
  void aPurgeKeepsTheStreakOfAnAttemptInFlight() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofSeconds(2), Duration.ofMillis(100), Duration.ofHours(1)));
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> {
          if (++attempt[0] == 2) {
            sleep(200);
            executor.sweep();
            assertEquals(1, executor.failureStreaks(), "purged while its attempt was in flight");
          }
          return infrastructure(flowId);
        });
    assertEquals(2, acquisitions().size());
    assertEquals(1, observer.of(ClusterObserver.FlowDeferral.class).size());
    // Once it's settled and stale, a purge takes it, as before
    sleep(150);
    executor.sweep();
    assertEquals(1, executor.failureStreaks(), "deferred: kept while its deferral lasts");
  }

  /**
   * P3: a round that skipped deferred Flows schedules one at the earliest expiry, so the Flow is tried again without a
   * poll or a request, and not before its deferral is over.
   */
  @Test
  void aDeferralsExpiryStartsARound() {
    database.candidates(1, i -> DUE);
    timeReads();
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(300), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    long[] deferredAt = {0};
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> {
          if (++attempt[0] == 2) {
            deferredAt[0] = System.nanoTime();
          }
          return infrastructure(flowId);
        });
    assertTrue(executor.expiryWakePending());
    // Another round skipping it meanwhile schedules no second one
    long reads = database.pages.size();
    executor.pickUp(() -> NODE);
    assertEquals(reads + 1, database.pages.size());
    assertEquals(2, executor.pickUpRounds());

    await(() -> database.checkouts.size() == 1, "tried again at the expiry");
    long readAt = readTimes.get(readTimes.size() - 1);
    assertTrue(
        readAt - deferredAt[0] >= TimeUnit.MILLISECONDS.toNanos(300),
        "read " + TimeUnit.NANOSECONDS.toMillis(readAt - deferredAt[0]) + " ms after the deferral");
    database.failAcquisition(0, PickUpFailuresTest::infrastructure);
    awaitRounds(executor, 3);
    assertEquals(3, acquisitions().size());
  }

  /** P3 without a busy loop: a Flow that keeps failing is tried about once a deferral, one round each. */
  @Test
  void expiryRoundsComeOncePerDeferral() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(200), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    executor.pickUp(() -> NODE);
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1_100);
    while (System.nanoTime() < end) {
      if (!database.checkouts.isEmpty()) {
        database.failAcquisition(0, PickUpFailuresTest::infrastructure);
      }
      Thread.onSpinWait();
    }
    // The first round's two attempts, then one a deferral: 2 + 1,100 / 200 at most
    long rounds = executor.pickUpRounds();
    assertTrue(rounds >= 3 && rounds <= 7, rounds + " rounds");
    assertTrue(acquisitions().size() <= 2 + 6, acquisitions().size() + " attempts");
  }

  /**
   * REL-03d finding 1: flow-1's deferral has expired, but it's no longer read here, as another executor took it, so
   * nothing forgets it; flow-2 is still deferred. The wake-up waits for flow-2's expiry, rather than coming at once
   * for flow-1's, again and again, a read each, until a purge.
   */
  @Test
  void anExpiredDeferralOfAFlowGoneDoesntHurryTheWakeUp() throws Exception {
    timeReads();
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                // Reads purge only hourly: the expired deferral stays unless the wake-up forgets it
                .perFlowDeferral(Duration.ofMillis(300), Duration.ofSeconds(10), Duration.ofHours(1)));
    executor.requestedAs(() -> NODE);
    database.candidates = keys(1, 1);
    runFailing(executor, PickUpFailuresTest::infrastructure);
    // Taken elsewhere: gone from the reads, and its deferral expires meanwhile; its wake-up's round reads nothing
    database.candidates = List.of();
    Thread.sleep(450);
    assertEquals(1, executor.failingDeferred(), "flow-1's expired deferral");
    database.candidates = keys(2, 2);
    // When flow-2's second failure is reported: its deferral starts after this, so its expiry is at least 300 ms on
    long[] deferredAt = {0};
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> {
          if (++attempt[0] == 2) {
            deferredAt[0] = System.nanoTime();
          }
          return infrastructure(flowId);
        });
    long deferred = deferredAt[0];
    int reads = readTimes.size();

    await(() -> database.checkouts.size() == 1, "flow-2 tried again at its expiry");
    List<Long> after = List.copyOf(readTimes.subList(reads, readTimes.size()));
    assertEquals(1, after.size(), "reads before flow-2's expiry: " + after.size());
    assertTrue(after.get(0) - deferred >= TimeUnit.MILLISECONDS.toNanos(300), "woken before flow-2's expiry");
    database.candidates = List.of();
    database.failAcquisition(0, PickUpFailuresTest::infrastructure);
  }

  /**
   * REL-03d finding 2: the node is lost while a round runs as it, and replaced. The old round ends after the loss and
   * schedules nothing, so the new node's round schedules its own wake-up, and the Flow is tried again as the new node
   * at its expiry.
   */
  @Test
  void aRoundEndingAfterItsNodeWasLostLeavesTheWakeUpToTheNewOne() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(300), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> {
          if (++attempt[0] == 2) {
            // Lost and replaced as the round's last batch ends, as onLost and a new instance do
            executor.requestedAs(() -> NEXT_NODE);
            executor.cancelFailureWait();
          }
          return infrastructure(flowId);
        });
    assertFalse(executor.expiryWakePending(), "the lost node's round scheduled a wake-up");

    // The new node's round skips the Flow, and schedules its own
    executor.pickUp(() -> NEXT_NODE);
    assertEquals(2, executor.pickUpRounds());
    assertTrue(executor.expiryWakePending());
    await(() -> database.checkouts.size() == 1, "tried again as the new node at its expiry");
    database.candidates = List.of();
    database.failAcquisition(0, PickUpFailuresTest::infrastructure);
  }

  /**
   * REL-03d, staggered expiries: flow-1 and flow-2 are deferred about 200 ms apart, and the round goes on past
   * flow-1's expiry, still skipping both, without a win, on flow-3, which is lost to other executors and then taken.
   * As it ends, flow-1 is eligible already: a round follows at once, rather than at flow-2's expiry, and tries it,
   * with a single read. Then flow-2 is tried at its own expiry.
   */
  @Test
  void aFlowWhoseDeferralExpiredDuringTheRoundIsTriedPromptly() {
    database.candidates = keys(1, 3);
    timeReads();
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .adaptivePickUp((id, snapshot) -> new PickUpPeers.Position(0, 1), 0)
                .firstFailureWait(Duration.ZERO)
                .perFlowDeferral(Duration.ofMillis(300), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    long[] deferredAt = new long[3];
    int[] tries = new int[4];
    runFailing(
        executor,
        flowId -> {
          int key = (int) key(flowId);
          int attempt = ++tries[key];
          if (key == 3) {
            // Lost to others, staying in the reads, until past flow-1's expiry; then taken
            if (deferredAt[1] == 0 || System.nanoTime() - deferredAt[1] < TimeUnit.MILLISECONDS.toNanos(350)) {
              sleep(20);
              return ClusterExecutor.NotAcquiredException.INSTANCE;
            }
            return null;
          }
          if (attempt == 2) {
            if (key == 2) {
              sleep(200);
            }
            deferredAt[key] = System.nanoTime();
          }
          return infrastructure(flowId);
        });
    long ended = System.nanoTime();
    assertEquals(2, tries[1]);
    assertEquals(2, tries[2]);
    assertTrue(ended - deferredAt[1] >= TimeUnit.MILLISECONDS.toNanos(300), "the round ended before flow-1's expiry");
    long flow2Expiry = deferredAt[2] + TimeUnit.MILLISECONDS.toNanos(300);
    assertTrue(ended < flow2Expiry, "the round ended after flow-2's expiry: not the case at issue");
    int reads = readTimes.size();

    await(() -> database.checkouts.size() == 1, "flow-1 tried again");
    assertEquals(1, readTimes.size() - reads, "reads before it");
    long readAt = readTimes.get(readTimes.size() - 1);
    assertTrue(readAt < flow2Expiry, "waited for flow-2's expiry");
    List<String> retried = new ArrayList<>();
    database.failAcquisition(
        0,
        flowId -> {
          retried.add(flowId);
          return infrastructure(flowId);
        });
    assertEquals(List.of("flow-1"), retried);

    await(() -> database.checkouts.size() == 1, "flow-2 tried at its expiry");
    assertTrue(readTimes.get(readTimes.size() - 1) - flow2Expiry >= 0, "flow-2 tried before its expiry");
    assertTrue(readTimes.size() - reads <= 3, (readTimes.size() - reads) + " reads");
    database.candidates = List.of();
    database.failAcquisition(0, PickUpFailuresTest::infrastructure);
  }

  @Test
  void aShutdownCancelsTheExpiryRound() throws Exception {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(200), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertTrue(executor.expiryWakePending());
    executor.shutdown().get(30, TimeUnit.SECONDS);
    assertFalse(executor.expiryWakePending());
    int reads = database.pages.size();
    Thread.sleep(400);
    assertEquals(reads, database.pages.size(), "read after the shutdown");
  }

  /** A membership loss cancels it, as it does a backoff's wait: the next instance's rounds are its own. */
  @Test
  void aMembershipLossCancelsTheExpiryRound() throws Exception {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(200), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    executor.requestedAs(() -> NODE);
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertTrue(executor.expiryWakePending());
    // As onLost does
    executor.requestedAs(() -> null);
    executor.cancelFailureWait();
    assertFalse(executor.expiryWakePending());
    int reads = database.pages.size();
    Thread.sleep(400);
    assertEquals(reads, database.pages.size(), "read for a lost node");
  }

  /** An unknown outcome keeps the streak as it is: infrastructure, unknown, infrastructure defers at the third. */
  @Test
  void anUnknownOutcomeKeepsTheStreak() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(adaptive(3, new PickUpPeers.Position(0, 1)).firstFailureWait(Duration.ZERO));
    int[] attempt = {0};
    runFailing(
        executor,
        flowId ->
            ++attempt[0] == 2
                ? new CommitOutcomeUnknownException(new RuntimeException("lost"))
                : infrastructure(flowId));
    assertEquals(3, acquisitions().size());
    assertEquals(Outcome.OUTCOME_UNKNOWN, acquisitions().get(1).outcome());
    assertEquals(
        List.of(new ClusterObserver.FlowDeferral("flow-1", 2, Duration.ofSeconds(2), FailureClass.INFRASTRUCTURE)),
        observer.of(ClusterObserver.FlowDeferral.class));
  }

  /**
   * A lock found gone keeps the streak as it is, and ends the round: the next round's first failure is the Flow's
   * second in a row, and defers it at once.
   */
  @Test
  void aLockGoneKeepsTheStreak() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor = start(adaptive(3, new PickUpPeers.Position(0, 1)));
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> ++attempt[0] == 2 ? new LockNotFoundException(NODE.lockId()) : infrastructure(flowId));
    assertEquals(2, acquisitions().size(), "the lock gone ends the round");
    assertEquals(Outcome.LOCK_GONE, acquisitions().get(1).outcome());
    assertEquals(List.of(), observer.of(ClusterObserver.FlowDeferral.class));
    assertEquals(1, executor.failureStreaks());

    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(3, acquisitions().size(), "deferred at its first failure of the round");
    assertEquals(
        List.of(new ClusterObserver.FlowDeferral("flow-1", 2, Duration.ofSeconds(2), FailureClass.INFRASTRUCTURE)),
        observer.of(ClusterObserver.FlowDeferral.class));
  }

  /** The streak outlives the deferral: once it expires, the next failure defers the Flow again, at once. */
  @Test
  void theNextFailureAfterADeferralDefersAgain() throws Exception {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(200), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    runFailing(executor, PickUpFailuresTest::unclassified);
    assertEquals(2, acquisitions().size());
    // Still deferred: nothing tried
    runFailing(executor, PickUpFailuresTest::unclassified);
    assertEquals(2, acquisitions().size());
    Thread.sleep(250);
    runFailing(executor, PickUpFailuresTest::unclassified);
    assertEquals(3, acquisitions().size(), "deferred again at its first failure");
    assertEquals(
        List.of(2, 3),
        observer.of(ClusterObserver.FlowDeferral.class).stream().map(d -> d.failures()).toList());
    assertEquals(FailureClass.UNCLASSIFIED, observer.of(ClusterObserver.FlowDeferral.class).get(1).failureClass());
  }

  /** A streak quiet for the expiry starts over: the Flow is eligible again after its next failure. */
  @Test
  void aQuietStreakStartsOver() throws Exception {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofSeconds(2), Duration.ofMillis(100), Duration.ofSeconds(1)));
    // One failure, and then it's gone from the reads
    runFailing(
        executor,
        flowId -> {
          database.candidates = List.of();
          return infrastructure(flowId);
        });
    assertEquals(1, acquisitions().size());
    assertEquals(1, executor.failureStreaks());
    Thread.sleep(150);
    database.candidates(1, i -> DUE);
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(3, acquisitions().size(), "tried twice more: its old failure didn't count");
    assertEquals(
        List.of(2), observer.of(ClusterObserver.FlowDeferral.class).stream().map(d -> d.failures()).toList());
  }

  /** An invalid record goes to C, and its streak is dropped: one record, one deferral. */
  @Test
  void anInvalidRecordGoesToCAndDropsTheStreak() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor = start(adaptive(3, new PickUpPeers.Position(0, 1)));
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> ++attempt[0] == 1 ? infrastructure(flowId) : new InvalidFlowRecordException(flowId, "X", "test", null));
    assertEquals(2, acquisitions().size());
    assertEquals(1, executor.deferredFlows());
    assertEquals(0, executor.failingDeferred());
    assertEquals(0, executor.failureStreaks());
    assertEquals(List.of(), observer.of(ClusterObserver.FlowDeferral.class));
  }

  /**
   * Expired deferrals and stale streaks are purged, also of Flows not read again: by the sweep, and at reads at most
   * once per purge interval.
   */
  @Test
  void staleDeferralsAndStreaksArePurgedByTheSweep() throws Exception {
    database.candidates(2, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(100), Duration.ofMillis(100), Duration.ofHours(1)));
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(2, executor.failingDeferred());
    assertEquals(2, executor.failureStreaks());
    executor.sweep();
    assertEquals(2, executor.failingDeferred(), "purged before it expired");
    assertEquals(2, executor.failureStreaks());
    database.candidates = List.of();
    Thread.sleep(250);
    // A read purges no more often than the interval
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(2, executor.failingDeferred());
    executor.sweep();
    assertEquals(0, executor.failingDeferred());
    assertEquals(0, executor.failureStreaks());
    assertEquals(2, executor.peakFailingDeferred());
    assertEquals(2, executor.peakFailureStreaks());
  }

  @Test
  void staleDeferralsAndStreaksArePurgedAtReads() throws Exception {
    database.candidates(2, i -> DUE);
    ClusterExecutor executor =
        start(
            adaptive(3, new PickUpPeers.Position(0, 1))
                .perFlowDeferral(Duration.ofMillis(100), Duration.ofMillis(100), Duration.ofMillis(1)));
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(2, executor.failingDeferred());
    database.candidates = List.of();
    Thread.sleep(250);
    runFailing(executor, PickUpFailuresTest::infrastructure);
    assertEquals(0, executor.failingDeferred());
    assertEquals(0, executor.failureStreaks());
  }

  /** Skipped rows are counted only for the benchmark, which asks for it; otherwise nothing is counted. */
  @Test
  void skippedRowsAreCountedOnlyWhenAsked() {
    database.candidates(2, i -> DUE);
    ClusterExecutor quiet = start(adaptive(3, new PickUpPeers.Position(0, 1)));
    runFailing(quiet, PickUpFailuresTest::invalid);
    // Read again after the invalid records' batch: both skipped as C deferred them
    runFailing(quiet, PickUpFailuresTest::invalid);
    assertEquals(2, quiet.deferredFlows());
    assertArrayEquals(new long[] {0, 0, 0}, quiet.skippedRows());

    ClusterExecutor counting = start(adaptive(3, new PickUpPeers.Position(0, 1)).countSkippedRows());
    runFailing(counting, PickUpFailuresTest::invalid);
    runFailing(counting, PickUpFailuresTest::invalid);
    long[] skipped = counting.skippedRows();
    assertTrue(skipped[ClusterExecutor.Skip.UNUSABLE.ordinal()] >= 2, java.util.Arrays.toString(skipped));
    assertEquals(0, skipped[ClusterExecutor.Skip.FAILING.ordinal()]);
  }

  /** Pick-up without peers keeps no streaks: as before, it tries each Flow once a round. */
  @Test
  void pickUpWithoutPeersKeepsNoStreaks() {
    database.candidates(1, i -> DUE);
    ClusterExecutor executor =
        start(
            ClusterExecutor.builder(database.pool, "unit")
                .flowTypes(ClusterItFlow.class)
                .drainTimeout(Duration.ofSeconds(5))
                .clusterObserver(observer));
    trackFlows(executor);
    for (int round = 1; round <= 3; round++) {
      executor.pickUp(() -> NODE);
      database.failAcquisition(0, PickUpFailuresTest::infrastructure);
    }
    assertEquals(3, acquisitions().size());
    assertEquals(0, executor.failureStreaks());
    assertEquals(0, executor.failingDeferred());
  }

  // ---------------- A's count as the round moves on (option 4) ----------------

  @Test
  void restoringTheCountNeverRaisesIt() {
    ClusterExecutor.FailureBackoff backoff = new ClusterExecutor.FailureBackoff(NODE);
    for (int i = 0; i < 3; i++) {
      backoff.settle(false, true, 10, 1_000);
    }
    backoff.restore(5);
    assertEquals(3, backoff.failingBatches());
    backoff.restore(1);
    assertEquals(1, backoff.failingBatches());
    assertTrue(backoff.remaining() > 0, "the wait set stays");
    backoff.restore(0);
    assertEquals(0, backoff.failingBatches());
    assertTrue(backoff.remaining() <= 0);
  }

  /**
   * REL-03a's I200 in small: two pages of invalid records, then healthy Flows. Moving past each page sets the count
   * back to what it was as the round reached it, none: the next page's waits start over.
   */
  @Test
  void passingAPageOfInvalidRecordsRestoresTheCount() {
    database.candidates(27, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    List<Integer> counts = countsAtReads(executor);
    runFailing(executor, flowId -> key(flowId) <= 18 ? invalid(flowId) : null);
    assertTrue(countAt(counts, 0, "first") == 0, counts.toString());
    assertTrue(maxBefore(counts, 0, "after 9") >= 2, "page one's batches failed: " + counts);
    assertEquals(0, countAt(counts, 0, "after 9"));
    assertTrue(maxBefore(counts, indexOf(0, "after 9"), "after 18") >= 2, "page two's: " + counts);
    assertEquals(0, countAt(counts, 0, "after 18"));
    assertEquals(flows(19, 27), tried(19, 27));
  }

  /** A page E deferred may be an outage: moving past it keeps the count, and A keeps pacing the round. */
  @Test
  void passingAPageOfFailingFlowsKeepsTheCount() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    List<Integer> counts = countsAtReads(executor);
    runFailing(executor, flowId -> key(flowId) <= 9 ? infrastructure(flowId) : null);
    assertTrue(countAt(counts, 0, "after 9") >= 2, counts + " at " + database.pages);
  }

  /**
   * Flows failing for infrastructure, then a page of invalid records: passing that page sets the count back to what it
   * was as the round reached it, what the infrastructure failures made it, not to none.
   */
  @Test
  void passingInvalidRecordsAfterOtherFailuresKeepsTheirCount() {
    database.candidates(27, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    List<Integer> counts = countsAtReads(executor);
    runFailing(
        executor,
        flowId -> key(flowId) <= 9 ? infrastructure(flowId) : key(flowId) <= 18 ? invalid(flowId) : null);
    int reached = countAt(counts, 0, "after 9");
    assertTrue(reached >= 2, counts.toString());
    assertTrue(maxBefore(counts, indexOf(0, "after 9"), "after 18") > reached, "page two's failures: " + counts);
    assertEquals(reached, countAt(counts, 0, "after 18"));
  }

  /** Invalid records and Flows that fail otherwise, on one page: the count is kept. */
  @Test
  void passingAPageOfBothKeepsTheCount() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    List<Integer> counts = countsAtReads(executor);
    runFailing(
        executor,
        flowId -> key(flowId) <= 4 ? invalid(flowId) : key(flowId) <= 9 ? infrastructure(flowId) : null);
    assertTrue(countAt(counts, 0, "after 9") >= 2, counts + " at " + database.pages);
  }

  /** A page whose invalid records were all passed, but for one Flow run here already: the count is kept. */
  @Test
  void passingAPageWithAFlowRunHereKeepsTheCount() {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    executor.executionReserved("flow-9");
    List<Integer> counts = countsAtReads(executor);
    runFailing(executor, flowId -> key(flowId) <= 8 ? invalid(flowId) : null);
    assertEquals(0, attempts("flow-9"));
    assertTrue(countAt(counts, 0, "after 9") >= 2, counts + " at " + database.pages);
  }

  /**
   * Codex's sequence: page one's invalid records deferred by C in an earlier round, page two failing for
   * infrastructure. Passing page one again, with no failures of its own, doesn't undo the count page two built up, and
   * page two adds to it.
   */
  @Test
  void passingAPageDeferredEarlierDoesntUndoTheCountOfFailuresAfterIt() throws Exception {
    database.candidates(18, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofMillis(200))
                .perFlowDeferral(Duration.ofMillis(300), Duration.ofSeconds(10), Duration.ofSeconds(1)));
    List<Integer> counts = countsAtReads(executor);
    Function<String, Throwable> causes = flowId -> key(flowId) <= 9 ? invalid(flowId) : infrastructure(flowId);
    runFailing(executor, causes);
    assertEquals(0, countAt(counts, 0, "after 9"), "round one passes page one's own invalid records");
    int afterRoundOne = executor.failingBatches();
    assertTrue(afterRoundOne >= 2, "page two's failing batches: " + counts);

    // Page two's deferrals expire; page one's don't
    Thread.sleep(350);
    int roundTwo = database.pages.size();
    runFailing(executor, causes);
    assertEquals("first", database.pages.get(roundTwo));
    assertEquals(afterRoundOne, counts.get(roundTwo));
    assertEquals(afterRoundOne, countAt(counts, roundTwo, "after 9"), "passing page one again undid it");
    assertTrue(executor.failingBatches() > afterRoundOne, "page two's failures add to it: " + counts);
    assertEquals(0, acquisitions().stream().filter(a -> key(a.flowId()) <= 9).count() - 9, "page one tried again");
  }

  /**
   * P5, REL-03b finding 3: a win at the page starts the restore over. The round reaches page one with 4 failing
   * batches from the round before; a Flow there is won, which starts A's count over; then only invalid records fail.
   * Passing the page takes away what they added since the win, leaving none, rather than going back to the 4 the round
   * arrived with. Before P5 it was 3 here.
   */
  @Test
  void aWinAtThePageStartsTheRestoreOver() throws Exception {
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofMillis(200))
                .perFlowDeferral(OFF, OFF, OFF));
    // Round one: 4 failing batches of 1, then the Flows go elsewhere
    database.candidates = keys(1, 3);
    int[] attempt = {0};
    runFailing(executor, flowId -> ++attempt[0] <= 4 ? infrastructure(flowId) : null);
    assertEquals(4, executor.failingBatches());

    // Round two: flow-10 is won in the first batch, then flow-11 to flow-19's records can't be used
    database.candidates = keys(10, 28);
    List<Integer> counts = countsAtReads(executor);
    runFailing(
        executor,
        flowId -> {
          long key = key(flowId);
          if (key == 10) {
            recordWin(executor);
            return null;
          }
          return key <= 19 ? invalid(flowId) : null;
        });
    assertTrue(acquisitions().stream().anyMatch(a -> a.flowId().equals("flow-10")));
    assertTrue(maxBefore(counts, 0, "after 19") >= 1, "the invalid records' failing batches: " + counts);
    assertEquals(0, countAt(counts, 0, "after 19"), "restored to what the round arrived with: " + counts);
  }

  /**
   * P5, the veto: a failure other than an invalid record's before the win no longer keeps the restore from happening
   * after it. Flow-10 fails for infrastructure, then is won; then only invalid records fail on the page.
   */
  @Test
  void aWinAtThePageForgetsTheFailuresBeforeIt() {
    ClusterExecutor executor =
        start(
            adaptive(9, new PickUpPeers.Position(0, 3))
                .pollInterval(Duration.ofMillis(200))
                .perFlowDeferral(OFF, OFF, OFF));
    database.candidates = keys(10, 28);
    List<Integer> counts = countsAtReads(executor);
    int[] tenth = {0};
    runFailing(
        executor,
        flowId -> {
          long key = key(flowId);
          if (key == 10) {
            if (++tenth[0] == 1) {
              return infrastructure(flowId);
            }
            recordWin(executor);
            return null;
          }
          return key <= 19 ? invalid(flowId) : null;
        });
    assertEquals(2, attempts("flow-10"));
    assertTrue(maxBefore(counts, 0, "after 19") >= 1, "the invalid records' failing batches: " + counts);
    assertEquals(0, countAt(counts, 0, "after 19"), counts.toString());
  }

  /** A round that ends without moving on, and an empty read, keep the count. */
  @Test
  void aRoundThatDoesntMoveOnKeepsTheCount() {
    // A short page: the round ends on it
    database.candidates(5, i -> DUE.plusSeconds(i));
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).pollInterval(Duration.ofMillis(200)));
    runFailing(executor, PickUpFailuresTest::invalid);
    int count = executor.failingBatches();
    assertTrue(count >= 2, "its batches failed: " + count);
    // All of it deferred: read, every row skipped, and not moved on
    runFailing(executor, PickUpFailuresTest::invalid);
    assertEquals(count, executor.failingBatches());
    // An empty read
    database.candidates = List.of();
    runFailing(executor, PickUpFailuresTest::invalid);
    assertEquals(count, executor.failingBatches());
    assertEquals(5, acquisitions().size());
  }

  // ---------------- C1a: batches sized from the eligible rows while they're not failing ----------------

  /**
   * C1a: six of a page of nine are deferred here (C, from the round before), three are eligible, and batches aren't
   * failing. Rank 0 of three sizes its batch from the three: ceil(3 / 3.5) = 1, not ceil(9 / 3.5) = 3, so it doesn't
   * reach into the others' rows.
   */
  @Test
  void aBatchIsSizedFromTheRowsItWouldTry() {
    assertEquals(List.of(1), firstBatchesWithSixOfNineDeferred(true));
  }

  /** The benchmark's comparison arm: sized from every row read, as before C1. */
  @Test
  void withoutC1ABatchIsSizedFromEveryRowRead() {
    assertEquals(List.of(3), firstBatchesWithSixOfNineDeferred(false));
  }

  /** Nothing skipped: every row is eligible, and the batch is sized as before. */
  @Test
  void aHealthyPageIsSizedAsBefore() {
    database.candidates = keys(1, 9);
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)));
    runFailing(executor, flowId -> null);
    assertEquals(3, observer.of(ClusterObserver.PickUpBatch.class).get(0).planned());
  }

  /** Every row skipped: sized from the page, as before, and the page is still passed with each skip counted. */
  @Test
  void aPageWithNothingEligibleIsStillPassed() {
    database.candidates = keys(1, 9);
    ClusterExecutor executor = start(adaptive(9, new PickUpPeers.Position(0, 3)).countSkippedRows());
    runToTheEnd(executor, key -> true);
    database.candidates = keys(1, 18);
    int batches = observer.of(ClusterObserver.PickUpBatch.class).size();
    runFailing(executor, flowId -> null);
    ClusterObserver.PickUpBatch first = observer.of(ClusterObserver.PickUpBatch.class).get(batches);
    assertEquals(3, first.planned());
    assertEquals(0, first.attempted());
    assertTrue(database.pages.contains("after 9"), database.pages.toString());
    assertEquals(flows(10, 18), tried(10, 18));
    assertTrue(executor.skippedRows()[ClusterExecutor.Skip.UNUSABLE.ordinal()] >= 9);
  }

  /**
   * C1a, both ways: flow-1 to flow-6 deferred, flow-7 to flow-12 eligible, on a page of 12. Not failing, the first
   * batch is sized from the six: ceil(6 / 3.5) = 2. It fails, so the next is sized from the page, at once, though A
   * doesn't wait after one failing batch: ceil(12 / 3.5) = 4. That one wins, so the one after is sized from what's
   * eligible again: the two that failed, ceil(2 / 3.5) = 1, rather than ceil(8 / 3.5) = 3.
   */
  @Test
  void aBatchIsSizedFromThePageOnceBatchesFailAndFromTheEligibleRowsAgainAfterAWin() {
    ClusterExecutor executor = start(adaptive(12, new PickUpPeers.Position(0, 3)));
    deferSixWithoutFailingBatches(executor, 12);
    database.candidates = keys(1, 12);
    int batches = observer.of(ClusterObserver.PickUpBatch.class).size();
    int[] attempt = {0};
    runFailing(
        executor,
        flowId -> {
          int n = ++attempt[0];
          if (n <= 2) {
            return infrastructure(flowId);
          }
          if (n == 3) {
            recordWin(executor);
          }
          return null;
        });
    List<ClusterObserver.PickUpBatch> round = observer.of(ClusterObserver.PickUpBatch.class);
    List<Integer> planned = round.subList(batches, round.size()).stream().map(b -> b.planned()).toList();
    assertEquals(List.of(2, 4, 1), planned.subList(0, 3), planned.toString());
    assertEquals(2, round.get(batches).attempted());
  }

  /**
   * C1a keeps the outage walk: a page whose rows all fail is passed in as many reads as without C1, as the batches
   * are sized from the page once they fail. C1 alone took 31 reads to pass a page of 100 as rank 0 of 4, against 11.
   */
  @Test
  void aPageOfFailingFlowsIsWalkedAsFastAsWithoutC1() {
    List<Integer> reads = new ArrayList<>();
    for (boolean eligibleSizing : new boolean[] {false, true}) {
      database.pages.clear();
      database.candidates = keys(1, 18);
      ClusterExecutor executor =
          start(adaptive(9, new PickUpPeers.Position(0, 3)).eligibleBatchSizing(eligibleSizing));
      runFailing(executor, flowId -> key(flowId) <= 9 ? infrastructure(flowId) : null);
      reads.add(database.pages.indexOf("after 9"));
    }
    assertTrue(reads.get(0) > 0, reads.toString());
    assertEquals(reads.get(0), reads.get(1), "reads to pass the page, without C1 and with C1a");
  }

  /**
   * Flow-1 to flow-6 deferred by C, on {@code executor}, and A's count at none again: their failing batches, and
   * then a batch that wins, a Flow taken elsewhere ahead of them on a page of {@code pageSize}.
   */
  private void deferSixWithoutFailingBatches(ClusterExecutor executor, int pageSize) {
    database.candidates = keys(1, 6);
    runToTheEnd(executor, key -> true);
    assertEquals(6, executor.deferredFlows());
    assertTrue(executor.failingBatches() > 0);
    database.candidates = keys(100, 100);
    runFailing(
        executor,
        flowId -> {
          recordWin(executor);
          return null;
        });
    assertEquals(0, executor.failingBatches(), "a win starts A's count over");
  }

  /** The planned size of round two's first batch, with flow-1 to flow-6 deferred by C, and batches not failing. */
  private List<Integer> firstBatchesWithSixOfNineDeferred(boolean eligibleSizing) {
    ClusterExecutor executor =
        start(adaptive(9, new PickUpPeers.Position(0, 3)).eligibleBatchSizing(eligibleSizing));
    deferSixWithoutFailingBatches(executor, 9);
    database.candidates = keys(1, 9);
    int batches = observer.of(ClusterObserver.PickUpBatch.class).size();
    runFailing(executor, flowId -> null);
    ClusterObserver.PickUpBatch first = observer.of(ClusterObserver.PickUpBatch.class).get(batches);
    assertEquals(9, first.visible());
    return List.of(first.planned());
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
    runFailing(executor, flowId -> invalid.test(key(flowId)) ? invalid(flowId) : null);
  }

  /**
   * Runs a round to its end, failing each acquisition as it starts with {@code cause}; if that's null, lost to another
   * executor, which then has it: it's gone from the reads after.
   */
  private void runFailing(ClusterExecutor executor, Function<String, Throwable> cause) {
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
            Throwable failure = cause.apply(flowId);
            if (failure != null) {
              return failure;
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

  private static Throwable invalid(String flowId) {
    return new InvalidFlowRecordException(flowId, "BEFORE_SOMETHING_NEW", "test", null);
  }

  private static Throwable infrastructure(String flowId) {
    return new MySQLException("Lock wait timeout exceeded", 1205, "HY000");
  }

  private static Throwable unclassified(String flowId) {
    return new IllegalStateException("test");
  }

  /** A's count as each page is read from now on, in the order of {@code database.pages}. */
  private List<Integer> countsAtReads(ClusterExecutor executor) {
    List<Integer> counts = Collections.synchronizedList(new ArrayList<>(Collections.nCopies(database.pages.size(), -1)));
    Runnable before = database.onPage;
    database.onPage =
        () -> {
          counts.add(executor.failingBatches());
          before.run();
        };
    return counts;
  }

  /** The index of the first read of {@code page} from {@code from} on. */
  private int indexOf(int from, String page) {
    List<String> pages = List.copyOf(database.pages);
    for (int i = from; i < pages.size(); i++) {
      if (pages.get(i).equals(page)) {
        return i;
      }
    }
    throw new AssertionError(page + " not read from " + from + ": " + pages);
  }

  /** A's count at the first read of {@code page} from {@code from} on. */
  private int countAt(List<Integer> counts, int from, String page) {
    return counts.get(indexOf(from, page));
  }

  /** The highest of A's counts at reads from {@code from} up to the first of {@code page}. */
  private int maxBefore(List<Integer> counts, int from, String page) {
    return counts.subList(from, indexOf(from, page)).stream().mapToInt(Integer::intValue).max().orElse(0);
  }

  /** Candidates {@code first} to {@code last}, by key, in due order. */
  private static List<PickUpTest.Candidate> keys(long first, long last) {
    List<PickUpTest.Candidate> candidates = new ArrayList<>();
    for (long key = first; key <= last; key++) {
      candidates.add(new PickUpTest.Candidate(key, DUE.plusSeconds(key)));
    }
    return candidates;
  }

  /**
   * Counts a win for {@code executor}, as a committed acquisition does: the fake database can't commit one. Batches
   * settle by whether this count went up since their read.
   */
  private static void recordWin(ClusterExecutor executor) {
    try {
      java.lang.reflect.Field wins = ClusterExecutor.class.getDeclaredField("acquisitions");
      wins.setAccessible(true);
      ((java.util.concurrent.atomic.AtomicLong) wins.get(executor)).incrementAndGet();
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  /** How many times {@code flowId} was tried. */
  private long attempts(String flowId) {
    return acquisitions().stream().filter(a -> a.flowId().equals(flowId)).count();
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
