package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.sqlclient.Tuple;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** SOAK-01's harness, without a database: its schedule, accounting, pacing and fault matching. */
class SoakHarnessTest {

  // ---------------- Schedule ----------------

  @Test
  void aFullPhaseHasTheSpecifiedFaults() {
    SoakSchedule schedule = new SoakSchedule(3600, 300, 900);
    assertEquals(1.0, schedule.scale());
    List<SoakSchedule.Fault> faults = schedule.faults();
    // Five short scenarios three times each, invalid records once
    assertEquals(16, faults.size());
    for (SoakSchedule.Fault fault : faults) {
      double slotStart = fault.scenario().ordinal() * 600.0;
      assertTrue(fault.start() >= slotStart && fault.end() <= slotStart + 600, fault.toString());
      assertEquals(fault.scenario() == SoakSchedule.Scenario.INVALID_RECORDS ? 300 : 30, fault.duration(), fault.toString());
    }
    assertEquals(List.of(0.0, 200.0, 400.0), starts(faults, SoakSchedule.Scenario.F50_CHECKOUT));
    assertEquals(List.of(1800.0), starts(faults, SoakSchedule.Scenario.ROW_LOCKS).subList(0, 1));
    assertEquals(List.of(2400.0), starts(faults, SoakSchedule.Scenario.INVALID_RECORDS));
  }

  @Test
  void faultsNeverOverlap() {
    for (double phase : new double[] {3600, 1200, 600, 60}) {
      List<SoakSchedule.Fault> faults = new SoakSchedule(phase, 300, 900).faults();
      for (int i = 1; i < faults.size(); i++) {
        assertTrue(faults.get(i - 1).end() <= faults.get(i).start(), phase + ": " + faults.get(i - 1) + " " + faults.get(i));
      }
      assertTrue(faults.get(faults.size() - 1).end() <= phase, phase + ": the last fault ends in the phase");
    }
  }

  @Test
  void aShortPhaseScalesItsSchedulesAboveTheirFloors() {
    SoakSchedule pilot = new SoakSchedule(600, 300, 900);
    assertEquals(600.0 / 3600, pilot.scale(), 1e-9);
    assertEquals(60, pilot.burstInterval());
    assertEquals(60, pilot.gracefulInterval());
    assertEquals(150, pilot.killInterval());
    assertEquals(100.0 / 6, pilot.faultDuration(SoakSchedule.Scenario.F90_CHECKOUT), 1e-9);
    assertEquals(50, pilot.faultDuration(SoakSchedule.Scenario.INVALID_RECORDS));
  }

  @Test
  void aFullPhaseRestartsEveryFiveMinutesAndKillsEveryFifteenBetweenRestarts() {
    List<SoakSchedule.Churn> churn = new SoakSchedule(3600, 300, 900).churn();
    List<Double> graceful = new ArrayList<>();
    List<Double> kills = new ArrayList<>();
    for (SoakSchedule.Churn event : churn) {
      (event.forced() ? kills : graceful).add(event.at());
    }
    assertEquals(List.of(300.0, 600.0, 900.0, 1200.0, 1500.0, 1800.0, 2100.0, 2400.0, 2700.0, 3000.0, 3300.0), graceful);
    assertEquals(List.of(450.0, 1350.0, 2250.0, 3150.0), kills);
    for (int i = 1; i < churn.size(); i++) {
      assertTrue(churn.get(i - 1).at() < churn.get(i).at(), "in time order, none coinciding");
    }
  }

  @Test
  void aPilotsChurnStillLeavesTimeBetweenEvents() {
    List<SoakSchedule.Churn> churn = new SoakSchedule(600, 300, 900).churn();
    assertTrue(churn.stream().anyMatch(SoakSchedule.Churn::forced), "a pilot kills too");
    for (int i = 1; i < churn.size(); i++) {
      assertTrue(churn.get(i).at() - churn.get(i - 1).at() >= 30, churn.toString());
    }
    assertTrue(churn.get(churn.size() - 1).at() <= 600 - 60, "the last interval is left for recovery");
  }

  @Test
  void burstsDoubleTheRateForTenSecondsEachInterval() {
    SoakSchedule schedule = new SoakSchedule(3600, 300, 900);
    assertEquals(300, schedule.rateAt(0, 300));
    assertEquals(300, schedule.rateAt(299.9, 300));
    assertEquals(600, schedule.rateAt(300, 300));
    assertEquals(600, schedule.rateAt(309.9, 300));
    assertEquals(300, schedule.rateAt(310, 300));
    assertEquals(600, schedule.rateAt(605, 300));
  }

  @Test
  void aPhaseUnderAMinuteIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> new SoakSchedule(59, 300, 900));
  }

  private static List<Double> starts(List<SoakSchedule.Fault> faults, SoakSchedule.Scenario scenario) {
    List<Double> starts = new ArrayList<>();
    for (SoakSchedule.Fault fault : faults) {
      if (fault.scenario() == scenario) {
        starts.add(fault.start());
      }
    }
    return starts;
  }

  // ---------------- Pacing ----------------

  @Test
  void offeredLoadFollowsTheScheduleAndPausedLoadIsMissedNotDeferred() {
    SoakPacer pacer = new SoakPacer(new SoakSchedule(3600, 300, 900), 100, 1000);
    int released = 0;
    for (int tick = 0; tick <= 1000; tick++) {
      released += pacer.tick(tick / 100.0, 0);
    }
    assertEquals(1000, pacer.offered());
    assertEquals(1000, released);
    // At the limit: the next 5 s are offered, and missed
    for (int tick = 1; tick <= 500; tick++) {
      assertEquals(0, pacer.tick(10 + tick / 100.0, 1000));
    }
    assertEquals(1500, pacer.offered());
    assertEquals(500, pacer.missed());
    assertEquals(5.0, pacer.pausedSeconds(), 1e-6);
    assertEquals(1, pacer.pauses());
    // Below it again: nothing missed is made up for
    int after = 0;
    for (int tick = 1; tick <= 100; tick++) {
      after += pacer.tick(15 + tick / 100.0, 999);
    }
    assertEquals(100, after);
    assertEquals(1000 + 100, pacer.released());
  }

  @Test
  void aBatchNeverTakesTheBacklogPastItsLimit() {
    SoakPacer pacer = new SoakPacer(new SoakSchedule(3600, 300, 900), 100, 1000);
    pacer.tick(0, 0);
    // Half a second's load, 50 Flows, with room for 10
    assertEquals(10, pacer.tick(0.5, 990));
    assertEquals(50, pacer.offered());
    assertEquals(40, pacer.missed());
    assertEquals(10, pacer.released());
    assertFalse(pacer.paused(), "below the limit: capped, not paused");
  }

  @Test
  void aBurstIsOfferedAtTwiceTheRate() {
    SoakPacer pacer = new SoakPacer(new SoakSchedule(3600, 300, 900), 100, 1_000_000);
    pacer.tick(300, 0);
    long before = pacer.offered();
    for (int tick = 1; tick <= 1000; tick++) {
      pacer.tick(300 + tick / 100.0, 0);
    }
    assertEquals(2000.0, (double) (pacer.offered() - before), 1.0);
  }

  // ---------------- Ledger ----------------

  @Test
  void aCompletionRemovesTheFlowAndADuplicateIsRecognisedAfterwards() {
    SoakLedger ledger = new SoakLedger();
    ledger.submitted(0, SoakLedger.Kind.HEALTHY, 1_000);
    List<Long> finish = new ArrayList<>();
    assertEquals(SoakLedger.Completion.FIRST, ledger.completed(0, 5_000, finish::add));
    assertEquals(List.of(4_000L), finish);
    assertEquals(0, ledger.outstanding(null));
    assertEquals(SoakLedger.Completion.DUPLICATE, ledger.completed(0, 6_000, finish::add));
    assertEquals(1, ledger.duplicates.get());
    assertEquals(SoakLedger.Completion.UNEXPECTED, ledger.completed(7, 6_000, null));
  }

  @Test
  void aReconciledFlowsLateFinalSaveConfirmsItAndOnlyASecondIsADuplicate() {
    SoakLedger ledger = new SoakLedger();
    ledger.submitted(4, SoakLedger.Kind.HEALTHY, 0);
    assertEquals(SoakLedger.Completion.FIRST, ledger.reconciled(4, 10));
    assertEquals(SoakLedger.Completion.CONFIRMED, ledger.completed(4, 11, null), "its event, read after its record");
    assertEquals(0, ledger.duplicates.get());
    assertEquals(SoakLedger.Completion.DUPLICATE, ledger.completed(4, 12, null), "a second final save");
    assertEquals(1, ledger.duplicates.get());
    assertEquals(1, ledger.completions.get());
    assertEquals(1, ledger.reconciledCompletions.get());
    assertEquals(1, ledger.confirmedLate.get());
  }

  @Test
  void aFlowsRecordReadAfterItsEventCountsNothing() {
    SoakLedger ledger = new SoakLedger();
    ledger.submitted(5, SoakLedger.Kind.HEALTHY, 0);
    assertEquals(SoakLedger.Completion.FIRST, ledger.completed(5, 10, null));
    assertEquals(SoakLedger.Completion.ALREADY_COMPLETED, ledger.reconciled(5, 11));
    assertEquals(SoakLedger.Completion.ALREADY_COMPLETED, ledger.reconciled(5, 12));
    assertEquals(0, ledger.duplicates.get());
    assertEquals(0, ledger.unexpected.get());
    assertEquals(1, ledger.completions.get());
    assertEquals(0, ledger.reconciledCompletions.get());
    // And its event once more: still a duplicate
    assertEquals(SoakLedger.Completion.DUPLICATE, ledger.completed(5, 13, null));
    assertEquals(1, ledger.duplicates.get());
  }

  @Test
  void eventsAndRecordsRacingNeverMakeADuplicate() throws Exception {
    int flows = 20_000;
    for (int round = 0; round < 5; round++) {
      SoakLedger ledger = new SoakLedger();
      for (long id = 0; id < flows; id++) {
        ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
      }
      java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
      // Each Flow's event once, and its record read twice, concurrently, in opposite orders
      Thread events = new Thread(() -> race(start, () -> {
        for (long id = 0; id < flows; id++) {
          ledger.completed(id, 1, null);
        }
      }));
      Thread records = new Thread(() -> race(start, () -> {
        for (long id = flows - 1; id >= 0; id--) {
          ledger.reconciled(id, 1);
        }
      }));
      Thread recordsAgain = new Thread(() -> race(start, () -> {
        for (long id = 0; id < flows; id++) {
          ledger.reconciled(id, 1);
        }
      }));
      events.start();
      records.start();
      recordsAgain.start();
      start.countDown();
      events.join();
      records.join();
      recordsAgain.join();
      assertEquals(0, ledger.duplicates.get(), "round " + round);
      assertEquals(0, ledger.unexpected.get(), "round " + round);
      assertEquals(flows, ledger.completions.get(), "round " + round);
      assertEquals(0, ledger.outstanding(null), "round " + round);
      assertEquals(ledger.reconciledCompletions.get(), ledger.confirmedLate.get(), "every reconciled Flow's event arrived");
    }
  }

  private static void race(java.util.concurrent.CountDownLatch start, Runnable work) {
    try {
      start.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
    work.run();
  }

  @Test
  void stepsCountReplaysAndLateRunsWithoutKeepingCompletedFlows() {
    SoakLedger ledger = new SoakLedger();
    ledger.submitted(3, SoakLedger.Kind.HEALTHY, 100);
    List<Long> first = new ArrayList<>();
    assertFalse(ledger.step(3, 0, 150, first::add));
    assertFalse(ledger.step(3, 1, 160, first::add));
    assertTrue(ledger.step(3, 1, 170, first::add), "b again: a replay");
    assertEquals(List.of(50L), first, "the first step's latency, once");
    assertEquals(1, ledger.replays.get());
    ledger.completed(3, 200, null);
    assertTrue(ledger.step(3, 2, 210, null));
    assertEquals(1, ledger.lateSteps.get(), "a step of a Flow already complete");
    assertTrue(ledger.step(99, 0, 210, null));
    assertEquals(1, ledger.unknownSteps.get());
  }

  @Test
  void invalidRecordsMustNeverRunNorComplete() {
    SoakLedger ledger = new SoakLedger();
    ledger.submitted(5, SoakLedger.Kind.INVALID, 0);
    ledger.step(5, 0, 10, null);
    assertEquals(1, ledger.invalidSteps.get());
    assertEquals(SoakLedger.Completion.UNEXPECTED, ledger.completed(5, 20, null));
    ledger.removedInvalid(5);
    assertEquals(0, ledger.outstanding(null));
    ledger.step(5, 1, 30, null);
    assertEquals(2, ledger.invalidSteps.get(), "recognised after its removal too");
  }

  @Test
  void accountingBalancesAndAbandonedSubmissionsAreNotCounted() {
    SoakLedger ledger = new SoakLedger();
    for (long id = 0; id < 10; id++) {
      ledger.submitted(id, id < 8 ? SoakLedger.Kind.HEALTHY : SoakLedger.Kind.INVALID, id);
    }
    ledger.abandoned(0);
    for (long id = 1; id < 6; id++) {
      ledger.completed(id, 100, null);
    }
    ledger.removedInvalid(8);
    assertEquals(9, ledger.submitted.get());
    assertEquals(
        ledger.submitted.get(), ledger.completions.get() + ledger.removedInvalid.get() + ledger.outstanding(null));
    assertEquals(2, ledger.outstanding(SoakLedger.Kind.HEALTHY));
    assertEquals(6, ledger.oldestDue(), "the earliest outstanding that must complete");
    assertEquals(10, ledger.peakOutstanding.get());
  }

  @Test
  void onlyOutstandingFlowsAreKept() {
    SoakLedger ledger = new SoakLedger();
    for (long id = 0; id < 100_000; id++) {
      ledger.submitted(id, SoakLedger.Kind.HEALTHY, id);
      ledger.completed(id, id + 1, null);
    }
    assertEquals(0, ledger.outstanding(null));
    assertTrue(ledger.isCompleted(99_999));
    assertTrue(ledger.allCompleted(new long[] {0, 50_000, 99_999}));
  }

  // ---------------- Flow ids and faults ----------------

  @Test
  void aSoakFlowIdRoundTrips() {
    assertEquals(123_456_789L, SoakFlow.idOf(SoakFlow.flowId(123_456_789L).id()));
    assertEquals(-1, SoakFlow.idOf("00000000-0000-0000-0000-000000000001"));
    assertEquals(-1, SoakFlow.idOf("not a uuid"));
  }

  @Test
  void checkoutFaultsHitOnlyStatementsBindingATargetsKey() {
    SoakFaults faults = new SoakFaults();
    faults.arm(SoakFaults.Mode.CHECKOUT, Set.of(20_000L, 20_001L));
    assertTrue(faults.faulted("SELECT * FROM t WHERE flow_key = ? FOR UPDATE", Tuple.of(20_000L)));
    assertTrue(faults.faulted("UPDATE r SET lock_id = ? WHERE resource_id = ?", Tuple.of(3L, 20_001L)));
    assertFalse(faults.faulted("SELECT * FROM t WHERE flow_key = ?", Tuple.of(20_002L)), "not a target");
    assertFalse(
        faults.faulted("(SELECT ...) UNION ALL (SELECT ...) LIMIT ?", Tuple.of(20_000L)), "pick-up's query, never");
    assertFalse(faults.faulted("SELECT 1", null));
    faults.heal();
    assertFalse(faults.faulted("SELECT * FROM t WHERE flow_key = ?", Tuple.of(20_000L)), "healed");
  }

  @Test
  void refusedInsertsHitOnlyInserts() {
    SoakFaults faults = new SoakFaults();
    faults.arm(SoakFaults.Mode.REFUSED_INSERTS, new HashSet<>(List.of(30_000L)));
    assertTrue(faults.faulted("INSERT INTO r (resource_id, lock_id) VALUES (?, ?)", Tuple.of(30_000L, 2L)));
    assertFalse(faults.faulted("SELECT * FROM t WHERE flow_key = ?", Tuple.of(30_000L)));
  }

  @Test
  void keysBelowTheFloorAreRefusedSoSmallValuesNeverMatch() {
    SoakFaults faults = new SoakFaults();
    assertThrows(IllegalArgumentException.class, () -> faults.arm(SoakFaults.Mode.CHECKOUT, Set.of(42L)));
  }

  @Test
  void rowLocksOverNoEligibleTargetMeasureNoRecovery() {
    // Galera's pilot: 50 rows locked, every target acquired before the lock, a 0.1 s "recovery"
    String gap = ClusterSoakIT.Run.cohortGap("ROW_LOCKS #1 (0 of 50 targets still eligible when locked)", 0);
    assertTrue(gap != null && gap.contains("recovery not measured"), String.valueOf(gap));
    assertEquals(null, ClusterSoakIT.Run.cohortGap("ROW_LOCKS #1 (45 of 50 targets still eligible when locked)", 45));
  }

  @Test
  void aForcedTerminationOwningNothingMeasuresNoRecovery() {
    String gap = ClusterSoakIT.Run.cohortGap("forced termination of node-1", 0);
    assertTrue(gap != null && gap.contains("no Flow in its cohort"), String.valueOf(gap));
    assertEquals(null, ClusterSoakIT.Run.cohortGap("forced termination of node-1", 1));
  }

  @Test
  void everyIntervalColumnIsUnique() {
    for (int[] shape : new int[][] {{4, 1}, {4, 2}, {4, 3}, {6, 3}, {2, 5}, {12, 12}}) {
      List<String> columns = ClusterSoakIT.columns(shape[0], shape[1]);
      assertEquals(columns.size(), new HashSet<>(columns).size(), Arrays.toString(shape));
      assertTrue(columns.contains("e" + (shape[0] - 1) + "_starts"));
      assertTrue(columns.contains("m" + (shape[1] - 1) + "_completions"));
      assertTrue(columns.contains("m" + (shape[1] - 1) + "_cert_failures"));
    }
  }

  @Test
  void bothObserversAreTold() {
    List<String> told = new ArrayList<>();
    com.flower.persistence.mysql.FlowStoreObserver both =
        ClusterSoakIT.both(
            com.flower.persistence.mysql.FlowStoreObserver.class,
            new com.flower.persistence.mysql.FlowStoreObserver() {
              @Override
              public void onWrite(com.flower.persistence.mysql.FlowWriteEvent event) {
                told.add("first");
              }
            },
            new com.flower.persistence.mysql.FlowStoreObserver() {
              @Override
              public void onWrite(com.flower.persistence.mysql.FlowWriteEvent event) {
                told.add("second");
              }
            });
    both.onWrite(null);
    assertEquals(List.of("first", "second"), told);
  }

  @Test
  void aStoppedChildsLastReportAddsToTheNext() {
    ClusterSoakIT.Report earlier = new ClusterSoakIT.Report();
    earlier.stats.put("write-transition", new long[] {30, 30, 1});
    earlier.gauges.put("starts", 10L);
    ClusterSoakIT.Report later = new ClusterSoakIT.Report();
    later.stats.put("write-transition", new long[] {6, 6, 1});
    later.stats.put("acquisition|ACQUIRED", new long[] {2, 2, 1});
    later.gauges.put("starts", 2L);
    ClusterSoakIT.Report merged = ClusterSoakIT.Report.merge(earlier, later);
    assertEquals(36, merged.count("write-transition"));
    assertEquals(2, merged.count("acquisition|ACQUIRED"));
    assertEquals(2, merged.gauge("starts"), "the new child's gauges");
    assertTrue(merged.available);
  }

  @Test
  void progressReportsTheLongestGapOncePerInterval() {
    ClusterSoakIT.Progress progress = new ClusterSoakIT.Progress();
    long start = System.nanoTime();
    progress.progressed(start + 1_000);
    progress.progressed(start + 5_000_000_000L);
    progress.progressed(start + 6_000_000_000L);
    assertTrue(progress.takeMaxGap(start + 6_500_000_000L) >= 4_999_000_000L);
    assertEquals(1_000_000_000L, progress.takeMaxGap(start + 7_000_000_000L), "the open gap only, after a report");
  }

  // ---------------- Creations and the purge ----------------

  /** A Flow table: finished records past retention, by key, and the soak's creations' inserts. */
  static final class FakeTable {
    final TreeMap<Long, String> records = new TreeMap<>();
    long nextKey = 1;
    int inserts;

    void insert(long id) {
      if (records.containsValue(SoakFlow.flowId(id).id())) {
        throw new IllegalStateException("duplicate key");
      }
      inserts++;
      records.put(nextKey++, SoakFlow.flowId(id).id());
    }

    boolean exists(long id) {
      return records.containsValue(SoakFlow.flowId(id).id());
    }

    /** Kept across purges, as the soak's is. */
    final SoakPurge purger = new SoakPurge();

    /** One purge, every record past retention and finished, as the soak's does, until the scan's end. */
    SoakPurge.Result purge(SoakCreations creations, SoakLedger ledger, int batchSize) throws Exception {
      return purge(creations, ledger, batchSize, Integer.MAX_VALUE);
    }

    /** One purge whose deadline passes after {@code batches} batches. */
    SoakPurge.Result purge(SoakCreations creations, SoakLedger ledger, int batchSize, int batches) throws Exception {
      int[] clock = {0};
      return purger.run(
          (afterKey, limit) -> {
            List<SoakPurge.Candidate> batch = new ArrayList<>();
            for (var e : records.tailMap(afterKey, false).entrySet()) {
              if (batch.size() == limit) {
                break;
              }
              batch.add(new SoakPurge.Candidate(e.getKey(), e.getValue()));
            }
            return batch;
          },
          candidate -> SoakPurge.deletable(candidate, creations, ledger, flowId -> {}),
          keys -> {
            keys.forEach(records::remove);
            return keys.size();
          },
          batchSize,
          () -> clock[0]++,
          batches);
    }
  }

  /** The soak's creations over {@code table}, their delayed checks held in {@code delayed} until run. */
  static SoakCreations creations(
      FakeTable table, SoakLedger ledger, SoakCreations.Attempt attempt, List<Runnable> delayed, List<String> events) {
    return new SoakCreations(
        attempt, table::exists, (millis, task) -> delayed.add(task), ledger, () -> false, (kind, detail) -> events.add(kind + " " + detail));
  }

  /** Stores the Flow, but its outcome is unknown: as at a connection cut after the INSERT committed. */
  static SoakCreations.Attempt storedButUnknown(FakeTable table) {
    return (id, dueAt, attempt) -> {
      table.insert(id);
      return CompletableFuture.failedFuture(new RuntimeException("outcome unknown"));
    };
  }

  static void runSteps(SoakLedger ledger, long id) {
    for (int step = 0; step < 3; step++) {
      assertFalse(ledger.step(id, step, 1, null));
    }
    assertEquals(SoakLedger.Completion.FIRST, ledger.completed(id, 2, null));
  }

  @Test
  void aPendingCreationsRecordOutlivesThePurgeUntilItsDelayedCheckFindsIt() throws Exception {
    // Overnight on Galera, Flow 614282: stored with an unknown outcome, completed and purged before its check ran
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    List<String> events = new ArrayList<>();
    SoakCreations creations = creations(table, ledger, storedButUnknown(table), delayed, events);
    ledger.submitted(614282, SoakLedger.Kind.HEALTHY, 0);

    CompletableFuture<Void> done = creations.create(614282, Instant.EPOCH);
    assertEquals(1, table.inserts);
    assertEquals(1, delayed.size(), "its existence check waits");
    assertTrue(creations.isPending(614282));

    // It runs and completes; its record passes retention while the check still waits
    runSteps(ledger, 614282);
    SoakPurge.Result first = table.purge(creations, ledger, 2000);
    assertEquals(0, first.deleted());
    assertEquals(1, first.skipped());
    assertTrue(table.exists(614282), "a pending creation's record isn't purged");

    // The check finds it: created once
    delayed.remove(0).run();
    assertTrue(done.isDone() && !done.isCompletedExceptionally());
    assertFalse(creations.isPending(614282));
    assertEquals(1, table.inserts);
    assertEquals(0, creations.recreationsPrevented.get());
    assertEquals(List.of(), events);
    assertTrue(delayed.isEmpty());

    // Its chain over, the next purge deletes it; nothing runs again
    assertEquals(1, table.purge(creations, ledger, 2000).deleted());
    assertFalse(table.exists(614282));
    assertEquals(0, ledger.duplicates.get());
    assertEquals(0, ledger.lateSteps.get());
  }

  @Test
  void aFlowTheLedgerHasSeenRunIsntCreatedAgainWhenItsRecordIsGone() {
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    List<String> events = new ArrayList<>();
    SoakCreations creations = creations(table, ledger, storedButUnknown(table), delayed, events);
    ledger.submitted(5, SoakLedger.Kind.HEALTHY, 0);
    ledger.submitted(6, SoakLedger.Kind.HEALTHY, 0);
    CompletableFuture<Void> completed = creations.create(5, Instant.EPOCH);
    CompletableFuture<Void> running = creations.create(6, Instant.EPOCH);
    runSteps(ledger, 5);
    assertFalse(ledger.step(6, 0, 1, null));
    // Deleted all the same, as by the purge before the fix
    table.records.clear();

    delayed.remove(0).run();
    delayed.remove(0).run();
    assertTrue(completed.isDone() && !completed.isCompletedExceptionally());
    assertTrue(running.isDone() && !running.isCompletedExceptionally());
    assertEquals(2, table.inserts, "neither created again");
    assertTrue(delayed.isEmpty());
    assertEquals(2, creations.recreationsPrevented.get());
    assertEquals(
        List.of(
            "recreation-prevented flow 5 (" + SoakFlow.flowId(5).id()
                + ") after attempt 1: no record, but the ledger has seen it complete",
            "recreation-prevented flow 6 (" + SoakFlow.flowId(6).id()
                + ") after attempt 1: no record, but the ledger has seen it run"),
        events);
    assertEquals(0, ledger.duplicates.get());
  }

  @Test
  void aFlowNeverStoredIsCreatedAgainAndAbandonedOnlyAfterEveryAttempt() {
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    List<String> events = new ArrayList<>();
    int[] attempts = {0};
    // Fails twice, storing nothing, then stores it
    SoakCreations retried =
        creations(
            table,
            ledger,
            (id, dueAt, attempt) -> {
              if (++attempts[0] < 3) {
                return CompletableFuture.failedFuture(new RuntimeException("refused"));
              }
              table.insert(id);
              return CompletableFuture.completedFuture(null);
            },
            delayed,
            events);
    ledger.submitted(1, SoakLedger.Kind.HEALTHY, 0);
    CompletableFuture<Void> done = retried.create(1, Instant.EPOCH);
    while (!delayed.isEmpty()) {
      delayed.remove(0).run();
    }
    assertTrue(done.isDone() && !done.isCompletedExceptionally());
    assertEquals(3, attempts[0]);
    assertEquals(1, table.inserts);
    assertEquals(2, retried.retries.get());
    assertFalse(retried.isPending(1));

    // Never stored: abandoned after every attempt, and no longer outstanding
    SoakCreations failing =
        creations(
            table, ledger, (id, dueAt, attempt) -> CompletableFuture.failedFuture(new RuntimeException("refused")), delayed, events);
    ledger.submitted(2, SoakLedger.Kind.HEALTHY, 0);
    CompletableFuture<Void> abandoned = failing.create(2, Instant.EPOCH);
    while (!delayed.isEmpty()) {
      delayed.remove(0).run();
    }
    assertTrue(abandoned.isCompletedExceptionally());
    assertEquals(SoakCreations.ATTEMPTS, failing.retries.get());
    assertEquals(1, failing.failures.get());
    assertFalse(failing.isPending(2));
    assertEquals(1, ledger.outstanding(null), "only Flow 1");
    assertEquals(0, failing.recreationsPrevented.get());
  }

  @Test
  void anUnansweredCheckAsksAgainAndTheChainStaysPending() {
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    int[] checks = {0};
    SoakCreations creations =
        new SoakCreations(
            storedButUnknown(table),
            id -> {
              if (++checks[0] < 4) {
                throw new IllegalStateException("no connection");
              }
              return table.exists(id);
            },
            (millis, task) -> delayed.add(task),
            ledger,
            () -> false,
            (kind, detail) -> {});
    ledger.submitted(3, SoakLedger.Kind.HEALTHY, 0);
    CompletableFuture<Void> done = creations.create(3, Instant.EPOCH);
    for (int i = 0; i < 3; i++) {
      delayed.remove(0).run();
      assertTrue(creations.isPending(3));
      assertEquals(1, delayed.size());
    }
    delayed.remove(0).run();
    assertTrue(done.isDone() && !done.isCompletedExceptionally());
    assertFalse(creations.isPending(3));
    assertEquals(1, table.inserts);
  }

  @Test
  void protectedRecordsFillingABatchDontHoldUpThePurgeOfTheRest() throws Exception {
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    SoakCreations creations = creations(table, ledger, storedButUnknown(table), delayed, new ArrayList<>());
    // 2,000 pending creations' records first, by key, then 2,500 records to purge
    for (long id = 0; id < 2000; id++) {
      ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
      var unused = creations.create(id, Instant.EPOCH);
      runSteps(ledger, id);
    }
    for (long id = 2000; id < 4500; id++) {
      ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
      table.insert(id);
      runSteps(ledger, id);
    }
    SoakPurge.Result result = table.purge(creations, ledger, 2000);
    assertEquals(2500, result.deleted());
    assertEquals(2000, result.skipped());
    assertEquals(3, result.batches());
    assertEquals(2000, table.records.size());
    for (long id = 0; id < 2000; id++) {
      assertTrue(table.exists(id));
    }
  }

  @Test
  void aPurgeStoppedByItsDeadlineResumesWhereItStoppedAndStartsOverAtTheEnd() throws Exception {
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    SoakCreations creations = creations(table, ledger, storedButUnknown(table), delayed, new ArrayList<>());
    for (long id = 0; id < 2000; id++) {
      ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
      var unused = creations.create(id, Instant.EPOCH);
      runSteps(ledger, id);
    }
    for (long id = 2000; id < 4500; id++) {
      ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
      table.insert(id);
      runSteps(ledger, id);
    }
    // A batch a run: the protected batch takes the first run's whole budget
    SoakPurge.Result first = table.purge(creations, ledger, 2000, 1);
    assertEquals(0, first.deleted());
    assertEquals(2000, first.skipped());
    assertFalse(first.reachedEnd());
    SoakPurge.Result second = table.purge(creations, ledger, 2000, 1);
    assertEquals(2000, second.deleted(), "resumed after the protected records");
    assertEquals(0, second.skipped());
    SoakPurge.Result third = table.purge(creations, ledger, 2000, 1);
    assertEquals(500, third.deleted());
    assertTrue(third.reachedEnd());
    // Their creations over, the scan, started over, finds the protected records
    while (!delayed.isEmpty()) {
      delayed.remove(0).run();
    }
    SoakPurge.Result fourth = table.purge(creations, ledger, 2000, 1);
    assertEquals(2000, fourth.deleted());
    assertTrue(table.records.isEmpty());
  }

  @Test
  void hasRunNeverMissesAFlowCompletingConcurrently() throws Exception {
    // Checked apart, completion's bit then the entry, a completion in between was neither
    int flows = 20_000;
    for (int round = 0; round < 5; round++) {
      SoakLedger ledger = new SoakLedger();
      for (long id = 0; id < flows; id++) {
        ledger.submitted(id, SoakLedger.Kind.HEALTHY, 0);
        assertFalse(ledger.step(id, 0, 1, null));
      }
      java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
      java.util.concurrent.atomic.AtomicLong missed = new java.util.concurrent.atomic.AtomicLong();
      Thread completer =
          new Thread(
              () -> {
                try {
                  start.await();
                } catch (InterruptedException e) {
                  return;
                }
                for (long id = 0; id < flows; id++) {
                  ledger.completed(id, 2, null);
                }
              });
      Thread checker =
          new Thread(
              () -> {
                try {
                  start.await();
                } catch (InterruptedException e) {
                  return;
                }
                for (int pass = 0; pass < 4; pass++) {
                  for (long id = 0; id < flows; id++) {
                    if (!ledger.hasRun(id)) {
                      missed.incrementAndGet();
                    }
                  }
                }
              });
      completer.start();
      checker.start();
      start.countDown();
      completer.join();
      checker.join();
      assertEquals(0, missed.get(), "round " + round);
      assertEquals(flows, ledger.completions.get());
    }
  }

  // ---------------- Endpoints (SOAK-02) ----------------

  static ClusterSoakIT.Settings soakSettings(int executors, String... env) {
    return new ClusterSoakIT.Settings(
        60, 10, 60, 1000, 300, 900, 1, java.nio.file.Path.of("unused"), 60,
        BenchmarkEndpointsTest.parse(env), executors);
  }

  @Test
  void theLegacySoakSubmitsThroughItsFirstMemberAlone() {
    for (ClusterSoakIT.Settings legacy :
        List.of(
            soakSettings(4, "FLOWER_MYSQL_HOST", "db1"),
            soakSettings(4, "FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_HOST_2", "db2"))) {
      assertFalse(legacy.distributed());
      for (long id = 0; id < 10; id++) {
        assertEquals(0, legacy.submitMember(id));
      }
      assertTrue(legacy.creates(0));
      for (int m = 1; m < legacy.members(); m++) {
        assertFalse(legacy.creates(m), "no creator on legacy member " + m);
      }
    }
    // Executors 2+2, as before
    ClusterSoakIT.Settings two = soakSettings(4, "FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_HOST_2", "db2");
    assertEquals(
        List.of(0, 1, 0, 1), List.of(two.memberOfSlot(0), two.memberOfSlot(1), two.memberOfSlot(2), two.memberOfSlot(3)));
    // Connections as before: admin and creator on the first; holders and killer on each; two executors each
    assertEquals(40 + 4 + 8 + 3, ClusterSoakIT.plannedConnections(two, 0));
    assertEquals(40 + 3, ClusterSoakIT.plannedConnections(two, 1));
  }

  @Test
  void anEndpointListSpreadsSubmissionsByTheFlowsStableIndex() {
    ClusterSoakIT.Settings three = soakSettings(4, "FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3");
    assertTrue(three.distributed());
    long[] per = new long[3];
    for (long id = 0; id < 3000; id++) {
      per[three.submitMember(id)]++;
      assertEquals(id % 3, three.submitMember(id), "stable");
    }
    assertArrayEquals(new long[] {1000, 1000, 1000}, per);
    for (int m = 0; m < 3; m++) {
      assertTrue(three.creates(m));
    }
    // A creator of 8 on each; admin on the first
    assertEquals(2 * 20 + 4 + 8 + 3, ClusterSoakIT.plannedConnections(three, 0));
    assertEquals(20 + 8 + 3, ClusterSoakIT.plannedConnections(three, 1));
  }

  @Test
  void everyAttemptAndCheckOfAFlowStaysOnItsEndpoint() {
    ClusterSoakIT.Settings three = soakSettings(4, "FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3");
    FakeTable table = new FakeTable();
    SoakLedger ledger = new SoakLedger();
    List<Runnable> delayed = new ArrayList<>();
    List<String> routed = new ArrayList<>();
    int[] calls = {0};
    // Fails twice, storing nothing, then stores it; each attempt and check says where it went
    SoakCreations creations =
        new SoakCreations(
            (id, dueAt, attempt) -> {
              routed.add("attempt " + attempt + " on " + three.submitMember(id));
              if (++calls[0] < 3) {
                return CompletableFuture.failedFuture(new RuntimeException("refused"));
              }
              table.insert(id);
              return CompletableFuture.completedFuture(null);
            },
            id -> {
              routed.add("check on " + three.submitMember(id));
              return table.exists(id);
            },
            (millis, task) -> delayed.add(task),
            ledger,
            () -> false,
            (kind, detail) -> {});
    ledger.submitted(7, SoakLedger.Kind.HEALTHY, 0);
    CompletableFuture<Void> done = creations.create(7, Instant.EPOCH);
    while (!delayed.isEmpty()) {
      delayed.remove(0).run();
    }
    assertTrue(done.isDone() && !done.isCompletedExceptionally());
    assertEquals(List.of("attempt 0 on 1", "check on 1", "attempt 1 on 1", "check on 1", "attempt 2 on 1"), routed);
  }

  @Test
  void theChildAndItsReplacementsKeepTheirEndpoint() {
    for (String offset : List.of("0", "1", "2")) {
      ClusterSoakIT.Settings six =
          soakSettings(6, "FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3", "FLOWER_DB_EXECUTOR_OFFSET", offset);
      assertEquals(5, six.child());
      int member = six.memberOfSlot(six.child());
      assertEquals((5 + Integer.parseInt(offset)) % 3, member);
      // A replacement starts in the same slot: the same endpoint every time
      for (int restart = 0; restart < 3; restart++) {
        assertEquals(member, six.memberOfSlot(six.child()));
        assertEquals(six.endpoints().get(member).port(), six.memberOf(six.child()).getPort());
      }
      assertArrayEquals(new int[] {2, 2, 2}, six.endpoints().executorsPerMember(six.executors()));
    }
  }

  @Test
  void theSoakExecutorCountIsChecked() {
    assertEquals(4, ClusterSoakIT.Settings.executors(null));
    assertEquals(6, ClusterSoakIT.Settings.executors("6"));
    assertEquals(2, ClusterSoakIT.Settings.executors(" 2 "));
    for (String bad : List.of("1", "0", "65", "x", "-3", "4.5", "")) {
      assertThrows(IllegalArgumentException.class, () -> ClusterSoakIT.Settings.executors(bad), bad);
    }
  }

  @Test
  void partialFaultCoverageIsVisible() {
    ClusterSoakIT.Settings five = soakSettings(4, "FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3,d:4,e:5");
    // Executor-side faults miss the endpoint without executors
    String reach = ClusterSoakIT.executorReach(five);
    assertTrue(reach.contains("[1, 1, 1, 1, 0]"), reach);
    assertTrue(reach.contains("PARTIAL: none on endpoints [4]"), reach);
    assertFalse(ClusterSoakIT.executorReach(soakSettings(4, "FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3")).contains("PARTIAL"));
    // A cut that killed nothing on an endpoint the soak uses didn't reach it: endpoint 4 has its creator
    assertEquals(List.of(2, 4), ClusterSoakIT.uncut(five, new long[] {5, 3, 0, 7, 0}));
    assertEquals(List.of(), ClusterSoakIT.uncut(five, new long[] {1, 1, 1, 1, 1}));
    // Legacy: member 1 has an executor, so a cut that killed nothing there is partial
    ClusterSoakIT.Settings legacy = soakSettings(2, "FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_HOST_2", "db2");
    assertEquals(List.of(1), ClusterSoakIT.uncut(legacy, new long[] {4, 0}));
    // More endpoints than executors: the idle one still has its creator, and a cut reaching every endpoint is whole
    ClusterSoakIT.Settings idle =
        new ClusterSoakIT.Settings(
            60, 10, 60, 1000, 300, 900, 1, java.nio.file.Path.of("unused"), 60,
            BenchmarkEndpointsTest.parse("FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3"), 2);
    assertEquals(List.of(), ClusterSoakIT.uncut(idle, new long[] {1, 1, 1}));
  }

  // ---------------- SOAK-02 review corrections ----------------

  static ClusterSoakIT.Report childReport(long generation, long starts) {
    ClusterSoakIT.Report r = new ClusterSoakIT.Report();
    Map<String, Long> gauges = Map.of("generation", generation, "starts", starts);
    r.gauges.putAll(gauges);
    r.generations.add(gauges);
    return r;
  }

  @Test
  void aReplacementCountsFromZeroWhetherAboveOrBelowItsPredecessor() {
    // Killed child: no last report. The old code took the replacement's 50 as 50 - 30 = 20
    SoakCounter above = new SoakCounter();
    assertEquals(30, ClusterSoakIT.increase(above, childReport(1, 30), "starts"));
    assertEquals(50, ClusterSoakIT.increase(above, childReport(2, 50), "starts"));
    assertEquals(5, ClusterSoakIT.increase(above, childReport(2, 55), "starts"));
    // Below its predecessor's last
    SoakCounter below = new SoakCounter();
    assertEquals(30, ClusterSoakIT.increase(below, childReport(1, 30), "starts"));
    assertEquals(20, ClusterSoakIT.increase(below, childReport(2, 20), "starts"));
  }

  @Test
  void aStoppedChildsLastReportAndItsReplacementsAreBothCounted() {
    for (long replacement : new long[] {5, 50}) {
      SoakCounter counter = new SoakCounter();
      assertEquals(30, ClusterSoakIT.increase(counter, childReport(1, 30), "starts"));
      // Stopped at 40: carried, then merged with the replacement's first report
      ClusterSoakIT.Report merged = ClusterSoakIT.Report.merge(childReport(1, 40), childReport(2, replacement));
      assertEquals(2, merged.generations.size());
      assertEquals(2, merged.gauge("generation"), "the later's gauges");
      assertEquals(10 + replacement, ClusterSoakIT.increase(counter, merged, "starts"), "replacement " + replacement);
      // The carried report again, alone, as when no child runs: nothing twice
      assertEquals(0, ClusterSoakIT.increase(counter, childReport(1, 40), "starts"));
      assertEquals(1, counter.stale());
    }
  }

  @Test
  void anUnavailableReportCountsNothing() {
    SoakCounter counter = new SoakCounter();
    ClusterSoakIT.Report missed = childReport(1, 30);
    missed.available = false;
    assertEquals(0, ClusterSoakIT.increase(counter, missed, "starts"));
    assertEquals(30, ClusterSoakIT.increase(counter, childReport(1, 30), "starts"));
  }

  @Test
  void aCounterWithoutABaselineIsUnknownNotZero() {
    assertNull(ClusterSoakIT.counterIncrease(null, 12));
    assertEquals(7L, ClusterSoakIT.counterIncrease(5L, 12));
    assertEquals(3L, ClusterSoakIT.counterIncrease(50L, 3), "reset by a restart");
  }

  @Test
  void rowsCreatedElsewhereAreAwaitedWithinABound() throws Exception {
    int[] calls = {0};
    // Visible on the third look
    long waited = BenchmarkEndpoints.awaitVisible("targets", () -> ++calls[0] < 3 ? 1L : 4L, 4, 5_000, 1);
    assertTrue(waited > 0);
    assertEquals(3, calls[0]);
    assertEquals(0, BenchmarkEndpoints.awaitVisible("targets", () -> 4L, 4, 5_000, 1), "there at once");
    IllegalStateException never =
        assertThrows(
            IllegalStateException.class, () -> BenchmarkEndpoints.awaitVisible("targets", () -> 3L, 4, 50, 5));
    assertTrue(never.getMessage().contains("3 of 4 visible on endpoint 0"), never.getMessage());
    assertThrows(IllegalStateException.class, () -> BenchmarkEndpoints.awaitVisible("targets", () -> 5L, 4, 50, 5));
  }

  /** A fake executor: its fallback attempts. */
  static final class FakeExecutor {
    volatile long fallbackAttempts;

    FakeExecutor(long fallbackAttempts) {
      this.fallbackAttempts = fallbackAttempts;
    }
  }

  static ClusterSoakIT.Report localReport(SoakSlotCounts<FakeExecutor> counts) {
    ClusterSoakIT.Report r = new ClusterSoakIT.Report();
    r.generations.addAll(
        counts.report(e -> e == null ? Map.of() : Map.of("fallback_attempts", e.fallbackAttempts)));
    return r;
  }

  @Test
  void aLocalRestartBetweenReportsKeepsTheOutgoingExecutorsLastCounts() {
    SoakSlotCounts<FakeExecutor> counts = new SoakSlotCounts<>();
    SoakCounter starts = new SoakCounter();
    SoakCounter fallbacks = new SoakCounter();
    FakeExecutor outgoing = new FakeExecutor(4);
    counts.started(outgoing);
    for (int i = 0; i < 100; i++) {
      counts.executed();
    }
    ClusterSoakIT.Report first = localReport(counts);
    assertEquals(100, ClusterSoakIT.increase(starts, first, "starts"));
    assertEquals(4, ClusterSoakIT.increase(fallbacks, first, "fallback_attempts"));
    // 15 more starts and 2 more fallbacks, then a graceful restart before the next report; the new executor starts
    // 7 and falls back once
    for (int i = 0; i < 15; i++) {
      counts.executed();
    }
    outgoing.fallbackAttempts = 6;
    counts.stopped(e -> e.fallbackAttempts);
    counts.started(new FakeExecutor(1));
    for (int i = 0; i < 7; i++) {
      counts.executed();
    }
    ClusterSoakIT.Report second = localReport(counts);
    assertEquals(2, second.generations.size());
    assertEquals(15 + 7, ClusterSoakIT.increase(starts, second, "starts"));
    assertEquals(2 + 1, ClusterSoakIT.increase(fallbacks, second, "fallback_attempts"));
    // Taken once
    ClusterSoakIT.Report third = localReport(counts);
    assertEquals(1, third.generations.size());
    assertEquals(0, ClusterSoakIT.increase(starts, third, "starts"));
  }

  @Test
  void aReportBetweenAStopAndItsNextReportCountsNothingTwice() {
    SoakSlotCounts<FakeExecutor> counts = new SoakSlotCounts<>();
    SoakCounter starts = new SoakCounter();
    counts.started(new FakeExecutor(0));
    for (int i = 0; i < 10; i++) {
      counts.executed();
    }
    counts.stopped(e -> e.fallbackAttempts);
    // Stopped, no executor yet: the final counts, then the same generation's again
    assertEquals(10, ClusterSoakIT.increase(starts, localReport(counts), "starts"));
    assertEquals(0, ClusterSoakIT.increase(starts, localReport(counts), "starts"));
    counts.started(new FakeExecutor(0));
    counts.executed();
    assertEquals(1, ClusterSoakIT.increase(starts, localReport(counts), "starts"));
  }

  @Test
  void aRestartOverlappingAReportCantMixExecutorsAndGenerations() throws Exception {
    SoakSlotCounts<FakeExecutor> counts = new SoakSlotCounts<>();
    FakeExecutor outgoing = new FakeExecutor(5);
    FakeExecutor replacement = new FakeExecutor(1);
    counts.started(outgoing);
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch restarted = new CountDownLatch(1);
    Thread restart =
        new Thread(
            () -> {
              try {
                reading.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
              }
              counts.stopped(e -> e.fallbackAttempts);
              counts.started(replacement);
              restarted.countDown();
            });
    restart.start();
    // The restart is attempted while the report reads the outgoing executor's gauges; it has to wait for the report
    List<Map<String, Long>> during =
        counts.report(
            e -> {
              reading.countDown();
              try {
                assertFalse(restarted.await(200, TimeUnit.MILLISECONDS), "the restart waited for the report");
              } catch (InterruptedException ex) {
                throw new AssertionError(ex);
              }
              return Map.of("fallback_attempts", Objects.requireNonNull(e).fallbackAttempts);
            });
    restart.join(10_000);
    assertEquals(List.of(Map.of("generation", 1L, "starts", 0L, "fallback_attempts", 5L)), during);
    // Then the outgoing executor's final counts and the replacement's, each with its own generation
    List<Map<String, Long>> after =
        counts.report(e -> Map.of("fallback_attempts", Objects.requireNonNull(e).fallbackAttempts));
    assertEquals(
        List.of(
            Map.of("generation", 1L, "starts", 0L, "fallback_attempts", 5L),
            Map.of("generation", 2L, "starts", 0L, "fallback_attempts", 1L)),
        after);
  }

  @Test
  void theVisibilityBoundHoldsForASlowCount() {
    // Answers in time but complete only after the bound: refused, not accepted late
    IllegalStateException slow =
        assertThrows(
            IllegalStateException.class,
            () ->
                BenchmarkEndpoints.awaitVisible(
                    "targets",
                    () -> {
                      Thread.sleep(300);
                      return 4L;
                    },
                    4,
                    100,
                    5));
    assertTrue(slow.getMessage().contains("didn't answer within 100 ms"), slow.getMessage());
    long started = System.nanoTime();
    assertThrows(
        IllegalStateException.class,
        () ->
            BenchmarkEndpoints.awaitVisible(
                "targets",
                () -> {
                  Thread.sleep(10_000);
                  return 4L;
                },
                4,
                100,
                5));
    assertTrue(System.nanoTime() - started < java.util.concurrent.TimeUnit.SECONDS.toNanos(2), "not the query's wait");
  }
}
