package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.sqlclient.Tuple;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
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
    assertEquals(ClusterSoakIT.COLUMNS.size(), new HashSet<>(ClusterSoakIT.COLUMNS).size());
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
    return (id, dueAt) -> {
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
            (id, dueAt) -> {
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
            table, ledger, (id, dueAt) -> CompletableFuture.failedFuture(new RuntimeException("refused")), delayed, events);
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
}
