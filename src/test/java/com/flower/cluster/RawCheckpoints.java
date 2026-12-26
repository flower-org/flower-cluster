package com.flower.cluster;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.engine.Flower;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowStore;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.FlowerPersistence;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The four saves of a {@link RawFlow}, as Flower serializes them: the one it waits for its due time with, two
 * intermediate ones, and the final one. Captured once, from a Flow run in memory, before anything is measured.
 */
record RawCheckpoints(FlowSave waiting, FlowSave second, FlowSave third, FlowSave last) {

  static RawCheckpoints capture() throws Exception {
    List<FlowSave> saves = Collections.synchronizedList(new ArrayList<>());
    FlowStore store =
        new FlowStore() {
          @Override
          public CompletableFuture<Long> submit(FlowSubmission submission) {
            return CompletableFuture.failedFuture(new AssertionError("nothing is submitted"));
          }

          @Override
          public CompletableFuture<Long> save(FlowSave save) {
            saves.add(save);
            return CompletableFuture.completedFuture(save.expectedVersion() + 1);
          }

          @Override
          public CompletableFuture<Long> fail(FlowFail fail) {
            return CompletableFuture.failedFuture(new AssertionError("the Flow failed: " + fail.error()));
          }

          @Override
          public CompletableFuture<Optional<StoredFlow>> get(String flowId) {
            return CompletableFuture.completedFuture(Optional.empty());
          }

          @Override
          public CompletableFuture<List<StoredFlow>> listRunning() {
            return CompletableFuture.completedFuture(List.of());
          }
        };
    // Four digits, as most of ClusterBenchmarkIT's 2,000 Flows have: the state holds the id
    int id = 1000;
    Flower engine = new Flower(2);
    try {
      FlowerPersistence persistence = FlowerPersistence.install(engine, store);
      engine.registerFlow(RawFlow.class);
      engine.initialize();
      persistence
          .start(new RawFlow(id, System.currentTimeMillis() + 50), ExecutionContext.none())
          .getFuture()
          .get(60, TimeUnit.SECONDS);
    } finally {
      engine.shutdownScheduler();
    }
    int n = saves.size();
    if (n < 4 || saves.get(n - 4).executeAt() == null || saves.get(n - 1).status() != FlowStatus.FINISHED) {
      throw new IllegalStateException("RawFlow's saves changed: " + saves);
    }
    return new RawCheckpoints(saves.get(n - 4), saves.get(n - 3), saves.get(n - 2), saves.get(n - 1));
  }

  /** The version a Flow waits for its due time at. */
  long waitingVersion() {
    return waiting.expectedVersion() + 1;
  }
}

/**
 * The Flow the raw benchmark's saves are of: step a, then b once its due time comes, then c at once. The cluster's
 * benchmark ran it until Flows were submitted rather than seeded; its saves are kept as they were, name included, so
 * that the raw benchmark's results still compare with its earlier ones.
 */
@FlowType(name = "ClusterBench_ThreeStep", firstStep = "a")
@Persistent
class RawFlow {
  @State @Persist long id;
  /** When b is due, in epoch milliseconds. */
  @State @Persist long dueAtMillis;
  @State @Persist String trail = "";

  RawFlow() {}

  RawFlow(long id, long dueAtMillis) {
    this.id = id;
    this.dueAtMillis = dueAtMillis;
  }

  @SimpleStepFunction
  static Transition a(
      @In long dueAtMillis, @InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition b) {
    trail.setOutValue(trail.getInValue() + "a");
    return b.setDelay(Duration.ofMillis(Math.max(1, dueAtMillis - System.currentTimeMillis())));
  }

  @SimpleStepFunction
  static Transition b(@InOut(throwIfNull = true) InOutPrm<String> trail, @StepRef Transition c) {
    trail.setOutValue(trail.getInValue() + "b");
    return c;
  }

  @SimpleStepFunction
  static Transition c(@InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    trail.setOutValue(trail.getInValue() + "c");
    return end;
  }
}
