package com.flower.cluster;

import com.flower.engine.Flower;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowStore;
import com.flower.persistence.FlowerPersistence;
import com.flower.persistence.StoredFlow;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The four saves of a {@link BenchFlow}, as Flower serializes them: the one it waits for its due time with, two
 * intermediate ones, and the final one. Captured once, from a Flow run in memory, before anything is measured.
 */
record RawCheckpoints(FlowSave waiting, FlowSave second, FlowSave third, FlowSave last) {

  static RawCheckpoints capture() throws Exception {
    List<FlowSave> saves = Collections.synchronizedList(new ArrayList<>());
    FlowStore store =
        new FlowStore() {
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
    BenchFlow.reset(id + 1);
    Flower engine = new Flower(2);
    try {
      FlowerPersistence persistence = FlowerPersistence.install(engine, store);
      engine.registerFlow(BenchFlow.class);
      engine.initialize();
      persistence
          .start(new BenchFlow(id, System.currentTimeMillis() + 50), ExecutionContext.none())
          .getFuture()
          .get(60, TimeUnit.SECONDS);
    } finally {
      engine.shutdownScheduler();
    }
    int n = saves.size();
    if (n < 4 || saves.get(n - 4).executeAt() == null || saves.get(n - 1).status() != FlowStatus.FINISHED) {
      throw new IllegalStateException("BenchFlow's saves changed: " + saves);
    }
    return new RawCheckpoints(saves.get(n - 4), saves.get(n - 3), saves.get(n - 2), saves.get(n - 1));
  }

  /** The version a Flow waits for its due time at. */
  long waitingVersion() {
    return waiting.expectedVersion() + 1;
  }
}
