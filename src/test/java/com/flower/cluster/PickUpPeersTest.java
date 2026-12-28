package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flower.cluster.PickUpPeers.Position;
import com.flower.ephemra.NodeConfig;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import io.vertx.sqlclient.Pool;
import java.lang.reflect.Proxy;
import org.junit.jupiter.api.Test;

class PickUpPeersTest {
  @Test
  void ephemraRankIncludesSelfExactlyOnceEvenIfMissingFromSnapshot() {
    NodeConfig a = new NodeConfig("a", "zero", true, null);
    NodeConfig b = new NodeConfig("b", "one", true, null);
    NodeConfig c = new NodeConfig("c", "two", false, null);
    assertEquals(new Position(0, 1), PickUpPeers.EPHEMRA.position("b", List.of()));
    assertEquals(new Position(1, 3), PickUpPeers.EPHEMRA.position("b", List.of(c, b, a)));
    assertEquals(new Position(1, 3), PickUpPeers.EPHEMRA.position("b", List.of(a, c)));
    assertThrows(IllegalArgumentException.class, () -> new Position(0, 0));
    assertThrows(IllegalArgumentException.class, () -> new Position(2, 2));
  }

  @Test
  void preferredSegmentsPartitionThePageAndRetainEveryFallback() {
    Random random = new Random(23);
    for (int size : List.of(0, 1, 2, 5, 17, 100)) {
      List<Integer> original = new ArrayList<>();
      for (int i = 0; i < size; i++) {
        original.add(i);
      }
      for (int count : List.of(1, 2, 3, 4, 6)) {
        for (int rank = 0; rank < count; rank++) {
          List<Integer> rows = new ArrayList<>(original);
          new Position(rank, count).order(rows, random);
          int lo = rank * size / count;
          int hi = (rank + 1) * size / count;
          assertEquals(new HashSet<>(original.subList(lo, hi)), new HashSet<>(rows.subList(0, hi - lo)));
          Collections.sort(rows);
          assertEquals(original, rows);
        }
      }
    }
  }

  /** One built but not started has no instance: it's neither counted nor woken, and the group still answers. */
  @Test
  void aLocalGroupSkipsExecutorsWithoutACurrentInstance() throws Exception {
    Pool pool =
        (Pool)
            Proxy.newProxyInstance(
                Pool.class.getClassLoader(),
                new Class<?>[] {Pool.class},
                (proxy, method, args) -> {
                  throw new UnsupportedOperationException(method.toString());
                });
    ClusterExecutor idle = ClusterExecutor.builder(pool, "unit").flowTypes(ClusterItFlow.class).build();
    try {
      LocalPickUpGroup group = new LocalPickUpGroup();
      group.setExecutors(List.of(idle, idle));
      assertEquals(new Position(0, 1), group.position("anyone", List.of()));
      assertEquals(0, group.notifyOthers("anyone"));
      group.notifyWorkAvailable();
    } finally {
      idle.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  @Test
  void batchSizeUsesVisibleRowsAndRemainingCapacity() {
    Position p = new Position(0, 4);
    assertEquals(23, p.batchSize(100, 50, -0.5));
    assertEquals(25, p.batchSize(100, 50, 0));
    assertEquals(29, p.batchSize(100, 50, 0.5));
    assertEquals(5, p.batchSize(20, 50, -0.5));
    assertEquals(3, p.batchSize(100, 3, -0.5));
    assertEquals(1, p.batchSize(1, 50, -0.5));
    assertEquals(0, p.batchSize(0, 50, -0.5));
    assertEquals(10, new Position(0, 1).batchSize(10, 50, 0.5));
  }
}
