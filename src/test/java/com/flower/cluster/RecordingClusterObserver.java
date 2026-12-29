package com.flower.cluster;

import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.mysql.EphemraStoreObserver;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.FlowWriteEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Records, in order, what an executor's observers are told: its own, its Ephemra node's and store's, and its Flow
 * store's. One instance, passed to each of the builder's methods, as an application's single adapter would be.
 */
final class RecordingClusterObserver implements ClusterObserver {
  private final List<Object> events = new CopyOnWriteArrayList<>();

  final EphemraObserver ephemra =
      new EphemraObserver() {
        @Override
        public void onEstablished(String nodeId) {
          events.add("established " + nodeId);
        }

        @Override
        public void onEstablishAttempt(EstablishAttempt event) {
          events.add(event);
        }

        @Override
        public void onHeartbeat(Heartbeat event) {
          events.add(event);
        }
      };

  final EphemraStoreObserver ephemraStore =
      new EphemraStoreObserver() {
        @Override
        public void onStatement(StoreStatement event) {
          events.add(event);
        }
      };

  final FlowStoreObserver flowStore =
      new FlowStoreObserver() {
        @Override
        public void onWrite(FlowWriteEvent event) {
          events.add(event);
        }
      };

  /** {@code builder} reporting everything here. */
  ClusterExecutor.Builder observing(ClusterExecutor.Builder builder) {
    return builder
        .clusterObserver(this)
        .ephemraObserver(ephemra)
        .ephemraStoreObserver(ephemraStore)
        .flowStoreObserver(flowStore);
  }

  @Override
  public void onPickUpRound(PickUpRound event) {
    events.add(event);
  }

  @Override
  public void onCandidatesRead(CandidatesRead event) {
    events.add(event);
  }

  @Override
  public void onPickUpSignal(PickUpSignal event) {
    events.add(event);
  }

  @Override
  public void onPickUpBatch(PickUpBatch event) {
    events.add(event);
  }

  @Override
  public void onPickUpBackoff(PickUpBackoff event) {
    events.add(event);
  }

  @Override
  public void onFlowDeferred(FlowDeferral event) {
    events.add(event);
  }

  @Override
  public void onAcquisition(Acquisition event) {
    events.add(event);
  }

  @Override
  public void onRelease(Release event) {
    events.add(event);
  }

  @Override
  public void onOwnershipLost(OwnershipLost event) {
    events.add(event);
  }

  @Override
  public void onShutdownPhase(ShutdownPhase event) {
    events.add(event);
  }

  List<Object> events() {
    return List.copyOf(events);
  }

  /** The events of one kind, in order. */
  <T> List<T> of(Class<T> type) {
    List<T> matching = new ArrayList<>();
    for (Object event : events) {
      if (type.isInstance(event)) {
        matching.add(type.cast(event));
      }
    }
    return matching;
  }
}
