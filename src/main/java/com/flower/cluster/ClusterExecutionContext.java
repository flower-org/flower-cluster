package com.flower.cluster;

import com.flower.persistence.ExecutionContext;

/**
 * An execution of a Flow in the cluster: the reservation of its Flow, with the ownership token it holds. Created by
 * {@link ClusterExecutor} only, for each Flow it acquired; its writes are checked against it by {@link
 * ClusterStoreHook}.
 */
final class ClusterExecutionContext extends ExecutionContext {
  final ClusterExecutor executor;
  private final Reservations.Reservation reservation;

  ClusterExecutionContext(ClusterExecutor executor, Reservations.Reservation reservation) {
    this.executor = executor;
    this.reservation = reservation;
    executor.executionReserved(reservation.flowId);
  }

  Reservations.Reservation reservation() {
    return reservation;
  }

  @Override
  protected void onEnded() {
    executor.executionEnded(this);
  }
}
