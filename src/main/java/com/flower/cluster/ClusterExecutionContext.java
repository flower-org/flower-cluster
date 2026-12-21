package com.flower.cluster;

import com.flower.persistence.ExecutionContext;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

/**
 * An execution of a Flow in the cluster: the reservation of its Flow, with the ownership token it holds once
 * acquired. Created by {@link ClusterExecutor} only, for each start and pick-up; its writes are checked against it
 * by {@link ClusterStoreHook}.
 */
final class ClusterExecutionContext extends ExecutionContext {
  final ClusterExecutor executor;
  private final AtomicReference<Reservations.Reservation> reservation = new AtomicReference<>();

  ClusterExecutionContext(ClusterExecutor executor) {
    this.executor = executor;
  }

  ClusterExecutionContext(ClusterExecutor executor, Reservations.Reservation reservation) {
    this(executor);
    this.reservation.set(reservation);
    executor.executionReserved(reservation.flowId);
  }

  @Nullable
  Reservations.Reservation reservation() {
    return reservation.get();
  }

  /** Sets the reservation, for a started Flow's first write; false if it has one already. */
  boolean setReservation(Reservations.Reservation value) {
    if (!reservation.compareAndSet(null, value)) {
      return false;
    }
    executor.executionReserved(value.flowId);
    return true;
  }

  @Override
  protected void onEnded() {
    executor.executionEnded(this);
  }
}
