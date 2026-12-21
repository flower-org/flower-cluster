package com.flower.cluster;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * This process's reservations, at most one per Flow, keyed by FlowId: see "Reservations" in
 * flower-persistence-mysql's docs/design.md. Every acquisition of a Flow (a create, a pick-up) and every release by
 * the sweep takes the Flow's reservation first, and it's removed only once what it covers is settled. So while an
 * acquisition's outcome is unknown, no other execution of this process can acquire the Flow, and a token that
 * repeats a rolled-back acquisition's generation can't be released by that acquisition's recovery.
 *
 * <p>Closing it (shutdown) refuses new reservations, and makes an acquisition that commits afterwards keep its
 * token for release instead of going live.
 */
final class Reservations {
  enum State {
    /** An acquisition is in flight, or the sweep is releasing. */
    PENDING,
    /** An acquisition's commit outcome is unknown; its tentative token is to be released. */
    UNCERTAIN,
    /** An execution holds the Flow, with the token. */
    LIVE
  }

  /** A Flow's reservation. Its fields are guarded by the {@link Reservations} that made it. */
  static final class Reservation {
    final String flowId;
    private State state = State.PENDING;
    @Nullable private OwnershipToken token;
    private boolean releasing;
    private boolean removed;

    private Reservation(String flowId) {
      this.flowId = flowId;
    }

    @Override
    public String toString() {
      return "Reservation[" + flowId + "]";
    }
  }

  private final Map<String, Reservation> reservations = new HashMap<>();
  private boolean closed;

  /** A new PENDING reservation of {@code flowId}; null if it's reserved already, or the registry is closed. */
  @Nullable
  synchronized Reservation tryReserve(String flowId) {
    if (closed || reservations.containsKey(flowId)) {
      return null;
    }
    Reservation reservation = new Reservation(flowId);
    reservations.put(flowId, reservation);
    return reservation;
  }

  /**
   * The acquisition committed with {@code token}: the reservation goes LIVE, and true. Once closed, it keeps the
   * token for release instead, and false: no work may start from it.
   */
  synchronized boolean publish(Reservation reservation, OwnershipToken token) {
    reservation.token = token;
    if (closed) {
      return false;
    }
    reservation.state = State.LIVE;
    return true;
  }

  /** The acquisition's commit outcome is unknown: {@code tentative} is to be released. */
  synchronized void uncertain(Reservation reservation, OwnershipToken tentative) {
    reservation.state = State.UNCERTAIN;
    reservation.token = tentative;
  }

  /** The token held, or tentatively acquired; null if none. */
  @Nullable
  synchronized OwnershipToken token(Reservation reservation) {
    return reservation.token;
  }

  synchronized State state(Reservation reservation) {
    return reservation.state;
  }

  /** The token, if there's one to release and no release of it started yet: the caller releases it. */
  @Nullable
  synchronized OwnershipToken startRelease(Reservation reservation) {
    if (reservation.releasing || reservation.removed || reservation.token == null) {
      return null;
    }
    reservation.releasing = true;
    return reservation.token;
  }

  synchronized boolean isReleasing(Reservation reservation) {
    return reservation.releasing;
  }

  /** Removes the reservation, if it's still there. */
  synchronized void remove(Reservation reservation) {
    if (!reservation.removed) {
      reservation.removed = true;
      reservations.remove(reservation.flowId, reservation);
      if (reservations.isEmpty()) {
        notifyAll();
      }
    }
  }

  synchronized boolean isRemoved(Reservation reservation) {
    return reservation.removed;
  }

  synchronized boolean isReserved(String flowId) {
    return reservations.containsKey(flowId);
  }

  synchronized int size() {
    return reservations.size();
  }

  synchronized List<Reservation> snapshot() {
    return new ArrayList<>(reservations.values());
  }

  /** Refuses new reservations from now on. */
  synchronized void close() {
    closed = true;
  }

  synchronized boolean isClosed() {
    return closed;
  }

  /** Waits until there are no reservations, or {@code millis} have passed; true if there are none. */
  synchronized boolean awaitEmpty(long millis) throws InterruptedException {
    long deadline = System.nanoTime() + millis * 1_000_000L;
    while (!reservations.isEmpty()) {
      long left = (deadline - System.nanoTime()) / 1_000_000L;
      if (left <= 0) {
        return false;
      }
      wait(left);
    }
    return true;
  }
}
