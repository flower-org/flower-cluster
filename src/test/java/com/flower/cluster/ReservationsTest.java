package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

public class ReservationsTest {
  static final OwnershipToken TOKEN = new OwnershipToken(7, 3, 11);

  @Test
  void aFlowHasAtMostOneReservation() {
    Reservations reservations = new Reservations();
    Reservations.Reservation first = reservations.tryReserve("f");
    assertNotNull(first);
    assertNull(reservations.tryReserve("f"));
    assertNotNull(reservations.tryReserve("g"));
    assertEquals(2, reservations.size());
    reservations.remove(first);
    assertFalse(reservations.isReserved("f"));
    assertNotNull(reservations.tryReserve("f"));
  }

  @Test
  void removingIsIdempotentAndDoesntRemoveANewerReservation() {
    Reservations reservations = new Reservations();
    Reservations.Reservation first = reservations.tryReserve("f");
    reservations.remove(first);
    Reservations.Reservation second = reservations.tryReserve("f");
    reservations.remove(first);
    assertTrue(reservations.isReserved("f"));
    assertFalse(reservations.isRemoved(second));
  }

  @Test
  void publishingGoesLiveUntilClosed() {
    Reservations reservations = new Reservations();
    Reservations.Reservation live = reservations.tryReserve("f");
    assertEquals(Reservations.State.PENDING, reservations.state(live));
    assertTrue(reservations.publish(live, TOKEN));
    assertEquals(Reservations.State.LIVE, reservations.state(live));
    assertSame(TOKEN, reservations.token(live));

    Reservations.Reservation late = reservations.tryReserve("g");
    reservations.close();
    assertNull(reservations.tryReserve("h"));
    // Committed after closing: kept for release, not live
    assertFalse(reservations.publish(late, TOKEN));
    assertEquals(Reservations.State.PENDING, reservations.state(late));
    assertSame(TOKEN, reservations.token(late));
  }

  @Test
  void aTokenIsReleasedOnce() {
    Reservations reservations = new Reservations();
    Reservations.Reservation reservation = reservations.tryReserve("f");
    assertNull(reservations.startRelease(reservation), "no token yet");
    reservations.uncertain(reservation, TOKEN);
    assertEquals(Reservations.State.UNCERTAIN, reservations.state(reservation));
    assertSame(TOKEN, reservations.startRelease(reservation));
    assertNull(reservations.startRelease(reservation));
    assertTrue(reservations.isReleasing(reservation));
    reservations.remove(reservation);
    assertNull(reservations.startRelease(reservation));
  }

  @Test
  void awaitEmptyWakesUpWhenTheLastOneIsRemoved() throws Exception {
    Reservations reservations = new Reservations();
    assertTrue(reservations.awaitEmpty(0));
    Reservations.Reservation reservation = reservations.tryReserve("f");
    assertFalse(reservations.awaitEmpty(10));
    CompletableFuture<Boolean> waiting =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return reservations.awaitEmpty(10_000);
              } catch (InterruptedException e) {
                throw new AssertionError(e);
              }
            });
    Thread.sleep(50);
    reservations.remove(reservation);
    assertTrue(waiting.get(5, TimeUnit.SECONDS));
  }
}
