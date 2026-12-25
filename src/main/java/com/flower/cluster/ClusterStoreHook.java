package com.flower.cluster;

import com.flocker.mysql.LockNotFoundException;
import com.flocker.mysql.MySqlFLockerEngine;
import com.flocker.mysql.MySqlFResource;
import com.flocker.mysql.OwnershipLostException;
import com.flower.ephemra.mysql.MySqlEphemraStore;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.mysql.FlowStoreHook;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import java.util.List;
import javax.annotation.Nullable;

/**
 * Ownership checks in {@code MySqlFlowStore}'s write transactions, through the writing execution's {@link
 * ClusterExecutionContext}; see "Transactions" in flower-persistence-mysql's docs/design.md.
 *
 * <ul>
 *   <li>{@code CREATE}: reserves the Flow for the execution, creates the Flow's F-Locker resource and locks it with
 *       the process's lock, which stands for the Ephemra node, unfenced (see "Acquiring" in the README). What it
 *       acquired, the token, is published to the execution once the write commits.
 *   <li>{@code UPDATE}: fences the execution's token.
 *   <li>{@code FINAL}: deletes the resource with the execution's token, which checks it the same way; a final first
 *       write (a {@code fail} before any save) only fences the node, as there's no resource.
 * </ul>
 *
 * <p>A write by an execution without a cluster context of this executor fails: its Flow wasn't started or picked
 * up by it.
 *
 * <p>Its refusals, a write by an execution that doesn't own the Flow or can't, are {@link #refused}: an {@link
 * OwnershipRefusedException} of its own, F-Locker's {@link OwnershipLostException} from a fence or delete, or its
 * {@link LockNotFoundException} once the node's lock is gone. A store's {@code FlowStoreObserver} reports them as
 * {@code REFUSED_BY_HOOK}; a refused write of a Flow the execution held is also the executor's {@link
 * ClusterObserver.OwnershipLost}.
 */
final class ClusterStoreHook implements FlowStoreHook<OwnershipToken> {
  private final ClusterExecutor executor;
  private final MySqlEphemraStore ephemra;
  private final MySqlFLockerEngine flocker;

  ClusterStoreHook(ClusterExecutor executor, MySqlEphemraStore ephemra, MySqlFLockerEngine flocker) {
    this.executor = executor;
    this.ephemra = ephemra;
    this.flocker = flocker;
  }

  @Override
  public Future<OwnershipToken> inTransaction(SqlConnection tx, HookedWrite write) {
    ClusterExecutionContext execution = contextOf(write.write().execution());
    if (execution == null) {
      return Future.failedFuture(
          new IllegalStateException(
              "Flow " + write.write().flowId() + " isn't run by this cluster executor: start it with"
                  + " ClusterExecutor.start"));
    }
    switch (write.kind()) {
      case CREATE:
        return create(tx, write, execution);
      case UPDATE:
        return withToken(write, execution)
            .compose(
                token ->
                    flocker.fence(tx, token.flowKey(), token.lockId(), token.generation()).map(ignored -> token));
      case FINAL:
        if (write.write().expectedVersion() == 0) {
          // A Flow failing before its first save: recorded as FAILED, nothing to own
          return fenceNode(tx).map(ignored -> null);
        }
        return withToken(write, execution)
            .compose(
                token ->
                    flocker
                        .deleteResource(tx, token.flowKey(), token.lockId(), token.generation())
                        .map(ignored -> token));
      default:
        return Future.failedFuture(new IllegalStateException("Unknown kind of write: " + write.kind()));
    }
  }

  private Future<OwnershipToken> create(SqlConnection tx, HookedWrite write, ClusterExecutionContext execution) {
    // Reserved before anything is acquired: the sweep then never releases what this create acquires. Re-run when
    // the transaction is retried: the reservation is the execution's already.
    Reservations.Reservation reservation = execution.reservation();
    if (reservation == null) {
      Reservations.Reservation reserved = executor.reservations().tryReserve(write.write().flowId());
      if (reserved == null) {
        return Future.failedFuture(
            new OwnershipRefusedException(
                "Flow " + write.write().flowId() + " can't be reserved: it's reserved already, or the executor is"
                    + " shutting down"));
      }
      if (!execution.setReservation(reserved)) {
        executor.reservations().remove(reserved);
        return Future.failedFuture(new IllegalStateException("The execution has a reservation already"));
      }
    }
    ClusterExecutor.Node node = executor.currentNode();
    if (node == null) {
      return Future.failedFuture(new OwnershipRefusedException("This executor's Ephemra node isn't established"));
    }
    // No parents, so no Flow's resource has children: pick-up relies on it, locking with tryLockLeaf. Child Flows
    // must change that first.
    return flocker
        .createResource(tx, write.flowKey(), List.of())
        .compose(ignored -> flocker.lockResource(tx, write.flowKey(), node.lockId()))
        .compose(locked -> tokenOf(locked, write.flowKey(), node.lockId()));
  }

  static Future<OwnershipToken> tokenOf(List<MySqlFResource> locked, long flowKey, long lockId) {
    for (MySqlFResource resource : locked) {
      if (resource.id() == flowKey) {
        return Future.succeededFuture(new OwnershipToken(flowKey, lockId, resource.ownershipGeneration()));
      }
    }
    return Future.failedFuture(new IllegalStateException("Resource " + flowKey + " wasn't locked"));
  }

  /**
   * Ephemra's fence of this process's node: the transaction rolls back unless the node still exists as it sees it.
   * Only for a first write that's final, which acquires no resource, so the lock can't stand for the node.
   */
  private Future<Void> fenceNode(SqlConnection tx) {
    ClusterExecutor.Node node = executor.currentNode();
    if (node == null) {
      return Future.failedFuture(new OwnershipRefusedException("This executor's Ephemra node isn't established"));
    }
    return Future.fromCompletionStage(ephemra.fence(tx, node.nodeId()))
        .compose(
            exists ->
                exists
                    ? Future.succeededFuture()
                    : Future.failedFuture(
                        new OwnershipRefusedException(
                            "This executor's Ephemra node " + node.nodeId() + " is gone")));
  }

  private Future<OwnershipToken> withToken(HookedWrite write, ClusterExecutionContext execution) {
    Reservations.Reservation reservation = execution.reservation();
    OwnershipToken token = reservation == null ? null : executor.reservations().token(reservation);
    if (reservation == null || token == null || executor.reservations().state(reservation) != Reservations.State.LIVE) {
      return Future.failedFuture(
          new OwnershipRefusedException("The execution of Flow " + write.write().flowId() + " doesn't own it"));
    }
    return Future.succeededFuture(token);
  }

  @Override
  public void committed(HookedWrite write, @Nullable OwnershipToken acquired) {
    ClusterExecutionContext execution = contextOf(write.write().execution());
    if (execution == null || write.kind() != HookedWrite.Kind.CREATE || acquired == null) {
      return;
    }
    Reservations.Reservation reservation = execution.reservation();
    if (reservation != null && !executor.reservations().publish(reservation, acquired)) {
      // Shutting down: the Flow doesn't go on here. Its next write fails the fence once this releases it.
      executor.settle(reservation, true, ClusterObserver.Release.Reason.SHUTDOWN);
    }
  }

  @Override
  public void notCommitted(
      HookedWrite write, @Nullable OwnershipToken acquired, Throwable error, boolean outcomeUnknown) {
    ClusterExecutionContext execution = contextOf(write.write().execution());
    if (execution == null) {
      return;
    }
    if (write.kind() != HookedWrite.Kind.CREATE) {
      // An update or final write: the execution's token is released when it ends, as always
      if (write.write().expectedVersion() > 0 && isRefusal(Transactions.unwrap(error))) {
        executor.ownershipLost(write, error);
      }
      return;
    }
    Reservations.Reservation reservation = execution.reservation();
    if (reservation == null) {
      return;
    }
    if (outcomeUnknown && acquired != null) {
      // Released, exactly this token, when the execution ends: it failed this write, so it ends soon
      executor.reservations().uncertain(reservation, acquired);
    } else {
      // Rolled back: nothing acquired. The execution can't write again: a failed write makes it unsavable.
      executor.reservations().remove(reservation);
    }
  }

  @Override
  public boolean refused(Throwable error) {
    return isRefusal(error);
  }

  /** Whether {@code error} is a refusal of the write's ownership, of this hook's or F-Locker's. */
  static boolean isRefusal(Throwable error) {
    return error instanceof OwnershipRefusedException
        || error instanceof OwnershipLostException
        || error instanceof LockNotFoundException;
  }

  @Nullable
  private ClusterExecutionContext contextOf(ExecutionContext execution) {
    return execution instanceof ClusterExecutionContext && ((ClusterExecutionContext) execution).executor == executor
        ? (ClusterExecutionContext) execution
        : null;
  }
}
