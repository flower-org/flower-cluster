package com.flower.cluster;

import com.flocker.mysql.LockNotFoundException;
import com.flocker.mysql.MySqlFLockerEngine;
import com.flocker.mysql.OwnershipLostException;
import com.flocker.mysql.ResourceNotFoundException;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowWrite;
import com.flower.persistence.mysql.FlowStoreHook;
import com.flower.persistence.mysql.HookedWrite;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import javax.annotation.Nullable;

/**
 * Ownership checks in {@code MySqlFlowStore}'s write transactions, through the writing execution's {@link
 * ClusterExecutionContext}; see "Transactions" in flower-persistence-mysql's docs/design.md.
 *
 * <ul>
 *   <li>{@code UPDATE}: fences the execution's token.
 *   <li>{@code FINAL}: deletes the resource with the execution's token, which checks it the same way.
 * </ul>
 *
 * <p>The token names the Flow's key, so the store needn't read it first: see {@link #flowKey}.
 *
 * <p>It acquires nothing: {@link ClusterExecutor}'s pick-up does, before a Flow runs. So every write is of a Flow
 * stored before, by a {@link ClusterFlowCreator}, and a first write is refused; as is a write by an execution without
 * a cluster context of this executor, whose Flow it didn't pick up.
 *
 * <p>Its refusals, a write by an execution that doesn't own the Flow or can't, are {@link #refused}: an {@link
 * OwnershipRefusedException} of its own, or F-Locker's {@link OwnershipLostException} from a fence or delete. A
 * store's {@code FlowStoreObserver} reports them as {@code REFUSED_BY_HOOK}; a refused write of a Flow the execution
 * held is also the executor's {@link ClusterObserver.OwnershipLost}.
 */
final class ClusterStoreHook implements FlowStoreHook<OwnershipToken> {
  private final ClusterExecutor executor;
  private final MySqlFLockerEngine flocker;

  ClusterStoreHook(ClusterExecutor executor, MySqlFLockerEngine flocker) {
    this.executor = executor;
    this.flocker = flocker;
  }

  /** The token's, if the execution has one: {@link #inTransaction} checks the token, and that it's this Flow's. */
  @Override
  @Nullable
  public Long flowKey(FlowWrite write) {
    ClusterExecutionContext execution = contextOf(write.execution());
    OwnershipToken token = execution == null ? null : executor.reservations().token(execution.reservation());
    return token == null ? null : token.flowKey();
  }

  @Override
  public Future<OwnershipToken> inTransaction(SqlConnection tx, HookedWrite write) {
    ClusterExecutionContext execution = contextOf(write.write().execution());
    if (execution == null || write.write().expectedVersion() == 0) {
      return Future.failedFuture(
          new IllegalStateException(
              "Flow " + write.write().flowId() + " wasn't picked up by this cluster executor: create it with a"
                  + " ClusterFlowCreator"));
    }
    switch (write.kind()) {
      case UPDATE:
        return withToken(write, execution)
            .compose(
                token ->
                    flocker.fence(tx, token.flowKey(), token.lockId(), token.generation()).map(ignored -> token));
      case FINAL:
        return withToken(write, execution)
            .compose(
                token ->
                    flocker
                        .deleteResource(tx, token.flowKey(), token.lockId(), token.generation())
                        .map(ignored -> token)
                        .recover(error -> Future.failedFuture(lostIfGone(token, error))));
      default:
        return Future.failedFuture(new IllegalStateException("Unexpected kind of write: " + write.kind()));
    }
  }

  /**
   * A final write that finds its Flow's resource gone lost the Flow: normally, another execution finished it, which
   * deletes the resource. F-Locker's error stays the cause, as an unfinished Flow without a resource would be damage.
   */
  private static Throwable lostIfGone(OwnershipToken token, Throwable error) {
    Throwable cause = Transactions.unwrap(error);
    if (!(cause instanceof ResourceNotFoundException)) {
      return error;
    }
    OwnershipLostException lost =
        new OwnershipLostException(token.flowKey(), token.lockId(), token.generation());
    lost.initCause(cause);
    return lost;
  }

  /** The execution's token, if it's live, and for the Flow written: never one that would fence another Flow. */
  private Future<OwnershipToken> withToken(HookedWrite write, ClusterExecutionContext execution) {
    Reservations.Reservation reservation = execution.reservation();
    if (!reservation.flowId.equals(write.write().flowId())) {
      return Future.failedFuture(
          new OwnershipRefusedException(
              "The execution of Flow " + reservation.flowId + " can't write Flow " + write.write().flowId()));
    }
    OwnershipToken token = executor.reservations().token(reservation);
    if (token == null || executor.reservations().state(reservation) != Reservations.State.LIVE) {
      return Future.failedFuture(
          new OwnershipRefusedException("The execution of Flow " + write.write().flowId() + " doesn't own it"));
    }
    if (token.flowKey() != write.flowKey()) {
      return Future.failedFuture(
          new OwnershipRefusedException(
              "Flow " + write.write().flowId() + " has key " + write.flowKey() + ", but its execution owns "
                  + token.flowKey()));
    }
    return Future.succeededFuture(token);
  }

  @Override
  public void notCommitted(
      HookedWrite write, @Nullable OwnershipToken acquired, Throwable error, boolean outcomeUnknown) {
    // Its token is released when the execution ends, as always
    if (contextOf(write.write().execution()) != null && isRefusal(Transactions.unwrap(error))) {
      executor.ownershipLost(write, error);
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
