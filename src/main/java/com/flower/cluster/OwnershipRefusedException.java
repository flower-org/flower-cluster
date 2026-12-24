package com.flower.cluster;

/**
 * A write refused by the cluster executor's store hook, as the writing execution doesn't own the Flow, or can't:
 * its reservation was released, its node isn't established or is gone, or the Flow is reserved already. Nothing is
 * written. Ownership refused in the database, by F-Locker's fence, fails with its {@code OwnershipLostException}
 * instead, or its {@code LockNotFoundException} once the node's lock is deleted.
 */
public class OwnershipRefusedException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public OwnershipRefusedException(String message) {
    super(message);
  }
}
