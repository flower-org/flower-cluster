package com.flower.cluster;

import javax.annotation.Nullable;

/**
 * {@link ClusterExecutor#shutdown()} didn't complete: this process's Ephemra node didn't close, or not in time. If
 * it's still closing, its loss hook may still need the database, so don't close the pool yet.
 */
public class IncompleteShutdownException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public IncompleteShutdownException(String message, @Nullable Throwable cause) {
    super(message, cause);
  }
}
