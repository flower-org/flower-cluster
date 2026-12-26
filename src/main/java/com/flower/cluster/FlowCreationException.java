package com.flower.cluster;

import com.flower.conf.FlowId;

/** A {@link ClusterFlowCreator} couldn't store a Flow, or doesn't know whether it did: see {@link #outcomeUnknown}. */
public class FlowCreationException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  private final transient FlowId flowId;
  private final boolean outcomeUnknown;

  FlowCreationException(FlowId flowId, boolean outcomeUnknown, Throwable cause) {
    super(
        outcomeUnknown
            ? "Flow " + flowId + " may have been created: its INSERT wasn't acknowledged"
            : "Flow " + flowId + " wasn't created",
        cause);
    this.flowId = flowId;
    this.outcomeUnknown = outcomeUnknown;
  }

  /** The id the Flow has, or would have had. */
  public FlowId flowId() {
    return flowId;
  }

  /**
   * True if the connection was lost before the database answered: the Flow may be stored, and run. Creating it again
   * with the same {@link #flowId()} is safe: at most one is stored, and if the first was, the second fails with a
   * {@code FlowWriteConflictException} as its cause. False if it's known not to have been stored by this call.
   */
  public boolean outcomeUnknown() {
    return outcomeUnknown;
  }
}
