package com.flower.cluster;

/**
 * A Flow of a clustered FlowType was started with the engine's own {@code runFlow}, rather than created by a {@link
 * ClusterFlowCreator} and picked up: it's refused at its first write, before anything is saved or owned.
 */
public class UnmanagedStartException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public UnmanagedStartException(String flowId, String flowTypeName) {
    super(
        "Flow " + flowId + " (" + flowTypeName + ") wasn't picked up by a ClusterExecutor: create clustered Flows with"
            + " a ClusterFlowCreator");
  }
}
