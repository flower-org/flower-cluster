package com.flower.cluster;

/**
 * A Flow of a clustered FlowType was started with the engine's own {@code runFlow}, not {@link
 * ClusterExecutor#start}: it's refused at its first write, before anything is saved or owned.
 */
public class UnmanagedStartException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public UnmanagedStartException(String flowId, String flowTypeName) {
    super(
        "Flow " + flowId + " (" + flowTypeName + ") wasn't started by a ClusterExecutor: start clustered Flows with"
            + " ClusterExecutor.start");
  }
}
