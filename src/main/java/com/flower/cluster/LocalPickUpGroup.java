package com.flower.cluster;

import com.flower.ephemra.NodeConfig;
import java.util.LinkedHashSet;
import java.util.List;
import javax.annotation.Nullable;

/**
 * One in-process group for executors serving the same Flow types. Pass the same group to each executor's
 * {@link ClusterExecutor.Builder#adaptivePickUp(PickUpPeers)} and optionally to the creator as its notifier.
 * Publish the executors with {@link #setExecutors} before submitting work. No global registry.
 */
public final class LocalPickUpGroup implements PickUpPeers, FlowSubmissionNotifier {
  private volatile List<ClusterExecutor> executors = List.of();

  /** Replace the group in preferred order. Executors without a current instance are skipped. */
  public void setExecutors(List<ClusterExecutor> members) {
    executors = List.copyOf(new LinkedHashSet<>(members));
  }

  @Override
  public Position position(String nodeId, List<NodeConfig> members) {
    int rank = -1;
    int count = 0;
    for (ClusterExecutor executor : executors) {
      ClusterExecutor.Node node = executor.currentNode();
      if (node != null) {
        if (node.nodeId().equals(nodeId)) {
          rank = count;
        }
        count++;
      }
    }
    return rank < 0 ? new Position(0, 1) : new Position(rank, count);
  }

  @Override
  public void notifyWorkAvailable() {
    wake(null);
  }

  @Override
  public int notifyOthers(String nodeId) {
    return wake(nodeId);
  }

  private int wake(@Nullable String sender) {
    int asked = 0;
    for (ClusterExecutor executor : executors) {
      ClusterExecutor.Node node = executor.currentNode();
      if (node != null && !node.nodeId().equals(sender)) {
        executor.requestPickUp();
        asked++;
      }
    }
    return asked;
  }
}
