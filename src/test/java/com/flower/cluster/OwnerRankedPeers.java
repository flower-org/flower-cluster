package com.flower.cluster;

import com.flower.ephemra.NodeConfig;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * For the executor-death benchmark: {@link PickUpPeers#EPHEMRA}'s membership, the members of the executor's last
 * Ephemra snapshot and itself, ranked by their Ephemra owner, the executor's id, rather than by instance id. Instance
 * ids are random, so the benchmark couldn't otherwise choose which rank dies. Instances of one owner, a dead one and
 * its replacement, rank by instance id. No hints: {@link #notifyOthers} keeps its default, so no executor is woken by a
 * peer, in either process.
 */
final class OwnerRankedPeers implements PickUpPeers {
  private static final Comparator<NodeConfig> ORDER =
      Comparator.comparing(NodeConfig::ownerEntityId).thenComparing(NodeConfig::nodeId);

  private final String executorId;

  OwnerRankedPeers(String executorId) {
    this.executorId = Objects.requireNonNull(executorId, "executorId");
  }

  @Override
  public Position position(String nodeId, List<NodeConfig> members) {
    List<NodeConfig> ranked = new ArrayList<>();
    NodeConfig self = new NodeConfig(nodeId, executorId, true, null);
    ranked.add(self);
    for (NodeConfig member : members) {
      // Itself once, even before its first snapshot has it
      if (!member.nodeId().equals(nodeId)) {
        ranked.add(member);
      }
    }
    ranked.sort(ORDER);
    return new Position(ranked.indexOf(self), ranked.size());
  }
}
