package com.flower.cluster;

/**
 * Tells executors that a Flow was submitted, so that they needn't wait for their next poll: called by {@link
 * ClusterFlowCreator} after each submission is known to have committed. Over whatever transport the application has;
 * with an executor in the same process, {@code executor::requestPickUp}. On the executors' side it leads to {@link
 * ClusterExecutor#requestPickUp}.
 *
 * <p>Only a hint: the database says which Flows there are, and who owns them. So it may be lost, repeated or late:
 * executors poll anyway, and a needless notification costs a query at most. It carries no FlowId, and gives no
 * executor a claim to anything.
 */
@FunctionalInterface
public interface FlowSubmissionNotifier {
  /** Notifies nobody: executors find Flows by polling. */
  FlowSubmissionNotifier NONE = () -> {};

  /**
   * There's a new Flow in the store. Called on a thread of the creator's database client, so it mustn't block: hand
   * over anything slow. What it throws is logged, and changes nothing: the Flow is stored.
   */
  void notifyWorkAvailable();
}
