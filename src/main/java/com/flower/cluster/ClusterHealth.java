package com.flower.cluster;

import com.flower.ephemra.AbandonedOperations;
import com.flower.ephemra.SweepHealth;
import java.time.Duration;
import javax.annotation.Nullable;

/**
 * A {@link ClusterExecutor}'s state, for gauges: see {@link ClusterExecutor#health()}. A best-effort snapshot: its
 * fields are read one after another, without a lock, while they change, so they needn't agree with each other.
 *
 * <ul>
 *   <li>{@code nodeId}: the Ephemra node instance the executor acquires Flows as; null while there's none
 *       established and valid, e.g. before {@link ClusterExecutor#start()}, while re-establishing, or shutting down
 *   <li>{@code remainingValidity}: how long that instance stays valid locally if no further heartbeat succeeds; zero
 *       without one
 *   <li>{@code running}: executions running here
 *   <li>{@code reserved}: Flows held, or being acquired or released, here: pick-up stops at {@code maxRunning}
 *   <li>{@code acquiring}: of those, pick-up's acquisitions outstanding: at most {@code maxConcurrentAcquisitions},
 *       if the executor has a limit
 *   <li>{@code abandonedHeartbeats}, {@code abandonedSweeps}, {@code abandonedLossHooks}: the node's abandoned
 *       database operations; all zero before {@code start()}
 *   <li>{@code sweep}: the node's expiry sweep; null before {@code start()}
 * </ul>
 */
public record ClusterHealth(
    @Nullable String nodeId,
    Duration remainingValidity,
    int running,
    int reserved,
    int acquiring,
    int maxRunning,
    AbandonedOperations abandonedHeartbeats,
    AbandonedOperations abandonedSweeps,
    AbandonedOperations abandonedLossHooks,
    @Nullable SweepHealth sweep) {}
