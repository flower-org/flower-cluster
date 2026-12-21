package com.flower.cluster;

/**
 * One period of ownership of a Flow, as F-Locker identifies it: the Flow's resource ({@code flow_key}), the lock of
 * the process owning it, and the resource's ownership generation when the lock took it. A token stops matching as
 * soon as the Flow is released or acquired again, by any process, this one included.
 *
 * <ul>
 *   <li>{@code flowKey}: the Flow's {@code flow_key}, its F-Locker resource id;
 *   <li>{@code lockId}: the F-Locker lock of the owning process;
 *   <li>{@code generation}: the resource's ownership generation.
 * </ul>
 */
public record OwnershipToken(long flowKey, long lockId, long generation) {}
