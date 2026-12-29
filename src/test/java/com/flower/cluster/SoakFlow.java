package com.flower.cluster;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import java.util.UUID;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;

/**
 * The soak's Flow (SOAK-01): steps a, b and c at once, with no application work. Each step's run is reported to {@link
 * #onStep}, in whichever process runs it, by the soak's id of the Flow. It keeps nothing itself, so memory doesn't grow
 * with the Flows run.
 */
@FlowType(name = SoakFlow.NAME, firstStep = "a")
@Persistent
class SoakFlow {
  static final String NAME = "ClusterSoak_ThreeStep";
  /** The high bits of every soak FlowId's UUID; the low bits are the soak's id of the Flow. */
  static final long ID_PREFIX = 0x50a4_50a4_50a4_50a4L;

  /** Told of each step's run: the Flow's soak id, and the step, 0 to 2. */
  @Nullable static volatile BiConsumer<Long, Integer> onStep;

  @State @Persist long id;

  SoakFlow() {}

  SoakFlow(long id) {
    this.id = id;
  }

  /** The FlowId of the Flow the soak numbered {@code id}. */
  static FlowerId flowId(long id) {
    return new FlowerId(new UUID(ID_PREFIX, id));
  }

  /** The soak's id of the Flow with FlowId {@code flowId}; -1 if it isn't one of the soak's. */
  static long idOf(String flowId) {
    try {
      UUID uuid = UUID.fromString(flowId);
      return uuid.getMostSignificantBits() == ID_PREFIX ? uuid.getLeastSignificantBits() : -1;
    } catch (IllegalArgumentException e) {
      return -1;
    }
  }

  private static void ran(long id, int step) {
    BiConsumer<Long, Integer> listener = onStep;
    if (listener != null) {
      listener.accept(id, step);
    }
  }

  @SimpleStepFunction
  static Transition a(@In long id, @StepRef Transition b) {
    ran(id, 0);
    return b;
  }

  @SimpleStepFunction
  static Transition b(@In long id, @StepRef Transition c) {
    ran(id, 1);
    return c;
  }

  @SimpleStepFunction
  static Transition c(@In long id, @Terminal Transition end) {
    ran(id, 2);
    return end;
  }
}
