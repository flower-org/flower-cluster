package com.flower.cluster;

/**
 * Open-loop pacing of the soak's submissions (SOAK-01). The offered load accrues at the schedule's rate whatever
 * happens; at the backlog limit it's counted as missed rather than submitted, so the reported submission rate is never
 * reduced silently. Not thread-safe: one submitter thread calls it.
 */
final class SoakPacer {
  private final double rate;
  private final long backlogLimit;
  private final SoakSchedule schedule;

  private double offeredExact;
  private long offered;
  private long released;
  private long missed;
  private double pausedSeconds;
  private long pauses;
  private boolean paused;
  private double lastT = -1;

  SoakPacer(SoakSchedule schedule, double rate, long backlogLimit) {
    this.schedule = schedule;
    this.rate = rate;
    this.backlogLimit = backlogLimit;
  }

  /**
   * At {@code t} seconds into the phase, with {@code outstanding} Flows outstanding: how many to submit now. Offered
   * load since the last call is either released for submission or, while paused at the limit, missed.
   */
  int tick(double t, long outstanding) {
    double from = lastT < 0 ? t : lastT;
    double dt = Math.max(0, t - from);
    lastT = t;
    // The rate at the interval's midpoint: exact but for the intervals a burst starts or ends in
    offeredExact += schedule.rateAt((from + t) / 2, rate) * dt;
    // The epsilon absorbs the sum's rounding: a whole Flow offered isn't lost to 0.9999999
    long due = (long) Math.floor(offeredExact + 1e-6) - offered;
    offered += due;
    boolean atLimit = outstanding >= backlogLimit;
    if (atLimit && !paused) {
      pauses++;
    }
    paused = atLimit;
    if (paused) {
      pausedSeconds += dt;
      missed += due;
      return 0;
    }
    // Never past the limit: what doesn't fit is missed, as while paused
    long release = Math.min(due, backlogLimit - outstanding);
    missed += due - release;
    released += release;
    return (int) release;
  }

  long offered() {
    return offered;
  }

  long released() {
    return released;
  }

  long missed() {
    return missed;
  }

  double pausedSeconds() {
    return pausedSeconds;
  }

  long pauses() {
    return pauses;
  }

  boolean paused() {
    return paused;
  }
}
