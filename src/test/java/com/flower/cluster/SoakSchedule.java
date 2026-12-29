package com.flower.cluster;

import java.util.ArrayList;
import java.util.List;

/**
 * The soak's timeline (SOAK-01), every time in seconds from its phase's start. Pure arithmetic, so it's unit tested.
 *
 * <p>Full-length phases are 3,600 s. A shorter phase, for a pilot, scales the fault and churn schedules by {@code
 * phase / 3600}, each kept above a floor so that recovery, membership expiry and the bursts still fit: production
 * backoff and Ephemra timings are never scaled.
 */
final class SoakSchedule {
  /** The phases, in the order they run. */
  enum Phase {
    A_HEALTHY,
    B_FAULTS,
    C_CHURN,
    D_ENDURANCE
  }

  /** Phase B's scenarios, in the order they run, one slot of {@code phase / 6} each. */
  enum Scenario {
    F50_CHECKOUT(50),
    F90_CHECKOUT(90),
    REFUSED_INSERTS(90),
    ROW_LOCKS(50),
    INVALID_RECORDS(200),
    CONNECTION_CUT(0);

    /** How many Flows the scenario targets; none for a connection cut, which hits every executor. */
    final int targets;

    Scenario(int targets) {
      this.targets = targets;
    }
  }

  /** A fault: {@code scenario}'s {@code repetition}th, from {@code start} for {@code duration} seconds. */
  record Fault(Scenario scenario, int repetition, double start, double duration) {
    double end() {
      return start + duration;
    }
  }

  /** A churn event: a graceful restart, or a forced termination of the child process. */
  record Churn(boolean forced, double at) {}

  static final double FULL_PHASE = 3600;
  static final double BURST_SECONDS = 10;
  static final double BURST_FACTOR = 2;
  static final double BURST_INTERVAL = 300;
  static final double MIN_BURST_INTERVAL = 60;
  static final double SHORT_FAULT = 30;
  static final double INVALID_FAULT = 300;
  static final int REPETITIONS = 3;
  static final double MIN_GRACEFUL_INTERVAL = 60;
  static final double MIN_KILL_INTERVAL = 120;

  final double phase;
  final double gracefulSetting;
  final double killSetting;

  SoakSchedule(double phase, double gracefulSetting, double killSetting) {
    if (phase < 60) {
      throw new IllegalArgumentException("a phase must be at least 60 s, not " + phase);
    }
    this.phase = phase;
    this.gracefulSetting = gracefulSetting;
    this.killSetting = killSetting;
  }

  /** The factor the fault and churn schedules are scaled by: 1 for a full-length phase, at most 1. */
  double scale() {
    return Math.min(1, phase / FULL_PHASE);
  }

  /** Seconds between bursts' starts: 300 s, scaled, at least 60 s. */
  double burstInterval() {
    return Math.max(MIN_BURST_INTERVAL, BURST_INTERVAL * scale());
  }

  /** Whether {@code t}, in a phase with bursts, is in one: {@link #BURST_SECONDS} from each interval's end. */
  boolean inBurst(double t) {
    double interval = burstInterval();
    if (t < interval) {
      return false;
    }
    return t % interval < BURST_SECONDS;
  }

  /** The submission rate at {@code t}, given the steady {@code rate}. Every phase has the same bursts. */
  double rateAt(double t, double rate) {
    return inBurst(t) ? rate * BURST_FACTOR : rate;
  }

  /** Each scenario's slot length in phase B. */
  double slot() {
    return phase / Scenario.values().length;
  }

  /** A scenario's fault duration: 30 s, or 300 s for invalid records, each at most a fraction of the slot. */
  double faultDuration(Scenario scenario) {
    return scenario == Scenario.INVALID_RECORDS
        ? Math.min(INVALID_FAULT, slot() / 2)
        : Math.min(SHORT_FAULT, slot() / (2 * REPETITIONS));
  }

  /**
   * Phase B's faults, in order, none overlapping. A short fault is planned up to three times, at its slot's start and a
   * third and two thirds into it; the soak skips a repetition whose previous one hasn't recovered by then. Invalid
   * records are one fault.
   */
  List<Fault> faults() {
    List<Fault> faults = new ArrayList<>();
    Scenario[] scenarios = Scenario.values();
    for (int i = 0; i < scenarios.length; i++) {
      Scenario scenario = scenarios[i];
      double slotStart = i * slot();
      double duration = faultDuration(scenario);
      int repetitions = scenario == Scenario.INVALID_RECORDS ? 1 : REPETITIONS;
      for (int r = 0; r < repetitions; r++) {
        faults.add(new Fault(scenario, r, slotStart + r * slot() / REPETITIONS, duration));
      }
    }
    return faults;
  }

  /** Seconds between graceful restarts: the setting, scaled, at least 60 s. */
  double gracefulInterval() {
    return Math.max(MIN_GRACEFUL_INTERVAL, gracefulSetting * scale());
  }

  /** Seconds between forced terminations: the setting, scaled, at least 120 s and two graceful intervals. */
  double killInterval() {
    return Math.max(Math.max(MIN_KILL_INTERVAL, 2 * gracefulInterval()), killSetting * scale());
  }

  /**
   * Phase C's events, in time order. Graceful restarts at every graceful interval; forced terminations once a kill
   * interval, each moved to the midpoint between two graceful restarts, so the two kinds never coincide. None in the
   * phase's last graceful interval, which is left for recovery.
   */
  List<Churn> churn() {
    double g = gracefulInterval();
    double k = killInterval();
    double last = phase - g;
    List<Churn> events = new ArrayList<>();
    for (double t = g; t <= last + 1e-9; t += g) {
      events.add(new Churn(false, t));
    }
    double previousKill = -1;
    for (double target = k / 2; target < last; target += k) {
      double at = (Math.floor(target / g) + 0.5) * g;
      if (at > previousKill && at < last) {
        events.add(new Churn(true, at));
        previousKill = at;
      }
    }
    events.sort((x, y) -> Double.compare(x.at(), y.at()));
    return events;
  }
}
