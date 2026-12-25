package com.flower.cluster;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/** The trials of {@link RawDatabaseBenchmarkIT}: as CSV, and what they show. */
final class RawResults {
  /** A level is repeatable if it has this many trials, no further apart than {@link #MAX_SPREAD}. */
  static final int REPEATS = 3;
  /** The largest difference between a level's trials, as a share of their median. */
  static final double MAX_SPREAD = 0.2;
  /** How much of the peak the smallest sufficient concurrency reaches. */
  static final double ENOUGH = 0.95;

  static final String SWEEP = "sweep";
  static final String CONFIRM = "confirm";

  /** Every measured column, in the CSV's order. */
  static final List<String> COLUMNS =
      List.of(
          "seconds", "seeded_flows",
          "committed_tps", "attempted_tps", "rollback_rate", "flows_per_s", "losses_per_win", "conflicts",
          "p50_ms", "p95_ms", "p99_ms", "flow_p50_ms", "flow_p95_ms", "flow_p99_ms",
          "won_p50_ms", "won_p95_ms", "won_p99_ms", "lost_p50_ms", "lost_p95_ms", "lost_p99_ms",
          "update_p50_ms", "update_p95_ms", "update_p99_ms", "final_p50_ms", "final_p95_ms", "final_p99_ms",
          "mean_ms", "checkout_mean_ms", "checkout_p99_ms", "body_mean_ms", "commit_mean_ms", "commit_p99_ms",
          "prepared_per_s", "round_trips_per_tx",
          "row_lock_waits", "row_lock_wait_ms", "deadlocks", "redo_log_waits", "redo_writes", "redo_bytes",
          "redo_fsyncs", "data_fsyncs", "data_writes", "buffer_pool_reads", "buffer_pool_wait_free",
          "binlog_commits", "binlog_group_commits", "threads_running_mean", "threads_connected_max",
          "host_cpus", "host_busy_cores", "client_cores", "server_cores", "proxy_cores", "unrelated_cores",
          "busiest_event_loop", "gc_ms",
          "disk_utilization", "disk_writes_per_s", "disk_write_ms", "disk_flushes_per_s", "disk_flush_ms");

  /**
   * One trial. {@code problem} is why it failed; null if it didn't. A failed trial keeps what it measured, and counts
   * for nothing. A column the server or host doesn't report is missing from {@code values}.
   */
  record Trial(
      String phase, RawWorkload.Kind kind, int concurrency, int repeat, @Nullable String problem,
      Map<String, Double> values) {
    double get(String column) {
      return values.getOrDefault(column, 0.0);
    }
  }

  private RawResults() {}

  static String csvHeader() {
    return "phase,workload,concurrency,repeat,status," + String.join(",", COLUMNS) + ",problem\n";
  }

  static String csvLine(Trial trial) {
    return trial.phase()
        + ","
        + trial.kind().name().toLowerCase(Locale.ROOT)
        + ","
        + trial.concurrency()
        + ","
        + trial.repeat()
        + ","
        + (trial.problem() == null ? "ok" : "failed")
        + ","
        + COLUMNS.stream()
            .map(c -> trial.values().containsKey(c) ? String.format(Locale.ROOT, "%.3f", trial.get(c)) : "")
            .collect(Collectors.joining(","))
        + ","
        + (trial.problem() == null
            ? ""
            : "\"" + trial.problem().replace('"', '\'').replaceAll("\\s+", " ") + "\"")
        + "\n";
  }

  /** The trials without a problem, by concurrency. */
  static TreeMap<Integer, List<Trial>> levels(Collection<Trial> trials, RawWorkload.Kind kind, String phase) {
    TreeMap<Integer, List<Trial>> levels = new TreeMap<>();
    for (Trial trial : trials) {
      if (trial.problem() == null && trial.kind() == kind && trial.phase().equals(phase)) {
        levels.computeIfAbsent(trial.concurrency(), c -> new ArrayList<>()).add(trial);
      }
    }
    return levels;
  }

  static double median(List<Trial> trials, String column) {
    double[] sorted = trials.stream().mapToDouble(t -> t.get(column)).sorted().toArray();
    int n = sorted.length;
    return n == 0 ? 0 : n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
  }

  static boolean repeatable(List<Trial> trials) {
    double median = median(trials, "committed_tps");
    double lowest = trials.stream().mapToDouble(t -> t.get("committed_tps")).min().orElse(0);
    double highest = trials.stream().mapToDouble(t -> t.get("committed_tps")).max().orElse(0);
    return trials.size() >= REPEATS && median > 0 && (highest - lowest) / median <= MAX_SPREAD;
  }

  /** The level with the highest median of committed transactions a second. */
  static int peak(TreeMap<Integer, List<Trial>> levels) {
    int best = levels.firstKey();
    for (Integer level : levels.keySet()) {
      if (median(levels.get(level), "committed_tps") > median(levels.get(best), "committed_tps")) {
        best = level;
      }
    }
    return best;
  }

  /** The smallest level with {@link #ENOUGH} of the peak's throughput. */
  static int enough(TreeMap<Integer, List<Trial>> levels) {
    double needed = ENOUGH * median(levels.get(peak(levels)), "committed_tps");
    for (Integer level : levels.keySet()) {
      if (median(levels.get(level), "committed_tps") >= needed) {
        return level;
      }
    }
    return peak(levels);
  }

  /**
   * The levels to repeat after a sweep: the smallest sufficient one, those beside it, the peak and the one after it,
   * and {@code always}.
   */
  static List<Integer> toConfirm(TreeMap<Integer, List<Trial>> sweep, int always) {
    TreeSet<Integer> chosen = new TreeSet<>();
    chosen.add(always);
    if (!sweep.isEmpty()) {
      int enough = enough(sweep);
      int peak = peak(sweep);
      chosen.add(enough);
      chosen.add(peak);
      for (Integer beside : Arrays.asList(sweep.lowerKey(enough), sweep.higherKey(enough), sweep.higherKey(peak))) {
        if (beside != null) {
          chosen.add(beside);
        }
      }
    }
    return List.copyOf(chosen);
  }

  /** The failed trials that weren't run again successfully: what the benchmark was to measure, and didn't. */
  static List<Trial> incomplete(Collection<Trial> trials) {
    Map<String, Trial> last = new LinkedHashMap<>();
    for (Trial trial : trials) {
      last.put(trial.phase() + "|" + trial.kind() + "|" + trial.concurrency() + "|" + trial.repeat(), trial);
    }
    return last.values().stream().filter(trial -> trial.problem() != null).toList();
  }

  static String failure(Trial trial) {
    return trial.phase() + " " + trial.kind().name().toLowerCase(Locale.ROOT) + " " + trial.concurrency() + " #"
        + trial.repeat() + ": " + trial.problem();
  }

  /** How many levels past the peak must have succeeded, none of them faster, to say throughput stopped rising. */
  static final int BEYOND = 2;

  /**
   * Why {@code trials} don't show that throughput stopped rising at {@code peak}; null if they do. The sweep must have
   * {@link #BEYOND} successful levels past it and no failed one, and if trials were repeated, so must one past it.
   * No level swept may beat the peak, wherever it is, and the sweep must agree with the repeated trials. The trials
   * past the peak must have had the host to themselves: one slowed down by other work can't show that more isn't
   * faster.
   */
  @Nullable
  static String noPlateau(Collection<Trial> trials, RawWorkload.Kind kind, int peak) {
    List<Integer> failed =
        incomplete(trials).stream()
            .filter(trial -> trial.kind() == kind && trial.concurrency() > peak)
            .map(Trial::concurrency)
            .distinct()
            .sorted()
            .toList();
    if (!failed.isEmpty()) {
      return "trials past the peak failed, at " + failed;
    }
    TreeMap<Integer, List<Trial>> swept = levels(trials, kind, SWEEP);
    TreeMap<Integer, List<Trial>> confirmed = levels(trials, kind, CONFIRM);
    TreeMap<Integer, List<Trial>> levels = confirmed.isEmpty() ? swept : confirmed;
    int beyond = swept.tailMap(peak, false).size();
    if (beyond < BEYOND) {
      return "only " + beyond + " higher levels were measured, of the " + BEYOND + " needed";
    }
    double highest = median(levels.getOrDefault(peak, List.of()), "committed_tps");
    for (Map.Entry<Integer, List<Trial>> level : swept.entrySet()) {
      double tps = median(level.getValue(), "committed_tps");
      // As much above as the smallest sufficient concurrency may be below
      if (tps * ENOUGH > highest) {
        return text("the sweep measured more, %.0f/s at %d against %.0f/s", tps, level.getKey(), highest);
      }
      List<Trial> again = confirmed.get(level.getKey());
      if (again != null
          && Math.abs(tps - median(again, "committed_tps")) > MAX_SPREAD * median(again, "committed_tps")) {
        return text(
            "the sweep and the repeated trials disagree at %d: %.0f/s and %.0f/s",
            level.getKey(), tps, median(again, "committed_tps"));
      }
    }
    if (!confirmed.isEmpty()
        && confirmed.tailMap(peak, false).values().stream().noneMatch(RawResults::repeatable)) {
      return "no higher level was repeated with consistent results";
    }
    TreeSet<Integer> disturbed = new TreeSet<>();
    for (TreeMap<Integer, List<Trial>> of : List.of(swept, confirmed)) {
      of.tailMap(peak, false)
          .forEach(
              (level, at) -> {
                if (!at.stream().allMatch(RawResults::undisturbed)) {
                  disturbed.add(level);
                }
              });
    }
    return disturbed.isEmpty()
        ? null
        : "unrelated work on the host, or no measurement of it, affected the higher levels " + disturbed;
  }

  /** Idle round trips, in milliseconds, of one connection: medians. */
  record Probe(double plain, double prepared, double afterPrepared, double cached) {
    /**
     * Whether a prepared statement, or the statement after one, takes far longer than its round trips. That's what a
     * delayed TCP acknowledgement looks like: 40 ms on Linux, with the server and the host idle.
     */
    boolean stalls() {
      return prepared > 2 * plain + 15 || afterPrepared > plain + 15;
    }
  }

  /** What may limit throughput at a level: {@code server} if it's the database's own. */
  record Limit(String what, boolean server) {}

  /** The share of the host's CPU above which unrelated work makes it a busy host. */
  static final double BUSY_HOST = 0.2;

  /**
   * Whether {@code trial} has the host's figures, and they're believable. The client and the server always use some
   * CPU: none means the server runs elsewhere, or as another process than was looked at. Missing figures aren't zeros.
   */
  static boolean hostMeasured(Trial trial) {
    for (String column :
        List.of("host_cpus", "host_busy_cores", "server_cores", "client_cores", "busiest_event_loop")) {
      Double value = trial.values().get(column);
      if (value == null || !Double.isFinite(value) || value <= 0) {
        return false;
      }
    }
    // None at all is possible for these, but they must have been looked for
    for (String column : List.of("unrelated_cores", "proxy_cores")) {
      Double value = trial.values().get(column);
      if (value == null || !Double.isFinite(value) || value < 0) {
        return false;
      }
    }
    return true;
  }

  static boolean busyHost(Trial trial) {
    return trial.get("unrelated_cores") > BUSY_HOST * trial.get("host_cpus");
  }

  /** Whether {@code trial} is known to have had the host to itself, or nearly. */
  static boolean undisturbed(Trial trial) {
    return hostMeasured(trial) && !busyHost(trial);
  }

  /**
   * What {@code trials}, at one level, were short of, most telling first: what's outside the server before what's in
   * it, as a client, proxy or host that's full hides the server's own limit. Empty if nothing measured was. Only from
   * what was measured during the trials: the {@link Probe} was taken at another time, so it can't explain a share of
   * their latency.
   */
  static List<Limit> limits(List<Trial> trials) {
    List<Limit> limits = new ArrayList<>();
    double cpus = Math.max(1, median(trials, "host_cpus"));
    double busy = median(trials, "host_busy_cores");
    double loop = median(trials, "busiest_event_loop");
    double proxy = median(trials, "proxy_cores");
    double latency = Math.max(1e-6, median(trials, "mean_ms"));
    double checkout = median(trials, "checkout_mean_ms") / latency;
    // Lost acquisitions have no commit, but count in the mean latency
    double commit = median(trials, "commit_mean_ms") * (1 - median(trials, "rollback_rate")) / latency;
    double seconds = Math.max(1e-3, median(trials, "seconds"));
    double lockWaiting = median(trials, "row_lock_wait_ms") / 1000 / seconds / trials.get(0).concurrency();
    if (loop >= 0.9) {
      limits.add(new Limit(text("the driver: an event loop used %.0f%% of a core", 100 * loop), false));
    }
    if (proxy >= 0.9) {
      limits.add(new Limit(text("the container's port forwarding: it used %.2f cores", proxy), false));
    }
    if (busy / cpus >= 0.9) {
      boolean ownServer = median(trials, "server_cores") >= 0.5 * busy;
      limits.add(
          new Limit(
              text(
                  "the host's CPU: %.1f of %.0f cores busy, %.1f with the server, %.1f with the client, %.1f with"
                      + " unrelated work",
                  busy, cpus, median(trials, "server_cores"), median(trials, "client_cores"),
                  median(trials, "unrelated_cores")),
              ownServer));
    }
    if (checkout >= 0.1) {
      limits.add(new Limit(text("the connection pool: %.0f%% of latency", 100 * checkout), false));
    }
    if (lockWaiting >= 0.25) {
      limits.add(
          new Limit(text("row locks: %.0f%% of the transactions in flight waited for one", 100 * lockWaiting), true));
    }
    if (commit >= 0.4) {
      limits.add(
          new Limit(
              text(
                  "commits: %.0f%% of latency; %.0f flushes/s of %.2f ms, the device %.0f%% busy",
                  100 * commit, median(trials, "disk_flushes_per_s"), median(trials, "disk_flush_ms"),
                  100 * median(trials, "disk_utilization")),
              true));
    }
    return limits;
  }

  /** The conclusion on one workload, as lines of Markdown. */
  static List<String> conclude(Collection<Trial> trials, RawWorkload.Kind kind, Probe probe, String storage) {
    List<String> lines = new ArrayList<>();
    TreeMap<Integer, List<Trial>> confirmed = levels(trials, kind, CONFIRM);
    TreeMap<Integer, List<Trial>> levels = confirmed.isEmpty() ? levels(trials, kind, SWEEP) : confirmed;
    if (levels.isEmpty()) {
      lines.add("- No trial succeeded.");
      return lines;
    }
    int peak = peak(levels);
    int enough = enough(levels);
    List<Trial> best = levels.get(peak);
    lines.add(
        text(
            "- Highest measured: **%.0f committed transactions/s**, %.1f Flow equivalents/s, with %d in flight (%s, %s"
                + " storage).",
            median(best, "committed_tps"), median(best, "flows_per_s"), peak,
            repeatable(best)
                ? "median of " + best.size() + " repeatable trials"
                : best.size() < REPEATS
                    ? best.size() + " trial" + (best.size() == 1 ? "" : "s") + ", not confirmed"
                    : "NOT repeatable: its trials differ too much",
            storage));
    lines.add(
        text(
            "- Smallest concurrency with %.0f%% of it: **%d**, with p99 %.1f ms against %.1f ms at the highest.",
            100 * ENOUGH, enough, median(levels.get(enough), "p99_ms"), median(best, "p99_ms")));
    if (kind != RawWorkload.Kind.INDEPENDENT) {
      lines.add(
          text(
              "- Measured mix there: %.2f lost acquisitions per win, %.0f%% of transactions rolled back.",
              median(best, "losses_per_win"), 100 * median(best, "rollback_rate")));
    }
    // Why this isn't a ceiling of the server's
    List<String> doubts = new ArrayList<>();
    long missing = incomplete(trials).stream().filter(trial -> trial.kind() == kind).count();
    if (missing > 0) {
      doubts.add("incomplete: " + missing + " of its trials failed");
    }
    String noPlateau = noPlateau(trials, kind, peak);
    if (noPlateau != null) {
      doubts.add("no plateau shown: " + noPlateau);
    }
    if (!repeatable(best)) {
      doubts.add("the highest result isn't confirmed by " + REPEATS + " consistent trials");
    }
    // Both the level with enough and the peak: either could have been held back by something else
    List<Trial> judged = new ArrayList<>(levels.get(enough));
    if (peak != enough) {
      judged.addAll(best);
    }
    if (!judged.stream().allMatch(RawResults::hostMeasured)) {
      doubts.add("the host's CPU use, by the server, the client and others, wasn't measured in every trial");
    }
    judged.stream()
        .filter(RawResults::busyHost)
        .max(Comparator.comparingDouble(trial -> trial.get("unrelated_cores")))
        .ifPresent(
            trial ->
                doubts.add(
                    text("the host was busy with unrelated work: up to %.1f of its %.0f cores",
                        trial.get("unrelated_cores"), trial.get("host_cpus"))));
    if (probe.stalls()) {
      doubts.add("prepared statements stalled even without load");
    }
    addLimits(
        lines, doubts, limits(levels.get(enough)), enough,
        noPlateau == null ? "First bottleneck, by the measurements" : "Nearest its limit, without a plateau");
    if (peak != enough) {
      addLimits(lines, doubts, limits(best), peak, "At the highest");
    }
    if (doubts.isEmpty()) {
      lines.add("- This is a ceiling of the server as configured.");
    } else {
      lines.add("- **Not the server's ceiling**, because:");
      doubts.forEach(doubt -> lines.add("  - " + doubt + "."));
    }
    return lines;
  }

  /** What was at its limit at one level, and what that leaves in doubt. */
  private static void addLimits(
      List<String> lines, List<String> doubts, List<Limit> limits, int level, String heading) {
    if (limits.isEmpty()) {
      lines.add("- Bottleneck with " + level + " in flight: **not identified**. Nothing measured was near its limit.");
      doubts.add("no bottleneck was identified with " + level + " in flight");
      return;
    }
    lines.add("- " + heading + ", with " + level + " in flight: **" + limits.get(0).what() + "**.");
    for (Limit limit : limits.subList(1, limits.size())) {
      lines.add("  - Also: " + limit.what() + ".");
    }
    if (!limits.stream().allMatch(Limit::server)) {
      doubts.add("something other than the server was at its limit with " + level + " in flight");
    }
  }

  /** How far a trial's lost acquisitions per win may be from the Flower run's, as a share of the latter. */
  static final double SAME_MIX = 0.1;

  /** Whether each of {@code trials} measured {@code run}'s mix: what was configured isn't always what ran. */
  static boolean sameMix(List<Trial> trials, RawMix.FlowerRun run) {
    return trials.stream()
        .allMatch(trial -> Math.abs(trial.get("losses_per_win") - run.lossesPerWin()) <= SAME_MIX * run.lossesPerWin());
  }

  /** How a Flower run compares with the repeatable raw trials that measured the same transaction mix. */
  static List<String> compare(Collection<Trial> trials, RawMix.FlowerRun run) {
    List<String> lines = new ArrayList<>();
    lines.add(
        text(
            "- `%s`: %d Flows, %d main connections, %.2f lost per win, %.1f committed transactions/s, %.1f Flows/s.",
            run.name(), run.flows(), run.mainConnections(), run.lossesPerWin(), run.committedPerSecond(),
            run.flowsPerSecond()));
    if (run.reportedPrepared() >= 0) {
      long predicted = run.transactions().prepared();
      lines.add(
          text(
              "  - Statements: the mix predicts %d prepared executions, the server counted %d. The other %d (%.1f%%)"
                  + " are its polls, sweeps and heartbeats, which the raw benchmark leaves out.",
              predicted, run.reportedPrepared(), run.reportedPrepared() - predicted,
              100.0 * (run.reportedPrepared() - predicted) / Math.max(1, run.reportedPrepared())));
    }
    for (RawWorkload.Kind kind : List.of(RawWorkload.Kind.MIXED, RawWorkload.Kind.CONTENDED)) {
      String name = kind.name().toLowerCase(Locale.ROOT);
      TreeMap<Integer, List<Trial>> levels = levels(trials, kind, CONFIRM);
      levels.values().removeIf(level -> !repeatable(level));
      if (levels.isEmpty()) {
        lines.add("  - " + name + ": no repeatable raw result to compare with. Run with FLOWER_RAW_BENCHMARK=confirm.");
        continue;
      }
      List<Trial> same = levels.get(run.mainConnections());
      List<String> others = new ArrayList<>();
      levels.forEach(
          (level, at) -> {
            if (!sameMix(at, run)) {
              others.add(text("%d (%.2f)", level, median(at, "losses_per_win")));
            }
          });
      levels.values().removeIf(level -> !sameMix(level, run));
      if (!others.isEmpty()) {
        lines.add(
            "  - " + name + ": not compared, as the lost acquisitions per win they measured differ: "
                + String.join(", ", others) + ".");
      }
      if (levels.isEmpty()) {
        continue;
      }
      int peak = peak(levels);
      double best = median(levels.get(peak), "committed_tps");
      lines.add(
          text("  - %s: Flower committed **%.0f%%** of the highest raw result with its mix, %.0f/s with %d in flight.",
              name, 100 * run.committedPerSecond() / best, best, peak));
      if (same == null) {
        lines.add(text("  - %s: no repeatable raw result at its %d connections.", name, run.mainConnections()));
      } else if (sameMix(same, run)) {
        double at = median(same, "committed_tps");
        lines.add(
            text("  - %s: and **%.0f%%** of the raw %.0f/s at its own %d connections.",
                name, 100 * run.committedPerSecond() / at, at, run.mainConnections()));
      }
    }
    return lines;
  }

  // ---------------- Curves ----------------

  private static final int WIDTH = 460;
  private static final int HEIGHT = 260;
  private static final int LEFT = 56;
  private static final int RIGHT = 16;
  private static final int TOP = 12;
  private static final int BOTTOM = 40;

  /** A page with the sweep's throughput and latency against concurrency, and a table of the same numbers. */
  static String html(Collection<Trial> trials, String subtitle) {
    Map<RawWorkload.Kind, TreeMap<Integer, List<Trial>>> series = new LinkedHashMap<>();
    TreeMap<Integer, Boolean> all = new TreeMap<>();
    for (RawWorkload.Kind kind : RawWorkload.Kind.values()) {
      TreeMap<Integer, List<Trial>> levels = levels(trials, kind, SWEEP);
      series.put(kind, levels);
      levels.keySet().forEach(level -> all.put(level, true));
    }
    StringBuilder html = new StringBuilder(PAGE_START);
    html.append("<h1>Raw database throughput</h1><p class=sub>").append(escape(subtitle)).append("</p>");
    html.append("<p class=legend>");
    for (RawWorkload.Kind kind : RawWorkload.Kind.values()) {
      html.append("<span><i class=s").append(kind.ordinal()).append("></i>").append(label(kind)).append("</span>");
    }
    html.append("</p><div class=charts>");
    if (!all.isEmpty()) {
      List<Integer> levels = List.copyOf(all.keySet());
      html.append(chart("Committed transactions/s", "committed_tps", series, levels));
      html.append(chart("Flow equivalents/s", "flows_per_s", series, levels));
      html.append(chart("Transaction latency p50, ms", "p50_ms", series, levels));
      html.append(chart("Transaction latency p95, ms", "p95_ms", series, levels));
      html.append(chart("Transaction latency p99, ms", "p99_ms", series, levels));
    }
    html.append("</div><h2>The sweep's numbers</h2><table><tr><th>Workload<th>In flight<th>Committed/s<th>Attempted/s")
        .append("<th>Flows/s<th>p50 ms<th>p95 ms<th>p99 ms</tr>");
    series.forEach(
        (kind, levels) ->
            levels.forEach(
                (level, at) -> {
                  html.append("<tr><td>").append(label(kind)).append("<td>").append(level);
                  for (String column :
                      List.of("committed_tps", "attempted_tps", "flows_per_s", "p50_ms", "p95_ms", "p99_ms")) {
                    html.append("<td>").append(text("%.1f", median(at, column)));
                  }
                  html.append("</tr>");
                }));
    return html.append("</table>").append(PAGE_END).toString();
  }

  private static String chart(
      String title,
      String column,
      Map<RawWorkload.Kind, TreeMap<Integer, List<Trial>>> series,
      List<Integer> levels) {
    double highest = 0;
    for (TreeMap<Integer, List<Trial>> of : series.values()) {
      for (List<Trial> at : of.values()) {
        highest = Math.max(highest, median(at, column));
      }
    }
    double step = tickStep(highest);
    double top = Math.max(step, Math.ceil(highest / step) * step);
    int plotBottom = HEIGHT - BOTTOM;
    StringBuilder svg = new StringBuilder();
    svg.append("<figure><figcaption>").append(title).append("</figcaption>");
    svg.append(text("<svg viewBox='0 0 %d %d' role=img aria-label='%s by concurrency'>", WIDTH, HEIGHT, title));
    for (int i = 0; i * step <= top + step / 2; i++) {
      double y = plotBottom - i * step / top * (plotBottom - TOP);
      svg.append(text("<line class=grid x1=%d x2=%d y1=%.1f y2=%.1f />", LEFT, WIDTH - RIGHT, y, y));
      svg.append(text("<text class=tick text-anchor=end x=%d y=%.1f>%s</text>", LEFT - 8, y + 4, number(i * step)));
    }
    double labelled = -100;
    for (int level : levels) {
      double x = x(level, levels);
      // 64 and 72 are too close for both
      if (x - labelled >= 24) {
        svg.append(text("<text class=tick text-anchor=middle x=%.1f y=%d>%d</text>", x, plotBottom + 16, level));
        labelled = x;
      }
    }
    svg.append(
        text("<text class=tick text-anchor=middle x=%d y=%d>transactions in flight, log scale</text>",
            (LEFT + WIDTH - RIGHT) / 2, HEIGHT - 4));
    for (Map.Entry<RawWorkload.Kind, TreeMap<Integer, List<Trial>>> entry : series.entrySet()) {
      StringBuilder points = new StringBuilder();
      StringBuilder dots = new StringBuilder();
      for (Map.Entry<Integer, List<Trial>> at : entry.getValue().entrySet()) {
        double x = x(at.getKey(), levels);
        double y = plotBottom - median(at.getValue(), column) / top * (plotBottom - TOP);
        points.append(text("%.1f,%.1f ", x, y));
        dots.append(text("<circle class=s%d cx=%.1f cy=%.1f r=4 />", entry.getKey().ordinal(), x, y));
      }
      svg.append(text("<polyline class=s%d points='%s'/>", entry.getKey().ordinal(), points)).append(dots);
    }
    // One wide target for each level, reading out every workload
    for (int i = 0; i < levels.size(); i++) {
      double x = x(levels.get(i), levels);
      double from = i == 0 ? LEFT - 12 : (x + x(levels.get(i - 1), levels)) / 2;
      double to = i == levels.size() - 1 ? WIDTH : (x + x(levels.get(i + 1), levels)) / 2;
      StringBuilder tip = new StringBuilder(levels.get(i) + " in flight");
      for (Map.Entry<RawWorkload.Kind, TreeMap<Integer, List<Trial>>> entry : series.entrySet()) {
        List<Trial> at = entry.getValue().get(levels.get(i));
        tip.append('|').append(entry.getKey().ordinal()).append('|')
            .append(at == null ? "failed" : text("%.1f", median(at, column))).append('|').append(label(entry.getKey()));
      }
      svg.append(
          text("<g class=hit tabindex=0 data-tip='%s'><line x1=%.1f x2=%.1f y1=%d y2=%d />"
                  + "<rect x=%.1f y=%d width=%.1f height=%d /></g>",
              tip, x, x, TOP, plotBottom, from, TOP, to - from, plotBottom - TOP));
    }
    return svg.append("</svg></figure>").toString();
  }

  private static double x(int level, List<Integer> levels) {
    double low = Math.log(levels.get(0));
    double high = Math.log(levels.get(levels.size() - 1));
    double at = high == low ? 0.5 : (Math.log(level) - low) / (high - low);
    return LEFT + 8 + at * (WIDTH - RIGHT - LEFT - 16);
  }

  /** 1, 2 or 5 times a power of ten, for about five ticks. */
  static double tickStep(double highest) {
    if (highest <= 0) {
      return 1;
    }
    double power = Math.pow(10, Math.floor(Math.log10(highest / 5)));
    double scaled = highest / 5 / power;
    return power * (scaled <= 1 ? 1 : scaled <= 2 ? 2 : scaled <= 5 ? 5 : 10);
  }

  private static String number(double value) {
    return value == Math.rint(value) ? text("%,.0f", value) : text("%.2f", value).replaceAll("0+$", "");
  }

  private static String label(RawWorkload.Kind kind) {
    switch (kind) {
      case INDEPENDENT:
        return "Independent rows";
      case MIXED:
        return "Wins and owned rows";
      default:
        return "Same rows, contended";
    }
  }

  private static String escape(String text) {
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
  }

  static String text(String format, Object... args) {
    return String.format(Locale.ROOT, format, args);
  }

  private static final String PAGE_START =
      """
      <!DOCTYPE html><html lang=en><meta charset=utf-8><title>Raw database throughput</title>
      <meta name=viewport content='width=device-width'><style>
      :root{color-scheme:light dark;--page:#f9f9f9;--surface:#fff;--ink:#191919;--ink2:#666;--grid:#e7e7e7;
        --axis:#c2c2c2;--s0:#257de0;--s1:#f47230;--s2:#00b894}
      @media(prefers-color-scheme:dark){:root{--page:#0b0b0b;--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;
        --grid:#303030;--axis:#474747;--s0:#338ced;--s1:#e76624;--s2:#00a888}}
      body{font:14px system-ui,sans-serif;background:var(--page);color:var(--ink);margin:24px;max-width:1000px}
      h1{font-size:20px;margin:0}h2{font-size:16px;margin:24px 0 8px}.sub,.legend{color:var(--ink2);margin:8px 0}
      .legend span{margin-right:20px}.legend i{display:inline-block;width:16px;height:2px;margin-right:6px;
        vertical-align:middle}
      i.s0{background:var(--s0)}i.s1{background:var(--s1)}i.s2{background:var(--s2)}
      .charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,400px),1fr));gap:16px}
      figure{margin:0;background:var(--surface);padding:16px;border-radius:8px}figcaption{font-weight:600}
      svg{width:100%;display:block}.grid{stroke:var(--grid)}
      .tick{fill:var(--ink2);font-size:11px;font-variant-numeric:tabular-nums}
      polyline{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
      circle{stroke:var(--surface);stroke-width:2}
      polyline.s0{stroke:var(--s0)}polyline.s1{stroke:var(--s1)}polyline.s2{stroke:var(--s2)}
      circle.s0{fill:var(--s0)}circle.s1{fill:var(--s1)}circle.s2{fill:var(--s2)}
      .hit{outline:none}.hit rect{fill:transparent}.hit line{stroke:var(--axis);opacity:0}
      .hit:hover line,.hit:focus line{opacity:1}
      #tip{position:fixed;display:none;background:var(--surface);border:1px solid var(--axis);border-radius:6px;
        padding:8px 10px;pointer-events:none;color:var(--ink2);font-size:12px}
      #tip b{color:var(--ink);margin-right:6px}#tip i{display:inline-block;width:12px;height:2px;margin-right:6px;
        vertical-align:middle}
      table{border-collapse:collapse;font-variant-numeric:tabular-nums}
      th,td{text-align:right;padding:4px 12px;border-bottom:1px solid var(--grid)}
      th:first-child,td:first-child{text-align:left}th{color:var(--ink2);font-weight:500}
      </style><body>
      """;

  private static final String PAGE_END =
      """
      <div id=tip></div><script>
      const tip=document.getElementById('tip');
      function show(g,x,y){const p=g.dataset.tip.split('|');tip.textContent=p[0];
        for(let i=1;i<p.length;i+=3){const d=document.createElement('div'),k=document.createElement('i'),
          b=document.createElement('b');k.className='s'+p[i];b.textContent=p[i+1];d.append(k,b,p[i+2]);tip.append(d)}
        tip.style.display='block';tip.style.left=Math.min(x+14,innerWidth-tip.offsetWidth-8)+'px';
        tip.style.top=Math.min(y+14,innerHeight-tip.offsetHeight-8)+'px'}
      document.querySelectorAll('.hit').forEach(g=>{g.onpointermove=e=>show(g,e.clientX,e.clientY);
        g.onpointerleave=g.onblur=()=>tip.style.display='none';
        g.onfocus=()=>{const r=g.getBoundingClientRect();show(g,r.x,r.y)}});
      </script></body></html>
      """;
}
