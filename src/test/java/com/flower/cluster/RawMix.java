package com.flower.cluster;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * The transactions a Flow of {@link ClusterBenchmarkIT} costs once it's due, and the statements they send: one
 * acquisition, two intermediate saves, one final save that deletes the Flow's resource, and the acquisitions other
 * executors lose. {@link RawDatabaseBenchmarkIT} generates this mix, and checks the server's counters against it.
 */
final class RawMix {
  private RawMix() {}

  /**
   * Losing acquisitions per winning one: the median of three 2,000-Flow runs, 20 connections an executor, on 25
   * December 2026: 4,641 / 2,000, with a pick-up page's candidates tried in random order, the executor's default. In due order
   * it was 4,176 / 2,000, or 2.09.
   */
  static final double DEFAULT_LOSSES_PER_WIN = 2.32;

  /** Transactions by kind: committed ones, and lost acquisitions, which roll back. */
  record Transactions(long won, long lost, long updates, long finals) {
    long committed() {
      return won + updates + finals;
    }

    long attempted() {
      return committed() + lost;
    }

    /** Prepared executions: a lost acquisition stops after the lock's row and the conditional UPDATE. */
    long prepared() {
      return 3 * won + 2 * lost + 3 * updates + 7 * finals;
    }

    /** {@code SAVEPOINT}s: the guard's in each transaction, and the store hook's in each save. */
    long savepoints() {
      return attempted() + updates + finals;
    }

    /** {@code ROLLBACK}s: the guard sends a second, confirming the first. */
    long rollbacks() {
      return 2 * lost;
    }

    /**
     * Replies waited for one after the other. Without a statement cache a prepared statement takes two, its prepare's
     * and its execution's; its close has no reply. Each transaction also sets autocommit twice, begins, and sets the
     * guard's savepoint, then releases it and commits, or rolls back twice; a save has the hook's savepoint too.
     */
    long roundTrips() {
      return 2 * prepared() + 6 * attempted() + 2 * (updates + finals);
    }
  }

  /** {@code flows} complete Flows, with {@code lost} lost acquisitions among them. */
  static Transactions of(long flows, long lost) {
    return new Transactions(flows, lost, 2 * flows, flows);
  }

  /**
   * How many acquisitions of the Flow {@code index}, from 0, are lost, so that the first n Flows have {@code n *
   * perWin} together, rounded down: a fixed ratio, without randomness.
   */
  static int losses(long index, double perWin) {
    return (int) ((long) Math.floor((index + 1) * perWin) - (long) Math.floor(index * perWin));
  }

  /** What a {@link ClusterBenchmarkIT} report says, as far as it's compared. */
  record FlowerRun(
      String name, int flows, int mainConnections, double seconds, Transactions transactions, long reportedPrepared) {
    double committedPerSecond() {
      return transactions.committed() / seconds;
    }

    double flowsPerSecond() {
      return flows / seconds;
    }

    double lossesPerWin() {
      return transactions.won() == 0 ? 0 : (double) transactions.lost() / transactions.won();
    }
  }

  private static final Pattern FLOWS =
      Pattern.compile("(?m)^flows (\\d+), executors (\\d+), .*connections (\\d+) each");
  private static final Pattern HEARTBEATS = Pattern.compile("(?m)^heartbeats: a pool of their own, (\\d+) of");
  private static final Pattern WINDOW = Pattern.compile("(?m)^window, .*: ([0-9.]+) s$");
  private static final Pattern CHECKPOINTS = Pattern.compile("(?m)^committed checkpoints: .*\\((\\d+)\\)");
  private static final Pattern ACQUISITIONS = Pattern.compile("(?m)^successful acquisitions: .*\\((\\d+)\\)");
  /** The observers' totals; the executors' own have "observed:" before them. */
  private static final Pattern OUTCOMES = Pattern.compile("(?m)^ +acquisition\\|(\\w+): (\\d+)");
  private static final Pattern PREPARED =
      Pattern.compile("(?m)^ +prepared executions, server-wide: .*\\((\\d+)\\)");

  /** Reads {@code report}; null if it isn't a report with observers, or doesn't have what's compared. */
  @Nullable
  static FlowerRun parse(String name, String report) {
    Matcher flows = FLOWS.matcher(report);
    Matcher window = WINDOW.matcher(report);
    Matcher checkpoints = CHECKPOINTS.matcher(report);
    Matcher acquisitions = ACQUISITIONS.matcher(report);
    Matcher outcomes = OUTCOMES.matcher(report);
    if (!flows.find() || !window.find() || !checkpoints.find() || !acquisitions.find()) {
      return null;
    }
    boolean observed = false;
    long lost = 0;
    while (outcomes.find()) {
      observed = true;
      if (!outcomes.group(1).equals("ACQUIRED")) {
        lost += Long.parseLong(outcomes.group(2));
      }
    }
    if (!observed) {
      return null;
    }
    int flowCount = Integer.parseInt(flows.group(1));
    Matcher heartbeats = HEARTBEATS.matcher(report);
    int reserved = heartbeats.find() ? Integer.parseInt(heartbeats.group(1)) : 0;
    Matcher prepared = PREPARED.matcher(report);
    long finals = flowCount;
    return new FlowerRun(
        name,
        flowCount,
        Integer.parseInt(flows.group(2)) * (Integer.parseInt(flows.group(3)) - reserved),
        Double.parseDouble(window.group(1)),
        new Transactions(
            Long.parseLong(acquisitions.group(1)), lost, Long.parseLong(checkpoints.group(1)) - finals, finals),
        prepared.find() ? Long.parseLong(prepared.group(1)) : -1);
  }

  /** Every table the benchmark creates starts with this. */
  static final String TABLE_PREFIX = "raw_bench_";
  /** The table that says a schema's {@link #TABLE_PREFIX} tables are the benchmark's own. */
  static final String MARKER = TABLE_PREFIX + "marker";

  /**
   * Why the benchmark must not use the schema {@code database}, which holds {@code tables}; null if it may. It drops
   * its tables, so it only takes a schema that's empty, or one it marked as its own that has nothing else in it.
   */
  @Nullable
  static String refusal(String database, String applicationDatabase, List<String> tables) {
    if (!database.matches("[A-Za-z0-9_]{1,64}")) {
      return "not a plain schema name: " + database;
    }
    if (database.equalsIgnoreCase(applicationDatabase)) {
      return database + " is FLOWER_MYSQL_DATABASE, the other tests' schema: give the raw benchmark its own";
    }
    List<String> foreign = new ArrayList<>();
    boolean marked = false;
    for (String table : tables) {
      marked |= table.equalsIgnoreCase(MARKER);
      if (!table.toLowerCase(Locale.ROOT).startsWith(TABLE_PREFIX)) {
        foreign.add(table);
      }
    }
    if (!foreign.isEmpty()) {
      return database + " has tables that aren't the raw benchmark's: " + foreign;
    }
    return tables.isEmpty() || marked
        ? null
        : database + " has " + tables + " without " + MARKER + ": the raw benchmark didn't create them";
  }
}
