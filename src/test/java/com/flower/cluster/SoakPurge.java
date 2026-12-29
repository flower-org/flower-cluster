package com.flower.cluster;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * The soak's purge loop (SOAK-01): finished records past retention, in batches by ascending {@code flow_key}, each
 * deleted only if {@code deletable}. Skipped records never hold the purge up: the next batch starts after the batch's
 * last key, not at the first key left, and a run stopped by its deadline leaves the next run to resume there. The scan
 * starts over only once it reaches the end.
 */
final class SoakPurge {
  /** A finished record past retention. */
  record Candidate(long key, String flowId) {}

  /** Up to {@code limit} candidates with keys above {@code afterKey}, in ascending key order. */
  interface Batches {
    List<Candidate> after(long afterKey, int limit) throws Exception;
  }

  interface Deleter {
    long delete(List<Long> keys) throws Exception;
  }

  /** A run's counts, and whether it reached the end. */
  record Result(long deleted, long skipped, int batches, boolean reachedEnd) {}

  /** Where the next batch starts: after this key. Guarded by this. */
  private long afterKey;

  /**
   * Whether a candidate may be deleted: a soak Flow's, its creation not pending ({@link SoakCreations#isPending}), and
   * completed in the ledger. One the ledger hasn't seen complete is first {@code reconcile}d by its record: its final
   * save's event was lost.
   */
  static boolean deletable(
      Candidate candidate, SoakCreations creations, SoakLedger ledger, Consumer<String> reconcile) {
    long id = SoakFlow.idOf(candidate.flowId());
    if (id < 0 || creations.isPending(id)) {
      return false;
    }
    if (!ledger.isCompleted(id)) {
      reconcile.accept(candidate.flowId());
    }
    return ledger.isCompleted(id);
  }

  /**
   * Purges until the scan reaches the end, or {@code clock} passes {@code deadline}: then the next run resumes after
   * the last key read.
   */
  synchronized Result run(
      Batches batches, Predicate<Candidate> deletable, Deleter deleter, int batchSize, LongSupplier clock, long deadline)
      throws Exception {
    long deleted = 0;
    long skipped = 0;
    int n = 0;
    boolean end = false;
    while (clock.getAsLong() < deadline) {
      List<Candidate> batch = batches.after(afterKey, batchSize);
      if (batch.isEmpty()) {
        afterKey = 0;
        end = true;
        break;
      }
      n++;
      List<Long> keys = new ArrayList<>();
      for (Candidate candidate : batch) {
        if (deletable.test(candidate)) {
          keys.add(candidate.key());
        } else {
          skipped++;
        }
        afterKey = Math.max(afterKey, candidate.key());
      }
      if (!keys.isEmpty()) {
        deleted += deleter.delete(keys);
      }
      if (batch.size() < batchSize) {
        // At the end: the next run starts over
        afterKey = 0;
        end = true;
        break;
      }
    }
    return new Result(deleted, skipped, n, end);
  }
}
