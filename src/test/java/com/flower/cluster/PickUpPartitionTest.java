package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flower.cluster.PickUpPeers.Position;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The benchmark's partitions of an adaptive page (REL-01, section 10): which candidates come first, as preferred. */
class PickUpPartitionTest {
  private static List<Integer> page(int size) {
    return IntStream.range(0, size).boxed().collect(Collectors.toCollection(ArrayList::new));
  }

  /** Orders a page of {@code size} for the executor at {@code rank} of {@code count}, in due order. */
  private static List<Integer> ordered(PickUpPartition partition, int rank, int count, int size) {
    List<Integer> rows = page(size);
    partition.order(new Position(rank, count), rows, null);
    return rows;
  }

  private static int preferred(PickUpPartition partition, int rank, int count, int size) {
    return partition.order(new Position(rank, count), page(size), null);
  }

  @Test
  void interleavedPrefersEveryCountThPositionFromItsRankAndKeepsTheRestInReadOrder() {
    assertEquals(List.of(0, 3, 6, 1, 2, 4, 5, 7, 8), ordered(PickUpPartition.INTERLEAVED, 0, 3, 9));
    assertEquals(List.of(1, 4, 7, 0, 2, 3, 5, 6, 8), ordered(PickUpPartition.INTERLEAVED, 1, 3, 9));
    assertEquals(List.of(2, 5, 8, 0, 1, 3, 4, 6, 7), ordered(PickUpPartition.INTERLEAVED, 2, 3, 9));
    assertEquals(3, preferred(PickUpPartition.INTERLEAVED, 2, 3, 9));
  }

  @Test
  void contiguousIsAdaptiveV1sSlice() {
    assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8), ordered(PickUpPartition.CONTIGUOUS, 0, 3, 9));
    assertEquals(List.of(3, 4, 5, 0, 1, 2, 6, 7, 8), ordered(PickUpPartition.CONTIGUOUS, 1, 3, 9));
    assertEquals(List.of(6, 7, 8, 0, 1, 2, 3, 4, 5), ordered(PickUpPartition.CONTIGUOUS, 2, 3, 9));
    assertEquals(3, preferred(PickUpPartition.CONTIGUOUS, 1, 3, 9));
  }

  /** Uneven pages: the larger slices go to the low ranks when interleaved, and as v1 has them when contiguous. */
  @Test
  void unevenPagesGiveSlicesThatDifferByAtMostOne() {
    assertEquals(List.of(3, 3, 2, 2), sizes(PickUpPartition.INTERLEAVED, 4, 10));
    assertEquals(List.of(2, 3, 2, 3), sizes(PickUpPartition.CONTIGUOUS, 4, 10));
    assertEquals(List.of(2, 1, 1, 1), sizes(PickUpPartition.INTERLEAVED, 4, 5));
    assertEquals(List.of(1, 1, 1, 2), sizes(PickUpPartition.CONTIGUOUS, 4, 5));
    assertEquals(List.of(1, 3, 5, 7, 9, 0, 2, 4, 6, 8), ordered(PickUpPartition.INTERLEAVED, 1, 2, 10));
  }

  /** Fewer candidates than executors: some prefer none, and have the whole page, as read, for fallback. */
  @Test
  void fewerCandidatesThanExecutorsLeaveSomeWithNonePreferred() {
    assertEquals(List.of(1, 1, 0, 0), sizes(PickUpPartition.INTERLEAVED, 4, 2));
    assertEquals(List.of(0, 1, 0, 1), sizes(PickUpPartition.CONTIGUOUS, 4, 2));
    assertEquals(List.of(1, 0, 0, 0), sizes(PickUpPartition.INTERLEAVED, 4, 1));
    assertEquals(List.of(0, 0, 0, 1), sizes(PickUpPartition.CONTIGUOUS, 4, 1));
    assertEquals(List.of(0, 1), ordered(PickUpPartition.INTERLEAVED, 3, 4, 2));
    assertEquals(List.of(), ordered(PickUpPartition.INTERLEAVED, 0, 4, 0));
    assertEquals(0, preferred(PickUpPartition.INTERLEAVED, 0, 4, 0));
  }

  private static List<Integer> sizes(PickUpPartition partition, int count, int size) {
    return IntStream.range(0, count).mapToObj(rank -> preferred(partition, rank, count, size)).toList();
  }

  /**
   * Every candidate is preferred by exactly one executor and is in every executor's page: preferred or fallback,
   * nothing lost or repeated, shuffled or not.
   */
  @Test
  void eitherPartitionsThePageAndKeepsEveryCandidate() {
    Random random = new Random(23);
    for (PickUpPartition partition : PickUpPartition.values()) {
      for (int size : List.of(0, 1, 2, 3, 5, 9, 17, 100)) {
        for (int count : List.of(1, 2, 3, 4, 6)) {
          List<Integer> preferredByAll = new ArrayList<>();
          for (int rank = 0; rank < count; rank++) {
            for (Random shuffle : new Random[] {null, random}) {
              List<Integer> rows = page(size);
              int preferred = partition.order(new Position(rank, count), rows, shuffle);
              assertEquals(page(size), rows.stream().sorted().toList(), partition + " keeps the page");
              Set<Integer> first = new HashSet<>(rows.subList(0, preferred));
              assertEquals(preferredSet(partition, rank, count, size), first, partition + " " + rank + "/" + count);
              if (shuffle == null) {
                preferredByAll.addAll(first);
                // Unshuffled, both parts stay in the order read
                assertEquals(rows.subList(0, preferred).stream().sorted().toList(), rows.subList(0, preferred));
                assertEquals(
                    rows.subList(preferred, size).stream().sorted().toList(), rows.subList(preferred, size));
              }
            }
          }
          Collections.sort(preferredByAll);
          assertEquals(page(size), preferredByAll, partition + ": each candidate preferred once, " + size + "/" + count);
        }
      }
    }
  }

  private static Set<Integer> preferredSet(PickUpPartition partition, int rank, int count, int size) {
    if (partition == PickUpPartition.INTERLEAVED) {
      return IntStream.range(0, size).filter(at -> at % count == rank).boxed().collect(Collectors.toSet());
    }
    int from = rank * size / count;
    int to = (rank + 1) * size / count;
    return IntStream.range(from, to).boxed().collect(Collectors.toSet());
  }

  /** Positions are taken before shuffling: the same seed gives the same order, and the preferred set as unshuffled. */
  @Test
  void interleavedShufflesThePreferredThenTheRestWithTheSameRandom() {
    List<Integer> rows = page(12);
    int preferred = PickUpPartition.INTERLEAVED.order(new Position(1, 4), rows, new Random(7));
    assertEquals(3, preferred);
    List<Integer> mine = new ArrayList<>(List.of(1, 5, 9));
    List<Integer> rest = new ArrayList<>(List.of(0, 2, 3, 4, 6, 7, 8, 10, 11));
    Random expected = new Random(7);
    Collections.shuffle(mine, expected);
    Collections.shuffle(rest, expected);
    List<Integer> both = new ArrayList<>(mine);
    both.addAll(rest);
    assertEquals(both, rows);
  }

  /** Contiguous is v1's order exactly, the shuffle included: the baseline doesn't change. */
  @Test
  void contiguousOrdersExactlyAsPositionOrderDoes() {
    for (int size : List.of(0, 1, 7, 20, 100)) {
      for (int rank = 0; rank < 4; rank++) {
        List<Integer> v1 = page(size);
        new Position(rank, 4).order(v1, new Random(size + rank));
        List<Integer> contiguous = page(size);
        PickUpPartition.CONTIGUOUS.order(new Position(rank, 4), contiguous, new Random(size + rank));
        assertEquals(v1, contiguous);
      }
    }
  }

  @Test
  void namedAsTheBenchmarkSettingHasIt() {
    assertEquals(PickUpPartition.CONTIGUOUS, PickUpPartition.named("contiguous"));
    assertEquals(PickUpPartition.INTERLEAVED, PickUpPartition.named("interleaved"));
    assertEquals("interleaved", PickUpPartition.INTERLEAVED.settingName());
    assertThrows(IllegalArgumentException.class, () -> PickUpPartition.named("Interleaved"));
    assertThrows(IllegalArgumentException.class, () -> PickUpPartition.named("key"));
  }
}
