package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.sqlclient.SqlConnectOptions;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The query's parts and parameters; what it returns, and reads, is {@link ClusterExecutorIT}'s. */
class CandidateQueryTest {
  private static final LocalDateTime DUE = LocalDateTime.of(2026, 1, 1, 0, 0);

  private final CandidateQuery query = new CandidateQuery(ClusterTables.DEFAULT, List.of("A", "B"), 20);

  @Test
  void theFirstPageAsksEachStatusTypeAndKindOfDueTime() {
    CandidateQuery.Statement first = query.first();
    assertEquals(
        List.of("A", 20, "A", 20, "A", 20, "A", 20, "B", 20, "B", 20, "B", 20, "B", 20, 20), values(first.args()));
    assertParts(8, first);
  }

  @Test
  void aPageAfterADueTimeLeavesOutFlowsWithoutOne() {
    CandidateQuery.Statement next = query.after(DUE, 7);
    assertEquals(
        List.of(
            "A", DUE, 7L, 20, "A", DUE, 7L, 20, "A", DUE, 20, "A", DUE, 20,
            "B", DUE, 7L, 20, "B", DUE, 7L, 20, "B", DUE, 20, "B", DUE, 20, 20),
        values(next.args()));
    assertParts(8, next);
    assertTrue(!next.sql().contains("IS NULL AND f.flow_key"), next.sql());
  }

  /** Flows due at the time that stands for none are ordered by key among those without one. */
  @Test
  void aPageAfterAFlowWithoutADueTimeGoesOnWithBoth() {
    LocalDateTime none = CandidateQuery.NO_DUE_TIME;
    CandidateQuery.Statement next = new CandidateQuery(ClusterTables.DEFAULT, List.of("A"), 20).after(none, 7);
    assertEquals(
        List.of("A", 7L, 20, "A", 7L, 20, "A", none, 7L, 20, "A", none, 7L, 20, "A", none, 20, "A", none, 20, 20),
        values(next.args()));
    assertParts(6, next);
  }

  /** Longer ones aren't cached by the driver by default: with one FlowType, the usual pages are. */
  @Test
  void theUsualPagesOfOneFlowTypeFitTheDriversCache() {
    CandidateQuery one = new CandidateQuery(ClusterTables.DEFAULT, List.of("A"), 20);
    for (CandidateQuery.Statement page : List.of(one.first(), one.after(DUE, 7))) {
      assertTrue(
          page.sql().length() < SqlConnectOptions.DEFAULT_PREPARED_STATEMENT_CACHE_SQL_LIMIT,
          page.sql().length() + ": " + page.sql());
    }
  }

  /** Each part with its own order and limit, and as many parameters as the statement has places. */
  private static void assertParts(int parts, CandidateQuery.Statement statement) {
    String sql = statement.sql();
    assertEquals(parts, sql.split(" UNION ALL ", -1).length, sql);
    assertEquals(parts, sql.split("FORCE INDEX", -1).length - 1, sql);
    assertEquals(statement.args().size(), sql.chars().filter(c -> c == '?').count(), sql);
    assertTrue(sql.endsWith(") ORDER BY due, flow_key LIMIT ?"), sql);
  }

  private static List<Object> values(Tuple args) {
    List<Object> values = new ArrayList<>();
    for (int i = 0; i < args.size(); i++) {
      values.add(args.getValue(i));
    }
    return values;
  }
}
