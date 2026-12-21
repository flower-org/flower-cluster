package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

public class ClusterTablesTest {
  @Test
  void defaults() {
    ClusterTables tables = ClusterTables.DEFAULT;
    assertEquals("cluster_executor_node", tables.executorNode());
    assertEquals("ephemeral_node", tables.ephemra().node());
    assertEquals("flocker_lock", tables.flocker().lock());
    assertEquals("flocker_resource", tables.flocker().resource());
    assertEquals("flower_flow", tables.flows().flow());
  }

  @Test
  void prefixesApplyToEveryTable() {
    ClusterTables tables = ClusterTables.withPrefix("it_");
    assertEquals("it_cluster_executor_node", tables.executorNode());
    assertEquals("it_ephemeral_entity", tables.ephemra().entity());
    assertEquals("it_ephemeral_node", tables.ephemra().node());
    assertEquals("it_flocker_lock", tables.flocker().lock());
    assertEquals("it_flower_flow", tables.flows().flow());
    assertEquals(ClusterTables.withPrefix("it_"), tables);
  }

  @Test
  void renderQuotesNames() {
    ClusterTables tables = ClusterTables.withPrefix("it_");
    assertEquals(
        "`it_cluster_executor_node` `it_ephemeral_node` `it_flocker_lock` `it_flocker_resource` `it_flower_flow`",
        tables.render("{executor_node} {ephemeral_node} {flocker_lock} {flocker_resource} {flow}"));
  }

  @Test
  void createStatementsReferenceTheConfiguredTables() {
    List<String> statements = ClusterTables.withPrefix("it_").createStatements();
    assertEquals(1, statements.size());
    String create = statements.get(0);
    assertTrue(create.startsWith("CREATE TABLE IF NOT EXISTS `it_cluster_executor_node` ("), create);
    assertTrue(create.contains("REFERENCES `it_ephemeral_node` (ephemeral_node_id)"), create);
    assertTrue(create.contains("REFERENCES `it_flocker_lock` (lock_id)"), create);
    assertFalse(create.contains("{"), create);
    assertFalse(create.contains("--"), create);
  }

  @Test
  void invalidExecutorNodeNamesAreRefused() {
    ClusterTables base = ClusterTables.DEFAULT;
    for (String name : List.of("", "a b", "a`b", "a.b.c", "x".repeat(ClusterTables.MAX_TABLE + 1))) {
      assertThrows(
          IllegalArgumentException.class,
          () -> ClusterTables.of(name, base.ephemra(), base.flocker(), base.flows()),
          name);
    }
  }
}
