package com.flower.cluster;

import com.flocker.mysql.FLockerTables;
import com.flower.ephemra.mysql.MySqlTables;
import com.flower.persistence.mysql.FlowStoreTables;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * The tables flower-cluster works with: its own {@code cluster_executor_node}, and those of the modules it joins,
 * Ephemra's, F-Locker's and flower-persistence-mysql's, which it reads and references.
 *
 * <p>{@link #DEFAULT}: {@code cluster_executor_node}, Ephemra's defaults, F-Locker's tables prefixed {@code
 * flocker_} (its bare defaults {@code lock} / {@code resource} are too generic for a shared database), and {@code
 * flower_flow}. The executor node table's name is validated like the others: {@code [db.]table}, letters, digits,
 * {@code _} and {@code $}, with a table name of at most {@value #MAX_TABLE} characters, as its foreign keys get
 * names generated from it.
 */
public final class ClusterTables {
  public static final String DEFAULT_EXECUTOR_NODE = "cluster_executor_node";
  public static final String DEFAULT_FLOCKER_PREFIX = "flocker_";

  /** The longest executor node table name: 64 characters, less the {@code _ibfk_N} of a foreign key. */
  public static final int MAX_TABLE = 56;

  private static final Pattern PART = Pattern.compile("[A-Za-z0-9_$]{1,64}");
  private static final String SCHEMA_RESOURCE = "cluster-schema.sql";

  // After PART: of() validates with it during class initialization
  public static final ClusterTables DEFAULT =
      of(
          DEFAULT_EXECUTOR_NODE,
          MySqlTables.DEFAULT,
          FLockerTables.withPrefix(DEFAULT_FLOCKER_PREFIX),
          FlowStoreTables.DEFAULT);

  private final String executorNode;
  private final MySqlTables ephemra;
  private final FLockerTables flocker;
  private final FlowStoreTables flows;

  private ClusterTables(String executorNode, MySqlTables ephemra, FLockerTables flocker, FlowStoreTables flows) {
    this.executorNode = executorNode;
    this.ephemra = ephemra;
    this.flocker = flocker;
    this.flows = flows;
  }

  /**
   * The given tables.
   *
   * @throws IllegalArgumentException if {@code executorNode} isn't a valid table name
   */
  public static ClusterTables of(
      String executorNode, MySqlTables ephemra, FLockerTables flocker, FlowStoreTables flows) {
    validate(executorNode);
    return new ClusterTables(
        executorNode,
        Objects.requireNonNull(ephemra, "ephemra"),
        Objects.requireNonNull(flocker, "flocker"),
        Objects.requireNonNull(flows, "flows"));
  }

  /** Every table with {@code prefix} prepended to its default name, e.g. for tests: {@code it_flower_flow}. */
  public static ClusterTables withPrefix(String prefix) {
    return of(
        prefix + DEFAULT_EXECUTOR_NODE,
        MySqlTables.of(
            prefix + MySqlTables.DEFAULT_ENTITY, prefix + MySqlTables.DEFAULT_NODE, prefix + MySqlTables.DEFAULT_MARK),
        FLockerTables.withPrefix(prefix + DEFAULT_FLOCKER_PREFIX),
        FlowStoreTables.withPrefix(prefix + FlowStoreTables.DEFAULT_PREFIX));
  }

  public String executorNode() {
    return executorNode;
  }

  public MySqlTables ephemra() {
    return ephemra;
  }

  public FLockerTables flocker() {
    return flocker;
  }

  public FlowStoreTables flows() {
    return flows;
  }

  /**
   * The {@code CREATE TABLE IF NOT EXISTS} statements for {@code cluster_executor_node}, from {@code
   * com/flower/cluster/cluster-schema.sql}. Create Ephemra's and F-Locker's tables first: its foreign keys reference
   * them. flower-cluster doesn't run them itself.
   */
  public List<String> createStatements() {
    String schema;
    try (InputStream in = ClusterTables.class.getResourceAsStream(SCHEMA_RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException(SCHEMA_RESOURCE + " not found");
      }
      schema = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    StringBuilder noComments = new StringBuilder();
    for (String line : schema.split("\n", -1)) {
      int comment = line.indexOf("--");
      noComments.append(comment >= 0 ? line.substring(0, comment) : line).append('\n');
    }
    List<String> statements = new ArrayList<>();
    for (String statement : noComments.toString().split(";", -1)) {
      if (!statement.isBlank()) {
        statements.add(render(statement).strip());
      }
    }
    return statements;
  }

  /**
   * Replaces {@code {executor_node}}, {@code {ephemeral_node}}, {@code {flocker_lock}}, {@code {flocker_resource}}
   * and {@code {flow}} in {@code template} with quoted names.
   */
  String render(String template) {
    return template
        .replace("{executor_node}", quote(executorNode))
        .replace("{ephemeral_node}", quote(ephemra.node()))
        .replace("{flocker_lock}", quote(flocker.lock()))
        .replace("{flocker_resource}", quote(flocker.resource()))
        .replace("{flow}", quote(flows.flow()));
  }

  static String quote(String name) {
    StringBuilder quoted = new StringBuilder();
    for (String part : name.split("\\.", -1)) {
      if (quoted.length() > 0) {
        quoted.append('.');
      }
      quoted.append('`').append(part).append('`');
    }
    return quoted.toString();
  }

  private static void validate(String name) {
    Objects.requireNonNull(name, "executorNode");
    String[] parts = name.split("\\.", -1);
    boolean valid = parts.length <= 2 && parts[parts.length - 1].length() <= MAX_TABLE;
    for (String part : parts) {
      valid &= PART.matcher(part).matches();
    }
    if (!valid) {
      throw new IllegalArgumentException(
          "invalid executor node table name '" + name + "': expected [db.]table, letters, digits, _ and $, with a"
              + " table name of at most " + MAX_TABLE + " characters");
    }
  }

  @Override
  public boolean equals(Object o) {
    if (!(o instanceof ClusterTables)) {
      return false;
    }
    ClusterTables other = (ClusterTables) o;
    return executorNode.equals(other.executorNode)
        && ephemra.equals(other.ephemra)
        && flocker.equals(other.flocker)
        && flows.equals(other.flows);
  }

  @Override
  public int hashCode() {
    return Objects.hash(executorNode, ephemra, flocker, flows);
  }

  @Override
  public String toString() {
    return "ClusterTables[executorNode=" + executorNode + ", " + ephemra + ", " + flocker + ", " + flows + "]";
  }
}
