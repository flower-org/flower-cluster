package com.flower.cluster;

import com.flocker.mysql.ResourceJoin;
import com.flower.persistence.mysql.FlowStoreTables;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

/**
 * Pick-up's query: a page of the due Flows nobody owns, of the types given, ordered by due time, then {@code
 * flow_key}. A Flow without a due time comes before any other.
 *
 * <p>The table's index holds that order only within one status and FlowType, and Flows without a due time apart from
 * the others. Asked for all of them at once, the database reads and sorts the whole backlog for each page. So each
 * such part is asked for its own first page, which the index gives in order, and the page is the first of those
 * together. How many wait doesn't matter then, but the page size and the number of FlowTypes do, and what a part has to
 * read past: the Flows running now, and index entries of Flows that changed since, until the server purges them, which
 * it can't while an older transaction is open.
 *
 * <p>The Flows' index is named, and their table read first: otherwise a server may choose to walk the primary key, or
 * start from the resources, both of which can read far more. The resources' index is left to the server: naming it was
 * slower on MariaDB, with 200 Flows running.
 *
 * <p>The statement grows with the FlowTypes. Beyond 2,048 characters the driver's prepared statement cache leaves it
 * out by default: see "Connections" in the README.
 */
final class CandidateQuery {
  /** The due time Flows without one are ordered by. A Flow may be due then too, so it's a tie to break by key. */
  static final LocalDateTime NO_DUE_TIME = LocalDateTime.of(1000, 1, 1, 0, 0);

  private static final String NO_DUE_TIME_SQL = "CAST('1000-01-01' AS DATETIME(3))";
  private static final String INDEX = "FORCE INDEX (" + FlowStoreTables.DUE_INDEX + ")";
  private static final String DUE = "f.execute_at <= UTC_TIMESTAMP(3)";

  /** Whether a candidate has a resource: one that was never acquired doesn't. */
  static boolean hasResource(Row candidate) {
    // By position, the fourth in select(): the column's name is F-Locker's
    return candidate.getLong(3) != null;
  }

  /** A statement, and its parameters. */
  record Statement(String sql, Tuple args) {}

  private final List<String> flowTypeNames;
  private final int pageSize;
  private final String first;
  /** After a Flow without a due time, or due at {@link #NO_DUE_TIME}. */
  private final String afterNoDueTime;
  private final String afterDueTime;

  CandidateQuery(ClusterTables tables, List<String> flowTypeNames, int pageSize) {
    this.flowTypeNames = List.copyOf(flowTypeNames);
    this.pageSize = pageSize;
    String noDueTime = "f.execute_at IS NULL";
    String byKey = "f.flow_key";
    String byDue = "f.execute_at, f.flow_key";
    first =
        union(
            tables,
            List.of(
                new Part(NO_DUE_TIME_SQL, noDueTime, byKey),
                new Part("f.execute_at", DUE, byDue)));
    Part sameDue = new Part("f.execute_at", "f.execute_at = ? AND f.flow_key > ? AND " + DUE, byKey);
    Part laterDue = new Part("f.execute_at", "f.execute_at > ? AND " + DUE, byDue);
    afterDueTime = union(tables, List.of(sameDue, laterDue));
    afterNoDueTime =
        union(
            tables,
            List.of(new Part(NO_DUE_TIME_SQL, noDueTime + " AND f.flow_key > ?", byKey), sameDue, laterDue));
  }

  /** Flows the index has in order, within a status and FlowType: their due time, which they are, and that order. */
  private record Part(String due, String where, String order) {}

  private String union(ClusterTables tables, List<Part> parts) {
    ResourceJoin resource = tables.flocker().resourceJoin("r");
    List<String> selects = new ArrayList<>();
    for (int type = 0; type < Math.max(1, flowTypeNames.size()); type++) {
      for (Part part : parts) {
        // Only a Flow that never ran may lack a resource: its first acquisition creates it
        selects.add(select(part, "SUBMITTED", "LEFT JOIN", resource));
        selects.add(select(part, "RUNNING", "STRAIGHT_JOIN", resource));
      }
    }
    return tables.render(String.join(" UNION ALL ", selects) + " ORDER BY due, flow_key LIMIT ?");
  }

  private static String select(Part part, String status, String join, ResourceJoin resource) {
    return "(SELECT f.flow_key, f.flow_id, " + part.due + " AS due, " + resource.resourceId() + " FROM {flow} f "
        + INDEX + " " + join + " " + resource.table() + " ON " + resource.resourceId()
        + " = f.flow_key WHERE f.`status` = '" + status + "' AND f.flow_type_name = ? AND " + part.where + " AND "
        + resource.isUnlocked() + " ORDER BY " + part.order + " LIMIT ?)";
  }

  /** The first page. */
  Statement first() {
    return statement(first, List.of(Tuple::addString, Tuple::addString));
  }

  /** The page after the Flow with this due time, as read, and key. */
  Statement after(LocalDateTime due, long flowKey) {
    List<BiFunction<Tuple, String, Tuple>> parts = new ArrayList<>();
    boolean noDueTime = due.equals(NO_DUE_TIME);
    if (noDueTime) {
      parts.add((args, type) -> args.addString(type).addLong(flowKey));
    }
    parts.add((args, type) -> args.addString(type).addLocalDateTime(due).addLong(flowKey));
    parts.add((args, type) -> args.addString(type).addLocalDateTime(due));
    return statement(noDueTime ? afterNoDueTime : afterDueTime, parts);
  }

  /** Binds each part's parameters, given its FlowType, for both statuses, in {@link #union}'s order. */
  private Statement statement(String sql, List<BiFunction<Tuple, String, Tuple>> parts) {
    Tuple args = Tuple.tuple();
    for (String type : flowTypeNames) {
      for (BiFunction<Tuple, String, Tuple> part : parts) {
        for (int status = 0; status < 2; status++) {
          part.apply(args, type).addInteger(pageSize);
        }
      }
    }
    return new Statement(sql, args.addInteger(pageSize));
  }
}
