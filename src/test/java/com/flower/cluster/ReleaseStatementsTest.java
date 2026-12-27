package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.cluster.ScriptedDatabase.Answer;
import com.flower.engine.FlowerId;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.persistence.FlowSubmission;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * FIX-07 without a database: a release through the real executor, engine, persistence, store and guard, the answers
 * scripted. The Flow picked up can't be reconstructed, so it's released at once. What a release costs, what it
 * writes, and what the executor makes of its answers.
 */
class ReleaseStatementsTest {
  private static final String CANDIDATES = " AS due, ";
  private static final String FLOW_ROW = "SELECT flow_id,";
  private static final String RELEASE = "UPDATE `flocker_resource` SET lock_id = NULL,";
  private static final long FLOW_KEY = 5;
  private static final long GENERATION = 1;

  private final String flowId = new FlowerId().toString();
  private final RecordingClusterObserver observed = new RecordingClusterObserver();
  private final RecordingObserver transactions = new RecordingObserver();
  private final List<ClusterExecutor> executors = new ArrayList<>();
  /** The release's answers, one per attempt; then it updates its row. */
  private final List<Answer> releaseAnswers = new ArrayList<>();
  private final AtomicInteger releases = new AtomicInteger();
  @Nullable private ScriptedDatabase database;

  @AfterEach
  void shutDown() throws Exception {
    for (ClusterExecutor executor : executors) {
      executor.shutdown().get(30, TimeUnit.SECONDS);
    }
  }

  private Answer answer(String sql) {
    if (sql.contains(CANDIDATES)) {
      return Answer.row(
          "flow_key", FLOW_KEY, "flow_id", flowId, "due", LocalDateTime.of(2026, 1, 1, 0, 0), "resource_id", null);
    }
    if (sql.startsWith(FLOW_ROW)) {
      // A FlowType no executor knows: acquired, then released, as its resume fails
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("flow_id", flowId);
      row.put("flow_type_name", "ReleaseTest_NoSuchType");
      row.put("status", "SUBMITTED");
      row.put("version", 1L);
      row.put("at", null);
      row.put("execute_at", null);
      row.put(
          "checkpoint",
          Buffer.buffer(FlowSubmission.of(new FlowerId(), new ClusterItEndingFlow(1, 0), null).initialState()));
      row.put("failure", null);
      return new Answer(List.of(row), 0, null);
    }
    if (sql.startsWith(RELEASE)) {
      int attempt = releases.getAndIncrement();
      return attempt < releaseAnswers.size() ? releaseAnswers.get(attempt) : Answer.updated(1);
    }
    return Answer.updated(1);
  }

  /** Picks the Flow up and waits for its release to be reported. */
  private ClusterObserver.Release release() throws Exception {
    database = new ScriptedDatabase(this::answer);
    ClusterExecutor executor =
        observed
            .observing(ClusterExecutor.builder(database.pool(), "unit"))
            .transactionObserver(transactions)
            .flowTypes(ClusterItEndingFlow.class)
            .onUnresumable((stored, e) -> {})
            .releaseAttempts(3)
            .drainTimeout(Duration.ofSeconds(5))
            .build();
    executors.add(executor);
    executor.engine().initialize();
    executor.pickUp(() -> new ClusterExecutor.Node("node", 7));
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (observed.of(ClusterObserver.Release.class).isEmpty()) {
      assertTrue(System.nanoTime() < deadline, "no release reported: " + database().statements);
      Thread.sleep(10);
    }
    List<ClusterObserver.Release> reported = observed.of(ClusterObserver.Release.class);
    assertEquals(1, reported.size(), reported.toString());
    return reported.get(0);
  }

  private ScriptedDatabase database() {
    return Objects.requireNonNull(database);
  }

  /** The release attempts' statements, after the acquisition's COMMIT: the guard's, and the release's. */
  private List<String> releaseStatements() {
    List<String> statements = List.copyOf(database().statements);
    int acquired = statements.indexOf("COMMIT");
    return statements.subList(acquired + 1, statements.size()).stream()
        .filter(
            sql ->
                !sql.startsWith("SET ")
                    && !sql.startsWith("SAVEPOINT")
                    && !sql.startsWith("RELEASE SAVEPOINT")
                    && !sql.startsWith("ROLLBACK TO"))
        .map(sql -> sql.startsWith(RELEASE) ? "RELEASE" : sql)
        .toList();
  }

  /** The parameters of the {@code occurrence}th release statement. */
  private Tuple parametersOfRelease(int occurrence) {
    int seen = 0;
    int prepared = 0;
    for (String sql : database().statements) {
      boolean isPrepared =
          !sql.startsWith("SET ") && !sql.startsWith("SAVEPOINT") && !sql.startsWith("RELEASE SAVEPOINT")
              && !sql.startsWith("ROLLBACK TO") && !sql.equals("COMMIT") && !sql.equals("ROLLBACK")
              && !sql.equals("BEGIN");
      if (sql.startsWith(RELEASE) && seen++ == occurrence) {
        return database().parameters.get(prepared);
      }
      if (isPrepared) {
        prepared++;
      }
    }
    throw new AssertionError("release #" + occurrence + " not sent: " + database().statements);
  }

  private List<TransactionEvent.Outcome> releaseTransactions() {
    return transactions.events().stream()
        .filter(event -> event.operation().equals(ClusterExecutor.OP_RELEASE))
        .map(TransactionEvent::outcome)
        .toList();
  }

  /** One statement, with the token's resource, lock and generation; then the COMMIT. */
  @Test
  void aReleaseIsOneConditionalUpdate() throws Exception {
    ClusterObserver.Release release = release();
    assertEquals(ClusterObserver.Release.Outcome.RELEASED, release.outcome());
    assertEquals(1, release.attempts());
    // Later pick-up rounds may try the Flow again
    assertEquals(List.of("BEGIN", "RELEASE", "COMMIT"), releaseStatements().subList(0, 3));
    String sql = database().statements.stream().filter(s -> s.startsWith(RELEASE)).findFirst().orElseThrow();
    assertEquals(
        "UPDATE `flocker_resource` SET lock_id = NULL, ownership_generation = ownership_generation + 1"
            + " WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?",
        sql);
    Tuple parameters = parametersOfRelease(0);
    assertEquals(FLOW_KEY, parameters.getLong(0));
    assertEquals(7L, parameters.getLong(1));
    assertEquals(GENERATION, parameters.getLong(2));
    // Committed, also when it wrote nothing: no fence's refusal rolls it back
    assertEquals(TransactionEvent.Outcome.COMMITTED, releaseTransactions().get(0));
  }

  /**
   * Its token no longer holding the resource, it writes nothing: nothing to release, and not retried. The
   * transaction commits, empty, where the fence's refusal used to roll it back.
   */
  @Test
  void aStaleReleaseCommitsEmptyAndHasNothingToRelease() throws Exception {
    releaseAnswers.add(Answer.updated(0));
    ClusterObserver.Release release = release();
    assertEquals(ClusterObserver.Release.Outcome.NOTHING_TO_RELEASE, release.outcome());
    assertEquals(1, release.attempts());
    assertNull(release.failure());
    assertEquals(List.of("BEGIN", "RELEASE", "COMMIT"), releaseStatements().subList(0, 3));
    // Committed, also when it wrote nothing: no fence's refusal rolls it back
    assertEquals(TransactionEvent.Outcome.COMMITTED, releaseTransactions().get(0));
  }

  /** A conflict rolls the attempt back, and it's retried with the same token, which then releases. */
  @Test
  void aConflictIsRetriedWithTheSameToken() throws Exception {
    releaseAnswers.add(Answer.failed(new MySQLException("Deadlock found", 1213, "40001")));
    ClusterObserver.Release release = release();
    assertEquals(ClusterObserver.Release.Outcome.RELEASED, release.outcome());
    assertEquals(2, release.attempts());
    assertEquals(Map.of(ClusterObserver.RetryReason.DEADLOCK_OR_CERTIFICATION, 1), release.retries());
    // The guard's ROLLBACK on the failure, then the transaction's
    assertEquals(
        List.of("BEGIN", "RELEASE", "ROLLBACK", "ROLLBACK", "BEGIN", "RELEASE", "COMMIT"),
        releaseStatements().subList(0, 7));
    assertEquals(parametersOfRelease(0).deepToString(), parametersOfRelease(1).deepToString(), "the same token");
    assertEquals(
        List.of(TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.Outcome.COMMITTED),
        releaseTransactions().subList(0, 2));
  }

  /**
   * Only a false result means nothing to release: a failure, even one the release used to read as stale ownership
   * before FIX-07, such as a {@link NoSuchElementException}, is retried.
   */
  @Test
  void anUnexpectedFailureIsRetriedNotTakenForNothingToRelease() throws Exception {
    releaseAnswers.add(Answer.failed(new NoSuchElementException("injected")));
    ClusterObserver.Release release = release();
    assertEquals(ClusterObserver.Release.Outcome.RELEASED, release.outcome());
    assertEquals(2, release.attempts());
    assertEquals(Map.of(ClusterObserver.RetryReason.FAILED, 1), release.retries());
    assertEquals(
        List.of(TransactionEvent.Outcome.ROLLED_BACK, TransactionEvent.Outcome.COMMITTED),
        releaseTransactions().subList(0, 2));
  }
}
