package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.anno.event.Concurrency;
import com.flower.anno.event.EventFunction;
import com.flower.anno.event.EventProfileContainer;
import com.flower.anno.event.EventProfiles;
import com.flower.anno.event.EventType;
import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowId;
import com.flower.conf.Transition;
import com.flower.engine.FlowerId;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import com.flower.persistence.mysql.FlowStoreObserver;
import com.flower.persistence.mysql.FlowWriteConflictException;
import com.flower.persistence.mysql.FlowWriteEvent;
import com.flower.persistence.mysql.HookedWrite;
import com.flower.persistence.mysql.RetryPolicy;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** {@link ClusterFlowCreator} with a pool recording all it's asked: one INSERT, then a notification. */
class ClusterFlowCreatorTest {
  /** What was asked of the pool, its connections, and the notifier, in order. */
  private final List<String> calls = new ArrayList<>();
  private final List<Tuple> arguments = new ArrayList<>();
  /** The INSERT's answer. */
  private Future<Void> answer = Future.succeededFuture();

  @BeforeEach
  void reset() {
    CreatorUnitEvents.FIRED.set(0);
  }

  private ClusterFlowCreator.Builder builder() {
    return ClusterFlowCreator.builder(pool())
        .flowTypes(CreatorUnitFlow.class)
        .retry(RetryPolicy.NONE)
        .notifier(() -> calls.add("notify"));
  }

  private static FlowCreationException failure(CompletableFuture<FlowId> created) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> created.get(30, TimeUnit.SECONDS));
    return assertInstanceOf(FlowCreationException.class, e.getCause());
  }

  /** One statement, no transaction, nothing read, locked, or of the cluster; and no Event or step here. */
  @Test
  void aCreationIsOneInsertThenANotification() throws Exception {
    FlowId flowId = builder().build().create(new CreatorUnitFlow("x")).get(30, TimeUnit.SECONDS);

    assertEquals(4, calls.size(), calls.toString());
    assertEquals("getConnection", calls.get(0));
    assertTrue(calls.get(1).startsWith("INSERT INTO `flower_flow` "), calls.get(1));
    assertTrue(calls.get(1).contains("'SUBMITTED'"), calls.get(1));
    assertEquals(List.of("close", "notify"), calls.subList(2, 4));
    assertEquals(flowId.toString(), arguments.get(0).getString(0));
    assertEquals("ClusterUnit_Creator", arguments.get(0).getString(1));
    assertEquals(null, arguments.get(0).getValue(2));
    assertEquals(0, CreatorUnitEvents.FIRED.get());
  }

  @Test
  void eachFlowGetsAnIdOfItsOwn() throws Exception {
    ClusterFlowCreator creator = builder().build();
    CreatorUnitFlow flow = new CreatorUnitFlow("x");
    FlowId first = creator.create(flow).get(30, TimeUnit.SECONDS);
    FlowId second = creator.create(flow).get(30, TimeUnit.SECONDS);
    assertFalse(first.toString().equals(second.toString()));
  }

  @Test
  void aGivenIdAndDueTimeAreStored() throws Exception {
    FlowerId flowId = new FlowerId();
    Instant due = Instant.parse("2030-01-02T03:04:05.678Z");
    assertSame(flowId, builder().build().create(flowId, new CreatorUnitFlow("x"), due).get(30, TimeUnit.SECONDS));
    assertEquals(flowId.toString(), arguments.get(0).getString(0));
    assertEquals(LocalDateTime.parse("2030-01-02T03:04:05.678"), arguments.get(0).getValue(2));
  }

  /** Neither the caller nor the notifier hears of it before the database has answered. */
  @Test
  void nothingIsReportedBeforeItsStored() throws Exception {
    Promise<Void> inserting = Promise.promise();
    answer = inserting.future();
    CompletableFuture<FlowId> created = builder().build().create(new CreatorUnitFlow("x"));
    assertFalse(created.isDone());
    assertFalse(calls.contains("notify"));
    inserting.complete();
    created.get(30, TimeUnit.SECONDS);
    assertTrue(calls.contains("notify"));
  }

  @Test
  void aStoredIdIsRefusedWithoutANotification() {
    answer = Future.failedFuture(new MySQLException("duplicate", 1062, "23000"));
    FlowerId flowId = new FlowerId();
    FlowCreationException e = failure(builder().build().create(flowId, new CreatorUnitFlow("x"), null));
    assertSame(flowId, e.flowId());
    assertFalse(e.outcomeUnknown());
    assertInstanceOf(FlowWriteConflictException.class, e.getCause());
    assertFalse(calls.contains("notify"));
  }

  @Test
  void anUnansweredInsertsOutcomeIsUnknown() {
    answer = Future.failedFuture(new IOException("connection lost"));
    FlowCreationException e = failure(builder().build().create(new CreatorUnitFlow("x")));
    assertTrue(e.outcomeUnknown());
    assertFalse(calls.contains("notify"));
  }

  @Test
  void aStateThatCantBeSerializedStoresNothing() {
    CreatorUnitFlow flow = new CreatorUnitFlow("x");
    flow.itself = new Object[1];
    flow.itself[0] = flow.itself;
    FlowCreationException e = failure(builder().build().create(flow));
    assertFalse(e.outcomeUnknown());
    assertEquals(List.of(), calls);
  }

  @Test
  void aNotifierThatThrowsChangesNothing() throws Exception {
    AtomicInteger notified = new AtomicInteger();
    ClusterFlowCreator creator =
        builder()
            .notifier(
                () -> {
                  notified.incrementAndGet();
                  throw new AssertionError("notifier");
                })
            .build();
    creator.create(new CreatorUnitFlow("x")).get(30, TimeUnit.SECONDS);
    creator.create(new CreatorUnitFlow("y")).get(30, TimeUnit.SECONDS);
    assertEquals(2, notified.get());
  }

  /** The caller's future completes first: a slow notifier isn't waited for by it. */
  @Test
  void theCallerIsToldBeforeTheNotifier() {
    List<Boolean> doneWhenNotified = new ArrayList<>();
    Promise<Void> inserting = Promise.promise();
    answer = inserting.future();
    List<CompletableFuture<FlowId>> created = new ArrayList<>();
    created.add(
        builder()
            .notifier(() -> doneWhenNotified.add(created.get(0).isDone()))
            .build()
            .create(new CreatorUnitFlow("x")));
    inserting.complete();
    assertEquals(List.of(true), doneWhenNotified);
  }

  @Test
  void onlyItsFlowTypesAreCreated() {
    ClusterFlowCreator creator = builder().build();
    assertThrows(IllegalArgumentException.class, () -> creator.create(new ClusterItFlow(1)));
    assertThrows(
        IllegalArgumentException.class, () -> builder().flowTypes(NotPersistentFlow.class).build());
    assertEquals(List.of(), calls);
  }

  @Test
  void aSubmissionIsReportedOnce() throws Exception {
    List<FlowWriteEvent> writes = new ArrayList<>();
    FlowStoreObserver observer =
        new FlowStoreObserver() {
          @Override
          public void onWrite(FlowWriteEvent event) {
            writes.add(event);
          }
        };
    builder().flowStoreObserver(observer).build().create(new CreatorUnitFlow("x")).get(30, TimeUnit.SECONDS);
    assertEquals(1, writes.size());
    assertEquals(HookedWrite.Kind.SUBMIT, writes.get(0).kind());
  }

  private Pool pool() {
    return fake(
        Pool.class,
        (self, method, args) -> {
          assertEquals("getConnection", method.getName());
          calls.add("getConnection");
          return Future.succeededFuture(connection());
        });
  }

  private SqlConnection connection() {
    return fake(
        SqlConnection.class,
        (self, method, args) -> {
          if (method.getName().equals("close")) {
            calls.add("close");
            return Future.succeededFuture();
          }
          assertEquals("preparedQuery", method.getName());
          calls.add((String) args[0]);
          return fake(
              PreparedQuery.class,
              (query, execute, values) -> {
                arguments.add((Tuple) values[0]);
                return answer;
              });
        });
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}

@FlowType(name = "ClusterUnit_Creator", firstStep = "only")
@EventProfiles(CreatorUnitEvents.class)
@Persistent
class CreatorUnitFlow {
  @State @Persist String name = "";
  /** Given a cycle, it can't be serialized. */
  @State @Persist Object[] itself = new Object[0];

  CreatorUnitFlow() {}

  CreatorUnitFlow(String name) {
    this.name = name;
  }

  @SimpleStepFunction
  static Transition only(@Terminal Transition end) {
    CreatorUnitEvents.FIRED.incrementAndGet();
    return end;
  }
}

@EventProfileContainer(name = "ClusterUnit_CreatorEvents")
class CreatorUnitEvents {
  static final AtomicInteger FIRED = new AtomicInteger();

  public CreatorUnitEvents() {}

  @EventFunction(
      types = {EventType.BEFORE_FLOW, EventType.AFTER_FLOW, EventType.BEFORE_STEP},
      concurrency = Concurrency.SYNCHRONIZED)
  static void fired() {
    FIRED.incrementAndGet();
  }
}
