package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link FaultProxy} in front of a fake server that acknowledges every command, speaking just enough of the MySQL
 * protocol: no database needed.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class FaultProxyTest {
  /** The faults that cut the connection at COMMIT. */
  private static final List<FaultProxy.Fault> CUTTING =
      List.of(FaultProxy.Fault.DROP_COMMIT, FaultProxy.Fault.LOSE_COMMIT_REPLY);

  private static final int STATEMENT_ID = 7;

  private FakeServer server;
  private FaultProxy proxy;

  @BeforeEach
  void setUp() throws IOException {
    server = new FakeServer();
    proxy = new FaultProxy("127.0.0.1", server.port());
  }

  @AfterEach
  void tearDown() throws IOException {
    proxy.close();
    server.close();
  }

  @Test
  void passesEverythingThroughUnarmed() throws Exception {
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("SELECT 1");
      client.query("COMMIT");
    }
    assertEquals(List.of("Q:BEGIN", "Q:SELECT 1", "Q:COMMIT"), server.commands);
  }

  @Test
  void aDroppedCommitNeverReachesTheServer() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.DROP_COMMIT, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("UPDATE t SET marker = 1");
      client.send(3, "COMMIT");
      assertThrows(EOFException.class, client::reply);
    }
    applied.get(5, TimeUnit.SECONDS);
    assertEquals(List.of("Q:BEGIN", "Q:UPDATE t SET marker = 1"), server.commands);
  }

  @Test
  void aLostCommitReplyReachesTheServerFirst() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.LOSE_COMMIT_REPLY, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("UPDATE t SET marker = 1");
      client.send(3, "COMMIT");
      assertThrows(EOFException.class, client::reply);
    }
    applied.get(5, TimeUnit.SECONDS);
    assertEquals(List.of("Q:BEGIN", "Q:UPDATE t SET marker = 1", "Q:COMMIT"), server.commands);
  }

  /** A COMMIT the server refuses (e.g. Galera's certification, 1213) didn't commit: the fault fails, with it. */
  @Test
  void aRefusedCommitFailsALostReplyFault() throws Exception {
    server.refuseCommits = true;
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.LOSE_COMMIT_REPLY, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("UPDATE t SET marker = 1");
      client.send(3, "COMMIT");
      assertThrows(EOFException.class, client::reply);
    }
    ExecutionException e = assertThrows(ExecutionException.class, () -> applied.get(5, TimeUnit.SECONDS));
    assertTrue(e.getCause().getMessage().contains("error 1213"), e.getCause().getMessage());
    assertTrue(e.getCause().getMessage().contains("Deadlock found"), e.getCause().getMessage());
  }

  /** A held statement doesn't reach the server until it's released; other connections go on meanwhile. */
  @Test
  void aHeldStatementWaitsForItsRelease() throws Exception {
    FaultProxy.Hold hold = proxy.hold("fence");
    try (Client held = new Client(proxy.port());
        Client other = new Client(proxy.port())) {
      held.send(3, "UPDATE r SET fence = fence + 1");
      hold.reached.get(5, TimeUnit.SECONDS);
      other.query("SELECT 1");
      assertFalse(server.commands.contains("Q:UPDATE r SET fence = fence + 1"));
      // Once only: a later statement with the marker passes
      other.query("SELECT fence");

      hold.release();
      assertEquals(0, held.reply()[0]);
    }
    assertTrue(server.commands.contains("Q:UPDATE r SET fence = fence + 1"));
  }

  /** A fault armed several times cuts that many transactions, one after the other; the next one passes. */
  @Test
  void aFaultArmedSeveralTimesCutsEachTransaction() throws Exception {
    for (FaultProxy.Fault fault : CUTTING) {
      server.commands.clear();
      CompletableFuture<Void> applied = proxy.arm(fault, "marker", 3);
      for (int i = 1; i <= 3; i++) {
        assertFalse(applied.isDone(), fault + ": applied after " + (i - 1));
        try (Client client = new Client(proxy.port())) {
          client.query("BEGIN");
          client.query("UPDATE t SET marker = " + i);
          client.send(3, "COMMIT");
          assertThrows(EOFException.class, client::reply);
        }
      }
      applied.get(5, TimeUnit.SECONDS);
      try (Client client = new Client(proxy.port())) {
        client.query("BEGIN");
        client.query("UPDATE t SET marker = 4");
        client.query("COMMIT");
      }
      long commits = server.commands.stream().filter("Q:COMMIT"::equals).count();
      assertEquals(fault == FaultProxy.Fault.DROP_COMMIT ? 1 : 4, commits, fault + ": COMMITs reaching the server");
    }
  }

  /** Down, it cuts every connection and refuses new ones; up again, new ones pass. */
  @Test
  void aDownDatabaseCutsAndRefusesConnections() throws Exception {
    try (Client open = new Client(proxy.port())) {
      open.query("SELECT 1");
      proxy.down();
      assertThrows(
          IOException.class,
          () -> {
            open.send(3, "SELECT 2");
            open.reply();
          });
    }
    try (Client refused = new Client(proxy.port())) {
      assertThrows(
          IOException.class,
          () -> {
            refused.send(3, "SELECT 3");
            refused.reply();
          });
    }
    assertEquals(1, proxy.refused());
    assertFalse(server.commands.contains("Q:SELECT 2"));
    assertFalse(server.commands.contains("Q:SELECT 3"));

    proxy.up();
    try (Client client = new Client(proxy.port())) {
      client.query("SELECT 4");
    }
    assertTrue(server.commands.contains("Q:SELECT 4"));
  }

  /** Down, it spares a connection whose COMMIT is held: forwarded once released, then cut at its next command. */
  @Test
  void aDownDatabaseSparesAHeldCommitUntilItsReply() throws Exception {
    FaultProxy.Hold hold = proxy.holdCommit("marker");
    try (Client held = new Client(proxy.port());
        Client other = new Client(proxy.port())) {
      held.query("BEGIN");
      held.query("UPDATE t SET marker = 1");
      other.query("SELECT 1");
      held.send(3, "COMMIT");
      hold.reached.get(5, TimeUnit.SECONDS);
      proxy.down();
      assertThrows(
          IOException.class,
          () -> {
            other.send(3, "SELECT 2");
            other.reply();
          });

      hold.release();
      assertEquals(0, held.reply()[0], "the COMMIT's reply");
      assertTrue(server.commands.contains("Q:COMMIT"));
      assertThrows(
          IOException.class,
          () -> {
            held.send(3, "SELECT 3");
            held.reply();
          });
    }
    assertFalse(server.commands.contains("Q:SELECT 2"));
    assertFalse(server.commands.contains("Q:SELECT 3"));
  }

  /** The hold set by a fault is in place once the connection is cut: the retry it waits for is held. */
  @Test
  void aFaultHoldsTheRetryOfItsTransaction() throws Exception {
    for (FaultProxy.Fault fault : CUTTING) {
      server.commands.clear();
      FaultProxy.ArmedThenHeld armed = proxy.armThenHold(fault, "marker", "marker");
      try (Client client = new Client(proxy.port())) {
        client.query("BEGIN");
        client.query("UPDATE t SET marker = 1");
        client.send(3, "COMMIT");
        assertThrows(EOFException.class, client::reply);
      }
      armed.applied().get(5, TimeUnit.SECONDS);
      try (Client retry = new Client(proxy.port())) {
        retry.query("BEGIN");
        retry.send(3, "UPDATE t SET marker = 2");
        armed.then().reached.get(5, TimeUnit.SECONDS);
        assertFalse(server.commands.contains("Q:UPDATE t SET marker = 2"), fault + ": held");

        armed.then().release();
        assertEquals(0, retry.reply()[0]);
        retry.query("COMMIT");
      }
      assertTrue(server.commands.contains("Q:UPDATE t SET marker = 2"), fault + ": forwarded once released");
    }
  }

  /** A held COMMIT reaches the server once released, and commits as usual; other connections go on meanwhile. */
  @Test
  void aHeldCommitIsForwardedOnceReleased() throws Exception {
    FaultProxy.Hold hold = proxy.holdCommit("marker");
    try (Client held = new Client(proxy.port());
        Client other = new Client(proxy.port())) {
      held.query("BEGIN");
      held.query("UPDATE t SET marker = 1");
      held.send(3, "COMMIT");
      hold.reached.get(5, TimeUnit.SECONDS);
      other.query("BEGIN");
      other.query("SELECT 1");
      other.query("COMMIT");
      assertEquals(1, server.commands.stream().filter("Q:COMMIT"::equals).count(), "only the other's");

      hold.release();
      assertEquals(0, held.reply()[0]);
    }
    assertEquals(2, server.commands.stream().filter("Q:COMMIT"::equals).count());
  }

  /** A silent rollback sends ROLLBACK for the COMMIT: the client gets OK, and nothing commits. */
  /** A rejected query reaches the server as one it rejects; the others, and the connection, go on. */
  @Test
  void aRejectedQueryIsForwardedAsOneTheServerRejects() throws Exception {
    proxy.reject("ROLLBACK");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("ROLLBACK");
      client.query("SELECT 1");
    }
    assertEquals(List.of("Q:BEGIN", "Q:" + FaultProxy.REJECTS + "ROLLBACK", "Q:SELECT 1"), server.commands);
  }

  @Test
  void aSilentRollbackAnswersTheCommitWithTheRollbacksOk() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.SILENT_ROLLBACK, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("UPDATE t SET marker = 1");
      client.query("COMMIT");
    }
    applied.get(5, TimeUnit.SECONDS);
    assertEquals(List.of("Q:BEGIN", "Q:UPDATE t SET marker = 1", "Q:ROLLBACK"), server.commands);
  }

  /**
   * A hidden rollback follows the marker's statement, before the next command, its reply swallowed: the later
   * statements and the COMMIT reach the server outside any transaction, and the client is told nothing.
   */
  @Test
  void aHiddenRollbackFollowsTheMarkersStatementUnseen() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.query("UPDATE t SET marker = 1");
      client.query("INSERT INTO u VALUES (1)");
      client.query("COMMIT");
    }
    applied.get(5, TimeUnit.SECONDS);
    assertEquals(
        List.of("Q:BEGIN", "Q:UPDATE t SET marker = 1", "Q:ROLLBACK", "Q:INSERT INTO u VALUES (1)", "Q:COMMIT"),
        server.commands);
  }

  /** A prepared statement's hidden rollback follows its execution, not its preparation. */
  @Test
  void aHiddenRollbackFollowsAPreparedStatementsExecution() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "marker");
    try (Client client = new Client(proxy.port())) {
      client.query("BEGIN");
      client.send(0x16, "UPDATE t SET marker = ?");
      assertEquals(STATEMENT_ID, client.reply()[1]);
      client.execute(STATEMENT_ID);
      assertFalse(applied.isDone(), "not before the next command");
      client.query("COMMIT");
    }
    applied.get(5, TimeUnit.SECONDS);
    assertEquals(
        List.of("Q:BEGIN", "P:UPDATE t SET marker = ?", "E:" + STATEMENT_ID, "Q:ROLLBACK", "Q:COMMIT"),
        server.commands);
  }

  /** A statement prepared before the transaction, executed in it: matched by its id. */
  @Test
  void aPreparedStatementIsMatchedWhenExecuted() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.DROP_COMMIT, "marker");
    try (Client client = new Client(proxy.port())) {
      client.send(0x16, "SELECT marker FROM t WHERE id = ?");
      byte[] prepared = client.reply();
      assertEquals(STATEMENT_ID, prepared[1]);
      assertFalse(applied.isDone());
      client.query("BEGIN");
      client.execute(STATEMENT_ID);
      client.send(3, "COMMIT");
      assertThrows(EOFException.class, client::reply);
    }
    applied.get(5, TimeUnit.SECONDS);
  }

  /** Transactions without the marker commit; the arming waits for one with it, on any connection. */
  @Test
  void onlyTheTransactionWithTheMarkerIsCut() throws Exception {
    CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.DROP_COMMIT, "marker");
    try (Client other = new Client(proxy.port());
        Client client = new Client(proxy.port())) {
      // The marker outside a transaction doesn't count
      other.query("SELECT marker");
      other.query("BEGIN");
      other.query("SELECT 1");
      other.query("COMMIT");
      // Nor in one that rolls back, e.g. to be retried: the arming passes on
      other.query("BEGIN");
      other.query("SELECT marker");
      other.query("ROLLBACK");
      assertFalse(applied.isDone());

      client.query("BEGIN");
      client.query("SELECT marker");
      client.send(3, "COMMIT");
      assertThrows(EOFException.class, client::reply);
      applied.get(5, TimeUnit.SECONDS);

      // Applied once: the other connection goes on
      other.query("BEGIN");
      other.query("SELECT marker");
      other.query("COMMIT");
    }
    assertTrue(server.commands.contains("Q:ROLLBACK"));
  }

  @Test
  void textIsForwardedByteForByte() throws Exception {
    try (Client client = new Client(proxy.port())) {
      client.query("SELECT 'é'");
    }
    assertArrayEquals(new String[] {"Q:SELECT 'é'"}, server.commands.toArray(new String[0]));
  }

  /** A client sending command packets, and reading single-packet replies. */
  private static final class Client implements AutoCloseable {
    final Socket socket;
    final InputStream in;
    final OutputStream out;

    Client(int port) throws IOException {
      socket = new Socket(InetAddress.getLoopbackAddress(), port);
      in = socket.getInputStream();
      out = socket.getOutputStream();
    }

    void query(String sql) throws IOException {
      send(3, sql);
      byte[] ok = reply();
      assertEquals(0, ok[0], sql);
    }

    void send(int command, String text) throws IOException {
      byte[] body = text.getBytes(StandardCharsets.UTF_8);
      byte[] payload = new byte[1 + body.length];
      payload[0] = (byte) command;
      System.arraycopy(body, 0, payload, 1, body.length);
      write(out, 0, payload);
    }

    void execute(int statementId) throws IOException {
      // COM_STMT_EXECUTE: id, flags, iteration count
      write(out, 0, new byte[] {0x17, (byte) statementId, 0, 0, 0, 0, 1, 0, 0, 0});
      assertEquals(0, reply()[0]);
    }

    byte[] reply() throws IOException {
      return read(in);
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }

  /** Acknowledges each command with OK, a prepare with a statement id, and records the commands. */
  private static final class FakeServer implements AutoCloseable {
    final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final List<String> commands = new CopyOnWriteArrayList<>();
    /** Whether to refuse COMMITs with error 1213, as Galera's certification does. */
    volatile boolean refuseCommits;

    FakeServer() throws IOException {
      Thread acceptor =
          new Thread(
              () -> {
                while (!listener.isClosed()) {
                  try {
                    Socket socket = listener.accept();
                    Thread serving = new Thread(() -> serve(socket));
                    serving.setDaemon(true);
                    serving.start();
                  } catch (IOException e) {
                    return;
                  }
                }
              });
      acceptor.setDaemon(true);
      acceptor.start();
    }

    int port() {
      return listener.getLocalPort();
    }

    private void serve(Socket socket) {
      try (socket;
          InputStream in = socket.getInputStream();
          OutputStream out = socket.getOutputStream()) {
        while (true) {
          byte[] payload = read(in);
          int command = payload[0] & 0xff;
          if (command == 0x16) {
            commands.add("P:" + new String(payload, 1, payload.length - 1, StandardCharsets.UTF_8));
            // COM_STMT_PREPARE_OK: the id, no columns, no parameters
            write(out, 1, new byte[] {0, STATEMENT_ID, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0});
          } else if (command == 0x17) {
            commands.add("E:" + payload[1]);
            write(out, 1, ok());
          } else {
            String sql = new String(payload, 1, payload.length - 1, StandardCharsets.UTF_8);
            commands.add("Q:" + sql);
            write(out, 1, refuseCommits && sql.equals("COMMIT") ? deadlock() : ok());
          }
        }
      } catch (IOException e) {
        // The proxy cut it, or the test ended
      }
    }

    private static byte[] ok() {
      return new byte[] {0, 0, 0, 2, 0, 0, 0};
    }

    /** ERR 1213, SQL state 40001. */
    private static byte[] deadlock() {
      byte[] message =
          "#40001Deadlock found when trying to get lock; try restarting transaction".getBytes(StandardCharsets.UTF_8);
      byte[] payload = new byte[3 + message.length];
      payload[0] = (byte) 0xff;
      payload[1] = (byte) (1213 & 0xff);
      payload[2] = (byte) (1213 >> 8);
      System.arraycopy(message, 0, payload, 3, message.length);
      return payload;
    }

    @Override
    public void close() throws IOException {
      listener.close();
    }
  }

  private static void write(OutputStream out, int sequence, byte[] payload) throws IOException {
    byte[] packet = new byte[4 + payload.length];
    packet[0] = (byte) payload.length;
    packet[1] = (byte) (payload.length >> 8);
    packet[2] = (byte) (payload.length >> 16);
    packet[3] = (byte) sequence;
    System.arraycopy(payload, 0, packet, 4, payload.length);
    out.write(packet);
    out.flush();
  }

  /** A packet's payload. */
  private static byte[] read(InputStream in) throws IOException {
    byte[] header = in.readNBytes(4);
    if (header.length < 4) {
      throw new EOFException();
    }
    int length = (header[0] & 0xff) | (header[1] & 0xff) << 8 | (header[2] & 0xff) << 16;
    byte[] payload = in.readNBytes(length);
    if (payload.length < length) {
      throw new EOFException();
    }
    return payload;
  }

}
