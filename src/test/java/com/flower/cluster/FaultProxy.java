package com.flower.cluster;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

/**
 * A TCP proxy in front of a MySQL server, for tests, that can lose a transaction's commit acknowledgement: the
 * client's {@code COMMIT} finds its connection closed, so it can't tell whether the transaction committed.
 *
 * <p>Armed with a {@link Fault} and a marker, it picks the next transaction on any of its connections that sends a
 * statement containing the marker (as a query, or a statement prepared or executed), and when that transaction
 * sends {@code COMMIT}. A transaction that rolls back instead, or whose connection closes, hands the arming on to the
 * next one with the marker. On {@code COMMIT}:
 *
 * <ul>
 *   <li>{@link Fault#DROP_COMMIT}: closes both sides without forwarding it, so the server rolls back;
 *   <li>{@link Fault#LOSE_COMMIT_REPLY}: forwards it, waits for the server's reply, and closes both sides without
 *       forwarding it. The reply must be OK, so the commit has happened: an error (e.g. a Galera certification
 *       failure, 1213) fails the arming's future with it, as the test wouldn't be testing what it means to.
 *   <li>{@link Fault#SILENT_ROLLBACK}: sends {@code ROLLBACK} in its place, and passes the server's OK back.
 * </ul>
 *
 * <p>{@link Fault#HIDDEN_ROLLBACK} applies earlier: right after the statement with the marker has run.
 *
 * <p>It can also {@link #hold} a statement: the first one containing a marker, on any connection, is held before
 * it's forwarded, until the test releases it. E.g. to keep a recovery's release from reaching the database while
 * the test checks what happens meanwhile. Or {@link #holdCommit} a transaction's COMMIT, picked like a fault's.
 *
 * <p>And it can take the database {@link #down}: every connection is cut, and new ones are closed as soon as
 * they're accepted, until it's back {@link #up}.
 *
 * <p>It reads the MySQL protocol's packets without TLS or compression, Vert.x's defaults: commands are the packets
 * with sequence number 0. Each arming applies once. Everything else passes through unchanged.
 */
final class FaultProxy implements AutoCloseable {
  enum Fault {
    /** The commit never reaches the server: it rolls back the transaction when the connection closes. */
    DROP_COMMIT,
    /** The server commits; its reply is lost. */
    LOSE_COMMIT_REPLY,
    /**
     * The server rolls the transaction back instead, and the client gets the rollback's OK: a COMMIT that succeeds
     * without committing anything.
     */
    SILENT_ROLLBACK,
    /**
     * Once the statement with the marker has run, before the client's next command, the proxy rolls the transaction
     * back, and swallows the server's reply: the client isn't told. Its later statements run outside any
     * transaction, each committing on its own, and its COMMIT succeeds with nothing left to commit. As on Galera,
     * when a conflict rolls a transaction back and the error goes to a prepared statement's close, which has no
     * reply.
     */
    HIDDEN_ROLLBACK
  }

  private static final int COM_QUERY = 0x03;
  private static final int COM_STMT_PREPARE = 0x16;
  private static final int COM_STMT_EXECUTE = 0x17;
  private static final int COM_STMT_CLOSE = 0x19;

  /** A COM_QUERY's payload: {@code ROLLBACK}. */
  private static final byte[] ROLLBACK = query("ROLLBACK");
  /** What a {@link #reject}ed query is forwarded as, followed by it. */
  static final String REJECTS = "FAULTPROXY REJECTS ";

  /**
   * An arming, waiting for its transaction: a fault, whose {@code applied} completes once it has cut the
   * connection, or a hold of the transaction's COMMIT.
   */
  private static final class Armed {
    @Nullable final Fault fault;
    @Nullable final Hold commitHold;
    /** Set as the fault is applied, before the cut: see {@link #armThenHold}. */
    @Nullable final Hold then;
    final String marker;
    /** Applications left, this one included: see {@link #arm(Fault, String, int)}. */
    final int remaining;
    final CompletableFuture<Void> applied;

    Armed(@Nullable Fault fault, @Nullable Hold commitHold, @Nullable Hold then, String marker) {
      this(fault, commitHold, then, marker, 1, new CompletableFuture<>());
    }

    private Armed(
        @Nullable Fault fault,
        @Nullable Hold commitHold,
        @Nullable Hold then,
        String marker,
        int remaining,
        CompletableFuture<Void> applied) {
      this.fault = fault;
      this.commitHold = commitHold;
      this.then = then;
      this.marker = marker;
      this.remaining = remaining;
      this.applied = applied;
    }

    /** The same fault, for its next transaction. */
    Armed next() {
      return new Armed(fault, null, null, marker, remaining - 1, applied);
    }
  }

  /** A fault armed by {@link #armThenHold}, and the hold set as it's applied. */
  record ArmedThenHeld(CompletableFuture<Void> applied, Hold then) {}

  private final String targetHost;
  private final int targetPort;
  private final ServerSocket listener;
  private final AtomicReference<Armed> armed = new AtomicReference<>();
  private final AtomicReference<Hold> holding = new AtomicReference<>();
  private final Set<Hold> holds = ConcurrentHashMap.newKeySet();
  private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
  private final Set<Link> links = ConcurrentHashMap.newKeySet();
  private final AtomicInteger linkIds = new AtomicInteger();
  private final Set<String> rejected = ConcurrentHashMap.newKeySet();
  /** Every command forwarded, as "connection command": e.g. "3 Q:BEGIN", "3 E:UPDATE ...", "3 C". */
  private final List<String> forwarded = new CopyOnWriteArrayList<>();
  private volatile boolean down;
  private final AtomicInteger refused = new AtomicInteger();

  FaultProxy(String targetHost, int targetPort) throws IOException {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread acceptor = new Thread(this::accept, "fault-proxy-accept");
    acceptor.setDaemon(true);
    acceptor.start();
  }

  /** The local port to connect to, on the loopback address. */
  int port() {
    return listener.getLocalPort();
  }

  /**
   * Arms {@code fault} for the next transaction sending {@code marker}.
   *
   * @return completes once the fault has been applied: the connection is cut
   * @throws IllegalStateException if it's armed already
   */
  CompletableFuture<Void> arm(Fault fault, String marker) {
    return arm(fault, marker, 1);
  }

  /**
   * Arms {@code fault} for each of the next {@code times} transactions sending {@code marker}: each application
   * arms the next, before its cut, so the cut transaction's retry is the next one cut. A lost reply's fault stops
   * if its COMMIT didn't succeed, and fails as {@link #arm} does.
   *
   * @return completes once the fault has been applied {@code times} times
   * @throws IllegalStateException if it's armed already
   */
  CompletableFuture<Void> arm(Fault fault, String marker, int times) {
    if (times < 1) {
      throw new IllegalArgumentException("times must be positive: " + times);
    }
    Armed arming = new Armed(fault, null, null, marker, times, new CompletableFuture<>());
    if (!armed.compareAndSet(null, arming)) {
      throw new IllegalStateException("Already armed");
    }
    return arming.applied;
  }

  /**
   * {@link #arm}s {@code fault}, and as it's applied, before the connection is cut, holds the next statement
   * containing {@code holdMarker}, as {@link #hold} does: e.g. the cut transaction's retry, which can't start before
   * the client sees the cut, so it's always held. If a hold is set already by then, the fault is still applied, but
   * {@code applied} fails.
   *
   * @throws IllegalStateException if it's armed already
   */
  ArmedThenHeld armThenHold(Fault fault, String marker, String holdMarker) {
    Hold then = new Hold(holdMarker);
    Armed arming = new Armed(fault, null, then, marker);
    if (!armed.compareAndSet(null, arming)) {
      throw new IllegalStateException("Already armed");
    }
    holds.add(then);
    return new ArmedThenHeld(arming.applied, then);
  }

  /**
   * Arms {@code fault}'s next application, if any, before it cuts the connection. True if this was its last one,
   * so its {@code applied} completes; fails {@code applied} if something else was armed meanwhile.
   */
  private boolean rearm(Armed fault) {
    if (fault.remaining <= 1) {
      return true;
    }
    if (!armed.compareAndSet(null, fault.next())) {
      fault.applied.completeExceptionally(
          new IllegalStateException("Armed again before the fault's last application"));
    }
    return false;
  }

  /** Sets {@code fault}'s hold, if any, before it cuts the connection; false if a hold was set already. */
  private boolean holdThen(Armed fault) {
    return fault.then == null || holding.compareAndSet(null, fault.then);
  }

  /**
   * Holds the COMMIT of the next transaction sending {@code marker}, then forwards it as usual once released: a
   * commit that's slow, with everything the transaction did so far in place. Uses the same arming as {@link #arm}.
   *
   * @throws IllegalStateException if it's armed already
   */
  Hold holdCommit(String marker) {
    Hold hold = new Hold(marker);
    if (!armed.compareAndSet(null, new Armed(null, hold, null, marker))) {
      throw new IllegalStateException("Already armed");
    }
    holds.add(hold);
    return hold;
  }

  /** A held statement: {@link #reached} once it's held; forwarded once {@link #release}d. */
  static final class Hold {
    final String marker;
    final CompletableFuture<Void> reached = new CompletableFuture<>();
    private final CountDownLatch released = new CountDownLatch(1);

    Hold(String marker) {
      this.marker = marker;
    }

    /** Forwards the held statement, or lets the next one with the marker through. */
    void release() {
      released.countDown();
    }

    void await() throws IOException {
      try {
        released.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while held", e);
      }
    }
  }

  /**
   * Holds the next statement containing {@code marker}, on any connection, before forwarding it.
   *
   * @throws IllegalStateException if a hold is set already
   */
  Hold hold(String marker) {
    Hold hold = new Hold(marker);
    if (!holding.compareAndSet(null, hold)) {
      throw new IllegalStateException("Already holding");
    }
    holds.add(hold);
    return hold;
  }

  /**
   * Has the server reject the query {@code sql}, each time any connection sends it, the connection staying open: it's
   * forwarded as {@code FAULTPROXY REJECTS} and {@code sql}, which fails with a syntax error, 1064.
   */
  void reject(String sql) {
    rejected.add(sql);
  }

  /** Releases every hold, e.g. before shutting down what's using the proxy. */
  void releaseHolds() {
    for (Hold hold : holds) {
      hold.release();
    }
  }

  /**
   * The database becomes unreachable: every connection is cut, and new ones are refused, until {@link #up}. Except
   * a connection whose statement is held: it's left open, as if the network failed right after that statement
   * went out, so once released, the statement is forwarded and its reply returned. The connection is cut at its
   * next command.
   */
  void down() {
    down = true;
    for (Link link : links) {
      if (!link.held) {
        link.cut();
      }
    }
  }

  /** The database is reachable again: new connections pass, as before {@link #down}. */
  void up() {
    down = false;
  }

  /**
   * The commands forwarded to the server, in order, each as its connection's number, then {@code Q:} and a query,
   * {@code P:} and a statement prepared, {@code E:} and the statement executed, {@code C} for a statement's close,
   * or the command's code.
   */
  List<String> forwarded() {
    return List.copyOf(forwarded);
  }

  /** The commands of the connection that sent {@code first} as a query, from that one on. */
  List<String> forwardedFrom(String first) {
    List<String> all = forwarded();
    for (String command : all) {
      int space = command.indexOf(' ');
      if (command.substring(space + 1).equals("Q:" + first)) {
        String connection = command.substring(0, space + 1);
        List<String> its = new ArrayList<>();
        for (String other : all.subList(all.indexOf(command), all.size())) {
          if (other.startsWith(connection)) {
            its.add(other.substring(connection.length()));
          }
        }
        return its;
      }
    }
    return List.of();
  }

  /** How many connections were refused while {@link #down}. */
  int refused() {
    return refused.get();
  }

  @Override
  public void close() throws IOException {
    releaseHolds();
    listener.close();
    for (Socket socket : sockets) {
      closeQuietly(socket);
    }
  }

  private void accept() {
    while (!listener.isClosed()) {
      try {
        Socket client = listener.accept();
        if (down) {
          refused.incrementAndGet();
          closeQuietly(client);
          continue;
        }
        Socket server = new Socket(targetHost, targetPort);
        client.setTcpNoDelay(true);
        server.setTcpNoDelay(true);
        sockets.add(client);
        sockets.add(server);
        Link link = new Link(client, server);
        links.add(link);
        // Again: down() may have cut the registered links before this one was
        if (down) {
          refused.incrementAndGet();
          link.cut();
          continue;
        }
        link.start();
      } catch (IOException e) {
        // Closed, or the server refused: the client sees its connection fail
      }
    }
  }

  /** One proxied connection: a pump each way. */
  private final class Link {
    final Socket client;
    final Socket server;
    /** Statements prepared on this connection, by id: an execute names its statement by id. */
    final Map<Long, String> prepared = new ConcurrentHashMap<>();
    /** The SQL of a prepare whose reply, with its id, hasn't come yet. */
    @Nullable volatile String pendingPrepare;
    boolean inTransaction;
    /** The arming this connection's current transaction took. */
    @Nullable Armed taken;
    /** Set once the COMMIT went through under LOSE_COMMIT_REPLY: the next server packet is its reply. */
    @Nullable volatile Armed losingReply;
    final int id = linkIds.incrementAndGet();
    /** Whether a statement of it is held: {@link #down} spares it meanwhile. */
    volatile boolean held;
    /** A {@link Fault#HIDDEN_ROLLBACK} whose statement has run: applied before the next command. */
    @Nullable Armed hidingRollback;
    /** Set while the proxy waits for the reply to its own ROLLBACK, which the client mustn't see. */
    @Nullable volatile CompletableFuture<byte[]> swallowing;

    Link(Socket client, Socket server) {
      this.client = client;
      this.server = server;
    }

    void start() {
      Thread up = new Thread(this::clientToServer, "fault-proxy-up");
      Thread down = new Thread(this::serverToClient, "fault-proxy-down");
      up.setDaemon(true);
      down.setDaemon(true);
      up.start();
      down.start();
    }

    private void clientToServer() {
      try (InputStream in = client.getInputStream();
          OutputStream out = server.getOutputStream()) {
        while (true) {
          byte[] packet = readPacket(in);
          if (down) {
            // Spared while held: cut at its next command
            return;
          }
          if (isCommand(packet)) {
            Armed hiding = hidingRollback;
            if (hiding != null) {
              hidingRollback = null;
              rollBackHidden(hiding, out);
            }
            holdIfMarked(packet);
            byte[] forwarded = onCommand(packet);
            if (forwarded == null) {
              return;
            }
            packet = forwarded;
            log(packet);
          }
          out.write(packet);
          out.flush();
        }
      } catch (IOException e) {
        // Either side closed
      } finally {
        // Closed mid-transaction: rolled back
        giveBack();
        cut();
      }
    }

    private void serverToClient() {
      try (InputStream in = server.getInputStream();
          OutputStream out = client.getOutputStream()) {
        while (true) {
          byte[] packet = readPacket(in);
          CompletableFuture<byte[]> swallowed = swallowing;
          if (swallowed != null) {
            // The reply to the proxy's own ROLLBACK
            swallowing = null;
            swallowed.complete(packet);
            continue;
          }
          Armed losing = losingReply;
          if (losing != null) {
            // The COMMIT's reply: lost
            boolean committed = payloadLength(packet) > 0 && packet[4] == 0;
            boolean held = holdThen(losing);
            boolean last = committed && rearm(losing);
            cut();
            if (!held) {
              losing.applied.completeExceptionally(new IllegalStateException("Already holding"));
            } else if (committed) {
              if (last) {
                losing.applied.complete(null);
              }
            } else {
              losing.applied.completeExceptionally(
                  new IllegalStateException("COMMIT didn't succeed: " + reply(packet)));
            }
            return;
          }
          String sql = pendingPrepare;
          if (sql != null && sequence(packet) == 1) {
            pendingPrepare = null;
            // COM_STMT_PREPARE_OK: 0x00, then the statement id
            if (payloadLength(packet) >= 5 && packet[4] == 0) {
              prepared.put(readUint32(packet, 5), sql);
            }
          }
          out.write(packet);
          out.flush();
        }
      } catch (IOException e) {
        // Either side closed
      } finally {
        cut();
      }
    }

    /** Waits for the hold's release if the packet is the statement it's waiting for. */
    private void holdIfMarked(byte[] packet) throws IOException {
      Hold hold = holding.get();
      if (hold == null) {
        return;
      }
      String sql = sqlOf(packet);
      if (sql != null && sql.contains(hold.marker) && holding.compareAndSet(hold, null)) {
        awaitHeld(hold);
      }
    }

    /** Waits for {@code hold}'s release; spared by {@link #down} meanwhile. */
    private void awaitHeld(Hold hold) throws IOException {
      held = true;
      try {
        hold.reached.complete(null);
        hold.await();
      } finally {
        held = false;
      }
    }

    /** The SQL a command sends: a query's, a prepare's, or the prepared statement an execute runs. */
    @Nullable
    private String sqlOf(byte[] packet) {
      int command = packet[4] & 0xff;
      if (command == COM_QUERY || command == COM_STMT_PREPARE) {
        return text(packet, 5);
      }
      if (command == COM_STMT_EXECUTE && payloadLength(packet) >= 5) {
        return prepared.get(readUint32(packet, 5));
      }
      return null;
    }

    /**
     * Tracks the transaction; applies a fault on its COMMIT. Returns the packet to forward in its place: itself, or
     * a replacement; null if nothing may be forwarded, and the connection is cut.
     */
    @Nullable
    private byte[] onCommand(byte[] packet) throws IOException {
      int command = packet[4] & 0xff;
      if (command == COM_QUERY && rejected.contains(text(packet, 5))) {
        return packet(0, query(REJECTS + text(packet, 5)));
      }
      if (command == COM_QUERY) {
        String sql = text(packet, 5);
        String statement = sql.strip().toUpperCase(Locale.ROOT);
        if (statement.equals("BEGIN") || statement.startsWith("START TRANSACTION")) {
          giveBack();
          inTransaction = true;
        } else if (statement.equals("COMMIT")) {
          Armed fault = taken;
          inTransaction = false;
          taken = null;
          if (fault != null && fault.commitHold != null) {
            awaitHeld(fault.commitHold);
          } else if (fault != null) {
            if (fault.fault == Fault.DROP_COMMIT) {
              boolean held = holdThen(fault);
              boolean last = rearm(fault);
              cut();
              if (!held) {
                fault.applied.completeExceptionally(new IllegalStateException("Already holding"));
              } else if (last) {
                fault.applied.complete(null);
              }
              return null;
            }
            if (fault.fault == Fault.SILENT_ROLLBACK) {
              if (rearm(fault)) {
                fault.applied.complete(null);
              }
              return packet(0, ROLLBACK);
            }
            if (fault.fault == Fault.HIDDEN_ROLLBACK) {
              // Applied already, or the marker's statement never ran: the COMMIT goes on
              return packet;
            }
            losingReply = fault;
          }
        } else if (statement.equals("ROLLBACK")) {
          // E.g. a write retried after a deadlock: its retry is the transaction to cut
          giveBack();
          inTransaction = false;
        } else {
          sent(sql);
          ran(sql);
        }
      } else if (command == COM_STMT_PREPARE) {
        String sql = text(packet, 5);
        pendingPrepare = sql;
        sent(sql);
      } else if (command == COM_STMT_EXECUTE && payloadLength(packet) >= 5) {
        String sql = prepared.get(readUint32(packet, 5));
        if (sql != null) {
          sent(sql);
          ran(sql);
        }
      }
      return packet;
    }

    private void log(byte[] packet) {
      int command = packet[4] & 0xff;
      String entry;
      if (command == COM_QUERY) {
        entry = "Q:" + text(packet, 5);
      } else if (command == COM_STMT_PREPARE) {
        entry = "P:" + text(packet, 5);
      } else if (command == COM_STMT_EXECUTE && payloadLength(packet) >= 5) {
        entry = "E:" + prepared.getOrDefault(readUint32(packet, 5), "?");
      } else if (command == COM_STMT_CLOSE) {
        entry = "C";
      } else {
        entry = String.format("0x%02x", command);
      }
      forwarded.add(id + " " + entry);
    }

    /** A statement {@code sql} is run: if it's a hidden rollback's, the rollback follows it. */
    private void ran(String sql) {
      Armed fault = taken;
      if (fault != null && fault.fault == Fault.HIDDEN_ROLLBACK && sql.contains(fault.marker)) {
        taken = null;
        hidingRollback = fault;
      }
    }

    /**
     * Rolls the transaction back, as the server would on a conflict, before the client's next command: the reply
     * goes nowhere. The client still thinks it's in the transaction.
     */
    private void rollBackHidden(Armed fault, OutputStream out) throws IOException {
      CompletableFuture<byte[]> reply = new CompletableFuture<>();
      swallowing = reply;
      byte[] rollback = packet(0, ROLLBACK);
      log(rollback);
      out.write(rollback);
      out.flush();
      byte[] rolledBack;
      try {
        rolledBack = reply.get(30, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while rolling back", e);
      } catch (ExecutionException | TimeoutException e) {
        throw new IOException("No reply to the hidden ROLLBACK", e);
      }
      if (payloadLength(rolledBack) > 0 && rolledBack[4] == 0) {
        if (rearm(fault)) {
          fault.applied.complete(null);
        }
      } else {
        fault.applied.completeExceptionally(
            new IllegalStateException("The hidden ROLLBACK failed: " + reply(rolledBack)));
      }
    }

    /** A statement of the current transaction: takes the arming if it carries the marker. */
    private void sent(String sql) {
      Armed arming = armed.get();
      if (inTransaction && taken == null && arming != null && sql.contains(arming.marker)
          && armed.compareAndSet(arming, null)) {
        taken = arming;
      }
    }

    /** The current transaction won't commit: its arming waits for the next transaction with the marker. */
    private void giveBack() {
      Armed arming = taken;
      taken = null;
      if (arming != null) {
        armed.compareAndSet(null, arming);
      }
    }

    void cut() {
      closeQuietly(client);
      closeQuietly(server);
      sockets.remove(client);
      sockets.remove(server);
      links.remove(this);
    }
  }

  /** A whole packet: its 4-byte header (3-byte length, sequence number), then its payload. */
  private static byte[] readPacket(InputStream in) throws IOException {
    byte[] header = in.readNBytes(4);
    if (header.length < 4) {
      throw new EOFException();
    }
    int length = (header[0] & 0xff) | (header[1] & 0xff) << 8 | (header[2] & 0xff) << 16;
    byte[] packet = new byte[4 + length];
    System.arraycopy(header, 0, packet, 0, 4);
    if (in.readNBytes(packet, 4, length) < length) {
      throw new EOFException();
    }
    return packet;
  }

  /** A reply, for messages: OK, or an error's code, state and message. */
  private static String reply(byte[] packet) {
    if (payloadLength(packet) == 0) {
      return "an empty packet";
    }
    int first = packet[4] & 0xff;
    if (first != 0xff || payloadLength(packet) < 3) {
      return String.format("a packet starting 0x%02x", first);
    }
    int code = (packet[5] & 0xff) | (packet[6] & 0xff) << 8;
    // After the code: '#', the 5-character SQL state, then the message
    return "error " + code + ": " + text(packet, Math.min(packet.length, 7));
  }

  /** A packet of {@code payload}, numbered {@code sequence}. */
  private static byte[] packet(int sequence, byte[] payload) {
    byte[] packet = new byte[4 + payload.length];
    packet[0] = (byte) payload.length;
    packet[1] = (byte) (payload.length >> 8);
    packet[2] = (byte) (payload.length >> 16);
    packet[3] = (byte) sequence;
    System.arraycopy(payload, 0, packet, 4, payload.length);
    return packet;
  }

  /** A COM_QUERY's payload, sending {@code sql}. */
  private static byte[] query(String sql) {
    byte[] text = sql.getBytes(StandardCharsets.UTF_8);
    byte[] payload = new byte[1 + text.length];
    payload[0] = COM_QUERY;
    System.arraycopy(text, 0, payload, 1, text.length);
    return payload;
  }

  private static int payloadLength(byte[] packet) {
    return packet.length - 4;
  }

  private static int sequence(byte[] packet) {
    return packet[3] & 0xff;
  }

  /** A client packet starting a command: sequence number 0, as no handshake or auth packet has. */
  private static boolean isCommand(byte[] packet) {
    return sequence(packet) == 0 && payloadLength(packet) > 0;
  }

  private static String text(byte[] packet, int offset) {
    return new String(packet, offset, packet.length - offset, StandardCharsets.UTF_8);
  }

  private static long readUint32(byte[] packet, int offset) {
    return (packet[offset] & 0xffL)
        | (packet[offset + 1] & 0xffL) << 8
        | (packet[offset + 2] & 0xffL) << 16
        | (packet[offset + 3] & 0xffL) << 24;
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      // Closing anyway
    }
  }
}
