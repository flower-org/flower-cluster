package com.flower.cluster;

import com.flower.mysql.transactions.TestDatabases;
import io.vertx.mysqlclient.MySQLConnectOptions;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * The database endpoints of {@link ClusterBenchmarkIT} and {@link ClusterSoakIT} (SOAK-02): one ordered list, from
 * the environment, and where each executor connects.
 *
 * <ul>
 *   <li>{@value #ENDPOINTS}: {@code host:port,host:port,...}, in order, a port each; an IPv6 address in brackets,
 *       {@code [::1]:3306}. Any number of endpoints. With it, {@code FLOWER_GALERA_HOST_2} and {@code
 *       FLOWER_GALERA_PORT_2} are refused; {@code FLOWER_MYSQL_HOST}, which the other database tests need, may be set
 *       only to the first endpoint, with {@code FLOWER_MYSQL_PORT}, or 3306, its port.
 *   <li>Without it, the legacy settings, as before: {@code FLOWER_MYSQL_HOST} and {@code FLOWER_MYSQL_PORT} (3306),
 *       and a second member at {@code FLOWER_GALERA_HOST_2}, {@code FLOWER_GALERA_PORT_2} by default the first's port.
 *   <li>{@value #OFFSET}: executor {@code i} connects to endpoint {@code (i + offset) mod N}; 0 by default, as before.
 *       With four executors and three endpoints, offsets 0, 1 and 2 give the extra executor to each in turn (2+1+1).
 * </ul>
 *
 * <p>Refused, before anything connects: an empty list or entry, a missing or invalid port, credentials or a URL in an
 * entry, the same endpoint twice, two endpoints whose host names resolve to a shared address with the same port, an
 * offset outside {@code [0, N)}, and settings that disagree. Every endpoint shares {@code FLOWER_MYSQL_DATABASE},
 * {@code _USER} and {@code _PASSWORD}; {@link #describe} records the endpoints without the credentials.
 */
final class BenchmarkEndpoints {
  static final String ENDPOINTS = "FLOWER_DB_ENDPOINTS";
  static final String OFFSET = "FLOWER_DB_EXECUTOR_OFFSET";
  static final int DEFAULT_PORT = 3306;

  /** One database endpoint. */
  record Endpoint(String host, int port) {
    /** {@code host:port}, an IPv6 address in brackets. */
    String address() {
      return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + port;
    }
  }

  /** Where the list came from. */
  enum Source {
    /** {@code FLOWER_MYSQL_HOST}, and {@code FLOWER_GALERA_HOST_2} if set. */
    LEGACY,
    /** {@value #ENDPOINTS}. */
    LIST
  }

  /** A host's addresses; empty if it doesn't resolve. */
  interface Resolver {
    List<String> addresses(String host);
  }

  static final Resolver DNS =
      host -> {
        try {
          List<String> addresses = new ArrayList<>();
          for (InetAddress address : InetAddress.getAllByName(host)) {
            addresses.add(address.getHostAddress());
          }
          return addresses;
        } catch (UnknownHostException e) {
          return List.of();
        }
      };

  private final List<Endpoint> endpoints;
  private final Source source;
  private final int offset;
  private final String database;
  private final Map<Integer, List<String>> resolved;

  private BenchmarkEndpoints(
      List<Endpoint> endpoints, Source source, int offset, String database, Map<Integer, List<String>> resolved) {
    this.endpoints = List.copyOf(endpoints);
    this.source = source;
    this.offset = offset;
    this.database = database;
    this.resolved = Map.copyOf(resolved);
  }

  /** Whether the environment names a database: either way. */
  static boolean configured() {
    return configured(System::getenv);
  }

  static boolean configured(Function<String, String> env) {
    return env.apply("FLOWER_MYSQL_HOST") != null || env.apply(ENDPOINTS) != null;
  }

  static BenchmarkEndpoints fromEnvironment() {
    return from(System::getenv, DNS);
  }

  /**
   * The endpoints {@code env} gives.
   *
   * @throws IllegalArgumentException if they're malformed, duplicated, ambiguous or inconsistent
   */
  static BenchmarkEndpoints from(Function<String, String> env, Resolver resolver) {
    String list = env.apply(ENDPOINTS);
    String host = env.apply("FLOWER_MYSQL_HOST");
    String port = env.apply("FLOWER_MYSQL_PORT");
    String host2 = env.apply("FLOWER_GALERA_HOST_2");
    String port2 = env.apply("FLOWER_GALERA_PORT_2");
    List<Endpoint> endpoints = new ArrayList<>();
    Source source;
    if (list != null) {
      source = Source.LIST;
      if (host2 != null || port2 != null) {
        throw new IllegalArgumentException(
            ENDPOINTS + " and FLOWER_GALERA_HOST_2/FLOWER_GALERA_PORT_2 are both set: list every endpoint in " + ENDPOINTS);
      }
      if (list.isBlank()) {
        throw new IllegalArgumentException(ENDPOINTS + " is empty");
      }
      String[] entries = list.split(",", -1);
      for (int i = 0; i < entries.length; i++) {
        endpoints.add(parse(entries[i].trim(), i + 1));
      }
      Endpoint first = endpoints.get(0);
      if (host != null) {
        Endpoint legacy = new Endpoint(host.trim(), port == null ? DEFAULT_PORT : port("FLOWER_MYSQL_PORT", port));
        if (!same(legacy, first)) {
          throw new IllegalArgumentException(
              "FLOWER_MYSQL_HOST and FLOWER_MYSQL_PORT name " + legacy.address() + ", but " + ENDPOINTS + " starts with "
                  + first.address() + ": set them to its first endpoint, or unset them");
        }
      } else if (port != null) {
        throw new IllegalArgumentException("FLOWER_MYSQL_PORT is set without FLOWER_MYSQL_HOST, alongside " + ENDPOINTS);
      }
    } else {
      source = Source.LEGACY;
      if (host == null) {
        throw new IllegalArgumentException("no database: set FLOWER_MYSQL_HOST or " + ENDPOINTS);
      }
      if (host.isBlank()) {
        throw new IllegalArgumentException("FLOWER_MYSQL_HOST is empty");
      }
      int first = port == null ? DEFAULT_PORT : port("FLOWER_MYSQL_PORT", port);
      endpoints.add(new Endpoint(checkedHost(host.trim(), "FLOWER_MYSQL_HOST"), first));
      if (host2 != null) {
        if (host2.isBlank()) {
          throw new IllegalArgumentException("FLOWER_GALERA_HOST_2 is empty");
        }
        endpoints.add(
            new Endpoint(
                checkedHost(host2.trim(), "FLOWER_GALERA_HOST_2"),
                port2 == null ? first : port("FLOWER_GALERA_PORT_2", port2)));
      } else if (port2 != null) {
        throw new IllegalArgumentException("FLOWER_GALERA_PORT_2 is set without FLOWER_GALERA_HOST_2");
      }
    }
    Map<Integer, List<String>> resolved = new HashMap<>();
    for (int i = 0; i < endpoints.size(); i++) {
      resolved.put(i, List.copyOf(resolver.addresses(endpoints.get(i).host())));
    }
    for (int i = 0; i < endpoints.size(); i++) {
      for (int j = 0; j < i; j++) {
        Endpoint a = endpoints.get(j);
        Endpoint b = endpoints.get(i);
        if (same(a, b)) {
          throw new IllegalArgumentException(
              "endpoint " + (j + 1) + " and endpoint " + (i + 1) + " are both " + b.address());
        }
        if (a.port() == b.port()) {
          for (String address : resolved.get(i)) {
            if (resolved.get(j).contains(address)) {
              throw new IllegalArgumentException(
                  "endpoints " + a.address() + " and " + b.address() + " are ambiguous: both resolve to " + address
                      + " with port " + a.port());
            }
          }
        }
      }
    }
    String offsetSetting = env.apply(OFFSET);
    int offset = 0;
    if (offsetSetting != null) {
      String s = offsetSetting.trim();
      if (!s.matches("[0-9]{1,9}")) {
        throw new IllegalArgumentException(OFFSET + " must be a whole number from 0, not '" + offsetSetting + "'");
      }
      offset = Integer.parseInt(s);
      if (offset >= endpoints.size()) {
        throw new IllegalArgumentException(
            OFFSET + " must be less than the endpoint count, " + endpoints.size() + ", not " + offset);
      }
    }
    String database = env.apply("FLOWER_MYSQL_DATABASE");
    return new BenchmarkEndpoints(endpoints, source, offset, database == null ? "flower" : database, resolved);
  }

  private static Endpoint parse(String entry, int position) {
    String where = ENDPOINTS + " entry " + position;
    if (entry.isEmpty()) {
      throw new IllegalArgumentException(where + " is empty");
    }
    if (entry.indexOf('@') >= 0 || entry.indexOf('/') >= 0) {
      // Not echoed: it may hold a password
      throw new IllegalArgumentException(where + " isn't host:port: credentials and URLs aren't accepted");
    }
    String host;
    String port;
    if (entry.startsWith("[")) {
      int close = entry.indexOf(']');
      if (close < 0 || close + 1 >= entry.length() || entry.charAt(close + 1) != ':') {
        throw new IllegalArgumentException(where + " '" + entry + "' isn't [IPv6 address]:port");
      }
      host = entry.substring(1, close);
      port = entry.substring(close + 2);
    } else {
      int colon = entry.indexOf(':');
      if (colon < 0) {
        throw new IllegalArgumentException(where + " '" + entry + "' has no port: give host:port");
      }
      if (entry.indexOf(':', colon + 1) >= 0) {
        throw new IllegalArgumentException(where + " '" + entry + "' is ambiguous: put an IPv6 address in brackets");
      }
      host = entry.substring(0, colon);
      port = entry.substring(colon + 1);
    }
    if (host.isEmpty()) {
      throw new IllegalArgumentException(where + " '" + entry + "' has no host");
    }
    return new Endpoint(checkedHost(host, where), port(where, port));
  }

  private static String checkedHost(String host, String where) {
    for (int i = 0; i < host.length(); i++) {
      char c = host.charAt(i);
      if (Character.isWhitespace(c) || c == ',' || c == '@' || c == '/') {
        throw new IllegalArgumentException(where + ": '" + host + "' isn't a host name or address");
      }
    }
    return host;
  }

  private static int port(String where, String value) {
    String s = value.trim();
    if (!s.matches("[0-9]{1,5}")) {
      throw new IllegalArgumentException(where + ": port '" + value + "' isn't a number");
    }
    int port = Integer.parseInt(s);
    if (port < 1 || port > 65535) {
      throw new IllegalArgumentException(where + ": port " + port + " is outside 1 to 65535");
    }
    return port;
  }

  private static boolean same(Endpoint a, Endpoint b) {
    return a.port() == b.port() && a.host().toLowerCase(Locale.ROOT).equals(b.host().toLowerCase(Locale.ROOT));
  }

  int size() {
    return endpoints.size();
  }

  Endpoint get(int member) {
    return endpoints.get(member);
  }

  List<Endpoint> all() {
    return endpoints;
  }

  Source source() {
    return source;
  }

  boolean legacy() {
    return source == Source.LEGACY;
  }

  int offset() {
    return offset;
  }

  /** The connect options of endpoint {@code member}: the environment's database, user and password. */
  MySQLConnectOptions options(int member) {
    Endpoint e = endpoints.get(member);
    return TestDatabases.connectOptions(e.host()).setPort(e.port());
  }

  /** The endpoint executor {@code executor} connects to: round-robin from the offset. */
  int memberOfExecutor(int executor) {
    if (executor < 0) {
      throw new IllegalArgumentException("executor " + executor);
    }
    return (executor + offset) % endpoints.size();
  }

  /** How many of {@code executors} executors connect to each endpoint. */
  int[] executorsPerMember(int executors) {
    int[] counts = new int[endpoints.size()];
    for (int i = 0; i < executors; i++) {
      counts[memberOfExecutor(i)]++;
    }
    return counts;
  }

  /** The endpoints without executors among {@code executors}, by position from 0. */
  List<Integer> membersWithoutExecutors(int executors) {
    List<Integer> idle = new ArrayList<>();
    int[] counts = executorsPerMember(executors);
    for (int m = 0; m < counts.length; m++) {
      if (counts[m] == 0) {
        idle.add(m);
      }
    }
    return idle;
  }

  /**
   * One line each: the source, every endpoint with what it resolved to, the database, the offset and each executor's
   * endpoint. No user or password.
   */
  List<String> describe(int executors) {
    List<String> lines = new ArrayList<>();
    lines.add(
        "endpoints=" + endpoints.size() + " source=" + (legacy() ? "legacy FLOWER_MYSQL_HOST/FLOWER_GALERA_HOST_2" : ENDPOINTS)
            + " database=" + database);
    for (int m = 0; m < endpoints.size(); m++) {
      List<String> addresses = resolved.getOrDefault(m, List.of());
      lines.add(
          "endpoint " + m + ": " + endpoints.get(m).address()
              + (addresses.isEmpty() ? " (unresolved here)" : " resolved " + String.join(" ", addresses)));
    }
    int[] counts = executorsPerMember(executors);
    lines.add("executor_offset=" + offset + " executors=" + executors + " per endpoint " + Arrays.toString(counts));
    StringBuilder placement = new StringBuilder("executor placement:");
    for (int i = 0; i < executors; i++) {
      placement.append(' ').append(i).append("->").append(memberOfExecutor(i));
    }
    lines.add(placement.toString());
    List<Integer> idle = membersWithoutExecutors(executors);
    if (!idle.isEmpty()) {
      lines.add("endpoints without executors: " + idle + " (more endpoints than executors)");
    }
    return lines;
  }
  /** How long {@link #awaitVisible} waits at most; how often it looks. */
  static final long VISIBILITY_BOUND_MILLIS = 30_000;

  static final long VISIBILITY_POLL_MILLIS = 100;

  /**
   * Waits until {@code count} reaches {@code expected}, looking every 100 ms for at most 30 s, and returns how long
   * that took in milliseconds: 0 when it was there at once. With several Galera members, rows committed through one
   * may not have been applied on another yet, so a read on endpoint 0 of what every endpoint's creators stored can
   * briefly find fewer. Fails, naming {@code what}, if it stays short, or if it goes over: that's no lag. The bound
   * holds for the queries too: each gets what's left of it, and a count arriving late doesn't pass.
   */
  static long awaitVisible(String what, Callable<Long> count, long expected) throws Exception {
    return awaitVisible(what, count, expected, VISIBILITY_BOUND_MILLIS, VISIBILITY_POLL_MILLIS);
  }

  static long awaitVisible(String what, Callable<Long> count, long expected, long boundMillis, long pollMillis)
      throws Exception {
    long start = System.nanoTime();
    long deadline = start + TimeUnit.MILLISECONDS.toNanos(boundMillis);
    boolean waited = false;
    long last = -1;
    while (true) {
      Long counted = countBy(count, deadline);
      if (counted == null) {
        throw new IllegalStateException(
            what + ": the count didn't answer within " + boundMillis + " ms"
                + (last < 0 ? "" : "; the last, " + last + " of " + expected + " visible on endpoint 0"));
      }
      long seen = counted;
      last = seen;
      long elapsed = (System.nanoTime() - start) / 1_000_000;
      if (seen > expected) {
        throw new IllegalStateException(what + ": " + seen + " found, " + expected + " expected");
      }
      // A count that arrived after the deadline doesn't pass, however it came out
      if (System.nanoTime() - deadline > 0) {
        throw new IllegalStateException(
            what + ": " + seen + " of " + expected + " visible on endpoint 0, counted after " + elapsed + " ms, over "
                + boundMillis);
      }
      if (seen == expected) {
        return waited ? Math.max(1, elapsed) : 0;
      }
      waited = true;
      long left = deadline - System.nanoTime();
      if (left <= TimeUnit.MILLISECONDS.toNanos(pollMillis)) {
        // No time for another look: the last count is the answer
        throw new IllegalStateException(
            what + ": " + seen + " of " + expected + " visible on endpoint 0 after " + elapsed + " ms");
      }
      Thread.sleep(pollMillis);
    }
  }

  /**
   * {@code count}, given until {@code deadline}, or null if it hadn't answered: run on a thread of its own, abandoned
   * if it takes longer, since a query may wait far longer itself.
   */
  private static @Nullable Long countBy(Callable<Long> count, long deadline) throws Exception {
    CompletableFuture<Long> counted = new CompletableFuture<>();
    Thread counter =
        new Thread(
            () -> {
              try {
                counted.complete(count.call());
              } catch (Throwable e) {
                counted.completeExceptionally(e);
              }
            },
            "visibility-count");
    counter.setDaemon(true);
    counter.start();
    try {
      return counted.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
    } catch (TimeoutException e) {
      counter.interrupt();
      return null;
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception cause) {
        throw cause;
      }
      throw e;
    }
  }
}
