package com.flower.cluster;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** SOAK-02's shared endpoint configuration, without a database or DNS. */
class BenchmarkEndpointsTest {
  /** Every host unresolved, unless listed. */
  static BenchmarkEndpoints.Resolver resolving(Map<String, List<String>> addresses) {
    return host -> addresses.getOrDefault(host, List.of());
  }

  static BenchmarkEndpoints parse(String... settings) {
    return parse(resolving(Map.of()), settings);
  }

  static BenchmarkEndpoints parse(BenchmarkEndpoints.Resolver resolver, String... settings) {
    Map<String, String> env = new HashMap<>();
    for (int i = 0; i < settings.length; i += 2) {
      env.put(settings[i], settings[i + 1]);
    }
    return BenchmarkEndpoints.from(env::get, resolver);
  }

  static String refused(String... settings) {
    return assertThrows(IllegalArgumentException.class, () -> parse(settings)).getMessage();
  }

  @Test
  void legacyOneMemberIsAsBefore() {
    BenchmarkEndpoints e = parse("FLOWER_MYSQL_HOST", "db1");
    assertTrue(e.legacy());
    assertEquals(List.of(new BenchmarkEndpoints.Endpoint("db1", 3306)), e.all());
    assertEquals(0, e.offset());
    assertArrayEquals(new int[] {4}, e.executorsPerMember(4));
    assertEquals(3307, parse("FLOWER_MYSQL_HOST", "db1", "FLOWER_MYSQL_PORT", "3307").get(0).port());
  }

  @Test
  void legacyTwoMembersAlternateExecutorsAsBefore() {
    BenchmarkEndpoints e = parse("FLOWER_MYSQL_HOST", "db1", "FLOWER_MYSQL_PORT", "3307", "FLOWER_GALERA_HOST_2", "db2");
    assertTrue(e.legacy());
    // The second member's port defaults to the first's
    assertEquals(List.of(new BenchmarkEndpoints.Endpoint("db1", 3307), new BenchmarkEndpoints.Endpoint("db2", 3307)), e.all());
    for (int i = 0; i < 6; i++) {
      assertEquals(i % 2, e.memberOfExecutor(i), "executor " + i + " as i % 2 before SOAK-02");
    }
    assertEquals(
        3308,
        parse("FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_HOST_2", "db2", "FLOWER_GALERA_PORT_2", "3308").get(1).port());
  }

  @Test
  void threeEndpointsRotateTheExtraExecutorWithTheOffset() {
    String list = "big51:3306,big52:3306,big53:3306";
    assertArrayEquals(new int[] {2, 1, 1}, parse("FLOWER_DB_ENDPOINTS", list).executorsPerMember(4));
    assertArrayEquals(
        new int[] {1, 2, 1}, parse("FLOWER_DB_ENDPOINTS", list, "FLOWER_DB_EXECUTOR_OFFSET", "1").executorsPerMember(4));
    assertArrayEquals(
        new int[] {1, 1, 2}, parse("FLOWER_DB_ENDPOINTS", list, "FLOWER_DB_EXECUTOR_OFFSET", "2").executorsPerMember(4));
    BenchmarkEndpoints e = parse("FLOWER_DB_ENDPOINTS", list, "FLOWER_DB_EXECUTOR_OFFSET", "1");
    assertFalse(e.legacy());
    assertEquals(List.of(1, 2, 0, 1), List.of(e.memberOfExecutor(0), e.memberOfExecutor(1), e.memberOfExecutor(2), e.memberOfExecutor(3)));
    // Six executors: two each, whatever the offset
    for (String offset : List.of("0", "1", "2")) {
      assertArrayEquals(
          new int[] {2, 2, 2},
          parse("FLOWER_DB_ENDPOINTS", list, "FLOWER_DB_EXECUTOR_OFFSET", offset).executorsPerMember(6));
    }
  }

  @Test
  void endpointsBeyondTheExecutorsAreReportedIdle() {
    BenchmarkEndpoints e = parse("FLOWER_DB_ENDPOINTS", "a:1,b:2,c:3,d:4,e:5");
    assertArrayEquals(new int[] {1, 1, 1, 1, 0}, e.executorsPerMember(4));
    assertEquals(List.of(4), e.membersWithoutExecutors(4));
    assertTrue(e.describe(4).contains("endpoints without executors: [4] (more endpoints than executors)"));
    assertEquals(List.of(), e.membersWithoutExecutors(5));
  }

  @Test
  void theFirstEndpointMayMatchTheLegacyHost() {
    assertEquals(2, parse("FLOWER_DB_ENDPOINTS", "db1:3306,db2:3306", "FLOWER_MYSQL_HOST", "DB1").size());
    assertEquals(
        2, parse("FLOWER_DB_ENDPOINTS", "db1:3307,db2:3306", "FLOWER_MYSQL_HOST", "db1", "FLOWER_MYSQL_PORT", "3307").size());
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "db1:3306,db2:3306", "FLOWER_MYSQL_HOST", "db2").contains("starts with db1:3306"));
    // The port defaults to 3306: ambiguous against 3307
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "db1:3307", "FLOWER_MYSQL_HOST", "db1").contains("db1:3306"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "db1:3306", "FLOWER_MYSQL_PORT", "3306").contains("without FLOWER_MYSQL_HOST"));
  }

  @Test
  void ipv6AddressesNeedBrackets() {
    BenchmarkEndpoints e = parse("FLOWER_DB_ENDPOINTS", "[::1]:3306,[fe80::2]:3307");
    assertEquals(new BenchmarkEndpoints.Endpoint("::1", 3306), e.get(0));
    assertEquals("[fe80::2]:3307", e.get(1).address());
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "::1:3306").contains("ambiguous"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "[::1]3306").contains("[IPv6 address]:port"));
  }

  @Test
  void malformedInputsAreRefused() {
    assertTrue(refused().contains("no database"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "").contains("empty"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "  ").contains("empty"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,,b:2").contains("entry 2 is empty"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,").contains("entry 2 is empty"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a").contains("no port"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", ":3306").contains("no host"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:").contains("isn't a number"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:x").contains("isn't a number"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:-1").contains("isn't a number"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:0").contains("outside 1 to 65535"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:70000").contains("outside 1 to 65535"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a b:1").contains("isn't a host name"));
    assertTrue(refused("FLOWER_MYSQL_HOST", "db1", "FLOWER_MYSQL_PORT", "x").contains("isn't a number"));
    assertTrue(refused("FLOWER_MYSQL_HOST", " ").contains("empty"));
    assertTrue(refused("FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_PORT_2", "3306").contains("without FLOWER_GALERA_HOST_2"));
  }

  @Test
  void credentialsAndUrlsAreRefusedWithoutBeingEchoed() {
    String message = refused("FLOWER_DB_ENDPOINTS", "a:1,flower:s3cret@b:2");
    assertTrue(message.contains("entry 2"));
    assertTrue(message.contains("credentials"));
    assertFalse(message.contains("s3cret"), message);
    assertFalse(refused("FLOWER_DB_ENDPOINTS", "mysql://a:1").contains("mysql://"));
  }

  @Test
  void duplicatesAreRefused() {
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,b:2,A:1").contains("endpoint 1 and endpoint 3 are both A:1"));
    assertTrue(refused("FLOWER_MYSQL_HOST", "db1", "FLOWER_GALERA_HOST_2", "db1").contains("are both db1:3306"));
    // The same host on other ports is a distinct endpoint: one machine, several servers
    assertEquals(2, parse("FLOWER_DB_ENDPOINTS", "a:3306,a:3307").size());
  }

  @Test
  void namesResolvingToOneAddressAndPortAreAmbiguous() {
    BenchmarkEndpoints.Resolver resolver =
        resolving(Map.of("localhost", List.of("127.0.0.1"), "127.0.0.1", List.of("127.0.0.1"), "db2", List.of("10.0.0.2")));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> parse(resolver, "FLOWER_DB_ENDPOINTS", "localhost:3306,db2:3306,127.0.0.1:3306"));
    assertTrue(e.getMessage().contains("ambiguous: both resolve to 127.0.0.1"), e.getMessage());
    assertEquals(2, parse(resolver, "FLOWER_DB_ENDPOINTS", "localhost:3306,127.0.0.1:3307").size());
  }

  @Test
  void settingsThatDisagreeAreRefused() {
    assertTrue(
        refused("FLOWER_DB_ENDPOINTS", "a:1,b:2", "FLOWER_GALERA_HOST_2", "b").contains("both set"));
    assertTrue(
        refused("FLOWER_DB_ENDPOINTS", "a:1,b:2", "FLOWER_GALERA_PORT_2", "2").contains("both set"));
  }

  @Test
  void anOffsetOutsideTheEndpointsIsRefused() {
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,b:2", "FLOWER_DB_EXECUTOR_OFFSET", "2").contains("less than"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,b:2", "FLOWER_DB_EXECUTOR_OFFSET", "-1").contains("whole number"));
    assertTrue(refused("FLOWER_DB_ENDPOINTS", "a:1,b:2", "FLOWER_DB_EXECUTOR_OFFSET", "x").contains("whole number"));
    assertTrue(refused("FLOWER_MYSQL_HOST", "db1", "FLOWER_DB_EXECUTOR_OFFSET", "1").contains("less than"));
  }

  @Test
  void theRecordHasNoCredentials() {
    BenchmarkEndpoints e =
        parse(
            resolving(Map.of("big51", List.of("192.168.1.51"))),
            "FLOWER_DB_ENDPOINTS", "big51:3306,big52:3306",
            "FLOWER_MYSQL_USER", "peakit",
            "FLOWER_MYSQL_PASSWORD", "s3cret",
            "FLOWER_MYSQL_DATABASE", "peakdb");
    String record = String.join("\n", e.describe(4));
    assertFalse(record.contains("s3cret"), record);
    assertFalse(record.contains("peakit"), record);
    assertTrue(record.contains("database=peakdb"), record);
    assertTrue(record.contains("endpoint 0: big51:3306 resolved 192.168.1.51"), record);
    assertTrue(record.contains("endpoint 1: big52:3306 (unresolved here)"), record);
    assertTrue(record.contains("executor placement: 0->0 1->1 2->0 3->1"), record);
  }

  @Test
  void configuredByEitherSetting() {
    assertTrue(BenchmarkEndpoints.configured(Map.of("FLOWER_MYSQL_HOST", "a")::get));
    assertTrue(BenchmarkEndpoints.configured(Map.of("FLOWER_DB_ENDPOINTS", "a:1")::get));
    assertFalse(BenchmarkEndpoints.configured(Map.<String, String>of()::get));
  }
}
