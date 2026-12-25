package com.flower.cluster;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * What the host did between two snapshots, from Linux's {@code /proc}: CPU by who used it, the block devices' writes
 * and flushes, and this JVM's busiest event loop. Works only on the database's own host; elsewhere, or not on Linux,
 * {@link #snapshot} is null and the report says so.
 */
final class RawHost {
  /** Linux reports process CPU in ticks of 1/100 s, whatever the kernel's own. */
  private static final double TICKS_PER_SECOND = 100;

  private RawHost() {}

  /** Who a process's CPU time is counted for. */
  enum Owner {
    CLIENT,
    SERVER,
    /** A container's user-space port forwarding, which every packet to the server goes through. */
    PROXY,
    OTHER
  }

  record Snapshot(
      long nanos,
      long busyTicks,
      long totalTicks,
      int cpus,
      Map<String, Long> processTicks,
      Map<String, Owner> owners,
      Map<String, long[]> disks,
      Map<Long, Long> eventLoopNanos) {}

  /** Cores used on average, and storage per second. Null where the kernel doesn't say. */
  record Usage(
      int cpus,
      double busyCores,
      double clientCores,
      double serverCores,
      double proxyCores,
      double otherCores,
      double busiestEventLoop,
      @Nullable String disk,
      double diskUtilization,
      double writesPerSecond,
      double writeMillis,
      double flushesPerSecond,
      double flushMillis) {}

  /**
   * @param serverPid the server's process, or null to count every {@code mariadbd} and {@code mysqld} as the server
   */
  @Nullable
  static Snapshot snapshot(@Nullable String serverPid) {
    if (!Files.isReadable(Path.of("/proc/stat")) || !Files.isReadable(Path.of("/proc/diskstats"))) {
      return null;
    }
    try {
      long[] cpu = cpuTicks(Files.readAllLines(Path.of("/proc/stat")).get(0));
      Map<String, Long> ticks = new HashMap<>();
      Map<String, Owner> owners = new HashMap<>();
      String self = String.valueOf(ProcessHandle.current().pid());
      try (DirectoryStream<Path> processes = Files.newDirectoryStream(Path.of("/proc"), "[0-9]*")) {
        for (Path process : processes) {
          try {
            String stat = Files.readString(process.resolve("stat"));
            String pid = process.getFileName().toString();
            String name = stat.substring(stat.indexOf('(') + 1, stat.lastIndexOf(')'));
            String[] fields = stat.substring(stat.lastIndexOf(')') + 2).split(" ", -1);
            // The start time too: a pid can be used again
            String key = pid + "@" + fields[19];
            ticks.put(key, Long.parseLong(fields[11]) + Long.parseLong(fields[12]));
            owners.put(key, owner(pid, name, self, serverPid));
          } catch (IOException e) {
            // It ended meanwhile
          }
        }
      }
      return new Snapshot(
          System.nanoTime(),
          cpu[0],
          cpu[1],
          Runtime.getRuntime().availableProcessors(),
          ticks,
          owners,
          disks(Files.readAllLines(Path.of("/proc/diskstats"))),
          eventLoops());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static Owner owner(String pid, String name, String self, @Nullable String serverPid) {
    if (pid.equals(self)) {
      return Owner.CLIENT;
    }
    if (serverPid != null ? pid.equals(serverPid) : name.equals("mariadbd") || name.equals("mysqld")) {
      return Owner.SERVER;
    }
    return name.startsWith("pasta") || name.startsWith("slirp4netns") || name.startsWith("rootlessport")
            || name.startsWith("docker-proxy")
        ? Owner.PROXY
        : Owner.OTHER;
  }

  /** Busy and total ticks of {@code /proc/stat}'s first line; idle and I/O wait aren't busy. */
  static long[] cpuTicks(String line) {
    String[] fields = line.trim().split("\\s+");
    long total = 0;
    // Up to steal: guest time is in user time already
    for (int i = 1; i <= 8; i++) {
      total += Long.parseLong(fields[i]);
    }
    return new long[] {total - Long.parseLong(fields[4]) - Long.parseLong(fields[5]), total};
  }

  /** By device: writes, milliseconds writing, milliseconds busy, flushes, milliseconds flushing. */
  static Map<String, long[]> disks(List<String> lines) {
    Map<String, long[]> disks = new HashMap<>();
    for (String line : lines) {
      String[] f = line.trim().split("\\s+");
      // Whole disks: partitions, and dm and loop devices, would count the same writes again
      if (f.length < 20 || !f[2].matches("nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+|xvd[a-z]+")) {
        continue;
      }
      disks.put(
          f[2],
          new long[] {
            Long.parseLong(f[7]),
            Long.parseLong(f[10]),
            Long.parseLong(f[12]),
            Long.parseLong(f[18]),
            Long.parseLong(f[19])
          });
    }
    return disks;
  }

  private static Map<Long, Long> eventLoops() {
    ThreadMXBean threads = ManagementFactory.getThreadMXBean();
    Map<Long, Long> cpu = new HashMap<>();
    for (ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds())) {
      if (info != null && info.getThreadName().startsWith("vert.x-eventloop-thread")) {
        cpu.put(info.getThreadId(), threads.getThreadCpuTime(info.getThreadId()));
      }
    }
    return cpu;
  }

  /** @param disk the database's device, or null for the busiest */
  static Usage between(Snapshot a, Snapshot b, @Nullable String disk) {
    double seconds = Math.max(1e-3, (b.nanos() - a.nanos()) / 1e9);
    Map<Owner, Double> cores = new HashMap<>();
    b.processTicks()
        .forEach(
            (key, ticks) ->
                // One that started meanwhile used all its time meanwhile
                cores.merge(
                    b.owners().getOrDefault(key, Owner.OTHER),
                    (ticks - a.processTicks().getOrDefault(key, 0L)) / TICKS_PER_SECOND / seconds,
                    Double::sum));
    double share = (double) (b.busyTicks() - a.busyTicks()) / Math.max(1, b.totalTicks() - a.totalTicks());
    double busy = share * b.cpus();
    double client = cores.getOrDefault(Owner.CLIENT, 0.0);
    double server = cores.getOrDefault(Owner.SERVER, 0.0);
    double proxy = cores.getOrDefault(Owner.PROXY, 0.0);
    double loop = 0;
    for (Map.Entry<Long, Long> entry : b.eventLoopNanos().entrySet()) {
      long used = entry.getValue() - a.eventLoopNanos().getOrDefault(entry.getKey(), 0L);
      loop = Math.max(loop, used / 1e9 / seconds);
    }
    String chosen = disk;
    if (chosen == null) {
      long most = -1;
      for (String name : b.disks().keySet()) {
        long active = delta(a, b, name, 2);
        if (active > most) {
          most = active;
          chosen = name;
        }
      }
    }
    boolean known = chosen != null && b.disks().containsKey(chosen);
    long writes = known ? delta(a, b, chosen, 0) : 0;
    long flushes = known ? delta(a, b, chosen, 3) : 0;
    return new Usage(
        b.cpus(),
        busy,
        client,
        server,
        proxy,
        Math.max(0, busy - client - server - proxy),
        loop,
        known ? chosen : null,
        known ? delta(a, b, chosen, 2) / 1000.0 / seconds : 0,
        writes / seconds,
        writes == 0 ? 0 : (double) delta(a, b, chosen, 1) / writes,
        flushes / seconds,
        flushes == 0 ? 0 : (double) delta(a, b, chosen, 4) / flushes);
  }

  private static long delta(Snapshot a, Snapshot b, String disk, int field) {
    long[] before = a.disks().get(disk);
    return b.disks().get(disk)[field] - (before == null ? 0 : before[field]);
  }
}
