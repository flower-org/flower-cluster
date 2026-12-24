package com.flower.cluster;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Calls an executor's {@link ClusterObserver}, contained: an exception is caught, and logged at most once a minute
 * per method, and a logger that throws is ignored too. Thread-safe.
 */
final class ObserverCalls {
  private static final Logger LOGGER = Logger.getLogger(ClusterExecutor.class.getName());
  private static final long LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

  private final ClusterObserver observer;
  /** Per method: when a failure was last logged. */
  private final Map<String, AtomicLong> lastLogged = new ConcurrentHashMap<>();

  ObserverCalls(ClusterObserver observer) {
    this.observer = observer;
  }

  /** Whether there's an observer: without one, callers build no event and read no clock for it. */
  boolean enabled() {
    return observer != ClusterObserver.NONE;
  }

  /** A monotonic time for an event: zero, and not read, without an observer. */
  long nanoTime() {
    return enabled() ? System.nanoTime() : 0;
  }

  /** Calls {@code method} of the observer through {@code call}; changes nothing if it throws. */
  void call(String method, Consumer<ClusterObserver> call) {
    if (!enabled()) {
      return;
    }
    try {
      call.accept(observer);
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      logFailure(method, e);
    }
  }

  private void logFailure(String method, Throwable error) {
    try {
      AtomicLong last = lastLogged.computeIfAbsent(method, m -> new AtomicLong(System.nanoTime() - LOG_INTERVAL_NANOS));
      long now = System.nanoTime();
      long previous = last.get();
      if (now - previous >= LOG_INTERVAL_NANOS && last.compareAndSet(previous, now)) {
        LOGGER.log(
            Level.WARNING, "ClusterObserver." + method + " failed; ignored, and not logged again for a minute", error);
      }
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed too: nothing more to do, and the executor must go on
    }
  }
}
