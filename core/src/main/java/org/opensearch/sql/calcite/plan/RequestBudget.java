/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryDeadlineExceededException;
import org.opensearch.sql.common.error.ResourceLimitExceededException;

/**
 * One per query: the token every planning hook checks to learn whether the query must stop. A
 * {@code CalcitePlanContext} owns it and its clones share it. Calcite creates planners and rules
 * without a handle to the context, so a thread reaches the token through {@link #install}, the same
 * window {@link RuleCallLimit#install} uses.
 *
 * <p>{@link #check} looks at, in order: the task being cancelled, the deadline, the planning budget
 * (wall time and bytes allocated). Cancel and deadline are hard stops, enforced in every mode but
 * {@link Mode#OFF}. A budget overrun throws only under {@link Mode#ENFORCE}; under {@link
 * Mode#LOG_ONLY} it is logged once per query.
 *
 * <p>Allocation is counted per thread from {@link com.sun.management.ThreadMXBean}, as the bytes a
 * thread allocated since it entered the query. It counts garbage too, so it caps work, not live
 * heap.
 */
public final class RequestBudget {
  private static final Logger LOG = LogManager.getLogger(RequestBudget.class);

  public static final String MODE_SETTING = "plugins.query.planning.mode";
  public static final String TIMEOUT_SETTING = "plugins.query.planning.timeout_ms";
  public static final String ALLOCATION_SETTING = "plugins.query.planning.max_allocated_bytes";
  public static final String QUERY_TIMEOUT_SETTING = "plugins.ppl.query.timeout";

  private static final ThreadLocal<RequestBudget> CURRENT = new ThreadLocal<>();

  /** What {@link #check} does about a planning budget overrun. */
  public enum Mode {
    OFF,
    LOG_ONLY,
    ENFORCE;

    public String value() {
      return name().toLowerCase(Locale.ROOT);
    }

    /** Parses a setting value, case-insensitively. */
    public static Mode of(String value) {
      for (Mode m : values()) {
        if (m.value().equalsIgnoreCase(value)) {
          return m;
        }
      }
      throw new IllegalArgumentException(
          String.format(
              Locale.ROOT,
              "Invalid value [%s] for [%s]: expected one of [off, log_only, enforce]",
              value,
              MODE_SETTING));
    }
  }

  /**
   * The settings, read once at the start of the query. A limit of 0 or less means unlimited. {@code
   * mode} decides whether the limits throw; the deadline is separate and always enforced.
   */
  public record Limits(Mode mode, long timeoutMs, long maxAllocatedBytes) {
    public static final Limits DEFAULT = new Limits(Mode.LOG_ONLY, 0, 0);
  }

  /** Handle returned by {@link #install}; closing it restores the previous token. */
  public interface Installation extends AutoCloseable {
    @Override
    void close();
  }

  private final Limits limits;
  private final LongSupplier clock;
  private final LongSupplier allocatedBytes;
  private final BooleanSupplier cancelled;
  private final long startNanos;
  private final AtomicBoolean overrunLogged = new AtomicBoolean(false);
  private final ThreadLocal<long[]> baseline = new ThreadLocal<>();
  private final Map<String, long[]> stageTotals = new HashMap<>();
  private final ThreadLocal<String> stage = new ThreadLocal<>();
  private final ThreadLocal<long[]> stageStart = new ThreadLocal<>();

  private volatile long bankedBytes = 0;
  private volatile boolean hasDeadline = false;
  private volatile long deadlineNanos;

  /** A token on the real clock and this thread's allocation counter, never cancelled. */
  public RequestBudget(Limits limits) {
    this(limits, System::nanoTime, threadAllocatedBytes(), () -> false);
  }

  /** For tests: every source the token reads can be replaced. */
  public RequestBudget(
      Limits limits,
      LongSupplier clock,
      LongSupplier allocatedBytes,
      BooleanSupplier taskCancelled) {
    this.limits = limits == null ? Limits.DEFAULT : limits;
    this.clock = clock;
    this.allocatedBytes = allocatedBytes;
    this.cancelled = taskCancelled;
    this.startNanos = clock.getAsLong();
    enterThread(); // the thread that creates the token is the first to work on the query
  }

  /** A token that checks nothing. */
  public static RequestBudget off() {
    return new RequestBudget(new Limits(Mode.OFF, 0, 0));
  }

  private static LongSupplier threadAllocatedBytes() {
    if (ManagementFactory.getThreadMXBean() instanceof com.sun.management.ThreadMXBean bean
        && bean.isThreadAllocatedMemorySupported()) {
      if (!bean.isThreadAllocatedMemoryEnabled()) {
        bean.setThreadAllocatedMemoryEnabled(true);
      }
      return bean::getCurrentThreadAllocatedBytes;
    }
    return () -> 0;
  }

  /**
   * Makes {@code budget} the current token on this thread until the returned handle is closed, so
   * that planners and rules created meanwhile can reach it.
   */
  public static Installation install(RequestBudget budget) {
    RequestBudget previous = CURRENT.get();
    CURRENT.set(budget);
    return () -> {
      if (previous == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(previous);
      }
    };
  }

  /** The token installed on this thread, or null. */
  public static RequestBudget current() {
    return CURRENT.get();
  }

  public Limits limits() {
    return limits;
  }

  /** Sets the deadline, an absolute {@code System.nanoTime} value. */
  public void setDeadlineNanos(long deadlineNanos) {
    this.deadlineNanos = deadlineNanos;
    this.hasDeadline = true;
  }

  public boolean hasDeadline() {
    return hasDeadline;
  }

  /**
   * Starts counting this thread's allocation from now. Call it where a thread begins working on the
   * query. A thread that never calls it starts counting at its first {@link #check}.
   */
  public void enterThread() {
    baseline.set(new long[] {allocatedBytes.getAsLong()});
  }

  /** Adds what this thread allocated since {@link #enterThread} to the query's total. */
  public synchronized void exitThread() {
    long[] base = baseline.get();
    if (base != null) {
      bankedBytes += allocatedBytes.getAsLong() - base[0];
      baseline.remove();
    }
  }

  /** Bytes allocated for this query on the threads that exited, plus this thread so far. */
  public long allocatedBytes() {
    long[] base = baseline.get();
    return bankedBytes + (base == null ? 0 : allocatedBytes.getAsLong() - base[0]);
  }

  private long usedBytes() {
    if (baseline.get() == null) {
      enterThread(); // a thread the query reached without enterThread counts from its first check
    }
    return allocatedBytes();
  }

  /** Wall time since the token was created. */
  public long elapsedMillis() {
    return TimeUnit.NANOSECONDS.toMillis(clock.getAsLong() - startNanos);
  }

  /** Marks the start of a stage on this thread. shortcut: stages don't nest, one per thread. */
  public void enterStage(String name) {
    stage.set(name);
    if (limits.mode() != Mode.OFF) {
      stageStart.set(new long[] {clock.getAsLong(), allocatedBytes.getAsLong()});
    }
  }

  /** Marks the end of a stage and adds its wall time and allocation to the stage's totals. */
  public void exitStage(String name) {
    long[] start = stageStart.get();
    if (start != null) {
      long wall = clock.getAsLong() - start[0];
      long bytes = allocatedBytes.getAsLong() - start[1];
      synchronized (stageTotals) {
        long[] t = stageTotals.computeIfAbsent(name, k -> new long[2]);
        t[0] += wall;
        t[1] += bytes;
      }
      stageStart.remove();
    }
    stage.remove();
  }

  /** Wall nanoseconds spent in {@code name} so far. */
  public long stageWallNanos(String name) {
    synchronized (stageTotals) {
      long[] t = stageTotals.get(name);
      return t == null ? 0 : t[0];
    }
  }

  /** Bytes allocated in {@code name} so far. */
  public long stageAllocatedBytes(String name) {
    synchronized (stageTotals) {
      long[] t = stageTotals.get(name);
      return t == null ? 0 : t[1];
    }
  }

  /**
   * Throws if the query must stop.
   *
   * @param site where the check runs, named in the error
   * @throws TaskCancelledException when the task was cancelled
   * @throws QueryDeadlineExceededException when the deadline has passed
   * @throws ErrorReport (wrapping {@link ResourceLimitExceededException}) when a planning budget is
   *     over and the mode is {@link Mode#ENFORCE}
   */
  public void check(String site) {
    if (limits.mode() == Mode.OFF) {
      return;
    }
    if (cancelled.getAsBoolean()) {
      throw new TaskCancelledException("The task is cancelled " + where(site) + ".");
    }
    if (!hasDeadline && limits.timeoutMs() <= 0 && limits.maxAllocatedBytes() <= 0) {
      return; // nothing left to read, so skip the clock
    }
    long now = clock.getAsLong();
    if (hasDeadline && now - deadlineNanos >= 0) {
      throw new QueryDeadlineExceededException(
          String.format(
              Locale.ROOT,
              "Query timed out %s after %d ms (%s).",
              where(site),
              TimeUnit.NANOSECONDS.toMillis(now - startNanos),
              QUERY_TIMEOUT_SETTING));
    }
    if (limits.timeoutMs() > 0
        && now - startNanos > TimeUnit.MILLISECONDS.toNanos(limits.timeoutMs())) {
      overrun(
          String.format(
              Locale.ROOT,
              "Query planning used more than %d ms of wall time %s (%s).",
              limits.timeoutMs(),
              where(site),
              TIMEOUT_SETTING));
    } else if (limits.maxAllocatedBytes() > 0 && usedBytes() > limits.maxAllocatedBytes()) {
      overrun(
          String.format(
              Locale.ROOT,
              "Query planning allocated more than %d bytes %s (%s).",
              limits.maxAllocatedBytes(),
              where(site),
              ALLOCATION_SETTING));
    }
  }

  private String where(String site) {
    String s = stage.get();
    return s == null ? "at " + site : "at " + site + " in stage " + s;
  }

  private void overrun(String message) {
    if (limits.mode() == Mode.ENFORCE) {
      throw ErrorReport.wrap(new ResourceLimitExceededException(message))
          .code(ErrorCode.RESOURCE_LIMIT_EXCEEDED)
          .details(message + " Raise the setting or simplify the query.")
          .build();
    }
    if (overrunLogged.compareAndSet(false, true)) {
      LOG.warn("{} Not enforced, because {} is log_only.", message, MODE_SETTING);
    }
  }
}
