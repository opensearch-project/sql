/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;
import org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.InjectSecurity;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.jobscheduler.spi.JobExecutionContext;
import org.opensearch.jobscheduler.spi.LockModel;
import org.opensearch.jobscheduler.spi.ScheduledJobParameter;
import org.opensearch.jobscheduler.spi.ScheduledJobRunner;
import org.opensearch.sql.plugin.transport.PPLQueryAction;
import org.opensearch.sql.plugin.transport.TransportPPLQueryRequest;
import org.opensearch.sql.plugin.transport.TransportPPLQueryResponse;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator;
import org.opensearch.sql.ppl.summary.WindowPlanner;
import org.opensearch.sql.ppl.summary.WindowQueryRewriter;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.node.NodeClient;

/**
 * Runs one tick of a PPL summary (summaries-kernel-v1 §4): finds the closed windows that are due,
 * runs each as the creator, and advances the checkpoint only after the window's write succeeded.
 *
 * <p>Order of safety: job-scheduler lock, then a compare-and-set on the state doc, then
 * deterministic collect ids. A failure is recorded and stops the tick, so there are never gaps.
 *
 * <p>The window math and the query rewrite are the core track's {@code WindowPlanner} and {@code
 * WindowQueryRewriter}, the same code the API uses for {@code windows_behind} and the dry run. The
 * small interfaces ({@link Windows}, {@link Rewriter}) exist so tests can substitute them.
 */
public class SummaryRunner implements ScheduledJobRunner {
  private static final Logger LOG = LogManager.getLogger(SummaryRunner.class);

  public static final String IDENTITY_MISSING = "summary_identity_missing";
  public static final String TARGET_CONFLICT = "summary_target_conflict";
  public static final String WINDOW_FAILED = "window_failed";
  public static final String WINDOW_FORBIDDEN = "window_forbidden";
  public static final String STATE_WRITE_FAILED = "state_write_failed";
  public static final String WINDOW_TIMEOUT = "window_timeout";
  public static final String COLLECT_RESULT_MISSING = "collect_result_missing";

  /** The node's singleton; the extension is built before createComponents has a client. */
  public static final SummaryRunner INSTANCE = new SummaryRunner();

  /** Runtime limits, summaries-kernel-v1 §4.6. The S6 settings track feeds these. */
  public record Config(
      boolean enabled, int maxWindowsPerRun, long windowTimeoutMillis, int maxConcurrentWindows) {
    public static Config defaults() {
      return new Config(true, 12, 5 * 60_000L, 2);
    }

    /** Reads the dynamic plugins.ppl.summaries.* settings on every call. */
    public static Supplier<Config> from(org.opensearch.sql.common.setting.Settings settings) {
      return () -> {
        org.opensearch.common.unit.TimeValue timeout =
            settings.getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_WINDOW_TIMEOUT);
        return new Config(
            settings.<Boolean>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_ENABLED),
            settings.<Integer>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN),
            timeout.millis(),
            settings.<Integer>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key
                    .PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS));
      };
    }
  }

  /** A semaphore whose capacity follows the max_concurrent_windows setting. */
  static final class ResizableSemaphore extends Semaphore {
    private int capacity;

    ResizableSemaphore(int capacity) {
      super(capacity);
      this.capacity = capacity;
    }

    synchronized void resize(int target) {
      if (target > capacity) release(target - capacity);
      else if (target < capacity) reducePermits(capacity - target);
      capacity = target;
    }
  }

  /** Which windows are due. {@code behind} counts all of them, uncapped. */
  public record WindowPlan(List<Instant> starts, int behind) {}

  public interface Windows {
    WindowPlan plan(SummaryJob job, Instant checkpoint, Instant now, int max);
  }

  public interface Rewriter {
    String rewrite(SummaryJob job, Instant start, Instant end);
  }

  /** One window's PPL request: the rewritten query plus request-level bounds for pruning. */
  public record WindowRequest(String ppl, Instant start, Instant end, String timeField) {
    public JSONObject toJson() {
      return new JSONObject()
          .put("query", ppl)
          .put("start_time", start.toString())
          .put("end_time", end.toString())
          .put("time_field", timeField);
    }
  }

  /** Runs the query and reports {@code collect.rows_written}, or empty if the result lacks it. */
  public interface PplExecutor {
    /** Starts the query; the returned handle cancels it. Must be safe to call after it ended. */
    Runnable execute(WindowRequest request, ActionListener<OptionalLong> listener);
  }

  /** Schedules a task and returns a handle that cancels it. */
  public interface Timeouts {
    Runnable schedule(Runnable task, long millis);
  }

  private final SummaryStateStore store;
  private final PplExecutor executor;
  private final ThreadContext threadContext;
  private final Supplier<Config> config;
  private final Windows windows;
  private final Rewriter rewriter;
  private final BooleanSupplier securityInstalled;
  private final Supplier<Instant> clock;
  private final Timeouts timeouts;
  private final Semaphore semaphore;

  /** Jobs with a tick running on this node (from permit to end of the last PPL call). */
  private final Set<String> inFlight = ConcurrentHashMap.newKeySet();

  /** Skips seen while a run was in flight; the run folds them into its own next state write. */
  private final Map<String, PendingSkips> pendingSkips = new ConcurrentHashMap<>();

  private record PendingSkips(long count, Instant lastAt) {}

  private SummaryRunner() {
    this(null, null, null, null, null, null, null, null, null, null);
  }

  SummaryRunner(
      SummaryStateStore store,
      PplExecutor executor,
      ThreadContext threadContext,
      Supplier<Config> config,
      Windows windows,
      Rewriter rewriter,
      BooleanSupplier securityInstalled,
      Supplier<Instant> clock,
      Timeouts timeouts,
      Semaphore semaphore) {
    this.store = store;
    this.executor = executor;
    this.threadContext = threadContext;
    this.config = config;
    this.windows = windows;
    this.rewriter = rewriter;
    this.securityInstalled = securityInstalled;
    this.clock = clock;
    this.timeouts = timeouts;
    this.semaphore = semaphore;
  }

  // The singleton delegates to a fully wired instance, built by init().
  private volatile SummaryRunner delegate;

  /**
   * Wires the singleton. {@code client} is the node client: the PPL read and the collect write must
   * run as the creator, never as the plugin. {@code pluginClient} is only for the plugin's own
   * system indices.
   */
  public void init(
      Client client,
      Client pluginClient,
      ThreadPool threadPool,
      Settings settings,
      org.opensearch.sql.common.setting.Settings pluginSettings) {
    ThreadContext tc = threadPool.getThreadContext();
    Supplier<Config> cfg = Config.from(pluginSettings);
    boolean secured = SummarySecurity.isSecured(settings);
    this.delegate =
        new SummaryRunner(
            new SummaryStateStore.OpenSearch(pluginClient),
            new ClientExecutor(client),
            tc,
            cfg,
            SummaryRunner::defaultWindows,
            SummaryRunner::defaultRewrite,
            () -> secured,
            Instant::now,
            (task, millis) ->
                threadPool.schedule(
                        task,
                        org.opensearch.common.unit.TimeValue.timeValueMillis(millis),
                        ThreadPool.Names.GENERIC)
                    ::cancel,
            new ResizableSemaphore(cfg.get().maxConcurrentWindows()));
    this.delegate.targetOwners = clientTargetOwners(client, tc);
  }

  // ---- job-scheduler entry ---------------------------------------------------------------

  @Override
  public void runJob(ScheduledJobParameter param, JobExecutionContext ctx) {
    SummaryRunner r = delegate;
    if (r == null) {
      LOG.warn("summary runner not initialized, skipping job={}", param.getName());
      return;
    }
    r.runLocked((SummaryJob) param, ctx);
  }

  void runLocked(SummaryJob job, JobExecutionContext ctx) {
    // The lock must outlive the whole run, so follow the settings as they are now, not as they
    // were when the summary was created.
    SummaryJob locked = job.toBuilder().lockDurationSeconds(lockSeconds(job, config.get())).build();
    ctx.getLockService()
        .acquireLock(
            locked,
            ctx,
            ActionListener.wrap(
                (LockModel lock) -> {
                  if (lock == null) {
                    onLockBusy(job);
                    return;
                  }
                  tick(
                      job,
                      () ->
                          ctx.getLockService()
                              .release(
                                  lock,
                                  ActionListener.wrap(
                                      r -> {}, e -> LOG.warn("lock release failed", e))));
                },
                e -> onLockFailure(job, e)));
  }

  /**
   * The lock covers a whole run: the permit wait, up to one window span of windows (the run
   * budget), a last window that runs to window_timeout, and a minute of slack.
   */
  static long lockSeconds(SummaryJob job, Config cfg) {
    return permitWaitMillis(job) / 1000
        + job.getWindowSeconds()
        + cfg.windowTimeoutMillis() / 1000
        + 60;
  }

  /** The lock service failed (e.g. its index is still recovering): count it as a skipped tick. */
  void onLockFailure(SummaryJob job, Exception e) {
    LOG.error("summary lock failed id=" + job.getName(), e);
    recordSkip(job, () -> {});
  }

  // ---- one tick --------------------------------------------------------------------------

  /** A tick that lost the job-scheduler lock. Counted so it shows up in GET. */
  void onLockBusy(SummaryJob job) {
    if (inFlight.contains(job.getName())) {
      // A write to the state doc now would change its seq_no and void the running tick's
      // compare-and-set (G3). Hand the count to the run; it writes it with its own next state.
      pendingSkips.merge(
          job.getName(),
          new PendingSkips(1, clock.get()),
          (a, b) -> new PendingSkips(a.count() + 1, b.lastAt()));
      return;
    }
    recordSkip(job, () -> {});
  }

  /** {@code b} with any skips counted during the run added to {@code cur}'s counter. */
  private SummaryState.SummaryStateBuilder withSkips(
      SummaryJob job, SummaryState cur, SummaryState.SummaryStateBuilder b) {
    PendingSkips p = pendingSkips.remove(job.getName());
    if (p == null) return b;
    return b.skippedTicks(cur.getSkippedTicks() + p.count()).lastSkippedAt(p.lastAt());
  }

  private void recordSkip(SummaryJob job, Runnable done) {
    store.get(
        job.getName(),
        ActionListener.wrap(
            opt -> {
              if (opt.isEmpty() || !sameSummary(job, opt.get())) {
                done.run(); // deleted or replaced: count nothing, create nothing
                return;
              }
              SummaryState skipped = opt.get();
              SummaryState next =
                  skipped.toBuilder()
                      .skippedTicks(skipped.getSkippedTicks() + 1)
                      .lastSkippedAt(clock.get())
                      .build();
              ActionListener<java.util.Optional<SummaryState>> after =
                  ActionListener.wrap(r -> done.run(), e -> skipFailed(job, e, done));
              store.compareAndSet(next, after);
            },
            e -> skipFailed(job, e, done)));
  }

  private static void skipFailed(SummaryJob job, Exception e, Runnable done) {
    LOG.warn("could not record skipped tick id=" + job.getName(), e);
    done.run();
  }

  /**
   * The end of one tick. {@link #run} marks the tick finished. The permit, the in-flight mark and
   * the caller's {@code doneRaw} (which releases the job lock) are released only once the tick is
   * finished and no PPL call it started is still running, exactly once. A call that outlives
   * window_timeout therefore keeps the permit and the lock until it ends (G2).
   */
  private final class Tick implements Runnable {
    final String id;
    final Runnable doneRaw;
    final AtomicBoolean finished = new AtomicBoolean();
    final AtomicBoolean released = new AtomicBoolean();
    final AtomicInteger pplRunning = new AtomicInteger();
    volatile boolean holdsPermit;

    Tick(String id, Runnable doneRaw) {
      this.id = id;
      this.doneRaw = doneRaw;
    }

    @Override
    public void run() {
      finished.set(true);
      release();
    }

    void release() {
      if (finished.get() && pplRunning.get() == 0 && released.compareAndSet(false, true)) {
        if (holdsPermit) semaphore.release();
        inFlight.remove(id);
        doneRaw.run();
      }
    }
  }

  /** Runs due windows. Always calls {@code doneRaw} exactly once; never throws. */
  void tick(SummaryJob job, Runnable doneRaw) {
    if (!inFlight.add(job.getName())) {
      // The job lock expired while this node still runs the summary. Count the skip like a busy
      // lock and leave the running tick's permit and in-flight mark alone.
      onLockBusy(job);
      doneRaw.run();
      return;
    }
    Tick done = new Tick(job.getName(), doneRaw);
    try {
      Config cfg = config.get();
      if (!cfg.enabled()) {
        done.run();
        return;
      }
      if (semaphore instanceof ResizableSemaphore pool) pool.resize(cfg.maxConcurrentWindows());
      if (!semaphore.tryAcquire()) {
        // Summaries of one window size tick at the same instant, so a busy pool is the normal
        // case, not an overload: wait for a permit (bounded) rather than lose a whole window.
        waitForPermit(job, cfg, done, clock.get().plusMillis(permitWaitMillis(job)));
        return;
      }
      withPermit(job, cfg, done);
    } catch (RuntimeException e) {
      unexpected(job, e, done);
    }
  }

  /**
   * Whether the state doc belongs to the same create as the job doc. The job's {@code created_at}
   * is stamped on the state at create: it is already on the job doc the scheduler hands over, so no
   * extra read is needed, and a re-create gets a later value.
   */
  public static boolean sameSummary(SummaryJob job, SummaryState state) {
    return java.util.Objects.equals(job.getCreatedAt(), state.getJobCreatedAt());
  }

  /** How often a tick that is waiting for a permit tries again. */
  static final long PERMIT_RETRY_MILLIS = 200;

  /** How long a tick waits for a permit before it is skipped: half a window, at most a minute. */
  static long permitWaitMillis(SummaryJob job) {
    return Math.min(job.getWindowSeconds() * 1000 / 2, 60_000);
  }

  private void waitForPermit(SummaryJob job, Config cfg, Tick done, Instant deadline) {
    timeouts.schedule(
        () -> {
          try {
            if (semaphore.tryAcquire()) {
              withPermit(job, cfg, done);
            } else if (clock.get().isBefore(deadline)) {
              waitForPermit(job, cfg, done, deadline);
            } else {
              LOG.debug("summary tick skipped, no permit id={}", job.getName());
              recordSkip(job, done);
            }
          } catch (RuntimeException e) {
            unexpected(job, e, done);
          }
        },
        PERMIT_RETRY_MILLIS);
  }

  private void withPermit(SummaryJob job, Config cfg, Tick done) {
    try {
      done.holdsPermit = true;
      store.get(
          job.getName(),
          ActionListener.wrap(
              opt -> {
                // The API writes the state doc at create and deletes it with the job. No doc, or
                // a doc of another create (a delete and re-create while this tick waited or the
                // job doc it was given was stale), means this tick's summary is gone: stop.
                if (opt.isEmpty() || !sameSummary(job, opt.get())) {
                  LOG.debug(
                      "summary tick dropped, summary deleted or replaced id={}", job.getName());
                  done.run();
                } else {
                  start(job, cfg, opt.get(), done);
                }
              },
              e -> unexpected(job, e, done)));
    } catch (RuntimeException e) {
      unexpected(job, e, done);
    }
  }

  private static void unexpected(SummaryJob job, Exception e, Runnable done) {
    LOG.error("summary tick failed unexpectedly id=" + job.getName(), e);
    done.run();
  }

  private void start(SummaryJob job, Config cfg, SummaryState state, Tick done) {
    try {
      if (!SummaryState.RUNNING.equals(state.getState())) {
        done.run();
        return;
      }
      Instant now = clock.get();
      WindowPlan plan;
      try {
        plan = windows.plan(job, state.getCheckpoint(), now, cfg.maxWindowsPerRun());
      } catch (IllegalStateException ex) { // e.g. a checkpoint off the window grid
        fail(job, cfg, state, state.getCheckpoint(), WINDOW_FAILED, ex.getMessage(), true, done);
        return;
      }
      if (plan.starts().isEmpty()) {
        done.run();
        return;
      }
      String identityProblem = identityProblem(job);
      if (identityProblem != null) {
        fail(job, cfg, state, plan.starts().get(0), IDENTITY_MISSING, identityProblem, true, done);
        return;
      }
      // The target may have been deleted and created again by another summary (or by hand):
      // never write into an index this summary doesn't own. Checked before the first window here
      // and before each later one in runWindow; a missing target keeps the window-failure path
      // (collect reports it).
      checkOwner(
          job,
          cfg,
          state,
          plan.starts().get(0),
          done,
          () -> begin(job, cfg, state, plan, now, done));
    } catch (RuntimeException e) {
      unexpected(job, e, done);
    }
  }

  /** Runs {@code ok} if the target is this summary's (or absent); else fails the summary. */
  private void checkOwner(
      SummaryJob job, Config cfg, SummaryState state, Instant window, Tick done, Runnable ok) {
    targetOwners.owner(
        job.getTarget(),
        ActionListener.wrap(
            owner -> {
              if (!owner.unchecked()
                  && !owner.missing()
                  && !job.getName().equals(owner.summaryId())) {
                fail(
                    job,
                    cfg,
                    state,
                    window,
                    TARGET_CONFLICT,
                    "the target ["
                        + job.getTarget()
                        + "] no longer belongs to this summary ("
                        + (owner.summaryId() == null
                            ? "it has no owner"
                            : "it was created again by summary [" + owner.summaryId() + "]")
                        + "); nothing more was written. Delete this summary, or the target, and"
                        + " create it again",
                    true,
                    done);
                return;
              }
              ok.run();
            },
            e ->
                fail(
                    job,
                    cfg,
                    state,
                    window,
                    WINDOW_FAILED,
                    "could not read the target's owner: " + reasonOf(e),
                    false,
                    done)));
  }

  private void begin(
      SummaryJob job, Config cfg, SummaryState state, WindowPlan plan, Instant now, Tick done) {
    store.compareAndSet(
        withSkips(job, state, state.toBuilder()).currentRunStartedAt(now).build(),
        ActionListener.wrap(
            won -> {
              if (won.isEmpty()) {
                done.run(); // another runner owns this summary right now
                return;
              }
              runWindow(job, cfg, won.get(), plan.starts(), 0, now, 0, 0, done);
            },
            e -> unexpected(job, e, done)));
  }

  /** Who owns a target index, by its {@code _meta.ppl_summary_id}. */
  public record TargetOwner(boolean missing, String summaryId, boolean unchecked) {
    public static final TargetOwner MISSING = new TargetOwner(true, null, false);
    static final TargetOwner UNCHECKED = new TargetOwner(false, null, true);

    public static TargetOwner of(String summaryId) {
      return new TargetOwner(false, summaryId, false);
    }
  }

  /** Reads a target's owner. */
  public interface TargetOwners {
    void owner(String index, ActionListener<TargetOwner> listener);
  }

  /**
   * Reads the target's {@code _meta} in the node's own (stashed) context: the result never leaves
   * the runner, and the creator may hold write but not mappings/get. An alias reads as unowned.
   */
  static TargetOwners clientTargetOwners(Client client, ThreadContext tc) {
    return (index, listener) -> {
      ActionListener<TargetOwner> restoring =
          new org.opensearch.action.support.ContextPreservingActionListener<>(
              tc.newRestorableContext(false), listener);
      try (ThreadContext.StoredContext ignored = tc.stashContext()) {
        client
            .admin()
            .indices()
            .getMappings(
                new org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest()
                    .indices(index),
                ActionListener.wrap(
                    r -> {
                      org.opensearch.cluster.metadata.MappingMetadata m = r.mappings().get(index);
                      if (m == null) {
                        restoring.onResponse(
                            r.mappings().isEmpty() ? TargetOwner.MISSING : TargetOwner.of(null));
                        return;
                      }
                      Object meta = m.sourceAsMap().get("_meta");
                      Object id =
                          meta instanceof java.util.Map<?, ?> mm ? mm.get("ppl_summary_id") : null;
                      restoring.onResponse(TargetOwner.of(id == null ? null : id.toString()));
                    },
                    e -> {
                      if (org.opensearch.ExceptionsHelper.unwrapCause(e)
                          instanceof org.opensearch.index.IndexNotFoundException) {
                        restoring.onResponse(TargetOwner.MISSING);
                      } else {
                        restoring.onFailure(e);
                      }
                    }));
      }
    };
  }

  /** Set by {@link #init}; tests set their own. Unset, the check is skipped. */
  TargetOwners targetOwners = (index, l) -> l.onResponse(TargetOwner.UNCHECKED);

  /**
   * Null when the run may proceed. A missing identity on a secured cluster fails open, so refuse.
   */
  private String identityProblem(SummaryJob job) {
    if (!securityInstalled.getAsBoolean()) return null;
    if (job.getRunAsUser() == null) {
      return "the summary has no stored creator and the security plugin is enabled";
    }
    if (job.getRunAsRoles() == null || job.getRunAsRoles().isEmpty()) {
      return "the summary's creator has no stored roles and the security plugin is enabled";
    }
    return null;
  }

  private void runWindow(
      SummaryJob job,
      Config cfg,
      SummaryState state,
      List<Instant> starts,
      int i,
      Instant runStart,
      int completed,
      long rows,
      Tick done) {
    if (i > 0) {
      // The first window was just checked by start(); check again before every later one, so a
      // target taken over mid-run gets no more rows. One mapping read per window.
      checkOwner(
          job,
          cfg,
          state,
          starts.get(i),
          done,
          () -> runCheckedWindow(job, cfg, state, starts, i, runStart, completed, rows, done));
      return;
    }
    runCheckedWindow(job, cfg, state, starts, i, runStart, completed, rows, done);
  }

  private void runCheckedWindow(
      SummaryJob job,
      Config cfg,
      SummaryState state,
      List<Instant> starts,
      int i,
      Instant runStart,
      int completed,
      long rows,
      Tick done) {
    Instant s = starts.get(i);
    Instant e = s.plusSeconds(job.getWindowSeconds());
    long t0 = clock.get().toEpochMilli();
    String ppl;
    try {
      ppl = rewriter.rewrite(job, s, e);
    } catch (RuntimeException ex) {
      fail(job, cfg, state, s, WINDOW_FAILED, "rewrite failed: " + ex.getMessage(), false, done);
      return;
    }
    execute(
        job,
        cfg,
        new WindowRequest(ppl, s, e, job.getTimeField()),
        done,
        ActionListener.wrap(
            written -> {
              if (written.isEmpty()) {
                fail(
                    job,
                    cfg,
                    state,
                    s,
                    COLLECT_RESULT_MISSING,
                    "the PPL result has no collect.rows_written",
                    false,
                    done);
              } else {
                succeeded(
                    job,
                    cfg,
                    state,
                    starts,
                    i,
                    runStart,
                    completed + 1,
                    rows + written.getAsLong(),
                    written.getAsLong(),
                    t0,
                    done);
              }
            },
            ex -> {
              LOG.warn("summary window exception id={} chain={}", job.getName(), chain(ex));
              fail(job, cfg, state, s, typeOf(ex), reasonOf(ex), false, done);
            }));
  }

  private static String chain(Throwable e) {
    StringBuilder b = new StringBuilder();
    for (Throwable t = e; t != null && b.length() < 500; t = t.getCause()) {
      if (b.length() > 0) b.append(" <- ");
      b.append(t.getClass().getName());
    }
    return b.toString();
  }

  private void succeeded(
      SummaryJob job,
      Config cfg,
      SummaryState state,
      List<Instant> starts,
      int i,
      Instant runStart,
      int completed,
      long rows,
      long windowRows,
      long windowStartedMs,
      Tick done) {
    Instant now = clock.get();
    Instant end = starts.get(i).plusSeconds(job.getWindowSeconds());
    // Run budget (G1): never start a new window once the run has used one window span of time.
    boolean more =
        i + 1 < starts.size()
            && now.toEpochMilli() - runStart.toEpochMilli() < job.getWindowSeconds() * 1000;
    SummaryState.SummaryStateBuilder nextBuilder =
        withSkips(job, state, state.toBuilder())
            .checkpoint(end)
            .consecutiveFailures(0)
            .emptyWindowsStreak(windowRows == 0 ? state.getEmptyWindowsStreak() + 1 : 0)
            .lastError(null)
            .currentRunStartedAt(more ? runStart : null);
    if (!more) {
      // last_run describes a finished run, so a window in the middle of a run must not write it.
      nextBuilder.lastRun(
          SummaryState.LastRun.builder()
              .startedAt(runStart)
              .finishedAt(now)
              .windowsCompleted(completed)
              .rowsWritten(rows)
              .tookMs(now.toEpochMilli() - runStart.toEpochMilli())
              .build());
    }
    SummaryState next = nextBuilder.build();
    store.compareAndSet(
        next,
        ActionListener.wrap(
            won -> {
              if (won.isEmpty()) {
                // Another runner advanced the state. Its write wins; ids are deterministic.
                LOG.info("summary lost the checkpoint race id={}", job.getName());
                done.run();
              } else if (more) {
                runWindow(job, cfg, won.get(), starts, i + 1, runStart, completed, rows, done);
              } else {
                done.run();
              }
            },
            // The window is written but its checkpoint is not. Record a failure so it shows in the
            // status; the next run redoes the window. If this write fails too, only the log is
            // left.
            ex -> {
              LOG.warn("summary checkpoint write failed id=" + job.getName(), ex);
              fail(job, cfg, state, starts.get(i), STATE_WRITE_FAILED, reasonOf(ex), false, done);
            }));
  }

  /** The least time a summary must fail continuously before it stops itself. */
  static final long MIN_FAILING_SECONDS = 5 * 3600;

  /**
   * Whether {@code failures} failed runs in a row span at least {@code max(5h, 5 * interval)}. The
   * job runs once per window, so each failed run stands for one window of time. Retrying at that
   * cadence is the whole backoff, and a failure of any kind, restarts and 429s included, counts the
   * same. shortcut: counted in runs, so runs skipped while one is in flight stretch the time.
   */
  static boolean failedLongEnough(int failures, long windowSeconds) {
    return (long) failures * windowSeconds >= Math.max(MIN_FAILING_SECONDS, 5 * windowSeconds);
  }

  private void fail(
      SummaryJob job,
      Config cfg,
      SummaryState state,
      Instant windowStart,
      String type,
      String reason,
      boolean stopNow,
      Tick done) {
    int failures = state.getConsecutiveFailures() + 1;
    boolean stop = stopNow || failedLongEnough(failures, job.getWindowSeconds());
    LOG.error(
        "summary window failed id={} window_start={} type={} failures={} stop={} reason={}",
        job.getName(),
        windowStart,
        type,
        failures,
        stop,
        reason);
    SummaryState next =
        withSkips(job, state, state.toBuilder())
            .consecutiveFailures(failures)
            .state(stop ? SummaryState.FAILED : state.getState())
            .currentRunStartedAt(null)
            .lastError(
                SummaryState.LastError.builder()
                    .at(clock.get())
                    .windowStart(windowStart)
                    .type(type)
                    .reason(reason)
                    .build())
            .build();
    store.compareAndSet(
        next,
        ActionListener.wrap(
            won -> {
              if (won.isPresent() && stop) {
                store.disableJob(
                    job.getName(),
                    ActionListener.wrap(
                        r -> done.run(),
                        ex -> {
                          LOG.error("could not disable failed summary id=" + job.getName(), ex);
                          done.run();
                        }));
              } else {
                done.run();
              }
            },
            ex -> unexpected(job, ex, done)));
  }

  private static String typeOf(Exception e) {
    if (e instanceof WindowTimeoutException) return WINDOW_TIMEOUT;
    for (Throwable t = e; t != null; t = t.getCause()) {
      // A read 403 is a security exception; collect reports a write 403 as a status exception.
      if (t instanceof org.opensearch.OpenSearchException oe
          && oe.status() == RestStatus.FORBIDDEN) {
        return WINDOW_FORBIDDEN;
      }
    }
    return WINDOW_FAILED;
  }

  /** "a.b.SomeException: " prefixes, which a wrapper adds with {@code new X(cause)}. */
  private static final java.util.regex.Pattern CLASS_PREFIX =
      java.util.regex.Pattern.compile("(?:[a-z_][\\w$]*\\.)+[A-Z][\\w$]*(?:Exception|Error): ");

  /** The opening of OpenSearch's "SomeException[message]" rendering of a bulk item failure. */
  private static final java.util.regex.Pattern WRAPPED =
      java.util.regex.Pattern.compile("\\b[A-Z][\\w$]*Exception\\[");

  /** OpenSearch's "; nested: ..." tail, which repeats the cause. */
  private static final java.util.regex.Pattern NESTED =
      java.util.regex.Pattern.compile(";\\s*nested: .*$", java.util.regex.Pattern.DOTALL);

  /**
   * The failure message without Java class names. shortcut: text-based, so a user value that looks
   * like "a.b.Cls: " or "XException[...]" is shortened too; upgrade to reading the bulk item's
   * cause message when collect exposes it.
   */
  static String reasonOf(Exception e) {
    String m = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    m = NESTED.matcher(m).replaceFirst("");
    java.util.regex.Matcher wrapped = WRAPPED.matcher(m);
    while (wrapped.find()) {
      int close = matchingBracket(m, wrapped.end() - 1);
      if (close < 0) break; // unbalanced: leave the rest as it is
      m =
          m.substring(0, wrapped.start())
              + m.substring(wrapped.end(), close)
              + m.substring(close + 1);
      wrapped = WRAPPED.matcher(m);
    }
    m = CLASS_PREFIX.matcher(m).replaceAll("");
    return m.length() > 1000 ? m.substring(0, 1000) : m;
  }

  /** The index of the ']' that closes the '[' at {@code open}, or -1. */
  private static int matchingBracket(String s, int open) {
    int depth = 0;
    for (int i = open; i < s.length(); i++) {
      if (s.charAt(i) == '[') depth++;
      else if (s.charAt(i) == ']' && --depth == 0) return i;
    }
    return -1;
  }

  private static final class WindowTimeoutException extends RuntimeException {
    WindowTimeoutException(long millis) {
      super("window exceeded window_timeout of " + millis + " ms");
    }
  }

  // ---- identity + one PPL call -------------------------------------------------------------

  /**
   * Runs the PPL call as the stored creator. Without injection, a call from the scheduler thread on
   * a secured cluster runs with no user and skips the privilege check, so the injection is not
   * optional (summaries-kernel-v1 §5). Completes {@code listener} at most once, on a stashed
   * context, so the injected roles don't leak into the state writes or the next window.
   */
  private void execute(
      SummaryJob job,
      Config cfg,
      WindowRequest req,
      Tick tick,
      ActionListener<OptionalLong> listener) {
    AtomicBoolean answered = new AtomicBoolean();
    Runnable[] cancelTimeout = {() -> {}};
    ActionListener<OptionalLong> once =
        ActionListener.wrap(
            r -> {
              if (answered.compareAndSet(false, true)) {
                cancelTimeout[0].run();
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                  listener.onResponse(r);
                }
              }
            },
            e -> {
              if (answered.compareAndSet(false, true)) {
                cancelTimeout[0].run();
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                  listener.onFailure(e);
                }
              }
            });
    // The PPL call is "running" until the executor answers, whatever the window's outcome was.
    AtomicBoolean pplEnded = new AtomicBoolean();
    ActionListener<OptionalLong> ended =
        ActionListener.wrap(
            r -> {
              pplEnded(tick, pplEnded);
              once.onResponse(r);
              tick.release();
            },
            e -> {
              pplEnded(tick, pplEnded);
              once.onFailure(e);
              tick.release();
            });
    AtomicBoolean timedOut = new AtomicBoolean();
    AtomicReference<Runnable> cancel = new AtomicReference<>(() -> {});
    cancelTimeout[0] =
        timeouts.schedule(
            () -> {
              timedOut.set(true);
              once.onFailure(new WindowTimeoutException(cfg.windowTimeoutMillis()));
              cancel.get().run(); // stop the query; the permit and lock wait for it to end
            },
            cfg.windowTimeoutMillis());
    tick.pplRunning.incrementAndGet();
    try (ThreadContext.StoredContext ignored = threadContext.stashContext();
        InjectSecurity inject = new InjectSecurity(job.getName(), Settings.EMPTY, threadContext)) {
      if (securityInstalled.getAsBoolean()) {
        inject.injectRoles(job.getRunAsRoles());
        inject.injectUserInfo(
            new User(
                job.getRunAsUser(),
                nonNull(job.getRunAsBackendRoles()),
                job.getRunAsRoles(),
                java.util.Map.of(),
                job.getRunAsTenant()));
      }
      Runnable canceller = executor.execute(req, ended);
      cancel.set(canceller);
      if (timedOut.get()) canceller.run(); // the timeout fired before the handle existed
    } catch (RuntimeException e) {
      pplEnded(tick, pplEnded);
      once.onFailure(e);
    }
  }

  private static void pplEnded(Tick tick, AtomicBoolean ended) {
    if (ended.compareAndSet(false, true)) tick.pplRunning.decrementAndGet();
  }

  private static List<String> nonNull(List<String> l) {
    return l == null ? List.of() : l;
  }

  // ---- production PPL executor ---------------------------------------------------------------

  /** Calls PPL on the node client and reads {@code collect.rows_written} from the JSON result. */
  static final class ClientExecutor implements PplExecutor {
    private final Client client;

    ClientExecutor(Client client) {
      this.client = client;
    }

    @Override
    public Runnable execute(WindowRequest request, ActionListener<OptionalLong> listener) {
      TransportPPLQueryRequest req =
          new TransportPPLQueryRequest(request.ppl(), request.toJson(), "/_plugins/_ppl");
      ActionListener<TransportPPLQueryResponse> answer =
          ActionListener.wrap(
              resp -> {
                try {
                  listener.onResponse(rowsWritten(resp.getResult()));
                } catch (RuntimeException e) {
                  listener.onFailure(e);
                }
              },
              listener::onFailure);
      if (!(client instanceof NodeClient nodeClient)) {
        client.execute(PPLQueryAction.INSTANCE, req, answer);
        return () -> {}; // shortcut: only a NodeClient exposes the task; none in production else
      }
      Task task = nodeClient.executeLocally(PPLQueryAction.INSTANCE, req, answer);
      TaskId taskId = new TaskId(nodeClient.getLocalNodeId(), task.getId());
      return () -> {
        try (ThreadContext.StoredContext ignored =
            nodeClient.threadPool().getThreadContext().stashContext()) {
          nodeClient
              .admin()
              .cluster()
              .cancelTasks(
                  new CancelTasksRequest()
                      .setTaskId(taskId)
                      .setReason("ppl summary window_timeout"),
                  ActionListener.wrap(
                      r -> LOG.info("cancelled summary PPL task {}", taskId),
                      e -> LOG.warn("could not cancel summary PPL task " + taskId, e)));
        }
      };
    }
  }

  /** {@code rows_written} of a collect result, empty if the result is not one (K1 §7 item 4). */
  static OptionalLong rowsWritten(String resultJson) {
    JSONObject result = new JSONObject(resultJson);
    JSONObject collect = result.optJSONObject("collect");
    if (collect != null && collect.has("rows_written")) {
      return OptionalLong.of(collect.getLong("rows_written"));
    }
    // What K1 (collect-5605) returns today: one row whose schema has a rows_written column.
    org.json.JSONArray schema = result.optJSONArray("schema");
    org.json.JSONArray rows = result.optJSONArray("datarows");
    if (schema == null || rows == null || rows.length() != 1) return OptionalLong.empty();
    for (int c = 0; c < schema.length(); c++) {
      if ("rows_written".equals(schema.getJSONObject(c).optString("name"))) {
        return OptionalLong.of(rows.getJSONArray(0).getLong(c));
      }
    }
    return OptionalLong.empty();
  }

  // ---- production wiring ------------------------------------------------------------------

  /** The core track's planner, the one the API's {@code windows_behind} uses. */
  static WindowPlan defaultWindows(SummaryJob job, Instant checkpoint, Instant now, int max) {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            Duration.ofSeconds(job.getWindowSeconds()),
            job.getStartTime(),
            checkpoint,
            now,
            Duration.ofSeconds(job.getDelaySeconds()),
            max);
    return new WindowPlan(plan.due(), (int) Math.min(plan.windowsBehind(), Integer.MAX_VALUE));
  }

  /**
   * The core track's rewriter over the stored query. The query is validated again, so a job that no
   * longer passes (a rule tightened in an upgrade) fails its window with the reasons.
   */
  static String defaultRewrite(SummaryJob job, Instant start, Instant end) {
    SummaryQueryValidator.Result r =
        SummaryQueryValidator.validate(job.getQuery(), job.getTarget());
    if (!r.valid()) {
      throw new IllegalStateException(
          "the stored query no longer validates: "
              + r.violations().stream()
                  .map(v -> v.rule() + ": " + v.reason())
                  .collect(Collectors.joining("; ")));
    }
    return WindowQueryRewriter.rewrite(r.query(), start, job.getTarget()).query();
  }
}
