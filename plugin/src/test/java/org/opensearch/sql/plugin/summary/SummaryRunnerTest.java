/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Before;
import org.junit.Test;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.sql.plugin.summary.SummaryRunner.Config;
import org.opensearch.sql.plugin.summary.SummaryRunner.WindowRequest;

public class SummaryRunnerTest {
  static final Instant START = Instant.parse("2026-11-23T00:00:00Z");
  static final Instant NOW = Instant.parse("2026-11-23T00:20:00Z");
  // W=5m, delay=2m, now=00:20 => due: 00:00, 00:05, 00:10 (00:15 ends at 00:20 > 00:18)
  static final Instant W0 = START;
  static final Instant W1 = START.plusSeconds(300);
  static final Instant W2 = START.plusSeconds(600);
  static final String INJECTED_ROLES = "opendistro_security_injected_roles";

  /** In-memory store with real compare-and-set semantics. */
  static class FakeStore implements SummaryStateStore {
    final Map<String, SummaryState> docs = new HashMap<>();
    final Set<String> disabled = new HashSet<>();
    final List<SummaryState> writes = new ArrayList<>();
    long seq = 0;
    ThreadContext tc;
    final List<Object> rolesAtWrite = new ArrayList<>();
    boolean loseNextCas;
    boolean errorNextCas;
    int casLost;

    @Override
    public void get(String id, ActionListener<Optional<SummaryState>> l) {
      l.onResponse(Optional.ofNullable(docs.get(id)));
    }

    @Override
    public void create(SummaryState s, ActionListener<Optional<SummaryState>> l) {
      if (docs.containsKey(s.getId())) {
        l.onResponse(Optional.empty());
        return;
      }
      l.onResponse(Optional.of(put(s)));
    }

    @Override
    public void compareAndSet(SummaryState next, ActionListener<Optional<SummaryState>> l) {
      SummaryState cur = docs.get(next.getId());
      if (errorNextCas) {
        errorNextCas = false;
        l.onFailure(new RuntimeException("state write rejected: cluster_block_exception"));
        return;
      }
      if (loseNextCas || cur == null || cur.getSeqNo() != next.getSeqNo()) {
        loseNextCas = false;
        casLost++;
        l.onResponse(Optional.empty());
        return;
      }
      writes.add(next);
      if (tc != null) rolesAtWrite.add(tc.getTransient(INJECTED_ROLES));
      l.onResponse(Optional.of(put(next)));
    }

    SummaryState put(SummaryState s) {
      SummaryState stored = s.toBuilder().seqNo(++seq).primaryTerm(1).build();
      docs.put(s.getId(), stored);
      return stored;
    }

    @Override
    public void disableJob(String id, ActionListener<Void> l) {
      disabled.add(id);
      l.onResponse(null);
    }
  }

  /** Records each call and answers from a script. */
  static class FakeExecutor implements SummaryRunner.PplExecutor {
    final List<WindowRequest> calls = new ArrayList<>();
    final List<String> rolesSeen = new ArrayList<>();
    final List<Object> userInfoSeen = new ArrayList<>();
    final List<Object> outcomes = new ArrayList<>(); // OptionalLong or Exception
    boolean hang;
    int cancelled;
    ActionListener<OptionalLong> lastListener;
    final List<ActionListener<OptionalLong>> listeners = new ArrayList<>();
    Runnable onCall = () -> {};
    ThreadContext tc;

    @Override
    @SuppressWarnings("unchecked")
    public Runnable execute(WindowRequest req, ActionListener<OptionalLong> l) {
      calls.add(req);
      rolesSeen.add(tc.getTransient(INJECTED_ROLES));
      userInfoSeen.add(tc.getTransient("_opendistro_security_user_info"));
      onCall.run();
      lastListener = l;
      if (hang) {
        listeners.add(l);
        return () -> cancelled++;
      }
      Object o = outcomes.isEmpty() ? OptionalLong.of(5) : outcomes.remove(0);
      if (o instanceof Exception e) l.onFailure(e);
      else l.onResponse((OptionalLong) o);
      return () -> cancelled++;
    }
  }

  FakeStore store;
  FakeExecutor executor;
  ThreadContext tc;
  AtomicReference<Instant> clock;
  AtomicBoolean secured;
  Config config;
  Semaphore semaphore;
  List<Runnable> timeouts;
  boolean[] timeoutCancelled;
  SummaryRunner runner;

  @Before
  public void setUp() {
    store = new FakeStore();
    executor = new FakeExecutor();
    tc = new ThreadContext(Settings.EMPTY);
    executor.tc = tc;
    store.tc = tc;
    clock = new AtomicReference<>(NOW);
    secured = new AtomicBoolean(false);
    config = new Config(true, 12, 300_000, 2);
    semaphore = new Semaphore(2);
    timeouts = new ArrayList<>();
    // The API writes the state doc at create; the runner never creates one.
    store.put(SummaryState.builder().id("s").build());
    runner =
        new SummaryRunner(
            store,
            executor,
            tc,
            () -> config,
            SummaryRunner::defaultWindows,
            SummaryRunner::defaultRewrite,
            secured::get,
            clock::get,
            (task, millis) -> {
              timeouts.add(task);
              return () -> {};
            },
            semaphore);
  }

  static SummaryJob.SummaryJobBuilder jobBuilder() {
    return SummaryJob.builder()
        .name("s")
        .enabled(true)
        .query(
            "source=logs-* | where status >= 500 | stats count() as total by span(ts, 5m) as w,"
                + " svc")
        .target("summary-out")
        .timeField("ts")
        .groupBy(List.of("w", "svc"))
        .windowSeconds(300)
        .delaySeconds(120)
        .startTime(START)
        .runAsUser("alice")
        .runAsRoles(List.of("logs_reader"))
        .runAsBackendRoles(List.of("backend_x"));
  }

  SummaryJob job() {
    return jobBuilder().build();
  }

  /** A tick with no permit free, run past its wait. */
  void tick2AfterWait() {
    AtomicBoolean done = new AtomicBoolean();
    runner.tick(job(), () -> done.set(true));
    clock.set(clock.get().plusSeconds(600)); // past the wait
    runRetries();
    assertTrue("tick must always finish", done.get());
  }

  void tick(SummaryJob job) {
    AtomicBoolean done = new AtomicBoolean();
    runner.tick(job, () -> done.set(true));
    assertTrue("tick must always finish", done.get());
  }

  SummaryState state() {
    return store.docs.get("s");
  }

  // ---- success ---------------------------------------------------------------------------

  @Test
  public void successAdvancesTheCheckpointOverEveryDueWindowOldestFirst() {
    tick(job());

    assertEquals(3, executor.calls.size());
    assertEquals(List.of(W0, W1, W2), executor.calls.stream().map(c -> c.start()).toList());
    assertEquals(W2.plusSeconds(300), state().getCheckpoint());
    assertEquals(0, state().getConsecutiveFailures());
    assertNull(state().getLastError());
    assertNull("run is over", state().getCurrentRunStartedAt());
    assertEquals(3, state().getLastRun().getWindowsCompleted());
    assertEquals(15, state().getLastRun().getRowsWritten());
    assertEquals(SummaryState.RUNNING, state().getState());
    assertEquals(2, semaphore.availablePermits());
  }

  /** A summary that never matches a row (e.g. keyword compared to an int) must say so in state. */
  @Test
  public void emptyWindowsStreakCountsTrailingZeroRowWindows() {
    executor.outcomes.addAll(List.of(OptionalLong.of(5), OptionalLong.of(0), OptionalLong.of(0)));
    tick(job());
    assertEquals(2, state().getEmptyWindowsStreak());
  }

  @Test
  public void aNonEmptyWindowResetsTheEmptyWindowsStreak() {
    executor.outcomes.addAll(List.of(OptionalLong.of(0), OptionalLong.of(0), OptionalLong.of(5)));
    tick(job());
    assertEquals(0, state().getEmptyWindowsStreak());
  }

  @Test
  public void emptyWindowsStreakCarriesAcrossRuns() {
    executor.outcomes.addAll(List.of(OptionalLong.of(0), OptionalLong.of(0), OptionalLong.of(0)));
    tick(job());
    assertEquals(3, state().getEmptyWindowsStreak());
    clock.set(NOW.plusSeconds(300));
    executor.outcomes.add(OptionalLong.of(0));
    tick(job());
    assertEquals(4, state().getEmptyWindowsStreak());
  }

  @Test
  public void checkpointIsOnlyWrittenAfterThatWindowSucceeded() {
    // The checkpoint visible when window N runs must be the end of window N-1.
    List<Instant> seen = new ArrayList<>();
    executor.onCall = () -> seen.add(state() == null ? null : state().getCheckpoint());

    tick(job());

    assertEquals(java.util.Arrays.asList(null, W1, W2), seen);
  }

  @Test
  public void resumesFromTheStoredCheckpoint() {
    tick(job());
    executor.calls.clear();
    clock.set(NOW.plusSeconds(600)); // two more windows are due: 00:15 and 00:20

    tick(job());

    assertEquals(
        List.of(START.plusSeconds(900), START.plusSeconds(1200)),
        executor.calls.stream().map(c -> c.start()).toList());
  }

  @Test
  public void noDueWindowMeansNoCallAndNoWrite() {
    clock.set(START.plusSeconds(60));

    tick(job());

    assertTrue(executor.calls.isEmpty());
    assertTrue(store.writes.isEmpty());
  }

  @Test
  public void maxWindowsPerRunCapsCatchUp() {
    config = new Config(true, 2, 300_000, 2);

    tick(job());

    assertEquals(2, executor.calls.size());
    assertEquals(W1.plusSeconds(300), state().getCheckpoint());
  }

  @Test
  public void killSwitchMakesTheRunnerANoOp() {
    config = new Config(false, 12, 300_000, 2);

    tick(job());

    assertTrue(executor.calls.isEmpty());
    assertTrue("nothing written", store.writes.isEmpty());
  }

  @Test
  public void aStoppedOrFailedSummaryDoesNotRun() {
    store.docs.put("s", SummaryState.builder().id("s").state(SummaryState.FAILED).seqNo(1).build());

    tick(job());

    assertTrue(executor.calls.isEmpty());
  }

  // ---- failure ---------------------------------------------------------------------------

  @Test
  public void lastErrorReasonDropsTheExceptionClassName() {
    // A wrapper built with `new RuntimeException(cause)` has the message "<class>: <message>".
    executor.outcomes.add(
        new RuntimeException(
            new IllegalStateException(
                "org.opensearch.ingest.common.FailProcessorException: nope")));

    tick(job());

    assertEquals("nope", state().getLastError().getReason());
  }

  @Test
  public void collectFailureKeepsTheCheckpointAndRecordsLastError() {
    executor.outcomes.add(OptionalLong.of(5));
    executor.outcomes.add(new RuntimeException("bulk item failed: mapper_parsing_exception"));

    tick(job());

    assertEquals("later windows are not attempted: no gaps", 2, executor.calls.size());
    assertEquals(W1, state().getCheckpoint());
    assertEquals(1, state().getConsecutiveFailures());
    assertEquals(SummaryState.RUNNING, state().getState());
    SummaryState.LastError e = state().getLastError();
    assertEquals(W1, e.getWindowStart());
    assertEquals("window_failed", e.getType());
    assertTrue(e.getReason().contains("mapper_parsing_exception"));
    assertNotNull(e.getAt());
    assertNull(state().getCurrentRunStartedAt());
    assertFalse(store.disabled.contains("s"));
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void aFailureThenASuccessResetsTheCounterAndClearsTheError() {
    executor.outcomes.add(new RuntimeException("boom"));
    tick(job());
    assertEquals(1, state().getConsecutiveFailures());

    tick(job());

    assertEquals(0, state().getConsecutiveFailures());
    assertNull(state().getLastError());
    assertEquals(W2.plusSeconds(300), state().getCheckpoint());
  }

  /** Fails {@code n} ticks of {@code job} in a row, answering the state after each. */
  private void failTicks(SummaryJob job, int n) {
    clock.set(START.plusSeconds(10 * 86_400L)); // a window of every size is due
    for (int i = 1; i <= n; i++) {
      executor.outcomes.add(new RuntimeException("boom " + i));
      tick(job);
    }
  }

  @Test
  public void anHourlySummaryFailsAfterFiveHoursOfFailures() {
    SummaryJob hourly = jobBuilder().windowSeconds(3600).build();
    failTicks(hourly, 4);
    assertEquals(SummaryState.RUNNING, state().getState());
    assertFalse(store.disabled.contains("s"));

    failTicks(hourly, 1);

    assertEquals(5, state().getConsecutiveFailures());
    assertEquals(SummaryState.FAILED, state().getState());
    assertTrue(store.disabled.contains("s"));
    assertNull("checkpoint never moved", state().getCheckpoint());
  }

  @Test
  public void aFiveMinuteSummaryKeepsRetryingForFiveHoursBeforeItFails() {
    // 60 runs of 5 minutes is the 5 hours; the old count of 5 failures was 25 minutes.
    failTicks(job(), 59);
    assertEquals(SummaryState.RUNNING, state().getState());
    assertFalse(store.disabled.contains("s"));

    failTicks(job(), 1);

    assertEquals(60, state().getConsecutiveFailures());
    assertEquals(SummaryState.FAILED, state().getState());
    assertTrue(store.disabled.contains("s"));
  }

  @Test
  public void aDailySummaryFailsAfterFiveDaysOfFailures() {
    SummaryJob daily = jobBuilder().windowSeconds(86_400).build();
    failTicks(daily, 4);
    assertEquals(SummaryState.RUNNING, state().getState());

    failTicks(daily, 1);

    assertEquals(SummaryState.FAILED, state().getState());
  }

  @Test
  public void aForbiddenWindowIsReportedAsForbidden() {
    executor.outcomes.add(
        new OpenSearchSecurityException(
            "no permissions for [indices:data/read/search]",
            org.opensearch.core.rest.RestStatus.FORBIDDEN));

    tick(job());

    assertEquals("window_forbidden", state().getLastError().getType());
    assertEquals(1, state().getConsecutiveFailures());
  }

  @Test
  public void reasonOfKeepsTextAfterTheWrappedMessage() {
    assertEquals(
        "First failure: [400] failed to parse field [c] of type [long] while writing [sum-x]",
        SummaryRunner.reasonOf(
            new RuntimeException(
                "First failure: [400] MapperParsingException[failed to parse field [c] of type"
                    + " [long]] while writing [sum-x]")));
    assertEquals(
        "value for field org.acme.Thing: 42 rejected",
        SummaryRunner.reasonOf(
            new RuntimeException("value for field org.acme.Thing: 42 rejected")));
  }

  @Test
  public void collectWrite403IsWindowForbidden() {
    // collect reports a failed bulk item as a status exception carrying the item's status.
    executor.outcomes.add(
        new RuntimeException(
            new org.opensearch.OpenSearchStatusException(
                "collect failed: rows_written=0 rows_failed=1 (of 1 in the failing bulk write to"
                    + " [t]). First failure: [FORBIDDEN] no permissions for"
                    + " [indices:data/write/bulk[s]]",
                org.opensearch.core.rest.RestStatus.FORBIDDEN)));

    tick(job());

    assertEquals("window_forbidden", state().getLastError().getType());
  }

  @Test
  public void windowFailedReasonDropsExceptionClassNamesFromACollectBulkFailure() {
    executor.outcomes.add(
        new org.opensearch.OpenSearchStatusException(
            "collect failed: rows_written=0 rows_failed=1 (of 1 in the failing bulk write to"
                + " [sum-r14b]). First failure: [INTERNAL_SERVER_ERROR]"
                + " IngestProcessorException[org.opensearch.ingest.common.FailProcessorException:"
                + " qa target failure]; nested: FailProcessorException[qa target failure];",
            org.opensearch.core.rest.RestStatus.INTERNAL_SERVER_ERROR));

    tick(job());

    assertEquals(
        "collect failed: rows_written=0 rows_failed=1 (of 1 in the failing bulk write to"
            + " [sum-r14b]). First failure: [INTERNAL_SERVER_ERROR] qa target failure",
        state().getLastError().getReason());
  }

  @Test
  public void aForbiddenCauseUnderAWrapperIsStillReportedAsForbidden() {
    executor.outcomes.add(
        new RuntimeException(
            "query failed",
            new OpenSearchSecurityException(
                "no permissions for [indices:admin/mappings/get] and associated roles [r]",
                org.opensearch.core.rest.RestStatus.FORBIDDEN)));

    tick(job());

    assertEquals("window_forbidden", state().getLastError().getType());
  }

  @Test
  public void aWindowWithManyGroupsIsWrittenInFullNotFailedAsTruncated() {
    // collect is not capped by plugins.query.size_limit, so rows_written at or above it is real.
    executor.outcomes.add(OptionalLong.of(10_050));
    executor.outcomes.add(OptionalLong.of(9_999));

    tick(job());

    assertNull(state().getLastError());
    assertEquals(0, state().getConsecutiveFailures());
    assertEquals(W2.plusSeconds(300), state().getCheckpoint());
    assertEquals(3, executor.calls.size());
  }

  @Test
  public void aResponseWithoutACollectReportFailsTheWindow() {
    executor.outcomes.add(OptionalLong.empty());

    tick(job());

    assertEquals("collect_result_missing", state().getLastError().getType());
    assertNull(state().getCheckpoint());
  }

  @Test
  public void aWindowThatOutlivesTheTimeoutFailsAndALateAnswerIsIgnored() {
    executor.hang = true;
    AtomicBoolean done = new AtomicBoolean();
    runner.tick(job(), () -> done.set(true));
    assertFalse(done.get());
    assertEquals(1, timeouts.size());

    timeouts.get(0).run();

    assertEquals("window_timeout", state().getLastError().getType());
    assertEquals(1, state().getConsecutiveFailures());
    long writes = store.writes.size();
    executor.lastListener.onResponse(OptionalLong.of(5)); // the PPL answer arrives late
    assertEquals("late answer must not advance anything", writes, store.writes.size());
    assertNull(state().getCheckpoint());
    assertTrue(done.get());
    assertEquals(2, semaphore.availablePermits());
  }

  /** B5 (G2, kernel §4.6): the timeout must stop the query, and the permit and lock wait for it. */
  @Test
  public void windowTimeoutCancelsThePplTaskAndKeepsThePermitUntilItEnds() {
    executor.hang = true;
    AtomicBoolean done = new AtomicBoolean();
    runner.tick(job(), () -> done.set(true));

    timeouts.get(0).run(); // window_timeout fires

    assertEquals("the PPL task is cancelled", 1, executor.cancelled);
    assertEquals(
        "the query is still running: its permit stays held", 1, semaphore.availablePermits());
    assertFalse("and so does the job lock", done.get());
    assertEquals("window_timeout", state().getLastError().getType());

    executor.lastListener.onFailure(new RuntimeException("task cancelled")); // the query ends

    assertEquals(2, semaphore.availablePermits());
    assertTrue(done.get());
    assertEquals("the late failure is not a second failure", 1, state().getConsecutiveFailures());
  }

  /** B5: lock_duration is recomputed from window_timeout on every run, not frozen at create. */
  @Test
  public void jobLockIsAcquiredForTheWholeRunAtTheCurrentWindowTimeout() {
    config = new Config(true, 12, 600_000, 2); // 10 minutes
    org.opensearch.jobscheduler.spi.utils.LockService locks =
        org.mockito.Mockito.mock(org.opensearch.jobscheduler.spi.utils.LockService.class);
    org.opensearch.jobscheduler.spi.JobExecutionContext ctx =
        org.mockito.Mockito.mock(org.opensearch.jobscheduler.spi.JobExecutionContext.class);
    org.mockito.Mockito.when(ctx.getLockService()).thenReturn(locks);

    runner.runLocked(jobBuilder().lockDurationSeconds(360L).build(), ctx);

    org.mockito.ArgumentCaptor<org.opensearch.jobscheduler.spi.ScheduledJobParameter> acquired =
        org.mockito.ArgumentCaptor.forClass(
            org.opensearch.jobscheduler.spi.ScheduledJobParameter.class);
    org.mockito.Mockito.verify(locks)
        .acquireLock(
            acquired.capture(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any());
    assertEquals(
        "wait 60 + window 300 + timeout 600 + 60",
        1020L,
        acquired.getValue().getLockDurationSeconds().longValue());
  }

  // ---- overlap ---------------------------------------------------------------------------

  @Test
  public void aStateWriteErrorAfterAWindowIsRecordedAsAFailureAndTheWindowIsRetried() {
    executor.onCall =
        () -> {
          if (executor.calls.size() == 1) store.errorNextCas = true;
        };

    tick(job());

    assertEquals(
        "no further window after the checkpoint could not be written", 1, executor.calls.size());
    assertNull("the checkpoint did not advance", state().getCheckpoint());
    assertEquals(1, state().getConsecutiveFailures());
    SummaryState.LastError e = state().getLastError();
    assertEquals("state_write_failed", e.getType());
    assertEquals(W0, e.getWindowStart());
    assertTrue(e.getReason().contains("cluster_block_exception"));
    assertEquals(2, semaphore.availablePermits());

    executor.outcomes.clear();
    tick(job());
    assertEquals("the same window is run again", W0, executor.calls.get(1).start());
  }

  /**
   * Known gap: when the state index can't be written at all, the run-start write fails, no window
   * runs, and nothing reaches the status (the status lives in that index). Only the log shows it.
   */
  @Test
  public void anUnwritableStateIndexAtRunStartRunsNoWindowAndLeavesTheStatusUnchanged() {
    store.docs.put("s", SummaryState.builder().id("s").seqNo(1).build());
    store.seq = 1;
    store.errorNextCas = true;

    tick(job());

    assertTrue(executor.calls.isEmpty());
    assertNull(state().getLastError());
    assertEquals(0, state().getConsecutiveFailures());
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void aLostCasAfterAWindowStopsTheTickWithoutErrorOrFurtherWindows() {
    // Lose the CAS that would advance after window 1 (the 2nd CAS: first is run-start).
    FakeStore s = store;
    executor.onCall =
        () -> {
          if (executor.calls.size() == 1) s.loseNextCas = true;
        };

    tick(job());

    assertEquals("no further window after losing the race", 1, executor.calls.size());
    assertNull(state().getLastError());
    assertEquals(0, state().getConsecutiveFailures());
    assertNull("another runner owns the checkpoint now", state().getCheckpoint());
    assertEquals(1, store.casLost);
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void aLostCasAtRunStartMeansAnotherRunnerIsActive() {
    store.docs.put("s", SummaryState.builder().id("s").seqNo(1).build());
    store.loseNextCas = true;

    tick(job());

    assertTrue(executor.calls.isEmpty());
  }

  @Test
  public void runBudgetOfOneWindowSpanStopsStartingNewWindows() {
    // W = 5m. Each window "takes" 6 minutes of wall clock: after the first, the budget is spent.
    executor.onCall = () -> clock.set(clock.get().plusSeconds(360));

    tick(job());

    assertEquals(1, executor.calls.size());
    assertEquals(W0.plusSeconds(300), state().getCheckpoint());
    assertNull("run is over", state().getCurrentRunStartedAt());
    assertNull(state().getLastError());
  }

  /** R8: the job lock can expire mid-tick; the next tick on this node must not run the window. */
  @Test
  public void aSecondTickWhileTheFirstIsStillRunningIsSkippedNotRun() {
    executor.hang = true;
    AtomicBoolean firstDone = new AtomicBoolean();
    runner.tick(job(), () -> firstDone.set(true));
    assertFalse("the first tick is still running", firstDone.get());

    tick(job()); // lock expired, the scheduler fires again

    assertEquals("one PPL call, not two", 1, executor.calls.size());
    assertEquals("the second tick did not take a permit", 1, semaphore.availablePermits());
    executor.hang = false;
    executor.lastListener.onResponse(OptionalLong.of(5));
    assertEquals(1, state().getSkippedTicks());
  }

  /** Runs scheduled retries (permit waits) until none is left, as the thread pool would. */
  void runRetries() {
    for (int guard = 0; guard < 10_000 && !timeouts.isEmpty(); guard++) {
      timeouts.remove(0).run();
    }
  }

  static final Instant CREATED = Instant.parse("2026-11-22T23:00:00Z");
  static final Instant RECREATED = Instant.parse("2026-11-23T00:20:00Z");

  @Test
  public void aTickThatWaitedForAPermitReReadsTheSummaryAndDropsADeletedOrReplacedOne() {
    SummaryJob old = jobBuilder().createdAt(CREATED).build();

    // Deleted while waiting: no window runs and no state doc is created.
    store.put(SummaryState.builder().id("s").jobCreatedAt(CREATED).build());
    semaphore.drainPermits();
    AtomicBoolean done = new AtomicBoolean();
    runner.tick(old, () -> done.set(true));
    store.docs.remove("s");
    semaphore.release(2);
    runRetries();
    assertTrue(done.get());
    assertTrue("no window of a deleted summary", executor.calls.isEmpty());
    assertNull("no orphan state doc", store.docs.get("s"));

    // Re-created while waiting: the new summary's state is left alone.
    store.put(SummaryState.builder().id("s").jobCreatedAt(CREATED).build());
    semaphore.drainPermits();
    AtomicBoolean done2 = new AtomicBoolean();
    runner.tick(old, () -> done2.set(true));
    store.put(SummaryState.builder().id("s").jobCreatedAt(RECREATED).build());
    long seq = store.docs.get("s").getSeqNo();
    semaphore.release(2);
    runRetries();
    assertTrue(done2.get());
    assertTrue("no window of the replaced definition", executor.calls.isEmpty());
    assertNull(store.docs.get("s").getCheckpoint());
    assertEquals("the new state doc is untouched", seq, store.docs.get("s").getSeqNo());
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void lockOutlivesTheRunBudget() {
    // A run: the permit wait, up to one window span of windows (G1), and a last window_timeout.
    SummaryJob hourly = jobBuilder().windowSeconds(3600).build();
    long need =
        SummaryRunner.permitWaitMillis(hourly) / 1000 + 3600 + config.windowTimeoutMillis() / 1000;
    assertTrue(SummaryRunner.lockSeconds(hourly, config) >= need);
  }

  @Test
  public void lockServiceFailureIsCountedAsASkippedTick() {
    runner.onLockFailure(job(), new RuntimeException("NoShardAvailableActionException"));
    assertEquals(1, state().getSkippedTicks());
  }

  @Test
  public void aSummaryWhoseTargetIsTakenByAnotherSummaryFailsItsWindow() {
    runner.targetOwners = (index, l) -> l.onResponse(SummaryRunner.TargetOwner.of("u9"));
    tick(job());
    assertTrue("nothing written into another summary's target", executor.calls.isEmpty());
    assertEquals("summary_target_conflict", state().getLastError().getType());
    assertEquals(SummaryState.FAILED, state().getState());
    assertTrue(store.disabled.contains("s"));
  }

  @Test
  public void aTargetTakenOverAfterTheFirstWindowGetsNoMoreRows() {
    java.util.concurrent.atomic.AtomicInteger reads =
        new java.util.concurrent.atomic.AtomicInteger();
    // owned when the run starts (read 1), taken over before window 2 (read 2)
    runner.targetOwners =
        (index, l) ->
            l.onResponse(SummaryRunner.TargetOwner.of(reads.incrementAndGet() <= 1 ? "s" : "u9"));
    tick(job());
    assertEquals("window 1 ran, nothing after the takeover", 1, executor.calls.size());
    assertEquals("summary_target_conflict", state().getLastError().getType());
    assertEquals(SummaryState.FAILED, state().getState());
    assertEquals(
        "the checkpoint stays after the window that was written", W1, state().getCheckpoint());
    assertTrue(store.disabled.contains("s"));
  }

  @Test
  public void aTargetDeletedAfterTheFirstWindowKeepsTheWindowFailurePath() {
    java.util.concurrent.atomic.AtomicInteger reads =
        new java.util.concurrent.atomic.AtomicInteger();
    runner.targetOwners =
        (index, l) ->
            l.onResponse(
                reads.incrementAndGet() <= 1
                    ? SummaryRunner.TargetOwner.of("s")
                    : SummaryRunner.TargetOwner.MISSING);
    tick(job());
    assertEquals("collect reports the missing index itself", 3, executor.calls.size());
  }

  @Test
  public void anUnownedTargetIsATargetConflictToo() {
    runner.targetOwners = (index, l) -> l.onResponse(SummaryRunner.TargetOwner.of(null));
    tick(job());
    assertTrue(executor.calls.isEmpty());
    assertEquals("summary_target_conflict", state().getLastError().getType());
  }

  @Test
  public void aMissingTargetKeepsTheWindowFailurePath() {
    runner.targetOwners = (index, l) -> l.onResponse(SummaryRunner.TargetOwner.MISSING);
    tick(job());
    assertEquals("the window runs and collect reports the missing index", 3, executor.calls.size());
  }

  @Test
  public void itsOwnTargetRuns() {
    runner.targetOwners = (index, l) -> l.onResponse(SummaryRunner.TargetOwner.of("s"));
    tick(job());
    assertEquals(3, executor.calls.size());
  }

  @Test
  public void aTickWithNoStateDocStopsInsteadOfCreatingOne() {
    store.docs.remove("s");
    tick(job());
    assertTrue(executor.calls.isEmpty());
    assertNull(store.docs.get("s"));
  }

  @Test
  public void aSkippedTickDoesNotCreateAStateDocForADeletedSummary() {
    store.docs.remove("s");
    runner.onLockBusy(job());
    assertNull(store.docs.get("s"));
  }

  @Test
  public void sixTicksAtTheSameInstantWithTwoPermitsAllAdvanceWithinTwoTicks() {
    executor.hang = true; // the first two runs hold both permits on their first window
    List<AtomicBoolean> finished = new ArrayList<>();
    for (int i = 1; i <= 6; i++) {
      AtomicBoolean done = new AtomicBoolean();
      finished.add(done);
      store.put(SummaryState.builder().id("s" + i).build());
      runner.tick(jobBuilder().name("s" + i).build(), () -> done.set(true));
    }
    assertEquals("two runs started", 2, executor.calls.size());

    executor.hang = false;
    for (ActionListener<OptionalLong> l : List.copyOf(executor.listeners)) {
      l.onResponse(OptionalLong.of(1));
    }
    runRetries();

    for (int i = 1; i <= 6; i++) {
      SummaryState s = store.docs.get("s" + i);
      assertTrue("s" + i + " finished its tick", finished.get(i - 1).get());
      assertEquals("s" + i + " advanced", W2.plusSeconds(300), s.getCheckpoint());
      assertEquals("s" + i + " was not skipped", 0, s.getSkippedTicks());
    }
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void aTickSkippedForNoSemaphorePermitIsCounted() {
    semaphore.drainPermits();

    AtomicBoolean first = new AtomicBoolean();
    runner.tick(job(), () -> first.set(true));
    assertFalse("it waits for a permit first", first.get());
    clock.set(NOW.plusSeconds(600)); // past the wait
    runRetries();
    assertTrue(first.get());
    tick2AfterWait();

    assertTrue(executor.calls.isEmpty());
    assertEquals(2, state().getSkippedTicks());
    assertEquals(NOW.plusSeconds(1200), state().getLastSkippedAt());
  }

  @Test
  public void aTickSkippedOnTheJobLockIsCounted() {
    runner.onLockBusy(job());

    assertEquals(1, state().getSkippedTicks());
  }

  /** B3 (G3): a tick skipped on the lock must not void the in-flight run's checkpoint advance. */
  @Test
  public void lockBusySkipDuringALongWindowDoesNotStallTheSummary() {
    executor.hang = true;
    config = new Config(true, 1, 300_000, 2);
    for (int round = 0; round < 3; round++) {
      runner.tick(job(), () -> {}); // run starts, one window in flight
      runner.onLockBusy(job()); // the next scheduled tick finds the lock held
      executor.lastListener.onResponse(OptionalLong.of(5)); // the window finishes
    }

    assertEquals("three windows finished", W2.plusSeconds(300), state().getCheckpoint());
    assertEquals("no CAS was lost to a skip", 0, store.casLost);
    assertEquals("the skips are still counted", 3, state().getSkippedTicks());
    assertNotNull(state().getLastSkippedAt());
    assertEquals(0, state().getConsecutiveFailures());
  }

  @Test
  public void currentRunStartedAtIsSetWhileRunning() {
    List<Instant> seen = new ArrayList<>();
    executor.onCall = () -> seen.add(state().getCurrentRunStartedAt());

    tick(job());

    assertEquals(List.of(NOW, NOW, NOW), seen);
  }

  /**
   * N1: last_run describes a finished run, so a window in the middle of a run must not write it.
   */
  @Test
  public void lastRunIsWrittenOnlyWhenTheRunEnds() {
    List<Object> lastRunSeenAtEachWindow = new ArrayList<>();
    executor.onCall =
        () -> lastRunSeenAtEachWindow.add(state() == null ? null : state().getLastRun());

    tick(job());

    assertEquals(
        "no last_run is visible while windows 1..3 run",
        java.util.Arrays.asList(null, null, null),
        lastRunSeenAtEachWindow);
    assertEquals(3, state().getLastRun().getWindowsCompleted());
    assertEquals(15, state().getLastRun().getRowsWritten());
  }

  // ---- identity --------------------------------------------------------------------------

  @Test
  public void securedClusterWithNoStoredUserNeverCallsPplAndStopsTheSummary() {
    secured.set(true);

    tick(jobBuilder().runAsUser(null).runAsRoles(null).build());

    assertTrue("PPL must not be called without an identity", executor.calls.isEmpty());
    assertEquals("summary_identity_missing", state().getLastError().getType());
    assertEquals(SummaryState.FAILED, state().getState());
    assertTrue(store.disabled.contains("s"));
    assertEquals(2, semaphore.availablePermits());
  }

  @Test
  public void securedClusterWithEmptyRolesNeverCallsPpl() {
    secured.set(true);

    tick(jobBuilder().runAsRoles(List.of()).build());

    assertTrue(executor.calls.isEmpty());
    assertEquals("summary_identity_missing", state().getLastError().getType());
    assertEquals(SummaryState.FAILED, state().getState());
  }

  @Test
  public void securedClusterWithAUserButNoRoleListNeverCallsPpl() {
    secured.set(true);

    tick(jobBuilder().runAsRoles(null).build());

    assertTrue(executor.calls.isEmpty());
    assertEquals("summary_identity_missing", state().getLastError().getType());
  }

  @Test
  public void unsecuredClusterRunsAsIsWithoutInjecting() {
    secured.set(false);

    tick(jobBuilder().runAsUser(null).runAsRoles(null).build());

    assertEquals(3, executor.calls.size());
    assertNull(executor.rolesSeen.get(0));
    assertNull(state().getLastError());
  }

  @Test
  public void injectsTheStoredRoleNamesNotTheBackendRoles() {
    secured.set(true);

    tick(job());

    assertEquals(3, executor.calls.size());
    for (String injected : executor.rolesSeen) {
      assertNotNull("roles must be injected on every window", injected);
      assertTrue(injected, injected.contains("logs_reader"));
      assertFalse(
          "backend roles are role-mapping inputs, not roles", injected.contains("backend_x"));
    }
    assertNotNull(executor.userInfoSeen.get(0));
    assertTrue(executor.userInfoSeen.get(0).toString().contains("alice"));
  }

  @Test
  public void theCallersThreadContextIsRestoredAfterEveryWindow() {
    secured.set(true);

    tick(job());

    assertNull("nothing may leak out of the run", tc.getTransient(INJECTED_ROLES));
    assertNull(tc.getTransient("_opendistro_security_user_info"));
  }

  @Test
  public void stateWritesNeverRunUnderTheCreatorsInjectedRoles() {
    // Those writes go through the plugin client and must not inherit the injected identity.
    secured.set(true);

    tick(job());

    assertFalse(store.rolesAtWrite.isEmpty());
    for (Object roles : store.rolesAtWrite) assertNull(roles);
  }

  // ---- window math and query rewrite (defaults, until the core track lands) -----------------

  @Test
  public void defaultWindowsAlignDownAndHonourTheDelayBoundaryExactly() {
    SummaryJob j = jobBuilder().startTime(Instant.parse("2026-11-23T00:03:00Z")).build();
    Instant now = Instant.parse("2026-11-23T00:07:00Z");

    // W0 = [00:00, 00:05) ends at 00:05 = now - delay (07:00 - 2m): due exactly at the boundary.
    assertEquals(List.of(W0), SummaryRunner.defaultWindows(j, null, now, 12).starts());
    // One millisecond earlier it is not due.
    assertEquals(List.of(), SummaryRunner.defaultWindows(j, null, now.minusMillis(1), 12).starts());
  }

  @Test
  public void defaultWindowsCapButReportAllBehind() {
    SummaryRunner.WindowPlan plan =
        SummaryRunner.defaultWindows(job(), null, START.plusSeconds(3600 * 24), 12);

    assertEquals(12, plan.starts().size());
    assertEquals(24 * 12 - 1, plan.behind()); // 288 windows minus the one still inside delay
  }

  /** B2: the runner and the API's windows_behind must be the same WindowPlanner. */
  @Test(expected = IllegalStateException.class)
  public void productionWindowPlanIsTheCoreTracksWindowPlanner() {
    // WindowPlanner refuses a checkpoint that is off a window boundary; a private copy would not.
    SummaryRunner.defaultWindows(job(), W0.plusSeconds(1), NOW, 12);
  }

  /** B2: the query a window runs is exactly what WindowQueryRewriter produces. */
  @Test
  public void productionRewriteIsTheCoreTracksWindowQueryRewriter() {
    SummaryJob j = job();
    String expected =
        org.opensearch.sql.ppl.summary.WindowQueryRewriter.rewrite(
                org.opensearch.sql.ppl.summary.SummaryQueryValidator.validate(
                        j.getQuery(), j.getTarget())
                    .query(),
                W1,
                j.getTarget())
            .query();

    assertEquals(expected, SummaryRunner.defaultRewrite(j, W1, W1.plusSeconds(300)));
    assertTrue(expected, expected.contains("| collect index=`summary-out` id=w,svc"));
  }

  /** B1: an un-aliased span's id column is a name with parentheses; it must be quoted. */
  @Test
  public void anUnaliasedSpanIdColumnIsQuotedInTheCollect() {
    SummaryJob j =
        jobBuilder()
            .query("source=logs-* | stats count() as total by span(ts, 5m), svc")
            .groupBy(List.of("span(ts,5m)", "svc"))
            .build();

    String q = SummaryRunner.defaultRewrite(j, W1, W1.plusSeconds(300));

    assertTrue(q, q.endsWith("| collect index=`summary-out` id=`span(ts,5m)`,svc"));
  }

  @Test
  public void aQueryThatNoLongerValidatesFailsTheWindowWithAReason() {
    tick(jobBuilder().query("source=logs-* | head 5").build());

    assertEquals("window_failed", state().getLastError().getType());
    assertTrue(
        state().getLastError().getReason(),
        state().getLastError().getReason().contains("rewrite failed"));
    assertTrue(executor.calls.isEmpty());
  }

  @Test
  public void requestBoundsAreIsoInstantsThatAlwaysParse() {
    WindowRequest r = new WindowRequest("q", W0, W1, "ts");
    org.json.JSONObject body = r.toJson();

    assertEquals("2026-11-23T00:00:00Z", body.getString("start_time"));
    assertEquals("2026-11-23T00:05:00Z", body.getString("end_time"));
    assertEquals("ts", body.getString("time_field"));
    assertEquals("q", body.getString("query"));
    org.opensearch.sql.ppl.domain.PPLQueryRequest req =
        new org.opensearch.sql.ppl.domain.PPLQueryRequest("q", body, "/_plugins/_ppl");
    assertNotNull("bounds must be usable, or PPL drops them with a WARN", req.getTimeBounds());
  }

  @Test
  public void rowsWrittenIsReadFromTheCollectBlockOrEmpty() {
    assertEquals(
        OptionalLong.of(42),
        SummaryRunner.rowsWritten(
            "{\"schema\":[],\"collect\":{\"index\":\"t\",\"rows_written\":42}}"));
    assertEquals(OptionalLong.empty(), SummaryRunner.rowsWritten("{\"datarows\":[]}"));
  }

  @Test
  public void rowsWrittenIsAlsoReadFromK1sResultRow() {
    // collect-5605 returns one row (rows_written, rows_failed), not a "collect" block.
    assertEquals(
        OptionalLong.of(3),
        SummaryRunner.rowsWritten(
            "{\"schema\":[{\"name\":\"rows_written\",\"type\":\"bigint\"},"
                + "{\"name\":\"rows_failed\",\"type\":\"bigint\"}],\"datarows\":[[3,0]],\"total\":1,\"size\":1}"));
    // An ordinary stats result is not a collect report.
    assertEquals(
        OptionalLong.empty(),
        SummaryRunner.rowsWritten(
            "{\"schema\":[{\"name\":\"n\",\"type\":\"bigint\"}],\"datarows\":[[3]]}"));
  }

  // ---- S6 settings wiring ------------------------------------------------------------------

  @Test
  public void configIsReadFromTheSummariesSettingsOnEveryCall() {
    java.util.Map<org.opensearch.sql.common.setting.Settings.Key, Object> values =
        new java.util.EnumMap<>(org.opensearch.sql.common.setting.Settings.Key.class);
    org.opensearch.sql.common.setting.Settings settings =
        new org.opensearch.sql.common.setting.Settings() {
          @Override
          @SuppressWarnings("unchecked")
          public <T> T getSettingValue(Key key) {
            return (T) values.get(key);
          }

          @Override
          public java.util.List<?> getSettings() {
            return java.util.List.of();
          }
        };
    values.put(org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_ENABLED, false);
    values.put(org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN, 3);
    values.put(
        org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS, 4);
    values.put(
        org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_WINDOW_TIMEOUT,
        org.opensearch.common.unit.TimeValue.timeValueSeconds(90));

    java.util.function.Supplier<Config> supplier = Config.from(settings);

    Config c = supplier.get();
    assertFalse(c.enabled());
    assertEquals(3, c.maxWindowsPerRun());
    assertEquals(4, c.maxConcurrentWindows());
    assertEquals(90_000L, c.windowTimeoutMillis());

    values.put(org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_ENABLED, true);
    assertTrue("dynamic: a later change is seen", supplier.get().enabled());
  }

  @Test
  public void maxConcurrentWindowsResizesThePermitPoolOnTheNextTick() {
    SummaryRunner.ResizableSemaphore pool = new SummaryRunner.ResizableSemaphore(2);
    config = new Config(true, 12, 300_000, 1);
    SummaryRunner r = runnerWith(pool);
    assertTrue(pool.tryAcquire()); // another summary is running

    r.tick(job(), () -> {});
    clock.set(NOW.plusSeconds(600)); // the wait for a permit runs out
    runRetries();

    assertTrue("limit 1 and one running: skipped", executor.calls.isEmpty());
    assertEquals(1, state().getSkippedTicks());
  }

  SummaryRunner runnerWith(Semaphore pool) {
    return new SummaryRunner(
        store,
        executor,
        tc,
        () -> config,
        SummaryRunner::defaultWindows,
        SummaryRunner::defaultRewrite,
        secured::get,
        clock::get,
        (task, millis) -> {
          timeouts.add(task);
          return () -> {};
        },
        pool);
  }
}
