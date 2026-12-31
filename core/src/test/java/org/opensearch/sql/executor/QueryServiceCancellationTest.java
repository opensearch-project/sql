/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.sql.analysis.Analyzer;
import org.opensearch.sql.ast.statement.ExplainMode;
import org.opensearch.sql.ast.tree.UnresolvedPlan;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryProcessingStage;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.setting.Settings.Key;
import org.opensearch.sql.planner.Planner;

/**
 * A cancelled query fails with its cancellation's failure, never falls back to the legacy engine,
 * and does not start planning once it is cancelled.
 */
@ExtendWith(MockitoExtension.class)
class QueryServiceCancellationTest {

  private static final RuntimeException CANCELLED = new IllegalStateException("cancelled");

  @Mock private Analyzer analyzer;
  @Mock private ExecutionEngine executionEngine;
  @Mock private Planner planner;
  @Mock private Settings settings;
  @Mock private UnresolvedPlan plan;

  private volatile boolean cancelled;

  private final QueryCancellation cancellation = () -> cancelled ? CANCELLED : null;

  private QueryService queryService;

  @BeforeEach
  void setUp() {
    lenient().when(settings.getSettingValue(Key.CALCITE_ENGINE_ENABLED)).thenReturn(true);
    lenient().when(settings.getSettingValue(Key.CALCITE_FALLBACK_ALLOWED)).thenReturn(true);
    queryService = new QueryService(analyzer, executionEngine, planner, null, settings);
  }

  /** Planning is cancelled, then fails with a wrapped error, as a Calcite rule would report it. */
  private void cancelWhilePlanning() {
    when(plan.accept(any(), any()))
        .thenAnswer(
            invocation -> {
              cancelled = true;
              throw new RuntimeException("Error while applying rule", CANCELLED);
            });
  }

  /**
   * The failure is the cancellation's, reported as a stage reports any failure, with the stage of
   * the failure it replaced.
   */
  private static void assertCancelled(Exception failure, QueryProcessingStage stage) {
    ErrorReport report = assertInstanceOf(ErrorReport.class, failure);
    assertSame(CANCELLED, report.getCause());
    assertEquals(stage, report.getStage());
    assertEquals(ErrorCode.UNKNOWN, report.getCode());
  }

  private static <T> ResponseListener<T> into(AtomicReference<Exception> failure) {
    return new ResponseListener<>() {
      @Override
      public void onResponse(T response) {
        throw new AssertionError("expected a failure");
      }

      @Override
      public void onFailure(Exception e) {
        failure.set(e);
      }
    };
  }

  @Test
  void executeCancelledWhilePlanningFailsWithTheCancellationAndDoesNotFallBack() {
    cancelWhilePlanning();
    AtomicReference<Exception> failure = new AtomicReference<>();

    queryService.execute(plan, QueryType.PPL, null, false, cancellation, into(failure));

    assertCancelled(failure.get(), QueryProcessingStage.ANALYZING);
    verifyNoInteractions(analyzer, planner);
  }

  @Test
  void explainCancelledWhilePlanningFailsWithTheCancellationAndDoesNotFallBack() {
    cancelWhilePlanning();
    AtomicReference<Exception> failure = new AtomicReference<>();

    queryService.explain(
        plan, QueryType.PPL, null, false, cancellation, into(failure), ExplainMode.STANDARD, null);

    assertCancelled(failure.get(), null);
    verifyNoInteractions(analyzer, planner);
  }

  @Test
  void analyzeCancelledWhilePlanningFailsWithTheCancellation() {
    cancelWhilePlanning();
    AtomicReference<Exception> failure = new AtomicReference<>();

    queryService.analyzeWithCalcite(plan, QueryType.PPL, cancellation, into(failure));

    assertCancelled(failure.get(), QueryProcessingStage.ANALYZING);
  }

  @Test
  void withARequestTimeoutAnalyzeWaitsThroughAnInterruptForTheQueryOnAnotherPool()
      throws Exception {
    QueryCancellation timed =
        new QueryCancellation() {
          @Override
          public RuntimeException failure() {
            return cancelled ? CANCELLED : null;
          }

          @Override
          public boolean hasRequestTimeout() {
            return true;
          }
        };
    QueryService service = spy(queryService);
    // The query was handed to another pool, which answers later.
    AtomicReference<ResponseListener<ExecutionEngine.QueryResponse>> running =
        new AtomicReference<>();
    doAnswer(
            invocation -> {
              running.set(invocation.getArgument(5));
              return null;
            })
        .when(service)
        .executeWithCalcite(any(), any(), any(), anyBoolean(), any(), any());
    AtomicReference<Exception> failure = new AtomicReference<>();
    AtomicBoolean interruptedWhenDone = new AtomicBoolean();
    Thread analyze =
        new Thread(
            () -> {
              service.analyzeWithCalcite(plan, QueryType.PPL, timed, into(failure));
              interruptedWhenDone.set(Thread.currentThread().isInterrupted());
            });
    analyze.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (running.get() == null || analyze.getState() != Thread.State.WAITING) {
      assertTrue(System.nanoTime() < deadline, "analyze never waited");
      Thread.sleep(10);
    }

    // The cancel interrupts the waiting thread, which keeps waiting for the other pool.
    cancelled = true;
    analyze.interrupt();
    analyze.join(200);
    assertTrue(analyze.isAlive(), "the interrupt ended the wait");
    assertNull(failure.get());

    running.get().onFailure(new IllegalStateException("stopped on the other pool"));
    analyze.join(TimeUnit.SECONDS.toMillis(10));

    assertFalse(analyze.isAlive());
    assertCancelled(failure.get(), null);
    assertTrue(interruptedWhenDone.get(), "the interrupt is kept for the thread");
  }

  @Test
  void aQueryCancelledBeforeItStartsIsNotPlanned() {
    cancelled = true;
    AtomicReference<Exception> execute = new AtomicReference<>();
    AtomicReference<Exception> explain = new AtomicReference<>();
    AtomicReference<Exception> analyze = new AtomicReference<>();

    queryService.execute(plan, QueryType.PPL, null, false, cancellation, into(execute));
    queryService.explain(
        plan, QueryType.PPL, null, false, cancellation, into(explain), ExplainMode.STANDARD, null);
    queryService.analyzeWithCalcite(plan, QueryType.PPL, cancellation, into(analyze));

    assertCancelled(execute.get(), null);
    assertCancelled(explain.get(), null);
    assertCancelled(analyze.get(), null);
    verify(plan, never()).accept(any(), any());
  }

  @Test
  void theLegacyEngineIsNotStartedForACancelledQuery() {
    when(settings.getSettingValue(Key.CALCITE_ENGINE_ENABLED)).thenReturn(false);
    cancelled = true;
    AtomicReference<Exception> execute = new AtomicReference<>();
    AtomicReference<Exception> explain = new AtomicReference<>();

    queryService.execute(plan, QueryType.PPL, null, false, cancellation, into(execute));
    queryService.explain(
        plan, QueryType.PPL, null, false, cancellation, into(explain), ExplainMode.STANDARD, null);

    assertCancelled(execute.get(), null);
    assertCancelled(explain.get(), null);
    verifyNoInteractions(analyzer, planner);
  }

  @Test
  void aLegacyQueryCancelledWhileItRunsFailsWithTheCancellation() {
    when(settings.getSettingValue(Key.CALCITE_ENGINE_ENABLED)).thenReturn(false);
    when(analyzer.analyze(any(), any()))
        .thenAnswer(
            invocation -> {
              cancelled = true;
              throw new IllegalStateException("the query stopped");
            });
    AtomicReference<Exception> failure = new AtomicReference<>();

    queryService.execute(plan, QueryType.PPL, null, false, cancellation, into(failure));

    assertCancelled(failure.get(), null);
  }

  @Test
  void aFailureOfAQueryThatWasNotCancelledIsReportedAsIs() {
    RuntimeException other = new RuntimeException("other");
    AtomicReference<Exception> failure = new AtomicReference<>();
    ResponseListener<Object> listener =
        QueryService.reportingCancellation(into(failure), cancellation);

    listener.onFailure(other);

    assertSame(other, failure.get());
    ResponseListener<Object> plain = into(failure);
    assertSame(plain, QueryService.reportingCancellation(plain, QueryCancellation.NONE));
  }

  @Test
  void noneIsNeverCancelled() {
    QueryCancellation.NONE.checkCancelled();
    assertSame(null, QueryCancellation.NONE.failure());
    assertSame(false, QueryCancellation.NONE.isCancelled());
    cancelled = true;
    assertSame(true, cancellation.isCancelled());
  }
}
