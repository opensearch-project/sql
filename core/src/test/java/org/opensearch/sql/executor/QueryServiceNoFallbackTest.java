/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.executor;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.calcite.rel.RelNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.analysis.Analyzer;
import org.opensearch.sql.ast.statement.ExplainMode;
import org.opensearch.sql.ast.tree.UnresolvedPlan;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryDeadlineExceededException;
import org.opensearch.sql.common.error.ResourceLimitExceededException;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.setting.Settings.Key;
import org.opensearch.sql.exception.NonFallbackCalciteException;
import org.opensearch.sql.planner.Planner;

/**
 * With {@code plugins.calcite.fallback.allowed=true}, a budget, deadline or cancel failure raised
 * while Calcite plans a query must reach the client, not rerun the query on the legacy engine. The
 * legacy engine is observable through its {@link Analyzer}.
 */
class QueryServiceNoFallbackTest {
  private Settings settings;
  private Analyzer legacyAnalyzer;
  private QueryService service;
  private UnresolvedPlan plan;

  @BeforeEach
  void setUp() {
    settings = mock(Settings.class);
    when(settings.getSettingValue(Key.CALCITE_ENGINE_ENABLED)).thenReturn(true);
    when(settings.getSettingValue(Key.CALCITE_FALLBACK_ALLOWED)).thenReturn(true);
    legacyAnalyzer = mock(Analyzer.class);
    service =
        new QueryService(
            legacyAnalyzer, mock(ExecutionEngine.class), mock(Planner.class), null, settings);
    plan = mock(UnresolvedPlan.class);
  }

  static Stream<Arguments> failures() {
    Supplier<RuntimeException> nonFallback = () -> new NonFallbackCalciteException("arith");
    Supplier<RuntimeException> deadline =
        () -> new QueryDeadlineExceededException("timed out (plugins.ppl.query.timeout)");
    Supplier<RuntimeException> budget =
        () ->
            ErrorReport.wrap(new ResourceLimitExceededException("over budget"))
                .code(ErrorCode.RESOURCE_LIMIT_EXCEEDED)
                .build();
    Supplier<RuntimeException> cancelled = () -> new TaskCancelledException("cancelled");
    return Stream.of(
        Arguments.of("non-fallback", nonFallback),
        Arguments.of("deadline", deadline),
        Arguments.of("budget", budget),
        Arguments.of("cancelled", cancelled));
  }

  /** The plan's analysis throws {@code failure}. */
  private void failInAnalyze(RuntimeException failure) {
    when(plan.accept(any(), any())).thenThrow(failure);
  }

  /** Analysis succeeds; converting the result to an executable plan throws {@code failure}. */
  private void failInPlanConversion(RuntimeException failure) {
    RelNode rel = mock(RelNode.class);
    when(rel.getCluster()).thenThrow(failure);
    when(plan.accept(any(), any())).thenReturn(rel);
  }

  private Throwable execute() {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    service.execute(plan, QueryType.PPL, null, listener(failure::set));
    return failure.get();
  }

  private Throwable explain() {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    service.explain(plan, QueryType.PPL, listener(failure::set), ExplainMode.STANDARD);
    return failure.get();
  }

  private static <T> ResponseListener<T> listener(Consumer<Exception> onFailure) {
    return new ResponseListener<>() {
      @Override
      public void onResponse(T response) {}

      @Override
      public void onFailure(Exception e) {
        onFailure.accept(e);
      }
    };
  }

  private void assertNotFallenBack(Throwable reported, RuntimeException thrown) {
    verify(legacyAnalyzer, never()).analyze(any(), any());
    assertTrue(reported != null, "the failure must reach the listener");
    // a stage handler re-wraps an ErrorReport around the report's own cause
    Throwable expected = thrown instanceof ErrorReport report ? report.getCause() : thrown;
    Throwable t = reported;
    while (t != expected && t.getCause() != null) {
      t = t.getCause();
    }
    assertSame(expected, t, "the original exception stays in the chain");
  }

  @ParameterizedTest(name = "execute, analyze: {0}")
  @MethodSource("failures")
  void executeDoesNotFallBackWhenAnalyzeFails(String name, Supplier<RuntimeException> failure) {
    RuntimeException thrown = failure.get();
    failInAnalyze(thrown);
    assertNotFallenBack(execute(), thrown);
  }

  @ParameterizedTest(name = "execute, plan conversion: {0}")
  @MethodSource("failures")
  void executeDoesNotFallBackWhenPlanConversionFails(
      String name, Supplier<RuntimeException> failure) {
    RuntimeException thrown = failure.get();
    failInPlanConversion(thrown);
    assertNotFallenBack(execute(), thrown);
  }

  @ParameterizedTest(name = "explain, analyze: {0}")
  @MethodSource("failures")
  void explainDoesNotFallBackWhenAnalyzeFails(String name, Supplier<RuntimeException> failure) {
    RuntimeException thrown = failure.get();
    failInAnalyze(thrown);
    assertNotFallenBack(explain(), thrown);
  }

  @ParameterizedTest(name = "explain, plan conversion: {0}")
  @MethodSource("failures")
  void explainDoesNotFallBackWhenPlanConversionFails(
      String name, Supplier<RuntimeException> failure) {
    RuntimeException thrown = failure.get();
    failInPlanConversion(thrown);
    assertNotFallenBack(explain(), thrown);
  }

  /** Control: an ordinary failure still falls back, so the tests above can tell the difference. */
  @Test
  void ordinaryFailureStillFallsBackOnExecuteAndExplain() {
    failInAnalyze(new IllegalStateException("boom"));
    execute();
    explain();
    verify(legacyAnalyzer, org.mockito.Mockito.times(2)).analyze(any(), any());
  }
}
