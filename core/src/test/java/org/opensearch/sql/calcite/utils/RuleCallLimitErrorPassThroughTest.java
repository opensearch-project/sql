/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.utils;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import org.apache.calcite.plan.RelOptListener;
import org.apache.calcite.plan.RelOptPlanner;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper.OpenSearchRelRunners;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryDeadlineExceededException;
import org.opensearch.sql.common.error.ResourceLimitExceededException;

/**
 * Once the truncate budget has fired, {@code prepareStatement} reports any planning failure as a
 * rule call limit error. A failure that stops the query for its own reason must keep its type.
 */
class RuleCallLimitErrorPassThroughTest {

  /** A scope whose limit was reached under truncate, the state that triggers the rewrap. */
  private static RuleCallLimit.Scope exceededScope() {
    RuleCallLimit.Scope scope =
        RuleCallLimit.newScope(new RuleCallLimit.Budget(1, RuleCallLimit.Enforcement.TRUNCATE));
    RelOptPlanner planner = mock(RelOptPlanner.class);
    try (RuleCallLimit.Installation ignored = RuleCallLimit.install(scope)) {
      RuleCallLimit.attach(planner);
    }
    ArgumentCaptor<RelOptListener> listener = ArgumentCaptor.forClass(RelOptListener.class);
    verify(planner).addListener(listener.capture());
    RelOptListener.RuleAttemptedEvent event = mock(RelOptListener.RuleAttemptedEvent.class);
    when(event.isBefore()).thenReturn(true);
    listener.getValue().ruleAttempted(event);
    listener.getValue().ruleAttempted(event);
    assertTrue(scope.exceeded());
    return scope;
  }

  @Test
  void deadlineExceptionKeepsItsTypeAfterTruncateFired() {
    RuleCallLimit.Scope scope = exceededScope();
    QueryDeadlineExceededException deadline = new QueryDeadlineExceededException("timed out");
    assertSame(deadline, OpenSearchRelRunners.ruleCallLimitError(deadline, scope));
  }

  @Test
  void tokenExceptionsKeepTheirTypeUnderWrappers() {
    RuleCallLimit.Scope scope = exceededScope();
    RuntimeException cancelled =
        new RuntimeException(new SQLException("x", new TaskCancelledException("cancelled")));
    assertSame(cancelled, OpenSearchRelRunners.ruleCallLimitError(cancelled, scope));
    RuntimeException budget =
        ErrorReport.wrap(new ResourceLimitExceededException("over"))
            .code(ErrorCode.RESOURCE_LIMIT_EXCEEDED)
            .build();
    assertSame(budget, OpenSearchRelRunners.ruleCallLimitError(budget, scope));
  }

  @Test
  void otherFailuresAreStillReportedAsRuleCallLimitErrors() {
    RuleCallLimit.Scope scope = exceededScope();
    ErrorReport report =
        assertThrows(
            ErrorReport.class,
            () -> OpenSearchRelRunners.ruleCallLimitError(new IllegalStateException("x"), scope));
    assertTrue(report.getCause() instanceof RuleCallLimit.ExceededException);
  }
}
