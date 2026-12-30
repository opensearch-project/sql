/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.rest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryProcessingStage;
import org.opensearch.sql.common.error.StageErrorHandler;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.opensearch.executor.TaskQueryCancellation;
import org.opensearch.tasks.CancellableTask;

/**
 * A cancelled query answers with the same error body fields as before cancellation checks existed,
 * when the query timeout stopped it while it ran: {@code type}, {@code reason}, {@code details},
 * {@code code}, {@code location} and {@code context}. The expected maps are the bodies a 3 s
 * timeout and a cancel of a running scan answered with before, except that the reason of a cancel
 * now also names why the task was cancelled.
 */
public class CancellationErrorBodyTest {

  private static final Map<String, Object> RUNNING =
      Map.of("stage", "executing", "stage_description", "Running the query");

  private final CancellableTask task =
      new CancellableTask(1, "transport", "ppl", "", TaskId.EMPTY_TASK_ID, Map.of()) {
        @Override
        public boolean shouldCancelChildrenOnCancellation() {
          return true;
        }
      };

  private final QueryCancellation cancellation = new TaskQueryCancellation(task);

  /** What the execute stage makes of the failure a cancelled query ends with. */
  private static ErrorReport endedWhileRunning() {
    return StageErrorHandler.wrapWithStage(
        QueryProcessingStage.EXECUTING,
        new RuntimeException(new IllegalStateException("interrupted")),
        "while running the query");
  }

  @Test
  public void aTimeoutKeepsTheBodyOfATimedOutQuery() {
    task.cancel("Query execution timed out after 3s");

    ErrorReport report = cancellation.failureReport(endedWhileRunning());

    assertEquals(408, SyncErrorReportRenderer.statusCodeFor(report));
    assertEquals(
        Map.of(
            "type", "QueryTimeoutException",
            "reason", "Query execution timed out after 3s",
            "details", "Query execution timed out after 3s",
            "code", "UNKNOWN",
            "location", List.of("while running the query"),
            "context", RUNNING),
        SyncErrorReportRenderer.renderErrorMap(report));
  }

  @Test
  public void aCancelKeepsTheBodyOfACancelledQueryAndNamesWhyItWasCancelled() {
    task.cancel("by user request");

    ErrorReport report = cancellation.failureReport(endedWhileRunning());

    assertEquals(500, SyncErrorReportRenderer.statusCodeFor(report));
    assertEquals(
        Map.of(
            "type", "TaskCancelledException",
            "reason", "The task is cancelled: by user request",
            "details", "The task is cancelled: by user request",
            "code", "UNKNOWN",
            "location", List.of("while running the query"),
            "context", RUNNING),
        SyncErrorReportRenderer.renderErrorMap(report));
  }

  @Test
  public void aCancelBeforeAnyStageHasNoStage() {
    task.cancel("by user request");

    ErrorReport report = cancellation.failureReport(new IllegalStateException("not a report"));

    assertNull(report.getStage());
    assertEquals(
        Map.of(
            "type", "TaskCancelledException",
            "reason", "The task is cancelled: by user request",
            "details", "The task is cancelled: by user request",
            "code", "UNKNOWN"),
        SyncErrorReportRenderer.renderErrorMap(report));
  }

  @Test
  public void aQueryThatMayRunHasNoReport() {
    assertNull(cancellation.failureReport(endedWhileRunning()));
    assertNull(QueryCancellation.NONE.failureReport(null));
  }
}
