/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.tasks.CancellableTask;

class TaskQueryCancellationTest {

  private final CancellableTask task =
      new CancellableTask(1, "transport", "action", "", TaskId.EMPTY_TASK_ID, Map.of()) {
        @Override
        public boolean shouldCancelChildrenOnCancellation() {
          return true;
        }
      };

  private final TaskQueryCancellation cancellation = new TaskQueryCancellation(task);

  @Test
  void runsUntilItsTaskIsCancelled() {
    assertNull(cancellation.failure());
    assertFalse(cancellation.isCancelled());
    cancellation.checkCancelled();
  }

  @Test
  void theQueryTimeoutFailsWithA408() {
    TimeValue timeout = TimeValue.timeValueSeconds(3);
    task.cancel(OpenSearchQueryManager.TIMEOUT_REASON_PREFIX + timeout);

    assertTrue(cancellation.isCancelled());
    QueryTimeoutException failure =
        assertInstanceOf(QueryTimeoutException.class, cancellation.failure());
    assertEquals(RestStatus.REQUEST_TIMEOUT, failure.status());
    assertEquals(new QueryTimeoutException(timeout).getMessage(), failure.getMessage());
    assertThrows(QueryTimeoutException.class, cancellation::checkCancelled);
  }

  @Test
  void anyOtherCancelFailsWithTheTaskCancelledException() {
    task.cancel("by user request");

    assertTrue(cancellation.isCancelled());
    TaskCancelledException failure =
        assertInstanceOf(TaskCancelledException.class, cancellation.failure());
    assertEquals(RestStatus.INTERNAL_SERVER_ERROR, failure.status());
    assertEquals("The task is cancelled: by user request", failure.getMessage());
    assertThrows(TaskCancelledException.class, cancellation::checkCancelled);
    assertTrue(cancellation.toString().contains("task=1"));
  }
}
