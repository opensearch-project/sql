/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.tasks.CancellableTask;

/**
 * The cancellation of a query that runs under {@code task}: the query is cancelled once its task
 * is, whether by the query timeout, {@code _tasks/_cancel}, a closed connection or anything else
 * that cancels tasks. A check reads the task's cancelled flag and nothing else.
 */
public final class TaskQueryCancellation implements QueryCancellation {

  private final CancellableTask task;

  public TaskQueryCancellation(CancellableTask task) {
    this.task = task;
  }

  /**
   * {@link QueryTimeoutException} (408) when the query timeout cancelled the task, else {@link
   * TaskCancelledException} (500) with the reason it was cancelled for.
   */
  @Override
  public RuntimeException failure() {
    if (!task.isCancelled()) {
      return null;
    }
    // The task sets its flag and its reason together.
    String reason = task.getReasonCancelled();
    if (reason != null && reason.startsWith(OpenSearchQueryManager.TIMEOUT_REASON_PREFIX)) {
      return new QueryTimeoutException(reason);
    }
    return new TaskCancelledException("The task is cancelled: " + reason);
  }

  @Override
  public boolean isCancelled() {
    return task.isCancelled();
  }

  @Override
  public String toString() {
    return "TaskQueryCancellation[task=" + task.getId() + "]";
  }
}
