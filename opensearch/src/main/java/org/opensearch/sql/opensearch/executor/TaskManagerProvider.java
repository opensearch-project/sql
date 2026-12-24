/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import java.util.function.Supplier;
import org.opensearch.tasks.TaskManager;

/**
 * The node's {@link TaskManager}, which cancels a timed-out query's task with the tasks it started.
 * It is only reachable through {@code TransportService}, which plugin components are created
 * before, so the plugin creates this provider with its components and a transport action fills it
 * at startup.
 */
public class TaskManagerProvider implements Supplier<TaskManager> {

  private volatile TaskManager taskManager;

  public void set(TaskManager taskManager) {
    this.taskManager = taskManager;
  }

  @Override
  public TaskManager get() {
    TaskManager current = taskManager;
    if (current == null) {
      throw new IllegalStateException("Task manager is not available yet");
    }
    return current;
  }
}
