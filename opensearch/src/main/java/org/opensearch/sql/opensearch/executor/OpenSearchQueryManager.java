/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.opensearch.action.admin.cluster.node.tasks.get.GetTaskAction.TASKS_ORIGIN;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext.StoredContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.QueryId;
import org.opensearch.sql.executor.QueryManager;
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.executor.execution.AbstractPlan;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.node.NodeClient;

/** QueryManager implemented in OpenSearch cluster. */
@RequiredArgsConstructor
public class OpenSearchQueryManager implements QueryManager {

  private static final Logger LOG = LogManager.getLogger(OpenSearchQueryManager.class);

  private final NodeClient nodeClient;

  private final Settings settings;

  private final Supplier<TaskManager> taskManager;

  public static final String SQL_WORKER_THREAD_POOL_NAME = "sql-worker";
  public static final String SQL_COMPLEX_WORKER_THREAD_POOL_NAME = "sql-complex-worker";
  public static final String SQL_BACKGROUND_THREAD_POOL_NAME = "sql_background_io";

  private static final ThreadLocal<CancellableTask> cancellableTask = new ThreadLocal<>();

  public static void setCancellableTask(CancellableTask task) {
    cancellableTask.set(task);
  }

  public static CancellableTask getCancellableTask() {
    return cancellableTask.get();
  }

  public static void clearCancellableTask() {
    cancellableTask.remove();
  }

  /**
   * Set when this query's deadline expires, for a query that has no task to carry the signal. Boxed
   * because the scheduled timeout writes it from another thread.
   */
  private static final ThreadLocal<AtomicBoolean> deadlineFlag = new ThreadLocal<>();

  static void setDeadlineFlag(AtomicBoolean flag) {
    deadlineFlag.set(flag);
  }

  static void clearDeadlineFlag() {
    deadlineFlag.remove();
  }

  @Override
  public QueryId submit(AbstractPlan queryPlan) {
    TimeValue timeout = settings.getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT);
    CancellableTask cancelTask = cancellableTask.get();
    cancellableTask.remove();
    schedule(nodeClient, queryPlan::execute, timeout, cancelTask);

    return queryPlan.getQueryId();
  }

  private void schedule(
      NodeClient client, Runnable task, TimeValue timeout, CancellableTask cancelTask) {
    ThreadPool threadPool = client.threadPool();

    Runnable wrappedTask =
        withCurrentContext(
            () -> {
              final Thread executionThread = Thread.currentThread();
              final AtomicBoolean deadlineExpired = new AtomicBoolean(false);

              Scheduler.ScheduledCancellable timeoutTask =
                  threadPool.schedule(
                      () -> {
                        LOG.warn(
                            "Query execution timed out after {}. Stopping the query.", timeout);
                        deadlineExpired.set(true);
                        expire(cancelTask, executionThread, timeout, threadPool, taskManager);
                      },
                      timeout,
                      ThreadPool.Names.GENERIC);

              setCancellableTask(cancelTask);
              setDeadlineFlag(deadlineExpired);

              // Account this thread's work to the query. Script plans hand off to the
              // complex-worker pool, which opens its own scope.
              final ThreadResourceAccounting.Scope accounting =
                  ThreadResourceAccounting.enter(cancelTask);

              try {
                task.run();
                timeoutTask.cancel();
                // Clear any leftover thread interrupts to keep the thread pool clean
                Thread.interrupted();
              } catch (Exception e) {
                timeoutTask.cancel();
                Thread.interrupted();

                if (timedOut(cancelTask, deadlineExpired)) {
                  LOG.error("Query was stopped after exceeding the timeout of {}", timeout);
                  throw new QueryTimeoutException(timeout);
                }

                throw e;
              } finally {
                accounting.close();
                clearCancellableTask();
                clearDeadlineFlag();
              }
            });

    try {
      // The executor runs the task in this thread's ThreadContext.
      threadPool.executor(SQL_WORKER_THREAD_POOL_NAME).execute(wrappedTask);
    } catch (OpenSearchRejectedExecutionException e) {
      throw new WorkerPoolSaturatedException(SQL_WORKER_THREAD_POOL_NAME);
    }
  }

  private static final String TIMEOUT_REASON_PREFIX = "Query execution timed out after ";

  /**
   * Whether this query was stopped by its own deadline. The task is shared across the worker and
   * complex-worker threads and carries the reason {@link #expire} cancelled it, so it answers for
   * whichever thread observes the failure. {@code localFlag} covers a query submitted with no task.
   */
  static boolean timedOut(@Nullable CancellableTask task, @Nullable AtomicBoolean localFlag) {
    if (localFlag != null && localFlag.get()) {
      return true;
    }
    AtomicBoolean carried = deadlineFlag.get();
    if (carried != null && carried.get()) {
      return true;
    }
    return task != null
        && task.isCancelled()
        && task.getReasonCancelled() != null
        && task.getReasonCancelled().startsWith(TIMEOUT_REASON_PREFIX);
  }

  /**
   * Stops a query whose deadline expired. Cancelling reaches work that is not blocked on I/O, since
   * {@code OpenSearchIndexEnumerator#moveNext} tests {@link CancellableTask#isCancelled()} per row;
   * the interrupt releases a thread blocked on a fetch. Cancelling through the task manager also
   * cancels the query's cancellable child tasks, such as its searches, and refuses the child
   * requests it would start afterwards, such as a point-in-time creation. This only works while the
   * task manager still tracks the query's task, so the timeout of an asynchronous query, whose
   * submit task has already returned, cancels no child task.
   */
  static void expire(
      @Nullable CancellableTask cancelTask,
      Thread executionThread,
      TimeValue timeout,
      ThreadPool threadPool,
      Supplier<TaskManager> taskManager) {
    if (cancelTask != null && !cancelTask.isCancelled()) {
      String reason = TIMEOUT_REASON_PREFIX + timeout;
      // Sets the reason timedOut() reads, even when the task manager no longer tracks the task.
      cancelTask.cancel(reason);
      // Sends the bans as the system, not the query's user, as OpenSearch does when a REST channel
      // closes. On this node the ban runs inline, so it takes effect before the interrupt. A
      // point-in-time creation already running is cancelled only where OpenSearch makes it
      // cancellable.
      try (StoredContext ignored = threadPool.getThreadContext().stashWithOrigin(TASKS_ORIGIN)) {
        taskManager
            .get()
            .cancelTaskAndDescendants(cancelTask, reason, false, ActionListener.wrap(() -> {}));
      }
    }
    executionThread.interrupt();
  }

  private Runnable withCurrentContext(final Runnable task) {
    final Map<String, String> currentContext = ThreadContext.getImmutableContext();
    return () -> {
      ThreadContext.putAll(currentContext);
      task.run();
    };
  }
}
