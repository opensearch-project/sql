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
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryId;
import org.opensearch.sql.executor.QueryManager;
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.executor.execution.AbstractPlan;
import org.opensearch.sql.monitor.profile.QueryProfiling;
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
    schedule(nodeClient, queryPlan::execute, timeout, cancelTask, queryPlan.getCancellation());

    return queryPlan.getQueryId();
  }

  private void schedule(
      NodeClient client,
      Runnable task,
      TimeValue timeout,
      CancellableTask cancelTask,
      QueryCancellation cancellation) {
    ThreadPool threadPool = client.threadPool();

    Runnable wrappedTask =
        withCurrentContext(
            () -> {
              if (cancellation.hasRequestTimeout()) {
                runOnRequestTimeout(task, cancelTask, cancellation);
                return;
              }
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

  /**
   * Runs a query whose request times out by itself, so it needs no timer here. The thread works on
   * it inside {@code cancellation}'s scope, where a cancel interrupts it, and the query answers
   * when it stops. Unless it was answered while it waited for this thread, its task stays
   * registered until then, so OpenSearch cancels and refuses the searches it starts.
   */
  static void runOnRequestTimeout(
      Runnable task, @Nullable CancellableTask cancelTask, QueryCancellation cancellation) {
    // Other routes still interrupt threads of this pool; drop an interrupt one of them left behind.
    Thread.interrupted();
    setCancellableTask(cancelTask);
    // The scope comes first, so from here a cancel is answered by this thread, after it accounted
    // its work, and not at once.
    try (QueryCancellation.Scope ignored = cancellation.enterThread()) {
      ThreadResourceAccounting.Scope accounting = ThreadResourceAccounting.enter(cancelTask);
      try {
        task.run();
      } finally {
        accounting.close();
      }
    } finally {
      clearCancellableTask();
      // An answer after the query was already answered is dropped, and with it the profile clear.
      QueryProfiling.clear();
      // Drop an interrupt that another route's timer sent while this query ran.
      Thread.interrupted();
    }
  }

  static final String TIMEOUT_REASON_PREFIX = "Query execution timed out after ";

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
   * {@code OpenSearchIndexEnumerator#moveNext} tests {@link CancellableTask#isCancelled()} per row.
   * The interrupt releases a thread blocked on a fetch. Cancelling through the task manager also
   * cancels the query's cancellable child tasks, such as its searches, and refuses the child
   * requests it would start afterwards, such as a point-in-time creation. Once the task manager no
   * longer tracks the query's task, as for an asynchronous query whose submit has returned, the
   * query's running children are found by their parent task id instead, and a child request started
   * after that is not refused.
   */
  static void expire(
      @Nullable CancellableTask cancelTask,
      Thread executionThread,
      TimeValue timeout,
      ThreadPool threadPool,
      Supplier<TaskManager> taskManager) {
    try {
      if (cancelTask != null && !cancelTask.isCancelled()) {
        cancelWithChildren(cancelTask, TIMEOUT_REASON_PREFIX + timeout, threadPool, taskManager);
      }
    } finally {
      // Also when cancelling failed, so a thread blocked on a fetch is still released.
      executionThread.interrupt();
    }
  }

  /**
   * Cancels the query's task and the tasks it started. Runs as the system, not the query's user, as
   * OpenSearch does when a REST channel closes. On this node the bans run inline, so they take
   * effect before the interrupt. A point-in-time creation already running is cancelled only where
   * OpenSearch makes it cancellable. A failure is logged, as {@code TransportPPLQueryAction} does
   * when it cancels an async query's searches.
   */
  private static void cancelWithChildren(
      CancellableTask task,
      String reason,
      ThreadPool threadPool,
      Supplier<TaskManager> taskManager) {
    try (StoredContext ignored = threadPool.getThreadContext().stashWithOrigin(TASKS_ORIGIN)) {
      TaskManager manager;
      try {
        manager = taskManager.get();
        // Records the child nodes before it marks the task, so the searches are still cancelled if
        // the query fails on the mark and unregisters its task.
        manager.cancelTaskAndDescendants(task, reason, false, ActionListener.wrap(() -> {}));
      } finally {
        // Sets the reason timedOut() reads when the call above did not mark the task, because the
        // task manager no longer tracks it or the call failed. Otherwise a no-op.
        task.cancel(reason);
      }
      // Checked after the call. A task is never registered again, so one tracked now was tracked
      // during the call, which banned its children.
      if (manager.getCancellableTask(task.getId()) == null) {
        cancelChildren(manager, task, reason);
      }
    } catch (RuntimeException e) {
      LOG.warn("Failed to cancel the searches of timed-out query task {}", task.getId(), e);
    }
  }

  /**
   * Cancels the tasks on this node whose parent is {@code parent}, as {@code _tasks/_cancel} with a
   * {@code parent_task_id} does on each node. The query starts its child requests through this
   * node's client, so their tasks are all registered here.
   */
  private static void cancelChildren(TaskManager manager, CancellableTask parent, String reason) {
    TaskId parentId = new TaskId(manager.localNode().getId(), parent.getId());
    for (CancellableTask child : manager.getCancellableTasks().values()) {
      if (parentId.equals(child.getParentTaskId())) {
        manager.cancelTaskAndDescendants(child, reason, false, ActionListener.wrap(() -> {}));
      }
    }
  }

  private Runnable withCurrentContext(final Runnable task) {
    final Map<String, String> currentContext = ThreadContext.getImmutableContext();
    return () -> {
      ThreadContext.putAll(currentContext);
      task.run();
    };
  }
}
