/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_COMPLEX_WORKER_THREAD_POOL_NAME;
import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_WORKER_THREAD_POOL_NAME;

import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.JaninoRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQueryBase;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.util.Holder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.exception.CalciteUnsupportedException;
import org.opensearch.sql.executor.ExecutionDispatcher;
import org.opensearch.sql.executor.ExecutionEngine;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.monitor.profile.ProfileContext;
import org.opensearch.sql.monitor.profile.QueryProfiling;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.Scheduler.Cancellable;
import org.opensearch.threadpool.ThreadPool;

/**
 * Dispatches query execution to either the fast or complex worker thread pool based on whether the
 * plan contains scripts. Plans with scripts require in-memory evaluation and are routed to the
 * complex pool so they don't block fast pushdown-only queries.
 */
@RequiredArgsConstructor
public class ThreadPoolExecutionDispatcher implements ExecutionDispatcher {

  private static final Logger LOG = LogManager.getLogger(ThreadPoolExecutionDispatcher.class);

  private final ThreadPool threadPool;
  private final Settings settings;
  private final Supplier<TaskManager> taskManager;

  @Override
  public void dispatch(
      RelNode plan,
      CalcitePlanContext context,
      ResponseListener<ExecutionEngine.QueryResponse> listener,
      ExecutionEngine engine) {
    dispatchInternal(plan, context, () -> engine.execute(plan, context, listener), listener);
  }

  @Override
  public void dispatchTask(RelNode plan, CalcitePlanContext context, Runnable task) {
    dispatchInternal(plan, context, task, null);
  }

  /** Same mapping as {@code QueryService#propagateCalciteError}. */
  static Exception asException(Throwable t) {
    if (t instanceof StackOverflowError sof) {
      return RegexCommonUtils.recursionAborted(LOG, sof);
    }
    if (t instanceof Exception e) {
      return e;
    }
    if (t instanceof ExceptionInInitializerError init
        && init.getException() instanceof Exception e) {
      return e;
    }
    return new CalciteUnsupportedException(t.getMessage(), t);
  }

  private void dispatchInternal(
      RelNode optimizedPlan,
      CalcitePlanContext context,
      Runnable task,
      @Nullable ResponseListener<?> failureListener) {
    if (isComplexPoolEnabled() && ScriptDetector.hasScripts(optimizedPlan)) {
      LOG.debug("Query plan contains scripts, dispatching to complex worker pool");
      // Capture thread-local state to propagate across thread boundary
      Map<String, String> ctx = ThreadContext.getImmutableContext();
      CancellableTask cancellableTask = OpenSearchQueryManager.getCancellableTask();
      ProfileContext profileContext = QueryProfiling.current();
      CalcitePlanContext.ThreadLocalSnapshot snapshot = CalcitePlanContext.snapshotThreadLocals();
      @Nullable JaninoRelMetadataProvider metadataProvider =
          RelMetadataQueryBase.THREAD_PROVIDERS.get();
      long currentTime = Hook.CURRENT_TIME.get(-1L);
      TimeValue timeout = settings.getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT);
      // A request that times out by itself needs no timer or poller on this hop: the complex
      // thread works on the query in its own scope, where a cancel interrupts it.
      QueryCancellation cancellation = cancellationOf(context);
      boolean requestTimeout = cancellation.hasRequestTimeout();
      if (requestTimeout) {
        // A cancelled query fails now instead of waiting in the queue only to stop.
        cancellation.checkCancelled();
      }

      Runnable complexTask =
          () -> {
            final Thread executionThread = Thread.currentThread();
            final AtomicBoolean deadlineExpired = new AtomicBoolean(false);
            Cancellable timeoutHandle = NOOP_CANCELLABLE;
            Cancellable cancelPoller = NOOP_CANCELLABLE;
            if (requestTimeout) {
              // Other routes still interrupt threads of this pool; drop what one left behind.
              Thread.interrupted();
            } else {
              timeoutHandle =
                  threadPool.schedule(
                      () -> {
                        LOG.warn(
                            "Query execution timed out after {}. Stopping the query.", timeout);
                        deadlineExpired.set(true);
                        OpenSearchQueryManager.expire(
                            cancellableTask, executionThread, timeout, threadPool, taskManager);
                      },
                      timeout,
                      ThreadPool.Names.GENERIC);
              cancelPoller = scheduleCancellationPoller(cancellableTask, executionThread);
            }
            Hook.Closeable hookHandle = null;
            ThreadResourceAccounting.Scope accounting = ThreadResourceAccounting.Scope.NOOP;
            QueryCancellation.Scope working = cancellation.enterThread();
            try {
              // Restore state from caller thread
              ThreadContext.putAll(ctx);
              OpenSearchQueryManager.setCancellableTask(cancellableTask);
              QueryProfiling.set(profileContext);
              CalcitePlanContext.restoreThreadLocals(snapshot);
              // Override execution pool to indicate complex pool
              CalcitePlanContext.executionPool.set(SQL_COMPLEX_WORKER_THREAD_POOL_NAME);
              if (metadataProvider != null) {
                RelMetadataQueryBase.THREAD_PROVIDERS.set(metadataProvider);
              }
              if (currentTime >= 0) {
                hookHandle =
                    Hook.CURRENT_TIME.addThread((Consumer<Holder<Long>>) h -> h.set(currentTime));
              }
              // Script plans do their real work on this thread, so account it to the query here.
              accounting = ThreadResourceAccounting.enter(cancellableTask);
              task.run();
            } catch (StackOverflowError | ExceptionInInitializerError | Exception t) {
              // A stack overflow here would hit the uncaught-exception handler and exit the node.
              Exception e = asException(t);
              Exception failure = e;
              if (OpenSearchQueryManager.timedOut(cancellableTask, deadlineExpired)) {
                LOG.error("Query was stopped after exceeding the timeout of {}", timeout);
                failure = new QueryTimeoutException(timeout);
              } else if (requestTimeout && cancellation.isCancelled()) {
                // The listener answers with the cancellation's failure.
                LOG.debug("Cancelled query stopped on complex pool", e);
              } else {
                LOG.error("Exception during task execution on complex pool", e);
              }
              if (failureListener != null) {
                failureListener.onFailure(failure);
              }
            } finally {
              working.close();
              timeoutHandle.cancel();
              cancelPoller.cancel();
              Thread.interrupted();
              if (hookHandle != null) {
                hookHandle.close();
              }
              accounting.close();
              OpenSearchQueryManager.clearCancellableTask();
              RelMetadataQueryBase.THREAD_PROVIDERS.remove();
              CalcitePlanContext.clearTimewrapSignals();
              QueryProfiling.clear();
            }
          };
      // Until a complex thread takes the task, no thread works on the query, so with a request
      // timeout a cancel fails it at once and the task then does nothing.
      AtomicBoolean claimed = new AtomicBoolean();
      Runnable queuedTask =
          () -> {
            if (claimed.compareAndSet(false, true)) {
              complexTask.run();
            }
          };
      try {
        // The executor runs the task in this thread's ThreadContext.
        threadPool.executor(SQL_COMPLEX_WORKER_THREAD_POOL_NAME).execute(queuedTask);
        if (requestTimeout && failureListener != null) {
          // Runs at once if the task is already cancelled.
          cancellableTask.addOnCancelledCallback(
              () -> {
                if (claimed.compareAndSet(false, true)) {
                  Runnable answer =
                      () -> failureListener.onFailure(cancellation.failureReport(null));
                  // Not on the thread that cancels, unless the pool refuses it.
                  try {
                    threadPool.generic().execute(answer);
                  } catch (RejectedExecutionException e) {
                    answer.run();
                  }
                }
              });
        }
      } catch (OpenSearchRejectedExecutionException e) {
        WorkerPoolSaturatedException saturated =
            new WorkerPoolSaturatedException(SQL_COMPLEX_WORKER_THREAD_POOL_NAME);
        if (failureListener == null) {
          throw saturated;
        }
        failureListener.onFailure(saturated);
      }
    } else {
      CalcitePlanContext.executionPool.set(SQL_WORKER_THREAD_POOL_NAME);
      try {
        task.run();
      } catch (RuntimeException e) {
        // Synchronous, so QueryService reports it before OpenSearchQueryManager's catch sees it.
        if (OpenSearchQueryManager.timedOut(OpenSearchQueryManager.getCancellableTask(), null)) {
          TimeValue timeout = settings.getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT);
          LOG.error("Query was stopped after exceeding the timeout of {}", timeout);
          throw new QueryTimeoutException(timeout);
        }
        throw e;
      }
    }
  }

  private static QueryCancellation cancellationOf(@Nullable CalcitePlanContext context) {
    return context == null || context.cancellation == null
        ? QueryCancellation.NONE
        : context.cancellation;
  }

  private static final TimeValue CANCEL_POLL_INTERVAL = new TimeValue(500);
  private static final Cancellable NOOP_CANCELLABLE =
      new Cancellable() {
        @Override
        public boolean cancel() {
          return false;
        }

        @Override
        public boolean isCancelled() {
          return false;
        }
      };

  /**
   * Polls the cancellable task and interrupts the execution thread when cancelled. This bridges the
   * gap where OpenSearchQueryManager's timeout interrupt targets the sql-worker thread but
   * execution has moved to the complex-worker thread.
   */
  private Cancellable scheduleCancellationPoller(
      @Nullable CancellableTask cancellableTask, Thread executionThread) {
    if (cancellableTask == null) {
      return NOOP_CANCELLABLE;
    }
    return threadPool.scheduleWithFixedDelay(
        () -> {
          if (cancellableTask.isCancelled()) {
            LOG.debug("Task cancelled, interrupting complex pool execution thread");
            executionThread.interrupt();
          }
        },
        CANCEL_POLL_INTERVAL,
        ThreadPool.Names.GENERIC);
  }

  private boolean isComplexPoolEnabled() {
    return settings.getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED);
  }
}
