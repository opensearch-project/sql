/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_COMPLEX_WORKER_THREAD_POOL_NAME;
import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_WORKER_THREAD_POOL_NAME;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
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
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.monitor.profile.ProfileContext;
import org.opensearch.sql.monitor.profile.QueryProfiling;
import org.opensearch.tasks.CancellableTask;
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
    if (t instanceof StackOverflowError) {
      return new IllegalArgumentException(RegexCommonUtils.RECURSION_ABORTED_MESSAGE, t);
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

      Runnable complexTask =
          () -> {
            final Thread executionThread = Thread.currentThread();
            final AtomicBoolean deadlineExpired = new AtomicBoolean(false);
            Cancellable timeoutHandle =
                threadPool.schedule(
                    () -> {
                      LOG.warn("Query execution timed out after {}. Stopping the query.", timeout);
                      deadlineExpired.set(true);
                      OpenSearchQueryManager.expire(cancellableTask, executionThread, timeout);
                    },
                    timeout,
                    ThreadPool.Names.GENERIC);
            Cancellable cancelPoller = scheduleCancellationPoller(cancellableTask, executionThread);
            Hook.Closeable hookHandle = null;
            ThreadResourceAccounting.Scope accounting = ThreadResourceAccounting.Scope.NOOP;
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
              // StackOverflowError (a regex or expression that overflowed the stack) is caught
              // because, left uncaught on this pool, it reaches the uncaught-exception handler and
              // exits the node. ExceptionInInitializerError and Exception are caught to report the
              // failure through the listener, or the client would wait forever. OutOfMemoryError
              // and other VM/linkage errors are not in this catch and still propagate.
              Exception e = asException(t);
              Exception failure = e;
              if (OpenSearchQueryManager.timedOut(cancellableTask, deadlineExpired)) {
                LOG.error("Query was stopped after exceeding the timeout of {}", timeout);
                failure = new QueryTimeoutException(timeout);
              } else {
                LOG.error("Exception during task execution on complex pool", e);
              }
              if (failureListener != null) {
                failureListener.onFailure(failure);
              }
            } finally {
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
      try {
        // The executor runs the task in this thread's ThreadContext.
        threadPool.executor(SQL_COMPLEX_WORKER_THREAD_POOL_NAME).execute(complexTask);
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
