/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import javax.annotation.Nullable;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.unit.TimeValue;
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

  /** The request's own timeout, which OpenSearch's task cancellation enforces, or null. */
  @Nullable private final TimeValue requestTimeout;

  /** The reason OpenSearch cancels the task with once {@link #requestTimeout} expires. */
  @Nullable private final String requestTimeoutReason;

  /** How many threads work on the query now, each inside an {@link #enterThread} scope. */
  private int workingThreads;

  public TaskQueryCancellation(CancellableTask task) {
    this(task, null);
  }

  /**
   * @param requestTimeout the timeout that {@code TimeoutTaskCancellationUtility} enforces for this
   *     request, or null when the query keeps the plugin's own timer
   */
  public TaskQueryCancellation(CancellableTask task, @Nullable TimeValue requestTimeout) {
    this.task = task;
    this.requestTimeout = requestTimeout;
    this.requestTimeoutReason = requestTimeout == null ? null : timeoutReason(requestTimeout);
  }

  /**
   * The reason {@code TimeoutTaskCancellationUtility} cancels a task with once {@code timeout}
   * expires. Its text is OpenSearch's; a test runs the utility to check that it still matches.
   */
  static String timeoutReason(TimeValue timeout) {
    return "Cancellation timeout of " + timeout + " is expired";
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
    if (reason != null && reason.equals(requestTimeoutReason)) {
      return new QueryTimeoutException(requestTimeout);
    }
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
  public boolean hasRequestTimeout() {
    return requestTimeout != null;
  }

  /**
   * Without a request timeout, does nothing. With one, counts the current thread as working on the
   * query until the scope closes, and interrupts it if the task is cancelled meanwhile, at once if
   * it already is.
   */
  @Override
  public Scope enterThread() {
    if (requestTimeout == null) {
      return () -> {};
    }
    synchronized (this) {
      workingThreads++;
    }
    WorkingThread working = new WorkingThread(Thread.currentThread());
    working.registration = task.addOnCancelledCallback(working::interrupt);
    return working;
  }

  /**
   * Whether no worker thread is in an {@link #enterThread} scope: the query waits in a queue for a
   * worker, or is still parsing on the request thread.
   */
  public synchronized boolean isIdle() {
    return workingThreads == 0;
  }

  @Override
  public String toString() {
    return "TaskQueryCancellation[task=" + task.getId() + "]";
  }

  /** A thread working on the query, which a cancel of the task interrupts until it is done. */
  private final class WorkingThread implements Scope {

    /** Null once the scope is closed, after which nothing interrupts the thread. */
    @Nullable private Thread thread;

    /** Whether this scope interrupted the thread. */
    private boolean interrupted;

    /** Set once, on the working thread, right after the scope is created. */
    private Releasable registration = () -> {};

    private WorkingThread(Thread thread) {
      this.thread = thread;
    }

    private synchronized void interrupt() {
      if (thread != null) {
        interrupted = true;
        thread.interrupt();
      }
    }

    /** Must run on the working thread. */
    @Override
    public void close() {
      synchronized (this) {
        if (thread == null) {
          return;
        }
        thread = null;
        if (interrupted) {
          // So the pooled thread starts its next task without the interrupt this scope set.
          Thread.interrupted();
        }
      }
      registration.close();
      synchronized (TaskQueryCancellation.this) {
        workingThreads--;
      }
    }
  }
}
