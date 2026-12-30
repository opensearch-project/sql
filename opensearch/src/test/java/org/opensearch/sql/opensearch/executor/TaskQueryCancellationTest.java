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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.executor.QueryCancellation;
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
  void theRequestTimeoutFailsWithA408NamingTheTimeout() {
    TimeValue timeout = TimeValue.timeValueSeconds(5);
    TaskQueryCancellation withTimeout = new TaskQueryCancellation(task, timeout);
    assertTrue(withTimeout.hasRequestTimeout());
    assertFalse(cancellation.hasRequestTimeout());

    task.cancel("Cancellation timeout of 5s is expired");

    QueryTimeoutException failure =
        assertInstanceOf(QueryTimeoutException.class, withTimeout.failure());
    assertEquals(RestStatus.REQUEST_TIMEOUT, failure.status());
    assertEquals("Query execution timed out after 5s", failure.getMessage());
    // Without a request timeout the same reason is just a cancel.
    assertInstanceOf(TaskCancelledException.class, cancellation.failure());
  }

  @Test
  void aTimeoutReasonForAnotherTimeoutIsACancel() {
    TaskQueryCancellation withTimeout =
        new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));

    task.cancel("Cancellation timeout of 6s is expired");

    assertInstanceOf(TaskCancelledException.class, withTimeout.failure());
  }

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  @Test
  void withoutARequestTimeoutAThreadIsNeitherCountedNorInterrupted() {
    try (QueryCancellation.Scope ignored = cancellation.enterThread()) {
      assertTrue(cancellation.isIdle());
      task.cancel("by user request");
      assertFalse(Thread.currentThread().isInterrupted());
    }
  }

  @Test
  void aQueryIsIdleUntilAThreadEntersAndAgainOnceEveryThreadLeft() {
    TaskQueryCancellation timed = new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));
    assertTrue(timed.isIdle());

    QueryCancellation.Scope first = timed.enterThread();
    QueryCancellation.Scope second = timed.enterThread();
    assertFalse(timed.isIdle());
    first.close();
    assertFalse(timed.isIdle());
    second.close();
    assertTrue(timed.isIdle());
    // Closing again counts nothing twice.
    second.close();
    assertTrue(timed.isIdle());
  }

  @Test
  void aCancelInterruptsTheWorkingThreadAndItsScopeClearsTheInterrupt() throws Exception {
    TaskQueryCancellation timed = new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));
    CountDownLatch entered = new CountDownLatch(1);
    AtomicBoolean interruptedInScope = new AtomicBoolean();
    AtomicBoolean interruptedAfter = new AtomicBoolean(true);
    Thread worker =
        new Thread(
            () -> {
              try (QueryCancellation.Scope ignored = timed.enterThread()) {
                entered.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                // Waits as a blocking call does, and leaves the interrupt set.
                while (!Thread.currentThread().isInterrupted() && System.nanoTime() < deadline) {
                  LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
                interruptedInScope.set(Thread.currentThread().isInterrupted());
              }
              interruptedAfter.set(Thread.currentThread().isInterrupted());
            });
    worker.start();
    assertTrue(entered.await(10, TimeUnit.SECONDS));

    task.cancel("by user request");
    worker.join(TimeUnit.SECONDS.toMillis(10));

    assertFalse(worker.isAlive());
    assertTrue(interruptedInScope.get(), "the cancel interrupted the working thread");
    assertFalse(interruptedAfter.get(), "the scope cleared the interrupt it set");
    assertTrue(timed.isIdle());
  }

  @Test
  void aThreadThatEntersACancelledQueryIsInterruptedAtOnce() {
    TaskQueryCancellation timed = new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));
    task.cancel("by user request");

    try (QueryCancellation.Scope ignored = timed.enterThread()) {
      assertTrue(Thread.currentThread().isInterrupted());
      assertFalse(timed.isIdle());
    }

    assertFalse(Thread.currentThread().isInterrupted());
    assertTrue(timed.isIdle());
  }

  @Test
  void aCancelAfterTheScopeClosedDoesNotInterrupt() {
    TaskQueryCancellation timed = new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));
    timed.enterThread().close();

    task.cancel("by user request");

    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void anInterruptTheScopeDidNotSetIsKept() {
    TaskQueryCancellation timed = new TaskQueryCancellation(task, TimeValue.timeValueSeconds(5));

    try (QueryCancellation.Scope ignored = timed.enterThread()) {
      Thread.currentThread().interrupt();
    }

    assertTrue(Thread.currentThread().isInterrupted());
  }

  @Test
  void cancelsAndClosesRacingLeaveNoInterruptBehind() throws Exception {
    for (int round = 0; round < 200; round++) {
      CancellableTask racing =
          new CancellableTask(round, "transport", "action", "", TaskId.EMPTY_TASK_ID, Map.of()) {
            @Override
            public boolean shouldCancelChildrenOnCancellation() {
              return true;
            }
          };
      TaskQueryCancellation timed =
          new TaskQueryCancellation(racing, TimeValue.timeValueSeconds(5));
      AtomicBoolean interruptedAfter = new AtomicBoolean(true);
      Thread worker =
          new Thread(
              () -> {
                timed.enterThread().close();
                // Nothing interrupts a thread whose scope closed, so a short sleep completes.
                try {
                  Thread.sleep(5);
                  interruptedAfter.set(Thread.currentThread().isInterrupted());
                } catch (InterruptedException e) {
                  interruptedAfter.set(true);
                }
              });
      Thread canceller = new Thread(() -> racing.cancel("by user request"));
      worker.start();
      canceller.start();
      worker.join();
      canceller.join();
      assertFalse(interruptedAfter.get(), "round " + round);
      assertTrue(timed.isIdle());
    }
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
