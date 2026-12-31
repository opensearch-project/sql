/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_COMPLEX_WORKER_THREAD_POOL_NAME;
import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_WORKER_THREAD_POOL_NAME;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.ast.tree.UnresolvedPlan;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.ExecutionEngine;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryId;
import org.opensearch.sql.executor.QueryService;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.executor.execution.AbstractPlan;
import org.opensearch.sql.executor.execution.QueryPlan;
import org.opensearch.sql.opensearch.storage.scan.AbstractCalciteIndexScan;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownContext;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.node.NodeClient;

/**
 * A query whose request times out by itself runs with no plugin timer or poller. Its threads work
 * on it inside the cancellation's scope, where a cancel interrupts them, and leave no interrupt
 * behind.
 */
class RequestTimeoutWorkerTest {

  private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(5);

  private final ThreadPool threadPool = mock(ThreadPool.class);
  private final TaskManager taskManager = mock(TaskManager.class);
  private final Settings settings = mock(Settings.class);
  private final ExecutorService pool = mock(ExecutorService.class);
  private final TestTask task = new TestTask(7);
  private final TaskQueryCancellation cancellation = new TaskQueryCancellation(task, TIMEOUT);

  @BeforeEach
  void setUp() {
    when(threadPool.getThreadContext())
        .thenReturn(new ThreadContext(org.opensearch.common.settings.Settings.EMPTY));
    when(settings.getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT)).thenReturn(TIMEOUT);
    doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return null;
            })
        .when(pool)
        .execute(any());
  }

  @AfterEach
  void tearDown() {
    OpenSearchQueryManager.clearCancellableTask();
    Thread.interrupted();
  }

  // --- OpenSearchQueryManager ---

  @Test
  void aQueryWithARequestTimeoutRunsWithNoTimerAndWithoutAStaleInterrupt() {
    AtomicBoolean interruptedInQuery = new AtomicBoolean(true);
    AtomicBoolean idleInQuery = new AtomicBoolean(true);
    AtomicReference<CancellableTask> taskInQuery = new AtomicReference<>();
    AbstractPlan plan =
        plan(
            () -> {
              interruptedInQuery.set(Thread.currentThread().isInterrupted());
              idleInQuery.set(cancellation.isIdle());
              taskInQuery.set(OpenSearchQueryManager.getCancellableTask());
            });
    plan.setCancellation(cancellation);

    // Another route left an interrupt on this pooled thread.
    Thread.currentThread().interrupt();
    submit(plan);

    assertFalse(interruptedInQuery.get());
    assertFalse(idleInQuery.get(), "the worker works on the query while it runs");
    assertTrue(cancellation.isIdle());
    assertSame(task, taskInQuery.get());
    assertNull(OpenSearchQueryManager.getCancellableTask());
    verify(threadPool, never()).schedule(any(), any(), any());
  }

  @Test
  void aCancelInterruptsTheQuerysThreadSoABlockingWaitEnds() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    AtomicBoolean waitEnded = new AtomicBoolean();
    AtomicBoolean interruptedAfter = new AtomicBoolean(true);
    AbstractPlan plan =
        plan(
            () -> {
              started.countDown();
              try {
                new CountDownLatch(1).await(10, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                waitEnded.set(true);
              }
            });
    plan.setCancellation(cancellation);
    Thread worker =
        new Thread(
            () -> {
              submit(plan);
              interruptedAfter.set(Thread.currentThread().isInterrupted());
            });
    worker.start();
    assertTrue(started.await(10, TimeUnit.SECONDS));

    task.cancel("by user request");
    worker.join(TimeUnit.SECONDS.toMillis(10));

    assertFalse(worker.isAlive());
    assertTrue(waitEnded.get(), "the cancel ended the wait");
    assertFalse(interruptedAfter.get());
  }

  @Test
  void theWorkerKeepsNoInterruptOnceItsScopeClosed() throws Exception {
    // Cancelled while it runs, on this thread, so the scope interrupts it.
    AbstractPlan plan = plan(() -> task.cancel("by user request"));
    plan.setCancellation(cancellation);

    submit(plan);
    assertFalse(Thread.currentThread().isInterrupted(), "the scope cleared its interrupt");

    // A cancel after the scope closed does not interrupt the thread.
    TestTask later = new TestTask(8);
    TaskQueryCancellation laterCancellation = new TaskQueryCancellation(later, TIMEOUT);
    AbstractPlan done = plan(() -> {});
    done.setCancellation(laterCancellation);
    submit(done);
    Thread canceller = new Thread(() -> later.cancel("by user request"));
    canceller.start();
    canceller.join();

    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void anInterruptFromElsewhereIsNotLeftOnThePooledThread() {
    // As a timer of another route would send it, late, to a thread that now runs this query.
    AbstractPlan plan = plan(() -> Thread.currentThread().interrupt());
    plan.setCancellation(cancellation);

    submit(plan);

    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void aQueryWithoutARequestTimeoutKeepsThePluginTimer() {
    when(threadPool.schedule(any(), any(), any()))
        .thenReturn(mock(org.opensearch.threadpool.Scheduler.ScheduledCancellable.class));
    AbstractPlan plan = plan(() -> {});
    plan.setCancellation(new TaskQueryCancellation(task));

    submit(plan);

    verify(threadPool).schedule(any(), eq(TIMEOUT), eq(ThreadPool.Names.GENERIC));
  }

  private void submit(AbstractPlan plan) {
    NodeClient client = mock(NodeClient.class);
    when(client.threadPool()).thenReturn(threadPool);
    when(threadPool.executor(SQL_WORKER_THREAD_POOL_NAME)).thenReturn(pool);
    OpenSearchQueryManager.setCancellableTask(task);
    new OpenSearchQueryManager(client, settings, () -> taskManager).submit(plan);
  }

  private static AbstractPlan plan(Runnable execution) {
    return new QueryPlan(
        mock(QueryId.class),
        mock(QueryType.class),
        mock(UnresolvedPlan.class),
        mock(QueryService.class),
        mock(ResponseListener.class)) {
      @Override
      public void execute() {
        execution.run();
      }
    };
  }

  // --- ThreadPoolExecutionDispatcher, complex pool ---

  @Test
  void theComplexHopArmsNoTimerOrPollerAndACancelInterruptsTheComplexThread() throws Exception {
    givenTheComplexPool();
    CalcitePlanContext context = contextWith(cancellation);
    ExecutionEngine engine = mock(ExecutionEngine.class);
    @SuppressWarnings("unchecked")
    ResponseListener<ExecutionEngine.QueryResponse> listener = mock(ResponseListener.class);
    AbstractCalciteIndexScan scan = scanWithScripts();
    AtomicBoolean interruptedAtStart = new AtomicBoolean(true);
    AtomicBoolean interruptedByCancel = new AtomicBoolean();
    AtomicBoolean idleInQuery = new AtomicBoolean(true);
    doAnswer(
            invocation -> {
              interruptedAtStart.set(Thread.currentThread().isInterrupted());
              idleInQuery.set(cancellation.isIdle());
              task.cancel("by user request");
              interruptedByCancel.set(Thread.currentThread().isInterrupted());
              throw new TaskCancelledException("The task is cancelled.");
            })
        .when(engine)
        .execute(scan, context, listener);

    OpenSearchQueryManager.setCancellableTask(task);
    Thread.currentThread().interrupt();
    new ThreadPoolExecutionDispatcher(threadPool, settings, () -> taskManager)
        .dispatch(scan, context, listener, engine);

    assertFalse(interruptedAtStart.get(), "a stale interrupt is dropped");
    assertFalse(idleInQuery.get(), "the complex thread works on the query");
    assertTrue(interruptedByCancel.get(), "the cancel interrupts the complex thread");
    assertFalse(Thread.currentThread().isInterrupted(), "and leaves no interrupt behind");
    assertTrue(cancellation.isIdle());
    verify(threadPool, never()).schedule(any(), any(), any());
    verify(threadPool, never()).scheduleWithFixedDelay(any(), any(), any());
    verify(listener).onFailure(any(TaskCancelledException.class));
  }

  @Test
  void aQueuedQueryIsAnsweredWhenTheGenericPoolRefusesTheAnswer() throws Exception {
    givenTheComplexPool();
    doAnswer(invocation -> null).when(pool).execute(any());
    ExecutorService generic = mock(ExecutorService.class);
    doThrow(new RejectedExecutionException("shutting down")).when(generic).execute(any());
    when(threadPool.generic()).thenReturn(generic);
    @SuppressWarnings("unchecked")
    ResponseListener<ExecutionEngine.QueryResponse> listener = mock(ResponseListener.class);
    OpenSearchQueryManager.setCancellableTask(task);
    new ThreadPoolExecutionDispatcher(threadPool, settings, () -> taskManager)
        .dispatch(
            scanWithScripts(), contextWith(cancellation), listener, mock(ExecutionEngine.class));

    task.cancel("by user request");

    verify(listener).onFailure(any(ErrorReport.class));
  }

  @Test
  void aQueryCancelledBeforeTheHopFailsWithoutWaitingInTheQueue() throws Exception {
    givenTheComplexPool();
    CalcitePlanContext context = contextWith(cancellation);
    ExecutionEngine engine = mock(ExecutionEngine.class);
    @SuppressWarnings("unchecked")
    ResponseListener<ExecutionEngine.QueryResponse> listener = mock(ResponseListener.class);
    task.cancel("by user request");

    assertThrows(
        TaskCancelledException.class,
        () ->
            new ThreadPoolExecutionDispatcher(threadPool, settings, () -> taskManager)
                .dispatch(scanWithScripts(), context, listener, engine));

    verify(pool, never()).execute(any());
    verify(engine, never()).execute(any(RelNode.class), any(), any());
  }

  @Test
  void aCancelFailsAQueryThatStillWaitsForAComplexThread() throws Exception {
    givenTheComplexPool();
    AtomicReference<Runnable> queued = new AtomicReference<>();
    doAnswer(
            invocation -> {
              queued.set(invocation.getArgument(0));
              return null;
            })
        .when(pool)
        .execute(any());
    ExecutorService generic = mock(ExecutorService.class);
    doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return null;
            })
        .when(generic)
        .execute(any());
    when(threadPool.generic()).thenReturn(generic);
    CalcitePlanContext context = contextWith(cancellation);
    ExecutionEngine engine = mock(ExecutionEngine.class);
    @SuppressWarnings("unchecked")
    ResponseListener<ExecutionEngine.QueryResponse> listener = mock(ResponseListener.class);
    OpenSearchQueryManager.setCancellableTask(task);
    new ThreadPoolExecutionDispatcher(threadPool, settings, () -> taskManager)
        .dispatch(scanWithScripts(), context, listener, engine);
    verify(listener, never()).onFailure(any());

    task.cancel("by user request");

    verify(listener).onFailure(any(ErrorReport.class));
    // The complex thread that takes the task later finds it answered.
    queued.get().run();
    verify(engine, never()).execute(any(RelNode.class), any(), any());
    verify(listener).onFailure(any());
  }

  private void givenTheComplexPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(threadPool.executor(SQL_COMPLEX_WORKER_THREAD_POOL_NAME)).thenReturn(pool);
  }

  private static CalcitePlanContext contextWith(QueryCancellation cancellation) throws Exception {
    CalcitePlanContext context = mock(CalcitePlanContext.class);
    Field field = CalcitePlanContext.class.getField("cancellation");
    field.setAccessible(true);
    field.set(context, cancellation);
    return context;
  }

  private static AbstractCalciteIndexScan scanWithScripts() {
    AbstractCalciteIndexScan scan = mock(AbstractCalciteIndexScan.class);
    PushDownContext ctx = mock(PushDownContext.class);
    when(ctx.isScriptPushed()).thenReturn(true);
    when(scan.getPushDownContext()).thenReturn(ctx);
    when(scan.getInputs()).thenReturn(List.of());
    doAnswer(invocation -> null).when(scan).childrenAccept(any(RelVisitor.class));
    return scan;
  }

  private static final class TestTask extends CancellableTask {
    TestTask(long id) {
      super(id, "transport", "test", "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    @Override
    public boolean shouldCancelChildrenOnCancellation() {
      return true;
    }
  }
}
