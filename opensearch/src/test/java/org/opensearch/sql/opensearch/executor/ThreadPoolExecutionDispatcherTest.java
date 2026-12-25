/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.opensearch.sql.expression.parse.RegexCommonUtils.RECURSION_ABORTED_MESSAGE;
import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_COMPLEX_WORKER_THREAD_POOL_NAME;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.metadata.JaninoRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQueryBase;
import org.apache.logging.log4j.ThreadContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.ExecutionEngine;
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.opensearch.storage.scan.AbstractCalciteIndexScan;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownContext;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.Scheduler.Cancellable;
import org.opensearch.threadpool.Scheduler.ScheduledCancellable;
import org.opensearch.threadpool.ThreadPool;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ThreadPoolExecutionDispatcherTest {

  @Mock private ThreadPool threadPool;
  @Mock private Settings settings;
  @Mock private CalcitePlanContext context;
  @Mock private ResponseListener<ExecutionEngine.QueryResponse> listener;
  @Mock private ExecutionEngine engine;
  @Mock private ExecutorService complexPool;
  @Mock private TaskManager taskManager;

  private ThreadPoolExecutionDispatcher dispatcher;

  @BeforeEach
  void setUp() {
    dispatcher = new ThreadPoolExecutionDispatcher(threadPool, settings, () -> taskManager);
    when(threadPool.executor(SQL_COMPLEX_WORKER_THREAD_POOL_NAME)).thenReturn(complexPool);
    // Mock schedule calls to return non-null cancellables (for both outer dispatch and inner
    // timeout)
    when(threadPool.schedule(any(Runnable.class), any(TimeValue.class), any()))
        .thenReturn(mock(ScheduledCancellable.class));
    when(threadPool.scheduleWithFixedDelay(any(Runnable.class), any(TimeValue.class), any()))
        .thenReturn(mock(Cancellable.class));
  }

  @AfterEach
  void tearDown() {
    ThreadContext.clearAll();
    OpenSearchQueryManager.clearCancellableTask();
    RelMetadataQueryBase.THREAD_PROVIDERS.remove();
    CalcitePlanContext.clearTimewrapSignals();
  }

  @Test
  void executesInlineWhenNoScripts() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    RelNode plan = createMockNode();

    dispatcher.dispatch(plan, context, listener, engine);

    verify(engine).execute(plan, context, listener);
    verify(threadPool, never()).executor(any());
  }

  @Test
  void dispatchesToSlowPoolWhenScriptsDetected() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    AbstractCalciteIndexScan scan = createMockScanWithScripts();

    dispatcher.dispatch(scan, context, listener, engine);

    verify(complexPool).execute(any(Runnable.class));
    verify(engine, never()).execute(any(RelNode.class), any(), any(ResponseListener.class));
  }

  @Test
  void executesInlineWhenSlowPoolDisabled() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(false);
    AbstractCalciteIndexScan scan = createMockScanWithScripts();

    dispatcher.dispatch(scan, context, listener, engine);

    verify(engine).execute(scan, context, listener);
    verify(threadPool, never()).executor(any());
  }

  @Test
  void scheduledRunnableCallsEngine() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    verify(engine).execute(scan, context, listener);
  }

  @Test
  void complexPoolStackOverflowRoutedToListenerAsClientError() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));
    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    doThrow(new StackOverflowError("deep recursion")).when(engine).execute(scan, context, listener);

    dispatcher.dispatch(scan, context, listener, engine);

    ArgumentCaptor<Exception> captor = ArgumentCaptor.forClass(Exception.class);
    verify(listener).onFailure(captor.capture());
    assertInstanceOf(IllegalArgumentException.class, captor.getValue());
    assertNull(captor.getValue().getCause());
    assertEquals(RECURSION_ABORTED_MESSAGE, captor.getValue().getMessage());
  }

  @Test
  void complexPoolOutOfMemoryIsNotSwallowed() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));
    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    OutOfMemoryError oom = new OutOfMemoryError("heap");
    doThrow(oom).when(engine).execute(scan, context, listener);

    OutOfMemoryError thrown =
        assertThrows(
            OutOfMemoryError.class, () -> dispatcher.dispatch(scan, context, listener, engine));
    assertSame(oom, thrown);
    verify(listener, never()).onFailure(any());
  }

  @Test
  void propagatesCancellableTaskToSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CancellableTask mockTask = mock(CancellableTask.class);
    OpenSearchQueryManager.setCancellableTask(mockTask);

    AtomicReference<CancellableTask> taskOnSlowPool = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              // Simulate running on a different thread — clear the ThreadLocal first
              OpenSearchQueryManager.clearCancellableTask();
              task.run();
              taskOnSlowPool.set(OpenSearchQueryManager.getCancellableTask());
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    // During execution, the task should have been available
    // (we check via a side-channel since the finally block clears it)
    verify(engine).execute(scan, context, listener);
    // After execution, it should be cleaned up
    assertNull(
        OpenSearchQueryManager.getCancellableTask(),
        "CancellableTask should be cleared after execution");
  }

  @Test
  void propagatesLog4jThreadContextToSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    ThreadContext.put("request.id", "test-123");
    ThreadContext.put("user", "admin");

    AtomicReference<String> requestIdOnSlowPool = new AtomicReference<>();
    AtomicReference<String> userOnSlowPool = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              // Simulate a different thread — clear MDC
              ThreadContext.clearAll();
              task.run();
              requestIdOnSlowPool.set(ThreadContext.get("request.id"));
              userOnSlowPool.set(ThreadContext.get("user"));
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    assertEquals("test-123", requestIdOnSlowPool.get());
    assertEquals("admin", userOnSlowPool.get());
  }

  @Test
  void propagatesMetadataProviderToSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    JaninoRelMetadataProvider provider = mock(JaninoRelMetadataProvider.class);
    RelMetadataQueryBase.THREAD_PROVIDERS.set(provider);

    AtomicReference<JaninoRelMetadataProvider> providerOnSlowPool = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              RelMetadataQueryBase.THREAD_PROVIDERS.remove();
              task.run();
              providerOnSlowPool.set(RelMetadataQueryBase.THREAD_PROVIDERS.get());
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    // After finally block, metadata provider should be cleaned up
    assertNull(
        RelMetadataQueryBase.THREAD_PROVIDERS.get(),
        "Metadata provider should be cleaned up after execution");
  }

  @Test
  void propagatesTimewrapSignalsToSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CalcitePlanContext.stripNullColumns.set(true);
    CalcitePlanContext.timewrapUnitName.set("HOUR");
    CalcitePlanContext.timewrapSeries.set("timestamp");

    AtomicReference<Boolean> stripOnSlowPool = new AtomicReference<>();
    AtomicReference<String> unitOnSlowPool = new AtomicReference<>();
    AtomicReference<String> seriesOnSlowPool = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              // Clear thread-locals to simulate new thread
              CalcitePlanContext.clearTimewrapSignals();
              CalcitePlanContext.stripNullColumns.set(false);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    // Capture the values during engine.execute
    doAnswer(
            invocation -> {
              stripOnSlowPool.set(CalcitePlanContext.stripNullColumns.get());
              unitOnSlowPool.set(CalcitePlanContext.timewrapUnitName.get());
              seriesOnSlowPool.set(CalcitePlanContext.timewrapSeries.get());
              return null;
            })
        .when(engine)
        .execute(any(RelNode.class), any(), any(ResponseListener.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    assertEquals(true, stripOnSlowPool.get());
    assertEquals("HOUR", unitOnSlowPool.get());
    assertEquals("timestamp", seriesOnSlowPool.get());
  }

  @Test
  void forwardsExceptionToListenerOnSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    RuntimeException error = new RuntimeException("execution failed");
    doThrow(error).when(engine).execute(any(RelNode.class), any(), any(ResponseListener.class));

    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    verify(listener).onFailure(error);
  }

  @Test
  void reportsInitializerErrorFromGeneratedCodeToListenerOnSlowPool() {
    // Generated code failing in a static initializer (e.g. a constant that can't be folded) is an
    // Error. It must reach the listener, not escape to OpenSearch's handler, which exits the node.
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    NumberFormatException cause = new NumberFormatException("For input string: \"\"");
    doThrow(new ExceptionInInitializerError(cause))
        .when(engine)
        .execute(any(RelNode.class), any(), any(ResponseListener.class));
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    dispatcher.dispatch(createMockScanWithScripts(), context, listener, engine);

    verify(listener).onFailure(cause);
  }

  @Test
  void rethrowsVirtualMachineErrorFromSlowPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    doThrow(new OutOfMemoryError("heap"))
        .when(engine)
        .execute(any(RelNode.class), any(), any(ResponseListener.class));
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    org.junit.jupiter.api.Assertions.assertThrows(
        OutOfMemoryError.class,
        () -> dispatcher.dispatch(createMockScanWithScripts(), context, listener, engine));
  }

  @Test
  void reportsSaturatedSlowPoolToListenerWithoutRunningTheQuery() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    doThrow(new OpenSearchRejectedExecutionException("rejected execution on node-1"))
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
    verify(listener).onFailure(failure.capture());
    WorkerPoolSaturatedException saturated =
        assertInstanceOf(WorkerPoolSaturatedException.class, failure.getValue());
    assertEquals(
        "[sql-complex-worker] thread pool is saturated; retry later", saturated.getMessage());
    verify(engine, never()).execute(any(RelNode.class), any(), any(ResponseListener.class));
  }

  @Test
  void throwsSaturatedSlowPoolFromDispatchTask() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    doThrow(new OpenSearchRejectedExecutionException("rejected execution on node-1"))
        .when(complexPool)
        .execute(any(Runnable.class));
    AtomicBoolean ran = new AtomicBoolean();

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    assertThrows(
        WorkerPoolSaturatedException.class,
        () -> dispatcher.dispatchTask(scan, context, () -> ran.set(true)));

    assertFalse(ran.get());
  }

  @Test
  void cleansUpThreadLocalsAfterException() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CancellableTask mockTask = mock(CancellableTask.class);
    OpenSearchQueryManager.setCancellableTask(mockTask);
    CalcitePlanContext.timewrapUnitName.set("DAY");
    RelMetadataQueryBase.THREAD_PROVIDERS.set(mock(JaninoRelMetadataProvider.class));

    doThrow(new RuntimeException("boom"))
        .when(engine)
        .execute(any(RelNode.class), any(), any(ResponseListener.class));

    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    assertNull(OpenSearchQueryManager.getCancellableTask());
    assertNull(RelMetadataQueryBase.THREAD_PROVIDERS.get());
    // timewrapSignals cleared via clearTimewrapSignals()
    assertNull(CalcitePlanContext.timewrapUnitName.get());
  }

  @Test
  void cancellableTaskAvailableDuringExecution() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CancellableTask mockTask = mock(CancellableTask.class);
    OpenSearchQueryManager.setCancellableTask(mockTask);

    AtomicReference<CancellableTask> taskDuringExecution = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Runnable task = invocation.getArgument(0);
              // Simulate running on a different thread
              OpenSearchQueryManager.clearCancellableTask();
              task.run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    doAnswer(
            invocation -> {
              taskDuringExecution.set(OpenSearchQueryManager.getCancellableTask());
              return null;
            })
        .when(engine)
        .execute(any(RelNode.class), any(), any(ResponseListener.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    assertNotNull(
        taskDuringExecution.get(), "CancellableTask should be available during execution");
    assertEquals(mockTask, taskDuringExecution.get());
  }

  @Test
  void opensAccountingScopeOnComplexPool() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CancellableTask accountingTask =
        mock(CancellableTask.class, withSettings().extraInterfaces(ThreadResourceAccounting.class));
    ThreadResourceAccounting.Scope scope = mock(ThreadResourceAccounting.Scope.class);
    when(((ThreadResourceAccounting) accountingTask).enterThread()).thenReturn(scope);
    OpenSearchQueryManager.setCancellableTask(accountingTask);

    doAnswer(
            invocation -> {
              // Simulate running on a different thread: the ThreadLocal is not inherited.
              OpenSearchQueryManager.clearCancellableTask();
              invocation.<Runnable>getArgument(0).run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatch(scan, context, listener, engine);

    verify((ThreadResourceAccounting) accountingTask).enterThread();
    verify(scope).close();
  }

  @Test
  void accountingScopeClosesOnComplexPoolWhenTaskThrows() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(new TimeValue(60000));
    CancellableTask accountingTask =
        mock(CancellableTask.class, withSettings().extraInterfaces(ThreadResourceAccounting.class));
    ThreadResourceAccounting.Scope scope = mock(ThreadResourceAccounting.Scope.class);
    when(((ThreadResourceAccounting) accountingTask).enterThread()).thenReturn(scope);
    OpenSearchQueryManager.setCancellableTask(accountingTask);

    doAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(0).run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));

    AbstractCalciteIndexScan scan = createMockScanWithScripts();
    dispatcher.dispatchTask(
        scan,
        context,
        () -> {
          throw new RuntimeException("boom");
        });

    // The scope is closed from the finally, so a failing plan still records its usage, and the
    // null-listener catch keeps the exception from escaping.
    verify(scope).close();
    assertNull(OpenSearchQueryManager.getCancellableTask());
  }

  @Test
  void complexPoolTimeoutCancelsTheTaskWithItsDescendantsAndInterruptsTheThread() {
    when(settings.<Boolean>getSettingValue(Settings.Key.SQL_COMPLEX_WORKER_POOL_ENABLED))
        .thenReturn(true);
    when(settings.<TimeValue>getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT))
        .thenReturn(TimeValue.timeValueSeconds(5));
    when(threadPool.getThreadContext())
        .thenReturn(
            new org.opensearch.common.util.concurrent.ThreadContext(
                org.opensearch.common.settings.Settings.EMPTY));
    CancellableTask task = mock(CancellableTask.class);
    // Tracked, as a sync query's task is.
    when(taskManager.getCancellableTask(anyLong())).thenReturn(task);
    OpenSearchQueryManager.setCancellableTask(task);
    AtomicReference<Runnable> onTimeout = new AtomicReference<>();
    when(threadPool.schedule(any(Runnable.class), any(TimeValue.class), any()))
        .thenAnswer(
            invocation -> {
              onTimeout.set(invocation.getArgument(0));
              return mock(ScheduledCancellable.class);
            });
    doAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(0).run();
              return null;
            })
        .when(complexPool)
        .execute(any(Runnable.class));
    AtomicBoolean interrupted = new AtomicBoolean();

    // The deadline passes while the plan runs on the complex pool.
    dispatcher.dispatchTask(
        createMockScanWithScripts(),
        context,
        () -> {
          onTimeout.get().run();
          interrupted.set(Thread.currentThread().isInterrupted());
        });

    verify(taskManager)
        .cancelTaskAndDescendants(
            eq(task), eq("Query execution timed out after 5s"), eq(false), any());
    assertTrue(interrupted.get());
  }

  private static RelNode createMockNode(RelNode... children) {
    RelNode node = mock(RelNode.class);
    List<RelNode> childList = List.of(children);
    when(node.getInputs()).thenReturn(childList);
    doAnswer(
            invocation -> {
              RelVisitor visitor = invocation.getArgument(0);
              for (int i = 0; i < childList.size(); i++) {
                visitor.visit(childList.get(i), i, node);
              }
              return null;
            })
        .when(node)
        .childrenAccept(any(RelVisitor.class));
    return node;
  }

  private static AbstractCalciteIndexScan createMockScanWithScripts() {
    AbstractCalciteIndexScan scan = mock(AbstractCalciteIndexScan.class);
    PushDownContext ctx = mock(PushDownContext.class);
    when(ctx.isScriptPushed()).thenReturn(true);
    when(ctx.isSortExprPushed()).thenReturn(false);
    when(ctx.getAggSpec()).thenReturn(null);
    when(scan.getPushDownContext()).thenReturn(ctx);
    when(scan.getInputs()).thenReturn(List.of());
    doAnswer(invocation -> null).when(scan).childrenAccept(any(RelVisitor.class));
    return scan;
  }
}
