/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.opensearch.executor.QueryTimeoutException;
import org.opensearch.sql.opensearch.executor.TaskQueryCancellation;
import org.opensearch.sql.plugin.rest.SyncErrorReportRenderer;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.node.NodeClient;

/**
 * The sync PPL route times out with OpenSearch's request timeout. A query that a thread works on
 * answers by itself when it stops; a cancel answers only an idle query, on the generic pool. The
 * timer here is OpenSearch's own {@code TimeoutTaskCancellationUtility}; only its scheduling and
 * the tasks API are replaced, the latter by cancelling the task as it does.
 */
public class TransportPPLQueryActionTimeoutTest {

  private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(2);

  private final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
  private final ThreadPool threadPool = mock(ThreadPool.class);
  private final ExecutorService generic = mock(ExecutorService.class);
  private final List<Runnable> forked = new CopyOnWriteArrayList<>();
  private final Scheduler.ScheduledCancellable timer = mock(Scheduler.ScheduledCancellable.class);
  private final AtomicReference<Runnable> scheduled = new AtomicReference<>();

  private final CancellableTask task = newTask(7);
  private final TaskQueryCancellation cancellation = new TaskQueryCancellation(task, TIMEOUT);

  private final TasksApiClient client = new TasksApiClient();
  private final RecordingListener answers = new RecordingListener();

  @Before
  public void setUp() {
    when(threadPool.getThreadContext()).thenReturn(threadContext);
    when(threadPool.schedule(any(Runnable.class), eq(TIMEOUT), eq(ThreadPool.Names.GENERIC)))
        .thenAnswer(
            invocation -> {
              scheduled.set(invocation.getArgument(0));
              return timer;
            });
    when(threadPool.generic()).thenReturn(generic);
    doAnswer(
            invocation -> {
              forked.add(invocation.getArgument(0));
              return null;
            })
        .when(generic)
        .execute(any(Runnable.class));
  }

  @After
  public void tearDown() {
    Thread.interrupted();
  }

  private static CancellableTask newTask(long id) {
    return new CancellableTask(
        id, "transport", PPLQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()) {
      @Override
      public boolean shouldCancelChildrenOnCancellation() {
        return true;
      }
    };
  }

  private ActionListener<String> answerIdleOnCancel() {
    return TransportPPLQueryAction.answerIdleOnCancel(client, task, TIMEOUT, cancellation, answers);
  }

  /** Runs what the cancel handed to the generic pool. */
  private void runForked() {
    forked.forEach(Runnable::run);
    forked.clear();
  }

  @Test
  public void anIdleQueryCancelledIsAnsweredWith500OnTheGenericPool() {
    ActionListener<String> query = answerIdleOnCancel();

    task.cancel("by user request");

    // Not on the thread that cancels.
    assertTrue(answers.events.isEmpty());
    assertEquals(1, forked.size());
    runForked();
    TaskCancelledException failure = answers.onlyFailure(TaskCancelledException.class);
    assertEquals(RestStatus.INTERNAL_SERVER_ERROR, failure.status());
    assertEquals("The task is cancelled: by user request", failure.getMessage());
    assertEquals(
        Map.of(
            "type", "TaskCancelledException",
            "reason", "The task is cancelled: by user request",
            "details", "The task is cancelled: by user request",
            "code", "UNKNOWN"),
        answers.onlyBody(500));
    verify(timer).cancel();
    // The query's own answer, once a worker runs it, is dropped.
    query.onResponse("late");
    assertEquals(1, answers.events.size());
  }

  @Test
  public void anIdleQueryThatTimesOutIsAnsweredWith408() {
    ActionListener<String> query = answerIdleOnCancel();

    scheduled.get().run();
    runForked();

    // OpenSearch's utility cancelled the task by its id, as the system.
    assertEquals(1, client.cancels.size());
    assertEquals(new TaskId("node-1", 7), client.cancels.get(0).getTaskId());
    QueryTimeoutException failure = answers.onlyFailure(QueryTimeoutException.class);
    assertEquals(RestStatus.REQUEST_TIMEOUT, failure.status());
    assertEquals("Query execution timed out after 2s", failure.getMessage());
    assertEquals(
        Map.of(
            "type", "QueryTimeoutException",
            "reason", "Query execution timed out after 2s",
            "details", "Query execution timed out after 2s",
            "code", "UNKNOWN"),
        answers.onlyBody(408));
    query.onFailure(new RuntimeException("the query stopped later"));
    assertEquals(1, answers.events.size());
  }

  @Test
  public void aRunningQueryIsNotAnsweredByTheCancelButByItself() {
    ActionListener<String> query = answerIdleOnCancel();
    QueryCancellation.Scope working = cancellation.enterThread();

    scheduled.get().run();

    assertTrue(answers.events.isEmpty());
    assertTrue(forked.isEmpty());
    // The query stops at its next check and answers with the cancellation's failure.
    query.onFailure(cancellation.failureReport(null));
    working.close();

    answers.onlyFailure(QueryTimeoutException.class);
    assertEquals(408, SyncErrorReportRenderer.statusCodeFor((Exception) answers.events.get(0)));
  }

  @Test
  public void aRunningQueryThatFinishesAfterTheCancelSendsItsOwnAnswer() {
    ActionListener<String> query = answerIdleOnCancel();
    QueryCancellation.Scope working = cancellation.enterThread();

    task.cancel("by user request");
    query.onResponse("rows");
    working.close();

    assertEquals(List.of("rows"), answers.events);
    assertTrue(forked.isEmpty());
  }

  @Test
  public void aTaskCancelledBeforeTheCallbackIsRegisteredIsAnsweredWhenIdle() {
    task.cancel("by user request");

    answerIdleOnCancel();
    runForked();

    answers.onlyFailure(TaskCancelledException.class);
  }

  @Test
  public void aQueryThatAnswersFirstIsNotAnsweredAgainByALaterCancel() {
    ActionListener<String> query = answerIdleOnCancel();

    query.onResponse("rows");
    task.cancel("by user request");
    scheduled.get().run();

    assertEquals(List.of("rows"), answers.events);
    assertTrue(forked.isEmpty());
    verify(timer).cancel();
    // The utility ran nothing once answered.
    assertTrue(client.cancels.isEmpty());
  }

  @Test
  public void theIdleAnswerRestoresTheRequestsThreadContext() {
    threadContext.putHeader("request-header", "mine");
    ActionListener<String> query = answerIdleOnCancel();
    AtomicReference<String> seen = new AtomicReference<>();
    answers.onEvent = () -> seen.set(threadContext.getHeader("request-header"));

    try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
      // The canceller runs in a context of its own.
      assertNull(threadContext.getHeader("request-header"));
      task.cancel("by user request");
    }
    try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
      // So does the generic thread.
      runForked();
    }

    assertEquals("mine", seen.get());
    query.onResponse("late");
    assertEquals(1, answers.events.size());
  }

  @Test
  public void anIdleQueryIsAnsweredOnTheCancellingThreadOnlyIfTheGenericPoolRefuses() {
    doThrow(new OpenSearchRejectedExecutionException("shutting down", true))
        .when(generic)
        .execute(any(Runnable.class));
    answerIdleOnCancel();

    task.cancel("by user request");

    answers.onlyFailure(TaskCancelledException.class);
  }

  @Test
  public void aNegativeTimeoutSchedulesNoTimerButStillAnswersAnIdleCancel() {
    TimeValue none = TimeValue.timeValueMillis(-1);
    TransportPPLQueryAction.answerIdleOnCancel(
        client, task, none, new TaskQueryCancellation(task, none), answers);

    task.cancel("by user request");
    runForked();

    verify(threadPool, never()).schedule(any(Runnable.class), any(TimeValue.class), any());
    answers.onlyFailure(TaskCancelledException.class);
  }

  @Test
  public void theTimeoutTheCancelAndTheQueryRacingAnswerExactlyOnce() throws Exception {
    // One thread, so a task submitted after the answers runs after them.
    ExecutorService realGeneric = Executors.newSingleThreadExecutor();
    when(threadPool.generic()).thenReturn(realGeneric);
    try {
      for (int round = 0; round < 200; round++) {
        CancellableTask racing = newTask(round);
        TaskQueryCancellation racingCancellation = new TaskQueryCancellation(racing, TIMEOUT);
        TasksApiClient racingClient = new TasksApiClient(racing);
        CountDownLatch answered = new CountDownLatch(1);
        RecordingListener racingAnswers = new RecordingListener();
        racingAnswers.onEvent = answered::countDown;
        ActionListener<String> query =
            TransportPPLQueryAction.answerIdleOnCancel(
                racingClient, racing, TIMEOUT, racingCancellation, racingAnswers);
        Runnable timeout = scheduled.get();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads =
            List.of(
                new Thread(() -> awaitThen(start, timeout)),
                new Thread(() -> awaitThen(start, () -> racing.cancel("by user request"))),
                new Thread(
                    () ->
                        awaitThen(
                            start,
                            () -> {
                              // A worker picks the query up and answers it.
                              try (QueryCancellation.Scope ignored =
                                  racingCancellation.enterThread()) {
                                query.onResponse("rows");
                              }
                            })));
        threads.forEach(Thread::start);
        start.countDown();
        for (Thread thread : threads) {
          thread.join();
        }
        assertTrue("round " + round, answered.await(10, TimeUnit.SECONDS));
        // Anything still on the generic pool runs before the count.
        realGeneric.submit(() -> {}).get(10, TimeUnit.SECONDS);
        assertEquals("round " + round, 1, racingAnswers.events.size());
      }
    } finally {
      realGeneric.shutdownNow();
    }
  }

  private static void awaitThen(CountDownLatch start, Runnable action) {
    try {
      start.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return;
    }
    action.run();
  }

  /** Answers a cancel request as the tasks API does for a task on this node: it cancels it. */
  private final class TasksApiClient extends NodeClient {
    private final CancellableTask target;
    final List<CancelTasksRequest> cancels = new CopyOnWriteArrayList<>();

    TasksApiClient() {
      this(null);
    }

    TasksApiClient(CancellableTask target) {
      super(Settings.EMPTY, threadPool);
      this.target = target;
    }

    @Override
    public String getLocalNodeId() {
      return "node-1";
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
        ActionType<Response> action, Request request, ActionListener<Response> listener) {
      CancelTasksRequest cancel = (CancelTasksRequest) request;
      cancels.add(cancel);
      (target == null ? task : target).cancel(cancel.getReason());
      listener.onResponse(null);
    }
  }

  private static final class RecordingListener implements ActionListener<String> {
    final List<Object> events = new CopyOnWriteArrayList<>();
    volatile Runnable onEvent = () -> {};

    @Override
    public void onResponse(String response) {
      events.add(response);
      onEvent.run();
    }

    @Override
    public void onFailure(Exception e) {
      events.add(e);
      onEvent.run();
    }

    /** The one answer, the cancellation's report with no stage, and the failure it reports. */
    <E extends Exception> E onlyFailure(Class<E> type) {
      assertEquals(events.toString(), 1, events.size());
      ErrorReport report = (ErrorReport) events.get(0);
      assertNull(report.getStage());
      assertSame(type, report.getCause().getClass());
      return type.cast(report.getCause());
    }

    /** The body and status the one answer is sent with. */
    Map<String, Object> onlyBody(int status) {
      assertEquals(events.toString(), 1, events.size());
      Exception answer = (Exception) events.get(0);
      assertEquals(status, SyncErrorReportRenderer.statusCodeFor(answer));
      return SyncErrorReportRenderer.renderErrorMap(answer);
    }
  }
}
