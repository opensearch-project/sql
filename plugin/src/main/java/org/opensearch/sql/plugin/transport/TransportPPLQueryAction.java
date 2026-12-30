/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import static org.opensearch.rest.BaseRestHandler.MULTI_ALLOW_EXPLICIT_INDEX;
import static org.opensearch.sql.executor.ExecutionEngine.ExplainResponse.normalizeLf;
import static org.opensearch.sql.lang.PPLLangSpec.PPL_SPEC;
import static org.opensearch.sql.protocol.response.format.JsonResponseFormatter.Style.PRETTY;

import java.time.Clock;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.calcite.rel.RelNode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.action.support.TimeoutTaskCancellationUtility;
import org.opensearch.analytics.exec.QueryPlanExecutor;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Guice;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.inject.Injector;
import org.opensearch.common.inject.ModulesBuilder;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.utils.QueryContext;
import org.opensearch.sql.datasource.DataSourceService;
import org.opensearch.sql.datasources.service.DataSourceServiceImpl;
import org.opensearch.sql.executor.AnalyzeResponse;
import org.opensearch.sql.executor.ExecutionEngine;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.executor.Warning;
import org.opensearch.sql.job.OpenSearchQueryJobService;
import org.opensearch.sql.job.OpenSearchSecurityAdapter;
import org.opensearch.sql.job.QueryJob;
import org.opensearch.sql.job.QueryJobService;
import org.opensearch.sql.job.QueryProgress;
import org.opensearch.sql.job.QueryRunner;
import org.opensearch.sql.job.SecurityAdapter;
import org.opensearch.sql.legacy.metrics.LatencyMetricName;
import org.opensearch.sql.legacy.metrics.MetricName;
import org.opensearch.sql.legacy.metrics.Metrics;
import org.opensearch.sql.legacy.metrics.QueryLatencyMetrics;
import org.opensearch.sql.monitor.profile.ProfileScope;
import org.opensearch.sql.monitor.profile.QueryProfiling;
import org.opensearch.sql.opensearch.client.RemoteClusterServiceProvider;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.executor.QueryTimeoutException;
import org.opensearch.sql.opensearch.executor.TaskManagerProvider;
import org.opensearch.sql.opensearch.executor.TaskQueryCancellation;
import org.opensearch.sql.opensearch.executor.progress.QueryProgressTracker;
import org.opensearch.sql.opensearch.executor.tracing.TracingPhaseListener;
import org.opensearch.sql.opensearch.setting.OpenSearchSettings;
import org.opensearch.sql.plugin.config.EngineExtensionsHolder;
import org.opensearch.sql.plugin.config.OpenSearchPluginModule;
import org.opensearch.sql.plugin.rest.AnalyticsEngineFormatSupport;
import org.opensearch.sql.plugin.rest.AnalyticsExecutorHolder;
import org.opensearch.sql.plugin.rest.RestUnifiedQueryAction;
import org.opensearch.sql.ppl.PPLQueryRunner;
import org.opensearch.sql.ppl.PPLService;
import org.opensearch.sql.ppl.QueryInsightsMetadata;
import org.opensearch.sql.ppl.domain.PPLQueryRequest;
import org.opensearch.sql.protocol.response.QueryResult;
import org.opensearch.sql.protocol.response.format.CsvResponseFormatter;
import org.opensearch.sql.protocol.response.format.ExplainResponseJsonFormatter;
import org.opensearch.sql.protocol.response.format.Format;
import org.opensearch.sql.protocol.response.format.JsonResponseFormatter;
import org.opensearch.sql.protocol.response.format.RawResponseFormatter;
import org.opensearch.sql.protocol.response.format.ResponseFormatter;
import org.opensearch.sql.protocol.response.format.SimpleJsonResponseFormatter;
import org.opensearch.sql.protocol.response.format.VisualizationResponseFormatter;
import org.opensearch.sql.protocol.response.format.YamlResponseFormatter;
import org.opensearch.sql.spark.transport.format.AsyncQueryResultResponseFormatter;
import org.opensearch.sql.spark.transport.model.AsyncQueryResult;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.telemetry.tracing.Span;
import org.opensearch.telemetry.tracing.SpanCreationContext;
import org.opensearch.telemetry.tracing.SpanScope;
import org.opensearch.telemetry.tracing.Tracer;
import org.opensearch.telemetry.tracing.attributes.Attributes;
import org.opensearch.telemetry.tracing.listener.TraceableActionListener;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.node.NodeClient;

/** Send PPL query transport action. */
public class TransportPPLQueryAction
    extends HandledTransportAction<ActionRequest, TransportPPLQueryResponse> {

  private static final Logger LOG = LogManager.getLogger(TransportPPLQueryAction.class);
  private static final String ASYNC_CANCEL_REASON = "async PPL query cancelled";

  private final Injector injector;

  private final Tracer tracer;

  private final Supplier<Boolean> pplEnabled;

  /** Null when analytics-engine plugin is absent; set via {@link #setQueryPlanExecutor}. */
  private volatile RestUnifiedQueryAction unifiedQueryHandler;

  private final NodeClient clientRef;
  private final ClusterService clusterServiceRef;
  private final org.opensearch.sql.common.setting.Settings pluginSettingsRef;
  private final QueryJobService queryJobService;
  private final SecurityAdapter securityAdapter;
  private final TaskResourceTrackingService taskResourceTrackingService;
  private final PPLQueryInsightsCoordinator queryInsights;

  @Inject
  public TransportPPLQueryAction(
      TransportService transportService,
      ActionFilters actionFilters,
      NodeClient client,
      ClusterService clusterService,
      DataSourceServiceImpl dataSourceService,
      org.opensearch.common.settings.Settings clusterSettings,
      EngineExtensionsHolder extensionsHolder,
      Tracer tracer,
      OpenSearchQueryJobService queryJobService,
      OpenSearchSecurityAdapter securityAdapter,
      RemoteClusterServiceProvider remoteClusters,
      TaskManagerProvider taskManagerProvider,
      TaskResourceTrackingService taskResourceTrackingService) {
    super(PPLQueryAction.NAME, transportService, actionFilters, TransportPPLQueryRequest::new);
    this.clientRef = client;
    this.clusterServiceRef = clusterService;
    this.queryJobService = queryJobService;
    this.securityAdapter = securityAdapter;
    this.taskResourceTrackingService = taskResourceTrackingService;
    this.queryInsights =
        new PPLQueryInsightsCoordinator(clusterService, transportService, client.threadPool());
    // The plugin's components are created before any TransportService exists, so fill them here.
    remoteClusters.set(transportService.getRemoteClusterService());
    taskManagerProvider.set(transportService.getTaskManager());

    ModulesBuilder modules = new ModulesBuilder();
    modules.add(new OpenSearchPluginModule(extensionsHolder.engines(), tracer));
    org.opensearch.sql.common.setting.Settings pluginSettings =
        new OpenSearchSettings(clusterService.getClusterSettings());
    this.pluginSettingsRef = pluginSettings;
    modules.add(
        b -> {
          b.bind(NodeClient.class).toInstance(client);
          b.bind(RemoteClusterServiceProvider.class).toInstance(remoteClusters);
          b.bind(TaskManagerProvider.class).toInstance(taskManagerProvider);
          b.bind(org.opensearch.sql.common.setting.Settings.class).toInstance(pluginSettings);
          b.bind(DataSourceService.class).toInstance(dataSourceService);
          b.bind(ClusterService.class).toInstance(clusterService);
          b.bind(org.opensearch.common.util.concurrent.ThreadContext.class)
              .toInstance(client.threadPool().getThreadContext());
        });
    this.injector = Guice.createInjector(modules);
    this.tracer = tracer;
    ProfileScope.installListener(new TracingPhaseListener(tracer));
    this.pplEnabled =
        () ->
            MULTI_ALLOW_EXPLICIT_INDEX.get(clusterSettings)
                && (Boolean)
                    injector
                        .getInstance(org.opensearch.sql.common.setting.Settings.class)
                        .getSettingValue(Settings.Key.PPL_ENABLED);
  }

  /** Invoked by Guice iff analytics-engine bound {@code QueryPlanExecutor}. */
  @Inject(optional = true)
  public void setQueryPlanExecutor(
      QueryPlanExecutor<RelNode, Iterable<Object[]>> queryPlanExecutor) {
    AnalyticsExecutorHolder.set(queryPlanExecutor);
    // Build the SQL router once both bridges are populated (engine context might arrive
    // first or last depending on Guice ordering). buildUnifiedQueryHandler is idempotent.
    buildUnifiedQueryHandlerIfReady();
  }

  /** Invoked by Guice iff analytics-engine bound {@code EngineContextProvider}. */
  @Inject(optional = true)
  public void setEngineContext(org.opensearch.analytics.EngineContextProvider contextProvider) {
    org.opensearch.sql.plugin.rest.EngineContextProviderHolder.set(contextProvider);
    buildUnifiedQueryHandlerIfReady();
  }

  private void buildUnifiedQueryHandlerIfReady() {
    QueryPlanExecutor<RelNode, Iterable<Object[]>> executor = AnalyticsExecutorHolder.get();
    org.opensearch.analytics.EngineContextProvider contextProvider =
        org.opensearch.sql.plugin.rest.EngineContextProviderHolder.get();
    if (executor != null && contextProvider != null) {
      this.unifiedQueryHandler =
          new RestUnifiedQueryAction(
              clientRef,
              clusterServiceRef,
              executor,
              contextProvider,
              pluginSettingsRef,
              new org.opensearch.sql.opensearch.executor.ThreadPoolExecutionDispatcher(
                  clientRef.threadPool(), pluginSettingsRef, () -> taskManager));
    }
  }

  /**
   * Has the engine's thread scopes track this query's threads through core, so its CPU and memory
   * show in {@code _tasks} (and Live Queries) while it runs and in its Top N record after. Core
   * records nothing unless it registered the task, which it does only when {@code
   * task_resource_tracking.enabled} is on, the same switch that governs the child searches.
   */
  private void trackEngineThreads(PPLQueryTask pplQueryTask) {
    if (pplQueryTask != null) {
      pplQueryTask.setResourceTracking(taskResourceTrackingService);
    }
  }

  /**
   * {@inheritDoc} Transform the request and call super.doExecute() to support call from other
   * plugins.
   */
  @Override
  protected void doExecute(
      Task task, ActionRequest request, ActionListener<TransportPPLQueryResponse> listener) {
    if (!pplEnabled.get()) {
      listener.onFailure(
          new IllegalAccessException(
              "Either plugins.ppl.enabled or rest.action.multi.allow_explicit_index setting is"
                  + " false"));
      return;
    }

    TransportPPLQueryRequest transportRequest = TransportPPLQueryRequest.fromActionRequest(request);
    if (transportRequest.isGrammarRequest()) {
      // Authorization is enforced by this transport action before returning grammar metadata in
      // REST.
      listener.onResponse(new TransportPPLQueryResponse("{}"));
      return;
    }

    // Null for a task that another plugin's copy of the SQL classes created: it is still bound for
    // cancellation below, but its query is not tracked or recorded in Query Insights.
    final PPLQueryTask pplQueryTask = task instanceof PPLQueryTask ? (PPLQueryTask) task : null;
    if (task instanceof CancellableTask cancellableTask) {
      OpenSearchQueryManager.setCancellableTask(cancellableTask);
    }
    Metrics.getInstance().getNumericalMetric(MetricName.PPL_REQ_TOTAL).increment();
    Metrics.getInstance().getNumericalMetric(MetricName.PPL_REQ_COUNT_TOTAL).increment();

    QueryContext.addRequestId();

    // in order to use PPL service, we need to convert TransportPPLQueryRequest to PPLQueryRequest
    PPLQueryRequest transformedRequest = transportRequest.toPPLQueryRequest();
    if (task instanceof CancellableTask cancellableTask) {
      // Parsing and planning stop once the task is cancelled. An async submit passes its own
      // task, which deleting the query cancels.
      transformedRequest.cancellation(new TaskQueryCancellation(cancellableTask));
    }
    QueryContext.setProfile(transformedRequest.profile());

    // Start root span with OTel DB semantic convention attributes
    Span rootSpan =
        tracer.startSpan(
            SpanCreationContext.client()
                .name("opensearch.query")
                .attributes(
                    Attributes.create()
                        .addAttribute("db.system.name", "opensearch")
                        .addAttribute("db.query.type", "ppl")
                        .addAttribute("db.query.id", QueryContext.getRequestId())
                        .addAttribute(
                            "db.operation.name",
                            transformedRequest.isExplainRequest() ? "EXPLAIN" : "EXECUTE")));

    // Put span in scope so ThreadContext propagation captures it
    SpanScope spanScope = tracer.withSpanInScope(rootSpan);

    // Trace wrapper: ends span in async callback, sets error on failure.
    ActionListener<TransportPPLQueryResponse> tracedListener =
        TraceableActionListener.create(listener, rootSpan, tracer);
    ActionListener<TransportPPLQueryResponse> clearingListener =
        wrapWithProfilingClear(tracedListener);
    // Notes on the task how the query ended, which its Query Insights record reads after it. Only
    // the recorded route reads it, but it wraps every route here so that a failure thrown into the
    // catch below still marks the task failed.
    clearingListener = queryInsights.recordCompletion(clearingListener, pplQueryTask);
    // What answers the query; on the sync Lucene route it also times the query out (below).
    ActionListener<TransportPPLQueryResponse> answer = clearingListener;

    try {
      // Route to analytics engine for non-Lucene (e.g., Parquet-backed) indices.
      if (unifiedQueryHandler != null
          && unifiedQueryHandler.isAnalyticsIndex(transformedRequest.getRequest(), QueryType.PPL)) {
        LOG.info("[{}] Routing PPL query to analytics engine", QueryContext.getRequestId());
        // Pass this PPL task so the analytics engine links its query task to it for cancellation.
        if (transformedRequest.isExplainRequest()) {
          unifiedQueryHandler.explain(
              transformedRequest.getRequest(),
              QueryType.PPL,
              transformedRequest.mode(),
              task,
              createExplainResponseListener(transformedRequest, clearingListener));
        } else {
          // Analytics route only emits JSON; reject unsupported formats (e.g. csv) with a 4xx.
          try {
            AnalyticsEngineFormatSupport.validateFormat(format(transformedRequest));
          } catch (Exception e) {
            clearingListener.onFailure(e);
            return;
          }
          unifiedQueryHandler.execute(
              transformedRequest.getRequest(),
              QueryType.PPL,
              transformedRequest.profile(),
              transformedRequest.getFetchSize(),
              task,
              QueryLatencyMetrics.timedListener(clearingListener, LatencyMetricName.PPL));
        }
        return;
      }

      // The span keeps the anonymized query; the Query Insights record keeps it as written.
      Consumer<QueryInsightsMetadata> tracingSink =
          metadata -> rootSpan.addAttribute("db.query.text", metadata.anonymizedQuery());
      Consumer<QueryInsightsMetadata> metadataSink =
          tracingSink.andThen(queryInsights.sink(pplQueryTask, transformedRequest.getRequest()));
      PPLService pplService = injector.getInstance(PPLService.class);
      boolean async =
          !transformedRequest.isExplainRequest()
              && !transformedRequest.analyze()
              && transformedRequest.shouldRunAsync();
      if (!async && task instanceof CancellableTask cancellableTask) {
        answer = timeOutWithRequestTimeout(cancellableTask, transformedRequest, clearingListener);
      }
      if (transformedRequest.isExplainRequest()) {
        pplService.explain(
            transformedRequest,
            createExplainResponseListener(transformedRequest, answer),
            metadataSink);
      } else if (transformedRequest.analyze()) {
        pplService.analyze(
            transformedRequest,
            createAnalyzeResponseListener(transformedRequest, answer),
            metadataSink);
      } else if (async) {
        // Async submission answers RUNNING and the query outlives this task, so the task's
        // completion is not the query's end: a record stamped from it would carry near-zero
        // latency and reference child searches that have not run yet. Left out of Top N until the
        // job path reports for itself.
        submitAsync(task, pplService, transformedRequest, clearingListener, metadataSink);
      } else if (queryInsights.isEnabledFor(pplQueryTask)) {
        // Query Insights is set up only on this execute route: explain, analyze, and the analytics
        // engine run no search, so stamping their child searches would orphan them under a parent
        // that never reports, and reporting the query itself would put an empty record in Top N.
        trackEngineThreads(pplQueryTask);
        queryInsights.runRecorded(
            pplQueryTask,
            answer,
            callerListener ->
                executePplQuery(pplService, transformedRequest, callerListener, metadataSink));
      } else {
        // Tracked without Query Insights recording too: _tasks and Live Queries read the task.
        trackEngineThreads(pplQueryTask);
        executePplQuery(pplService, transformedRequest, answer, metadataSink);
      }
    } catch (Exception e) {
      answer.onFailure(e);
    } finally {
      spanScope.close();
      // Clear the task in case an early return/throw skipped submit() and left it on this thread.
      OpenSearchQueryManager.clearCancellableTask();
    }
  }

  /**
   * Times the query out with OpenSearch's request timeout ({@link #answerIdleOnCancel}). The query
   * then needs no timer of its own: its threads work on it in {@link
   * TaskQueryCancellation#enterThread} scopes, where the cancel interrupts them.
   */
  private ActionListener<TransportPPLQueryResponse> timeOutWithRequestTimeout(
      CancellableTask task,
      PPLQueryRequest request,
      ActionListener<TransportPPLQueryResponse> listener) {
    TimeValue timeout = pluginSettingsRef.getSettingValue(Settings.Key.PPL_QUERY_TIMEOUT);
    TaskQueryCancellation cancellation = new TaskQueryCancellation(task, timeout);
    request.cancellation(cancellation);
    return answerIdleOnCancel(clientRef, task, timeout, cancellation, listener);
  }

  /**
   * Cancels {@code task} once {@code timeout} has passed since now, through the tasks API, which
   * also cancels the searches it started, as a search's {@code cancel_after_time_interval} does.
   *
   * <p>The query's own thread answers when it stops, as a search does, so the task lasts as long as
   * the work. A cancel answers only a query that no worker thread works on ({@link
   * TaskQueryCancellation#isIdle}): one that waits in a queue for a worker, or one still parsing on
   * the request thread, which stops at its next check. That answer is {@link
   * QueryCancellation#failureReport} with no stage, location or context. It goes out on the generic
   * pool, not on the thread that cancels, unless that pool refuses it.
   *
   * <p>Returns the listener the query answers through. It answers once: what comes after the first
   * answer is dropped. Either answer goes through {@code listener} in this thread's context, and
   * cancels the timer.
   */
  static <T> ActionListener<T> answerIdleOnCancel(
      NodeClient client,
      CancellableTask task,
      TimeValue timeout,
      TaskQueryCancellation cancellation,
      ActionListener<T> listener) {
    ActionListener<T> timed =
        TimeoutTaskCancellationUtility.wrapWithCancellationListener(
            client, task, null, timeout, listener, e -> {});
    // An idle query is answered on another thread, so restore this request's context there.
    ActionListener<T> once =
        ActionListener.notifyOnce(
            ContextPreservingActionListener.wrapPreservingContext(
                timed, client.threadPool().getThreadContext()));
    // Runs at once if the task is already cancelled.
    Releasable registration =
        task.addOnCancelledCallback(
            () -> {
              if (cancellation.failure() instanceof QueryTimeoutException) {
                LOG.warn("PPL query timed out after {}. Stopping the query.", timeout);
              }
              if (cancellation.isIdle()) {
                answerOnGenericPool(client, () -> once.onFailure(cancellation.failureReport(null)));
              }
            });
    return ActionListener.runBefore(once, registration::close);
  }

  /** Runs {@code answer} on the generic pool, or here if the pool refuses it. */
  private static void answerOnGenericPool(NodeClient client, Runnable answer) {
    try {
      client.threadPool().generic().execute(answer);
    } catch (RejectedExecutionException e) {
      answer.run();
    }
  }

  private void submitAsync(
      Task task,
      PPLService pplService,
      PPLQueryRequest transformedRequest,
      ActionListener<TransportPPLQueryResponse> listener,
      Consumer<QueryInsightsMetadata> metadataSink) {
    if (!(task instanceof CancellableTask cancellableTask)) {
      throw new IllegalArgumentException("Async PPL queries require a cancellable task");
    }
    Runnable cancelExecution = () -> cancelWithSearches(cancellableTask);
    QueryProgressTracker progressTracker = QueryProgressTracker.attach(cancellableTask);
    QueryRunner runner =
        new PPLQueryRunner(
            pplService,
            transformedRequest,
            metadataSink,
            Clock.systemUTC(),
            cancelExecution,
            () -> new QueryProgress(progressTracker.fractionDone()),
            () -> progressTracker.partialRows().snapshot());
    ThreadContext threadContext = clientRef.threadPool().getThreadContext();
    ActionListener<TransportPPLQueryResponse> ctxListener =
        ContextPreservingActionListener.wrapPreservingContext(listener, threadContext);
    ResponseListener<ExecutionEngine.QueryResponse> responseListener =
        createListener(transformedRequest, ctxListener);
    CompletionStage<org.opensearch.sql.job.QueryResult> submission;
    try {
      submission =
          queryJobService.submit(
              runner,
              securityAdapter.current(),
              transformedRequest.effectiveWaitForCompletion(),
              transformedRequest.effectiveKeepAlive());
    } catch (RuntimeException e) {
      responseListener.onFailure(e);
      return;
    }
    submission.whenComplete(
        (result, error) -> {
          if (error != null) {
            // whenComplete on a dependent CompletionStage wraps the exception in
            // CompletionException. Unwrap so OpenSearch's status mapper sees the engine's
            // original exception type (preserves 4xx classification and PPL error context).
            Throwable cause = QueryJob.unwrap(error);
            responseListener.onFailure(
                cause instanceof Exception ex ? ex : new RuntimeException(cause));
            return;
          }
          switch (result) {
            case org.opensearch.sql.job.QueryResult.Rows rows -> {
              ExecutionEngine.QueryResponse response =
                  new ExecutionEngine.QueryResponse(rows.schema(), rows.rows(), rows.cursor());
              response.setWarnings(rows.warnings());
              responseListener.onResponse(response);
            }
            case org.opensearch.sql.job.QueryResult.Explain explain -> {
              createExplainResponseListener(transformedRequest, ctxListener)
                  .onResponse(explain.response());
            }
            case org.opensearch.sql.job.QueryResult.Running running -> {
              // Wait timeouts complete on the JVM-wide timer thread; format elsewhere.
              try {
                clientRef
                    .threadPool()
                    .generic()
                    .execute(() -> respondRunning(running, ctxListener));
              } catch (RuntimeException e) {
                ctxListener.onResponse(
                    new TransportPPLQueryResponse(formatRunning(running, false)));
              }
            }
          }
        });
  }

  /**
   * Cancels the query and the searches it started (#6004). Marking the task stops the query from
   * starting another search, but not one already running, such as an aggregation. The submit's
   * transport task completed when the submit returned, so the task manager no longer tracks it and
   * cannot cancel its children: they are cancelled by their parent task id instead.
   */
  private void cancelWithSearches(CancellableTask task) {
    task.cancel(ASYNC_CANCEL_REASON);
    CancelTasksRequest request = new CancelTasksRequest();
    // Selects the tasks whose parent is this one, as `_tasks/_cancel?parent_task_id=` does.
    request.setParentTaskId(new TaskId(clientRef.getLocalNodeId(), task.getId()));
    request.setReason(ASYNC_CANCEL_REASON);
    // An internal call: the user may delete their own job without holding cluster task permissions.
    try (ThreadContext.StoredContext ignored =
        clientRef.threadPool().getThreadContext().stashContext()) {
      clientRef
          .admin()
          .cluster()
          .cancelTasks(
              request,
              ActionListener.wrap(
                  response -> {},
                  e ->
                      LOG.warn(
                          "Failed to cancel the searches of async PPL task {}", task.getId(), e)));
    } catch (RuntimeException e) {
      LOG.warn("Failed to cancel the searches of async PPL task {}", task.getId(), e);
    }
  }

  private static void respondRunning(
      org.opensearch.sql.job.QueryResult.Running running,
      ActionListener<TransportPPLQueryResponse> listener) {
    String body;
    boolean partial;
    try {
      body = formatRunning(running, true);
      // The running rows carry the same warnings as the finished result, so the same status.
      partial =
          running
              .current()
              .map(current -> Warning.hasPartialResult(current.warnings()))
              .orElse(false);
    } catch (RuntimeException e) {
      // The job keeps running, so still return its id.
      body = formatRunning(running, false);
      partial = false;
    }
    listener.onResponse(new TransportPPLQueryResponse(body, partial));
  }

  /** Same formatter as GET, so the bodies match. */
  private static String formatRunning(
      org.opensearch.sql.job.QueryResult.Running running, boolean withRows) {
    org.opensearch.sql.job.QueryResult.Rows current =
        withRows
            ? running.current().orElse(org.opensearch.sql.job.QueryResult.Rows.EMPTY)
            : org.opensearch.sql.job.QueryResult.Rows.EMPTY;
    return new AsyncQueryResultResponseFormatter(JsonResponseFormatter.Style.PRETTY)
        .format(
            AsyncQueryResult.forQueryJob(
                "RUNNING",
                current.schema(),
                current.rows(),
                null,
                null,
                running.progress(),
                running.id().encode(),
                current.warnings()));
  }

  private ResponseListener<AnalyzeResponse> createAnalyzeResponseListener(
      PPLQueryRequest request, ActionListener<TransportPPLQueryResponse> listener) {
    return new ResponseListener<AnalyzeResponse>() {
      @Override
      public void onResponse(AnalyzeResponse response) {
        JsonResponseFormatter<AnalyzeResponse> formatter =
            new JsonResponseFormatter<>(PRETTY) {
              @Override
              protected Object buildJsonObject(AnalyzeResponse response) {
                return response;
              }
            };
        listener.onResponse(
            new TransportPPLQueryResponse(formatter.format(response), formatter.contentType()));
      }

      @Override
      public void onFailure(Exception e) {
        listener.onFailure(e);
      }
    };
  }

  /**
   * TODO: need to extract an interface for both SQL and PPL action handler and move these common
   * methods to the interface. This is not easy to do now because SQL action handler is still in
   * legacy module.
   */
  private ResponseListener<ExecutionEngine.ExplainResponse> createExplainResponseListener(
      PPLQueryRequest request, ActionListener<TransportPPLQueryResponse> listener) {
    return new ResponseListener<ExecutionEngine.ExplainResponse>() {
      @Override
      public void onResponse(ExecutionEngine.ExplainResponse response) {
        Optional<Format> isYamlFormat =
            Format.ofExplain(request.getFormat()).filter(format -> format.equals(Format.YAML));
        ResponseFormatter<ExecutionEngine.ExplainResponse> formatter;
        if (isYamlFormat.isPresent()) {
          formatter =
              new YamlResponseFormatter<>() {
                @Override
                protected Object buildYamlObject(ExecutionEngine.ExplainResponse response) {
                  return normalizeLf(response);
                }
              };
        } else {
          formatter = new ExplainResponseJsonFormatter(PRETTY);
        }
        listener.onResponse(
            new TransportPPLQueryResponse(formatter.format(response), formatter.contentType()));
      }

      @Override
      public void onFailure(Exception e) {
        listener.onFailure(e);
      }
    };
  }

  private ResponseListener<ExecutionEngine.QueryResponse> createListener(
      PPLQueryRequest pplRequest, ActionListener<TransportPPLQueryResponse> listener) {
    Format format = format(pplRequest);
    ResponseFormatter<QueryResult> formatter;
    if (format.equals(Format.CSV)) {
      formatter = new CsvResponseFormatter(pplRequest.sanitize());
    } else if (format.equals(Format.RAW)) {
      formatter = new RawResponseFormatter();
    } else if (format.equals(Format.VIZ)) {
      formatter = new VisualizationResponseFormatter(pplRequest.style());
    } else {
      formatter = new SimpleJsonResponseFormatter(JsonResponseFormatter.Style.PRETTY);
    }

    return new ResponseListener<ExecutionEngine.QueryResponse>() {
      @Override
      public void onResponse(ExecutionEngine.QueryResponse response) {
        String responseContent =
            formatter.format(
                new QueryResult(
                    response.getSchema(),
                    response.getResults(),
                    response.getCursor(),
                    PPL_SPEC,
                    response.getWarnings()));
        listener.onResponse(
            new TransportPPLQueryResponse(
                responseContent, Warning.hasPartialResult(response.getWarnings())));
      }

      @Override
      public void onFailure(Exception e) {
        listener.onFailure(e);
      }
    };
  }

  private Format format(PPLQueryRequest pplRequest) {
    String format = pplRequest.getFormat();
    Optional<Format> optionalFormat = Format.of(format);
    if (optionalFormat.isPresent()) {
      return optionalFormat.get();
    } else {
      throw new IllegalArgumentException(
          String.format(Locale.ROOT, "response in %s format is not supported.", format));
    }
  }

  private void executePplQuery(
      PPLService pplService,
      PPLQueryRequest request,
      ActionListener<TransportPPLQueryResponse> listener,
      Consumer<QueryInsightsMetadata> metadataSink) {
    // Time sync executions only; explain/analyze/async responses don't reflect query latency.
    ActionListener<TransportPPLQueryResponse> timedListener =
        QueryLatencyMetrics.timedListener(listener, LatencyMetricName.PPL);
    pplService.execute(
        request,
        createListener(request, timedListener),
        createExplainResponseListener(request, listener),
        metadataSink);
  }

  private ActionListener<TransportPPLQueryResponse> wrapWithProfilingClear(
      ActionListener<TransportPPLQueryResponse> delegate) {
    return new ActionListener<>() {
      @Override
      public void onResponse(TransportPPLQueryResponse transportPPLQueryResponse) {
        try {
          delegate.onResponse(transportPPLQueryResponse);
        } finally {
          clearRequestScopedState();
        }
      }

      @Override
      public void onFailure(Exception e) {
        try {
          delegate.onFailure(e);
        } finally {
          clearRequestScopedState();
        }
      }
    };
  }

  /**
   * Clear the per-request state carried in {@link QueryContext}'s thread-locals. Transport threads
   * are pooled, so anything left behind is inherited by the next query to run on this thread.
   */
  private static void clearRequestScopedState() {
    QueryProfiling.clear();
  }
}
