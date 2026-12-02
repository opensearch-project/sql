/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.time.Instant;
import java.util.concurrent.Executor;
import org.opensearch.action.ActionType;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.sql.opensearch.client.PluginClient;
import org.opensearch.sql.opensearch.setting.OpenSearchSettings;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.node.NodeClient;

/**
 * Base of the six summaries actions (summaries-kernel-v1 §2, §5). Each subclass is one operation
 * under its own action name, so the security plugin can grant them separately; the operation is
 * fixed by the action class, never read from the request.
 *
 * <p>The work forks to the GENERIC pool, which keeps the caller's thread context, so the blocking
 * calls in {@link SummaryService} never run on a transport thread and still run as the caller.
 */
public abstract class TransportSummaryAction
    extends HandledTransportAction<SummaryRequest, SummaryResponse> {
  public static final String PREFIX = "cluster:admin/opensearch/ppl/summary/";

  private final SummaryService service;
  private final Executor executor;

  protected TransportSummaryAction(
      String name,
      TransportService transportService,
      ActionFilters actionFilters,
      SummaryService service,
      Executor executor) {
    super(name, transportService, actionFilters, SummaryRequest::new);
    this.service = service;
    this.executor = executor;
  }

  public static ActionType<SummaryResponse> type(String name) {
    return new ActionType<>(name, SummaryResponse::new);
  }

  protected abstract SummaryResponse handle(SummaryService service, SummaryRequest request);

  @Override
  protected void doExecute(
      Task task, SummaryRequest request, ActionListener<SummaryResponse> listener) {
    executor.execute(
        () -> {
          try {
            listener.onResponse(handle(service, request));
          } catch (Exception e) {
            listener.onFailure(e);
          }
        });
  }

  /** The production service: node client for the caller, plugin client for the system indices. */
  static SummaryService service(
      TransportService transportService,
      NodeClient client,
      PluginClient pluginClient,
      OpenSearchSettings settings,
      Settings nodeSettings) {
    ThreadPool threadPool = transportService.getThreadPool();
    return new SummaryService(
        new ClientSummaryBackend(client, pluginClient, threadPool.getThreadContext(), nodeSettings),
        () ->
            settings.getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_ENABLED),
        () ->
            settings.<Boolean>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.CALCITE_ENGINE_ENABLED),
        () ->
            settings.<TimeValue>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_WINDOW_TIMEOUT),
        () ->
            settings.<Integer>getSettingValue(
                org.opensearch.sql.common.setting.Settings.Key.PPL_SUMMARIES_MAX_BACKFILL_WINDOWS),
        // The job doc stores epoch millis; keep the 201 body equal to a later GET.
        () -> Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS));
  }

  static Executor generic(TransportService transportService) {
    return transportService.getThreadPool().executor(ThreadPool.Names.GENERIC);
  }
}
