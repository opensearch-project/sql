/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.util.concurrent.Executor;
import org.opensearch.action.ActionType;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.Settings;
import org.opensearch.sql.opensearch.client.PluginClient;
import org.opensearch.sql.opensearch.setting.OpenSearchSettings;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.node.NodeClient;

/** {@code create} on PPL summaries (summaries-kernel-v1 §2). */
public class TransportCreateSummaryAction extends TransportSummaryAction {
  public static final String NAME = PREFIX + "create";
  public static final ActionType<SummaryResponse> ACTION_TYPE = type(NAME);

  @Inject
  public TransportCreateSummaryAction(
      TransportService transportService,
      ActionFilters actionFilters,
      NodeClient client,
      PluginClient pluginClient,
      OpenSearchSettings settings,
      Settings nodeSettings) {
    this(
        transportService,
        actionFilters,
        service(transportService, client, pluginClient, settings, nodeSettings),
        generic(transportService));
  }

  TransportCreateSummaryAction(
      TransportService transportService,
      ActionFilters actionFilters,
      SummaryService service,
      Executor executor) {
    super(NAME, transportService, actionFilters, service, executor);
  }

  @Override
  protected SummaryResponse handle(SummaryService service, SummaryRequest request) {
    return service.create(request);
  }
}
