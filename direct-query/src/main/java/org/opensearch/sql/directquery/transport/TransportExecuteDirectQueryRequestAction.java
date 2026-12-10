/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.directquery.transport;

import org.json.JSONObject;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.ActionType;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.sql.datasource.client.exceptions.DataSourceClientException;
import org.opensearch.sql.directquery.DirectQueryExecutorService;
import org.opensearch.sql.directquery.DirectQueryExecutorServiceImpl;
import org.opensearch.sql.directquery.rest.model.ExecuteDirectQueryRequest;
import org.opensearch.sql.directquery.rest.model.ExecuteDirectQueryResponse;
import org.opensearch.sql.directquery.transport.model.ExecuteDirectQueryActionRequest;
import org.opensearch.sql.directquery.transport.model.ExecuteDirectQueryActionResponse;
import org.opensearch.sql.directquery.transport.model.datasource.DataSourceResult;
import org.opensearch.sql.directquery.transport.model.datasource.PrometheusResult;
import org.opensearch.sql.prometheus.exception.PrometheusClientException;
import org.opensearch.tasks.Task;
import org.opensearch.transport.TransportService;

/*
 * @opensearch.experimental
 */
public class TransportExecuteDirectQueryRequestAction
    extends HandledTransportAction<
        ExecuteDirectQueryActionRequest, ExecuteDirectQueryActionResponse> {

  private final DirectQueryExecutorService directQueryExecutorService;

  public static final String NAME = "cluster:admin/opensearch/direct_query/read/query";
  public static final ActionType<ExecuteDirectQueryActionResponse> ACTION_TYPE =
      new ActionType<>(NAME, ExecuteDirectQueryActionResponse::new);

  @Inject
  public TransportExecuteDirectQueryRequestAction(
      TransportService transportService,
      ActionFilters actionFilters,
      DirectQueryExecutorServiceImpl directQueryExecutorService) {
    super(NAME, transportService, actionFilters, ExecuteDirectQueryActionRequest::new);
    this.directQueryExecutorService = directQueryExecutorService;
  }

  @Override
  protected void doExecute(
      Task task,
      ExecuteDirectQueryActionRequest request,
      ActionListener<ExecuteDirectQueryActionResponse> listener) {
    try {
      ExecuteDirectQueryRequest directQueryRequest = request.getDirectQueryRequest();

      ExecuteDirectQueryResponse response =
          directQueryExecutorService.executeDirectQuery(directQueryRequest);

      if (response.getDataSourceType() == null) {
        listener.onFailure(
            new DataSourceClientException(extractErrorMessage(response.getResult())));
        return;
      }

      ExecuteDirectQueryActionResponse actionResponse =
          new ExecuteDirectQueryActionResponse(
              response.getQueryId(),
              response.getResult(),
              response.getSessionId(),
              directQueryRequest.getDataSources(),
              response.getDataSourceType());

      Exception failure = extractFailure(actionResponse);
      if (failure != null) {
        listener.onFailure(failure);
        return;
      }

      // Pass the data source name from the request to the response constructor
      listener.onResponse(actionResponse);
    } catch (Exception e) {
      listener.onFailure(e);
    }
  }

  Exception extractFailure(ExecuteDirectQueryActionResponse actionResponse) {
    for (DataSourceResult dsResult : actionResponse.getResults().values()) {
      if (dsResult instanceof PrometheusResult promResult && promResult.getError() != null) {
        if ("timeout".equalsIgnoreCase(promResult.getErrorType())) {
          return new OpenSearchTimeoutException(promResult.getError()) {
            @Override
            public RestStatus status() {
              return RestStatus.REQUEST_TIMEOUT;
            }
          };
        }
        if ("bad_data".equalsIgnoreCase(promResult.getErrorType())) {
          return new PrometheusClientException(promResult.getError());
        }
        return new OpenSearchException(promResult.getError());
      }
    }
    return null;
  }

  String extractErrorMessage(String rawResult) {
    if (rawResult != null) {
      try {
        JSONObject json = new JSONObject(rawResult);
        if (json.has("error")) {
          return json.getString("error");
        }
      } catch (Exception ignored) {
        // Fall through to rawResult
      }
      return rawResult;
    }
    return "Direct query execution failed";
  }
}
