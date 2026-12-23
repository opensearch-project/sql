/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.directquery.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.support.ActionFilters;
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
import org.opensearch.sql.prometheus.exception.PrometheusClientException;
import org.opensearch.tasks.Task;
import org.opensearch.transport.TransportService;

/*
 * @opensearch.experimental
 */
public class TransportExecuteDirectQueryRequestActionTest {

  @Mock private TransportService transportService;
  @Mock private ActionFilters actionFilters;
  @Mock private DirectQueryExecutorServiceImpl mockExecutorService;
  @Mock private DirectQueryExecutorService executorService;
  @Mock private Task task;
  @Mock private ExecuteDirectQueryActionRequest actionRequest;
  @Mock private ExecuteDirectQueryRequest directQueryRequest;
  @Mock private ActionListener<ExecuteDirectQueryActionResponse> actionListener;

  private TransportExecuteDirectQueryRequestAction transportAction;

  @Before
  public void setup() {
    MockitoAnnotations.openMocks(this);

    transportAction =
        new TransportExecuteDirectQueryRequestAction(
            transportService, actionFilters, mockExecutorService);

    when(actionRequest.getDirectQueryRequest()).thenReturn(directQueryRequest);
  }

  @Test
  public void testDoExecuteSuccess() {
    // Prepare mock response with valid data
    ExecuteDirectQueryResponse mockResponse = new ExecuteDirectQueryResponse();
    mockResponse.setQueryId("test-query-id");
    mockResponse.setSessionId("test-session-id");
    mockResponse.setResult(
        "{\"data\":{\"resultType\":\"vector\",\"result\":[]}}"); // Valid Prometheus JSON
    mockResponse.setDataSourceType("prometheus");

    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenReturn(mockResponse);

    // Execute the action
    transportAction.doExecute(task, actionRequest, actionListener);

    // Verify correct execution
    verify(mockExecutorService).executeDirectQuery(directQueryRequest);
    verify(actionListener).onResponse(any(ExecuteDirectQueryActionResponse.class));
  }

  @Test
  public void testDoExecuteFailure() {
    // Setup to throw exception
    RuntimeException exception = new RuntimeException("Test exception");
    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenThrow(exception);

    // Execute the action
    transportAction.doExecute(task, actionRequest, actionListener);

    // Verify exception was passed to listener
    verify(actionListener).onFailure(exception);
  }

  @Test
  public void testDoExecuteTimeoutErrorResult() {
    ExecuteDirectQueryResponse mockResponse = new ExecuteDirectQueryResponse();
    mockResponse.setQueryId("test-query-id");
    mockResponse.setSessionId("test-session-id");
    mockResponse.setResult(
        "{\"status\":\"error\",\"errorType\":\"timeout\",\"error\":\"Prometheus query timed out: timeout\"}");
    mockResponse.setDataSourceType("prometheus");

    when(directQueryRequest.getDataSources()).thenReturn("prom-ds");
    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenReturn(mockResponse);

    transportAction.doExecute(task, actionRequest, actionListener);

    ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
    verify(actionListener).onFailure(exceptionCaptor.capture());
    assertTrue(exceptionCaptor.getValue() instanceof OpenSearchTimeoutException);
    OpenSearchTimeoutException timeoutEx =
        (OpenSearchTimeoutException) exceptionCaptor.getValue();
    assertEquals(RestStatus.REQUEST_TIMEOUT, timeoutEx.status());
    assertEquals("Prometheus query timed out: timeout", timeoutEx.getMessage());
  }

  @Test
  public void testDoExecuteBadDataErrorResult() {
    ExecuteDirectQueryResponse mockResponse = new ExecuteDirectQueryResponse();
    mockResponse.setQueryId("test-query-id");
    mockResponse.setSessionId("test-session-id");
    mockResponse.setResult(
        "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid query\"}");
    mockResponse.setDataSourceType("prometheus");

    when(directQueryRequest.getDataSources()).thenReturn("prom-ds");
    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenReturn(mockResponse);

    transportAction.doExecute(task, actionRequest, actionListener);

    ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
    verify(actionListener).onFailure(exceptionCaptor.capture());
    assertTrue(exceptionCaptor.getValue() instanceof PrometheusClientException);
    assertEquals("invalid query", exceptionCaptor.getValue().getMessage());
  }

  @Test
  public void testDoExecuteGenericErrorResult() {
    ExecuteDirectQueryResponse mockResponse = new ExecuteDirectQueryResponse();
    mockResponse.setQueryId("test-query-id");
    mockResponse.setSessionId("test-session-id");
    mockResponse.setResult("{\"error\":\"Connection refused\"}");
    mockResponse.setDataSourceType("prometheus");

    when(directQueryRequest.getDataSources()).thenReturn("prom-ds");
    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenReturn(mockResponse);

    transportAction.doExecute(task, actionRequest, actionListener);

    ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
    verify(actionListener).onFailure(exceptionCaptor.capture());
    assertTrue(exceptionCaptor.getValue() instanceof OpenSearchException);
    assertEquals("Connection refused", exceptionCaptor.getValue().getMessage());
  }

  @Test
  public void testDoExecuteNullDataSourceType() {
    ExecuteDirectQueryResponse mockResponse = new ExecuteDirectQueryResponse();
    mockResponse.setQueryId("test-query-id");
    mockResponse.setSessionId("test-session-id");
    mockResponse.setResult("{\"error\":\"Data source does not exist: missing\"}");
    mockResponse.setDataSourceType(null);

    when(mockExecutorService.executeDirectQuery(any(ExecuteDirectQueryRequest.class)))
        .thenReturn(mockResponse);

    transportAction.doExecute(task, actionRequest, actionListener);

    ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
    verify(actionListener).onFailure(exceptionCaptor.capture());
    assertTrue(exceptionCaptor.getValue() instanceof DataSourceClientException);
    assertEquals(
        "Data source does not exist: missing", exceptionCaptor.getValue().getMessage());
  }

  @Test
  public void testExtractErrorMessageFallbacks() {
    assertEquals("raw error", transportAction.extractErrorMessage("raw error"));
    assertEquals("{\"status\":\"error\"}", transportAction.extractErrorMessage("{\"status\":\"error\"}"));
    assertEquals("Direct query execution failed", transportAction.extractErrorMessage(null));
  }

  @Test
  public void testExtractFailureWithNonPrometheusResult() {
    DataSourceResult nonPromResult = mock(DataSourceResult.class);
    ExecuteDirectQueryActionResponse response =
        new ExecuteDirectQueryActionResponse("q1", Map.of("other", nonPromResult), "s1");

    assertNull(transportAction.extractFailure(response));
  }
}
