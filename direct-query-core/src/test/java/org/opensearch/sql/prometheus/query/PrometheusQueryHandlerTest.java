/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.prometheus.query;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.opensearch.sql.datasource.model.DataSourceType;
import org.opensearch.sql.directquery.rest.model.DirectQueryResourceType;
import org.opensearch.sql.directquery.rest.model.ExecuteDirectQueryRequest;
import org.opensearch.sql.directquery.rest.model.GetDirectQueryResourcesRequest;
import org.opensearch.sql.directquery.rest.model.GetDirectQueryResourcesResponse;
import org.opensearch.sql.directquery.rest.model.WriteDirectQueryResourcesRequest;
import org.opensearch.sql.directquery.rest.model.WriteDirectQueryResourcesResponse;
import org.opensearch.sql.prometheus.client.PrometheusClient;
import org.opensearch.sql.prometheus.exception.PrometheusClientException;
import org.opensearch.sql.prometheus.model.MetricMetadata;
import org.opensearch.sql.prometheus.model.PrometheusOptions;
import org.opensearch.sql.prometheus.model.PrometheusQueryType;

/*
 * @opensearch.experimental
 */
@RunWith(MockitoJUnitRunner.class)
public class PrometheusQueryHandlerTest {

  private PrometheusQueryHandler handler;

  @Mock private PrometheusClient prometheusClient;

  @Before
  public void setUp() {
    handler = new PrometheusQueryHandler();
  }

  @Test
  public void testGetSupportedDataSourceType() {
    assertEquals(DataSourceType.PROMETHEUS, handler.getSupportedDataSourceType());
  }

  @Test
  public void testCanHandle() {
    assertTrue(handler.canHandle(prometheusClient));
    assertFalse(handler.canHandle(null));
  }

  @Test
  public void testGetClientClass() {
    assertEquals(PrometheusClient.class, handler.getClientClass());
  }

  @Test
  public void testExecuteQueryWithRangeQuery() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    request.setMaxResults(100);
    request.setTimeout(30);

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.RANGE);
    options.setStart("1609459200"); // 2021-01-01
    options.setEnd("1609545600"); // 2021-01-02
    options.setStep("15s");
    request.setPrometheusOptions(options);

    JSONObject responseJson =
        new JSONObject("{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\"}}");
    when(prometheusClient.queryRange(
            eq("up"), eq(1609459200L), eq(1609545600L), eq("15s"), eq(100), eq(30)))
        .thenReturn(responseJson);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertEquals("success", resultJson.getString("status"));
    assertEquals("matrix", resultJson.getJSONObject("data").getString("resultType"));
  }

  @Test
  public void testExecuteQueryWithInstantQuery() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    request.setMaxResults(100);
    request.setTimeout(30);

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200"); // 2021-01-01
    request.setPrometheusOptions(options);

    JSONObject responseJson =
        new JSONObject("{\"status\":\"success\",\"data\":{\"resultType\":\"vector\"}}");
    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(100), eq(30)))
        .thenReturn(responseJson);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertEquals("success", resultJson.getString("status"));
    assertEquals("vector", resultJson.getJSONObject("data").getString("resultType"));
  }

  @Test
  public void testExecuteQueryWithMissingStartEndTimes() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.RANGE);
    // Missing start and end times
    options.setStep("15s");
    request.setPrometheusOptions(options);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals(
        "Start and end times are required for Prometheus queries", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithMissingEndTime() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.RANGE);
    options.setStep("15s");
    options.setStart("now");
    request.setPrometheusOptions(options);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals(
        "Start and end times are required for Prometheus queries", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithMissingTimeForInstant() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    // Missing time
    request.setPrometheusOptions(options);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals("Time is required for instant Prometheus queries", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithInvalidTimeFormat() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("invalid-time");
    request.setPrometheusOptions(options);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertTrue(resultJson.getString("error").contains("Invalid time format"));
  }

  @Test
  public void testExecuteQueryWithNullQueryType() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(null); // Invalid query type
    request.setPrometheusOptions(options);

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals("Query type is required for Prometheus queries", resultJson.getString("error"));
  }

  @Test
  public void testGetResourcesLabels() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.LABELS);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    List<String> labels = Arrays.asList("job", "instance", "env");
    when(prometheusClient.getLabels(queryParams)).thenReturn(labels);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    assertEquals(labels, response.getData());
  }

  @Test
  public void testGetResourcesLabel() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.LABEL);
    request.setResourceName("job");
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    List<String> labelValues = Arrays.asList("prometheus", "node-exporter", "cadvisor");
    when(prometheusClient.getLabel("job", queryParams)).thenReturn(labelValues);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    assertEquals(labelValues, response.getData());
  }

  @Test
  public void testGetResourcesMetadata() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.METADATA);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    Map<String, List<MetricMetadata>> metadata = new HashMap<>();
    metadata.put(
        "up", Arrays.asList(new MetricMetadata("up", "gauge", "Whether the target is up")));
    when(prometheusClient.getAllMetrics(queryParams)).thenReturn(metadata);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    assertEquals(metadata, response.getData());
  }

  @Test
  public void testGetResourcesSeries() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.SERIES);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    List<Map<String, String>> series =
        Arrays.asList(
            Map.of("__name__", "up", "job", "prometheus"),
            Map.of("__name__", "up", "job", "node-exporter"));
    when(prometheusClient.getSeries(queryParams)).thenReturn(series);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    assertEquals(series, response.getData());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGetResourcesInvalidType() {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceTypeFromString("INVALID_TYPE");

    // Test - should throw exception
    handler.getResources(prometheusClient, request);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGetResourcesUnknownType() {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.UNKNOWN);

    // Test - should throw exception
    handler.getResources(prometheusClient, request);
  }

  @Test(expected = PrometheusClientException.class)
  public void testGetResourcesIOException() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.LABELS);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    when(prometheusClient.getLabels(queryParams)).thenThrow(new IOException("Connection failed"));

    // Test - should throw exception
    handler.getResources(prometheusClient, request);
  }

  @Test
  public void testExecuteQueryWithPrometheusClientException() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200"); // 2021-01-01
    request.setPrometheusOptions(options);

    String errorMessage = "Prometheus server error";
    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(
            new PrometheusClientException(errorMessage));

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals(errorMessage, resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithIOException() throws IOException {
    // Setup
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");

    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200"); // 2021-01-01
    request.setPrometheusOptions(options);

    String errorMessage = "Network connection error";
    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new IOException(errorMessage));

    // Test
    String result = handler.executeQuery(prometheusClient, request);

    // Verify
    assertNotNull(result);
    JSONObject resultJson = new JSONObject(result);
    assertTrue(resultJson.has("error"));
    assertEquals(errorMessage, resultJson.getString("error"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGetResourcesWithNullResourceType() {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(null); // Null resource type

    // Test - should throw exception
    handler.getResources(prometheusClient, request);
  }

  @Test
  public void testGetResourcesAlerts() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTS);

    JSONObject alertsJson = new JSONObject();
    alertsJson.put("status", "success");
    alertsJson.put(
        "data",
        new JSONObject()
            .put(
                "alerts",
                new JSONObject()
                    .put(
                        "alerts",
                        Arrays.asList(
                            new JSONObject()
                                .put("name", "HighCPULoad")
                                .put("state", "firing")
                                .put("activeAt", "2023-01-01T00:00:00Z"),
                            new JSONObject()
                                .put("name", "InstanceDown")
                                .put("state", "pending")
                                .put("activeAt", "2023-01-01T00:05:00Z")))));

    when(prometheusClient.getAlerts()).thenReturn(alertsJson);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertEquals("success", data.get("status"));
    assertTrue(data.containsKey("data"));
  }

  @Test
  public void testGetResourcesRules() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    JSONObject rulesJson = new JSONObject("{\"groups\":[{\"name\":\"example\",\"rules\":[]}]}");
    when(prometheusClient.getRules(queryParams)).thenReturn(rulesJson);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertTrue(data.containsKey("groups"));
  }

  @Test
  public void testGetResourcesAlertmanagerAlerts() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_ALERTS);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    JSONObject alert1 =
        new JSONObject()
            .put("status", "firing")
            .put(
                "labels",
                new JSONObject().put("alertname", "HighCPULoad").put("severity", "critical"))
            .put(
                "annotations",
                new JSONObject()
                    .put("summary", "High CPU load on instance")
                    .put("description", "CPU load is above 90%"));

    JSONObject alert2 =
        new JSONObject()
            .put("status", "resolved")
            .put(
                "labels",
                new JSONObject().put("alertname", "InstanceDown").put("severity", "critical"))
            .put(
                "annotations",
                new JSONObject()
                    .put("summary", "Instance is down")
                    .put("description", "Instance has been down for more than 5 minutes"));

    JSONArray alertsArray = new JSONArray();
    alertsArray.put(alert1);
    alertsArray.put(alert2);

    when(prometheusClient.getAlertmanagerAlerts(queryParams)).thenReturn(alertsArray);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(2, data.size());
  }

  @Test
  public void testGetResourcesAlertmanagerAlertGroups() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_ALERT_GROUPS);
    Map<String, String> queryParams = new HashMap<>();
    request.setQueryParams(queryParams);

    JSONObject group1 =
        new JSONObject()
            .put("labels", new JSONObject().put("severity", "critical"))
            .put(
                "alerts",
                new JSONArray()
                    .put(
                        new JSONObject()
                            .put("status", "firing")
                            .put(
                                "labels",
                                new JSONObject()
                                    .put("alertname", "HighCPULoad")
                                    .put("severity", "critical"))));

    JSONObject group2 =
        new JSONObject()
            .put("labels", new JSONObject().put("severity", "warning"))
            .put(
                "alerts",
                new JSONArray()
                    .put(
                        new JSONObject()
                            .put("status", "firing")
                            .put(
                                "labels",
                                new JSONObject()
                                    .put("alertname", "HighMemoryUsage")
                                    .put("severity", "warning"))));

    JSONArray groupsArray = new JSONArray();
    groupsArray.put(group1);
    groupsArray.put(group2);

    when(prometheusClient.getAlertmanagerAlertGroups(queryParams)).thenReturn(groupsArray);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(2, data.size());
  }

  @Test
  public void testGetResourcesAlertmanagerReceivers() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_RECEIVERS);

    JSONArray receiversArray = new JSONArray();
    receiversArray.put(new JSONObject().put("name", "email-notifications"));
    receiversArray.put(new JSONObject().put("name", "slack-alerts"));
    receiversArray.put(new JSONObject().put("name", "pagerduty"));

    when(prometheusClient.getAlertmanagerReceivers()).thenReturn(receiversArray);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(3, data.size());
  }

  @Test
  public void testGetResourcesAlertmanagerSilences() throws IOException {
    // Setup
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);

    JSONArray silencesArray = new JSONArray();
    silencesArray.put(
        new JSONObject()
            .put("id", "silence-1")
            .put("status", "active")
            .put("createdBy", "admin")
            .put("comment", "Maintenance window"));
    silencesArray.put(
        new JSONObject()
            .put("id", "silence-2")
            .put("status", "expired")
            .put("createdBy", "admin")
            .put("comment", "Weekend maintenance"));

    when(prometheusClient.getAlertmanagerSilences()).thenReturn(silencesArray);

    // Test
    GetDirectQueryResourcesResponse<?> response = handler.getResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(2, data.size());
  }

  @Test
  public void testWriteResourcesAlertmanagerSilences() throws IOException {
    // Setup
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setRequest("{\"matchers\":[{\"name\":\"alertname\",\"value\":\"TestAlert\"}],\"comment\":\"Test silence\"}");

    String createdSilenceId = "silence-123456";
    when(prometheusClient.createAlertmanagerSilences(request.getRequest())).thenReturn(createdSilenceId);

    // Test
    WriteDirectQueryResourcesResponse<?> response = handler.writeResources(prometheusClient, request);

    // Verify
    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(1, data.size());
    assertEquals(createdSilenceId, data.get(0));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testWriteResourcesWithNullResourceType() {
    // Setup
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(null);

    // Test - should throw exception
    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testWriteResourcesWithInvalidResourceType() {
    // Setup
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.LABELS); // Invalid for write operations

    // Test - should throw exception
    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = PrometheusClientException.class)
  public void testWriteResourcesWithIOException() throws IOException {
    // Setup
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setRequest("{\"matchers\":[{\"name\":\"alertname\",\"value\":\"TestAlert\"}],\"comment\":\"Test silence\"}");

    when(prometheusClient.createAlertmanagerSilences(request.getRequest())).thenThrow(new IOException("Connection failed"));

    // Test - should throw exception
    handler.writeResources(prometheusClient, request);
  }

  @Test
  public void testWriteResourcesRules() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setRequest("name: test_group\nrules:\n  - record: test\n    expr: up\n");

    when(prometheusClient.createOrUpdateRuleGroup(
            eq("test_namespace"), eq(request.getRequest())))
        .thenReturn("{\"status\":\"success\"}");

    WriteDirectQueryResourcesResponse<?> response =
        handler.writeResources(prometheusClient, request);

    assertNotNull(response);
    List<?> data = (List<?>) response.getData();
    assertEquals(1, data.size());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testWriteResourcesRulesNullNamespace() {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName(null);
    request.setRequest("name: test_group\nrules: []\n");

    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testWriteResourcesRulesEmptyNamespace() {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("");
    request.setRequest("name: test_group\nrules: []\n");

    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testDeleteRulesEmptyNamespace() {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("");
    request.setDelete(true);

    handler.writeResources(prometheusClient, request);
  }

  @Test
  public void testDeleteRulesWithEmptyGroupName() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setGroupName("");
    request.setDelete(true);

    when(prometheusClient.deleteRuleNamespace(eq("test_namespace")))
        .thenReturn("{\"status\":\"success\"}");

    WriteDirectQueryResourcesResponse<?> response =
        handler.writeResources(prometheusClient, request);

    assertNotNull(response);
  }

  @Test
  public void testGetResourcesRulesWithoutNamespace() throws IOException {
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName(null);
    request.setQueryParams(new HashMap<>());

    JSONObject rulesJson = new JSONObject("{\"groups\":[{\"name\":\"all\",\"rules\":[]}]}");
    when(prometheusClient.getRules(eq(new HashMap<>()))).thenReturn(rulesJson);

    GetDirectQueryResourcesResponse<?> response =
        handler.getResources(prometheusClient, request);

    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertTrue(data.containsKey("groups"));
  }

  @Test
  public void testGetResourcesRulesWithEmptyNamespace() throws IOException {
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("");
    request.setQueryParams(new HashMap<>());

    JSONObject rulesJson = new JSONObject("{\"groups\":[{\"name\":\"all\",\"rules\":[]}]}");
    when(prometheusClient.getRules(eq(new HashMap<>()))).thenReturn(rulesJson);

    GetDirectQueryResourcesResponse<?> response =
        handler.getResources(prometheusClient, request);

    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertTrue(data.containsKey("groups"));
  }

  @Test
  public void testGetResourcesRulesByNamespace() throws IOException {
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setQueryParams(new HashMap<>());

    JSONObject rulesJson =
        new JSONObject(
            "{\"groups\":[{\"name\":\"test\",\"file\":\"test_namespace\",\"rules\":[]}]}");
    when(prometheusClient.getRulesByNamespace(eq("test_namespace"), eq(new HashMap<>())))
        .thenReturn(rulesJson);

    GetDirectQueryResourcesResponse<?> response =
        handler.getResources(prometheusClient, request);

    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertTrue(data.containsKey("groups"));
  }

  @Test
  public void testDeleteRulesNamespace() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setDelete(true);

    when(prometheusClient.deleteRuleNamespace(eq("test_namespace")))
        .thenReturn("{\"status\":\"success\"}");

    WriteDirectQueryResourcesResponse<?> response =
        handler.writeResources(prometheusClient, request);

    assertNotNull(response);
  }

  @Test
  public void testDeleteRulesGroup() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setGroupName("test_group");
    request.setDelete(true);

    when(prometheusClient.deleteRuleGroup(eq("test_namespace"), eq("test_group")))
        .thenReturn("{\"status\":\"success\"}");

    WriteDirectQueryResourcesResponse<?> response =
        handler.writeResources(prometheusClient, request);

    assertNotNull(response);
  }

  @Test(expected = PrometheusClientException.class)
  public void testDeleteRulesWithIOException() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setDelete(true);

    when(prometheusClient.deleteRuleNamespace(eq("test_namespace")))
        .thenThrow(new IOException("Connection failed"));

    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = PrometheusClientException.class)
  public void testWriteResourcesRulesWithIOException() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.RULES);
    request.setResourceName("test_namespace");
    request.setRequest("name: test\nrules: []\n");

    when(prometheusClient.createOrUpdateRuleGroup(
            eq("test_namespace"), eq(request.getRequest())))
        .thenThrow(new IOException("Connection failed"));

    handler.writeResources(prometheusClient, request);
  }

  @Test
  public void testGetResourcesAlertmanagerStatus() throws IOException {
    GetDirectQueryResourcesRequest request = new GetDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_STATUS);

    JSONObject statusJson =
        new JSONObject(
            "{\"cluster\":{\"status\":\"ready\"},\"versionInfo\":{\"version\":\"0.27.0\"}}");
    when(prometheusClient.getAlertmanagerStatus()).thenReturn(statusJson);

    GetDirectQueryResourcesResponse<?> response =
        handler.getResources(prometheusClient, request);

    assertNotNull(response);
    Map<?, ?> data = (Map<?, ?>) response.getData();
    assertTrue(data.containsKey("cluster"));
  }

  @Test
  public void testDeleteAlertmanagerSilence() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setResourceName("silence-12345");
    request.setDelete(true);

    when(prometheusClient.deleteAlertmanagerSilence(eq("silence-12345")))
        .thenReturn("{\"status\":\"success\"}");

    WriteDirectQueryResourcesResponse<?> response =
        handler.writeResources(prometheusClient, request);

    assertNotNull(response);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testDeleteAlertmanagerSilenceNullId() {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setResourceName(null);
    request.setDelete(true);

    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testDeleteAlertmanagerSilenceEmptyId() {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setResourceName("");
    request.setDelete(true);

    handler.writeResources(prometheusClient, request);
  }

  @Test(expected = PrometheusClientException.class)
  public void testDeleteAlertmanagerSilenceWithIOException() throws IOException {
    WriteDirectQueryResourcesRequest request = new WriteDirectQueryResourcesRequest();
    request.setResourceType(DirectQueryResourceType.ALERTMANAGER_SILENCES);
    request.setResourceName("silence-12345");
    request.setDelete(true);

    when(prometheusClient.deleteAlertmanagerSilence(eq("silence-12345")))
        .thenThrow(new IOException("Connection failed"));

    handler.writeResources(prometheusClient, request);
  }

  @Test
  public void testExecuteQueryWithSocketTimeoutException() throws IOException {
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200");
    request.setPrometheusOptions(options);

    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new SocketTimeoutException("timeout"));

    String result = handler.executeQuery(prometheusClient, request);

    JSONObject resultJson = new JSONObject(result);
    assertEquals("error", resultJson.getString("status"));
    assertEquals("timeout", resultJson.getString("errorType"));
    assertEquals("Prometheus query timed out: timeout", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithCallTimeoutInterruptedIOException() throws IOException {
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200");
    request.setPrometheusOptions(options);

    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new InterruptedIOException("timeout"));

    String result = handler.executeQuery(prometheusClient, request);

    JSONObject resultJson = new JSONObject(result);
    assertEquals("error", resultJson.getString("status"));
    assertEquals("timeout", resultJson.getString("errorType"));
    assertEquals("Prometheus query timed out: timeout", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithNonTimeoutInterruptedIOException() throws IOException {
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200");
    request.setPrometheusOptions(options);

    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new InterruptedIOException("interrupted"));

    String result = handler.executeQuery(prometheusClient, request);

    JSONObject resultJson = new JSONObject(result);
    assertFalse(resultJson.has("errorType"));
    assertEquals("interrupted", resultJson.getString("error"));
  }

  @Test
  public void testExecuteQueryWithNullMessageExceptions() throws IOException {
    ExecuteDirectQueryRequest request = new ExecuteDirectQueryRequest();
    request.setQuery("up");
    PrometheusOptions options = new PrometheusOptions();
    options.setQueryType(PrometheusQueryType.INSTANT);
    options.setTime("1609459200");
    request.setPrometheusOptions(options);

    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new InterruptedIOException());

    String interruptedResult = handler.executeQuery(prometheusClient, request);
    JSONObject interruptedJson = new JSONObject(interruptedResult);
    assertFalse(interruptedJson.has("errorType"));
    assertEquals("InterruptedIOException", interruptedJson.getString("error"));

    when(prometheusClient.query(eq("up"), eq(1609459200L), eq(null), eq(null)))
        .thenThrow(new IOException(""));

    String emptyMsgResult = handler.executeQuery(prometheusClient, request);
    JSONObject emptyMsgJson = new JSONObject(emptyMsgResult);
    assertEquals("IOException", emptyMsgJson.getString("error"));
  }
}
