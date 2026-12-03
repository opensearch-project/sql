/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.rest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.ActionType;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaType;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestHandler.Route;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.RestResponse;
import org.opensearch.sql.plugin.summary.transport.SummaryException;
import org.opensearch.sql.plugin.summary.transport.SummaryRequest;
import org.opensearch.sql.plugin.summary.transport.SummaryResponse;
import org.opensearch.sql.plugin.summary.transport.TransportCreateSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportDeleteSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportGetSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportListSummariesAction;
import org.opensearch.sql.plugin.summary.transport.TransportStartSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportStopSummaryAction;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.transport.client.node.NodeClient;

public class RestSummaryActionTest {
  static final String BASE = "/_plugins/_ppl/_summaries";
  static final String BODY =
      new JSONObject()
          .put("query", "source=l | stats count() as c by span(@timestamp, 5m) as ts")
          .put("target", "t1")
          .put("start_time", "2026-11-01T00:00:00Z")
          .toString();

  record Call(String action, SummaryRequest request) {}

  List<Call> calls;
  Consumer<ActionListener<SummaryResponse>> answer;
  RestSummaryAction action;

  @Before
  public void setUp() {
    calls = new ArrayList<>();
    answer = l -> l.onResponse(new SummaryResponse(RestStatus.OK, "{\"ok\":true}"));
    action =
        new RestSummaryAction() {
          @Override
          protected void execute(
              NodeClient client,
              ActionType<SummaryResponse> type,
              SummaryRequest request,
              ActionListener<SummaryResponse> listener) {
            calls.add(new Call(type.name(), request));
            answer.accept(listener);
          }
        };
  }

  RestResponse send(RestRequest.Method method, String path, Map<String, String> params, String body)
      throws Exception {
    FakeRestRequest.Builder b =
        new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY)
            .withMethod(method)
            .withPath(path)
            .withParams(new java.util.HashMap<>(params));
    if (body != null) b.withContent(new BytesArray(body), XContentType.JSON);
    FakeRestRequest request = b.build();
    CapturingChannel channel = new CapturingChannel(request);
    action.handleRequest(request, channel, mock(NodeClient.class));
    return channel.response;
  }

  @Test
  public void routesAreTheSixFrozenPaths() {
    List<String> routes =
        action.routes().stream().map(r -> r.getMethod() + " " + r.getPath()).toList();
    assertEquals(
        List.of(
            "PUT " + BASE + "/{id}",
            "GET " + BASE + "/{id}",
            "GET " + BASE,
            "DELETE " + BASE + "/{id}",
            "POST " + BASE + "/{id}/_start",
            "POST " + BASE + "/{id}/_stop"),
        routes);
    assertEquals("ppl_summaries_action", action.getName());
    for (Route r : action.routes()) assertTrue(r.getPath().startsWith(BASE));
  }

  @Test
  public void eachRouteDispatchesItsOwnAction() throws Exception {
    send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), BODY);
    send(RestRequest.Method.GET, BASE + "/s1", Map.of("id", "s1"), null);
    send(RestRequest.Method.GET, BASE, Map.of(), null);
    send(RestRequest.Method.DELETE, BASE + "/s1", Map.of("id", "s1"), null);
    send(RestRequest.Method.POST, BASE + "/s1/_start", Map.of("id", "s1"), null);
    send(RestRequest.Method.POST, BASE + "/s1/_stop", Map.of("id", "s1"), null);

    assertEquals(
        List.of(
            TransportCreateSummaryAction.NAME,
            TransportGetSummaryAction.NAME,
            TransportListSummariesAction.NAME,
            TransportDeleteSummaryAction.NAME,
            TransportStartSummaryAction.NAME,
            TransportStopSummaryAction.NAME),
        calls.stream().map(Call::action).toList());
    assertEquals("cluster:admin/opensearch/ppl/summary/create", TransportCreateSummaryAction.NAME);
    assertEquals("s1", calls.get(0).request().getId());
    assertFalse(calls.get(0).request().isDryRun());
    assertNull(calls.get(2).request().getId());
    assertEquals(100, calls.get(2).request().getSize());
  }

  @Test
  public void dryRunAndSizeAreParsed() throws Exception {
    send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1", "dry_run", "true"), BODY);
    send(RestRequest.Method.GET, BASE, Map.of("size", "1000"), null);
    assertTrue(calls.get(0).request().isDryRun());
    assertEquals(1000, calls.get(1).request().getSize());
  }

  @Test
  public void anUnknownFieldIsAnInvalidRequestBeforeAnyActionRuns() throws Exception {
    String body = new JSONObject(BODY).put("schedule", "1h").toString();
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), body);

    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals(400, json.getInt("status"));
    assertEquals("summary_invalid_request", json.getJSONObject("error").getString("type"));
    assertTrue(
        json.toString(), json.getJSONObject("error").getString("reason").contains("schedule"));
    assertTrue(calls.isEmpty());
  }

  @Test
  public void dryRunRepeatedWithASemicolonIsRefused() throws Exception {
    RestResponse resp =
        send(
            RestRequest.Method.PUT,
            BASE + "/s1?dry_run=true;dry_run=false",
            Map.of("id", "s1", "dry_run", "false"),
            BODY);
    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    assertTrue(calls.isEmpty());
  }

  @Test
  public void repeatedDryRunParameterIsRejectedWhenPercentEncoded() throws Exception {
    RestResponse resp =
        send(
            RestRequest.Method.PUT,
            BASE + "/s1?dry_run=true&dry%5Frun=false",
            Map.of("id", "s1", "dry_run", "false"),
            BODY);
    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    assertTrue(calls.isEmpty());
  }

  @Test
  public void repeatedDryRunParameterIsRejected() throws Exception {
    RestResponse resp =
        send(
            RestRequest.Method.PUT,
            BASE + "/s1?dry_run=true&dry_run=false",
            Map.of("id", "s1", "dry_run", "false"),
            BODY);

    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals("summary_invalid_request", json.getJSONObject("error").getString("type"));
    assertTrue(json.toString(), json.getJSONObject("error").getString("reason").contains("once"));
    assertTrue(calls.isEmpty());
  }

  @Test
  public void bareDryRunFlagIsADryRun() throws Exception {
    send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1", "dry_run", ""), BODY);
    assertTrue("a bare ?dry_run is true, as in OpenSearch", calls.get(0).request().isDryRun());
  }

  @Test
  public void aBadDryRunValueIsAnInvalidRequest() throws Exception {
    RestResponse resp =
        send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1", "dry_run", "abc"), BODY);

    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals("summary_invalid_request", json.getJSONObject("error").getString("type"));
    assertTrue(
        json.toString(), json.getJSONObject("error").getString("reason").contains("dry_run"));
    assertTrue(calls.isEmpty());
  }

  @Test
  public void anArrayBodyIsAnInvalidRequest() throws Exception {
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), "[1,2]");

    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals("summary_invalid_request", json.getJSONObject("error").getString("type"));
    assertEquals("the body must be a JSON object", json.getJSONObject("error").getString("reason"));
    assertTrue(calls.isEmpty());
  }

  @Test
  public void aMissingBodyIsAnInvalidRequest() throws Exception {
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), null);
    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    assertTrue(calls.isEmpty());
  }

  @Test
  public void aSizeOutsideOneToOneThousandIsAnInvalidRequest() throws Exception {
    for (String size : List.of("0", "1001", "x")) {
      RestResponse resp = send(RestRequest.Method.GET, BASE, Map.of("size", size), null);
      assertEquals(size, RestStatus.BAD_REQUEST, resp.status());
    }
    assertTrue(calls.isEmpty());
  }

  @Test
  public void aSummaryErrorUsesThePplEnvelopeWithDetails() throws Exception {
    answer =
        l ->
            l.onFailure(
                new SummaryException(
                    RestStatus.BAD_REQUEST,
                    SummaryException.INVALID_QUERY,
                    "2 rules failed",
                    List.of(
                        Map.of(
                            "rule",
                            "allowed_commands",
                            "command",
                            "head",
                            "reason",
                            "r",
                            "hint",
                            "h"))));
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), BODY);

    assertEquals(RestStatus.BAD_REQUEST, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals(400, json.getInt("status"));
    JSONObject error = json.getJSONObject("error");
    assertEquals("summary_invalid_query", error.getString("type"));
    assertEquals("2 rules failed", error.getString("reason"));
    assertEquals("head", error.getJSONArray("details").getJSONObject(0).getString("command"));
  }

  @Test
  public void aSecurityErrorKeepsItsStatusAndMessage() throws Exception {
    answer =
        l ->
            l.onFailure(
                new OpenSearchSecurityException(
                    "no permissions for [indices:data/read/search]", RestStatus.FORBIDDEN));
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), BODY);

    assertEquals(RestStatus.FORBIDDEN, resp.status());
    JSONObject json = new JSONObject(resp.content().utf8ToString());
    assertEquals(403, json.getInt("status"));
    assertTrue(
        json.toString(),
        json.getJSONObject("error").getString("reason").contains("no permissions for"));
  }

  /** Seen on a secured node: the schema probe's 403 arrives inside PPL's ErrorReport. */
  @Test
  public void aSecurityErrorInsideAPplErrorReportIsStill403() throws Exception {
    answer =
        l ->
            l.onFailure(
                org.opensearch.sql.common.error.ErrorReport.wrap(
                        new OpenSearchSecurityException(
                            "no permissions for [indices:admin/mappings/get]",
                            RestStatus.FORBIDDEN))
                    .build());
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), BODY);

    assertEquals(RestStatus.FORBIDDEN, resp.status());
    JSONObject error = new JSONObject(resp.content().utf8ToString()).getJSONObject("error");
    assertEquals("security_exception", error.getString("type"));
    assertTrue(error.toString(), error.getString("reason").contains("no permissions for"));
  }

  @Test
  public void aSuccessPassesTheStatusAndBodyThrough() throws Exception {
    answer = l -> l.onResponse(new SummaryResponse(RestStatus.CREATED, "{\"id\":\"s1\"}"));
    RestResponse resp = send(RestRequest.Method.PUT, BASE + "/s1", Map.of("id", "s1"), BODY);
    assertEquals(RestStatus.CREATED, resp.status());
    assertEquals("s1", new JSONObject(resp.content().utf8ToString()).getString("id"));
  }

  static class CapturingChannel implements RestChannel {
    final RestRequest request;
    RestResponse response;

    CapturingChannel(RestRequest request) {
      this.request = request;
    }

    @Override
    public void sendResponse(RestResponse response) {
      this.response = response;
    }

    @Override
    public RestRequest request() {
      return request;
    }

    @Override
    public boolean detailedErrorsEnabled() {
      return true;
    }

    @Override
    public boolean detailedErrorStackTraceEnabled() {
      return false;
    }

    @Override
    public XContentBuilder newBuilder() throws IOException {
      return XContentBuilder.builder(XContentType.JSON.xContent());
    }

    @Override
    public XContentBuilder newErrorBuilder() throws IOException {
      return XContentBuilder.builder(XContentType.JSON.xContent());
    }

    @Override
    public XContentBuilder newBuilder(MediaType mediaType, boolean useFiltering)
        throws IOException {
      return XContentBuilder.builder(XContentType.JSON.xContent());
    }

    @Override
    public XContentBuilder newBuilder(
        MediaType requestContentType, MediaType responseContentType, boolean useFiltering)
        throws IOException {
      return XContentBuilder.builder(XContentType.JSON.xContent());
    }

    @Override
    public BytesStreamOutput bytesOutput() {
      return new BytesStreamOutput();
    }
  }
}
