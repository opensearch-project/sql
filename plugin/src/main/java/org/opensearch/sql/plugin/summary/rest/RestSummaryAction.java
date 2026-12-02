/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.rest;

import static org.opensearch.rest.RestRequest.Method.DELETE;
import static org.opensearch.rest.RestRequest.Method.GET;
import static org.opensearch.rest.RestRequest.Method.POST;
import static org.opensearch.rest.RestRequest.Method.PUT;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.action.ActionType;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.sql.plugin.summary.transport.SummaryException;
import org.opensearch.sql.plugin.summary.transport.SummaryRequest;
import org.opensearch.sql.plugin.summary.transport.SummaryResponse;
import org.opensearch.sql.plugin.summary.transport.SummaryService;
import org.opensearch.sql.plugin.summary.transport.TransportCreateSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportDeleteSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportGetSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportListSummariesAction;
import org.opensearch.sql.plugin.summary.transport.TransportStartSummaryAction;
import org.opensearch.sql.plugin.summary.transport.TransportStopSummaryAction;
import org.opensearch.transport.client.node.NodeClient;

/**
 * {@code _plugins/_ppl/_summaries} (summaries-kernel-v1 §2, experimental). Each route calls its own
 * transport action. Errors use PPL's envelope {@code {"error": {"type", "reason", "details"},
 * "status"}}; a security error keeps its status and message.
 */
public class RestSummaryAction extends BaseRestHandler {
  private static final Logger LOG = LogManager.getLogger(RestSummaryAction.class);
  public static final String BASE = "/_plugins/_ppl/_summaries";
  static final int DEFAULT_SIZE = 100;
  static final int MAX_SIZE = 1000;

  @Override
  public String getName() {
    return "ppl_summaries_action";
  }

  @Override
  public List<Route> routes() {
    return List.of(
        new Route(PUT, BASE + "/{id}"),
        new Route(GET, BASE + "/{id}"),
        new Route(GET, BASE),
        new Route(DELETE, BASE + "/{id}"),
        new Route(POST, BASE + "/{id}/_start"),
        new Route(POST, BASE + "/{id}/_stop"));
  }

  @Override
  protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
    String id = request.param("id");
    String path = request.path();
    ActionType<SummaryResponse> type;
    SummaryRequest req;
    try {
      switch (request.method()) {
        case PUT -> {
          boolean dryRun = dryRun(request);
          String body = request.hasContent() ? request.content().utf8ToString() : null;
          SummaryService.parseCreateBody(body); // strict at the boundary: fail before any action
          type = TransportCreateSummaryAction.ACTION_TYPE;
          req = new SummaryRequest(id, body, dryRun, 0);
        }
        case GET -> {
          if (id == null) {
            type = TransportListSummariesAction.ACTION_TYPE;
            req = new SummaryRequest(null, null, false, size(request));
          } else {
            type = TransportGetSummaryAction.ACTION_TYPE;
            req = SummaryRequest.of(id);
          }
        }
        case DELETE -> {
          type = TransportDeleteSummaryAction.ACTION_TYPE;
          req = SummaryRequest.of(id);
        }
        case POST -> {
          type =
              path.endsWith("/_start")
                  ? TransportStartSummaryAction.ACTION_TYPE
                  : TransportStopSummaryAction.ACTION_TYPE;
          req = SummaryRequest.of(id);
        }
        default -> throw SummaryException.invalidRequest("unsupported method " + request.method());
      }
    } catch (SummaryException e) {
      // Consume the params the handler knows, so the framework doesn't add its own error.
      request.param("dry_run");
      request.param("size");
      return channel -> sendError(channel, e);
    }
    return channel ->
        execute(
            client,
            type,
            req,
            new ActionListener<>() {
              @Override
              public void onResponse(SummaryResponse r) {
                channel.sendResponse(
                    new BytesRestResponse(
                        r.getStatus(), "application/json; charset=UTF-8", r.getJson()));
              }

              @Override
              public void onFailure(Exception e) {
                sendError(channel, e);
              }
            });
  }

  private static String decode(String s) {
    try {
      return java.net.URLDecoder.decode(s, java.nio.charset.StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      return s; // malformed escape: OpenSearch rejects the request itself
    }
  }

  private static boolean dryRun(RestRequest request) {
    // OpenSearch keeps the last of a repeated parameter; ?dry_run=true&dry_run=false must not
    // quietly create the summary.
    String uri = request.uri();
    int q = uri == null ? -1 : uri.indexOf('?');
    if (q >= 0) {
      long n =
          java.util.Arrays.stream(uri.substring(q + 1).split("[&;]"))
              // compare decoded names, as OpenSearch does (dry%5Frun is dry_run)
              .map(p -> p.split("=", 2)[0])
              .map(RestSummaryAction::decode)
              .filter("dry_run"::equals)
              .count();
      if (n > 1) {
        throw SummaryException.invalidRequest("dry_run may be given only once");
      }
    }
    String v = request.param("dry_run");
    if (v == null) return false;
    if (v.isEmpty()) return true; // a bare ?dry_run, as OpenSearch reads boolean flags
    if (!v.equals("true") && !v.equals("false")) {
      throw SummaryException.invalidRequest("dry_run [" + v + "] must be true or false");
    }
    return Boolean.parseBoolean(v);
  }

  private static int size(RestRequest request) {
    String s = request.param("size");
    if (s == null) return DEFAULT_SIZE;
    int n;
    try {
      n = Integer.parseInt(s);
    } catch (NumberFormatException e) {
      throw SummaryException.invalidRequest(
          "size [" + s + "] must be a number from 1 to " + MAX_SIZE);
    }
    if (n < 1 || n > MAX_SIZE) {
      throw SummaryException.invalidRequest("size [" + s + "] must be from 1 to " + MAX_SIZE);
    }
    return n;
  }

  /** Overridden in tests; production goes through the node client. */
  protected void execute(
      NodeClient client,
      ActionType<SummaryResponse> type,
      SummaryRequest request,
      ActionListener<SummaryResponse> listener) {
    client.execute(type, request, listener);
  }

  static void sendError(RestChannel channel, Exception e) {
    // PPL wraps errors (a 403 from the schema probe arrives inside ErrorReport), so look down the
    // cause chain for the first error that carries its own status.
    Throwable cause = ExceptionsHelper.unwrapCause(e);
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof SummaryException || t instanceof OpenSearchException) {
        cause = t;
        break;
      }
    }
    RestStatus status;
    String type;
    String reason = cause.getMessage();
    Object details;
    if (cause instanceof SummaryException se) {
      status = se.getStatus();
      type = se.getType();
      details = se.getDetails();
    } else if (cause instanceof OpenSearchException oe) {
      status = oe.status();
      type = OpenSearchException.getExceptionName(oe);
      details = List.of();
    } else if (cause instanceof IllegalArgumentException) {
      status = RestStatus.BAD_REQUEST;
      type = cause.getClass().getSimpleName();
      details = List.of();
    } else {
      status = RestStatus.INTERNAL_SERVER_ERROR;
      type = cause.getClass().getSimpleName();
      details = List.of();
    }
    if (status.getStatus() >= 500) {
      LOG.error("PPL summaries request failed", e);
    }
    Map<String, Object> error = new LinkedHashMap<>();
    error.put("type", type);
    error.put("reason", reason);
    error.put("details", details);
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("error", error);
    body.put("status", status.getStatus());
    try (XContentBuilder b = XContentFactory.jsonBuilder()) {
      channel.sendResponse(
          new BytesRestResponse(
              status,
              "application/json; charset=UTF-8",
              BytesReference.bytes(b.map(body)).utf8ToString()));
    } catch (IOException io) {
      channel.sendResponse(
          new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, io.getMessage()));
    }
  }
}
