/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.legacy.TestUtils;

/**
 * Shared setup and helpers for the PPL summaries ITs (S7, summaries-kernel-v1 §9). Every test runs
 * real scheduler ticks, so a test waits up to a few minutes: the tick interval is the window (1m).
 *
 * <p>shortcut: waits poll the GET status; there is no way to trigger a tick. Replace with a
 * test-only tick endpoint if the suite gets slow.
 */
public abstract class PPLSummariesTestCase extends PPLIntegTestCase {

  static final String RAW = "sumit_raw";
  static final String AGG =
      "stats count() as total, max(status) as max_status by span(@timestamp, 1m) as ts, svc";
  static final String QUERY = "source=" + RAW + " | where status >= 500 | " + AGG;
  static final long WAIT_MILLIS = 4 * 60_000L;

  final List<String> created = new ArrayList<>();
  final List<String> targets = new ArrayList<>();
  final List<String> smallRaws = new ArrayList<>();

  @Override
  protected void init() throws Exception {
    super.init();
    // collect, and so every summary window, needs Calcite
    enableCalcite();
    if (!exists(RAW)) seedRaw();
  }

  @After
  public void cleanUp() throws IOException {
    failStateWrites(false);
    for (String r : smallRaws) {
      try {
        client().performRequest(new Request("DELETE", "/" + r));
      } catch (ResponseException ignored) {
        // never created
      }
    }
    for (String id : created) {
      try {
        client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
      } catch (ResponseException ignored) {
        // already deleted by the test
      }
    }
    for (String t : targets) {
      try {
        // clear a write block first, or the delete of the target is refused
        Request unblock = new Request("PUT", "/" + t + "/_settings");
        unblock.setJsonEntity("{\"index.blocks.write\": false}");
        client().performRequest(unblock);
        client().performRequest(new Request("DELETE", "/" + t));
      } catch (ResponseException ignored) {
        // never created
      }
    }
  }

  // ---- fault-injection helpers --------------------------------------------------------------

  /** Rejects every state write that carries a checkpoint; run-start and failure writes pass. */
  void failStateWrites(boolean on) throws IOException {
    if (on) {
      Request p = new Request("PUT", "/_ingest/pipeline/it_fail_checkpoint");
      p.setJsonEntity(
          "{\"processors\":[{\"fail\":{\"if\":\"ctx.checkpoint != null\","
              + "\"message\":\"injected: state write rejected\"}}]}");
      client().performRequest(p);
    }
    Request s = new Request("PUT", "/.plugins-ppl-summaries-state/_settings");
    s.setJsonEntity(
        on
            ? "{\"index.default_pipeline\":\"it_fail_checkpoint\"}"
            : "{\"index.default_pipeline\":\"_none\"}");
    try {
      client().performRequest(s);
    } catch (ResponseException e) {
      if (on) throw e; // when only cleaning up, the state index may not exist yet
    }
  }

  /** A tiny raw index: services a and b, one error doc per minute for {@code minutes} minutes. */
  String seedSmall(String name, Instant start, int minutes) throws IOException {
    smallRaws.add(name);
    try {
      client().performRequest(new Request("DELETE", "/" + name));
    } catch (ResponseException ignored) {
      // not there
    }
    Request mapping = new Request("PUT", "/" + name);
    mapping.setJsonEntity(
        "{\"mappings\":{\"properties\":{\"@timestamp\":{\"type\":\"date\"},"
            + "\"svc\":{\"type\":\"keyword\"},\"status\":{\"type\":\"integer\"}}}}");
    client().performRequest(mapping);
    for (int m = 0; m < minutes; m++) {
      for (String svc : new String[] {"a", "b"}) {
        addRaw(name, start.plus(m, ChronoUnit.MINUTES).plusSeconds(10), svc);
      }
    }
    return name;
  }

  void addRaw(String index, Instant at, String svc) throws IOException {
    Request r = new Request("POST", "/" + index + "/_doc");
    r.addParameter("refresh", "true");
    r.setJsonEntity(
        new JSONObject()
            .put("@timestamp", at.toString())
            .put("svc", svc)
            .put("status", 500)
            .toString());
    client().performRequest(r);
  }

  String body(String raw, String target, Instant start) {
    return new JSONObject()
        .put("query", "source=" + raw + " | where status >= 500 | " + AGG)
        .put("target", target)
        .put("start_time", start.toString())
        .put("delay", "1m")
        .toString();
  }

  /** Like {@link #create} but over its own raw index. */
  String createOn(String id, String raw, Instant start) throws IOException {
    created.add(id);
    targets.add(id + "_target");
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(body(raw, id + "_target", start));
    assertEquals(201, client().performRequest(req).getStatusLine().getStatusCode());
    return id;
  }

  void clusterSettings(String json) throws IOException {
    Request r = new Request("PUT", "/_cluster/settings");
    r.setJsonEntity(json);
    client().performRequest(r);
  }

  // ---- helpers ---------------------------------------------------------------------------

  static Instant floorMinute(Instant t) {
    return t.truncatedTo(ChronoUnit.MINUTES);
  }

  static String ppl(Instant t) {
    return java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT)
        .withZone(java.time.ZoneOffset.UTC)
        .format(t);
  }

  String body(String target, Instant start) {
    return new JSONObject()
        .put("query", QUERY)
        .put("target", target)
        .put("start_time", start.toString())
        .put("delay", "1m")
        .toString();
  }

  /** Creates summary {@code id} writing to {@code id_target}; returns the id. */
  String create(String id, Instant start) throws IOException {
    created.add(id);
    targets.add(id + "_target");
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(body(id + "_target", start));
    Response r = client().performRequest(req);
    assertEquals(201, r.getStatusLine().getStatusCode());
    return id;
  }

  int statusOf(Request req) throws IOException {
    try {
      return client().performRequest(req).getStatusLine().getStatusCode();
    } catch (ResponseException e) {
      return e.getResponse().getStatusLine().getStatusCode();
    }
  }

  JSONObject status(String id) throws IOException {
    Response r = client().performRequest(new Request("GET", "/_plugins/_ppl/_summaries/" + id));
    return new JSONObject(TestUtils.getResponseBody(r, true)).getJSONObject("status");
  }

  interface Cond {
    boolean test(JSONObject status) throws Exception;
  }

  JSONObject awaitStatus(String id, Cond cond) throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_MILLIS;
    JSONObject s = null;
    while (System.currentTimeMillis() < deadline) {
      s = status(id);
      if (cond.test(s)) return s;
      Thread.sleep(500);
    }
    throw new AssertionError("timed out waiting on summary " + id + ", last status: " + s);
  }

  JSONObject awaitCheckpointAtLeast(String id, Instant t) throws Exception {
    return awaitStatus(
        id,
        s -> !s.isNull("checkpoint") && Instant.parse(s.getString("checkpoint")).compareTo(t) >= 0);
  }

  /** Waits until a run has finished: a last_run exists and no run is in flight. */
  JSONObject awaitRunOver(String id) throws Exception {
    return awaitRunOver(id, false);
  }

  JSONObject awaitRunOver(String id, boolean requireCheckpoint) throws Exception {
    return awaitStatus(
        id,
        s ->
            !s.isNull("last_run")
                && s.isNull("current_run_started_at")
                && (!requireCheckpoint || !s.isNull("checkpoint")));
  }

  void setWriteBlock(String index, boolean on) throws IOException {
    Request r = new Request("PUT", "/" + index + "/_settings");
    r.setJsonEntity("{\"index.blocks.write\": " + on + "}");
    client().performRequest(r);
  }

  boolean exists(String index) throws IOException {
    return statusOf(new Request("HEAD", "/" + index)) == 200;
  }

  long count(String index) throws IOException {
    client().performRequest(new Request("POST", "/" + index + "/_refresh"));
    Response r = client().performRequest(new Request("GET", "/" + index + "/_count"));
    return new JSONObject(TestUtils.getResponseBody(r, true)).getLong("count");
  }

  /** Documents with {@code ts < before}. */
  long countBefore(String index, Instant before) throws IOException {
    client().performRequest(new Request("POST", "/" + index + "/_refresh"));
    Request r = new Request("POST", "/" + index + "/_count");
    r.setJsonEntity("{\"query\":{\"range\":{\"ts\":{\"lt\":\"" + before + "\"}}}}");
    return new JSONObject(TestUtils.getResponseBody(client().performRequest(r), true))
        .getLong("count");
  }

  long windowsInTarget(String index) throws IOException {
    return rows("source=" + index + " | stats count() by ts").size();
  }

  List<String> rows(String ppl) throws IOException {
    JSONArray data = executeQuery(ppl).getJSONArray("datarows");
    List<String> out = new ArrayList<>();
    for (int i = 0; i < data.length(); i++) out.add(data.getJSONArray(i).toString());
    return out;
  }

  /** The target's rows below {@code end} equal PPL stats over the raw index for [start, end). */
  void assertTargetEqualsRaw(String target, Instant start, Instant end) throws IOException {
    assertTargetEqualsRaw(target, RAW, start, end);
  }

  void assertTargetEqualsRaw(String target, String raw, Instant start, Instant end)
      throws IOException {
    client().performRequest(new Request("POST", "/" + target + "/_refresh"));
    TreeSet<String> got =
        new TreeSet<>(
            rows(
                // quoted: PPL reads an unquoted a.b as qualifier a and index b
                "source=`"
                    + target
                    + "` | where ts >= '"
                    + ppl(start)
                    + "' and ts < '"
                    + ppl(end)
                    + "' | fields ts, svc, total, max_status"));
    TreeSet<String> want =
        new TreeSet<>(
            rows(
                "source="
                    + raw
                    + " | where @timestamp >= '"
                    + ppl(start)
                    + "' and @timestamp < '"
                    + ppl(end)
                    + "' | where status >= 500 | "
                    + AGG
                    + " | fields ts, svc, total, max_status"));
    assertFalse("raw side is not empty", want.isEmpty());
    assertEquals(want, got);
  }

  /**
   * Data from 55 minutes back to 90 minutes ahead, so windows keep finding rows: per minute and
   * service, 1 to 3 docs with status 500 or 200.
   */
  void seedRaw() throws IOException {
    Request mapping = new Request("PUT", "/" + RAW);
    mapping.setJsonEntity(
        "{\"mappings\":{\"properties\":{\"@timestamp\":{\"type\":\"date\"},"
            + "\"svc\":{\"type\":\"keyword\"},\"status\":{\"type\":\"integer\"}}}}");
    client().performRequest(mapping);
    StringBuilder bulk = new StringBuilder();
    Instant now = floorMinute(Instant.now());
    String[] svcs = {"a", "b", "c"};
    for (int m = 55; m >= -90; m--) {
      for (int j = 0; j < svcs.length; j++) {
        int n = (m + j) % 3 + 1;
        for (int k = 0; k < n; k++) {
          int status = (m + j + k) % 4 == 0 ? 200 : 500 + (k % 2);
          bulk.append("{\"index\":{}}\n")
              .append(
                  new JSONObject()
                      .put(
                          "@timestamp",
                          now.minus(m, ChronoUnit.MINUTES).plusSeconds(10 + k * 5L).toString())
                      .put("svc", svcs[j])
                      .put("status", status))
              .append('\n');
        }
      }
    }
    Request b = new Request("POST", "/" + RAW + "/_bulk");
    b.addParameter("refresh", "true");
    b.setJsonEntity(bulk.toString());
    Response r = client().performRequest(b);
    assertFalse(new JSONObject(TestUtils.getResponseBody(r, true)).getBoolean("errors"));
  }
}
