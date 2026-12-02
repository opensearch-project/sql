/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.legacy.TestUtils;

/** End-to-end tests of PPL summaries: results, catch-up, failure and rerun basics. */
public class PPLSummariesIT extends PPLSummariesTestCase {

  // ---- tests -----------------------------------------------------------------------------

  /** Target rows equal raw {@code stats} for the first 12 windows, group by group. */
  @Test
  public void targetRowsEqualRawStatsForTwelveWindows() throws Exception {
    Instant start = floorMinute(Instant.now().minus(30, ChronoUnit.MINUTES));
    String id = create("it_equal", start);

    JSONObject st = awaitCheckpointAtLeast(id, start.plus(12, ChronoUnit.MINUTES));

    Instant wm = Instant.parse(st.getString("checkpoint"));
    assertTrue(wm.compareTo(start.plus(12, ChronoUnit.MINUTES)) >= 0);
    assertTargetEqualsRaw("it_equal_target", start, wm);
    assertTrue("at least 12 windows were written", windowsInTarget("it_equal_target") >= 12);
  }

  /** Catch-up with start_time 30 minutes back and W=1m is capped at 12 windows per tick. */
  @Test
  public void catchUpCapsAtTwelveWindowsPerTick() throws Exception {
    Instant start = floorMinute(Instant.now().minus(30, ChronoUnit.MINUTES));
    String id = create("it_catchup", start);

    JSONObject first = awaitCheckpointAtLeast(id, start.plus(1, ChronoUnit.MINUTES));
    // The run may still be on its last windows: wait until it is over, then the checkpoint is final
    // for this tick (the next tick is a minute away).
    first = awaitRunOver(id);

    assertEquals(
        "first tick stops at 12 windows",
        start.plus(12, ChronoUnit.MINUTES),
        Instant.parse(first.getString("checkpoint")));
    assertEquals(12, first.getJSONObject("last_run").getInt("windows_completed"));
    assertTrue("still behind", first.getInt("windows_behind") > 0);

    JSONObject second = awaitCheckpointAtLeast(id, start.plus(13, ChronoUnit.MINUTES));
    second = awaitRunOver(id);
    assertEquals(
        "second tick adds another 12",
        start.plus(24, ChronoUnit.MINUTES),
        Instant.parse(second.getString("checkpoint")));
  }

  /** A write-blocked target fails loudly, keeps the checkpoint, and recovers when unblocked. */
  @Test
  public void writeBlockedTargetReportsLastErrorAndRecovers() throws Exception {
    Instant start = floorMinute(Instant.now().minus(6, ChronoUnit.MINUTES));
    String id = create("it_blocked", start);
    String target = "it_blocked_target";

    JSONObject before = awaitRunOver(id, true);
    Instant ran = Instant.parse(before.getString("checkpoint"));

    setWriteBlock(target, true);
    // A tick can complete one more window around the block, so read the checkpoint to hold at the
    // first failure, then check it survives the next failed tick.
    JSONObject failed = awaitStatus(id, s -> !s.isNull("last_error"));
    Instant held = Instant.parse(failed.getString("checkpoint"));
    assertFalse("checkpoint never moves back", held.isBefore(ran));
    assertNotNull(failed.getJSONObject("last_error").getString("type"));
    int failures = failed.getInt("consecutive_failures");
    assertTrue(failures >= 1);

    JSONObject again = awaitStatus(id, s -> s.getInt("consecutive_failures") > failures);
    assertEquals(
        "checkpoint unchanged by a failed window",
        held,
        Instant.parse(again.getString("checkpoint")));
    assertEquals("running", again.getString("state"));

    setWriteBlock(target, false);
    JSONObject healed =
        awaitStatus(
            id,
            s ->
                s.isNull("last_error")
                    && !s.isNull("checkpoint")
                    && Instant.parse(s.getString("checkpoint")).isAfter(held));

    assertEquals(0, healed.getInt("consecutive_failures"));
    assertTargetEqualsRaw(target, start, Instant.parse(healed.getString("checkpoint")));
  }

  /** Running a window again (checkpoint reset) rewrites the same ids: _count is unchanged. */
  @Test
  public void rerunOfTheSameWindowLeavesCountUnchanged() throws Exception {
    Instant start = floorMinute(Instant.now().minus(8, ChronoUnit.MINUTES));
    String id = create("it_rerun", start);
    String target = "it_rerun_target";

    JSONObject s1 = awaitCheckpointAtLeast(id, start.plus(3, ChronoUnit.MINUTES));
    s1 = awaitRunOver(id);
    Instant wm = Instant.parse(s1.getString("checkpoint"));
    long countBefore = countBefore(target, wm);
    assertTrue(countBefore > 0);

    // Rewind progress by hand, as an operator or a lost lock would: the state index is writable
    // here because the plain IT cluster has no security plugin.
    Request rewind =
        new Request("POST", "/.plugins-ppl-summaries-state/_update/" + id + "?refresh=true");
    rewind.setJsonEntity("{\"doc\": {\"checkpoint\": " + start.toEpochMilli() + "}}");
    client().performRequest(rewind);

    JSONObject s2 =
        awaitStatus(
            id,
            s ->
                !s.isNull("checkpoint")
                    && Instant.parse(s.getString("checkpoint")).compareTo(wm) >= 0
                    && s.getJSONObject("last_run") != null);
    awaitRunOver(id);

    assertEquals(
        "same ids rewritten, nothing added below the old checkpoint",
        countBefore,
        countBefore(target, wm));
    assertTargetEqualsRaw(target, start, wm);
  }

  /**
   * G8: if the lock expires mid-window, a second run writes the same window while the first still
   * does. Both write ids derived from the group values, so _count does not change. This runs the
   * window's collect twice, at the same time as the runner owns the target.
   *
   * <p>shortcut: the lock is not forced to expire; the property under test is the write's
   * idempotence. Forcing it needs a lock_duration shorter than a window's run time.
   */
  @Test
  public void aSecondRunOfAWindowWritesTheSameIds() throws Exception {
    Instant start = floorMinute(Instant.now().minus(8, ChronoUnit.MINUTES));
    String id = create("it_lock", start);
    String target = "it_lock_target";
    JSONObject s = awaitCheckpointAtLeast(id, start.plus(2, ChronoUnit.MINUTES));
    s = awaitRunOver(id);
    Instant wm = Instant.parse(s.getString("checkpoint"));
    long before = countBefore(target, wm);

    Instant w0 = start;
    Instant w1 = start.plus(1, ChronoUnit.MINUTES);
    String ppl =
        String.format(
            Locale.ROOT,
            "source=%s | where @timestamp >= '%s' and @timestamp < '%s' | where status >= 500 | %s"
                + " | collect index=%s id=ts,svc",
            RAW,
            ppl(w0),
            ppl(w1),
            AGG,
            target);
    executeQuery(ppl);
    executeQuery(ppl);

    assertEquals(before, countBefore(target, wm));
    assertTargetEqualsRaw(target, start, wm);
  }

  @Test
  public void deleteKeepsTheTargetAndItsRows() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    String id = create("it_delete", start);
    String target = "it_delete_target";
    JSONObject s = awaitCheckpointAtLeast(id, start.plus(1, ChronoUnit.MINUTES));
    s = awaitRunOver(id);
    long before = count(target);
    assertTrue(before > 0);

    Response r = client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
    assertEquals(200, r.getStatusLine().getStatusCode());

    assertEquals(before, count(target));
    assertEquals(404, statusOf(new Request("GET", "/_plugins/_ppl/_summaries/" + id)));
    JSONObject meta =
        new JSONObject(
            TestUtils.getResponseBody(
                client().performRequest(new Request("GET", "/" + target + "/_mapping")), true));
    assertEquals(
        id,
        meta.getJSONObject(target)
            .getJSONObject("mappings")
            .getJSONObject("_meta")
            .getString("ppl_summary_id"));
  }

  /**
   * R1: with the security plugin installed but {@code plugins.security.disabled: true}, summaries
   * work as without it. Skipped unless the security plugin is installed; run it with {@code
   * integTestRemote} against a node started with the plugin and that setting (an enabled secured
   * cluster refuses this client).
   */
  @Test
  public void createWorksWithTheSecurityPluginInstalledButDisabled() throws Exception {
    org.opensearch.sql.util.ClusterPlugins.requirePluginOrAssume(
        client(),
        org.opensearch.sql.util.ClusterPlugins.SECURITY_PLUGIN,
        "needs a node with the security plugin installed and plugins.security.disabled=true");
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    String id = create("it_secdisabled", start);

    JSONObject st = awaitCheckpointAtLeast(id, start.plus(2, ChronoUnit.MINUTES));
    assertTrue("no error: " + st, st.isNull("last_error"));
    assertTargetEqualsRaw(
        "it_secdisabled_target", start, Instant.parse(st.getString("checkpoint")));
  }

  /** R2: an alias over another summary's target is refused; the owner stamp stays. */
  @Test
  public void aliasOverOwnedIndexIsTargetConflict() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    create("it_alias_a", start);
    addAlias("it_alias_a_target", "it_alias_name");

    String id = "it_alias_b";
    created.add(id);
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(body("it_alias_name", start));
    ResponseException e = expectFailure(req);

    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertEquals("summary_target_conflict", errorType(e));
    assertEquals("it_alias_a", metaSummaryId("it_alias_a_target"));
    assertEquals(404, statusOf(new Request("GET", "/_plugins/_ppl/_summaries/" + id)));
  }

  /** A dotted target with a one-letter first segment: PPL must not read it as qualifier a. */
  @Test
  public void dottedTargetWritesItsFirstWindow() throws Exception {
    Instant start = floorMinute(Instant.now().minus(4, ChronoUnit.MINUTES));
    String id = "it_dotted";
    String target = "a.b";
    created.add(id);
    targets.add(target);
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(body(target, start));
    assertEquals(201, client().performRequest(req).getStatusLine().getStatusCode());

    JSONObject st = awaitCheckpointAtLeast(id, start.plus(1, ChronoUnit.MINUTES));
    assertTrue("no error: " + st, st.isNull("last_error"));
    assertTargetEqualsRaw(target, start, Instant.parse(st.getString("checkpoint")));
  }

  /** Five summaries of one window size tick together; every one advances, none is skipped. */
  @Test
  public void manySummariesSharingAWindowAllAdvance() throws Exception {
    Instant start = floorMinute(Instant.now().minus(3, ChronoUnit.MINUTES));
    List<String> ids = new java.util.ArrayList<>();
    for (int i = 0; i < 5; i++) ids.add(create("it_many" + i, start));
    for (String id : ids) {
      JSONObject st = awaitCheckpointAtLeast(id, start.plus(2, ChronoUnit.MINUTES));
      assertEquals(id + ": " + st, 0, st.getInt("skipped_ticks"));
    }
  }

  /** R3: an alias over two indices has no write index; it is refused at create, not per window. */
  @Test
  public void multiIndexAliasTargetIsRefusedAtCreate() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    for (String index : List.of("it_multi_x", "it_multi_y")) {
      targets.add(index);
      client().performRequest(new Request("PUT", "/" + index));
      addAlias(index, "it_multi_alias");
    }

    String id = "it_multi";
    created.add(id);
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(body("it_multi_alias", start));
    ResponseException e = expectFailure(req);

    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertEquals("summary_target_conflict", errorType(e));
    assertEquals(404, statusOf(new Request("GET", "/_plugins/_ppl/_summaries/" + id)));
  }

  /**
   * R5/R6: a re-create with the same query resumes and reports where; a changed query is refused.
   * The target still equals raw stats (no rows from two queries in one window).
   */
  @Test
  public void reCreateKeepsTargetSumEqualToRawStats() throws Exception {
    Instant start = floorMinute(Instant.now().minus(8, ChronoUnit.MINUTES));
    String id = create("it_recreate", start);
    String target = "it_recreate_target";
    awaitCheckpointAtLeast(id, start.plus(3, ChronoUnit.MINUTES));
    JSONObject before = awaitRunOver(id);
    Instant checkpoint = Instant.parse(before.getString("checkpoint"));
    client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
    // collect does not refresh; without this, rows written in the last second are not yet
    // searchable, and the re-create resumes earlier than the newest window (safe, but not tested
    // here).
    client().performRequest(new Request("POST", "/" + target + "/_refresh"));

    Request changed = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    changed.setJsonEntity(
        new JSONObject(body(target, start))
            .put(
                "query",
                "source="
                    + RAW
                    + " | where status >= 500 | stats count() as total by span(@timestamp, 1m) as"
                    + " ts")
            .toString());
    ResponseException refused = expectFailure(changed);
    assertEquals(400, refused.getResponse().getStatusLine().getStatusCode());
    assertEquals("summary_target_conflict", errorType(refused));

    Request again = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    again.setJsonEntity(body(target, start));
    JSONObject out =
        new JSONObject(TestUtils.getResponseBody(client().performRequest(again), true));
    assertFalse("no resume point: " + out, out.isNull("resumed_at"));
    Instant resumed = Instant.parse(out.getString("resumed_at"));
    assertFalse("resumes inside what was already written", resumed.isAfter(checkpoint));

    JSONObject after = awaitCheckpointAtLeast(id, checkpoint.plus(1, ChronoUnit.MINUTES));
    after = awaitRunOver(id);
    assertTargetEqualsRaw(target, start, Instant.parse(after.getString("checkpoint")));
  }

  /** A re-create on the summary's own target after the target was closed is a conflict. */
  @Test
  public void reCreateOnOwnClosedTargetIsTargetConflict() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    String id = create("it_closedown", start);
    String target = "it_closedown_target";
    client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
    client().performRequest(new Request("POST", "/" + target + "/_close"));
    try {
      Request again = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
      again.setJsonEntity(body(target, start));
      ResponseException e = expectFailure(again);
      assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
      assertEquals("summary_target_conflict", errorType(e));
    } finally {
      client().performRequest(new Request("POST", "/" + target + "/_open"));
    }
  }

  /** R10: errors a user can cause use the documented summary_* types. */
  @Test
  public void missingSourceAndClosedTargetUseDocumentedTypes() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    created.add("it_errors");
    Request missing = new Request("PUT", "/_plugins/_ppl/_summaries/it_errors");
    missing.setJsonEntity(
        new JSONObject(body("it_errors_target", start))
            .put("query", QUERY.replace(RAW, "it_no_such_source"))
            .toString());
    ResponseException e = expectFailure(missing);
    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertEquals("summary_invalid_query", errorType(e));

    targets.add("it_closed");
    client().performRequest(new Request("PUT", "/it_closed"));
    client().performRequest(new Request("POST", "/it_closed/_close"));
    Request closed = new Request("PUT", "/_plugins/_ppl/_summaries/it_errors");
    closed.setJsonEntity(body("it_closed", start));
    e = expectFailure(closed);
    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertEquals("summary_target_conflict", errorType(e));

    Request badFlag = new Request("PUT", "/_plugins/_ppl/_summaries/it_errors");
    badFlag.addParameter("dry_run", "abc");
    badFlag.setJsonEntity(body("it_errors_target", start));
    e = expectFailure(badFlag);
    assertEquals("summary_invalid_request", errorType(e));

    Request array = new Request("PUT", "/_plugins/_ppl/_summaries/it_errors");
    array.setJsonEntity("[1]");
    e = expectFailure(array);
    assertEquals("summary_invalid_request", errorType(e));
  }

  @Test
  public void dryRunWritesNothing() throws Exception {
    Instant start = floorMinute(Instant.now().minus(5, ChronoUnit.MINUTES));
    String id = "it_dry";
    targets.add(id + "_target");
    created.add(id);

    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.addParameter("dry_run", "true");
    req.setJsonEntity(body(id + "_target", start));
    JSONObject out = new JSONObject(TestUtils.getResponseBody(client().performRequest(req), true));

    assertTrue(out.getBoolean("valid"));
    assertFalse(out.getBoolean("target_exists"));
    assertFalse("no target", exists(id + "_target"));
    assertEquals(404, statusOf(new Request("GET", "/_plugins/_ppl/_summaries/" + id)));
    // the job index is only created by the first real create; a dry run must not create it
    Request jobs = new Request("GET", "/.plugins-ppl-summaries/_search?q=_id:" + id);
    if (statusOf(jobs) == 200) {
      assertEquals(
          0,
          new JSONObject(TestUtils.getResponseBody(client().performRequest(jobs), true))
              .getJSONObject("hits")
              .getJSONObject("total")
              .getInt("value"));
    }
  }

  /**
   * B4: collect is not capped by plugins.query.size_limit or buckets, so a window with more groups
   * than either is written in full and is not failed as truncated.
   */
  @Test
  public void windowAboveSizeLimitIsWrittenInFull() throws Exception {
    Instant start = floorMinute(Instant.now().minus(8, ChronoUnit.MINUTES));
    String id;
    clusterSettings("{\"transient\":{\"plugins.query.size_limit\":2,\"plugins.query.buckets\":2}}");
    try {
      id = create("it_wide", start); // 3 services per window, above both limits
      awaitCheckpointAtLeast(id, start.plus(3, ChronoUnit.MINUTES));
      awaitRunOver(id);
    } finally {
      clusterSettings(
          "{\"transient\":{\"plugins.query.size_limit\":null,\"plugins.query.buckets\":null}}");
    }
    JSONObject st = status(id);

    assertTrue("no error: " + st, st.isNull("last_error"));
    assertEquals(0, st.getInt("consecutive_failures"));
    assertTargetEqualsRaw("it_wide_target", start, Instant.parse(st.getString("checkpoint")));
  }

  /** B1: a span without an alias is a valid summary; its id column is quoted, not a parse error. */
  @Test
  public void unaliasedSpanSummaryRunsAndEqualsRaw() throws Exception {
    Instant start = floorMinute(Instant.now().minus(6, ChronoUnit.MINUTES));
    String id = "it_noalias";
    created.add(id);
    targets.add(id + "_target");
    Request req = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    req.setJsonEntity(
        new JSONObject()
            .put(
                "query", "source=" + RAW + " | stats count() as total by span(@timestamp, 1m), svc")
            .put("target", id + "_target")
            .put("start_time", start.toString())
            .put("delay", "1m")
            .toString());
    assertEquals(201, client().performRequest(req).getStatusLine().getStatusCode());

    awaitCheckpointAtLeast(id, start.plus(3, ChronoUnit.MINUTES));
    JSONObject st = awaitRunOver(id);

    assertTrue("no error: " + st, st.isNull("last_error"));
    Instant wm = Instant.parse(st.getString("checkpoint"));
    client().performRequest(new Request("POST", "/" + id + "_target/_refresh"));
    Request c = new Request("POST", "/" + id + "_target/_count");
    c.setJsonEntity("{\"query\":{\"range\":{\"span(@timestamp,1m)\":{\"lt\":\"" + wm + "\"}}}}");
    long got =
        new JSONObject(TestUtils.getResponseBody(client().performRequest(c), true))
            .getLong("count");
    long want =
        executeQuery(
                "source="
                    + RAW
                    + " | where @timestamp >= '"
                    + ppl(start)
                    + "' and @timestamp < '"
                    + ppl(wm)
                    + "' | stats count() as n by span(@timestamp, 1m), svc | stats count() as"
                    + " groups")
            .getJSONArray("datarows")
            .getJSONArray(0)
            .getLong(0);
    assertTrue(want > 0);
    assertEquals(want, got);
  }

  void addAlias(String index, String alias) throws IOException {
    Request r = new Request("POST", "/_aliases");
    r.setJsonEntity(
        new JSONObject()
            .put(
                "actions",
                new JSONArray()
                    .put(
                        new JSONObject()
                            .put("add", new JSONObject().put("index", index).put("alias", alias))))
            .toString());
    client().performRequest(r);
  }

  ResponseException expectFailure(Request req) throws IOException {
    try {
      client().performRequest(req);
    } catch (ResponseException e) {
      return e;
    }
    throw new AssertionError("expected the request to fail: " + req.getEndpoint());
  }

  static String errorType(ResponseException e) throws IOException {
    return new JSONObject(TestUtils.getResponseBody(e.getResponse(), true))
        .getJSONObject("error")
        .getString("type");
  }

  String metaSummaryId(String index) throws IOException {
    JSONObject m =
        new JSONObject(
            TestUtils.getResponseBody(
                client().performRequest(new Request("GET", "/" + index + "/_mapping")), true));
    return m.getJSONObject(index)
        .getJSONObject("mappings")
        .getJSONObject("_meta")
        .getString("ppl_summary_id");
  }
}
