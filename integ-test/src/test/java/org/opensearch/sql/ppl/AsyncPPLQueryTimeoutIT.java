/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestUtils.getResponseBody;
import static org.opensearch.sql.legacy.TestUtils.isIndexExist;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.awaitPoolsIdle;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.localNodeId;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.pollUntilTerminal;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.postPpl;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.submitForId;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.ResponseException;

/**
 * A query whose {@code plugins.ppl.query.timeout} expires cancels the search it is waiting on, both
 * when it runs synchronously and when it runs asynchronously, after its submit task is gone. The
 * sync case shares the async case's fixture, so both run in {@code asyncIntegTest}. The query is
 * one long search, a scripted aggregation over the whole index, so the search is still running when
 * the deadline expires. A cancelled shard query counts in {@code query_failed} and one that runs to
 * the end in {@code query_total}, which tells the two apart without a timing window.
 */
public class AsyncPPLQueryTimeoutIT extends PPLIntegTestCase {

  private static final String INDEX = "async_ppl_query_timeout_fixture";
  private static final String QUERY_TIMEOUT = "plugins.ppl.query.timeout";

  /** Above planning time and a small part of the search, so it expires early in the search. */
  private static final String DEADLINE = "3s";

  /** About 13 seconds of search on a laptop, measured with {@code query_time_in_millis}. */
  private static final String LONG_SEARCH = longSearch(16, 32);

  @Override
  protected void init() throws Exception {
    super.init();
    enableCalcite();
    enabledOnlyWhenPushdownIsEnabled();
    if (!isIndexExist(client(), INDEX)) {
      AsyncPPLTestHelpers.createIndex(client(), INDEX, 200_000);
      // A cached aggregation answers without searching.
      Request settings = new Request("PUT", "/" + INDEX + "/_settings");
      settings.setJsonEntity("{\"index.requests.cache.enable\":false}");
      client().performRequest(settings);
      // One segment, so the search runs on one thread and checks for cancellation at known docs.
      client().performRequest(new Request("POST", "/" + INDEX + "/_forcemerge?max_num_segments=1"));
      client().performRequest(new Request("POST", "/" + INDEX + "/_refresh"));
    }
  }

  @After
  public void waitForTheSearchToEnd() throws Exception {
    setTimeout(null);
    // A search still running would count in the next test's stats.
    assertBusy(
        () -> Assert.assertEquals(0, searchStats().getLong("query_current")), 2, TimeUnit.MINUTES);
    awaitPoolsIdle(client(), localNodeId(client()));
  }

  @Test
  public void syncTimeoutCancelsTheSearch() throws Exception {
    setTimeout(DEADLINE);
    JSONObject before = searchStats();

    ResponseException e =
        Assert.assertThrows(
            ResponseException.class,
            () -> postPpl(client(), new JSONObject().put("query", LONG_SEARCH)));

    Assert.assertEquals(408, e.getResponse().getStatusLine().getStatusCode());
    assertTimeoutError(
        new JSONObject(getResponseBody(e.getResponse(), true)).getJSONObject("error"));
    assertSearchCancelled(before);
  }

  /** The submit answers right away, so the task manager no longer tracks the query's task. */
  @Test
  public void asyncTimeoutCancelsTheSearch() throws Exception {
    setTimeout(DEADLINE);
    JSONObject before = searchStats();

    String id = submitForId(client(), new JSONObject().put("query", LONG_SEARCH));
    JSONObject terminal = pollUntilTerminal(client(), id, 60_000);

    Assert.assertEquals("FAILED", terminal.getString("status"));
    assertTimeoutError(terminal.getJSONObject("error"));
    assertSearchCancelled(before);
  }

  /** The deadline expired during execution, so the search was still running then. */
  private static void assertTimeoutError(JSONObject error) {
    Assert.assertEquals("QueryTimeoutException", error.getString("type"));
    String reason = error.getString("reason");
    Assert.assertTrue(reason, reason.contains("Query execution timed out after " + DEADLINE));
  }

  /** Waits for the shard query to end, then checks it was cancelled instead of run to the end. */
  private void assertSearchCancelled(JSONObject before) throws Exception {
    assertBusy(
        () -> Assert.assertEquals(0, searchStats().getLong("query_current")), 60, TimeUnit.SECONDS);
    JSONObject after = searchStats();
    Assert.assertEquals(
        "the search ran to the end: " + after,
        before.getLong("query_total"),
        after.getLong("query_total"));
    Assert.assertEquals(
        "the search was not cancelled: " + after,
        before.getLong("query_failed") + 1,
        after.getLong("query_failed"));
  }

  private JSONObject searchStats() throws IOException {
    Request request = new Request("GET", "/" + INDEX + "/_stats/search");
    JSONObject body = new JSONObject(getResponseBody(client().performRequest(request), true));
    return body.getJSONObject("indices")
        .getJSONObject(INDEX)
        .getJSONObject("total")
        .getJSONObject("search");
  }

  private void setTimeout(String value) throws IOException {
    Request request = new Request("PUT", "/_cluster/settings");
    request.setJsonEntity(
        new JSONObject()
            .put(
                "transient",
                new JSONObject().put(QUERY_TIMEOUT, value == null ? JSONObject.NULL : value))
            .toString());
    client().performRequest(request);
  }

  /**
   * One search. A metric aggregation without a group-by pushes down as top-level scripted
   * aggregations of size 0, which open no point in time and page nothing. Each script hashes its
   * value {@code depth} times per document. The chains start from different values so they are not
   * merged. They are few, because past about 20 scripts the planner aggregates in memory instead,
   * and short, because {@code script.max_size_in_bytes} caps each script.
   */
  private static String longSearch(int chains, int depth) {
    StringBuilder evals = new StringBuilder();
    StringBuilder stats = new StringBuilder();
    for (int c = 0; c < chains; c++) {
      String hash = "cast(n + " + c + " as string)";
      for (int d = 0; d < depth; d++) {
        hash = "sha1(" + hash + ")";
      }
      String separator = c == 0 ? "" : ", ";
      evals.append(separator).append("h").append(c).append(" = length(").append(hash).append(")");
      stats.append(separator).append("max(h").append(c).append(") as m").append(c);
    }
    return "source=" + INDEX + " | eval " + evals + " | stats " + stats;
  }
}
