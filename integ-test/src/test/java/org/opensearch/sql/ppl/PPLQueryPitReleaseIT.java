/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestUtils.getResponseBody;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.postPpl;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;

/** A PPL query that fails leaves no point in time (PIT) open behind it. */
public class PPLQueryPitReleaseIT extends PPLIntegTestCase {

  private static final String QUERY_TIMEOUT = "plugins.ppl.query.timeout";
  private static final String MEMORY_LIMIT = "plugins.query.memory_limit";

  private static final String INDEX = "ppl_query_pit_release_fixture";

  /** Pages through the index under a PIT, so it outlasts the timeout below. */
  private static final String SLOW_QUERY =
      "source=" + INDEX + " | streamstats count() as c | stats max(c) as total";

  /** Asks for more rows than one search returns, so it reads under a PIT. */
  private static final String SCAN_QUERY = "source=" + INDEX + " | head 100000 | fields n";

  @Override
  protected void init() throws Exception {
    super.init();
    // The analytics engine reads no PIT.
    Assume.assumeFalse(isAnalyticsParquetIndicesEnabled());
    enableCalcite();
    AsyncPPLTestHelpers.createIndex(client(), INDEX, 100_000);
    // One hit a search, so the slow query needs 100,000 searches and outlasts its timeout on a
    // fast host too.
    Request pageSize = new Request("PUT", "/" + INDEX + "/_settings");
    pageSize.setJsonEntity("{\"index.max_result_window\":1}");
    client().performRequest(pageSize);
  }

  @After
  public void cleanUp() throws Exception {
    setTransient(QUERY_TIMEOUT, null);
    setTransient(MEMORY_LIMIT, null);
  }

  /** The timeout interrupts the query, which must still delete the PIT it read under. */
  @Test
  public void aTimedOutQueryLeavesNoPit() throws Exception {
    setTransient(QUERY_TIMEOUT, "2s");
    long released = releasedPitsWithNoneOpen();

    ResponseException e = Assert.assertThrows(ResponseException.class, () -> run(SLOW_QUERY));

    Assert.assertEquals(408, e.getResponse().getStatusLine().getStatusCode());
    // A timeout while planning would come before any PIT is open.
    String body = getResponseBody(e.getResponse(), true);
    Assert.assertFalse(body, body.contains("Query planning interrupted"));
    assertPits(released + 1);
  }

  /** A scan that lacks the memory to start is refused before it opens a PIT. */
  @Test
  public void aQueryRefusedForMemoryOpensNoPit() throws Exception {
    setTransient(MEMORY_LIMIT, "1%");
    // The memory monitor reads the heap use left by the last old generation collection. A new node
    // may not have had one yet, and then the scan starts and the query is refused later instead.
    assertBusy(this::assertRefusedAtStart, 60, TimeUnit.SECONDS);
    long released = releasedPitsWithNoneOpen();

    assertRefusedAtStart();

    assertPits(released);
  }

  private void assertRefusedAtStart() throws IOException {
    ResponseException e = Assert.assertThrows(ResponseException.class, () -> run(SCAN_QUERY));
    String body = getResponseBody(e.getResponse(), true);
    Assert.assertTrue(body, body.contains("Insufficient resources to start query"));
  }

  private void run(String query) throws IOException {
    postPpl(client(), new JSONObject().put("query", query));
  }

  /** The index's search stats: PITs open now, and PITs opened and then released so far. */
  private JSONObject searchStats() throws IOException {
    Response response = client().performRequest(new Request("GET", "/" + INDEX + "/_stats/search"));
    return new JSONObject(getResponseBody(response, true))
        .getJSONObject("_all")
        .getJSONObject("total")
        .getJSONObject("search");
  }

  /** Deletes the PITs other queries left, and returns how many the index has released so far. */
  private long releasedPitsWithNoneOpen() throws Exception {
    client().performRequest(new Request("DELETE", "/_search/point_in_time/_all"));
    assertBusy(() -> Assert.assertEquals(0, searchStats().getLong("point_in_time_current")));
    return searchStats().getLong("point_in_time_total");
  }

  /** No PIT is open on the index, and it has released {@code released} PITs so far. */
  private void assertPits(long released) throws Exception {
    assertBusy(
        () -> {
          JSONObject stats = searchStats();
          Assert.assertEquals("PITs open: " + stats, 0, stats.getLong("point_in_time_current"));
          Assert.assertEquals(
              "PITs released: " + stats, released, stats.getLong("point_in_time_total"));
        },
        30,
        TimeUnit.SECONDS);
  }

  private void setTransient(String key, Object value) throws IOException {
    Request request = new Request("PUT", "/_cluster/settings");
    request.setJsonEntity(
        new JSONObject()
            .put("transient", new JSONObject().put(key, value == null ? JSONObject.NULL : value))
            .toString());
    client().performRequest(request);
  }
}
