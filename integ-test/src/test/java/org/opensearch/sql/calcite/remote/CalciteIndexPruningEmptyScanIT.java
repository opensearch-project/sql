/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.util.Capability.TIME_BOUNDS_PRUNING;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifyNumOfRows;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;
import static org.opensearch.sql.util.TestUtils.createIndexByRestClient;
import static org.opensearch.sql.util.TestUtils.isIndexExist;
import static org.opensearch.sql.util.TestUtils.performRequest;

import java.io.IOException;
import java.util.Iterator;
import java.util.Locale;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.ppl.PPLIntegTestCase;
import org.opensearch.sql.util.RequiresCapability;

/**
 * A scan whose filter no index can match reads nothing and opens no PIT, on whatever field the
 * filter is. Observed through the rows and the cluster's PIT counter.
 */
@RequiresCapability(TIME_BOUNDS_PRUNING)
public class CalciteIndexPruningEmptyScanIT extends PPLIntegTestCase {

  private static final String OLD_INDEX = "empty_scan_000001";
  private static final String NEW_INDEX = "empty_scan_000002";
  private static final String PATTERN = "empty_scan_*";

  /** Not one of the names pruning used to require. */
  private static final String TIME_FIELD = "event_time";

  private static final String NO_DATA_FROM = "2025-01-01 00:00:00.000";
  private static final String NO_DATA_TO = "2025-01-01 23:59:59.999";
  private static final String NEW_FROM = "2026-09-10 00:00:00.000";
  private static final String NEW_TO = "2026-09-10 23:59:59.999";

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
    seed(OLD_INDEX, "2026-06-01T10:00:00Z", ",\"legacy_only\":{\"type\":\"keyword\"}", "old");
    seed(NEW_INDEX, "2026-09-10T10:00:00Z", "", null);
    setPruning(true);
  }

  @After
  public void resetPruning() throws IOException {
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.QUERY_PRUNING_ENABLED.getKeyValue(), null));
  }

  @Test
  public void shouldReturnNoRowsAndOpenNoPitWhenNoIndexMatches() throws IOException {
    long before = pitTotal();
    JSONObject result = executeQuery(window(NO_DATA_FROM, NO_DATA_TO) + " | fields status");

    verifyNumOfRows(result, 0);
    verifySchema(result, schema("status", "string"));
    assertEquals("no PIT may be opened", before, pitTotal());
  }

  /** Control: the same query with pruning off takes the PIT path, so the test above is real. */
  @Test
  public void shouldOpenAPitForTheSameQueryWhenPruningIsOff() throws IOException {
    setPruning(false);
    long before = pitTotal();

    verifyNumOfRows(executeQuery(window(NO_DATA_FROM, NO_DATA_TO) + " | fields status"), 0);
    assertTrue("pruning off must open a PIT", pitTotal() > before);
  }

  /** The scan is empty, not the result: an aggregation above it still answers. */
  @Test
  public void shouldStillAggregateOverAnEmptyScan() throws IOException {
    long before = pitTotal();
    JSONObject result =
        executeQuery(
            window(NO_DATA_FROM, NO_DATA_TO) + " | head 100000 | stats count() as c, max(n) as m");

    verifyDataRows(result, rows(0, null));
    assertEquals(before, pitTotal());
  }

  @Test
  public void shouldReturnNoRowsWithRequestBoundsThatMatchNoIndex() throws IOException {
    long before = pitTotal();
    JSONObject result =
        executeWithBounds(
            window(NO_DATA_FROM, NO_DATA_TO) + " | fields legacy_only, status",
            NO_DATA_FROM,
            NO_DATA_TO);

    // Not a 4xx, and the schema still covers every index.
    verifyNumOfRows(result, 0);
    verifySchema(result, schema("legacy_only", "string"), schema("status", "string"));
    assertEquals(before, pitTotal());
  }

  @Test
  public void shouldStillReturnTheMatchingRows() throws IOException {
    verifyDataRows(executeQuery(window(NEW_FROM, NEW_TO) + " | fields status"), rows("new"));
    verifyDataRows(
        executeWithBounds(window(NEW_FROM, NEW_TO) + " | fields status", NEW_FROM, NEW_TO),
        rows("new"));
  }

  /** Any filter prunes: a term on a field only one index maps. */
  @Test
  public void shouldPruneOnAFilterWithNoTimeRange() throws IOException {
    verifyDataRows(
        executeQuery("source=" + PATTERN + " | where legacy_only = 'old' | fields status"),
        rows("old"));

    long before = pitTotal();
    verifyNumOfRows(
        executeQuery("source=" + PATTERN + " | where legacy_only = 'absent' | fields status"), 0);
    assertTrue(
        "no can-match rewrite proves a term absent, so this still searches", pitTotal() > before);
  }

  private static String window(String from, String to) {
    return String.format(
        Locale.ROOT,
        "source=%s | where `%s` >= '%s' AND `%s` <= '%s'",
        PATTERN,
        TIME_FIELD,
        from,
        TIME_FIELD,
        to);
  }

  private void seed(String index, String instant, String extraMapping, String legacyValue)
      throws IOException {
    if (isIndexExist(client(), index)) {
      return;
    }
    createIndexByRestClient(
        client(),
        index,
        // A window below the default query size, so a scan pages with a PIT as a large one does.
        "{\"settings\":{\"index.max_result_window\":5},\"mappings\":{\"properties\":{\""
            + TIME_FIELD
            + "\":{\"type\":\"date\"},\"status\":{\"type\":\"keyword\"},\"n\":{\"type\":\"integer\"}"
            + extraMapping
            + "}}}");
    String doc =
        "{\""
            + TIME_FIELD
            + "\":\""
            + instant
            + "\",\"n\":1,\"status\":\""
            + (legacyValue == null ? "new" : "old")
            + "\""
            + (legacyValue == null ? "" : ",\"legacy_only\":\"" + legacyValue + "\"")
            + "}";
    Request bulk = new Request("POST", "/" + index + "/_bulk?refresh=true");
    bulk.setJsonEntity("{\"index\":{}}\n" + doc + "\n");
    performRequest(client(), bulk);
  }

  /**
   * PIT shard contexts ever opened, summed over every node. The total only counts a context once it
   * is freed, which can be after the response returns, so the open ones are added.
   */
  private long pitTotal() throws IOException {
    Response response =
        client()
            .performRequest(
                new Request(
                    "GET",
                    "/_nodes/stats/indices/search"
                        + "?filter_path=nodes.*.indices.search.point_in_time_*"));
    JSONObject nodes =
        new JSONObject(org.opensearch.sql.legacy.TestUtils.getResponseBody(response, true))
            .getJSONObject("nodes");
    long total = 0;
    for (Iterator<String> it = nodes.keys(); it.hasNext(); ) {
      JSONObject search =
          nodes.getJSONObject(it.next()).getJSONObject("indices").getJSONObject("search");
      total += search.getLong("point_in_time_total") + search.getLong("point_in_time_current");
    }
    return total;
  }

  private JSONObject executeWithBounds(String query, String from, String to) throws IOException {
    Request request = new Request("POST", "/_plugins/_ppl");
    request.setJsonEntity(
        String.format(
            Locale.ROOT,
            "{ \"query\": \"%s\", \"time_field\": \"%s\", \"start_time\": \"%s\","
                + " \"end_time\": \"%s\" }",
            query.replace("\"", "\\\""),
            TIME_FIELD,
            from,
            to));
    RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder();
    options.addHeader("Content-Type", "application/json");
    request.setOptions(options);
    Response response = client().performRequest(request);
    return new JSONObject(org.opensearch.sql.legacy.TestUtils.getResponseBody(response, true));
  }

  private void setPruning(boolean enabled) throws IOException {
    updateClusterSettings(
        new ClusterSetting(
            "persistent",
            Settings.Key.QUERY_PRUNING_ENABLED.getKeyValue(),
            Boolean.toString(enabled)));
  }
}
