/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.opensearch.sql.legacy.TestUtils.createIndexByRestClient;
import static org.opensearch.sql.legacy.TestUtils.getLogsIndexMapping;
import static org.opensearch.sql.legacy.TestUtils.getResponseBody;
import static org.opensearch.sql.legacy.TestUtils.loadDataByRestClient;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_LOGS;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.opensearch.client.Request;
import org.opensearch.sql.ast.statement.ExplainMode;
import org.opensearch.sql.ppl.PPLIntegTestCase;
import org.opensearch.sql.protocol.response.format.Format;

/** Tests that mixed predicates retain native timestamp ranges without changing their results. */
public class CalcitePartialFilterPushdownIT extends PPLIntegTestCase {

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
    loadIndex(Index.LOGS);
  }

  @Test
  public void testTimestampRangeWithKeywordLike() throws IOException {
    String query =
        String.format(
            "source=%s | where `@timestamp` >= '2023-01-01' and `@timestamp` < '2023-01-04' "
                + "and LIKE(message, '%%failed%%') | stats count()",
            TEST_INDEX_LOGS);

    JSONObject result = executeQuery(query);

    verifySchema(result, schema("count()", "bigint"));
    // Should find "Database connection failed" in the date range
    verifyDataRows(result, rows(1L));
    assertTimestampRange(
        query, "2023-01-01T00:00:00.000Z", "2023-01-04T00:00:00.000Z", LikeQuery.WILDCARD);
  }

  @Test
  public void testTimestampRangeWithMultipleKeywordLikes() throws IOException {
    String query =
        String.format(
            "source=%s | where `@timestamp` >= '2023-01-01' and LIKE(message, '%%space%%') "
                + "and LIKE(message, '%%low%%') | stats count()",
            TEST_INDEX_LOGS);

    JSONObject result = executeQuery(query);
    verifySchema(result, schema("count()", "bigint"));
    // Should find "Disk space low"
    verifyDataRows(result, rows(1L));
    assertTimestampRange(query, "2023-01-01T00:00:00.000Z", null, LikeQuery.WILDCARD);
  }

  @Test
  public void testTimestampRangeWithTextOnlyLike() throws IOException {
    String index = TEST_INDEX_LOGS + "_text_only_and";
    try {
      createTextOnlyIndex(index);
      String query =
          "source="
              + index
              + " | where `@timestamp` >= '2023-01-01' and `@timestamp` < '2023-01-04'"
              + " and LIKE(message, '%failed%') | stats count()";
      verifyDataRows(executeQuery(query), rows(1L));
      assertTimestampRange(
          query, "2023-01-01T00:00:00.000Z", "2023-01-04T00:00:00.000Z", LikeQuery.SCRIPT);
    } finally {
      client().performRequest(new Request("DELETE", "/" + index));
    }
  }

  @Test
  public void testOrDoesNotRequireTimestampRange() throws IOException {
    String index = TEST_INDEX_LOGS + "_text_only_or";
    try {
      createTextOnlyIndex(index);
      String query =
          "source="
              + index
              + " | where `@timestamp` >= '2023-01-04' or LIKE(message, '%failed%')"
              + " | stats count()";
      // The LIKE arm includes January 1, outside the timestamp range.
      verifyDataRows(executeQuery(query), rows(3L));
      if (!isPushdownDisabled() && !isAnalyticsParquetIndicesEnabled()) {
        assertTrue(
            "OR must retain matches outside the range",
            mandatoryTimestampRanges(scanQuery(query)).isEmpty());
      }
    } finally {
      client().performRequest(new Request("DELETE", "/" + index));
    }
  }

  private void createTextOnlyIndex(String index) throws IOException {
    JSONObject mapping = new JSONObject(getLogsIndexMapping());
    JSONObject message =
        mapping.getJSONObject("mappings").getJSONObject("properties").getJSONObject("message");
    message.remove("fields");
    assertEquals("text", message.getString("type"));
    assertFalse(message.has("fields"));
    createIndexByRestClient(client(), index, mapping.toString());
    JSONObject actualMapping =
        new JSONObject(
            getResponseBody(
                client().performRequest(new Request("GET", "/" + index + "/_mapping")), false));
    JSONObject actualMessage =
        actualMapping
            .getJSONObject(index)
            .getJSONObject("mappings")
            .getJSONObject("properties")
            .getJSONObject("message");
    assertEquals("text", actualMessage.getString("type"));
    assertFalse(actualMessage.has("fields"));
    loadDataByRestClient(client(), index, "src/test/resources/logs.json");
  }

  private enum LikeQuery {
    WILDCARD,
    SCRIPT
  }

  private void assertTimestampRange(String query, String from, String to, LikeQuery likeQuery)
      throws IOException {
    if (isPushdownDisabled() || isAnalyticsParquetIndicesEnabled()) {
      return;
    }
    JSONObject pushedQuery = scanQuery(query);
    List<JSONObject> ranges = mandatoryTimestampRanges(pushedQuery);
    String kind =
        switch (likeQuery) {
          case WILDCARD -> "wildcard";
          case SCRIPT -> "script";
        };
    assertTrue(
        "Missing mandatory " + kind + " predicate: " + pushedQuery,
        mandatoryConditions(pushedQuery).stream().anyMatch(condition -> condition.has(kind)));
    assertTrue(
        "Missing inclusive lower bound: " + ranges,
        ranges.stream()
            .anyMatch(
                range ->
                    from.equals(range.optString("from")) && range.optBoolean("include_lower")));
    if (to != null) {
      assertTrue(
          "Missing exclusive upper bound: " + ranges,
          ranges.stream()
              .anyMatch(
                  range -> to.equals(range.optString("to")) && !range.getBoolean("include_upper")));
    }
  }

  private JSONObject scanQuery(String query) throws IOException {
    JSONObject plan = new JSONObject(explainQuery(query, Format.JSON_TREE, ExplainMode.STANDARD));
    JSONArray rels = plan.getJSONObject("calcite").getJSONObject("physical").getJSONArray("rels");
    List<JSONObject> requests = new ArrayList<>();
    for (int i = 0; i < rels.length(); i++) {
      JSONObject request = rels.getJSONObject(i).optJSONObject("sourceBuilder");
      if (request != null) {
        requests.add(request);
      }
    }
    assertEquals("Expected one OpenSearch request: " + plan, 1, requests.size());
    return requests.getFirst().getJSONObject("query");
  }

  private static List<JSONObject> mandatoryTimestampRanges(JSONObject query) {
    return mandatoryConditions(query).stream()
        .map(condition -> condition.optJSONObject("range"))
        .filter(range -> range != null && range.has("@timestamp"))
        .map(range -> range.getJSONObject("@timestamp"))
        .toList();
  }

  /** Collects required conditions, excluding OR and NOT branches. */
  private static List<JSONObject> mandatoryConditions(JSONObject query) {
    List<JSONObject> conditions = new ArrayList<>();
    conditions.add(query);
    JSONObject bool = query.optJSONObject("bool");
    if (bool != null) {
      for (String clause : List.of("filter", "must")) {
        JSONArray children = bool.optJSONArray(clause);
        if (children != null) {
          for (int i = 0; i < children.length(); i++) {
            conditions.addAll(mandatoryConditions(children.getJSONObject(i)));
          }
        }
      }
    }
    return List.copyOf(conditions);
  }
}
