/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestUtils.isIndexExist;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.getAsyncQuery;
import static org.opensearch.sql.ppl.AsyncPPLTestHelpers.postPpl;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Assert;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.sql.common.setting.Settings.Key;
import org.opensearch.sql.legacy.SQLIntegTestCase;

/** Running results of a pushed-down aggregation on async PPL responses (#5799). */
public class AsyncPPLPartialAggregationIT extends PPLIntegTestCase {

  private static final String INDEX = "async_partial_agg_fixture";
  private static final int SHARDS = 40;
  private static final int DOCS = 100_000;
  private static final int ATTEMPTS = 5;
  private static final long TIMEOUT_MILLIS = 60_000;
  // The script filter is pushed down too; it makes each shard slow enough to poll mid-run.
  private static final String SLOW = "source=" + INDEX + " | where length(cast(n as string)) > 0";
  private static final String QUERY =
      SLOW + " | stats max(n) as m, sum(n) as s, avg(n) as a, dc(k) as dc";

  @Override
  protected void init() throws Exception {
    super.init();
    enableCalcite();
    if (!isIndexExist(client(), INDEX)) {
      createIndex();
    }
  }

  @Test
  public void aggregationReturnsAMergeOfSomeShardsBeforeItFinishes() throws Exception {
    JSONObject sync = sync(QUERY);
    for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
      List<JSONObject> running = new ArrayList<>();
      JSONObject terminal = run(QUERY, running);
      assertMatchesSync(sync, terminal);
      List<JSONObject> withRows = running.stream().filter(r -> rows(r).length() > 0).toList();
      if (withRows.isEmpty()) {
        continue; // Finished before a poll saw a merge.
      }
      long finalSum = rows(terminal).getJSONArray(0).getLong(1);
      for (JSONObject response : withRows) {
        Assert.assertEquals(sync.getJSONArray("schema").toString(), schema(response));
        Assert.assertEquals(1, rows(response).length());
        Assert.assertTrue(rows(response).getJSONArray(0).getLong(1) <= finalSum);
      }
      return;
    }
    Assert.fail("no running response of " + ATTEMPTS + " runs had rows");
  }

  @Test
  public void aggregationsThatDependOnMergeOrderAreNotMergedEarlyAndMatchSync() throws Exception {
    // A t-digest and a floating-point sum would depend on the order shards are merged in.
    String query =
        SLOW + " | stats percentile(d, 99) as p99, percentile(d, 50) as p50, sum(d) as s";
    JSONObject sync = sync(query);
    for (int attempt = 0; attempt < 3; attempt++) {
      List<JSONObject> running = new ArrayList<>();
      assertMatchesSync(sync, run(query, running));
      running.forEach(r -> Assert.assertEquals(0, rows(r).length()));
    }
  }

  @Test
  public void aHistogramThatFitsInOnePageGrowsEveryBucketWhileRunning() throws Exception {
    // One doc a minute from 2023-11-14T22:13:20Z: about 70 days, so 72 daily buckets at most.
    String query =
        SLOW
            + " | where t >= '2023-11-14 00:00:00' and t <= '2024-02-01 00:00:00'"
            + " | stats count() as c by span(t, 1d) as day";
    JSONObject sync = sync(query);
    for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
      List<JSONObject> running = new ArrayList<>();
      assertMatchesSync(sync, run(query, running));
      Map<String, Long> finalCounts = new HashMap<>();
      for (int i = 0; i < rows(sync).length(); i++) {
        JSONArray row = rows(sync).getJSONArray(i);
        finalCounts.put(row.getString(1), row.getLong(0));
      }
      boolean sawMerge = false;
      for (JSONObject response : running) {
        if (rows(response).length() == 0) {
          continue;
        }
        Assert.assertEquals(sync.getJSONArray("schema").toString(), schema(response));
        int partial = 0;
        for (int i = 0; i < rows(response).length(); i++) {
          JSONArray row = rows(response).getJSONArray(i);
          Long full = finalCounts.get(row.getString(1));
          Assert.assertNotNull("unknown bucket " + row, full);
          Assert.assertTrue(row + " exceeds " + full, row.getLong(0) <= full);
          partial += row.getLong(0) < full ? 1 : 0;
        }
        // A merge of some shards counts part of every day. A prefix of the final rows, which a
        // poll can also see, counts all of the first days and none of the rest.
        sawMerge |= partial > rows(sync).length() / 2;
      }
      if (sawMerge) {
        return;
      }
    }
    Assert.fail("no running response of " + ATTEMPTS + " runs counted part of every bucket");
  }

  @Test
  public void aHistogramWithoutBoundsStaysPagedAndReturnsOnlyFinalRows() throws Exception {
    String query = SLOW + " | stats count() as c by span(t, 1d) as day";
    JSONObject sync = sync(query);
    List<JSONObject> running = new ArrayList<>();
    assertMatchesSync(sync, run(query, running));
    // Without bounds it stays a paged composite: no running counts, only final rows. A poll can
    // see the final page while its rows are being added, so a running response is a prefix.
    for (JSONObject response : running) {
      JSONArray rows = rows(response);
      for (int i = 0; i < rows.length(); i++) {
        Assert.assertTrue(
            "running row " + i + " must be final: " + rows.get(i),
            rows(sync).getJSONArray(i).similar(rows.getJSONArray(i)));
      }
    }
  }

  @Test
  public void turningTheMergeOffReturnsNoRowsUntilDone() throws Exception {
    String key = Key.QUERY_ASYNC_BATCHED_REDUCE_SIZE.getKeyValue();
    updateClusterSettings(new SQLIntegTestCase.ClusterSetting("persistent", key, "0"));
    try {
      List<JSONObject> running = new ArrayList<>();
      JSONObject terminal = run(QUERY, running);
      assertMatchesSync(sync(QUERY), terminal);
      running.forEach(r -> Assert.assertEquals(0, rows(r).length()));
    } finally {
      updateClusterSettings(new SQLIntegTestCase.ClusterSetting("persistent", key, null));
    }
  }

  private JSONObject run(String query, List<JSONObject> running) throws Exception {
    JSONObject submit =
        new JSONObject(
            postPpl(
                client(),
                new JSONObject().put("query", query).put("wait_for_completion_timeout", "0")));
    Assert.assertEquals("RUNNING", submit.getString("status"));
    running.add(submit);
    String id = submit.getString("id");
    long deadline = System.currentTimeMillis() + TIMEOUT_MILLIS;
    while (System.currentTimeMillis() < deadline) {
      JSONObject response = new JSONObject(getAsyncQuery(client(), id));
      if (!"RUNNING".equals(response.getString("status"))) {
        return response;
      }
      running.add(response);
      Thread.sleep(5);
    }
    throw new AssertionError("async job did not finish");
  }

  private JSONObject sync(String query) throws IOException {
    return new JSONObject(postPpl(client(), new JSONObject().put("query", query)));
  }

  private static void assertMatchesSync(JSONObject sync, JSONObject terminal) {
    Assert.assertEquals("SUCCEEDED", terminal.getString("status"));
    Assert.assertEquals(sync.getJSONArray("schema").toString(), schema(terminal));
    Assert.assertTrue(
        "async rows must equal sync rows: sync=" + sync + " async=" + terminal,
        sync.getJSONArray("datarows").similar(rows(terminal)));
  }

  private static String schema(JSONObject response) {
    return response.getJSONArray("schema").toString();
  }

  private static JSONArray rows(JSONObject response) {
    return response.getJSONArray("datarows");
  }

  /** No request cache: a cached aggregation returns before any merge. */
  private void createIndex() throws IOException {
    Request create = new Request("PUT", "/" + INDEX);
    create.setJsonEntity(
        "{\"settings\":{\"number_of_shards\":"
            + SHARDS
            + ",\"number_of_replicas\":0,\"requests.cache.enable\":false},\"mappings\":{\"properties\":{\"n\":{\"type\":\"long\"},"
            + "\"d\":{\"type\":\"double\"},\"k\":{\"type\":\"keyword\"},"
            + "\"t\":{\"type\":\"date\"}}}}");
    client().performRequest(create);
    int chunk = 10_000;
    for (int offset = 0; offset < DOCS; offset += chunk) {
      StringBuilder bulk = new StringBuilder();
      for (int i = offset; i < Math.min(DOCS, offset + chunk); i++) {
        // d spreads over [0, 1000) in no particular order; k has 300 values.
        bulk.append("{\"index\":{}}\n{\"n\":")
            .append(i)
            .append(",\"d\":")
            .append((i * 7919L % DOCS) / 100.0)
            .append(",\"k\":\"k")
            .append(i % 300)
            .append("\",\"t\":")
            .append(1_700_000_000_000L + i * 60_000L)
            .append("}\n");
      }
      Request request =
          new Request(
              "POST", "/" + INDEX + "/_bulk" + (offset + chunk >= DOCS ? "?refresh=true" : ""));
      request.setJsonEntity(bulk.toString());
      client().performRequest(request);
    }
  }
}
