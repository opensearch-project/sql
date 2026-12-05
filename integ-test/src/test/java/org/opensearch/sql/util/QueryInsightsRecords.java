/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.util;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.opensearch.sql.legacy.TestUtils.getResponseBody;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.json.JSONArray;
import org.json.JSONObject;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.test.OpenSearchTestCase;

/**
 * Reads Query Insights Top N records for the ITs that run with Query Insights installed.
 *
 * <p>A PPL record is matched by the index its query text reads, since the record keeps the query as
 * written, so each scenario should read an index of its own.
 */
public final class QueryInsightsRecords {

  public static final String PPL_ENABLED = "search.insights.top_queries.ppl.enabled";

  private QueryInsightsRecords() {}

  /**
   * Fails, naming the cause, when the installed Query Insights predates the PPL consumer: without
   * it the gate setting is unregistered and no record would ever arrive.
   */
  public static void assertSupportsPpl(RestClient client) throws IOException {
    Request request = new Request("GET", "/_cluster/settings");
    request.addParameter("include_defaults", "true");
    request.addParameter("flat_settings", "true");
    JSONObject settings = new JSONObject(getResponseBody(client.performRequest(request)));
    // Listed under defaults until a test sets it, then under persistent.
    boolean registered = false;
    for (String section : List.of("defaults", "persistent", "transient")) {
      JSONObject values = settings.optJSONObject(section);
      registered |= values != null && values.has(PPL_ENABLED);
    }
    assertTrue(
        "Query Insights in this cluster does not register "
            + PPL_ENABLED
            + ", so it predates the PPL consumer. Run with -PqueryInsightsZip=<path to a Query"
            + " Insights build that includes it>.",
        registered);
  }

  /** Records PPL queries, with room for every query a suite runs and the smallest window. */
  public static void enableRecording(RestClient client) throws IOException {
    putPersistentSettings(
        client,
        Map.of(
            PPL_ENABLED,
            "true",
            "search.insights.top_queries.latency.enabled",
            "true",
            // Room for every query a suite runs, so none is evicted from the window it is read
            // from.
            "search.insights.top_queries.latency.top_n_size",
            "100",
            // The smallest window, so records reach the exported store within a minute.
            "search.insights.top_queries.latency.window_size",
            "1m"));
  }

  public static void putPersistentSettings(RestClient client, Map<String, String> settings)
      throws IOException {
    Request request = new Request("PUT", "/_cluster/settings");
    request.setJsonEntity(new JSONObject().put("persistent", new JSONObject(settings)).toString());
    client.performRequest(request);
  }

  /** Puts {@code key} back to its default. */
  public static void resetPersistentSetting(RestClient client, String key) throws IOException {
    Request request = new Request("PUT", "/_cluster/settings");
    request.setJsonEntity(
        new JSONObject().put("persistent", new JSONObject().put(key, JSONObject.NULL)).toString());
    client.performRequest(request);
  }

  /** Creates {@code index} with two documents over a keyword {@code k} and an integer {@code v}. */
  public static void indexWithDocs(RestClient client, String index) throws IOException {
    createIndex(client, index);
    Request bulk = new Request("POST", "/" + index + "/_bulk");
    bulk.addParameter("refresh", "true");
    bulk.setJsonEntity(
        "{\"index\": {}}\n{\"k\": \"a\", \"v\": 1}\n{\"index\": {}}\n{\"k\": \"b\", \"v\": 2}\n");
    client.performRequest(bulk);
  }

  /**
   * Creates {@code index} like {@link #indexWithDocs(RestClient, String)}, with {@code count}
   * documents.
   */
  public static void indexWithDocs(RestClient client, String index, int count) throws IOException {
    createIndex(client, index);
    final int batch = 10_000;
    for (int from = 0; from < count; from += batch) {
      StringBuilder body = new StringBuilder();
      for (int i = from; i < Math.min(count, from + batch); i++) {
        body.append("{\"index\": {}}\n{\"k\": \"")
            .append(i % 2 == 0 ? "a" : "b")
            .append("\", \"v\": ")
            .append(i % 1000)
            .append("}\n");
      }
      Request bulk = new Request("POST", "/" + index + "/_bulk");
      bulk.addParameter("refresh", from + batch >= count ? "true" : "false");
      bulk.setJsonEntity(body.toString());
      client.performRequest(bulk);
    }
  }

  private static void createIndex(RestClient client, String index) throws IOException {
    Request create = new Request("PUT", "/" + index);
    create.setJsonEntity(
        "{\"settings\": {\"number_of_shards\": 1, \"number_of_replicas\": 0},"
            + " \"mappings\": {\"properties\": {\"k\": {\"type\": \"keyword\"},"
            + " \"v\": {\"type\": \"integer\"}}}}");
    client.performRequest(create);
  }

  /**
   * Top N overview records since {@code sinceMillis}, read with {@code options} (pass an
   * Authorization header to read as a particular user). The time range makes the API merge the
   * in-memory window with the exported store, so a record is found even after its window has rolled
   * over.
   */
  public static List<JSONObject> topQueries(
      RestClient client, RequestOptions options, long sinceMillis, Predicate<JSONObject> match)
      throws IOException {
    Request request = new Request("GET", "/_insights/top_queries");
    request.addParameter("type", "latency");
    request.addParameter("from", Instant.ofEpochMilli(sinceMillis - 60_000).toString());
    request.addParameter("to", Instant.now().plusSeconds(60).toString());
    request.setOptions(options);
    JSONArray records =
        new JSONObject(getResponseBody(client.performRequest(request))).optJSONArray("top_queries");
    return select(records, match);
  }

  public static JSONObject awaitRecord(
      RestClient client,
      RequestOptions options,
      long sinceMillis,
      Predicate<JSONObject> match,
      String what)
      throws Exception {
    AtomicReference<JSONObject> found = new AtomicReference<>();
    OpenSearchTestCase.assertBusy(
        () -> {
          List<JSONObject> records = topQueries(client, options, sinceMillis, match);
          assertFalse("no " + what + " yet", records.isEmpty());
          found.set(records.get(0));
        },
        60,
        TimeUnit.SECONDS);
    return found.get();
  }

  /**
   * The searches a PPL record lists under {@code child_searches}: the first of the searches its
   * query ran, with their indices and cost. Empty when it lists none.
   */
  public static List<JSONObject> childSearchesOf(JSONObject record) {
    JSONObject childSearches = record.optJSONObject("child_searches");
    return childSearches == null
        ? List.of()
        : select(childSearches.optJSONArray("searches"), search -> true);
  }

  /** How many searches a PPL record says its query ran, listed or not. */
  public static int childSearchCountOf(JSONObject record) {
    JSONObject childSearches = record.optJSONObject("child_searches");
    return childSearches == null ? 0 : childSearches.getInt("count");
  }

  /** The PPL record of a query that reads {@code index} with {@code source=}. */
  public static Predicate<JSONObject> pplRecordFor(String index) {
    return record -> isPpl(record) && readsIndex(record.optString("query_text"), index);
  }

  /** Whether PPL text, such as a record's query text, reads {@code index} with {@code source=}. */
  public static boolean readsIndex(String text, String index) {
    // Bounded on both sides, so qi_it_barrier_1 does not match source=qi_it_barrier_10.
    return Pattern.compile("(?<![\\w-])source=" + Pattern.quote(index) + "(?![\\w-])")
        .matcher(text)
        .find();
  }

  public static boolean isPpl(JSONObject record) {
    return "PPL".equals(record.optString("query_source"));
  }

  public static Set<String> indicesOf(JSONObject record) {
    return stringsOf(record.optJSONArray("indices"));
  }

  public static Set<String> stringsOf(JSONArray array) {
    Set<String> values = new HashSet<>();
    if (array != null) {
      for (int i = 0; i < array.length(); i++) {
        values.add(array.getString(i));
      }
    }
    return values;
  }

  /**
   * The finished queries Live Queries returns with {@code use_finished_cache=true}. The call also
   * turns the finished queries cache on, which records nothing until it is first read.
   */
  public static List<JSONObject> finishedQueries(RestClient client) throws IOException {
    Request request = new Request("GET", "/_insights/live_queries");
    request.addParameter("use_finished_cache", "true");
    JSONObject response = new JSONObject(getResponseBody(client.performRequest(request)));
    return select(response.optJSONArray("finished_queries"), record -> true);
  }

  /** The queries Live Queries lists as running, each under its root task's id. */
  public static List<JSONObject> liveQueries(RestClient client) throws IOException {
    Request request = new Request("GET", "/_insights/live_queries");
    JSONObject response = new JSONObject(getResponseBody(client.performRequest(request)));
    return select(response.optJSONArray("live_queries"), record -> true);
  }

  /**
   * The finished query Live Queries lists for the Top N record {@code topNId}, once it finished.
   */
  public static JSONObject awaitFinishedQuery(RestClient client, String topNId) throws Exception {
    AtomicReference<JSONObject> found = new AtomicReference<>();
    OpenSearchTestCase.assertBusy(
        () -> {
          List<JSONObject> matches =
              select(
                  new JSONArray(finishedQueries(client)),
                  record -> topNId.equals(record.optString("top_n_id")));
          assertFalse("no finished query for " + topNId + " yet", matches.isEmpty());
          found.set(matches.get(0));
        },
        60,
        TimeUnit.SECONDS);
    return found.get();
  }

  public static long measurement(JSONObject record, String metric) {
    JSONObject value = record.getJSONObject("measurements").optJSONObject(metric);
    return value == null ? 0L : value.getLong("number");
  }

  public static List<JSONObject> select(JSONArray records, Predicate<JSONObject> match) {
    List<JSONObject> selected = new ArrayList<>();
    if (records != null) {
      for (int i = 0; i < records.length(); i++) {
        JSONObject record = records.getJSONObject(i);
        if (match.test(record)) {
          selected.add(record);
        }
      }
    }
    return selected;
  }
}
