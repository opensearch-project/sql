/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.plugin.rest.RestPPLQueryAction.QUERY_API_ENDPOINT;
import static org.opensearch.sql.util.QueryInsightsRecords.PPL_ENABLED;
import static org.opensearch.sql.util.QueryInsightsRecords.childSearchCountOf;
import static org.opensearch.sql.util.QueryInsightsRecords.childSearchesOf;
import static org.opensearch.sql.util.QueryInsightsRecords.indicesOf;
import static org.opensearch.sql.util.QueryInsightsRecords.isPpl;
import static org.opensearch.sql.util.QueryInsightsRecords.measurement;
import static org.opensearch.sql.util.QueryInsightsRecords.pplRecordFor;
import static org.opensearch.sql.util.QueryInsightsRecords.readsIndex;
import static org.opensearch.sql.util.QueryInsightsRecords.stringsOf;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.plugin.transport.PPLQueryAction;
import org.opensearch.sql.util.QueryInsightsRecords;

/**
 * End to end: PPL queries are recorded into Query Insights Top N on a cluster that has Query
 * Insights installed.
 *
 * <p>Runs only in {@code :integ-test:integTestWithQueryInsights}, whose cluster installs Query
 * Insights; the default integTest cluster does not, and {@link QueryInsightsReportingIT} covers
 * that case.
 *
 * <p>Each scenario reads its own index, so a record is identified by the index its query text
 * reads. Absence is only asserted after a later query's record has arrived, so a missing record
 * means it was never sent rather than not yet processed.
 */
public class QueryInsightsRecordingIT extends PPLIntegTestCase {

  /** Records are stamped with their query's start, so everything this class records is later. */
  private static final long CLASS_START_MILLIS = System.currentTimeMillis();

  private static final AtomicInteger BARRIER_SEQ = new AtomicInteger();

  private static final String EXCLUDED_INDICES = "search.insights.top_queries.excluded_indices";

  private static final String MAX_SOURCE_LENGTH = "search.insights.top_queries.max_source_length";

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite(); // join runs on the Calcite path
    QueryInsightsRecords.assertSupportsPpl(client());
    QueryInsightsRecords.enableRecording(client());
  }

  @Test
  public void successfulQueryIsRecorded() throws Exception {
    indexWithDocs("qi_it_success");
    executeQuery("source=qi_it_success | where v > 1 | fields v");

    JSONObject record = awaitPplRecord("qi_it_success");
    assertFalse(record.getBoolean("failed"));
    // As written, literal included, in query_text. Readers parse source as a DSL body.
    assertEquals("source=qi_it_success | where v > 1 | fields v", record.getString("query_text"));
    assertFalse(record.getBoolean("source_truncated"));
    // No DSL body: a response writes source as null, which older Dashboards can parse.
    assertTrue("a PPL record has no source", record.has("source") && record.isNull("source"));
    // What its searches read, as a DSL search's record has.
    assertEquals(Set.of("qi_it_success"), indicesOf(record));
    assertTrue(record.getInt("total_shards") >= 1);
    assertEquals("query_then_fetch", record.getString("search_type"));
    // The search it ran is listed in its record, with the index it read.
    List<JSONObject> searches = childSearchesOf(record);
    assertFalse("no searches listed", searches.isEmpty());
    for (JSONObject search : searches) {
      assertEquals(Set.of("qi_it_success"), stringsOf(search.optJSONArray("indices")));
    }
    assertTrue(record.getLong("timestamp") >= CLASS_START_MILLIS);
    // The plugin measures its own threads; zero here means the accounting never ran.
    assertTrue(measurement(record, "cpu") > 0);
    assertTrue(measurement(record, "memory") > 0);
  }

  @Test
  public void queryOnMissingIndexIsRecordedAsFailed() throws Exception {
    expectThrows(ResponseException.class, () -> executeQuery("source=qi_it_missing | fields v"));

    // Fails in analysis, before any search runs; the query parsed, so it is still recorded.
    JSONObject record = awaitPplRecord("qi_it_missing");
    assertTrue(record.getBoolean("failed"));
  }

  @Test
  public void queryOnUnknownFieldIsRecordedAsFailed() throws Exception {
    indexWithDocs("qi_it_bad_field");
    expectThrows(
        ResponseException.class,
        () -> executeQuery("source=qi_it_bad_field | where no_such_field > 1 | fields v"));

    JSONObject record = awaitPplRecord("qi_it_bad_field");
    assertTrue(record.getBoolean("failed"));
  }

  @Test
  public void explainIsNotRecorded() throws Exception {
    indexWithDocs("qi_it_explain");
    explainQueryToString("source=qi_it_explain | fields v");
    // explain is also valid inside the query text, which reaches the execute route.
    executeQuery("explain source=qi_it_explain | fields v");

    awaitBarrier();
    assertNoPplRecord("qi_it_explain");
  }

  @Test
  public void syntaxErrorIsNotRecorded() throws Exception {
    expectThrows(ResponseException.class, () -> executeQuery("source=qi_it_syntax | wherr v > 1"));

    awaitBarrier();
    // A query that never parses is not reported.
    assertNoPplRecord("qi_it_syntax");
  }

  @Test
  public void nothingIsRecordedWhenTheGateIsOff() throws Exception {
    indexWithDocs("qi_it_gated");
    QueryInsightsRecords.putPersistentSettings(client(), Map.of(PPL_ENABLED, "false"));
    try {
      executeQuery("source=qi_it_gated | where v > 1 | fields v");
    } finally {
      QueryInsightsRecords.putPersistentSettings(client(), Map.of(PPL_ENABLED, "true"));
    }

    awaitBarrier();
    assertNoPplRecord("qi_it_gated");
    // The search it ran is still recorded as an ordinary query: with the gate off no parent marker
    // is stamped, so it belongs to no query and is in Top N on its own.
    awaitRecord(r -> !isPpl(r) && indicesOf(r).contains("qi_it_gated"), "native search");
  }

  @Test
  public void queryKeepsTheOpaqueIdOfItsRequest() throws Exception {
    indexWithDocs("qi_it_opaque");
    Request request = new Request("POST", QUERY_API_ENDPOINT);
    request.setJsonEntity("{\"query\": \"source=qi_it_opaque | where v > 1 | fields v\"}");
    request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-Opaque-Id", "qi-it-app"));
    client().performRequest(request);

    JSONObject record = awaitPplRecord("qi_it_opaque");
    // As a DSL search's record keeps it: the query's searches carry the request's header.
    assertEquals("qi-it-app", record.getJSONObject("labels").getString("X-Opaque-Id"));
  }

  @Test
  public void queryThatRunsNoSearchKeepsNoOpaqueId() throws Exception {
    Request request = new Request("POST", QUERY_API_ENDPOINT);
    request.setJsonEntity("{\"query\": \"source=qi_it_opaque_missing | fields v\"}");
    request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("X-Opaque-Id", "qi-it-app"));
    expectThrows(ResponseException.class, () -> client().performRequest(request));

    // It fails in analysis, before it runs a search, and Query Insights takes the header from the
    // query's searches.
    JSONObject record = awaitPplRecord("qi_it_opaque_missing");
    assertTrue(record.getBoolean("failed"));
    JSONObject labels = record.optJSONObject("labels");
    assertTrue("labels " + labels, labels == null || !labels.has("X-Opaque-Id"));
  }

  @Test
  public void asyncSubmissionIsNotRecorded() throws Exception {
    indexWithDocs("qi_it_async");
    Request request = new Request("POST", QUERY_API_ENDPOINT);
    request.setJsonEntity(
        "{\"query\": \"source=qi_it_async | fields v\", \"wait_for_completion_timeout\": \"30s\"}");
    client().performRequest(request);

    // The query outlives its task on this route, so a record built when the task ends would carry
    // near-zero latency; the route is left out of Top N.
    awaitBarrier();
    assertNoPplRecord("qi_it_async");
  }

  /** A query cancelled while it plans is recorded as failed, with its worker's CPU. */
  @Test
  public void queryCancelledWhilePlanningIsRecordedAsFailedWithItsCpu() throws Exception {
    indexWithDocs("qi_it_cancelled");
    // Each nullif names its input twice, so planning does not end in any useful time.
    StringBuilder query = new StringBuilder("source=qi_it_cancelled | eval r1 = nullif(v, 1)");
    for (int i = 2; i <= 40; i++) {
      query.append(" | eval r").append(i).append(" = nullif(r").append(i - 1).append(", 1)");
    }
    Request request = new Request("POST", QUERY_API_ENDPOINT);
    request.setJsonEntity(new JSONObject().put("query", query.toString()).toString());
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> answer = executor.submit(() -> client().performRequest(request));
      // Cancel only once a worker plans the query: before that there is no worker CPU to record.
      AsyncPPLTestHelpers.awaitPoolBusy(
          client(), AsyncPPLTestHelpers.localNodeId(client()), "sql-worker", 1, 0);
      Thread.sleep(1_000);
      client()
          .performRequest(new Request("POST", "/_tasks/_cancel?actions=" + PPLQueryAction.NAME));
      expectThrows(ExecutionException.class, () -> answer.get(30, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }

    JSONObject record = awaitPplRecord("qi_it_cancelled");
    assertTrue(record.getBoolean("failed"));
    assertTrue(measurement(record, "cpu") > 0);
  }

  @Test
  public void searchesAreListedInTheQuerysRecord() throws Exception {
    indexWithDocs("qi_it_join_left");
    indexWithDocs("qi_it_join_right");
    executeQuery(
        "source=qi_it_join_left | join left=l right=r on l.k = r.k qi_it_join_right"
            + " | fields l.v, r.v");

    JSONObject record = awaitPplRecord("qi_it_join_left");

    List<JSONObject> searches = childSearchesOf(record);
    assertTrue("searches listed: " + searches, searches.size() >= 2);
    assertEquals(searches.size(), childSearchCountOf(record));
    Set<String> searchIndices = new HashSet<>();
    for (JSONObject search : searches) {
      // Stamped with the query's start, the record never sorts after the searches it ran.
      assertTrue(
          "query " + record.getLong("timestamp") + " after search " + search.getLong("timestamp"),
          record.getLong("timestamp") <= search.getLong("timestamp"));
      assertFalse(search.getBoolean("failed"));
      searchIndices.addAll(stringsOf(search.optJSONArray("indices")));
    }
    // Its searches carry the join's two sides, and the record names both.
    assertEquals(Set.of("qi_it_join_left", "qi_it_join_right"), searchIndices);
    assertEquals(searchIndices, indicesOf(record));
    // They're listed in the record only, not as queries of their own.
    assertTrue(
        topQueries(r -> !isPpl(r) && !Collections.disjoint(indicesOf(r), searchIndices)).isEmpty());
  }

  @Test
  public void queryReadingAnExcludedIndexIsNotRecorded() throws Exception {
    indexWithDocs("qi_it_excluded_left");
    indexWithDocs("qi_it_excluded_right");
    QueryInsightsRecords.putPersistentSettings(
        client(), Map.of(EXCLUDED_INDICES, "qi_it_excluded_right"));
    try {
      // Only the join's second side is excluded. As for a DSL search, one excluded index leaves the
      // whole query out.
      executeQuery(
          "source=qi_it_excluded_left | join left=l right=r on l.k = r.k qi_it_excluded_right"
              + " | fields l.v, r.v");
      awaitBarrier();
    } finally {
      QueryInsightsRecords.resetPersistentSetting(client(), EXCLUDED_INDICES);
    }

    assertNoPplRecord("qi_it_excluded_left");
  }

  @Test
  public void queryTextIsCutToMaxSourceLength() throws Exception {
    indexWithDocs("qi_it_short_source");
    String kept = "source=qi_it_short_source";
    QueryInsightsRecords.putPersistentSettings(
        client(), Map.of(MAX_SOURCE_LENGTH, String.valueOf(kept.length())));
    try {
      executeQuery(kept + " | where v > 1 | fields v");

      JSONObject record = awaitPplRecord("qi_it_short_source");
      assertEquals(kept, record.getString("query_text"));
      assertTrue(record.getBoolean("source_truncated"));
    } finally {
      QueryInsightsRecords.resetPersistentSetting(client(), MAX_SOURCE_LENGTH);
    }
  }

  @Test
  public void recordIncludesTheCostOfItsSearches() throws Exception {
    // The filter's script runs inside the search, once per document, so the search costs well above
    // the engine's own work on a single count: a record that left the search out would come in
    // below the search alone. The same query on a small index first takes planning's one-off cost
    // out of the measured run.
    String query = "source=%s | where v * 2 > 100 | stats count() as c";
    indexWithDocs("qi_it_cost_warmup");
    executeQuery(String.format(Locale.ROOT, query, "qi_it_cost_warmup"));
    QueryInsightsRecords.indexWithDocs(client(), "qi_it_cost", 50_000);
    executeQuery(String.format(Locale.ROOT, query, "qi_it_cost"));
    JSONObject record = awaitPplRecord("qi_it_cost");
    long cpu = 0;
    long memory = 0;
    for (JSONObject search : childSearchesOf(record)) {
      cpu += search.getLong("cpu_nanos");
      memory += search.getLong("memory_bytes");
    }
    // The check below proves the roll-up only while the search outweighs the engine (about 23 MB
    // to 1 MB when written); fail rather than pass without proving anything.
    assertTrue(
        "the search allocated " + memory + " B, too little to tell its cost apart",
        memory > 5_000_000);
    // Query Insights adds the cost of the searches to the query's record, so Top N ranks the query
    // by what it cost as a whole.
    assertTrue(
        "record memory " + measurement(record, "memory") + " B, search " + memory + " B",
        measurement(record, "memory") >= memory);
    assertTrue(
        "record CPU " + measurement(record, "cpu") + " ns, search " + cpu + " ns",
        measurement(record, "cpu") >= cpu);
  }

  @Test
  public void finishedQueryKeepsItsLiveQueryIdWithItsSearchesFoldedIn() throws Exception {
    QueryInsightsRecords.finishedQueries(client()); // the cache records nothing until first read
    indexWithDocs("qi_it_finished_left");
    indexWithDocs("qi_it_finished_right");
    executeQuery(
        "source=qi_it_finished_left | join left=l right=r on l.k = r.k qi_it_finished_right"
            + " | fields l.v, r.v");

    JSONObject record = awaitPplRecord("qi_it_finished_left");
    JSONObject finished = QueryInsightsRecords.awaitFinishedQuery(client(), record.getString("id"));
    assertEquals("completed", finished.getString("status"));
    // Live Queries lists the running query under its own task, <nodeId>:<taskId>, on the node that
    // ran it; the finished entry must keep that id for the dashboard to follow. Its searches have
    // ids of the same form on the same node, so the next test checks the id itself.
    assertTrue(
        "finished query id " + finished.getString("id") + ", node " + record.getString("node_id"),
        finished.getString("id").matches(Pattern.quote(record.getString("node_id")) + ":\\d+"));
    // Its searches are in its entry, as Live Queries shows them, not listed alone.
    assertEquals(childSearchCountOf(record), childSearchCountOf(finished));
    assertTrue(childSearchCountOf(finished) >= 2);
    Set<String> joined = Set.of("qi_it_finished_left", "qi_it_finished_right");
    for (JSONObject entry : QueryInsightsRecords.finishedQueries(client())) {
      assertFalse(
          "search listed on its own: " + entry,
          !isPpl(entry) && !Collections.disjoint(indicesOf(entry), joined));
    }
  }

  @Test
  public void finishedQueryKeepsTheIdLiveQueriesListedItUnderWhileItRan() throws Exception {
    QueryInsightsRecords.finishedQueries(client()); // the cache records nothing until first read
    // Ten documents per search over a serial scan, so the query runs for a few seconds.
    String index = "qi_it_finished_live";
    AsyncPPLTestHelpers.createIndex(client(), index, 10_000);
    String query =
        "source="
            + index
            + " | streamstats count() as running_count | stats max(running_count) as total";

    String liveId;
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<JSONObject> run = executor.submit(() -> executeQuery(query));
      liveId = awaitLivePplQuery(index, run);
      run.get(60, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    JSONObject record = awaitPplRecord(index);
    JSONObject finished = QueryInsightsRecords.awaitFinishedQuery(client(), record.getString("id"));
    // The id the dashboard followed while the query ran, which is its own task's.
    assertEquals(liveId, finished.getString("id"));
  }

  // ---------------------------------------------------------------------------------------------

  private static void indexWithDocs(String index) throws Exception {
    QueryInsightsRecords.indexWithDocs(client(), index);
  }

  /** Runs a recorded query and waits for its record, so everything sent before it has arrived. */
  private void awaitBarrier() throws Exception {
    String index = "qi_it_barrier_" + BARRIER_SEQ.incrementAndGet();
    indexWithDocs(index);
    executeQuery("source=" + index + " | fields v");
    awaitPplRecord(index);
  }

  private static JSONObject awaitPplRecord(String index) throws Exception {
    return awaitRecord(pplRecordFor(index), "PPL record for " + index);
  }

  /**
   * The id Live Queries lists the PPL query that reads {@code index} under while {@code run} runs
   * it, as the dashboard reads it: the query's task, {@code <nodeId>:<taskId>}.
   */
  private static String awaitLivePplQuery(String index, Future<?> run) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      for (JSONObject live : QueryInsightsRecords.liveQueries(client())) {
        JSONObject task = live.optJSONObject("coordinator_task");
        // A PPL task is described by its query text.
        if (task != null
            && PPLQueryAction.NAME.equals(task.optString("action"))
            && readsIndex(task.optString("description"), index)) {
          assertEquals("its own task", task.getString("task_id"), live.getString("id"));
          return live.getString("id");
        }
      }
      assertFalse(
          "the query ended before Live Queries listed it; index more documents", run.isDone());
      Thread.sleep(50);
    }
    fail("Live Queries never listed the PPL query on " + index);
    return null; // unreachable
  }

  private static void assertNoPplRecord(String index) throws Exception {
    List<JSONObject> found = topQueries(pplRecordFor(index));
    assertTrue("unexpected PPL record for " + index + ": " + found, found.isEmpty());
  }

  private static JSONObject awaitRecord(Predicate<JSONObject> match, String what) throws Exception {
    return QueryInsightsRecords.awaitRecord(
        client(), RequestOptions.DEFAULT, CLASS_START_MILLIS, match, what);
  }

  private static List<JSONObject> topQueries(Predicate<JSONObject> match) throws Exception {
    return QueryInsightsRecords.topQueries(
        client(), RequestOptions.DEFAULT, CLASS_START_MILLIS, match);
  }
}
