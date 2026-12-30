/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestUtils.getResponseBody;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.opensearch.client.Cancellable;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.ResponseListener;
import org.opensearch.sql.plugin.transport.PPLQueryAction;

/**
 * A query whose planning takes far longer than any deadline stops planning once its task is
 * cancelled: by the query timeout with {@code 408}, and by {@code _tasks/_cancel} with {@code 500},
 * within seconds. It also stops for a client that hangs up and for a deleted asynchronous query.
 * Each test checks that the SQL worker threads go idle, not only that the query was answered.
 */
public class PPLQueryCancellationIT extends PPLIntegTestCase {

  private static final String QUERY_TIMEOUT = "plugins.ppl.query.timeout";

  private static final String INDEX = "ppl_query_cancellation_fixture";

  /**
   * Each {@code nullif} names its input twice, so merging the chained projections doubles the
   * expression per level: planning 40 levels does not end in any useful time.
   */
  private static final String PLANNING_HEAVY_QUERY =
      "source="
          + INDEX
          + " | eval r1 = nullif(n, 1)"
          + IntStream.rangeClosed(2, 40)
              .mapToObj(i -> " | eval r" + i + " = nullif(r" + (i - 1) + ", 1)")
              .collect(Collectors.joining())
          + " | fields r40";

  /** How long the client waits for the answer once the query is cancelled. On main: forever. */
  private static final long ANSWER_WITHIN_SECONDS = 15;

  private static final String JOIN_INDEX = "ppl_query_cancellation_join_fixture";

  /** The most rows a join reads from its right side by default. */
  private static final int JOIN_DOCS = 50_000;

  /** Rows are checked one by one, so the answer follows the cancel at once. */
  private static final long ROWS_ANSWER_WITHIN_SECONDS = 5;

  /**
   * Every document has the same key, so the join hands {@code JOIN_DOCS}² rows to the aggregation
   * after both sides are read: the work is in processing rows, not in reading them.
   */
  private static final String PROCESSING_HEAVY_QUERY =
      "source="
          + JOIN_INDEX
          + " | join left = a right = b ON a.k = b.k "
          + JOIN_INDEX
          + " | stats count() as c";

  /** One search per document, so a scan of it outlasts the timeouts below on a fast host too. */
  private static final String SCAN_INDEX = "ppl_query_cancellation_scan_fixture";

  private static final String SCAN_QUERY =
      "source=" + SCAN_INDEX + " | streamstats count() as c | stats max(c) as total";

  /** How much later than the timeout the answer may come. */
  private static final long ANSWER_SLACK_MILLIS = 10_000;

  private Cancellable pending;

  @Override
  protected void init() throws Exception {
    super.init();
    enableCalcite();
    AsyncPPLTestHelpers.createIndex(client(), INDEX, 10);
    AsyncPPLTestHelpers.createIndex(client(), SCAN_INDEX, 100_000);
    Request pageSize = new Request("PUT", "/" + SCAN_INDEX + "/_settings");
    pageSize.setJsonEntity("{\"index.max_result_window\":1}");
    client().performRequest(pageSize);
    createJoinIndex();
  }

  private void createJoinIndex() throws IOException {
    if (client()
            .performRequest(new Request("HEAD", "/" + JOIN_INDEX))
            .getStatusLine()
            .getStatusCode()
        == 200) {
      return;
    }
    Request create = new Request("PUT", "/" + JOIN_INDEX);
    create.setJsonEntity(
        "{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0},"
            + "\"mappings\":{\"properties\":{\"k\":{\"type\":\"integer\"}}}}");
    client().performRequest(create);
    StringBuilder bulk = new StringBuilder();
    for (int i = 0; i < JOIN_DOCS; i++) {
      bulk.append("{\"index\":{}}\n{\"k\":1}\n");
    }
    Request load = new Request("POST", "/" + JOIN_INDEX + "/_bulk?refresh=true");
    load.setJsonEntity(bulk.toString());
    client().performRequest(load);
  }

  @After
  public void cleanUp() throws Exception {
    if (pending != null) {
      pending.cancel();
      pending = null;
    }
    client().performRequest(new Request("POST", "/_tasks/_cancel?actions=" + PPLQueryAction.NAME));
    setTransient(QUERY_TIMEOUT, null);
  }

  @Test
  public void theQueryTimeoutStopsPlanningWith408() throws Exception {
    setTransient(QUERY_TIMEOUT, "2s");
    long start = System.nanoTime();

    ResponseException e = answer(send(PLANNING_HEAVY_QUERY), 2 + ANSWER_WITHIN_SECONDS);

    long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    Assert.assertEquals(408, e.getResponse().getStatusLine().getStatusCode());
    JSONObject error =
        new JSONObject(getResponseBody(e.getResponse(), true)).getJSONObject("error");
    Assert.assertEquals("QueryTimeoutException", error.getString("type"));
    Assert.assertEquals(
        error.toString(), "Query execution timed out after 2s", error.getString("reason"));
    Assert.assertEquals(error.toString(), "UNKNOWN", error.getString("code"));
    Assert.assertTrue("answered after " + tookMillis + " ms", tookMillis >= 2_000);
    // Stopped by the timeout, not when planning gives up.
    Assert.assertTrue(
        "answered after " + tookMillis + " ms", tookMillis < 2_000 + ANSWER_SLACK_MILLIS);
    assertQueryStopped();
  }

  @Test
  public void theQueryTimeoutAnswersAnExplainStuckInPlanningWith408() throws Exception {
    setTransient(QUERY_TIMEOUT, "2s");
    long start = System.nanoTime();

    ResponseException e =
        answer(
            send("/_plugins/_ppl/_explain", query(PLANNING_HEAVY_QUERY)),
            2 + ANSWER_WITHIN_SECONDS);

    assertTimedOut(e, "2s", start, 2_000);
    assertQueryStopped();
  }

  @Test
  public void theQueryTimeoutAnswersAnAnalyzeStuckInPlanningWith408() throws Exception {
    setTransient(QUERY_TIMEOUT, "2s");
    long start = System.nanoTime();

    ResponseException e =
        answer(
            send("/_plugins/_ppl", query(PLANNING_HEAVY_QUERY).put("analyze", true)),
            2 + ANSWER_WITHIN_SECONDS);

    assertTimedOut(e, "2s", start, 2_000);
    assertQueryStopped();
  }

  @Test
  public void theQueryTimeoutStopsAScanWith408AndLeavesNoPit() throws Exception {
    setTransient(QUERY_TIMEOUT, "3s");
    long start = System.nanoTime();
    CompletableFuture<Response> answer = send(SCAN_QUERY);
    boolean sawPit = false;
    while (!answer.isDone() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20)) {
      sawPit |= !AsyncPPLTestHelpers.openPits(client()).isEmpty();
      Thread.sleep(100);
    }

    ResponseException e = answer(answer, 1);
    assertTimedOut(e, "3s", start, 3_000);
    Assert.assertTrue("the query never read under a PIT", sawPit);
    assertQueryStopped();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!AsyncPPLTestHelpers.openPits(client()).isEmpty()) {
      Assert.assertTrue(
          "a PIT is left: " + AsyncPPLTestHelpers.openPits(client()), System.nanoTime() < deadline);
      Thread.sleep(100);
    }
    assertNoSearchTask();
  }

  private static void assertTimedOut(
      ResponseException e, String timeout, long startNanos, long timeoutMillis) throws IOException {
    long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    Assert.assertEquals(408, e.getResponse().getStatusLine().getStatusCode());
    JSONObject error =
        new JSONObject(getResponseBody(e.getResponse(), true)).getJSONObject("error");
    Assert.assertEquals("QueryTimeoutException", error.getString("type"));
    Assert.assertEquals(
        error.toString(), "Query execution timed out after " + timeout, error.getString("reason"));
    Assert.assertEquals(error.toString(), "UNKNOWN", error.getString("code"));
    Assert.assertTrue(
        "answered after " + tookMillis + " ms",
        tookMillis >= timeoutMillis && tookMillis < timeoutMillis + ANSWER_SLACK_MILLIS);
  }

  @Test
  public void tasksCancelStopsPlanningWith500() throws Exception {
    CompletableFuture<Response> answer = send(PLANNING_HEAVY_QUERY);
    awaitBusyWorker();

    client().performRequest(new Request("POST", "/_tasks/_cancel?actions=" + PPLQueryAction.NAME));
    ResponseException e = answer(answer, ANSWER_WITHIN_SECONDS);

    Assert.assertEquals(500, e.getResponse().getStatusLine().getStatusCode());
    JSONObject error =
        new JSONObject(getResponseBody(e.getResponse(), true)).getJSONObject("error");
    Assert.assertEquals("TaskCancelledException", error.getString("type"));
    Assert.assertEquals(
        error.toString(), "The task is cancelled: by user request", error.getString("reason"));
    Assert.assertEquals(error.toString(), "UNKNOWN", error.getString("code"));
    assertQueryStopped();
  }

  @Test
  public void closingTheConnectionStopsPlanning() throws Exception {
    send(PLANNING_HEAVY_QUERY);
    awaitBusyWorker();

    pending.cancel();

    assertQueryStopped();
  }

  /** Deleting an asynchronous query stops its planning. */
  @Test
  public void deletingAnAsyncQueryStopsItsPlanning() throws Exception {
    String id =
        AsyncPPLTestHelpers.submitForId(
            client(), new JSONObject().put("query", PLANNING_HEAVY_QUERY));
    awaitBusyWorker();

    AsyncPPLTestHelpers.deleteAsyncQuery(client(), id);

    assertQueryStopped();
  }

  @Test
  public void tasksCancelStopsAJoinWhileItProcessesRowsWith500() throws Exception {
    CompletableFuture<Response> answer = send(PROCESSING_HEAVY_QUERY);
    awaitBusyWorker();
    // By now the join and the aggregation are processing rows.
    Thread.sleep(5_000);
    assertNoSearchTask();
    Assert.assertFalse("the query ended before the cancel", answer.isDone());

    client().performRequest(new Request("POST", "/_tasks/_cancel?actions=" + PPLQueryAction.NAME));
    ResponseException e = answer(answer, ROWS_ANSWER_WITHIN_SECONDS);

    Assert.assertEquals(500, e.getResponse().getStatusLine().getStatusCode());
    JSONObject error =
        new JSONObject(getResponseBody(e.getResponse(), true)).getJSONObject("error");
    Assert.assertEquals("TaskCancelledException", error.getString("type"));
    assertQueryStopped();
  }

  private CompletableFuture<Response> send(String query) {
    return send("/_plugins/_ppl", query(query));
  }

  private static JSONObject query(String query) {
    return new JSONObject().put("query", query);
  }

  private CompletableFuture<Response> send(String endpoint, JSONObject body) {
    Request request = new Request("POST", endpoint);
    request.setJsonEntity(body.toString());
    CompletableFuture<Response> answer = new CompletableFuture<>();
    pending =
        client()
            .performRequestAsync(
                request,
                new ResponseListener() {
                  @Override
                  public void onSuccess(Response response) {
                    answer.complete(response);
                  }

                  @Override
                  public void onFailure(Exception exception) {
                    answer.completeExceptionally(exception);
                  }
                });
    return answer;
  }

  /** The error the query was answered with, failing if it took longer than {@code seconds}. */
  private static ResponseException answer(CompletableFuture<Response> answer, long seconds)
      throws InterruptedException {
    try {
      Response response = answer.get(seconds, TimeUnit.SECONDS);
      throw new AssertionError("expected an error, got " + response.getStatusLine());
    } catch (TimeoutException e) {
      throw new AssertionError("no answer within " + seconds + " s");
    } catch (ExecutionException e) {
      if (e.getCause() instanceof ResponseException responseException) {
        return responseException;
      }
      throw new AssertionError("unexpected failure", e.getCause());
    }
  }

  private int pplTaskCount() throws IOException {
    return taskCount(PPLQueryAction.NAME);
  }

  private int taskCount(String actions) throws IOException {
    Response response = client().performRequest(new Request("GET", "/_tasks?actions=" + actions));
    JSONObject nodes = new JSONObject(getResponseBody(response, true)).getJSONObject("nodes");
    int count = 0;
    for (String node : nodes.keySet()) {
      count += nodes.getJSONObject(node).getJSONObject("tasks").length();
    }
    return count;
  }

  private int activeSqlWorkers() throws IOException {
    Response response =
        client()
            .performRequest(
                new Request(
                    "GET", "/_cat/thread_pool/sql-worker,sql-complex-worker?h=active&format=json"));
    JSONArray pools = new JSONArray(getResponseBody(response, true));
    int active = 0;
    for (int i = 0; i < pools.length(); i++) {
      active += pools.getJSONObject(i).getInt("active");
    }
    return active;
  }

  /** Waits until a query runs on an SQL worker thread. */
  private void awaitBusyWorker() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (activeSqlWorkers() == 0) {
      Assert.assertTrue("the query never reached a worker", System.nanoTime() < deadline);
      Thread.sleep(50);
    }
    // Let the query reach planning.
    Thread.sleep(500);
  }

  /** Fails unless the query stopped: the SQL workers go idle and no PPL task is left. */
  private void assertQueryStopped() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (activeSqlWorkers() != 0 || pplTaskCount() != 0) {
      Assert.assertTrue("the query is still running", System.nanoTime() < deadline);
      Thread.sleep(100);
    }
  }

  private void assertNoSearchTask() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (taskCount("indices:data/read/search*") != 0) {
      Assert.assertTrue("a search task is left", System.nanoTime() < deadline);
      Thread.sleep(100);
    }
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
