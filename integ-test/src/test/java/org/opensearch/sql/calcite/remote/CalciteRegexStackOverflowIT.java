/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestUtils.getResponseBody;

import java.io.IOException;
import org.hamcrest.Matchers;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.ppl.PPLIntegTestCase;

/**
 * End-to-end checks that a query which overflows the stack, in a regex on a long field value or
 * while the query is prepared, fails only that query with a 400, and the node keeps serving
 * requests.
 */
public class CalciteRegexStackOverflowIT extends PPLIntegTestCase {
  private static final String INDEX = "regex_stack_overflow";

  // An alternation inside a repeated group recurses once per input character in java.util.regex.
  private static final String PATTERN = "(.|\\\\n)*";

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
    createLongValueIndex();
  }

  /** One document whose 130000-char value is far past the length that overflows the stack. */
  private void createLongValueIndex() throws IOException {
    try {
      client().performRequest(new Request("DELETE", "/" + INDEX));
    } catch (ResponseException e) {
      // index doesn't exist yet, fine
    }
    Request createIndex = new Request("PUT", "/" + INDEX);
    createIndex.setJsonEntity(
        "{\"settings\": {\"number_of_shards\": 1, \"number_of_replicas\": 0},"
            + "\"mappings\": {\"properties\": {\"msg\": {\"type\": \"text\"},"
            + " \"n\": {\"type\": \"integer\"}}}}");
    client().performRequest(createIndex);
    String longValue = "a\\n".repeat(65000);
    Request bulk = new Request("POST", "/" + INDEX + "/_bulk?refresh=true");
    bulk.setJsonEntity(
        "{\"index\":{\"_id\":\"1\"}}\n" + "{\"n\": 1, \"msg\": \"" + longValue + "\"}\n");
    client().performRequest(bulk);
  }

  /** Pushed down as a script query and run on a search thread. */
  @Test
  public void testWhereRegexpMatchIsRejectedAndNodeStaysUp() throws IOException {
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format(
                "source=%s | where regexp_match(msg, '%s') | fields msg", INDEX, PATTERN));
    assertThat(e.getMessage(), Matchers.containsString("recursed too deeply"));
  }

  /** Evaluated after the fetch on the SQL worker thread. */
  @Test
  public void testEvalReplaceIsRejectedAndNodeStaysUp() throws IOException {
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format(
                "source=%s | eval x=replace(msg, '%s', 'z') | fields x | head 1", INDEX, PATTERN));
    assertRecursionAbortedError(e);
  }

  /** Evaluated on the complex worker thread pool. */
  @Test
  public void testParseIsRejectedAndNodeStaysUp() throws IOException {
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format("source=%s | parse msg '(?<c>%s)' | head 1", INDEX, PATTERN));
    assertRecursionAbortedError(e);
  }

  /** Grouped on an evaluated value: pushed down as a script aggregation unless pushdown is off. */
  @Test
  public void testStatsByRegexpMatchIsRejectedAndNodeStaysUp() throws IOException {
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format(
                "source=%s | eval m=regexp_match(msg, '%s') | stats count() by m", INDEX, PATTERN));
    assertThat(e.getMessage(), Matchers.containsString("recursed too deeply"));
  }

  /** Overflows building the AST, or meets the AST depth limit first once the JIT has warmed up. */
  @Test
  public void testLongSumChainIsRejectedAndNodeStaysUp() throws IOException {
    assertPrepareRejected(
        assertRejectedAndNodeStaysUp(
            String.format("source=%s | where n%s > 0", INDEX, " + n".repeat(1999))));
  }

  /** Overflows building the AST, or meets the AST depth limit first once the JIT has warmed up. */
  @Test
  public void testDeeplyNestedFunctionCallIsRejectedAndNodeStaysUp() throws IOException {
    assertPrepareRejected(
        assertRejectedAndNodeStaysUp(
            String.format(
                "source=%s | eval a=%sn%s | fields a",
                INDEX, "abs(".repeat(300), ")".repeat(300))));
  }

  /** With the depth limit off, a long chain always overflows building the AST. */
  @Test
  public void testSumChainPastTheStackIsRejectedAndNodeStaysUp() throws IOException {
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.MAX_EXPRESSION_DEPTH.getKeyValue(), "0"));
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format("source=%s | where n%s > 0", INDEX, " + n".repeat(19999)));
    assertRecursionAbortedError(e);
  }

  /** Overflows anonymizing the query for the log, before it is planned. */
  @Test
  public void testLongCommandChainIsRejectedAndNodeStaysUp() throws IOException {
    ResponseException e =
        assertRejectedAndNodeStaysUp(
            String.format("source=%s%s", INDEX, " | convert auto(n)".repeat(8192)));
    assertRecursionAbortedError(e);
  }

  @After
  public void resetDepthSetting() throws IOException {
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.MAX_EXPRESSION_DEPTH.getKeyValue(), null));
  }

  private ResponseException assertRejectedAndNodeStaysUp(String query) throws IOException {
    ResponseException e = expectThrows(ResponseException.class, () -> executeQuery(query));
    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());

    JSONObject result = executeQuery(String.format("source=%s | stats count()", INDEX));
    assertEquals(1, result.getJSONArray("datarows").getJSONArray(0).getInt(0));
    return e;
  }

  private void assertPrepareRejected(ResponseException e) throws IOException {
    JSONObject error = new JSONObject(getResponseBody(e.getResponse())).getJSONObject("error");
    assertEquals("IllegalArgumentException", error.getString("type"));
    assertThat(
        error.getString("details"),
        Matchers.anyOf(
            Matchers.containsString("recursed too deeply"),
            Matchers.containsString("Expression nesting depth exceeds")));
  }

  private void assertRecursionAbortedError(ResponseException e) throws IOException {
    JSONObject error = new JSONObject(getResponseBody(e.getResponse())).getJSONObject("error");
    assertEquals("IllegalArgumentException", error.getString("type"));
    assertThat(error.getString("details"), Matchers.containsString("recursed too deeply"));
  }
}
