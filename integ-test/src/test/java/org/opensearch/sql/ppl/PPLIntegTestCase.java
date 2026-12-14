/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestUtils.getResponseBody;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_ACCOUNT;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_ACCOUNT_EXTENDED;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK_EXTENDED;
import static org.opensearch.sql.plugin.rest.RestPPLQueryAction.QUERY_API_ENDPOINT;

import com.google.common.io.Resources;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONException;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.common.collect.MapBuilder;
import org.opensearch.sql.ast.statement.ExplainMode;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.setting.Settings.Key;
import org.opensearch.sql.legacy.SQLIntegTestCase;
import org.opensearch.sql.legacy.TestUtils;
import org.opensearch.sql.protocol.response.format.Format;
import org.opensearch.sql.util.RetryProcessor;

/** OpenSearch Rest integration test base for PPL testing. */
public abstract class PPLIntegTestCase extends SQLIntegTestCase {
  private static final String BWC_EXPLAIN_API_ENDPOINT = "/_plugins/_ppl/_explain?format=%s";
  private static final String EXPLAIN_API_ENDPOINT = "/_plugins/_ppl/_explain?format=%s&mode=%s";
  private static final Logger LOG = LogManager.getLogger();
  @Rule public final RetryProcessor retryProcessor = new RetryProcessor();
  public static final Integer DEFAULT_SUBSEARCH_MAXOUT = 10000;
  public static final Integer DEFAULT_JOIN_SUBSEARCH_MAXOUT = 50000;
  private boolean subsearchMaxOutDirty;
  private boolean joinSubsearchMaxOutDirty;

  @Override
  protected void init() throws Exception {
    super.init();
    updatePushdownSettings();
    disableCalcite(); // calcite is enabled by default from 3.3.0
  }

  /**
   * Returns {@code true} when the suite was started with {@code
   * -Dtests.analytics.parquet_indices=true}. Use this to branch test assertions that depend on the
   * execution backend — when this flag is on, every test-created index is composite/parquet, which
   * makes {@code RestUnifiedQueryAction.isAnalyticsIndex} (post-#5432) route every query to the
   * analytics-engine backend (DataFusion) instead of the Calcite enumerable / DSL-pushdown backend.
   * DataFusion follows different ordering and null-bucket semantics than the legacy V2 and
   * Calcite-DSL paths.
   */
  public static boolean isAnalyticsParquetIndicesEnabled() {
    return TestUtils.AnalyticsIndexConfig.isEnabled();
  }

  protected JSONObject executeQuery(String query) throws IOException {
    return jsonify(executeQueryToString(query));
  }

  /** As {@link #executeQuery(String)}, expecting {@code status}, e.g. 206 for a partial result. */
  protected JSONObject executeQuery(String query, int status) throws IOException {
    return jsonify(executeQueryToString(query, status));
  }

  protected String executeQueryToString(String query) throws IOException {
    return executeQueryToString(query, 200);
  }

  protected String executeQueryToString(String query, int status) throws IOException {
    Response response = client().performRequest(buildRequest(query, QUERY_API_ENDPOINT));
    Assert.assertEquals(status, response.getStatusLine().getStatusCode());
    return getResponseBody(response, true);
  }

  /** Deprecated, use {@link #explainQueryYaml(String)} */
  @Deprecated
  protected String explainQueryToString(String query) throws IOException {
    return explainQueryToString(query, ExplainMode.STANDARD);
  }

  protected String explainQueryYaml(String query) throws IOException {
    return explainQueryYaml(query, ExplainMode.STANDARD);
  }

  protected String explainQueryYaml(String query, ExplainMode mode) throws IOException {
    return explainQuery(query, Format.YAML, mode);
  }

  protected String explainQueryYaml(String query, String highlightJson) throws IOException {
    Request request =
        buildRequestWithHighlight(
            query,
            String.format(EXPLAIN_API_ENDPOINT, Format.YAML, ExplainMode.STANDARD),
            highlightJson);
    Response response = client().performRequest(request);
    Assert.assertEquals(200, response.getStatusLine().getStatusCode());
    return getResponseBody(response, true);
  }

  protected String explainQueryToString(String query, ExplainMode mode) throws IOException {
    return explainQuery(query, Format.JSON, mode).replace("\\r\\n", "\\n");
  }

  protected String explainQuery(String query, Format format, ExplainMode mode) throws IOException {
    Response response =
        client()
            .performRequest(buildRequest(query, String.format(EXPLAIN_API_ENDPOINT, format, mode)));
    Assert.assertEquals(200, response.getStatusLine().getStatusCode());
    return getResponseBody(response, true);
  }

  protected String explainQueryToStringBWC(String query, Format format) throws IOException {
    Response response =
        client()
            .performRequest(buildRequest(query, String.format(BWC_EXPLAIN_API_ENDPOINT, format)));
    Assert.assertEquals(200, response.getStatusLine().getStatusCode());
    return getResponseBody(response, true).replace("\\r\\n", "\\n");
  }

  protected String executeCsvQuery(String query, boolean sanitize) throws IOException {
    Request request =
        buildRequest(
            query,
            QUERY_API_ENDPOINT + String.format(Locale.ROOT, "?format=csv&sanitize=%b", sanitize));
    Response response = client().performRequest(request);
    Assert.assertEquals(200, response.getStatusLine().getStatusCode());
    return getResponseBody(response, true);
  }

  protected String executeCsvQuery(String query) throws IOException {
    return executeCsvQuery(query, true);
  }

  protected void verifyExplainException(String query, String expectedErrorMessage) {
    ResponseException e = assertThrows(ResponseException.class, () -> explainQueryToString(query));
    try {
      String responseBody = getResponseBody(e.getResponse(), true);
      JSONObject errorResponse = new JSONObject(responseBody);
      String actualErrorMessage = errorResponse.getJSONObject("error").getString("details");
      assertEquals(expectedErrorMessage, actualErrorMessage);
    } catch (IOException | JSONException ex) {
      throw new RuntimeException("Failed to parse error response", ex);
    }
  }

  protected static String source(String index, String query) {
    return String.format("source=%s | %s", index, query);
  }

  // Maps each base index to its extended counterpart with synthetic rows.
  private static final Map<String, String> INDEX_VIEWS =
      Map.of(
          TEST_INDEX_ACCOUNT, TEST_INDEX_ACCOUNT_EXTENDED,
          TEST_INDEX_BANK, TEST_INDEX_BANK_EXTENDED);

  /**
   * Returns a WHERE-prefix view source string over an extended index. The extended index is
   * expected to contain all rows from the base index with {@code "_is_real":true}, plus additional
   * synthetic rows with {@code "_is_real":false}. Use this as a drop-in replacement for {@code
   * "source=<index>"} in parameterized tests to verify commands work correctly when preceded by a
   * {@code where} filter.
   */
  protected static String sourceView(String extendedIndex) {
    return String.format("source=%s | where _is_real | fields - _is_real", extendedIndex);
  }

  /**
   * Returns a stream of parameterized source strings for the given base index: a direct source and,
   * if an extended view is registered in {@link #INDEX_VIEWS}, a WHERE-prefix view over it. New
   * views can be added by updating {@link #INDEX_VIEWS} without changing individual test files.
   */
  protected static Stream<String> sourceViews(String baseIndex) {
    String extendedIndex = INDEX_VIEWS.get(baseIndex);
    return extendedIndex != null
        ? Stream.of(String.format("source=%s", baseIndex), sourceView(extendedIndex))
        : Stream.of(String.format("source=%s", baseIndex));
  }

  protected void timing(MapBuilder<String, Long> builder, String query, String ppl)
      throws IOException {
    executeQuery(ppl); // warm-up
    long start = System.currentTimeMillis();
    executeQuery(ppl);
    long duration = System.currentTimeMillis() - start;
    builder.put(query, duration);
  }

  protected void failWithMessage(String query, String message) {
    try {
      client().performRequest(buildRequest(query, QUERY_API_ENDPOINT));
    } catch (IOException e) {
      Assert.assertTrue(e.getMessage().contains(message));
    }
  }

  protected Request buildRequest(String query, String endpoint) {
    Request request = new Request("POST", endpoint);
    request.setJsonEntity(buildJsonBody(query, endpoint));

    RequestOptions.Builder restOptionsBuilder = RequestOptions.DEFAULT.toBuilder();
    restOptionsBuilder.addHeader("Content-Type", "application/json");
    request.setOptions(restOptionsBuilder);
    return request;
  }

  /**
   * Builds the JSON body for {@code POST /_plugins/_ppl}. When the system property {@code
   * test.ppl.wait_for_completion_timeout} is set (e.g. {@code "60s"}), injects {@code
   * wait_for_completion_timeout} into the body so every existing PPL IT exercises the async submit
   * path. The injection is skipped for {@code /_explain} and {@code /_analyze} endpoints (they hit
   * the sync-only gate and would fail with 400).
   *
   * <p>Formatting matches the original raw-{@code String.format} path exactly — tests pass query
   * strings whose embedded quotes are Java-escaped to be inserted verbatim into the JSON stream
   * (i.e. pre-formatted as JSON content). {@link org.json.JSONObject#put} would double-escape and
   * break those queries.
   */
  private static String buildJsonBody(String query, String endpoint) {
    String asyncWait = System.getProperty("test.ppl.wait_for_completion_timeout", "");
    boolean asyncEligible =
        !asyncWait.isEmpty() && !endpoint.contains("/_explain") && !endpoint.contains("/_analyze");
    if (asyncEligible) {
      return String.format(
          Locale.ROOT,
          "{\n  \"query\": \"%s\",\n  \"wait_for_completion_timeout\": \"%s\"\n}",
          query,
          asyncWait);
    }
    return String.format(Locale.ROOT, "{\n" + "  \"query\": \"%s\"\n" + "}", query);
  }

  protected Request buildRequestWithHighlight(String query, String endpoint, String highlightJson) {
    Request request = new Request("POST", endpoint);
    request.setJsonEntity(
        String.format(
            Locale.ROOT, "{\n  \"query\": \"%s\",\n  \"highlight\": %s\n}", query, highlightJson));

    RequestOptions.Builder restOptionsBuilder = RequestOptions.DEFAULT.toBuilder();
    restOptionsBuilder.addHeader("Content-Type", "application/json");
    request.setOptions(restOptionsBuilder);
    return request;
  }

  protected static JSONObject updateClusterSettings(ClusterSetting setting) throws IOException {
    Request request = new Request("PUT", "/_cluster/settings");
    String persistentSetting =
        String.format(
            Locale.ROOT, "{\"%s\": {\"%s\": %s}}", setting.type, setting.name, setting.value);
    request.setJsonEntity(persistentSetting);
    RequestOptions.Builder restOptionsBuilder = RequestOptions.DEFAULT.toBuilder();
    restOptionsBuilder.addHeader("Content-Type", "application/json");
    request.setOptions(restOptionsBuilder);
    return new JSONObject(executeRequest(request));
  }

  protected static class ClusterSetting {
    private final String type;
    private final String name;
    private final String value;

    public ClusterSetting(String type, String name, String value) {
      this.type = type;
      this.name = name;
      this.value = (value == null) ? "null" : ("\"" + value + "\"");
    }

    SQLIntegTestCase.ClusterSetting nullify() {
      return new SQLIntegTestCase.ClusterSetting(type, name, null);
    }

    @Override
    public String toString() {
      return String.format("ClusterSetting{type='%s', path='%s', value'%s'}", type, name, value);
    }
  }

  protected JSONObject jsonify(String text) {
    try {
      return new JSONObject(text);
    } catch (JSONException e) {
      throw new IllegalStateException(String.format("Failed to transform %s to JSON format", text));
    }
  }

  protected static boolean isCalciteEnabled() throws IOException {
    return Boolean.parseBoolean(
        getClusterSetting(Settings.Key.CALCITE_ENGINE_ENABLED.getKeyValue(), "persistent"));
  }

  public static void enableCalcite() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "persistent", Settings.Key.CALCITE_ENGINE_ENABLED.getKeyValue(), "true"));
  }

  public static void disableCalcite() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "persistent", Settings.Key.CALCITE_ENGINE_ENABLED.getKeyValue(), "false"));
  }

  public static void withCalciteEnabled(Runnable f) throws IOException {
    boolean isCalciteEnabled = isCalciteEnabled();
    if (isCalciteEnabled) f.run();
    else {
      try {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting(
                "persistent", Key.CALCITE_ENGINE_ENABLED.getKeyValue(), "true"));
        f.run();
      } finally {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting(
                "persistent", Settings.Key.CALCITE_ENGINE_ENABLED.getKeyValue(), "false"));
      }
    }
  }

  public static void allowCalciteFallback() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "persistent", Settings.Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(), "true"));
    LOG.info("{} enabled", Settings.Key.CALCITE_FALLBACK_ALLOWED.name());
  }

  public static void disallowCalciteFallback() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "persistent", Settings.Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(), "false"));
    LOG.info("{} disabled", Settings.Key.CALCITE_FALLBACK_ALLOWED.name());
  }

  protected static boolean isFallbackEnabled() throws IOException {
    return Boolean.parseBoolean(
        getClusterSetting(Settings.Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(), "persistent"));
  }

  public static void withFallbackEnabled(Runnable f, String msg) throws IOException {
    LOG.info("Need fallback to v2 due to {}", msg);
    boolean isFallbackEnabled = isFallbackEnabled();
    if (isFallbackEnabled) f.run();
    else {
      try {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting(
                "persistent", Settings.Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(), "true"));
        LOG.info(
            "Set {} to enabled and run the test", Settings.Key.CALCITE_FALLBACK_ALLOWED.name());
        f.run();
      } finally {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting(
                "persistent", Settings.Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(), "false"));
        LOG.info("Reset {} back to disabled", Settings.Key.CALCITE_FALLBACK_ALLOWED.name());
      }
    }
  }

  public static void supportAllJoinTypes() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "persistent", Key.CALCITE_SUPPORT_ALL_JOIN_TYPES.getKeyValue(), "true"));
  }

  public static void withSettings(Key setting, String value, Runnable f) throws IOException {
    String originalValue = getClusterSetting(setting.getKeyValue(), "transient");
    if (originalValue.equals(value)) f.run();
    else {
      try {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting("transient", setting.getKeyValue(), value));
        LOG.info("Set {} to {} and run the test", setting.name(), value);
        f.run();
      } finally {
        updateClusterSettings(
            new SQLIntegTestCase.ClusterSetting("transient", setting.getKeyValue(), originalValue));
        LOG.info("Reset {} back to {}", setting.name(), originalValue);
      }
    }
  }

  protected boolean isStandaloneTest() {
    return false; // Override this method in subclasses if needed
  }

  /**
   * assertThrows by replacing the expected throwable with {@link ResponseException} if the test is
   * not a standalone test.
   *
   * <p>In remote tests, the expected exception is always {@link ResponseException}, while in
   * standalone tests, the underlying exception can be retrieved.
   *
   * @param expectedThrowable the expected throwable type if the test is standalone
   * @param runnable the runnable that is expected to throw the exception
   * @return the thrown exception
   */
  public Throwable assertThrowsWithReplace(
      Class<? extends Throwable> expectedThrowable, org.junit.function.ThrowingRunnable runnable) {
    Class<? extends Throwable> expectedWithReplace;
    if (isStandaloneTest()) {
      expectedWithReplace = expectedThrowable;
    } else {
      expectedWithReplace = ResponseException.class;
    }
    return assertThrows(expectedWithReplace, runnable);
  }

  public static class GlobalPushdownConfig {
    /** Whether the global pushdown is enabled or not. Enable by default. */
    public static boolean enabled = true;
  }

  /**
   * We check pushdown disabled instead enabled because enabled is the default value of pushdown
   * config whatever calcite is enabled or not.
   */
  public boolean isPushdownDisabled() throws IOException {
    return isCalciteEnabled()
        && !Boolean.parseBoolean(
            getClusterSetting(Settings.Key.CALCITE_PUSHDOWN_ENABLED.getKeyValue(), "transient"));
  }

  protected void enabledOnlyWhenPushdownIsEnabled() throws IOException {
    Assume.assumeTrue("This test is only for when push down is enabled", !isPushdownDisabled());
  }

  protected void enabledOnlyWhenPushdownIsDisabled() throws IOException {
    Assume.assumeTrue("This test is only for when push down is disabled", isPushdownDisabled());
  }

  public void updatePushdownSettings() throws IOException {
    String pushdownEnabled = String.valueOf(GlobalPushdownConfig.enabled);
    assert !pushdownEnabled.isBlank() : "Pushdown enabled setting cannot be empty";
    if (isPushdownDisabled() == GlobalPushdownConfig.enabled) {
      LOG.info(
          "Updating {} to {}",
          Settings.Key.CALCITE_PUSHDOWN_ENABLED.getKeyValue(),
          GlobalPushdownConfig.enabled);
      updateClusterSettings(
          new SQLIntegTestCase.ClusterSetting(
              "transient",
              Settings.Key.CALCITE_PUSHDOWN_ENABLED.getKeyValue(),
              String.valueOf(GlobalPushdownConfig.enabled)));
    }
  }

  protected void setSubsearchMaxOut(Integer limit) throws IOException {
    subsearchMaxOutDirty = true;
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "transient", Key.PPL_SUBSEARCH_MAXOUT.getKeyValue(), limit.toString()));
  }

  protected void resetSubsearchMaxOut() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "transient",
            Settings.Key.PPL_SUBSEARCH_MAXOUT.getKeyValue(),
            DEFAULT_SUBSEARCH_MAXOUT.toString()));
    subsearchMaxOutDirty = false;
  }

  protected void setJoinSubsearchMaxOut(Integer limit) throws IOException {
    joinSubsearchMaxOutDirty = true;
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "transient", Key.PPL_JOIN_SUBSEARCH_MAXOUT.getKeyValue(), limit.toString()));
  }

  protected void resetJoinSubsearchMaxOut() throws IOException {
    updateClusterSettings(
        new SQLIntegTestCase.ClusterSetting(
            "transient",
            Settings.Key.PPL_JOIN_SUBSEARCH_MAXOUT.getKeyValue(),
            DEFAULT_JOIN_SUBSEARCH_MAXOUT.toString()));
    joinSubsearchMaxOutDirty = false;
  }

  @After
  public void resetModifiedSubsearchSettings() throws IOException {
    IOException failure = null;
    try {
      if (subsearchMaxOutDirty) {
        resetSubsearchMaxOut();
      }
    } catch (IOException e) {
      failure = e;
    }

    try {
      if (joinSubsearchMaxOutDirty) {
        resetJoinSubsearchMaxOut();
      }
    } catch (IOException e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    }

    if (failure != null) {
      throw failure;
    }
  }

  /**
   * Sanitizes the PPL query by removing block comments and replacing new lines with spaces.
   *
   * @param ppl the PPL query string
   * @return the sanitized PPL query string
   */
  protected static String sanitize(String ppl) {
    String withoutComments = ppl.replaceAll("(?s)/\\*.*?\\*/", "");
    return withoutComments.replaceAll("\\r\\n", " ").replaceAll("\\n", " ").trim();
  }

  // Utility methods

  /**
   * Load a file from the resources directory and return its content as a String.
   *
   * @param filename the name of the file to load
   * @return the content of the file as a String
   */
  protected static String loadFromFile(String filename) {
    try {
      URI uri = Resources.getResource(filename).toURI();
      return new String(Files.readAllBytes(Paths.get(uri)));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  protected String loadExpectedPlan(String fileName) throws IOException {
    String prefix;
    if (isCalciteEnabled()) {
      if (isPushdownDisabled()) {
        prefix = "expectedOutput/calcite_no_pushdown/";
      } else {
        prefix = "expectedOutput/calcite/";
      }
    } else {
      prefix = "expectedOutput/ppl/";
    }
    return loadFromFile(prefix + fileName);
  }
}
