/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.legacy.plugin;

import static org.opensearch.core.rest.RestStatus.OK;

import com.alibaba.druid.sql.parser.ParserException;
import com.google.common.collect.ImmutableList;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchException;
import org.opensearch.common.inject.Injector;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.sql.common.antlr.AstBuildGuard;
import org.opensearch.sql.common.antlr.SyntaxCheckException;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.utils.QueryContext;
import org.opensearch.sql.exception.ExpressionEvaluationException;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.legacy.antlr.OpenSearchLegacySqlAnalyzer;
import org.opensearch.sql.legacy.antlr.SqlAnalysisConfig;
import org.opensearch.sql.legacy.antlr.SqlAnalysisException;
import org.opensearch.sql.legacy.antlr.semantic.types.Type;
import org.opensearch.sql.legacy.cursor.CursorType;
import org.opensearch.sql.legacy.domain.ColumnTypeProvider;
import org.opensearch.sql.legacy.domain.QueryActionRequest;
import org.opensearch.sql.legacy.esdomain.LocalClusterState;
import org.opensearch.sql.legacy.exception.SQLFeatureDisabledException;
import org.opensearch.sql.legacy.exception.SqlParseException;
import org.opensearch.sql.legacy.executor.ActionRequestRestExecutorFactory;
import org.opensearch.sql.legacy.executor.Format;
import org.opensearch.sql.legacy.executor.RestExecutor;
import org.opensearch.sql.legacy.executor.cursor.CursorActionRequestRestExecutorFactory;
import org.opensearch.sql.legacy.executor.cursor.CursorAsyncRestExecutor;
import org.opensearch.sql.legacy.executor.format.ErrorMessageFactory;
import org.opensearch.sql.legacy.metrics.LatencyMetricName;
import org.opensearch.sql.legacy.metrics.MetricName;
import org.opensearch.sql.legacy.metrics.Metrics;
import org.opensearch.sql.legacy.metrics.QueryLatencyMetrics;
import org.opensearch.sql.legacy.query.QueryAction;
import org.opensearch.sql.legacy.request.SqlRequest;
import org.opensearch.sql.legacy.request.SqlRequestFactory;
import org.opensearch.sql.legacy.request.SqlRequestParam;
import org.opensearch.sql.legacy.rewriter.matchtoterm.VerificationException;
import org.opensearch.sql.legacy.utils.JsonPrettyFormatter;
import org.opensearch.sql.legacy.utils.OpenSearchFailures;
import org.opensearch.sql.legacy.utils.QueryDataAnonymizer;
import org.opensearch.sql.sql.domain.SQLQueryRequest;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.node.NodeClient;

public class RestSqlAction extends BaseRestHandler {

  private static final Logger LOG = LogManager.getLogger(RestSqlAction.class);

  private final boolean allowExplicitIndex;

  private static final Predicate<String> CONTAINS_SUBQUERY =
      Pattern.compile("\\(\\s*select ").asPredicate();

  /** API endpoint path */
  public static final String QUERY_API_ENDPOINT = "/_plugins/_sql";

  public static final String EXPLAIN_API_ENDPOINT = QUERY_API_ENDPOINT + "/_explain";
  public static final String CURSOR_CLOSE_ENDPOINT = QUERY_API_ENDPOINT + "/close";

  /** New SQL query request handler. */
  private final RestSQLQueryAction newSqlQueryHandler;

  /**
   * Analytics router. Called before the normal SQL engine. Accepts the request and channel, returns
   * {@code true} if it handled the request (analytics index), {@code false} to fall through to
   * normal SQL engine.
   */
  private final BiFunction<SQLQueryRequest, RestChannel, Boolean> analyticsRouter;

  public RestSqlAction(
      Settings settings,
      Injector injector,
      BiFunction<SQLQueryRequest, RestChannel, Boolean> analyticsRouter) {
    super();
    this.allowExplicitIndex = MULTI_ALLOW_EXPLICIT_INDEX.get(settings);
    this.newSqlQueryHandler = new RestSQLQueryAction(injector);
    this.analyticsRouter = analyticsRouter;
  }

  @Override
  public List<Route> routes() {
    return ImmutableList.of(
        new Route(RestRequest.Method.POST, QUERY_API_ENDPOINT),
        new Route(RestRequest.Method.POST, EXPLAIN_API_ENDPOINT),
        new Route(RestRequest.Method.POST, CURSOR_CLOSE_ENDPOINT));
  }

  @Override
  public String getName() {
    return "sql_action";
  }

  @Override
  protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
    Metrics.getInstance().getNumericalMetric(MetricName.REQ_TOTAL).increment();
    Metrics.getInstance().getNumericalMetric(MetricName.REQ_COUNT_TOTAL).increment();

    // Explain and cursor close don't execute a query; keep them out of latency stats.
    if (isExplainRequest(request) || request.path().endsWith("/close")) {
      return prepareQueryRequest(request, client);
    }
    // Time every query execution path (V2, legacy fallback, cursor, analytics) at the channel.
    RestChannelConsumer consumer = prepareQueryRequest(request, client);
    return channel ->
        consumer.accept(QueryLatencyMetrics.timedChannel(channel, LatencyMetricName.SQL));
  }

  private RestChannelConsumer prepareQueryRequest(RestRequest request, NodeClient client) {
    QueryContext.addRequestId();

    try {
      if (!isSQLFeatureEnabled()) {
        throw new SQLFeatureDisabledException(
            "Either plugins.sql.enabled or rest.action.multi.allow_explicit_index setting is"
                + " false");
      }

      final SqlRequest sqlRequest = SqlRequestFactory.getSqlRequest(request);
      if (isLegacyCursor(sqlRequest)) {
        if (isExplainRequest(request)) {
          throw new IllegalArgumentException("Invalid request. Cannot explain cursor");
        } else {
          LOG.info(
              "[{}] Cursor request {}: {}",
              QueryContext.getRequestId(),
              request.uri(),
              sqlRequest.cursor());
          return channel -> handleCursorRequest(request, sqlRequest.cursor(), client, channel);
        }
      }

      LOG.info("[{}] Incoming request {}", QueryContext.getRequestId(), request.uri());

      Format format = resolveFormat(request);

      SQLQueryRequest newSqlRequest =
          new SQLQueryRequest(
              sqlRequest.getJsonContent(),
              sqlRequest.getSql(),
              request.path(),
              request.params(),
              sqlRequest.cursor());

      // Route to analytics engine for non-Lucene (e.g., Parquet-backed) indices.
      // The router returns true and sends the response directly if it handled the request.
      final SQLQueryRequest finalRequest = newSqlRequest;
      return channel -> {
        if (!analyticsRouter.apply(finalRequest, channel)) {
          delegateToV2Engine(request, client, sqlRequest, finalRequest, format, channel);
        }
      };
    } catch (Exception e) {
      return channel -> handleException(channel, e);
    }
  }

  /** Delegate a SQL query to the V2 engine with legacy fallback. */
  private void delegateToV2Engine(
      RestRequest request,
      NodeClient client,
      SqlRequest sqlRequest,
      SQLQueryRequest sqlQueryRequest,
      Format format,
      RestChannel channel) {
    try {
      newSqlQueryHandler
          .prepareRequest(
              sqlQueryRequest,
              (restChannel, exception) -> {
                try {
                  // The legacy (Druid) parse below runs recursive-descent and would exit the node
                  // on a deeply nested query; reject it first, honouring the same setting the V2
                  // parsers use. Thrown IllegalArgumentException is handled as a client error
                  // below.
                  Integer maxNesting =
                      LocalClusterState.state()
                          .getSettingValue(
                              org.opensearch.sql.common.setting.Settings.Key.MAX_EXPRESSION_DEPTH);
                  AstBuildGuard.checkNesting(
                      sqlRequest.getSql(),
                      maxNesting == null ? AstBuildGuard.MAX_PARSE_NESTING : maxNesting);
                  if (sqlQueryRequest.isExplainRequest()) {
                    LOG.info(
                        "Request is falling back to old SQL engine due to: "
                            + exception.getMessage());
                  }
                  LOG.info(
                      "[{}] Request {} is not supported and falling back to old SQL engine",
                      QueryContext.getRequestId(),
                      sqlQueryRequest);
                  LOG.info(
                      "Request Query: {}", QueryDataAnonymizer.anonymizeData(sqlRequest.getSql()));
                  QueryAction queryAction = explainRequest(client, sqlRequest, format);
                  executeSqlRequest(request, queryAction, client, restChannel);
                } catch (Exception e) {
                  handleException(restChannel, e);
                }
              },
              RestSqlAction::handleException)
          .accept(channel);
    } catch (Exception e) {
      handleException(channel, e);
    }
  }

  public static void handleException(RestChannel restChannel, Exception exception) {
    RestStatus status = getRestStatus(exception);
    logAndPublishMetrics(status, exception);
    reportError(restChannel, exception, status);
  }

  public static RestStatus getRestStatus(Exception ex) {
    int code = getRawErrorCode(ex);
    return RestStatus.fromCode(code);
  }

  private static int getRawErrorCode(Exception ex) {
    // Recursively unwrap ErrorReport to get to the underlying cause
    if (ex instanceof ErrorReport) {
      return getRawErrorCode(((ErrorReport) ex).getCause());
    }
    if (ex instanceof OpenSearchException) {
      return ((OpenSearchException) ex).status().getStatus();
    }
    // The error body is built from a wrapped OpenSearch failure, so the status comes from it too
    Optional<OpenSearchException> openSearchCause = OpenSearchFailures.findOpenSearchCause(ex);
    if (openSearchCause.isPresent()) {
      return openSearchCause.get().status().getStatus();
    }
    if (isClientError(ex)) {
      return 400;
    }
    return 500;
  }

  /**
   * @param sqlRequest client request
   * @return true if this cursor was generated by the legacy engine, false otherwise.
   */
  static boolean isLegacyCursor(SqlRequest sqlRequest) {
    String cursor = sqlRequest.cursor();
    return cursor != null
        && !cursor.isEmpty()
        && CursorType.getById(cursor.substring(0, 1)) != CursorType.NULL;
  }

  @Override
  protected Set<String> responseParams() {
    Set<String> responseParams = new HashSet<>(super.responseParams());
    responseParams.addAll(
        Arrays.asList(
            "sql", "flat", "separator", "_score", "_type", "_id", "newLine", "format", "sanitize"));
    return responseParams;
  }

  private void handleCursorRequest(
      final RestRequest request,
      final String cursor,
      final Client client,
      final RestChannel channel)
      throws Exception {
    CursorAsyncRestExecutor cursorRestExecutor =
        CursorActionRequestRestExecutorFactory.createExecutor(
            request, cursor, SqlRequestParam.getFormat(request.params()));
    cursorRestExecutor.execute(client, request.params(), channel);
  }

  private static void logAndPublishMetrics(final RestStatus status, final Exception e) {
    OpenSearchFailures.countFailure(status.getStatus());
    if (400 <= status.getStatus() && status.getStatus() < 500) {
      OpenSearchFailures.logFailure(
          LOG,
          Level.ERROR,
          QueryContext.getRequestId() + " Client side error during query execution",
          e);
    } else if (500 <= status.getStatus() && status.getStatus() < 600) {
      LOG.error(QueryContext.getRequestId() + " Server side error during query execution", e);
    } else {
      LOG.warn("Got an exception returning non-error status {}", status, e);
    }
  }

  private static QueryAction explainRequest(
      final NodeClient client, final SqlRequest sqlRequest, Format format)
      throws SQLFeatureNotSupportedException, SqlParseException, SQLFeatureDisabledException {

    ColumnTypeProvider typeProvider = performAnalysis(sqlRequest.getSql());

    final QueryAction queryAction =
        new SearchDao(client)
            .explain(new QueryActionRequest(sqlRequest.getSql(), typeProvider, format));
    queryAction.setSqlRequest(sqlRequest);
    queryAction.setFormat(format);
    queryAction.setColumnTypeProvider(typeProvider);
    return queryAction;
  }

  private void executeSqlRequest(
      final RestRequest request,
      final QueryAction queryAction,
      final Client client,
      final RestChannel channel)
      throws Exception {
    Map<String, String> params = request.params();
    if (isExplainRequest(request)) {
      final String jsonExplanation = queryAction.explain().explain();
      String result;
      if (SqlRequestParam.isPrettyFormat(params)) {
        result = JsonPrettyFormatter.format(jsonExplanation);
      } else {
        result = jsonExplanation;
      }
      channel.sendResponse(new BytesRestResponse(OK, "application/json; charset=UTF-8", result));
    } else {
      RestExecutor restExecutor =
          ActionRequestRestExecutorFactory.createExecutor(SqlRequestParam.getFormat(params));
      // doing this hack because OpenSearch throws exception for un-consumed props
      Map<String, String> additionalParams = new HashMap<>();
      for (String paramName : responseParams()) {
        if (request.hasParam(paramName)) {
          additionalParams.put(paramName, request.param(paramName));
        }
      }
      restExecutor.execute(client, additionalParams, queryAction, channel);
    }
  }

  private static boolean isExplainRequest(final RestRequest request) {
    return request.path().endsWith("/_explain");
  }

  /**
   * Resolve the response {@link Format} for this request.
   *
   * <p>{@code format=json} is accepted for explain requests for backward compatibility: prior to
   * OpenSearch 3.0, {@code ?format=json} was a valid way to request the explain plan (see #4373).
   * It was never a real member of {@link Format} - {@code SqlRequestParam#getFormat} always
   * rejected it - but the explain response body is JSON regardless of this parameter (see {@link
   * #executeSqlRequest}, which calls {@code queryAction.explain().explain()} directly instead of
   * going through a {@link Format}-specific executor), so the parameter can simply be ignored here
   * for explain requests without changing any actual behavior.
   */
  private static Format resolveFormat(final RestRequest request) {
    try {
      return SqlRequestParam.getFormat(request.params());
    } catch (IllegalArgumentException e) {
      if (isExplainRequest(request)
          && "json".equalsIgnoreCase(request.param(SqlRequestParam.QUERY_PARAMS_FORMAT))) {
        return Format.JDBC;
      }
      throw e;
    }
  }

  private static boolean isClientError(Exception e) {
    return e
            instanceof
            NullPointerException // NPE is hard to differentiate but more likely caused by bad query
        || e instanceof SqlParseException
        || e instanceof ParserException
        || e instanceof SQLFeatureNotSupportedException
        || e instanceof SQLFeatureDisabledException
        || e instanceof IllegalArgumentException
        || e instanceof IndexNotFoundException
        || e instanceof VerificationException
        || e instanceof SqlAnalysisException
        || e instanceof SyntaxCheckException
        || e instanceof SemanticCheckException
        || e instanceof ExpressionEvaluationException;
  }

  private static void sendResponse(
      final RestChannel channel, final String message, final RestStatus status) {
    channel.sendResponse(new BytesRestResponse(status, message));
  }

  private static void reportError(
      final RestChannel channel, final Exception e, final RestStatus status) {
    sendResponse(
        channel, ErrorMessageFactory.createErrorMessage(e, status.getStatus()).toString(), status);
  }

  private boolean isSQLFeatureEnabled() {
    boolean isSqlEnabled =
        LocalClusterState.state()
            .getSettingValue(org.opensearch.sql.common.setting.Settings.Key.SQL_ENABLED);
    return allowExplicitIndex && isSqlEnabled;
  }

  private static ColumnTypeProvider performAnalysis(String sql) {
    LocalClusterState clusterState = LocalClusterState.state();
    SqlAnalysisConfig config = new SqlAnalysisConfig(false, false, 200);

    OpenSearchLegacySqlAnalyzer analyzer = new OpenSearchLegacySqlAnalyzer(config);
    Optional<Type> outputColumnType = analyzer.analyze(sql, clusterState);
    if (outputColumnType.isPresent()) {
      return new ColumnTypeProvider(outputColumnType.get());
    } else {
      return new ColumnTypeProvider();
    }
  }
}
