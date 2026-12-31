/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.executor.ExecutionEngine.QueryResponse;
import static org.opensearch.sql.executor.execution.QueryPlanFactory.NO_CONSUMER_RESPONSE_LISTENER;

import com.google.common.base.Strings;
import java.util.function.Consumer;
import lombok.extern.log4j.Log4j2;
import org.antlr.v4.runtime.tree.ParseTree;
import org.opensearch.sql.ast.statement.Explain;
import org.opensearch.sql.ast.statement.Query;
import org.opensearch.sql.ast.statement.Statement;
import org.opensearch.sql.ast.tree.UnresolvedPlan;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.utils.QueryContext;
import org.opensearch.sql.executor.AnalyzeResponse;
import org.opensearch.sql.executor.ExecutionEngine.ExplainResponse;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryManager;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.executor.execution.AbstractPlan;
import org.opensearch.sql.executor.execution.QueryPlanFactory;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.monitor.profile.ProfileScope;
import org.opensearch.sql.ppl.antlr.PPLSyntaxParser;
import org.opensearch.sql.ppl.domain.PPLQueryRequest;
import org.opensearch.sql.ppl.parser.AstBuilder;
import org.opensearch.sql.ppl.parser.AstStatementBuilder;
import org.opensearch.sql.ppl.utils.PPLQueryDataAnonymizer;

/** PPLService. */
@Log4j2
public class PPLService {

  /** Callers that don't need the query-insights metadata pass this. */
  public static final Consumer<QueryInsightsMetadata> NO_QUERY_INSIGHTS_SINK = m -> {};

  private final PPLSyntaxParser parser;

  private final QueryManager queryManager;

  private final QueryPlanFactory queryExecutionFactory;

  private final Settings settings;

  private final QueryType PPL_QUERY = QueryType.PPL;

  private final PPLQueryDataAnonymizer anonymizer;

  public PPLService(
      PPLSyntaxParser parser,
      QueryManager queryManager,
      QueryPlanFactory queryExecutionFactory,
      Settings settings) {
    this.parser = parser;
    this.queryManager = queryManager;
    this.queryExecutionFactory = queryExecutionFactory;
    this.settings = settings;
    this.anonymizer = new PPLQueryDataAnonymizer(settings);
  }

  /**
   * Execute the {@link PPLQueryRequest}, using {@link ResponseListener} to get response.
   *
   * @param request {@link PPLQueryRequest}
   * @param queryListener {@link ResponseListener}
   * @param explainListener {@link ResponseListener} for explain command
   */
  public void execute(
      PPLQueryRequest request,
      ResponseListener<QueryResponse> queryListener,
      ResponseListener<ExplainResponse> explainListener) {
    execute(request, queryListener, explainListener, NO_QUERY_INSIGHTS_SINK);
  }

  /** Variant that hands query-insights metadata for the parsed query to {@code sink}. */
  public void execute(
      PPLQueryRequest request,
      ResponseListener<QueryResponse> queryListener,
      ResponseListener<ExplainResponse> explainListener,
      Consumer<QueryInsightsMetadata> sink) {
    try {
      queryManager.submit(plan(request, queryListener, explainListener, sink));
    } catch (Exception e) {
      queryListener.onFailure(cancelledOr(request, e));
    }
  }

  /**
   * Explain the query in {@link PPLQueryRequest} using {@link ResponseListener} to get and format
   * explain response.
   *
   * @param request {@link PPLQueryRequest}
   * @param listener {@link ResponseListener} for explain response
   */
  public void explain(PPLQueryRequest request, ResponseListener<ExplainResponse> listener) {
    explain(request, listener, NO_QUERY_INSIGHTS_SINK);
  }

  /** Variant that hands query-insights metadata for the parsed query to {@code sink}. */
  public void explain(
      PPLQueryRequest request,
      ResponseListener<ExplainResponse> listener,
      Consumer<QueryInsightsMetadata> sink) {
    try {
      queryManager.submit(plan(request, NO_CONSUMER_RESPONSE_LISTENER, listener, sink));
    } catch (Exception e) {
      listener.onFailure(cancelledOr(request, e));
    }
  }

  /**
   * Analyze the query: produces the AST node and logical plan RelNode.
   *
   * @param request {@link PPLQueryRequest}
   * @param listener {@link ResponseListener} for analyze response
   */
  public void analyze(PPLQueryRequest request, ResponseListener<AnalyzeResponse> listener) {
    analyze(request, listener, NO_QUERY_INSIGHTS_SINK);
  }

  /** Variant that hands query-insights metadata for the parsed query to {@code sink}. */
  public void analyze(
      PPLQueryRequest request,
      ResponseListener<AnalyzeResponse> listener,
      Consumer<QueryInsightsMetadata> sink) {
    try {
      Prepared prepared =
          prepare(
              request,
              AstStatementBuilder.StatementBuilderContext.builder()
                  .isExplain(false)
                  .fetchSize(request.getFetchSize())
                  .highlightConfig(request.getHighlightConfig())
                  .format(explainFormat(request))
                  .build());
      sink.accept(prepared.metadata());

      UnresolvedPlan unresolvedPlan = ((Query) prepared.statement()).getPlan();
      AbstractPlan analyzePlan =
          queryExecutionFactory.createAnalyzePlan(unresolvedPlan, PPL_QUERY, listener);
      analyzePlan.setCancellation(request.cancellation());
      queryManager.submit(analyzePlan);
    } catch (Exception e) {
      listener.onFailure(cancelledOr(request, e));
    }
  }

  /**
   * The cancellation's report in place of {@code e} once the request's query was cancelled, as
   * {@code QueryService} reports a query cancelled while it plans or runs.
   */
  private static Exception cancelledOr(PPLQueryRequest request, Exception e) {
    ErrorReport report = request.cancellation().failureReport(e);
    return report != null ? report : e;
  }

  private AbstractPlan plan(
      PPLQueryRequest request,
      ResponseListener<QueryResponse> queryListener,
      ResponseListener<ExplainResponse> explainListener,
      Consumer<QueryInsightsMetadata> sink) {
    Prepared prepared =
        prepare(
            request,
            AstStatementBuilder.StatementBuilderContext.builder()
                .isExplain(request.isExplainRequest())
                .fetchSize(request.getFetchSize())
                .highlightConfig(request.getHighlightConfig())
                .format(explainFormat(request))
                .explainMode(request.getExplainMode())
                .includeMetadata(request.getIncludeMetadata())
                .build());
    sink.accept(prepared.metadata());

    AbstractPlan plan =
        queryExecutionFactory.create(prepared.statement(), queryListener, explainListener);
    plan.setCancellation(request.cancellation());
    return plan;
  }

  /** A parsed statement and the query-insights metadata collected from that same AST. */
  private record Prepared(Statement statement, QueryInsightsMetadata metadata) {}

  /**
   * Parses the request once and collects the query-insights metadata from the AST it produced, so
   * the metadata describes the statement that executes. The caller supplies the statement-builder
   * context because each route configures it differently.
   */
  private Prepared prepare(
      PPLQueryRequest request, AstStatementBuilder.StatementBuilderContext context) {
    String queryText = request.getRequest();
    Statement statement;
    String anonymized;
    // Transport-thread work — parse, AST build, anonymize. Trace-only: QueryProfiling isn't
    // active yet on this thread. Cold-start ANTLR grammar init dominates this region.
    try (ProfileScope preparePhase = ProfileScope.openTraceOnly("prepare")) {
      try {
        // 1. Parse query and convert parse tree (CST) to abstract syntax tree (AST)
        QueryCancellation cancellation = request.cancellation();
        ParseTree cst = parser.parse(queryText, cancellation);
        statement =
            cst.accept(
                new AstStatementBuilder(
                    new AstBuilder(queryText, settings, request.getTimeBounds(), cancellation),
                    context));
        anonymized = anonymizer.anonymizeStatement(statement, cancellation);
      } catch (RuntimeException e) {
        preparePhase.setError(e);
        throw e;
      } catch (StackOverflowError e) {
        // Left uncaught on the transport thread, a stack overflow would exit the node.
        IllegalArgumentException failure = RegexCommonUtils.recursionAborted(log, e);
        preparePhase.setError(failure);
        throw failure;
      }
    }
    log.info("[{}] Incoming request {}", QueryContext.getRequestId(), anonymized);
    return new Prepared(
        statement, new QueryInsightsMetadata(anonymized, statement instanceof Explain));
  }

  /** Explain format requested on the URL, or null when none was given. */
  private static org.opensearch.sql.protocol.response.format.Format explainFormat(
      PPLQueryRequest request) {
    if (Strings.isNullOrEmpty(request.getFormat())) {
      return null;
    }
    return org.opensearch.sql.protocol.response.format.Format.ofExplain(request.getFormat())
        .orElse(null);
  }
}
