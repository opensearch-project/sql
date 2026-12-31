/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.AnalyzeResponse;
import org.opensearch.sql.executor.CancelledAt;
import org.opensearch.sql.executor.ExecutionEngine.ExplainResponse;
import org.opensearch.sql.executor.ExecutionEngine.QueryResponse;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryManager;
import org.opensearch.sql.executor.QueryService;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.executor.execution.AbstractPlan;
import org.opensearch.sql.executor.execution.QueryPlanFactory;
import org.opensearch.sql.ppl.antlr.PPLSyntaxParser;
import org.opensearch.sql.ppl.domain.PPLQueryRequest;
import org.opensearch.sql.ppl.utils.PPLQueryDataAnonymizer;

/** The request's cancellation reaches parsing, the anonymizer and the plan that runs. */
public class PPLServiceCancellationTest {

  private final QueryService queryService = mock(QueryService.class);
  private final QueryManager queryManager = mock(QueryManager.class);
  private final PPLService pplService =
      new PPLService(
          new PPLSyntaxParser(),
          queryManager,
          new QueryPlanFactory(queryService),
          mock(Settings.class));

  private static PPLQueryRequest request(String path, QueryCancellation cancellation) {
    String query = "source=t a=1 | fields a";
    PPLQueryRequest request =
        new PPLQueryRequest(query, new JSONObject("{\"query\":\"" + query + "\"}"), path);
    return request.cancellation(cancellation);
  }

  private static <T> ResponseListener<T> into(AtomicReference<Exception> failure) {
    return new ResponseListener<>() {
      @Override
      public void onResponse(T response) {}

      @Override
      public void onFailure(Exception e) {
        failure.set(e);
      }
    };
  }

  @Test
  public void theAnonymizerChecksOnceBeforeItRuns() {
    CancelledAt cancellation =
        CancelledAt.caller(PPLQueryDataAnonymizer.class, "anonymizeStatement");
    AtomicReference<Exception> failure = new AtomicReference<>();

    pplService.execute(
        request("/_plugins/_ppl", cancellation),
        PPLServiceCancellationTest.<QueryResponse>into(failure),
        PPLServiceCancellationTest.<ExplainResponse>into(new AtomicReference<>()));

    assertSame(cancellation.cancelled(), failure.get());
    assertTrue(cancellation.hits() == 1);
    verifyNoInteractions(queryManager);
  }

  @Test
  public void parsingIsCancelled() {
    CancelledAt cancellation =
        CancelledAt.caller(
            "org.opensearch.sql.ppl.antlr.CancellationCheckingPPLParser", "enterRule");
    AtomicReference<Exception> failure = new AtomicReference<>();

    pplService.explain(
        request("/_plugins/_ppl/_explain", cancellation),
        PPLServiceCancellationTest.<ExplainResponse>into(failure));

    assertSame(cancellation.cancelled(), failure.get());
    verifyNoInteractions(queryManager);
  }

  @Test
  public void aQueryCancelledWhileParsingAnswersWithTheCancellationsReport() {
    RuntimeException cancelled = new IllegalStateException("cancelled");
    AtomicReference<Exception> execute = new AtomicReference<>();
    AtomicReference<Exception> analyze = new AtomicReference<>();

    pplService.execute(
        request("/_plugins/_ppl", () -> cancelled),
        PPLServiceCancellationTest.<QueryResponse>into(execute),
        PPLServiceCancellationTest.<ExplainResponse>into(new AtomicReference<>()));
    pplService.analyze(
        request("/_plugins/_ppl/_analyze", () -> cancelled),
        PPLServiceCancellationTest.<AnalyzeResponse>into(analyze));

    for (Exception failure : List.of(execute.get(), analyze.get())) {
      ErrorReport report = (ErrorReport) failure;
      assertSame(cancelled, report.getCause());
      assertNull(report.getStage());
    }
    verifyNoInteractions(queryManager);
  }

  @Test
  public void theSubmittedPlansCarryTheCancellation() {
    QueryCancellation cancellation = () -> null;
    QueryManager runningManager =
        plan -> {
          assertSame(cancellation, plan.getCancellation());
          plan.execute();
          return plan.getQueryId();
        };
    PPLService service =
        new PPLService(
            new PPLSyntaxParser(),
            runningManager,
            new QueryPlanFactory(queryService),
            mock(Settings.class));

    service.execute(
        request("/_plugins/_ppl", cancellation),
        PPLServiceCancellationTest.<QueryResponse>into(new AtomicReference<>()),
        PPLServiceCancellationTest.<ExplainResponse>into(new AtomicReference<>()));
    service.explain(
        request("/_plugins/_ppl/_explain", cancellation),
        PPLServiceCancellationTest.<ExplainResponse>into(new AtomicReference<>()));
    service.analyze(
        request("/_plugins/_ppl", cancellation),
        PPLServiceCancellationTest.<AnalyzeResponse>into(new AtomicReference<>()));

    verify(queryService)
        .execute(any(), eq(QueryType.PPL), any(), anyBoolean(), eq(cancellation), any());
    verify(queryService)
        .explain(
            any(), eq(QueryType.PPL), any(), anyBoolean(), eq(cancellation), any(), any(), any());
    verify(queryService).analyzeWithCalcite(any(), eq(QueryType.PPL), eq(cancellation), any());
  }

  @Test
  public void anExplainPlanPassesItsCancellationToThePlanItExplains() {
    QueryCancellation cancellation = () -> null;
    AbstractPlan inner = mock(AbstractPlan.class);
    AbstractPlan explain =
        new org.opensearch.sql.executor.execution.ExplainPlan(
            org.opensearch.sql.executor.QueryId.queryId(),
            QueryType.PPL,
            inner,
            org.opensearch.sql.ast.statement.ExplainMode.STANDARD,
            PPLServiceCancellationTest.<ExplainResponse>into(new AtomicReference<>()));

    explain.setCancellation(cancellation);

    assertSame(cancellation, explain.getCancellation());
    verify(inner).setCancellation(cancellation);
  }
}
