/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

import java.lang.reflect.Field;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Holder;
import org.junit.Test;
import org.opensearch.sql.ast.statement.Query;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.calcite.CalciteRelNodeVisitor;
import org.opensearch.sql.calcite.CalciteRexNodeVisitor;
import org.opensearch.sql.calcite.SysLimit;
import org.opensearch.sql.calcite.plan.CheckedInputRef;
import org.opensearch.sql.calcite.plan.CheckedPrograms;
import org.opensearch.sql.calcite.plan.CheckedRexBuilder;
import org.opensearch.sql.calcite.plan.CheckingRelFieldTrimmer;
import org.opensearch.sql.calcite.plan.PlanningCheckpoints;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper.OpenSearchCalcitePreparingStmt;
import org.opensearch.sql.datasource.DataSourceService;
import org.opensearch.sql.executor.CancelledAt;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.ppl.parser.AstBuilder;
import org.opensearch.sql.ppl.parser.AstExpressionBuilder;
import org.opensearch.sql.ppl.parser.AstStatementBuilder;

/**
 * Canaries for the planning checkpoints: each test cancels the query at one checkpoint only, plans
 * a real query through the production path, and expects the cancellation's failure. If a Calcite or
 * ANTLR upgrade stops calling a checkpoint, its test fails.
 */
public class CalcitePPLCancellationTest extends CalcitePPLAbstractTest {

  /** Adjacent filters for the analysis Hep planner, a projection for the calc step. */
  private static final String QUERY =
      "source=EMP | where SAL > 1000 | where DEPTNO > 10 | eval x = SAL + 1 | fields EMPNO, x";

  private static final int STANDARD_STEPS = 6;

  private static final String VOLCANO = "org.apache.calcite.plan.volcano.VolcanoPlanner";
  private static final String PARSER = "org.opensearch.sql.ppl.antlr.CancellationCheckingPPLParser";
  private static final String TOKENS =
      "org.opensearch.sql.ppl.antlr.CancellationCheckingTokenStream";

  public CalcitePPLCancellationTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  private CalcitePlanContext context(QueryCancellation cancellation) {
    getConfig().context(Contexts.of(RelBuilder.Config.DEFAULT, cancellation));
    return CalcitePlanContext.create(
        getConfig().build(), SysLimit.fromSettings(settings), QueryType.PPL);
  }

  /** Parses, analyzes, optimizes and prepares {@code ppl}; returns the physical plan. */
  private String plan(String ppl, QueryCancellation cancellation) {
    Query query =
        (Query)
            new AstStatementBuilder(
                    new AstBuilder(ppl, settings, null, cancellation),
                    AstStatementBuilder.StatementBuilderContext.builder().build())
                .visit(pplParser.parse(ppl, cancellation));
    CalcitePlanContext context = context(cancellation);
    new CalciteRelNodeVisitor(mock(DataSourceService.class)).analyze(query.getPlan(), context);
    RelNode root = CalciteToolsHelper.optimize(context.relBuilder.build(), context);
    AtomicReference<String> physical = new AtomicReference<>();
    try (Hook.Closeable ignored =
            Hook.PLAN_BEFORE_IMPLEMENTATION.addThread(
                (java.util.function.Consumer<Object>)
                    obj ->
                        physical.set(
                            RelOptUtil.toString(
                                ((RelRoot) obj).rel, SqlExplainLevel.EXPPLAN_ATTRIBUTES)));
        PreparedStatement statement = CalciteToolsHelper.OpenSearchRelRunners.run(context, root)) {
      return physical.get();
    } catch (java.sql.SQLException e) {
      throw new RuntimeException(e);
    }
  }

  private void assertCancelledAt(CancelledAt cancellation) {
    assertCancelledAt(QUERY, cancellation);
  }

  private void assertCancelledAt(String ppl, CancelledAt cancellation) {
    try {
      plan(ppl, cancellation);
      fail("expected the query to be cancelled at " + cancellation.cancelled().getMessage());
    } catch (RuntimeException e) {
      assertSame(cancellation.cancelled(), CancelledAt.in(e).orElseThrow(() -> e));
    }
    assertTrue(cancellation.hits() > 0);
  }

  /**
   * {@link CheckedPrograms#standard()} rebuilds {@code Programs.standard()} step by step, so a step
   * that a Calcite upgrade adds, removes or replaces fails here.
   */
  @Test
  public void standardProgramHasTheStepsCheckedProgramsRebuilds() throws Exception {
    Program standard = Programs.standard(DefaultRelMetadataProvider.INSTANCE, true);
    Field programs = standard.getClass().getDeclaredField("programs");
    programs.setAccessible(true);
    List<String> steps =
        ((List<?>) programs.get(standard)).stream().map(step -> step.getClass().getName()).toList();
    assertEquals(steps.toString(), STANDARD_STEPS, steps.size());
  }

  @Test
  public void parserRuleEntry() {
    assertCancelledAt(CancelledAt.caller(PARSER, "enterRule"));
  }

  @Test
  public void parserRecursionRuleEntry() {
    assertCancelledAt(CancelledAt.caller(PARSER, "enterRecursionRule"));
  }

  @Test
  public void tokenStreamConsume() {
    // More than 1,024 tokens, so the token stream checks at least once.
    String ppl = "source=EMP | fields " + "EMPNO, ".repeat(600) + "EMPNO";
    assertCancelledAt(ppl, CancelledAt.caller(TOKENS, "consume"));
  }

  @Test
  public void astExpressionBuilder() {
    assertCancelledAt(CancelledAt.caller(AstExpressionBuilder.class, "visit"));
    assertCancelledAt(CancelledAt.caller(AstExpressionBuilder.class, "visitChildren"));
  }

  @Test
  public void planVisitor() {
    assertCancelledAt(CancelledAt.caller(CalciteRelNodeVisitor.class, "analyze"));
    assertCancelledAt(CancelledAt.caller(CalciteRelNodeVisitor.class, "visitChildren"));
  }

  @Test
  public void expressionVisitor() {
    assertCancelledAt(CancelledAt.caller(CalciteRexNodeVisitor.class, "analyze"));
  }

  @Test
  public void analysisHepPlannerRule() {
    assertCancelledAt(
        CancelledAt.caller(PlanningCheckpoints.class.getName() + "$1", "ruleAttempted")
            .under(CalciteToolsHelper.class, "optimize"));
  }

  @Test
  public void volcanoRule() {
    assertCancelledAt(
        CancelledAt.caller(PlanningCheckpoints.class.getName() + "$1", "ruleAttempted")
            .under(VOLCANO, "findBestExp"));
  }

  @Test
  public void calcStepRule() {
    assertCancelledAt(
        CancelledAt.caller(PlanningCheckpoints.class.getName() + "$1", "ruleAttempted")
            .under(CheckedPrograms.class, "calc"));
  }

  @Test
  public void betweenProgramSteps() {
    assertCancelledAt(CancelledAt.caller(CheckedPrograms.class, "standard"));
  }

  @Test
  public void fieldTrimmer() {
    // Both the prepare-time trim and the trim step of the program use a checking trimmer.
    assertCancelledAt(CancelledAt.caller(CheckingRelFieldTrimmer.class, "trimChild"));
  }

  @Test
  public void checkedInputRefInsideVolcano() {
    assertCancelledAt(
        CancelledAt.caller(CheckedInputRef.class, "accept").under(VOLCANO, "findBestExp"));
  }

  @Test
  public void codeGeneration() {
    assertCancelledAt(CancelledAt.caller(OpenSearchCalcitePreparingStmt.class, "implement"));
  }

  @Test
  public void theAnalysisClusterMakesCheckedReferences() {
    CancelledAt cancellation = CancelledAt.caller("none", "none");
    CalcitePlanContext context = context(cancellation);
    assertTrue(context.relBuilder.getRexBuilder() instanceof CheckedRexBuilder);
    assertSame(cancellation, context.cancellation);
    assertTrue(
        context.rexBuilder.makeInputRef(
                context.relBuilder.getTypeFactory().createJavaType(int.class), 0)
            instanceof CheckedInputRef);
    assertSame(cancellation, context.clone().cancellation);
  }

  @Test
  public void noCancellationPlansWithCalcitesOwnBuilder() {
    CalcitePlanContext context = context(QueryCancellation.NONE);
    assertSame(QueryCancellation.NONE, context.cancellation);
    assertEquals(
        org.apache.calcite.rex.RexBuilder.class, context.relBuilder.getRexBuilder().getClass());
  }

  /**
   * The checked program plans as Calcite's standard program does, here with and without the
   * cancellation, for queries that reach each of its steps.
   */
  @Test
  public void checkedProgramsPlanAsTheStandardProgram() {
    String[] queries = {
      QUERY,
      "source=EMP | stats avg(SAL) by DEPTNO | sort DEPTNO",
      "source=EMP | join left = e right = d ON e.DEPTNO = d.DEPTNO DEPT | fields e.EMPNO, d.DNAME",
      "source=EMP | where SAL > 1000 or COMM is null | sort - SAL | head 3",
      "source=EMP | eventstats count() by DEPTNO | fields EMPNO, `count()`",
      "source=EMP | dedup DEPTNO | fields EMPNO, DEPTNO",
      "source=EMP | where DEPTNO in [ source=DEPT | fields DEPTNO ] | fields EMPNO",
      "source=EMP | where exists [ source=DEPT | where EMP.DEPTNO = DEPTNO ] | fields EMPNO",
      "source=EMP | where SAL > [ source=EMP | stats avg(SAL) ] | fields EMPNO",
      "source=EMP | streamstats count() as c | fields EMPNO, c",
      "source=EMP | stats sum(SAL) by JOB | append [ source=EMP | stats sum(SAL) by DEPTNO ]",
      "source=EMP | eval a = SAL * 2 | eval b = a + a | where b > 10 | fields ENAME, b",
    };
    QueryCancellation running = CancelledAt.caller("none", "none");
    for (String ppl : queries) {
      String checked = plan(ppl, running);
      String standard;
      Program program = Programs.standard();
      try (Hook.Closeable ignored =
          Hook.PROGRAM.addThread((Holder<Program> holder) -> holder.set(program))) {
        standard = plan(ppl, running);
      }
      assertEquals(ppl, standard, checked);
      assertEquals(ppl, standard, plan(ppl, QueryCancellation.NONE));
    }
  }
}
