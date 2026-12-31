/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalCalc;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgramBuilder;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.executor.CancelledAt;
import org.opensearch.sql.executor.QueryCancellation;

/** The cluster's builder checks the cancellation when it makes a boolean literal. */
class CheckedRexBuilderTest {

  private static final RuntimeException CANCELLED = new IllegalStateException("cancelled");

  private volatile boolean cancelled;

  private final QueryCancellation cancellation = () -> cancelled ? CANCELLED : null;

  /**
   * Merges {@code depth} stacked calcs with Calcite's {@code CalcMergeRule}, each projecting {@code
   * nullif(previous, i)} as a CASE, as a chain of PPL {@code eval}s plans.
   */
  private static RelNode mergeStackedCalcs(QueryCancellation cancellation, int depth) {
    HepPlanner planner =
        new HepPlanner(HepProgram.builder().addRuleInstance(CoreRules.CALC_MERGE).build());
    RexBuilder rexBuilder =
        CheckedRexBuilder.create(OpenSearchTypeFactory.TYPE_FACTORY, cancellation);
    RelOptCluster cluster = RelOptCluster.create(planner, rexBuilder);
    RelNode rel = LogicalValues.createOneRow(cluster);
    for (int i = 1; i <= depth; i++) {
      RexNode previous = rexBuilder.makeInputRef(rel, 0);
      RelDataType nullable =
          OpenSearchTypeFactory.TYPE_FACTORY.createTypeWithNullability(previous.getType(), true);
      RexNode nullif =
          rexBuilder.makeCall(
              SqlStdOperatorTable.CASE,
              rexBuilder.makeCall(
                  SqlStdOperatorTable.EQUALS,
                  previous,
                  rexBuilder.makeExactLiteral(BigDecimal.valueOf(i))),
              rexBuilder.makeNullLiteral(nullable),
              previous);
      RexProgramBuilder program = new RexProgramBuilder(rel.getRowType(), rexBuilder);
      program.addProject(nullif, "r" + i);
      rel = LogicalCalc.create(rel, program.getProgram());
    }
    planner.setRoot(rel);
    return planner.findBestExp();
  }

  /**
   * The canary: if Calcite's CASE simplification stops asking the cluster's builder for its TRUE
   * literal while it merges programs, this fails.
   */
  @Test
  void aCancelStopsCalcMergeRuleInsideOneFiring() {
    CancelledAt cancellation =
        CancelledAt.caller(CheckedRexBuilder.class, "makeLiteral")
            .under("org.apache.calcite.rel.rules.CalcMergeRule", "onMatch");

    assertSame(
        cancellation.cancelled(),
        assertThrows(CancelledAt.Cancelled.class, () -> mergeStackedCalcs(cancellation, 4)));
    assertTrue(cancellation.hits() >= 1);
  }

  @Test
  void aQueryThatIsNotCancelledMergesAsWithCalcitesBuilder() {
    RelNode checked = mergeStackedCalcs(cancellation, 6);
    RelNode plain = mergeStackedCalcs(QueryCancellation.NONE, 6);

    assertEquals(RelOptUtil.toString(plain), RelOptUtil.toString(checked));
    assertEquals(1, checked.getInputs().size());
    assertTrue(checked.getInput(0) instanceof LogicalValues, RelOptUtil.toString(checked));
  }

  @Test
  void booleanLiteralsAreChecked() {
    RexBuilder builder = CheckedRexBuilder.create(OpenSearchTypeFactory.TYPE_FACTORY, cancellation);
    assertTrue(builder.makeLiteral(true).isAlwaysTrue());

    cancelled = true;

    assertSame(
        CANCELLED, assertThrows(IllegalStateException.class, () -> builder.makeLiteral(true)));
    assertSame(
        CANCELLED, assertThrows(IllegalStateException.class, () -> builder.makeLiteral(false)));
  }
}
