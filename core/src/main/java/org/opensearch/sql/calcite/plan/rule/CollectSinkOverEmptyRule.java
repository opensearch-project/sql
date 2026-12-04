/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.rule;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.opensearch.sql.calcite.plan.rel.LogicalCollectSink;

/**
 * A {@link LogicalCollectSink} whose input the planner proves empty (after {@code PruneEmptyRules}
 * folded any chain of eval, sort, head, dedup, where, stats-by ... over an empty input) writes
 * nothing: replace it with the single row {@code (0, 0)}. Left alone, Volcano finds no
 * implementation for a sink over an empty subset and the query fails with a planning error.
 */
public class CollectSinkOverEmptyRule extends RelOptRule {

  public static final CollectSinkOverEmptyRule INSTANCE = new CollectSinkOverEmptyRule();

  @SuppressWarnings("deprecation")
  private CollectSinkOverEmptyRule() {
    super(
        operand(LogicalCollectSink.class, operand(Values.class, none())),
        "CollectSinkOverEmptyRule");
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    return ((Values) call.rel(1)).getTuples().isEmpty();
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    LogicalCollectSink sink = call.rel(0);
    RelDataType rowType = sink.getRowType();
    RexBuilder rex = sink.getCluster().getRexBuilder();
    RexLiteral zero =
        rex.makeExactLiteral(BigDecimal.ZERO, rowType.getFieldList().get(0).getType());
    call.transformTo(
        LogicalValues.create(
            sink.getCluster(), rowType, ImmutableList.of(ImmutableList.of(zero, zero))));
  }
}
