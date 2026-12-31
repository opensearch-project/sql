/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import java.util.Set;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql2rel.RelFieldTrimmer;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * A field trimmer that checks the query's cancellation before it trims each input. Trimming visits
 * the whole plan in one call, so without this a cancel waits for the pass to end. The cancellation
 * comes from the planner of the plan it trims.
 *
 * <p>shortcut: the work on one node is not checked, such as finding the inputs of a project with
 * thousands of expressions. Check inside that loop if one node alone takes seconds.
 */
public class CheckingRelFieldTrimmer extends RelFieldTrimmer {

  private QueryCancellation cancellation = QueryCancellation.NONE;

  public CheckingRelFieldTrimmer(@Nullable SqlValidator validator, RelBuilder relBuilder) {
    super(validator, relBuilder);
  }

  @Override
  public RelNode trim(RelNode root) {
    cancellation = PlanningCheckpoints.cancellationOf(root.getCluster().getPlanner());
    return super.trim(root);
  }

  @Override
  protected TrimResult trimChild(
      RelNode rel, RelNode input, ImmutableBitSet fieldsUsed, Set<RelDataTypeField> extraFields) {
    cancellation.checkCancelled();
    return super.trimChild(rel, input, fieldsUsed, extraFields);
  }

  @Override
  protected TrimResult trimChild(
      RelNode join,
      RelNode input,
      int offset,
      int fieldCount,
      ImmutableBitSet fieldsUsed,
      Set<RelDataTypeField> extraFields) {
    cancellation.checkCancelled();
    return super.trimChild(join, input, offset, fieldCount, fieldsUsed, extraFields);
  }
}
