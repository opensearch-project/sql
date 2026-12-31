/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * The cluster's {@link RexBuilder} for one query. It differs from Calcite's only in that the field
 * references it makes are {@link CheckedInputRef}s bound to the query's cancellation, which check
 * it on any thread that visits them, and in that it checks the cancellation when it makes a boolean
 * literal (see {@link #makeLiteral(boolean)}). Calcite's rewrites can still make plain references,
 * for example when they trim fields or merge programs, so not every reference in a plan checks.
 */
public class CheckedRexBuilder extends RexBuilder {

  private final QueryCancellation cancellation;

  public CheckedRexBuilder(RelDataTypeFactory typeFactory, QueryCancellation cancellation) {
    super(typeFactory);
    this.cancellation = cancellation;
  }

  /** A builder for a query with {@code cancellation}: Calcite's own for NONE. */
  public static RexBuilder create(RelDataTypeFactory typeFactory, QueryCancellation cancellation) {
    return cancellation == QueryCancellation.NONE
        ? new RexBuilder(typeFactory)
        : new CheckedRexBuilder(typeFactory, cancellation);
  }

  /** The cancellation of {@code builder}'s query, or {@link QueryCancellation#NONE}. */
  public static QueryCancellation cancellationOf(RexBuilder builder) {
    return builder instanceof CheckedRexBuilder checked
        ? checked.cancellation
        : QueryCancellation.NONE;
  }

  @Override
  public RexInputRef makeInputRef(RelDataType type, int i) {
    return CheckedInputRef.of(super.makeInputRef(type, i), cancellation);
  }

  /**
   * Checks the cancellation, then makes the literal as Calcite does. {@code RexSimplify} calls this
   * for every CASE it simplifies, also when nothing changes, so this is the check inside a single
   * rule firing such as {@code CalcMergeRule} merging deep programs, which can run for minutes
   * between the checks before each rule. The other builder methods are not called there: an
   * unchanged CASE is returned as it is.
   */
  @Override
  public RexLiteral makeLiteral(boolean b) {
    cancellation.checkCancelled();
    return super.makeLiteral(b);
  }
}
