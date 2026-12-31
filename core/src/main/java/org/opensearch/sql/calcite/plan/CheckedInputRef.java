/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBiVisitor;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexVisitor;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * A field reference that checks its query's cancellation each time a visitor reaches it.
 *
 * <p>Calcite's own walks over an expression, such as {@code RexOver.containsOver}, {@code
 * RexSimplify} and the shuttles that merge projections, have no cancel check of their own. They do
 * reach every field reference of the expression, through {@link #accept}. An expression whose
 * planning work grows exponentially reaches its field references exponentially often, so a cancel
 * is seen soon even inside one long Calcite call.
 *
 * <p>It equals a plain {@link RexInputRef} with the same index, because {@link RexInputRef#equals}
 * tests {@code instanceof}, so plans that mix the two compare as before.
 */
public final class CheckedInputRef extends RexInputRef {

  private final QueryCancellation cancellation;

  private CheckedInputRef(int index, RelDataType type, QueryCancellation cancellation) {
    super(index, type);
    this.cancellation = cancellation;
  }

  /** {@code ref}, checking {@code cancellation} on every visit, or {@code ref} itself for NONE. */
  public static RexInputRef of(RexInputRef ref, QueryCancellation cancellation) {
    if (cancellation == QueryCancellation.NONE || ref instanceof CheckedInputRef) {
      return ref;
    }
    return new CheckedInputRef(ref.getIndex(), ref.getType(), cancellation);
  }

  @Override
  public <R> R accept(RexVisitor<R> visitor) {
    cancellation.checkCancelled();
    return super.accept(visitor);
  }

  @Override
  public <R, P> R accept(RexBiVisitor<R, P> visitor, P arg) {
    cancellation.checkCancelled();
    return super.accept(visitor, arg);
  }
}
