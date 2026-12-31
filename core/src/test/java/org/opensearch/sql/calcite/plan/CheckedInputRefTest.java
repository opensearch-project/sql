/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.calcite.plan.Contexts;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBiVisitorImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.calcite.ExtendedRexBuilder;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.executor.QueryCancellation;

class CheckedInputRefTest {

  private static final RuntimeException CANCELLED = new IllegalStateException("cancelled");

  private final RelDataType varchar =
      OpenSearchTypeFactory.TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR);

  private volatile boolean cancelled;

  private final QueryCancellation cancellation = () -> cancelled ? CANCELLED : null;

  @Test
  void equalsAPlainReferenceBothWays() {
    RexInputRef plain = new RexInputRef(3, varchar);
    RexInputRef checked = CheckedInputRef.of(plain, cancellation);
    assertInstanceOf(CheckedInputRef.class, checked);
    assertSame(checked, CheckedInputRef.of(checked, cancellation));
    assertEquals(plain, checked);
    assertEquals(checked, plain);
    assertEquals(plain.hashCode(), checked.hashCode());
    assertEquals(plain.toString(), checked.toString());
  }

  @Test
  void noCancellationKeepsThePlainReferenceAndCalcitesBuilder() {
    RexInputRef plain = new RexInputRef(0, varchar);
    assertSame(plain, CheckedInputRef.of(plain, QueryCancellation.NONE));
    RexBuilder builder =
        CheckedRexBuilder.create(OpenSearchTypeFactory.TYPE_FACTORY, QueryCancellation.NONE);
    assertSame(RexBuilder.class, builder.getClass());
    assertSame(QueryCancellation.NONE, CheckedRexBuilder.cancellationOf(builder));
    assertSame(
        RexInputRef.class, new ExtendedRexBuilder(builder).makeInputRef(varchar, 1).getClass());
  }

  /** The canary for a Calcite walk: RexOver.containsOver visits the reference. */
  @Test
  void aCalciteWalkStopsAtTheReference() {
    RexBuilder builder = CheckedRexBuilder.create(OpenSearchTypeFactory.TYPE_FACTORY, cancellation);
    RexNode ref = builder.makeInputRef(varchar, 0);
    RexNode call = builder.makeCall(SqlStdOperatorTable.UPPER, ref);
    assertFalse(RexOver.containsOver(call));
    cancelled = true;
    assertSame(
        CANCELLED, assertThrows(IllegalStateException.class, () -> RexOver.containsOver(call)));
    assertSame(
        CANCELLED,
        assertThrows(
            IllegalStateException.class,
            () -> ref.accept(new RexBiVisitorImpl<Void, Void>(true) {}, null)));
  }

  @Test
  void theExtensionOfACheckedBuilderMakesCheckedReferences() {
    RexBuilder cluster = CheckedRexBuilder.create(OpenSearchTypeFactory.TYPE_FACTORY, cancellation);
    assertInstanceOf(CheckedRexBuilder.class, cluster);
    assertSame(cancellation, CheckedRexBuilder.cancellationOf(cluster));
    assertInstanceOf(CheckedInputRef.class, cluster.makeInputRef(varchar, 1));
    assertInstanceOf(
        CheckedInputRef.class, new ExtendedRexBuilder(cluster).makeInputRef(varchar, 1));
  }

  @Test
  void theCancellationIsFoundInAPlannerContext() {
    assertSame(QueryCancellation.NONE, PlanningCheckpoints.cancellationOf(Contexts.empty()));
    assertSame(
        QueryCancellation.NONE,
        PlanningCheckpoints.cancellationOf((org.apache.calcite.plan.Context) null));
    assertSame(
        cancellation, PlanningCheckpoints.cancellationOf(Contexts.of("other", cancellation)));
  }
}
