/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.adapter.enumerable.EnumerableCalc;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableLimit;
import org.apache.calcite.adapter.enumerable.EnumerableLimitSort;
import org.apache.calcite.adapter.enumerable.EnumerableUnion;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

class ResidualPlannerTest {

  private final RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
  private final RexBuilder rexBuilder = new RexBuilder(typeFactory);
  private final RelOptCluster cluster = RelOptCluster.create(planner(), rexBuilder);
  private final RelTraitSet traits = cluster.traitSetOf(EnumerableConvention.INSTANCE);
  private final RelDataType rowType =
      typeFactory
          .builder()
          .add("s", typeFactory.createSqlType(SqlTypeName.BIGINT))
          .add("k", typeFactory.createSqlType(SqlTypeName.VARCHAR))
          .build();

  @Test
  void aRunningLeafUnderRowStepsIsEligible() {
    Leaf leaf = new Leaf(true);
    assertSame(leaf, ResidualPlanner.runningLeaf(limit(calc(leaf))).orElseThrow());
    assertSame(leaf, ResidualPlanner.runningLeaf(calc(leaf)).orElseThrow());
  }

  @Test
  void aSubclassOfARowStepIsARowStep() {
    // A sort under the system limit is planned as a top-k, which extends the limit sort.
    Leaf leaf = new Leaf(true);
    RelNode topK =
        new EnumerableLimitSort(
            cluster,
            traits,
            calc(leaf),
            RelCollations.of(0),
            null,
            rexBuilder.makeExactLiteral(BigDecimal.valueOf(5))) {};
    assertSame(leaf, ResidualPlanner.runningLeaf(topK).orElseThrow());
  }

  @Test
  void otherShapesAreNotEligible() {
    // A leaf that cannot report rows in this query.
    assertTrue(ResidualPlanner.runningLeaf(calc(new Leaf(false))).isEmpty());
    // A step that is not a row step, even over a single leaf.
    assertTrue(
        ResidualPlanner.runningLeaf(
                new EnumerableUnion(cluster, traits, List.of(calc(new Leaf(true))), true))
            .isEmpty());
    // Two leaves.
    assertTrue(
        ResidualPlanner.runningLeaf(
                new EnumerableUnion(cluster, traits, List.of(new Leaf(true), new Leaf(true)), true))
            .isEmpty());
  }

  @Test
  void resultsWhoseRunningAndFinalValuesConvertDifferentlyAreNotEligible() {
    assertTrue(ResidualPlanner.convertsLikeFinalRows(rowType));
    RelDataType withTimestamp =
        typeFactory.builder().add("t", typeFactory.createSqlType(SqlTypeName.TIMESTAMP)).build();
    assertFalse(ResidualPlanner.convertsLikeFinalRows(withTimestamp));
    RelDataType withStruct = typeFactory.builder().add("r", rowType).build();
    assertFalse(ResidualPlanner.convertsLikeFinalRows(withStruct));
    RelDataType withArrayOfStructs =
        typeFactory.builder().add("a", typeFactory.createArrayType(rowType, -1)).build();
    assertFalse(ResidualPlanner.convertsLikeFinalRows(withArrayOfStructs));
    RelDataType varchar = typeFactory.createSqlType(SqlTypeName.VARCHAR);
    RelDataType withMapOfTimestamps =
        typeFactory
            .builder()
            .add(
                "m",
                typeFactory.createMapType(
                    varchar, typeFactory.createSqlType(SqlTypeName.TIMESTAMP)))
            .build();
    assertFalse(ResidualPlanner.convertsLikeFinalRows(withMapOfTimestamps));
    RelDataType withArrayOfStrings =
        typeFactory.builder().add("a", typeFactory.createArrayType(varchar, -1)).build();
    assertTrue(ResidualPlanner.convertsLikeFinalRows(withArrayOfStrings));
    for (SqlTypeName type :
        List.of(SqlTypeName.TIMESTAMP_TZ, SqlTypeName.TIME_TZ, SqlTypeName.BINARY)) {
      assertFalse(
          ResidualPlanner.convertsLikeFinalRows(
              typeFactory.builder().add("c", typeFactory.createSqlType(type)).build()),
          type.toString());
    }
    RelDataType interval =
        typeFactory.createSqlIntervalType(
            new org.apache.calcite.sql.SqlIntervalQualifier(
                org.apache.calcite.avatica.util.TimeUnit.DAY,
                null,
                org.apache.calcite.sql.parser.SqlParserPos.ZERO));
    assertFalse(
        ResidualPlanner.convertsLikeFinalRows(typeFactory.builder().add("i", interval).build()));
    // The leaf is eligible, but the result has a standard timestamp column.
    Leaf leaf = new Leaf(true);
    RelNode toTimestamp =
        EnumerableCalc.create(
            leaf,
            RexProgram.create(
                leaf.getRowType(),
                List.of(
                    rexBuilder.makeNullLiteral(typeFactory.createSqlType(SqlTypeName.TIMESTAMP))),
                null,
                List.of("t"),
                rexBuilder));
    assertTrue(ResidualPlanner.runningLeaf(toTimestamp).isEmpty());
  }

  @Test
  void theResidualPlanReplacesOnlyTheLeaf() {
    Leaf leaf = new Leaf(true);
    RelNode root = limit(calc(leaf));
    AtomicReference<RelNode> compiled = new AtomicReference<>();
    ResidualPlan plan =
        ResidualPlanner.plan(
            root,
            leaf,
            rowType,
            rel -> {
              compiled.set(rel);
              return context -> Linq4j.emptyEnumerable();
            });

    RelNode residual = compiled.get();
    assertInstanceOf(EnumerableLimit.class, residual);
    assertInstanceOf(EnumerableCalc.class, residual.getInput(0));
    RelNode scan = residual.getInput(0).getInput(0);
    assertInstanceOf(StateStoreScan.class, scan);
    assertEquals(rowType, scan.getRowType());
    assertEquals(rowType, plan.rowType());
    // The original plan is left as it was.
    assertSame(leaf, root.getInput(0).getInput(0));
  }

  private static VolcanoPlanner planner() {
    VolcanoPlanner planner = new VolcanoPlanner();
    planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
    return planner;
  }

  private RelNode calc(RelNode input) {
    return EnumerableCalc.create(input, RexProgram.createIdentity(input.getRowType()));
  }

  private RelNode limit(RelNode input) {
    return EnumerableLimit.create(input, null, rexBuilder.makeExactLiteral(BigDecimal.valueOf(5)));
  }

  /** A leaf that may report running rows. */
  private final class Leaf extends AbstractRelNode implements RunningRowsSource {
    private final boolean canReport;

    private Leaf(boolean canReport) {
      super(cluster, traits);
      this.canReport = canReport;
      this.rowType = ResidualPlannerTest.this.rowType;
    }

    @Override
    public boolean canReportRunningRows() {
      return canReport;
    }

    @Override
    public RelDataType runningRowType() {
      return getRowType();
    }

    @Override
    public void reportRunningRowsThrough(ResidualPlan plan) {}
  }
}
