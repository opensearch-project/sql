/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import static org.junit.Assert.assertEquals;

import com.google.common.collect.ImmutableList;
import java.util.List;
import org.apache.calcite.DataContext;
import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.RelTraitDef;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Statistic;
import org.apache.calcite.schema.Statistics;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Programs;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;

/**
 * The implicit {@code fields *} projection drops flattened sub-fields whose parent struct is also a
 * column. Index patterns over many indices with dynamic sub-fields (e.g. {@code attributes.*}) can
 * produce 100k+ columns, so this pass must be linear in the column count.
 */
public class CalcitePPLWideNestedSchemaTest extends CalcitePPLAbstractTest {

  private static final int WIDE_SUBFIELDS = 100_000;

  public CalcitePPLWideNestedSchemaTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Override
  protected Frameworks.ConfigBuilder config(CalciteAssert.SchemaSpec... schemaSpecs) {
    final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
    final SchemaPlus schema = CalciteAssert.addSchema(rootSchema, schemaSpecs);
    schema.add("SMALL", new WideNestedTable(3));
    schema.add("WIDE", new WideNestedTable(WIDE_SUBFIELDS));
    return Frameworks.newConfigBuilder()
        .parserConfig(SqlParser.Config.DEFAULT)
        .defaultSchema(schema)
        .traitDefs((List<RelTraitDef>) null)
        .programs(Programs.heuristicJoinOrder(Programs.RULE_SET, true, 2));
  }

  /**
   * Sub-fields with an existing parent column are dropped (including multi-level ones), a dotted
   * field without a parent column is kept, and the remaining columns keep their original order.
   */
  @Test
  public void testNestedSubFieldsRemovedAndOrderPreserved() {
    RelNode root = getRelNode("source=SMALL");
    String expectedLogical =
        "LogicalProject(ID=[$0], ATTRS=[$1], LONE.X=[$3], NAME=[$8])\n"
            + "  LogicalTableScan(table=[[scott, SMALL]])\n";
    verifyLogical(root, expectedLogical);
  }

  /** Quadratic name lookups made this take ~36s at ~112k columns (V2429433093). */
  @Test(timeout = 10_000)
  public void testWideNestedSchemaIsLinear() {
    RelNode root = getRelNode("source=WIDE");
    String expectedLogical =
        "LogicalProject(ID=[$0], ATTRS=[$1], LONE.X=[$3], NAME=[$"
            + (WIDE_SUBFIELDS + 5)
            + "])\n"
            + "  LogicalTableScan(table=[[scott, WIDE]])\n";
    verifyLogical(root, expectedLogical);
  }

  /**
   * {@code fields ID, *} mixes an explicit field with {@code *}, so it expands through the
   * AllFields branch of {@code expandProjectFields} rather than the single-AllFields fast path. ID
   * is already first, so the expansion is an identity projection Calcite elides to the bare scan —
   * but every column is still resolved to a ref first. Resolving each by name was O(columns^2); the
   * timeout catches a regression to that. Same hot path as #5913 / #5956.
   */
  @Test(timeout = 10_000)
  public void testWideMixedAllFieldsExpansionIsLinear() {
    RelNode root = getRelNode("source=WIDE | fields ID, *");
    verifyLogical(root, "LogicalTableScan(table=[[scott, WIDE]])\n");
  }

  /**
   * A broad wildcard ({@code ATTRS.F*}) matches every flattened leaf. Each match was resolved with
   * a linear {@code field(String)} scan, so expanding m matches over n columns was O(n*m); here
   * that is ~100k^2. The timeout catches a regression; the row type must carry exactly the matched
   * leaves.
   */
  @Test(timeout = 10_000)
  public void testWideWildcardExpansionIsLinear() {
    RelNode root = getRelNode("source=WIDE | fields ATTRS.F*");
    assertEquals(WIDE_SUBFIELDS, root.getRowType().getFieldCount());
    assertEquals("ATTRS.F0", root.getRowType().getFieldNames().get(0));
  }

  @Test
  public void testWildcardRenameTargetIsALaterMatch() {
    RelNode root =
        getRelNode(
            "source=SMALL | fields ID, NAME | rename ID as a, NAME as aa | rename a* as aa*");
    // a replaces aa, so the subsequent rename of aa to aaa must still refer to ID.
    verifyLogical(root, "LogicalProject(aaa=[$0])\n  LogicalTableScan(table=[[scott, SMALL]])\n");
  }

  /** A broad rename used to scan the entire column list for each matching leaf (#5994). */
  @Test(timeout = 30_000)
  public void testWideWildcardRename() {
    RelNode root =
        getRelNode(
            "source=WIDE | rename ATTRS.F* as ATTRS.R* | fields ATTRS.R0, ATTRS.R99999, NAME");
    verifyLogical(
        root,
        "LogicalProject(ATTRS.R0=[$5], ATTRS.R99999=[$100004], NAME=[$100005])\n"
            + "  LogicalTableScan(table=[[scott, WIDE]])\n");
  }

  /**
   * Columns: ID, ATTRS (struct), ATTRS.SUB (struct), LONE.X (no LONE parent), ATTRS.SUB.X, then
   * {@code subfields} flattened ATTRS.F* leaves, then NAME.
   */
  static class WideNestedTable implements ScannableTable {
    private final int subfields;

    WideNestedTable(int subfields) {
      this.subfields = subfields;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory factory) {
      RelDataType varchar = factory.createSqlType(SqlTypeName.VARCHAR);
      RelDataType sub = factory.createStructType(List.of(varchar), List.of("X"));
      RelDataTypeFactory.Builder builder =
          factory
              .builder()
              .add("ID", SqlTypeName.INTEGER)
              .add("ATTRS", factory.createStructType(List.of(sub), List.of("SUB")))
              .add("ATTRS.SUB", sub)
              .add("LONE.X", SqlTypeName.VARCHAR)
              .add("ATTRS.SUB.X", SqlTypeName.VARCHAR);
      for (int i = 0; i < subfields; i++) {
        builder.add("ATTRS.F" + i, SqlTypeName.VARCHAR);
      }
      return builder.add("NAME", SqlTypeName.VARCHAR).build();
    }

    @Override
    public Enumerable<@Nullable Object[]> scan(DataContext root) {
      return Linq4j.asEnumerable(ImmutableList.of());
    }

    @Override
    public Statistic getStatistic() {
      return Statistics.of(0d, ImmutableList.of(), RelCollations.createSingleton(0));
    }

    @Override
    public Schema.TableType getJdbcTableType() {
      return Schema.TableType.TABLE;
    }

    @Override
    public boolean isRolledUp(String column) {
      return false;
    }

    @Override
    public boolean rolledUpColumnValidInsideAgg(
        String column,
        SqlCall call,
        @Nullable SqlNode parent,
        @Nullable CalciteConnectionConfig config) {
      return false;
    }
  }
}
