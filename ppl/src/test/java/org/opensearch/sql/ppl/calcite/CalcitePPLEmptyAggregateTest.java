/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

/**
 * A global aggregate over an input that was filtered to zero rows must return one NULL row, even
 * when the aggregated column is NOT NULL (the output of an earlier aggregate). Regression tests for
 * opensearch-project/sql#6013.
 */
public class CalcitePPLEmptyAggregateTest extends CalcitePPLAbstractTest {

  public CalcitePPLEmptyAggregateTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  private void assertNullRow(String agg) {
    RelNode root =
        getRelNode("source=EMP | stats count() as c by DEPTNO | where c > 100 | stats " + agg);
    verifyResult(root, "a=null\n");
  }

  @Test
  public void testAvgOverFilteredEmptyBigint() {
    assertNullRow("avg(c) as a");
  }

  @Test
  public void testSumOverFilteredEmptyBigint() {
    assertNullRow("sum(c) as a");
  }

  @Test
  public void testMinOverFilteredEmptyBigint() {
    assertNullRow("min(c) as a");
  }

  @Test
  public void testFirstOverFilteredEmptyBigint() {
    assertNullRow("first(c) as a");
  }

  @Test
  public void testLastOverFilteredEmptyBigint() {
    assertNullRow("last(c) as a");
  }

  @Test
  public void testStddevOverFilteredEmptyBigint() {
    assertNullRow("stddev_pop(c) as a");
  }
}
