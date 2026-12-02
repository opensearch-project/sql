/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

/** dc() next to another aggregation (opensearch-project/sql#6016, #6023). */
public class CalcitePPLDcMixedAggregateTest extends CalcitePPLAbstractTest {

  public CalcitePPLDcMixedAggregateTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testDcOfConstantWithAvgByField() {
    RelNode root = getRelNode("source=EMP | eval e = 20 | stats dc(e) as a, avg(SAL) as b by JOB");
    verifyResultCount(root, 5);
  }

  @Test
  public void testDcAndAvgOfGlobalStatsOutput() {
    RelNode root =
        getRelNode("source=EMP | stats count(SAL) as a | stats avg(a) as b, dc(a) as c by a");
    verifyResult(root, "b=14.0; c=1; a=14\n");
  }

  @Test
  public void testSumAndDcGroupedByPreviousAggregate() {
    RelNode root =
        getRelNode(
            "source=EMP | stats avg(SAL) as a1 by SAL | stats sum(SAL) as a2, dc(SAL) as a3 by SAL,"
                + " a1");
    verifyResultCount(root, 12);
  }
}
