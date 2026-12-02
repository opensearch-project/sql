/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

/** A stats that reads no column of a preceding global stats (opensearch-project/sql#5984). */
public class CalcitePPLGlobalStatsChainTest extends CalcitePPLAbstractTest {

  public CalcitePPLGlobalStatsChainTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testCountOverGlobalCount() {
    verifyResult(getRelNode("source=EMP | stats count() as a | stats count() as c"), "c=1\n");
  }

  @Test
  public void testCountOverGlobalAvg() {
    verifyResult(getRelNode("source=EMP | stats avg(SAL) as a | stats count() as c"), "c=1\n");
  }
}
