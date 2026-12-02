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

  // Review M3: a step between the two stats, and an empty input
  @Test
  public void testCountOverGlobalCountWithEval() {
    verifyResult(
        getRelNode("source=EMP | stats count() as c | eval d = c + 1 | stats count() as n"),
        "n=1\n");
  }

  @Test
  public void testCountOverGlobalCountAfterHeadZero() {
    verifyResult(
        getRelNode("source=EMP | head 0 | stats count() as c | stats count() as n"), "n=1\n");
  }
}
