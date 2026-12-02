/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

/**
 * A string field compared to an integer and a decimal literal in one filter must plan
 * (opensearch-project/sql#5989). Both comparisons coerce the field to DOUBLE; the literals must
 * reach Calcite's range merging with one Java type.
 */
public class CalcitePPLStringNumberCompareTest extends CalcitePPLAbstractTest {

  public CalcitePPLStringNumberCompareTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testStringEqualsDecimalOrInteger() {
    getRelNode("source=EMP | where ENAME = 0.5 or ENAME = 0");
  }

  @Test
  public void testStringEqualsIntegerOrDecimal() {
    getRelNode("source=EMP | where ENAME = 0 or ENAME = 0.5");
  }

  @Test
  public void testMergedFilters() {
    getRelNode("source=EMP | where ENAME = 0.5 | where ENAME = 0");
    getRelNode("source=EMP | where ENAME <= 0.5 | where 0 = ENAME");
  }

  // Review M2: a double field against a string literal and a number literal in one filter
  @Test
  public void testDoubleFieldStringAndNumberRange() {
    String d = "source=EMP | eval d = cast(SAL as double) | ";
    getRelNode(d + "where d > '2' and d < 3");
    getRelNode(d + "where d > '2.5' and d < 3");
    getRelNode(d + "where d > '2' and d < 3.5");
    getRelNode(d + "where d > 2 and d < '3'");
    getRelNode(d + "where d = '2' or d = 3");
    getRelNode(d + "where d = '2' or d = 3.5");
  }

  @Test
  public void testDoubleFieldNonNumericStringStillPlans() {
    getRelNode("source=EMP | eval d = cast(SAL as double) | where d > 'abc' and d < 3");
  }
}
