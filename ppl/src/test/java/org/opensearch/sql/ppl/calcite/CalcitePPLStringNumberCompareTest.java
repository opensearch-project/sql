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

  // Review (Kai): exponent strings have a negative BigDecimal scale and huge values overflow the
  // exact literal's type; both must keep the DOUBLE path.
  @Test
  public void testExponentAndHugeStringLiteralsPlan() {
    getRelNode("source=EMP | where EMPNO < '1e5'");
    getRelNode("source=EMP | where SAL > '1.5e3'");
    getRelNode("source=EMP | eval d = cast(SAL as double) | where d > '1e3' and d < 5000");
    getRelNode("source=EMP | where SAL > '1234567890123456789012345678901234567890'");
    getRelNode("source=EMP | where SAL > '1e999999999'");
  }

  @Test
  public void testHugeStringLiteralIsNotTypedBigint() {
    String plan =
        org.apache.calcite.plan.RelOptUtil.toString(
            getRelNode("source=EMP | where EMPNO > '1234567890123456789012345678901234567890'"));
    org.junit.Assert.assertFalse(
        plan, plan.contains("1234567890123456789012345678901234567890:BIGINT"));
  }
}
