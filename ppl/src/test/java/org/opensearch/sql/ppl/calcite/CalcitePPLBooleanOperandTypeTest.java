/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

/**
 * Non-boolean operands of {@code not}/{@code and}/{@code or}/{@code xor} and of a {@code where}
 * condition are rejected at analysis with a type error (opensearch-project/sql#5986), instead of
 * reaching codegen or the shard and returning 500.
 */
public class CalcitePPLBooleanOperandTypeTest extends CalcitePPLAbstractTest {

  public CalcitePPLBooleanOperandTypeTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testNotWithNumber() {
    verifyQueryThrowsException(
        "source=EMP | eval x = not EMPNO | fields x", "NOT function expects {[BOOLEAN]}, but got");
  }

  @Test
  public void testAndWithNumberOperand() {
    verifyQueryThrowsException(
        "source=EMP | eval x = EMPNO > 1 and EMPNO | fields x",
        "AND function expects {[BOOLEAN]}, but got [SHORT]");
  }

  @Test
  public void testAndWithLiteralBooleanAndNumber() {
    verifyQueryThrowsException(
        "source=EMP | eval x = true and EMPNO | fields x",
        "AND function expects {[BOOLEAN]}, but got [SHORT]");
  }

  @Test
  public void testOrWithNumberOperand() {
    verifyQueryThrowsException(
        "source=EMP | where EMPNO > 1 or EMPNO", "OR function expects {[BOOLEAN]}, but got");
  }

  @Test
  public void testXorWithStringOperand() {
    verifyQueryThrowsException(
        "source=EMP | where EMPNO > 1 xor ENAME", "XOR function expects {[BOOLEAN]}, but got");
  }

  @Test
  public void testWhereWithNumber() {
    verifyQueryThrowsException(
        "source=EMP | where EMPNO", "WHERE function expects {[BOOLEAN]}, but got [SHORT]");
  }

  @Test
  public void testWhereWithString() {
    verifyQueryThrowsException(
        "source=EMP | where ENAME", "WHERE function expects {[BOOLEAN]}, but got [STRING]");
  }

  @Test
  public void testBooleanOperandsStillAccepted() {
    getRelNode("source=EMP | where EMPNO > 1 and not (SAL < 10) or ENAME = 'a'");
    getRelNode("source=EMP | eval x = isnull(COMM) and true | fields x");
  }
}
