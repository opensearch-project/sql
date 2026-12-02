/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.fail;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;

public class CalcitePPLCastFunctionTest extends CalcitePPLAbstractTest {

  public CalcitePPLCastFunctionTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testCast() {
    String ppl = "source=EMP | eval a = cast(MGR as string) | fields a";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "" + "LogicalProject(a=[SAFE_CAST($3)])\n" + "  LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);

    // TODO there is no SAFE_CAST() in Spark, the Spark CAST is always safe (return null).
    String expectedSparkSql = "SELECT TRY_CAST(`MGR` AS STRING) `a`\nFROM `scott`.`EMP`";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testCastInsensitive() {
    String ppl = "source=EMP | eval a = cast(MGR as STRING) | fields a";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "" + "LogicalProject(a=[SAFE_CAST($3)])\n" + "  LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);

    String expectedSparkSql = "SELECT TRY_CAST(`MGR` AS STRING) `a`\nFROM `scott`.`EMP`";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testCastOverriding() {
    String ppl = "source=EMP | eval age = cast(MGR as string)";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4], SAL=[$5],"
            + " COMM=[$6], DEPTNO=[$7], age=[SAFE_CAST($3)])\n"
            + "  LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);

    String expectedSparkSql =
        "SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`,"
            + " TRY_CAST(`MGR` AS STRING) `age`\n"
            + "FROM `scott`.`EMP`";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testCastUnknownType() {
    String ppl = "source=EMP | eval a = cast(MGR as UNKNOWN) | fields a";
    try {
      RelNode root = getRelNode(ppl);
      fail("expected error, got " + root);
    } catch (Exception e) {
      assertThat(e.getMessage(), containsString("cast(MGR as UNKNOWN' <-- HERE"));
    }
  }

  @Test
  public void testChainedCast() {
    String ppl = "source=EMP | eval a = cast(cast(MGR as string) as integer) | fields a";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        ""
            + "LogicalProject(a=[SAFE_CAST(SAFE_CAST($3))])\n"
            + "  LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);

    String expectedSparkSql =
        "" + "SELECT TRY_CAST(TRY_CAST(`MGR` AS STRING) AS INTEGER) `a`\n" + "FROM `scott`.`EMP`";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testChainedCast2() {
    String ppl =
        "source=EMP | eval a = cast(concat(cast(MGR as string), '0') as integer) | fields a";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        ""
            + "LogicalProject(a=[SAFE_CAST(CONCAT(SAFE_CAST($3), '0'))])\n"
            + "  LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);

    String expectedResult =
        "a=79020\n"
            + "a=76980\n"
            + "a=76980\n"
            + "a=78390\n"
            + "a=76980\n"
            + "a=78390\n"
            + "a=78390\n"
            + "a=75660\n"
            + "a=null\n"
            + "a=76980\n"
            + "a=77880\n"
            + "a=76980\n"
            + "a=75660\n"
            + "a=77820\n";
    verifyResult(root, expectedResult);

    String expectedSparkSql =
        ""
            + "SELECT TRY_CAST(CONCAT(TRY_CAST(`MGR` AS STRING), '0') AS INTEGER) `a`\n"
            + "FROM `scott`.`EMP`";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testCastBooleanToApproximateNumeric() {
    // COMM is null for 10 of the 14 EMP rows, so COMM > 0 covers true, false and null booleans.
    String ppl =
        "source=EMP | where EMPNO in (7369, 7499, 7844) | eval i = cast(COMM > 0 as int), d ="
            + " cast(COMM > 0 as double), f = cast(COMM > 0 as float) | fields EMPNO, i, d, f";
    RelNode root = getRelNode(ppl);
    String expectedResult =
        ""
            + "EMPNO=7369; i=null; d=null; f=null\n"
            + "EMPNO=7499; i=1; d=1.0; f=1.0\n"
            + "EMPNO=7844; i=0; d=0.0; f=0.0\n";
    verifyResult(root, expectedResult);
  }

  @Test
  public void testCastBooleanLiteralToApproximateNumeric() {
    String ppl =
        "source=EMP | eval d = cast(true as double), f = cast(false as float) | fields d, f |"
            + " head 1";
    RelNode root = getRelNode(ppl);
    verifyResult(root, "d=1.0; f=0.0\n");
  }

  // #6014: SAFE_CAST over a CASE operand failed to compile ("non-final local variable")
  @Test
  public void testChainedCastOfBooleanToNumbers() {
    String ppl =
        "source=EMP | where EMPNO in (7369, 7499, 7844) | eval a = cast(cast(COMM > 0 as int) as"
            + " long), b = cast(cast(COMM > 0 as int) as double), c = cast(cast(COMM > 0 as double)"
            + " as long), d = cast(cast(COMM > 0 as int) as string) | fields EMPNO, a, b, c, d";
    RelNode root = getRelNode(ppl);
    String expectedResult =
        ""
            + "EMPNO=7369; a=null; b=null; c=null; d=null\n"
            + "EMPNO=7499; a=1; b=1.0; c=1; d=1\n"
            + "EMPNO=7844; a=0; b=0.0; c=0; d=0\n";
    verifyResult(root, expectedResult);
  }

  // Review M1: the CASE branches unify to double, so the string form of the int branch is 0.0
  @Test
  public void testCastOfMixedNumericCaseToStringKeepsCaseType() {
    String ppl =
        "source=EMP | where EMPNO in (7499, 7844) | eval x = cast(case(COMM > 0, cast(COMM as"
            + " double) else 0) as string) | fields EMPNO, x";
    RelNode root = getRelNode(ppl);
    verifyResult(root, "EMPNO=7499; x=300.0\nEMPNO=7844; x=0.0\n");
  }

  // #6014 sibling: any CASE operand, not only the boolean rewrite
  @Test
  public void testCastOfCaseExpression() {
    String ppl =
        "source=EMP | where EMPNO in (7369, 7499) | eval a = cast(case(COMM > 0, 5 else 6) as"
            + " long), b = cast(case(COMM > 0, '7' else 'x') as int) | fields EMPNO, a, b";
    RelNode root = getRelNode(ppl);
    verifyResult(root, "EMPNO=7369; a=6; b=null\nEMPNO=7499; a=5; b=7\n");
  }

  // #6015: conversion.md lists datetime to NUMBER as N/A; the cast used to return null
  @Test
  public void testCastDatetimeToNumberIsRejected() {
    for (String expr :
        new String[] {
          "cast(HIREDATE as long)",
          "cast(HIREDATE as double)",
          "cast(cast(HIREDATE as timestamp) as int)",
          "cast(cast(HIREDATE as time) as float)"
        }) {
      try {
        RelNode root = getRelNode("source=EMP | eval a = " + expr + " | fields a");
        fail("expected error, got " + root);
      } catch (Exception e) {
        assertThat(e.getMessage(), containsString("Cannot cast"));
      }
    }
  }
}
