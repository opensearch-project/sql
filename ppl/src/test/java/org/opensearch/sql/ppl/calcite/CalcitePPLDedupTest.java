/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import java.util.List;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rules.FilterMergeRule;
import org.apache.calcite.test.CalciteAssert;
import org.junit.Assert;
import org.junit.Test;
import org.opensearch.sql.calcite.plan.rule.PPLSimplifyDedupRule;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper;

public class CalcitePPLDedupTest extends CalcitePPLAbstractTest {

  public CalcitePPLDedupTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  @Test
  public void testDedup1() {
    String ppl = "source=EMP | dedup 1 DEPTNO";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4], SAL=[$5],"
            + " COMM=[$6], DEPTNO=[$7])\n"
            + "  LogicalFilter(condition=[<=($8, 1)])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7], _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION"
            + " BY $7)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($7)])\n"
            + "        LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    String expectedResult =
        "EMPNO=7369; ENAME=SMITH; JOB=CLERK; MGR=7902; HIREDATE=1980-12-17; SAL=800.00; COMM=null;"
            + " DEPTNO=20\n"
            + "EMPNO=7782; ENAME=CLARK; JOB=MANAGER; MGR=7839; HIREDATE=1981-06-09; SAL=2450.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7499; ENAME=ALLEN; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-20; SAL=1600.00;"
            + " COMM=300.00; DEPTNO=30\n";
    verifyResult(root, expectedResult);

    String expectedSparkSql =
        "SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`\n"
            + "FROM (SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`,"
            + " ROW_NUMBER() OVER (PARTITION BY `DEPTNO`) `_row_number_dedup_`\n"
            + "FROM `scott`.`EMP`\n"
            + "WHERE `DEPTNO` IS NOT NULL) `t0`\n"
            + "WHERE `_row_number_dedup_` <= 1";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testDedup2() {
    String ppl = "source=EMP | dedup 2 DEPTNO";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4], SAL=[$5],"
            + " COMM=[$6], DEPTNO=[$7])\n"
            + "  LogicalFilter(condition=[<=($8, 2)])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7], _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION"
            + " BY $7)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($7)])\n"
            + "        LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    String expectedResult =
        "EMPNO=7369; ENAME=SMITH; JOB=CLERK; MGR=7902; HIREDATE=1980-12-17; SAL=800.00; COMM=null;"
            + " DEPTNO=20\n"
            + "EMPNO=7566; ENAME=JONES; JOB=MANAGER; MGR=7839; HIREDATE=1981-02-04; SAL=2975.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7782; ENAME=CLARK; JOB=MANAGER; MGR=7839; HIREDATE=1981-06-09; SAL=2450.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7839; ENAME=KING; JOB=PRESIDENT; MGR=null; HIREDATE=1981-11-17; SAL=5000.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7499; ENAME=ALLEN; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-20; SAL=1600.00;"
            + " COMM=300.00; DEPTNO=30\n"
            + "EMPNO=7521; ENAME=WARD; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-22; SAL=1250.00;"
            + " COMM=500.00; DEPTNO=30\n";
    verifyResult(root, expectedResult);

    String expectedSparkSql =
        "SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`\n"
            + "FROM (SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`,"
            + " ROW_NUMBER() OVER (PARTITION BY `DEPTNO`) `_row_number_dedup_`\n"
            + "FROM `scott`.`EMP`\n"
            + "WHERE `DEPTNO` IS NOT NULL) `t0`\n"
            + "WHERE `_row_number_dedup_` <= 2";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testDedupKeepEmpty1() {
    String ppl = "source=EMP | dedup 1 DEPTNO, JOB keepempty=true";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4], SAL=[$5],"
            + " COMM=[$6], DEPTNO=[$7])\n"
            + "  LogicalFilter(condition=[OR(IS NULL($7), IS NULL($2), <=($8, 1))])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7], _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION"
            + " BY $7, $2)])\n"
            + "      LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    String expectedResult =
        "EMPNO=7934; ENAME=MILLER; JOB=CLERK; MGR=7782; HIREDATE=1982-01-23; SAL=1300.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7782; ENAME=CLARK; JOB=MANAGER; MGR=7839; HIREDATE=1981-06-09; SAL=2450.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7788; ENAME=SCOTT; JOB=ANALYST; MGR=7566; HIREDATE=1987-04-19; SAL=3000.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7499; ENAME=ALLEN; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-20; SAL=1600.00;"
            + " COMM=300.00; DEPTNO=30\n"
            + "EMPNO=7566; ENAME=JONES; JOB=MANAGER; MGR=7839; HIREDATE=1981-02-04; SAL=2975.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7369; ENAME=SMITH; JOB=CLERK; MGR=7902; HIREDATE=1980-12-17; SAL=800.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7900; ENAME=JAMES; JOB=CLERK; MGR=7698; HIREDATE=1981-12-03; SAL=950.00;"
            + " COMM=null; DEPTNO=30\n"
            + "EMPNO=7698; ENAME=BLAKE; JOB=MANAGER; MGR=7839; HIREDATE=1981-01-05; SAL=2850.00;"
            + " COMM=null; DEPTNO=30\n"
            + "EMPNO=7839; ENAME=KING; JOB=PRESIDENT; MGR=null; HIREDATE=1981-11-17; SAL=5000.00;"
            + " COMM=null; DEPTNO=10\n";
    verifyResult(root, expectedResult);

    String expectedSparkSql =
        "SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`\n"
            + "FROM (SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`,"
            + " ROW_NUMBER() OVER (PARTITION BY `DEPTNO`, `JOB`) `_row_number_dedup_`\n"
            + "FROM `scott`.`EMP`) `t`\n"
            + "WHERE `DEPTNO` IS NULL OR `JOB` IS NULL OR `_row_number_dedup_` <= 1";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testDedupKeepEmpty2() {
    String ppl = "source=EMP | dedup 2 DEPTNO, JOB keepempty=true";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4], SAL=[$5],"
            + " COMM=[$6], DEPTNO=[$7])\n"
            + "  LogicalFilter(condition=[OR(IS NULL($7), IS NULL($2), <=($8, 2))])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7], _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION"
            + " BY $7, $2)])\n"
            + "      LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    String expectedResult =
        "EMPNO=7934; ENAME=MILLER; JOB=CLERK; MGR=7782; HIREDATE=1982-01-23; SAL=1300.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7782; ENAME=CLARK; JOB=MANAGER; MGR=7839; HIREDATE=1981-06-09; SAL=2450.00;"
            + " COMM=null; DEPTNO=10\n"
            + "EMPNO=7788; ENAME=SCOTT; JOB=ANALYST; MGR=7566; HIREDATE=1987-04-19; SAL=3000.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7902; ENAME=FORD; JOB=ANALYST; MGR=7566; HIREDATE=1981-12-03; SAL=3000.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7499; ENAME=ALLEN; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-20; SAL=1600.00;"
            + " COMM=300.00; DEPTNO=30\n"
            + "EMPNO=7521; ENAME=WARD; JOB=SALESMAN; MGR=7698; HIREDATE=1981-02-22; SAL=1250.00;"
            + " COMM=500.00; DEPTNO=30\n"
            + "EMPNO=7566; ENAME=JONES; JOB=MANAGER; MGR=7839; HIREDATE=1981-02-04; SAL=2975.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7369; ENAME=SMITH; JOB=CLERK; MGR=7902; HIREDATE=1980-12-17; SAL=800.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7876; ENAME=ADAMS; JOB=CLERK; MGR=7788; HIREDATE=1987-05-23; SAL=1100.00;"
            + " COMM=null; DEPTNO=20\n"
            + "EMPNO=7900; ENAME=JAMES; JOB=CLERK; MGR=7698; HIREDATE=1981-12-03; SAL=950.00;"
            + " COMM=null; DEPTNO=30\n"
            + "EMPNO=7698; ENAME=BLAKE; JOB=MANAGER; MGR=7839; HIREDATE=1981-01-05; SAL=2850.00;"
            + " COMM=null; DEPTNO=30\n"
            + "EMPNO=7839; ENAME=KING; JOB=PRESIDENT; MGR=null; HIREDATE=1981-11-17; SAL=5000.00;"
            + " COMM=null; DEPTNO=10\n";
    verifyResult(root, expectedResult);

    String expectedSparkSql =
        "SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`\n"
            + "FROM (SELECT `EMPNO`, `ENAME`, `JOB`, `MGR`, `HIREDATE`, `SAL`, `COMM`, `DEPTNO`,"
            + " ROW_NUMBER() OVER (PARTITION BY `DEPTNO`, `JOB`) `_row_number_dedup_`\n"
            + "FROM `scott`.`EMP`) `t`\n"
            + "WHERE `DEPTNO` IS NULL OR `JOB` IS NULL OR `_row_number_dedup_` <= 2";
    verifyPPLToSparkSQL(root, expectedSparkSql);
  }

  @Test
  public void testDedupExpr() {
    String ppl =
        "source=EMP | eval NEW_DEPTNO = DEPTNO + 1 | fields EMPNO, ENAME, JOB, DEPTNO, NEW_DEPTNO |"
            + " dedup 1 NEW_DEPTNO";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], DEPTNO=[$3], NEW_DEPTNO=[$4])\n"
            + "  LogicalFilter(condition=[<=($5, 1)])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], DEPTNO=[$3], NEW_DEPTNO=[$4],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $4)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($4)])\n"
            + "        LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], DEPTNO=[$7],"
            + " NEW_DEPTNO=[+(CAST($7):BIGINT, 1)])\n"
            + "          LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    ppl =
        "source=EMP | fields EMPNO, ENAME, JOB, DEPTNO | eval NEW_DEPTNO = DEPTNO + 1 | dedup 1"
            + " NEW_DEPTNO";
    root = getRelNode(ppl);
    verifyLogical(root, expectedLogical);
    ppl =
        "source=EMP | eval NEW_DEPTNO = DEPTNO + 1 | fields NEW_DEPTNO, EMPNO, ENAME, JOB | dedup 1"
            + " JOB";
    root = getRelNode(ppl);
    expectedLogical =
        "LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "  LogicalFilter(condition=[<=($4, 1)])\n"
            + "    LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $3)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($3)])\n"
            + "        LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "          LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    ppl =
        "source=EMP | eval NEW_DEPTNO = DEPTNO + 1 | fields NEW_DEPTNO, EMPNO, ENAME, JOB | sort"
            + " NEW_DEPTNO | dedup 1 NEW_DEPTNO";
    root = getRelNode(ppl);
    // Sort is stripped from below the window and moved to the top to ensure order is preserved
    expectedLogical =
        "LogicalSort(sort0=[$0], dir0=[ASC-nulls-first])\n"
            + "  LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "    LogicalFilter(condition=[<=($4, 1)])\n"
            + "      LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $0 ORDER BY $0 NULLS FIRST)])\n"
            + "        LogicalFilter(condition=[IS NOT NULL($0)])\n"
            + "          LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "            LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
  }

  /** Regression test for https://github.com/opensearch-project/sql/issues/3922 */
  @Test
  public void testSortThenDedup() {
    String ppl = "source=EMP | sort DEPTNO | dedup 1 JOB | fields DEPTNO, ENAME, JOB";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(DEPTNO=[$7], ENAME=[$1], JOB=[$2])\n"
            + "  LogicalSort(sort0=[$7], dir0=[ASC-nulls-first])\n"
            + "    LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7])\n"
            + "      LogicalFilter(condition=[<=($8, 1)])\n"
            + "        LogicalProject(EMPNO=[$0], ENAME=[$1], JOB=[$2], MGR=[$3], HIREDATE=[$4],"
            + " SAL=[$5], COMM=[$6], DEPTNO=[$7], _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION"
            + " BY $2 ORDER BY $7 NULLS FIRST)])\n"
            + "          LogicalFilter(condition=[IS NOT NULL($2)])\n"
            + "            LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    // After fix, the sort order (DEPTNO ASC) must be preserved through dedup.
    // The correct result has DEPTNO in ascending order: 10, 10, 10, 20, 30.
    String expectedResult =
        "DEPTNO=10; ENAME=MILLER; JOB=CLERK\n"
            + "DEPTNO=10; ENAME=KING; JOB=PRESIDENT\n"
            + "DEPTNO=10; ENAME=CLARK; JOB=MANAGER\n"
            + "DEPTNO=20; ENAME=SCOTT; JOB=ANALYST\n"
            + "DEPTNO=30; ENAME=ALLEN; JOB=SALESMAN\n";
    verifyResult(root, expectedResult);
  }

  /** Regression test for https://github.com/opensearch-project/sql/issues/3922 */
  @Test
  public void testSortThenDedupWithEval() {
    String ppl =
        "source=EMP | eval NEW_DEPTNO = DEPTNO + 1 | fields NEW_DEPTNO, EMPNO, ENAME, JOB | sort"
            + " NEW_DEPTNO | dedup 1 NEW_DEPTNO";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalSort(sort0=[$0], dir0=[ASC-nulls-first])\n"
            + "  LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "    LogicalFilter(condition=[<=($4, 1)])\n"
            + "      LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $0 ORDER BY $0 NULLS FIRST)])\n"
            + "        LogicalFilter(condition=[IS NOT NULL($0)])\n"
            + "          LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "            LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    // After fix, the sort order (NEW_DEPTNO ASC) must be preserved through dedup.
    // The correct result has NEW_DEPTNO in ascending order: 11, 21, 31.
    String expectedResult =
        "NEW_DEPTNO=11; EMPNO=7782; ENAME=CLARK; JOB=MANAGER\n"
            + "NEW_DEPTNO=21; EMPNO=7369; ENAME=SMITH; JOB=CLERK\n"
            + "NEW_DEPTNO=31; EMPNO=7499; ENAME=ALLEN; JOB=SALESMAN\n";
    verifyResult(root, expectedResult);
  }

  @Test
  public void testRenameDedup() {
    String ppl =
        "source=EMP | eval TEMP_DEPTNO = DEPTNO + 1 | rename TEMP_DEPTNO as NEW_DEPTNO | fields"
            + " NEW_DEPTNO, EMPNO, ENAME, JOB | dedup 1 NEW_DEPTNO";
    RelNode root = getRelNode(ppl);
    String expectedLogical =
        "LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "  LogicalFilter(condition=[<=($4, 1)])\n"
            + "    LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $0)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($0)])\n"
            + "        LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "          LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    ppl =
        "source=EMP | eval TEMP_DEPTNO = DEPTNO + 1 | rename TEMP_DEPTNO as NEW_DEPTNO | fields"
            + " NEW_DEPTNO, EMPNO, ENAME, JOB | dedup 1 JOB";
    root = getRelNode(ppl);
    expectedLogical =
        "LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "  LogicalFilter(condition=[<=($4, 1)])\n"
            + "    LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $3)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($3)])\n"
            + "        LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "          LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
    ppl =
        "source=EMP | eval TEMP_DEPTNO = DEPTNO + 1 | rename TEMP_DEPTNO as NEW_DEPTNO | fields"
            + " NEW_DEPTNO, EMPNO, ENAME, JOB | sort NEW_DEPTNO | dedup 1 NEW_DEPTNO";
    root = getRelNode(ppl);
    // Sort is stripped from below the window and moved to the top to ensure order is preserved
    expectedLogical =
        "LogicalSort(sort0=[$0], dir0=[ASC-nulls-first])\n"
            + "  LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3])\n"
            + "    LogicalFilter(condition=[<=($4, 1)])\n"
            + "      LogicalProject(NEW_DEPTNO=[$0], EMPNO=[$1], ENAME=[$2], JOB=[$3],"
            + " _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY $0 ORDER BY $0 NULLS FIRST)])\n"
            + "        LogicalFilter(condition=[IS NOT NULL($0)])\n"
            + "          LogicalProject(NEW_DEPTNO=[+(CAST($7):BIGINT, 1)], EMPNO=[$0], ENAME=[$1],"
            + " JOB=[$2])\n"
            + "            LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
  }

  /**
   * Edge case: sort field is projected away before dedup. The sort collation references a field
   * (DEPTNO) that is no longer in the schema after the fields command. The dedup should still work
   * correctly but without the sort-restore optimization since the sort field is unavailable.
   */
  @Test
  public void testSortFieldProjectedAwayBeforeDedup() {
    String ppl = "source=EMP | sort DEPTNO | fields ENAME, JOB | dedup 1 JOB";
    RelNode root = getRelNode(ppl);
    // No restore Sort at top because DEPTNO was projected away
    String expectedLogical =
        "LogicalProject(ENAME=[$0], JOB=[$1])\n"
            + "  LogicalFilter(condition=[<=($2, 1)])\n"
            + "    LogicalProject(ENAME=[$0], JOB=[$1], _row_number_dedup_=[ROW_NUMBER() OVER"
            + " (PARTITION BY $1)])\n"
            + "      LogicalFilter(condition=[IS NOT NULL($1)])\n"
            + "        LogicalProject(ENAME=[$1], JOB=[$2])\n"
            + "          LogicalSort(sort0=[$7], dir0=[ASC-nulls-first])\n"
            + "            LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(root, expectedLogical);
  }

  /**
   * When a user {@code where} precedes {@code dedup}, the user filter sits adjacent to the
   * bucket-non-null filter that PPL emits for the dedup pattern. {@link PPLSimplifyDedupRule} must
   * fold the dedup pattern into a {@link org.opensearch.sql.calcite.plan.rel.LogicalDedup} so that
   * {@code DedupPushdownRule} can match it; otherwise dedup falls through to the in-memory {@code
   * ROW_NUMBER} window form, defeating dedup pushdown to the shard. The user predicate must be
   * preserved as a separate filter below the new {@code LogicalDedup}.
   */
  @Test
  public void testDedupAfterWhereProducesLogicalDedup() {
    String ppl = "source=EMP | where SAL > 1000 | dedup DEPTNO";
    RelNode raw = getRelNodeRaw(ppl);

    // Sanity: the un-merged plan has both the bucket-non-null filter and the user where filter
    // adjacent to each other above the scan — exactly the shape that triggered the original bug.
    String rawExplain = raw.explain();
    Assert.assertTrue(
        "Raw plan should contain the bucket-non-null filter:\n" + rawExplain,
        rawExplain.contains("IS NOT NULL"));
    Assert.assertTrue(
        "Raw plan should contain the user where filter:\n" + rawExplain,
        rawExplain.contains(">($5, 1000)"));
    Assert.assertTrue(
        "Raw plan should contain ROW_NUMBER prior to simplification:\n" + rawExplain,
        rawExplain.contains("ROW_NUMBER"));

    // Apply rules in the order PPLSimplifyDedupRule -> FilterMergeRule.
    HepProgram program =
        new HepProgramBuilder()
            .addRuleInstance(PPLSimplifyDedupRule.DEDUP_SIMPLIFY_RULE)
            .addRuleInstance(FilterMergeRule.Config.DEFAULT.toRule())
            .build();
    RelNode optimized = runHepPlanner(raw, program);

    String optimizedExplain = optimized.explain();
    Assert.assertTrue(
        "Optimized plan should contain LogicalDedup so DedupPushdownRule can match it:\n"
            + optimizedExplain,
        optimizedExplain.contains("LogicalDedup"));
    Assert.assertFalse(
        "Optimized plan should not retain ROW_NUMBER after simplification:\n" + optimizedExplain,
        optimizedExplain.contains("ROW_NUMBER"));
    Assert.assertTrue(
        "User where predicate must be preserved as a filter below LogicalDedup:\n"
            + optimizedExplain,
        optimizedExplain.contains(">($5, 1000)"));
  }

  /**
   * Companion to {@link #testDedupAfterWhereProducesLogicalDedup} that pins the user-visible
   * contract: with a {@code where} preceding {@code dedup}, a {@code LogicalDedup} must be produced
   * regardless of the order in which {@link FilterMergeRule} and {@link PPLSimplifyDedupRule} fire.
   *
   * <p>The simplify rule's bucket-non-null operand predicate is order-independent — it accepts both
   * a pure {@code IS NOT NULL} and an {@code AND} that contains an {@code IS NOT NULL} on a
   * partition key — so {@code FilterMergeRule} firing first no longer disables dedup pushdown. This
   * guards against re-introducing the original regression by reordering, removing, or adding rules
   * to {@code CalciteToolsHelper#HEP_PROGRAM}.
   */
  @Test
  public void testDedupAfterWhereProducesLogicalDedupRegardlessOfRuleOrder() {
    String ppl = "source=EMP | where SAL > 1000 | dedup DEPTNO";
    RelNode raw = getRelNodeRaw(ppl);

    HepProgram program =
        new HepProgramBuilder()
            .addRuleInstance(FilterMergeRule.Config.DEFAULT.toRule())
            .addRuleInstance(PPLSimplifyDedupRule.DEDUP_SIMPLIFY_RULE)
            .build();
    RelNode optimized = runHepPlanner(raw, program);

    String optimizedExplain = optimized.explain();
    Assert.assertTrue(
        "Even with FilterMergeRule firing first, PPLSimplifyDedupRule must still produce"
            + " LogicalDedup so DedupPushdownRule can match it:\n"
            + optimizedExplain,
        optimizedExplain.contains("LogicalDedup"));
    Assert.assertFalse(
        "ROW_NUMBER window form should be removed after simplification:\n" + optimizedExplain,
        optimizedExplain.contains("ROW_NUMBER"));
    Assert.assertTrue(
        "User where predicate must be preserved as a filter below LogicalDedup, even when"
            + " FilterMergeRule fired first and folded it into the bucket-non-null filter:\n"
            + optimizedExplain,
        optimizedExplain.contains(">($5, 1000)"));
  }

  /**
   * Mirrors the exact shape of {@code CalciteToolsHelper.HEP_PROGRAM} used in production ({@code
   * addRuleCollection(List.of(FilterMergeRule, PPLSimplifyDedupRule))}). The two sequenced-{@code
   * addRuleInstance} tests above prove the rule fires under either ordering, but production runs
   * both rules in a single collection instruction. This test pins that exact shape to catch any
   * addRuleCollection-vs-addRuleInstance traversal differences.
   */
  @Test
  public void testDedupAfterWhereProducesLogicalDedupWithProductionHepProgram() {
    String ppl = "source=EMP | where SAL > 1000 | dedup DEPTNO";
    RelNode raw = getRelNodeRaw(ppl);

    HepProgram program =
        new HepProgramBuilder()
            .addRuleCollection(
                List.of(
                    FilterMergeRule.Config.DEFAULT.toRule(),
                    PPLSimplifyDedupRule.DEDUP_SIMPLIFY_RULE))
            .build();
    RelNode optimized = runHepPlanner(raw, program);

    String optimizedExplain = optimized.explain();
    Assert.assertTrue(
        "Production HEP_PROGRAM (addRuleCollection) must still produce LogicalDedup:\n"
            + optimizedExplain,
        optimizedExplain.contains("LogicalDedup"));
    Assert.assertFalse(
        "ROW_NUMBER window form should be removed under production HEP_PROGRAM:\n"
            + optimizedExplain,
        optimizedExplain.contains("ROW_NUMBER"));
  }

  /**
   * RelBuilder.aggregate drops the project above the dedup when the aggregate reads no input
   * column, leaving the aggregate directly on the row-number filter. The dedup must still be
   * simplified so it can be pushed down.
   */
  @Test
  public void testDedupThenCountProducesLogicalDedup() {
    RelNode raw = getRelNodeRaw("source=EMP | dedup 1 DEPTNO | stats count()");
    String expected =
        "LogicalAggregate(group=[{}], count()=[COUNT()])\n"
            + "  LogicalDedup(dedup_fields=[[$7]], allowed_dedup=[1], keepEmpty=[false],"
            + " consecutive=[false])\n"
            + "    LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(CalciteToolsHelper.optimize(raw, null), expected);
  }

  @Test
  public void testDedupThenUnusedProjectionThenCountProducesLogicalDedup() {
    for (String ppl :
        List.of(
            "source=EMP | dedup 1 DEPTNO | fields DEPTNO | stats count()",
            "source=EMP | dedup 1 DEPTNO | eval y = 1 | stats count()",
            "source=EMP | dedup 2 DEPTNO, JOB | stats count()")) {
      String optimized = CalciteToolsHelper.optimize(getRelNodeRaw(ppl), null).explain();
      Assert.assertTrue(ppl + "\n" + optimized, optimized.contains("LogicalDedup"));
      Assert.assertFalse(ppl + "\n" + optimized, optimized.contains("ROW_NUMBER"));
    }
  }

  /** User filters before the dedup are kept below it when the dedup is under an aggregate. */
  @Test
  public void testWhereThenDedupThenCountProducesLogicalDedup() {
    RelNode raw =
        getRelNodeRaw(
            "source=EMP | where SAL > 1000 | where like(ENAME, 'A%') or JOB = 'CLERK'"
                + " | dedup 1 ENAME, JOB, MGR, DEPTNO | stats count()");
    String expected =
        "LogicalAggregate(group=[{}], count()=[COUNT()])\n"
            + "  LogicalDedup(dedup_fields=[[$1, $2, $3, $7]], allowed_dedup=[1],"
            + " keepEmpty=[false], consecutive=[false])\n"
            + "    LogicalFilter(condition=[AND(>($5, 1000), OR(ILIKE($1, 'A%':VARCHAR, '\\'),"
            + " =($2, 'CLERK':VARCHAR)))])\n"
            + "      LogicalTableScan(table=[[scott, EMP]])\n";
    verifyLogical(CalciteToolsHelper.optimize(raw, null), expected);
  }

  /** The simplified plan returns the same count as the ROW_NUMBER window form. */
  @Test
  public void testDedupThenCountResultUnchanged() {
    for (String ppl :
        List.of(
            "source=EMP | dedup 1 DEPTNO | stats count()",
            "source=EMP | dedup 1 DEPTNO, JOB | stats count()",
            "source=EMP | dedup 2 JOB | stats count()",
            "source=EMP | where SAL > 2900 | dedup 1 DEPTNO | eval y = 1 | stats count()")) {
      Object simplified = runScalarWithProductionRunner(ppl);
      Object window = runScalarWithProductionRunner(ppl, CalciteToolsHelper::optimizeForAnalytics);
      Assert.assertEquals(ppl, window, simplified);
    }
    Assert.assertEquals(
        3L,
        ((Number) runScalarWithProductionRunner("source=EMP | dedup 1 DEPTNO | stats count()"))
            .longValue());
  }

  /** keepempty=true is not simplified, so the aggregate variant must leave it alone too. */
  @Test
  public void testDedupKeepEmptyThenCountKeepsRowNumber() {
    RelNode raw = getRelNodeRaw("source=EMP | dedup 1 DEPTNO keepempty=true | stats count()");
    String optimized = CalciteToolsHelper.optimize(raw, null).explain();
    Assert.assertFalse(optimized, optimized.contains("LogicalDedup"));
    Assert.assertTrue(optimized, optimized.contains("ROW_NUMBER"));
  }

  @Test
  public void testOptimizeForAnalyticsKeepsRowNumberFormUnderAggregate() {
    RelNode raw = getRelNodeRaw("source=EMP | dedup 1 DEPTNO | stats count()");
    String analytics = CalciteToolsHelper.optimizeForAnalytics(raw, null).explain();
    Assert.assertFalse(analytics, analytics.contains("LogicalDedup"));
    Assert.assertTrue(analytics, analytics.contains("ROW_NUMBER"));
  }

  private static RelNode runHepPlanner(RelNode root, HepProgram program) {
    HepPlanner planner = new HepPlanner(program);
    planner.setRoot(root);
    return planner.findBestExp();
  }

  /**
   * {@code optimize} collapses dedup into a {@code LogicalDedup} (for Lucene pushdown), which the
   * analytics engine cannot plan. {@code optimizeForAnalytics} omits that rule so dedup keeps the
   * {@code ROW_NUMBER() OVER (PARTITION BY ...)} window form the analytics engine can plan
   * (#22671).
   */
  @Test
  public void testOptimizeForAnalyticsKeepsRowNumberForm() {
    RelNode raw = getRelNodeRaw("source=EMP | where SAL > 1000 | dedup DEPTNO");

    Assert.assertTrue(
        "optimize() should collapse dedup into a LogicalDedup:\n",
        CalciteToolsHelper.optimize(raw, null).explain().contains("LogicalDedup"));

    String analytics = CalciteToolsHelper.optimizeForAnalytics(raw, null).explain();
    Assert.assertFalse(
        "optimizeForAnalytics should not produce a LogicalDedup:\n" + analytics,
        analytics.contains("LogicalDedup"));
    Assert.assertTrue(
        "optimizeForAnalytics should keep the ROW_NUMBER window form:\n" + analytics,
        analytics.contains("ROW_NUMBER"));
    Assert.assertTrue(
        "where predicate should be preserved:\n" + analytics, analytics.contains(">($5, 1000)"));
  }

  /** A dedup-free plan is identical under both optimize variants. */
  @Test
  public void testOptimizeForAnalyticsMatchesOptimizeWithoutDedup() {
    RelNode raw = getRelNodeRaw("source=EMP | where SAL > 1000 | fields DEPTNO");
    Assert.assertEquals(
        CalciteToolsHelper.optimize(raw, null).explain(),
        CalciteToolsHelper.optimizeForAnalytics(raw, null).explain());
  }
}
