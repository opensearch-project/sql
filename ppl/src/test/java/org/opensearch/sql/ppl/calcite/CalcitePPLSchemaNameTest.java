/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import static org.junit.Assert.assertEquals;

import java.util.List;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.test.CalciteAssert;
import org.junit.Test;
import org.opensearch.sql.calcite.plan.rule.PPLSimplifyDedupRule;

/**
 * The output column names of a plan must match the names later commands resolve. Calcite's
 * RelBuilder turns an identity project that only renames into a "virtual" rename on its frame and
 * leaves the RelNode untouched, so the final row type (the response schema) kept the old names
 * (#5985, #6017, #6018, #6019).
 */
public class CalcitePPLSchemaNameTest extends CalcitePPLAbstractTest {

  public CalcitePPLSchemaNameTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  private void assertNames(String ppl, String... expected) {
    RelNode root = getRelNode(ppl);
    assertEquals(ppl, List.of(expected), root.getRowType().getFieldNames());
  }

  /** #5985: eval x = x after stats. */
  @Test
  public void testEvalSelfAssignAfterStats() {
    assertNames("source=EMP | stats count() as x | eval x = x | fields x", "x");
    assertNames("source=EMP | stats count() as x by JOB | eval x = x | fields x", "x");
  }

  /** #6017: eval alias after a single-column fields and a where/sort. */
  @Test
  public void testEvalAliasAfterSingleFieldAndFilter() {
    assertNames("source=EMP | fields SAL | where SAL > 0 | eval e = SAL | fields e", "e");
    assertNames("source=EMP | fields SAL | sort SAL | eval e = SAL | fields e", "e");
    assertNames("source=EMP | fields SAL | where SAL > 0 | eval e = SAL | fields e | dedup e", "e");
  }

  /** #6018: PPLSimplifyDedupRule re-projects the final names over LogicalDedup. */
  @Test
  public void testRenameAfterDedupSurvivesSimplifyRule() {
    RelNode raw = getRelNodeRaw("source=EMP | fields ENAME, SAL | dedup ENAME | rename SAL as r");
    HepPlanner planner =
        new HepPlanner(
            new HepProgramBuilder()
                .addRuleInstance(PPLSimplifyDedupRule.DEDUP_SIMPLIFY_RULE)
                .build());
    planner.setRoot(raw);
    RelNode optimized = planner.findBestExp();
    assertEquals(List.of("ENAME", "r"), optimized.getRowType().getFieldNames());
  }

  /** #6018: rename right after dedup. */
  @Test
  public void testRenameAfterDedup() {
    assertNames("source=EMP | fields ENAME, SAL | dedup ENAME | rename SAL as r", "ENAME", "r");
    // sibling: eval after dedup
    assertNames(
        "source=EMP | fields ENAME, SAL | dedup ENAME | eval z = SAL | fields ENAME, z",
        "ENAME",
        "z");
  }

  /** #6019: identical aggregations under different aliases. */
  @Test
  public void testIdenticalAggregationsKeepAliases() {
    assertNames("source=EMP | stats dc(SAL) as a1, dc(SAL) as a2 | fields a2", "a2");
    assertNames("source=EMP | stats dc(SAL) as a1, dc(SAL) as a2 | stats max(a2) as m", "m");
    assertNames("source=EMP | stats count() as c1, count() as c2 | fields c2", "c2");
  }
}
