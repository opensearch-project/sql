/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.calcite;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;

import org.apache.calcite.test.CalciteAssert;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.Test;
import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.common.setting.Settings;

/** The per-query Volcano rule call limit, through the production runner. */
public class CalcitePPLRuleCallLimitTest extends CalcitePPLAbstractTest {

  private static final String QUERY =
      "source=EMP | where SAL > 1000 | stats count() as c by DEPTNO | sort DEPTNO";

  public CalcitePPLRuleCallLimitTest() {
    super(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL);
  }

  private void limit(int limit, String enforcement) {
    doReturn(limit).when(settings).getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT);
    doReturn(enforcement)
        .when(settings)
        .getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT_ENFORCEMENT);
  }

  @Test
  public void testDefaultLimitPlansNormally() {
    assertEquals(3, runWithProductionRunner(QUERY));
    RuleCallLimit.Scope scope = lastProductionContext.ruleCallScope;
    assertFalse(scope.exceeded());
    assertTrue("rule calls should be counted", scope.ruleCalls() > TRUNCATE_LIMIT);
  }

  @Test
  public void testDisabledLimitPlansNormally() {
    limit(0, "reject");
    assertEquals(3, runWithProductionRunner(QUERY));
    assertFalse(lastProductionContext.ruleCallScope.exceeded());
  }

  @Test
  public void testRejectFailsQueryOverLimit() {
    limit(1, "reject");
    Exception e = assertThrows(RuntimeException.class, () -> runWithProductionRunner(QUERY));
    RuleCallLimit.ExceededException exceeded =
        (RuleCallLimit.ExceededException)
            ExceptionUtils.getThrowableList(e).stream()
                .filter(t -> t instanceof RuleCallLimit.ExceededException)
                .findFirst()
                .orElse(null);
    assertNotNull("expected a rule call limit error, got: " + e, exceeded);
    assertTrue(exceeded.getMessage().contains("plugins.calcite.planner.rule_call_limit"));
  }

  @Test
  public void testTruncateKeepsAPlanWhenOneWasFound() {
    // Enough rule calls to reach an implementable plan, not enough to finish exploring.
    limit(TRUNCATE_LIMIT, "truncate");
    assertEquals(3, runWithProductionRunner(QUERY));
    assertTrue(lastProductionContext.ruleCallScope.exceeded());
  }

  @Test
  public void testEnforcementParsing() {
    assertEquals(RuleCallLimit.Enforcement.REJECT, RuleCallLimit.Enforcement.of("REJECT"));
    assertEquals(RuleCallLimit.Enforcement.TRUNCATE, RuleCallLimit.Enforcement.of("truncate"));
    assertThrows(IllegalArgumentException.class, () -> RuleCallLimit.Enforcement.of("warn"));
  }

  private static final int TRUNCATE_LIMIT = 50;
}
