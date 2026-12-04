/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.common.setting.Settings;

class SysLimitRuleCallBudgetTest {

  private static Settings settings(Integer limit, String enforcement) {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT)).thenReturn(limit);
    when(settings.getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT_ENFORCEMENT))
        .thenReturn(enforcement);
    return settings;
  }

  @Test
  void zeroLimitDisablesTheBudget() {
    RuleCallLimit.Budget budget = SysLimit.fromSettings(settings(0, "reject")).ruleCallBudget();

    assertEquals(0, budget.limit());
    assertEquals(RuleCallLimit.Enforcement.REJECT, budget.enforcement());
    assertFalse(budget.isLimited());
  }

  @Test
  void unsetSettingsUseTheDefaults() {
    RuleCallLimit.Budget budget = SysLimit.fromSettings(settings(null, null)).ruleCallBudget();

    assertEquals(RuleCallLimit.DEFAULT_LIMIT, budget.limit());
    assertEquals(RuleCallLimit.Enforcement.TRUNCATE, budget.enforcement());
    assertTrue(budget.isLimited());
  }

  @Test
  void disabledBudgetCountsNothing() {
    RuleCallLimit.Scope scope = RuleCallLimit.newScope(new RuleCallLimit.Budget(0, null));

    assertEquals(0, scope.ruleCalls());
    assertFalse(scope.exceeded());
  }

  @Test
  void invalidEnforcementIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SysLimit.fromSettings(settings(10, "warn")).ruleCallBudget());
  }
}
