/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite;

import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.common.setting.Settings;

public record SysLimit(
    Integer querySizeLimit,
    Integer subsearchLimit,
    Integer joinSubsearchLimit,
    RuleCallLimit.Budget ruleCallBudget) {

  public SysLimit(Integer querySizeLimit, Integer subsearchLimit, Integer joinSubsearchLimit) {
    this(querySizeLimit, subsearchLimit, joinSubsearchLimit, RuleCallLimit.Budget.UNLIMITED);
  }

  /** Create SysLimit from Settings. */
  public static SysLimit fromSettings(Settings settings) {
    return settings == null
        ? UNLIMITED_SUBSEARCH
        : new SysLimit(
            settings.getSettingValue(Settings.Key.QUERY_SIZE_LIMIT),
            settings.getSettingValue(Settings.Key.PPL_SUBSEARCH_MAXOUT),
            settings.getSettingValue(Settings.Key.PPL_JOIN_SUBSEARCH_MAXOUT),
            ruleCallBudget(settings));
  }

  private static RuleCallLimit.Budget ruleCallBudget(Settings settings) {
    Integer limit = settings.getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT);
    String enforcement =
        settings.getSettingValue(Settings.Key.CALCITE_PLANNER_RULE_CALL_LIMIT_ENFORCEMENT);
    return new RuleCallLimit.Budget(
        limit == null ? RuleCallLimit.DEFAULT_LIMIT : limit,
        enforcement == null
            ? RuleCallLimit.Enforcement.TRUNCATE
            : RuleCallLimit.Enforcement.of(enforcement));
  }

  /** No limitation on subsearch */
  public static SysLimit UNLIMITED_SUBSEARCH = new SysLimit(10000, 0, 0);

  /** For testing only */
  public static SysLimit DEFAULT = new SysLimit(10000, 10000, 50000);
}
