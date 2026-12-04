/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.legacy.antlr;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.Test;
import org.opensearch.sql.common.antlr.AstBuildGuard;
import org.opensearch.sql.common.setting.Settings;

/** The legacy analyzer's pre-parse nesting guard: default limit, and the configurable limit. */
public class LegacySqlAnalyzerNestingTest {

  private final SqlAnalysisConfig config = new SqlAnalysisConfig(true, true, 1000);

  private static String nestedWhere(int depth) {
    return "SELECT * FROM t WHERE " + "(".repeat(depth) + "a = 1" + ")".repeat(depth);
  }

  @Test
  public void defaultLimitAllowsModerateNesting() {
    // No settings -> fixed default (1000); a shallowly nested query parses.
    new OpenSearchLegacySqlAnalyzer(config).analyzeSyntax(nestedWhere(6));
  }

  @Test
  public void aConfiguredLimitRejectsDeeperNesting() {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.MAX_EXPRESSION_DEPTH)).thenReturn(5);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new OpenSearchLegacySqlAnalyzer(config, settings).analyzeSyntax(nestedWhere(6)));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }
}
