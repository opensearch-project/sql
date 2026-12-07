/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.antlr;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.opensearch.sql.common.setting.Settings;

class AstBuildGuardParseTest {

  @Test
  void stackOverflowInTheParseIsAClientError() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> AstBuildGuard.guardParse("q", AstBuildGuardParseTest::recurseForever));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  void parseResultIsReturned() {
    assertEquals("tree", AstBuildGuard.guardParse("source=t", () -> "tree"));
  }

  @Test
  void nestingAtTheLimitIsAllowed() {
    int n = AstBuildGuard.MAX_PARSE_NESTING;
    AstBuildGuard.checkNesting("(".repeat(n) + "a" + ")".repeat(n));
  }

  @Test
  void nestingOverTheLimitIsRejectedBeforeParsing() {
    int n = AstBuildGuard.MAX_PARSE_NESTING;
    for (String open : new String[] {"(", "[", "{"}) {
      String q = open.repeat(n + 1);
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> AstBuildGuard.guardParse(q, () -> fail("parser must not run")));
      assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
    }
  }

  @Test
  void bracketsInQuotesAreNotCounted() {
    String deep = "(".repeat(AstBuildGuard.MAX_PARSE_NESTING + 1);
    AstBuildGuard.checkNesting("a = '" + deep + "'");
    AstBuildGuard.checkNesting("a = \"" + deep + "\"");
    AstBuildGuard.checkNesting("`" + deep + "` = 1");
    AstBuildGuard.checkNesting("a = 'it\\'s " + deep + "'");
    AstBuildGuard.checkNesting("a = 'it''s " + deep + "'");
    AstBuildGuard.checkNesting(null);
  }

  @Test
  void sequentialBracketsAreNotNesting() {
    AstBuildGuard.checkNesting("(a)".repeat(AstBuildGuard.MAX_PARSE_NESTING * 3));
  }

  @Test
  void aConfiguredLimitIsEnforced() {
    int limit = 10;
    AstBuildGuard.checkNesting("(".repeat(limit) + "a" + ")".repeat(limit), limit);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> AstBuildGuard.guardParse("(".repeat(limit + 1), limit, () -> fail("no parse")));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  void aZeroOrNegativeLimitDisablesTheCheck() {
    String deep = "(".repeat(AstBuildGuard.MAX_PARSE_NESTING + 5);
    AstBuildGuard.checkNesting(deep, 0);
    AstBuildGuard.checkNesting(deep, -1);
    assertEquals("ok", AstBuildGuard.guardParse(deep, 0, () -> "ok"));
  }

  @Test
  void theLimitIsReadFromSettings() {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.MAX_EXPRESSION_DEPTH)).thenReturn(5);
    assertEquals(5, AstBuildGuard.maxParseNesting(settings));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> AstBuildGuard.guardParse(settings, "(".repeat(6), () -> fail("no parse")));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
    assertEquals(
        "tree",
        AstBuildGuard.guardParse(settings, "(".repeat(5) + "a" + ")".repeat(5), () -> "tree"));
  }

  @Test
  void nullSettingsUsesTheDefault() {
    assertEquals(AstBuildGuard.DEFAULT_MAX_DEPTH, AstBuildGuard.maxParseNesting(null));
  }

  @Test
  void anUnsetSettingUsesTheDefault() {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.MAX_EXPRESSION_DEPTH)).thenReturn(null);
    assertEquals(AstBuildGuard.DEFAULT_MAX_DEPTH, AstBuildGuard.maxParseNesting(settings));
  }

  @Test
  void aConsecutiveNotChainIsBounded() {
    int limit = 10;
    AstBuildGuard.checkNesting("WHERE " + "NOT ".repeat(limit) + "a = 1", limit);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                AstBuildGuard.guardParse(
                    "WHERE " + "NOT ".repeat(limit + 1) + "a = 1", limit, () -> fail("no parse")));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  void scatteredNotsDoNotAccumulate() {
    // Each NOT binds to its own operand, so depth stays 1 however many there are.
    int limit = 10;
    AstBuildGuard.checkNesting("NOT a = 1 AND ".repeat(limit * 3) + "NOT z = 1", limit);
  }

  @Test
  void anExclamationChainIsBounded() {
    int limit = 10;
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                AstBuildGuard.guardParse(
                    "!".repeat(limit + 1) + "a", limit, () -> fail("no parse")));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  void unaryRunAndBracketsCombine() {
    int limit = 10;
    // 6 NOTs + 5 open brackets = depth 11 > 10.
    String q = "NOT ".repeat(6) + "(".repeat(5) + "a";
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> AstBuildGuard.guardParse(q, limit, () -> fail("no parse")));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  private static Object recurseForever() {
    return recurseForever();
  }
}
