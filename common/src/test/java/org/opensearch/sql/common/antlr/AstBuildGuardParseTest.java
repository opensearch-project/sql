/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.antlr;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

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

  private static Object recurseForever() {
    return recurseForever();
  }
}
