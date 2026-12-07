/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.sql.antlr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.opensearch.sql.common.antlr.AstBuildGuard;

/**
 * Drives deeply nested input through the real {@link SQLSyntaxParser} to prove the parse path
 * rejects it with a client error instead of overflowing the stack.
 */
class SQLSyntaxParserNestingTest {

  private final SQLSyntaxParser parser = new SQLSyntaxParser();

  @Test
  void deeplyNestedParensAreRejectedNotCrashing() {
    String query = "SELECT * FROM t WHERE " + "(".repeat(2000) + "1 = 1" + ")".repeat(2000);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> parser.parse(query));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  void longNotChainIsRejectedNotCrashing() {
    String query = "SELECT * FROM t WHERE " + "NOT ".repeat(2000) + "a = 1";
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> parser.parse(query));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }
}
