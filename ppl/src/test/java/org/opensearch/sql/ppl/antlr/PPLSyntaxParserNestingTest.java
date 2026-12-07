/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.antlr;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import org.junit.Test;
import org.opensearch.sql.common.antlr.AstBuildGuard;

/**
 * Drives deeply nested input through the real {@link PPLSyntaxParser} to prove the parse path
 * rejects it with a client error instead of overflowing the stack.
 */
public class PPLSyntaxParserNestingTest {

  private final PPLSyntaxParser parser = new PPLSyntaxParser();

  @Test
  public void deeplyNestedParensAreRejectedNotCrashing() {
    String query = "source=t | where " + "(".repeat(2000) + "a = 1" + ")".repeat(2000);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> parser.parse(query));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }

  @Test
  public void longNotChainIsRejectedNotCrashing() {
    String query = "source=t | where " + "NOT ".repeat(2000) + "a = 1";
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> parser.parse(query));
    assertEquals(AstBuildGuard.TOO_DEEP, e.getMessage());
  }
}
