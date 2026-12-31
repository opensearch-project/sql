/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.antlr;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.TokenStream;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser;

/**
 * The PPL parser, checking the query's cancellation each time it enters a grammar rule. What the
 * check throws leaves the parse, so a cancelled query stops parsing at its next rule instead of
 * finishing a large query text first. Overriding the rule-entry methods costs one flag read per
 * rule; a parse listener would also make ANTLR dispatch every rule exit and every token to it.
 */
final class CancellationCheckingPPLParser extends OpenSearchPPLParser {

  private final QueryCancellation cancellation;

  CancellationCheckingPPLParser(TokenStream input, QueryCancellation cancellation) {
    super(input);
    this.cancellation = cancellation;
  }

  @Override
  public void enterRule(ParserRuleContext localctx, int state, int ruleIndex) {
    cancellation.checkCancelled();
    super.enterRule(localctx, state, ruleIndex);
  }

  @Override
  public void enterRecursionRule(ParserRuleContext localctx, int ruleIndex) {
    cancellation.checkCancelled();
    super.enterRecursionRule(localctx, ruleIndex);
  }

  @Override
  public void enterRecursionRule(
      ParserRuleContext localctx, int state, int ruleIndex, int precedence) {
    cancellation.checkCancelled();
    super.enterRecursionRule(localctx, state, ruleIndex, precedence);
  }

  @Override
  public void pushNewRecursionContext(ParserRuleContext localctx, int state, int ruleIndex) {
    cancellation.checkCancelled();
    super.pushNewRecursionContext(localctx, state, ruleIndex);
  }
}
