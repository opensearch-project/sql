/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.api.parser;

import org.antlr.v4.runtime.tree.ParseTree;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.sql.ast.statement.Query;
import org.opensearch.sql.ast.statement.Statement;
import org.opensearch.sql.ast.tree.UnresolvedPlan;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.ppl.antlr.PPLSyntaxParser;
import org.opensearch.sql.ppl.parser.AstBuilder;
import org.opensearch.sql.ppl.parser.AstStatementBuilder;

/** PPL query parser that produces {@link UnresolvedPlan} as the native parse result. */
public class PPLQueryParser implements UnifiedQueryParser<UnresolvedPlan> {

  private static final Logger LOG = LogManager.getLogger(PPLQueryParser.class);

  /** Settings containing execution limits and feature flags used by AST builders. */
  private final Settings settings;

  /** Reusable ANTLR-based PPL syntax parser. Stateless and thread-safe. */
  private final PPLSyntaxParser syntaxParser;

  /**
   * @param settings cluster settings for the AST builders and the parser's nesting limit
   */
  public PPLQueryParser(Settings settings) {
    this.settings = settings;
    this.syntaxParser = new PPLSyntaxParser(settings);
  }

  @Override
  public UnresolvedPlan parse(String query) {
    ParseTree cst = syntaxParser.parse(query);
    AstStatementBuilder astStmtBuilder =
        new AstStatementBuilder(
            new AstBuilder(query, settings),
            AstStatementBuilder.StatementBuilderContext.builder().build());
    Statement statement;
    try {
      statement = cst.accept(astStmtBuilder);
    } catch (StackOverflowError e) {
      // Routing parses on the transport thread, where an uncaught stack overflow exits the node.
      throw RegexCommonUtils.recursionAborted(LOG, e);
    }

    if (statement instanceof Query) {
      return ((Query) statement).getPlan();
    }
    throw new UnsupportedOperationException(
        "Only query statements are supported but got " + statement.getClass().getSimpleName());
  }
}
