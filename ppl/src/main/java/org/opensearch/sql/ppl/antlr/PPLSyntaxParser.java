/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.antlr;

import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.Lexer;
import org.antlr.v4.runtime.tree.ParseTree;
import org.opensearch.sql.common.antlr.AstBuildGuard;
import org.opensearch.sql.common.antlr.CaseInsensitiveCharStream;
import org.opensearch.sql.common.antlr.Parser;
import org.opensearch.sql.common.antlr.SyntaxAnalysisErrorListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.QueryCancellation;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLLexer;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser;

/** PPL Syntax Parser. */
public class PPLSyntaxParser implements Parser {

  /** Cluster settings used to read the nesting limit; {@code null} uses the fixed default. */
  private final Settings settings;

  /** Creates a parser that applies the fixed default nesting limit. */
  public PPLSyntaxParser() {
    this(null);
  }

  /**
   * Creates a parser that reads its nesting limit from {@code plugins.query.max_expression_depth}.
   *
   * @param settings cluster settings, may be null (uses the fixed default limit)
   */
  public PPLSyntaxParser(Settings settings) {
    this.settings = settings;
  }

  /** Analyze the query syntax. */
  @Override
  public ParseTree parse(String query) {
    return parse(query, QueryCancellation.NONE);
  }

  /** Analyze the query syntax, stopping once {@code cancellation} says the query was cancelled. */
  public ParseTree parse(String query, QueryCancellation cancellation) {
    OpenSearchPPLParser parser = createParser(createLexer(query), cancellation);
    parser.addErrorListener(new SyntaxAnalysisErrorListener());
    return AstBuildGuard.guardParse(settings, query, parser::root);
  }

  /** The parser checks the cancellation at each grammar rule and every 1,024 tokens. */
  private OpenSearchPPLParser createParser(Lexer lexer, QueryCancellation cancellation) {
    return cancellation == QueryCancellation.NONE
        ? new OpenSearchPPLParser(new CommonTokenStream(lexer))
        : new CancellationCheckingPPLParser(
            new CancellationCheckingTokenStream(lexer, cancellation), cancellation);
  }

  private OpenSearchPPLLexer createLexer(String query) {
    return new OpenSearchPPLLexer(new CaseInsensitiveCharStream(query));
  }
}
