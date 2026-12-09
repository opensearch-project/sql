/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.sql.antlr;

import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.tree.ParseTree;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.sql.common.antlr.AstBuildGuard;
import org.opensearch.sql.common.antlr.CaseInsensitiveCharStream;
import org.opensearch.sql.common.antlr.Parser;
import org.opensearch.sql.common.antlr.SyntaxAnalysisErrorListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.sql.antlr.parser.OpenSearchSQLLexer;
import org.opensearch.sql.sql.antlr.parser.OpenSearchSQLParser;

/** SQL syntax parser which encapsulates an ANTLR parser. */
public class SQLSyntaxParser implements Parser {
  private static final Logger LOG = LogManager.getLogger(SQLSyntaxParser.class);

  /** Cluster settings used to read the nesting limit; {@code null} uses the fixed default. */
  private final Settings settings;

  /** Creates a parser that applies the fixed default nesting limit. */
  public SQLSyntaxParser() {
    this(null);
  }

  /**
   * Creates a parser that reads its nesting limit from {@code plugins.query.max_expression_depth}.
   *
   * @param settings cluster settings, may be null (uses the fixed default limit)
   */
  public SQLSyntaxParser(Settings settings) {
    this.settings = settings;
  }

  /**
   * Parse a SQL query by ANTLR parser.
   *
   * @param query a SQL query
   * @return parse tree root
   */
  @Override
  public ParseTree parse(String query) {
    AnonymizerListener anonymizer = new AnonymizerListener();

    OpenSearchSQLLexer lexer = new OpenSearchSQLLexer(new CaseInsensitiveCharStream(query));
    OpenSearchSQLParser parser = new OpenSearchSQLParser(new CommonTokenStream(lexer));
    parser.addErrorListener(new SyntaxAnalysisErrorListener());
    parser.addParseListener(anonymizer);

    ParseTree parseTree = AstBuildGuard.guardParse(settings, query, parser::root);
    LOG.info("New Engine Request Query: {}", anonymizer.getAnonymizedQueryString());

    return parseTree;
  }
}
