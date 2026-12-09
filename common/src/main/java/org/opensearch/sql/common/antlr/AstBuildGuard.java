/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.antlr;

import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.utils.StringUtils;

/**
 * Guards AST construction against pathological queries by bounding the depth of parse-tree visitor
 * recursion, rejecting over-nested expressions with an {@link IllegalArgumentException} instead of
 * letting a StackOverflowError crash the node.
 *
 * <p>Holds per-traversal state, so an instance must not be shared across threads.
 */
@RequiredArgsConstructor
public final class AstBuildGuard {

  private static final Logger LOG = LogManager.getLogger(AstBuildGuard.class);

  public static final int DEFAULT_MAX_DEPTH = 1000;

  /** Client message when a query is nested too deeply to parse, build or plan. */
  public static final String TOO_DEEP =
      "The query is nested too deeply; simplify the query or reduce the number of nested"
          + " parentheses, function calls or chained conditions.";

  /**
   * Default deepest bracket nesting a query may have before it reaches a parser. Mirrors {@link
   * #DEFAULT_MAX_DEPTH}: every nesting level adds at least one level of AST recursion, so a query
   * over this depth would also fail the default AST-build guard. The ANTLR parsers need stack that
   * grows faster than the nesting: before this check a deeply nested query overflowed a node's
   * stack during parsing and terminated the node. Used when no {@code
   * plugins.query.max_expression_depth} setting is available; see {@link #guardParse(Settings,
   * String, Supplier)}.
   */
  public static final int MAX_PARSE_NESTING = DEFAULT_MAX_DEPTH;

  /**
   * As {@link #guardParse(String, int, Supplier)} with the nesting limit read from {@code
   * plugins.query.max_expression_depth} (default {@link #DEFAULT_MAX_DEPTH}; {@code 0} or less
   * disables the pre-parse check). The setting is read on each call, so an operator's dynamic
   * update takes effect without a restart. The same setting bounds AST-build depth via {@link
   * #fromSettings(Settings)}.
   *
   * @param settings cluster settings, may be null (uses the default)
   * @param query the query text
   * @param parse the parse to run
   * @param <T> the parse result type
   * @return the parse result
   * @throws IllegalArgumentException if the query is nested too deeply to parse
   */
  public static <T> T guardParse(Settings settings, String query, Supplier<T> parse) {
    return guardParse(query, maxParseNesting(settings), parse);
  }

  /**
   * As {@link #guardParse(String, int, Supplier)} with the fixed default {@link
   * #MAX_PARSE_NESTING}.
   *
   * @param query the query text
   * @param parse the parse to run
   * @param <T> the parse result type
   * @return the parse result
   * @throws IllegalArgumentException if the query is nested too deeply to parse
   */
  public static <T> T guardParse(String query, Supplier<T> parse) {
    return guardParse(query, MAX_PARSE_NESTING, parse);
  }

  /**
   * Parses {@code query} with {@code parse}, failing with an {@link IllegalArgumentException} (a
   * 400) instead of an {@link Error} when the query is nested too deeply. OpenSearch exits on an
   * uncaught {@link Error}. The bracket depth is checked before parsing; a {@link
   * StackOverflowError} that still occurs is caught on the parsing thread, after the stack has
   * unwound, so the handler has room to run.
   *
   * @param query the query text
   * @param maxNesting the deepest bracket nesting allowed; {@code 0} or less disables the check
   * @param parse the parse to run
   * @param <T> the parse result type
   * @return the parse result
   * @throws IllegalArgumentException if the query is nested too deeply to parse
   */
  public static <T> T guardParse(String query, int maxNesting, Supplier<T> parse) {
    checkNesting(query, maxNesting);
    try {
      return parse.get();
    } catch (StackOverflowError e) {
      // A long operator chain with no brackets can slip past checkNesting's bound and still
      // overflow here; this is the last line of defence before the node would exit.
      throw tooDeep();
    }
  }

  /**
   * The configured pre-parse nesting limit, or {@link #DEFAULT_MAX_DEPTH} when unset.
   *
   * @param settings cluster settings, may be null
   * @return the configured {@code plugins.query.max_expression_depth}, or the default
   */
  public static int maxParseNesting(Settings settings) {
    Integer configured =
        settings == null ? null : settings.getSettingValue(Settings.Key.MAX_EXPRESSION_DEPTH);
    return configured == null ? DEFAULT_MAX_DEPTH : configured;
  }

  /** As {@link #checkNesting(String, int)} with the fixed default {@link #MAX_PARSE_NESTING}. */
  public static void checkNesting(String query) {
    checkNesting(query, MAX_PARSE_NESTING);
  }

  /**
   * Fails if {@code query} would drive the parser deeper than {@code maxNesting} levels of
   * recursive descent, counting both bracket nesting ({@code ( [ {}) and runs of consecutive unary
   * prefix operators ({@code NOT}, {@code !}). A {@code maxNesting} of {@code 0} or less disables
   * the check. It does not bound every pathological shape (e.g. a long binary chain such as {@code
   * a OR a OR ...}); the {@link StackOverflowError} catch in {@link #guardParse(String, int,
   * Supplier)} remains the backstop for those.
   *
   * @param query the query text, may be null
   * @param maxNesting the deepest nesting allowed; {@code 0} or less disables the check
   * @throws IllegalArgumentException if the query is nested too deeply
   */
  public static void checkNesting(String query, int maxNesting) {
    if (maxNesting > 0 && query != null && deepestNesting(query, maxNesting) > maxNesting) {
      throw tooDeep();
    }
  }

  /** Logs that a query was rejected for excessive nesting and builds the client error. */
  private static IllegalArgumentException tooDeep() {
    LOG.warn(
        "Rejected a query nested too deeply to parse safely (plugins.query.max_expression_depth).");
    return new IllegalArgumentException(TOO_DEEP);
  }

  /**
   * Deepest parser recursion the query forces: bracket nesting plus runs of consecutive unary
   * prefix operators ({@code NOT}, {@code !}), each of which adds one level of recursive-descent
   * parsing. A unary run resets once an operand is seen, so unrelated {@code NOT}s across a flat
   * list do not accumulate. Brackets inside quoted strings and back-quoted identifiers are not
   * counted; a backslash escapes the next character inside single/double quotes only (the ANTLR
   * lexers do not treat it as an escape inside back-quotes), and a doubled quote closes and reopens
   * the span. Stops early once over {@code limit}.
   */
  private static int deepestNesting(String query, int limit) {
    int brackets = 0;
    int unaryRun = 0;
    int deepest = 0;
    char quote = 0;
    int wordStart = -1;
    for (int i = 0; i < query.length() && deepest <= limit; i++) {
      char c = query.charAt(i);
      if (quote != 0) {
        if (c == '\\' && quote != '`') {
          i++;
        } else if (c == quote) {
          quote = 0;
        }
        continue;
      }
      if (Character.isLetterOrDigit(c) || c == '_') {
        if (wordStart < 0) {
          wordStart = i;
        }
        continue;
      }
      if (wordStart >= 0) {
        if (isNot(query, wordStart, i)) {
          deepest = Math.max(deepest, brackets + ++unaryRun);
        } else {
          unaryRun = 0;
        }
        wordStart = -1;
      }
      if (c == '\'' || c == '"' || c == '`') {
        quote = c;
      } else if (c == '(' || c == '[' || c == '{') {
        deepest = Math.max(deepest, ++brackets + unaryRun);
      } else if (c == ')' || c == ']' || c == '}') {
        if (brackets > 0) {
          brackets--;
        }
      } else if (c == '!') {
        deepest = Math.max(deepest, brackets + ++unaryRun);
      }
    }
    return deepest;
  }

  /** Whether {@code query[start, end)} is the keyword {@code NOT}, case-insensitive. */
  private static boolean isNot(String query, int start, int end) {
    return end - start == 3
        && (query.charAt(start) | 0x20) == 'n'
        && (query.charAt(start + 1) | 0x20) == 'o'
        && (query.charAt(start + 2) | 0x20) == 't';
  }

  /** Maximum nesting depth allowed; {@code 0} or less means unlimited. */
  private final int maxDepth;

  /** Live nesting depth of the in-progress traversal; resets to 0 between top-level visits. */
  private int depth = 0;

  public AstBuildGuard() {
    this(DEFAULT_MAX_DEPTH);
  }

  /** Builds a guard from the configured {@code plugins.query.max_expression_depth} setting. */
  public static AstBuildGuard fromSettings(Settings settings) {
    Integer configured =
        settings == null ? null : settings.getSettingValue(Settings.Key.MAX_EXPRESSION_DEPTH);
    return new AstBuildGuard(configured == null ? DEFAULT_MAX_DEPTH : configured);
  }

  /**
   * Runs a single AST-build descent under the configured guardrails.
   *
   * @param visit the visitor descent to execute
   * @return the result of {@code visit}
   * @throws IllegalArgumentException if a positive maximum depth is configured and would be
   *     exceeded
   */
  public <T> T enforce(Supplier<T> visit) {
    if (maxDepth > 0 && depth >= maxDepth) {
      throw new IllegalArgumentException(
          StringUtils.format(
              "Expression nesting depth exceeds the maximum allowed [%d]; simplify the query or"
                  + " reduce the number of chained conditions.",
              maxDepth));
    }
    depth++;
    try {
      return visit.get();
    } finally {
      depth--;
    }
  }
}
