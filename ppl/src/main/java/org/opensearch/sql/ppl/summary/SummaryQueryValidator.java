/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DENSE_RANK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EARLIEST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FIRST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.GEOIP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LAST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LATEST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LIST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOCALTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOCALTIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NOW;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NTH_VALUE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RAND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RANK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ROW_NUMBER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SYSDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TAKE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UNIX_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.VALUES;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.opensearch.sql.common.utils.StringUtils;
import org.opensearch.sql.expression.function.BuiltinFunctionName;
import org.opensearch.sql.ppl.antlr.PPLSyntaxParser;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.BySpanClauseContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.CommandsContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.FieldExpressionContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.FromClauseContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.QueryStatementContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.SpanClauseContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.StatsCommandContext;
import org.opensearch.sql.ppl.antlr.parser.OpenSearchPPLParser.TableSourceClauseContext;

/**
 * Create-time rules for a summary query (kernel doc §3). Every rule is checked and every violation
 * is returned, so a caller can show them all at once. Works on the parse tree alone: it needs no
 * cluster state, so field types and permissions (rules 1's date type, 6) are checked elsewhere.
 */
public final class SummaryQueryValidator {

  public static final String RULE_SYNTAX = "syntax";
  public static final String RULE_WINDOW_STATS = "window_stats";
  public static final String RULE_ALLOWED_COMMANDS = "allowed_commands";
  public static final String RULE_NOTHING_AFTER_STATS = "nothing_after_stats";
  public static final String RULE_DETERMINISTIC = "deterministic_functions";
  public static final String RULE_TARGET = "target";

  /** Characters OpenSearch refuses in an index name, plus the backtick the rewrite quotes with. */
  private static final Pattern FORBIDDEN_IN_TARGET = Pattern.compile("[\\\\/?\"<>|:#`,\\s]");

  /** Commands allowed before the window {@code stats}, by grammar rule. */
  private static final Set<Class<? extends ParserRuleContext>> ALLOWED =
      Set.of(
          OpenSearchPPLParser.WhereCommandContext.class,
          OpenSearchPPLParser.EvalCommandContext.class,
          OpenSearchPPLParser.RexCommandContext.class,
          OpenSearchPPLParser.ParseCommandContext.class,
          OpenSearchPPLParser.FieldsCommandContext.class,
          OpenSearchPPLParser.RenameCommandContext.class);

  private static final String WALL_CLOCK =
      "reads the clock, so a re-run of the same window gives a different answer";
  private static final String ORDER_DEPENDENT =
      "depends on the order documents arrive in, so a re-run of the same window can differ";

  /**
   * {@link BuiltinFunctionName} entries a summary may not call, with why. Everything else in the
   * enum was reviewed as deterministic; {@code SummaryQueryValidatorTest} fails when a new entry is
   * added until it is classified.
   */
  static final Map<BuiltinFunctionName, String> NONDETERMINISTIC = nondeterministic();

  private static Map<BuiltinFunctionName, String> nondeterministic() {
    Map<BuiltinFunctionName, String> m = new EnumMap<>(BuiltinFunctionName.class);
    for (BuiltinFunctionName f :
        List.of(
            NOW,
            CURDATE,
            CURRENT_DATE,
            CURTIME,
            CURRENT_TIME,
            LOCALTIME,
            CURRENT_TIMESTAMP,
            LOCALTIMESTAMP,
            SYSDATE,
            UTC_DATE,
            UTC_TIME,
            UTC_TIMESTAMP)) {
      m.put(f, WALL_CLOCK);
    }
    m.put(UNIX_TIMESTAMP, "with no argument " + WALL_CLOCK);
    m.put(EARLIEST, "as a condition " + WALL_CLOCK);
    m.put(LATEST, "as a condition " + WALL_CLOCK);
    m.put(RAND, "is random, so a re-run of the same window gives a different answer");
    for (BuiltinFunctionName f :
        List.of(TAKE, FIRST, LAST, LIST, VALUES, ROW_NUMBER, NTH_VALUE, RANK, DENSE_RANK)) {
      m.put(f, ORDER_DEPENDENT);
    }
    m.put(GEOIP, "reads an external database that can change between runs of the same window");
    return Map.copyOf(m);
  }

  private static final Pattern NAMED_GROUP = Pattern.compile("\\(\\?<([A-Za-z][A-Za-z0-9]*)>");
  private static final Pattern SPAN_LENGTH = Pattern.compile("([0-9]+)([A-Za-z]+)");

  private SummaryQueryValidator() {}

  /**
   * One broken rule, in the shape of the API's {@code details[]}.
   *
   * @param rule which §3 rule, one of the {@code RULE_*} constants
   * @param command the PPL command it was found in, or empty when it has none
   */
  public record Violation(String rule, String command, String reason, String hint) {}

  /**
   * A query that passed every rule, with what the runner needs to rewrite it per window.
   *
   * @param sourceEnd offset in {@code text} just after the source command
   * @param statsEnd offset in {@code text} just after the window {@code stats}
   * @param timeField the span's field name, unquoted
   * @param timeFieldText the span's field as written in the query, or {@code @timestamp}
   * @param spanName the span's output column name, as PPL names it
   * @param groupKeys the other {@code by} keys' output column names, in query order
   */
  public record SummaryQuery(
      String text,
      int sourceEnd,
      int statsEnd,
      String sourcePattern,
      String timeField,
      String timeFieldText,
      Duration window,
      String spanName,
      List<String> groupKeys) {}

  /**
   * @param query present only when {@code violations} is empty
   */
  public record Result(List<Violation> violations, @Nullable SummaryQuery query) {
    public boolean valid() {
      return violations.isEmpty();
    }
  }

  public static Result validate(String query, String target) {
    ParseTree root;
    try {
      root = new PPLSyntaxParser().parse(query == null ? "" : query);
    } catch (RuntimeException e) {
      return new Result(
          List.of(
              new Violation(
                  RULE_SYNTAX, "", String.valueOf(e.getMessage()), "fix the query's syntax")),
          null);
    }
    return new Check(query).run((OpenSearchPPLParser.RootContext) root, target);
  }

  /** One validation pass; collects violations in query order. */
  private static final class Check {
    private final String text;
    private final List<Violation> violations = new ArrayList<>();

    Check(String text) {
      this.text = text;
    }

    Result run(OpenSearchPPLParser.RootContext root, String target) {
      QueryStatementContext stmt = root.pplStatement().queryStatement();
      if (stmt == null) {
        violation(
            RULE_ALLOWED_COMMANDS,
            "explain",
            "a summary query cannot be an explain statement",
            "remove explain");
        checkTarget(target, null);
        return result(null);
      }
      List<CommandsContext> commands = stmt.commands();
      StatsCommandContext stats = lastStats(commands);
      String sourcePattern = checkSource(stmt.pplCommands());
      checkFunctions(stmt.pplCommands());
      String timeField = null;
      String timeFieldText = null;
      if (stats != null) {
        SpanClauseContext span = stats.statsByClause() == null ? null : spanOf(stats);
        if (span != null) {
          timeFieldText =
              span.fieldExpression() == null ? "@timestamp" : textOf(span.fieldExpression());
          timeField = StringUtils.unquoteIdentifier(timeFieldText);
        }
      }
      boolean afterStats = false;
      for (CommandsContext c : commands) {
        ParserRuleContext cmd = (ParserRuleContext) c.getChild(0);
        String name = commandName(cmd);
        if (cmd == stats) {
          afterStats = true;
          checkFunctions(cmd);
          checkWindowStats(stats);
        } else if (afterStats) {
          violation(
              RULE_NOTHING_AFTER_STATS,
              name,
              "[" + name + "] comes after the window stats",
              "end the query with the window stats; the runner appends the write");
        } else {
          if (!ALLOWED.contains(cmd.getClass())) {
            violation(
                RULE_ALLOWED_COMMANDS,
                name,
                "[" + name + "] is not allowed before the window stats",
                "use only where, eval, rex, parse, fields and rename before the stats");
          } else if (contains(cmd, OpenSearchPPLParser.SubSearchContext.class)) {
            violation(
                RULE_ALLOWED_COMMANDS,
                name,
                "a subsearch reads outside the window",
                "remove the subsearch");
          }
          checkFunctions(cmd);
          if (timeField != null && writes(cmd, timeField)) {
            violation(
                RULE_WINDOW_STATS,
                name,
                "["
                    + name
                    + "] writes or renames away the span field ["
                    + timeField
                    + "] before the stats",
                "span on a field as it is in the source; write the result to a new name");
          }
        }
      }
      if (stats == null) {
        String last =
            commands.isEmpty()
                ? commandName(stmt.pplCommands())
                : commandName((ParserRuleContext) commands.getLast().getChild(0));
        violation(
            RULE_WINDOW_STATS,
            last,
            "the query must end in stats ... by span(<time field>, <window>)",
            "add a stats by span(@timestamp, 5m) as the last command");
      }
      checkTarget(target, sourcePattern);
      if (!violations.isEmpty()) {
        return result(null);
      }
      SummaryQuery q = summary(stmt, stats, sourcePattern, timeField, timeFieldText);
      if (q.groupKeys().contains(q.spanName())) {
        // The output would hold two columns of one name, one a date and one not.
        violation(
            RULE_WINDOW_STATS,
            "stats",
            "the output column ["
                + q.spanName()
                + "] would appear more than once: the span's"
                + " name is also a by key",
            "give the span another name, such as span(@timestamp, 5m) as ts");
        return result(null);
      }
      String timeNamed = outputNamedLikeTheTimeField(stats, q);
      if (timeNamed != null) {
        // A target row with the source's time field passes a later window's time filter whenever
        // the source also reads the target (an alias can add it at any time), and is counted
        // again. Without that column the window query can never match the summary's own rows.
        violation(
            RULE_WINDOW_STATS,
            "stats",
            "the output column ["
                + timeNamed
                + "] has the name of the source's time field, so a source that also reads the"
                + " target would count the summary's own rows",
            "give it another name, such as span(" + q.timeFieldText() + ", 5m) as window_start");
        return result(null);
      }
      String duplicate = duplicateOutput(stats, q);
      if (duplicate != null) {
        // PPL would rename one of them (name_0) and the summary would write a column nobody named.
        violation(
            RULE_WINDOW_STATS,
            "stats",
            "the output column [" + duplicate + "] would appear more than once",
            "give each aggregation and by key its own name");
        return result(null);
      }
      return result(q);
    }

    /** The output column (span, by key or aggregation) named like the time field, if any. */
    @Nullable
    private String outputNamedLikeTheTimeField(StatsCommandContext stats, SummaryQuery q) {
      List<String> names = new ArrayList<>();
      names.add(q.spanName());
      names.addAll(q.groupKeys());
      for (OpenSearchPPLParser.StatsAggTermContext term : stats.statsAggTerm()) {
        if (term.alias != null) names.add(StringUtils.unquoteIdentifier(textOf(term.alias)));
      }
      return names.stream().filter(n -> n.equals(q.timeField())).findFirst().orElse(null);
    }

    /** The first output column name that the span, a by key or an aggregation repeats. */
    @Nullable
    private String duplicateOutput(StatsCommandContext stats, SummaryQuery q) {
      Set<String> seen = new java.util.HashSet<>();
      List<String> names = new ArrayList<>();
      names.add(q.spanName());
      names.addAll(q.groupKeys());
      for (OpenSearchPPLParser.StatsAggTermContext term : stats.statsAggTerm()) {
        names.add(
            term.alias != null
                ? StringUtils.unquoteIdentifier(textOf(term.alias))
                : textOf(term.statsFunction()));
      }
      for (String n : names) {
        if (!seen.add(n)) return n;
      }
      return null;
    }

    private Result result(@Nullable SummaryQuery q) {
      return new Result(List.copyOf(violations), q);
    }

    private SummaryQuery summary(
        QueryStatementContext stmt,
        StatsCommandContext stats,
        String sourcePattern,
        String timeField,
        String timeFieldText) {
      BySpanClauseContext by = stats.statsByClause().bySpanClause();
      String spanName =
          by.alias != null
              ? StringUtils.unquoteIdentifier(by.alias.getText())
              : by.spanClause().getText();
      List<String> keys = new ArrayList<>();
      if (stats.statsByClause().fieldList() != null) {
        for (FieldExpressionContext f : stats.statsByClause().fieldList().fieldExpression()) {
          keys.add(StringUtils.unquoteIdentifier(textOf(f)));
        }
      }
      return new SummaryQuery(
          text,
          stmt.pplCommands().getStop().getStopIndex() + 1,
          stats.getStop().getStopIndex() + 1,
          sourcePattern,
          timeField,
          timeFieldText,
          windowOf(by.spanClause()),
          spanName,
          List.copyOf(keys));
    }

    // --- rule 1 ---

    private void checkWindowStats(StatsCommandContext stats) {
      SpanClauseContext span = stats.statsByClause() == null ? null : spanOf(stats);
      if (span == null) {
        violation(
            RULE_WINDOW_STATS,
            "stats",
            "the window stats must group by span(<time field>, <window>)",
            "add span(@timestamp, 5m) as a by key");
        return;
      }
      try {
        windowOf(span);
      } catch (IllegalArgumentException e) {
        violation(
            RULE_WINDOW_STATS,
            "stats",
            "the span is not a fixed window: " + e.getMessage(),
            "use a span of whole minutes, hours or days, at least 1m, such as 5m");
      }
    }

    @Nullable
    private static SpanClauseContext spanOf(StatsCommandContext stats) {
      BySpanClauseContext by = stats.statsByClause().bySpanClause();
      return by == null ? null : by.spanClause();
    }

    private static Duration windowOf(SpanClauseContext span) {
      String literal = span.value.getText();
      Matcher m = SPAN_LENGTH.matcher(literal);
      if (!m.matches()) {
        throw new IllegalArgumentException("[" + literal + "] has no time unit");
      }
      try {
        return SummaryDuration.fromSpan(Long.parseLong(m.group(1)), m.group(2));
      } catch (NumberFormatException | ArithmeticException e) {
        throw new IllegalArgumentException("[" + literal + "] is too large");
      }
    }

    private boolean writes(ParserRuleContext cmd, String field) {
      if (cmd instanceof OpenSearchPPLParser.EvalCommandContext eval) {
        return eval.evalClause().stream()
            .anyMatch(
                c -> field.equals(StringUtils.unquoteIdentifier(textOf(c.fieldExpression()))));
      }
      if (cmd instanceof OpenSearchPPLParser.RenameCommandContext rename) {
        return rename.renameClause().stream()
            .anyMatch(
                // A wildcard pattern writes (or moves away) every field it matches, so compare
                // the field with the pattern, not its text.
                c ->
                    globMatches(StringUtils.unquoteIdentifier(textOf(c.orignalField)), field)
                        || globMatches(
                            StringUtils.unquoteIdentifier(textOf(c.renamedField)), field));
      }
      if (cmd instanceof OpenSearchPPLParser.RexCommandContext rex) {
        OpenSearchPPLParser.RexExprContext e = rex.rexExpr();
        boolean sed =
            e.rexOption().stream().anyMatch(o -> o.SED() != null)
                && field.equals(StringUtils.unquoteIdentifier(e.field.getText()));
        boolean offset =
            e.rexOption().stream()
                .anyMatch(
                    o ->
                        o.offsetField != null
                            && field.equals(
                                StringUtils.unquoteIdentifier(o.offsetField.getText())));
        return sed || offset || namedGroups(e.pattern).contains(field);
      }
      if (cmd instanceof OpenSearchPPLParser.ParseCommandContext parse) {
        return namedGroups(parse.pattern).contains(field);
      }
      return false;
    }

    private static List<String> namedGroups(ParserRuleContext pattern) {
      List<String> names = new ArrayList<>();
      Matcher m = NAMED_GROUP.matcher(StringUtils.unquoteText(pattern.getText()));
      while (m.find()) {
        names.add(m.group(1));
      }
      return names;
    }

    @Nullable
    private static StatsCommandContext lastStats(List<CommandsContext> commands) {
      StatsCommandContext last = null;
      for (CommandsContext c : commands) {
        if (c.statsCommand() != null) {
          last = c.statsCommand();
        }
      }
      return last;
    }

    // --- rule 2: source ---

    @Nullable
    private String checkSource(OpenSearchPPLParser.PplCommandsContext first) {
      if (!(first.searchCommand() instanceof OpenSearchPPLParser.SearchFromContext search)) {
        String name = commandName(first);
        violation(
            RULE_ALLOWED_COMMANDS,
            name,
            "a summary query must start with source=<index pattern>, not [" + name + "]",
            "start the query with source=<index pattern>");
        return null;
      }
      if (contains(search, OpenSearchPPLParser.TimeModifierExpressionContext.class)) {
        violation(
            RULE_DETERMINISTIC,
            "source",
            "earliest=/latest= time modifiers on the source conflict with the window",
            "remove them; the runner supplies each window's time range");
      }
      FromClauseContext from = search.fromClause();
      TableSourceClauseContext tables =
          from.tableOrSubqueryClause() == null
              ? null
              : from.tableOrSubqueryClause().tableSourceClause();
      String reason = null;
      if (tables == null) {
        reason = "the source must be one index pattern, not a subsearch or function";
      } else if (tables.tableSource().size() != 1) {
        reason = "the source must be one index pattern, not a list";
      } else if (tables.tableSource(0).getText().contains(":")) {
        reason = "the source must be a local index pattern, not a cross-cluster one";
      } else if (StringUtils.unquoteIdentifier(tables.tableSource(0).getText()).contains(",")) {
        // A backtick-quoted list is one token to the parser, but several indices to OpenSearch.
        reason = "the source must be one index pattern, not a list";
      } else if (StringUtils.unquoteIdentifier(tables.tableSource(0).getText()).startsWith("<")) {
        // Date math resolves at run time, so a window would read the index of the day it runs.
        violation(
            RULE_DETERMINISTIC,
            "source",
            "a date-math source resolves to the index of the day a window runs, not of the window",
            "name the index pattern without date math, such as logs-*");
        return null;
      }
      if (reason != null) {
        violation(RULE_ALLOWED_COMMANDS, "source", reason, "use source=<one local index pattern>");
        return null;
      }
      return StringUtils.unquoteIdentifier(tables.tableSource(0).getText());
    }

    // --- rule 4 ---

    /** Every function call under {@code ctx}, found as a name followed by an open parenthesis. */
    private void checkFunctions(ParserRuleContext ctx) {
      String command = commandName(ctx);
      walk(
          ctx,
          node -> {
            if (!(node instanceof ParserRuleContext parent)) {
              return;
            }
            for (int i = 0; i + 1 < parent.getChildCount(); i++) {
              if (!isToken(parent.getChild(i + 1), OpenSearchPPLParser.LT_PRTHS)) {
                continue;
              }
              String name = parent.getChild(i).getText().toLowerCase(Locale.ROOT);
              boolean aggregate =
                  parent instanceof OpenSearchPPLParser.StatsFunctionContext
                      || parent.getParent() instanceof OpenSearchPPLParser.StatsFunctionContext;
              boolean noArgs = noArgs(parent, i + 2);
              resolve(name, aggregate)
                  .filter(f -> denied(f, aggregate, noArgs))
                  .ifPresent(
                      f ->
                          violation(
                              RULE_DETERMINISTIC,
                              command,
                              name + "() " + NONDETERMINISTIC.get(f),
                              f == UNIX_TIMESTAMP
                                  ? "pass a field, as in unix_timestamp(@timestamp)"
                                  : "remove "
                                      + name
                                      + "(); the runner supplies each window's"
                                      + " time range"));
            }
          });
    }

    private static Optional<BuiltinFunctionName> resolve(String name, boolean aggregate) {
      if (aggregate) {
        Optional<BuiltinFunctionName> agg = BuiltinFunctionName.ofAggregation(name);
        if (agg.isPresent()) {
          return agg;
        }
      }
      return BuiltinFunctionName.of(name);
    }

    private static boolean denied(BuiltinFunctionName f, boolean aggregate, boolean noArgs) {
      if (!NONDETERMINISTIC.containsKey(f)) {
        return false;
      }
      if (f == UNIX_TIMESTAMP) {
        return noArgs;
      }
      if (f == EARLIEST || f == LATEST) {
        // The aggregates order by the time field; only the condition form reads the clock.
        return !aggregate;
      }
      return true;
    }

    private static boolean noArgs(ParserRuleContext parent, int argIndex) {
      if (argIndex >= parent.getChildCount()) {
        return true;
      }
      ParseTree args = parent.getChild(argIndex);
      return isToken(args, OpenSearchPPLParser.RT_PRTHS) || args.getChildCount() == 0;
    }

    // --- rule 5, the parts that need no cluster state ---

    private void checkTarget(String target, @Nullable String sourcePattern) {
      String reason = null;
      String hint = null;
      if (target == null || target.isBlank()) {
        reason = "the target index is required";
        hint = "give the name of the index the summary writes to";
      } else if (target.contains("*") || target.contains(",")) {
        reason = "the target must be one concrete index, without wildcards or commas";
        hint = "use a single index name such as summary-errors";
      } else if (target.startsWith(".")) {
        reason = "the target must not be a dot-prefixed index";
        hint = "use a name that does not start with a dot";
      } else if (!target.equals(target.toLowerCase(Locale.ROOT))) {
        reason = "the target must be lower case, as OpenSearch index names are";
        hint = "use only lower case letters in the target name";
      } else if (target.startsWith("_")
          || target.startsWith("-")
          || target.startsWith("+")
          || target.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 255) {
        reason = "the target is not a valid index name";
        hint = "start with a letter or digit, and use at most 255 bytes";
      } else if (target.startsWith("<")) {
        reason = "the target must not use date math; it is one fixed index";
        hint = "use a plain index name such as summary-errors";
      } else if (target.equals("..") || FORBIDDEN_IN_TARGET.matcher(target).find()) {
        // OpenSearch's own index-name rule, so a dry run refuses what create would; a backtick is
        // also refused because the window rewrite quotes the target with backticks.
        reason = "the target is not a valid index name";
        hint = "don't use \\ / ? \" < > | : # ` , or spaces in the target name";
      } else if (sourcePattern != null && globMatches(sourcePattern, target)) {
        reason =
            "the target matches the source pattern ["
                + sourcePattern
                + "], so later windows would read the summary's own output";
        hint = "choose a target index outside the source pattern";
      }
      if (reason != null) {
        violation(RULE_TARGET, "", reason, hint);
      }
    }

    private static boolean globMatches(String glob, String name) {
      StringBuilder regex = new StringBuilder();
      for (String part : glob.split("\\*", -1)) {
        if (!regex.isEmpty()) {
          regex.append(".*");
        }
        regex.append(Pattern.quote(part));
      }
      return Pattern.matches(regex.toString(), name);
    }

    // --- helpers ---

    private void violation(String rule, String command, String reason, String hint) {
      violations.add(new Violation(rule, command, reason, hint));
    }

    private String textOf(ParserRuleContext ctx) {
      return text.substring(ctx.getStart().getStartIndex(), ctx.getStop().getStopIndex() + 1);
    }

    /** The PPL command {@code ctx} is in, by its first keyword; {@code source} for the first. */
    private static String commandName(ParserRuleContext ctx) {
      ParserRuleContext c = ctx;
      while (c != null
          && !(c.getParent() instanceof CommandsContext)
          && !(c.getParent() instanceof OpenSearchPPLParser.PplCommandsContext)
          && !(c instanceof OpenSearchPPLParser.PplCommandsContext)) {
        c = c.getParent();
      }
      if (c == null) {
        return "";
      }
      if (c instanceof OpenSearchPPLParser.PplCommandsContext p && p.getChildCount() > 0) {
        c = (ParserRuleContext) p.getChild(0);
      }
      if (c instanceof OpenSearchPPLParser.SearchFromContext) {
        return "source";
      }
      return c.getStart().getText().toLowerCase(Locale.ROOT);
    }

    private static boolean isToken(ParseTree node, int type) {
      return node instanceof TerminalNode t && t.getSymbol().getType() == type;
    }

    private static boolean contains(ParseTree node, Class<? extends ParserRuleContext> type) {
      boolean[] found = {false};
      walk(
          node,
          n -> {
            if (type.isInstance(n)) {
              found[0] = true;
            }
          });
      return found[0];
    }

    private static void walk(ParseTree node, java.util.function.Consumer<ParseTree> visit) {
      visit.accept(node);
      for (int i = 0; i < node.getChildCount(); i++) {
        walk(node.getChild(i), visit);
      }
    }
  }
}
