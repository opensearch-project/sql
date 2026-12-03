/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.Test;
import org.opensearch.sql.expression.function.BuiltinFunctionName;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.Result;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.SummaryQuery;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.Violation;

public class SummaryQueryValidatorTest {

  private static final String TARGET = "summary-errors";
  private static final String STATS =
      " | stats count() as total by span(@timestamp, 5m) as ts, service";

  // --- accepted ---

  @Test
  public void acceptsKernelDocExample() {
    Result r =
        SummaryQueryValidator.validate(
            "source=logs-* | where status >= 500 | stats count() as total_errors,"
                + " dc(client_ip) as total_clients by span(@timestamp, 5m) as ts, service",
            TARGET);
    assertEquals(List.of(), r.violations());
    SummaryQuery q = r.query();
    assertNotNull(q);
    assertEquals("logs-*", q.sourcePattern());
    assertEquals("@timestamp", q.timeField());
    assertEquals(Duration.ofMinutes(5), q.window());
    assertEquals("ts", q.spanName());
    assertEquals(List.of("service"), q.groupKeys());
  }

  @Test
  public void acceptsEveryAllowlistedCommandBeforeStats() {
    assertValid(
        "source=logs | where status >= 500 | eval slow = latency_ms > 100"
            + " | rex field=message \"(?<code>\\d+)\" | parse message '(?<word>\\w+) .*'"
            + " | fields @timestamp, service, slow, code | rename service as svc"
            + " | stats count() as total by span(@timestamp, 1h) as ts, svc");
  }

  @Test
  public void acceptsImplicitTimestampAndNoAliasUsingPplDefaultNames() {
    SummaryQuery q = assertValid("source=logs | stats count() as c by span(5m), `service`");
    assertEquals("@timestamp", q.timeField());
    assertEquals("span(5m)", q.spanName());
    assertEquals(List.of("service"), q.groupKeys());
  }

  @Test
  public void acceptsSpanAfterKeysAndDays() {
    SummaryQuery q =
        assertValid(
            "source=logs | stats avg(latency_ms) as avg_latency by service, span(ts, 1d) as day");
    assertEquals("ts", q.timeField());
    assertEquals(Duration.ofDays(1), q.window());
    assertEquals("day", q.spanName());
    assertEquals(List.of("service"), q.groupKeys());
  }

  @Test
  public void acceptsSearchTermsOnSource() {
    SummaryQuery q = assertValid("source=logs status=500" + STATS);
    assertEquals("logs", q.sourcePattern());
  }

  @Test
  public void acceptsDeterministicAggregatesAndArgumentedUnixTimestamp() {
    assertValid(
        "source=logs | eval epoch = unix_timestamp(@timestamp) | stats earliest(status) as e,"
            + " latest(status) as l, percentile(latency_ms, 90) as p90, dc(client_ip) as"
            + " total_clients, max(epoch) as max_epoch by span(@timestamp, 5m) as ts");
  }

  // --- rule 1: ends in the window stats ---

  @Test
  public void rejectsMissingStats() {
    assertOnly("source=logs | where status > 1", "window_stats", "where");
  }

  @Test
  public void rejectsStatsWithoutSpan() {
    assertOnly("source=logs | stats count() by service", "window_stats", "stats");
  }

  @Test
  public void rejectsNumericSpan() {
    assertOnly("source=logs | stats count() by span(status, 10) as b", "window_stats", "stats");
  }

  @Test
  public void rejectsSubMinuteAndCalendarSpans() {
    assertOnly(
        "source=logs | stats count() by span(@timestamp, 30s) as ts", "window_stats", "stats");
    assertOnly(
        "source=logs | stats count() by span(@timestamp, 1M) as ts", "window_stats", "stats");
    assertOnly(
        "source=logs | stats count() by span(@timestamp, 1y) as ts", "window_stats", "stats");
    assertOnly(
        "source=logs | stats count() by span(@timestamp, 1w) as ts", "window_stats", "stats");
  }

  @Test
  public void rejectsSpanFieldWrittenBeforeStats() {
    // The runner filters and prunes on the span field as it is in the source.
    assertOnly(
        "source=logs | eval @timestamp = date_add(@timestamp, interval 1 hour)" + STATS,
        "window_stats",
        "eval");
    assertOnly(
        "source=logs | rename event_time as ts | stats count() by span(ts, 5m) as w",
        "window_stats",
        "rename");
    assertOnly(
        "source=logs | rename ts as t2 | stats count() by span(ts, 5m) as w",
        "window_stats",
        "rename");
    assertOnly(
        "source=logs | rex field=message \"(?<ts>\\S+)\" | stats count() by span(ts, 5m) as w",
        "window_stats",
        "rex");
    assertOnly(
        "source=logs | parse message '(?<ts>\\S+) .*' | stats count() by span(ts, 5m) as w",
        "window_stats",
        "parse");
    assertOnly(
        "source=logs | rex field=ts mode=sed \"s/Z$//\" | stats count() by span(ts, 5m) as w",
        "window_stats",
        "rex");
    assertOnly(
        "source=logs | rex field=message \"(?<code>\\d+)\" offset_field=ts"
            + " | stats count() by span(ts, 5m) as w",
        "window_stats",
        "rex");
    // Reading the span field, or sed on another field, is not a write.
    assertValid(
        "source=logs | rex field=message mode=sed \"s/a/b/\" | eval hour = hour(ts)"
            + " | stats count() by span(ts, 5m) as w");
  }

  // --- rule 2: allowlist before the stats ---

  @Test
  public void rejectsEachNonAllowlistedCommandByName() {
    Map<String, String> cases =
        Map.ofEntries(
            Map.entry("head", "source=logs | head 10" + STATS),
            Map.entry("sort", "source=logs | sort status" + STATS),
            Map.entry("dedup", "source=logs | dedup client_ip" + STATS),
            Map.entry("top", "source=logs | top service" + STATS),
            Map.entry("rare", "source=logs | rare service" + STATS),
            Map.entry("eventstats", "source=logs | eventstats count() as n" + STATS),
            Map.entry("streamstats", "source=logs | streamstats count() as n" + STATS),
            Map.entry("join", "source=logs | join left=a right=b on a.id = b.id other" + STATS),
            Map.entry("lookup", "source=logs | lookup hosts host" + STATS),
            Map.entry("append", "source=logs | append [ source=other ]" + STATS),
            Map.entry("appendcol", "source=logs | appendcol [ stats count() ]" + STATS),
            Map.entry("table", "source=logs | table @timestamp, service" + STATS),
            Map.entry("fillnull", "source=logs | fillnull with 0 in status" + STATS),
            Map.entry("stats", "source=logs | stats count() as n by service" + STATS));
    cases.forEach((command, query) -> assertOnly(query, "allowed_commands", command));
  }

  @Test
  public void rejectsSubsearchInWhere() {
    assertOnly(
        "source=logs | where client_ip in [ source=blocked | fields ip ]" + STATS,
        "allowed_commands",
        "where");
  }

  @Test
  public void rejectsMultipleOrRemoteOrSubqueryOrFunctionSources() {
    assertOnly("source=a,b" + STATS, "allowed_commands", "source");
    assertOnly("source=remote:logs" + STATS, "allowed_commands", "source");
    assertOnly("source=[ source=logs | where status > 1 ]" + STATS, "allowed_commands", "source");
  }

  @Test
  public void rejectsNonSearchFirstCommands() {
    assertEquals(
        List.of("allowed_commands:describe", "window_stats:describe"),
        ruleAndCommand(SummaryQueryValidator.validate("describe logs", TARGET)));
    assertOnly("explain source=logs" + STATS, "allowed_commands", "explain");
  }

  @Test
  public void collectIsUnknownSoRejected() {
    // collect is added by the runner; a user's own is rejected (today as a syntax error).
    Result r = SummaryQueryValidator.validate("source=logs" + STATS + " | collect index=x", TARGET);
    assertFalse(r.violations().isEmpty());
    assertNull(r.query());
  }

  // --- rule 3: nothing after the window stats ---

  @Test
  public void rejectsEveryCommandAfterStats() {
    Result r =
        SummaryQueryValidator.validate(
            "source=logs" + STATS + " | where total > 1 | head 5", TARGET);
    assertEquals(
        List.of("nothing_after_stats:where", "nothing_after_stats:head"), ruleAndCommand(r));
  }

  // --- rule 4: deterministic functions only ---

  @Test
  public void rejectsWallClockRandomOrderDependentAndExternalFunctions() {
    Map<String, String> cases =
        Map.ofEntries(
            Map.entry("now", "source=logs | where @timestamp > now()" + STATS),
            Map.entry("curdate", "source=logs | eval d = curdate()" + STATS),
            Map.entry("current_date", "source=logs | eval d = current_date()" + STATS),
            Map.entry("curtime", "source=logs | eval d = curtime()" + STATS),
            Map.entry("current_time", "source=logs | eval d = current_time()" + STATS),
            Map.entry("current_timestamp", "source=logs | eval d = current_timestamp()" + STATS),
            Map.entry("localtime", "source=logs | eval d = localtime()" + STATS),
            Map.entry("localtimestamp", "source=logs | eval d = localtimestamp()" + STATS),
            Map.entry("sysdate", "source=logs | eval d = sysdate()" + STATS),
            Map.entry("utc_date", "source=logs | eval d = utc_date()" + STATS),
            Map.entry("utc_time", "source=logs | eval d = utc_time()" + STATS),
            Map.entry("utc_timestamp", "source=logs | eval d = utc_timestamp()" + STATS),
            Map.entry("unix_timestamp", "source=logs | eval d = unix_timestamp()" + STATS),
            Map.entry("earliest", "source=logs | where earliest('-1h', @timestamp)" + STATS),
            Map.entry("latest", "source=logs | where latest('now', @timestamp)" + STATS),
            Map.entry("rand", "source=logs | eval r = rand()" + STATS),
            Map.entry("geoip", "source=logs | eval g = geoip('my-ds', client_ip)" + STATS),
            Map.entry("take", "source=logs | stats take(status, 2) as t by span(@timestamp, 5m)"),
            Map.entry("first", "source=logs | stats first(status) as f by span(@timestamp, 5m)"),
            Map.entry("last", "source=logs | stats last(status) as l by span(@timestamp, 5m)"),
            Map.entry("list", "source=logs | stats list(status) as l by span(@timestamp, 5m)"),
            Map.entry("values", "source=logs | stats values(status) as v by span(@timestamp, 5m)"));
    cases.forEach(
        (fn, query) -> {
          Result r = SummaryQueryValidator.validate(query, TARGET);
          assertEquals(query, 1, r.violations().size());
          Violation v = r.violations().get(0);
          assertEquals(query, "deterministic_functions", v.rule());
          assertTrue(query + " -> " + v.reason(), v.reason().contains(fn + "("));
        });
  }

  @Test
  public void rejectsNondeterministicFunctionNestedInsideAnAggregate() {
    assertOnly(
        "source=logs | stats sum(if(earliest('-1h', @timestamp), 1, 0)) as recent"
            + " by span(@timestamp, 5m) as ts",
        "deterministic_functions",
        "stats");
  }

  @Test
  public void rejectsTimeModifiersOnSource() {
    assertOnly("source=logs earliest=-1h" + STATS, "deterministic_functions", "source");
    assertOnly(
        "source=logs latest='2026-11-01 00:00:00'" + STATS, "deterministic_functions", "source");
  }

  @Test
  public void everyBuiltinFunctionIsClassified() {
    // A new BuiltinFunctionName entry fails here until someone decides whether a re-run of a
    // window can give a different answer with it.
    Set<String> denied =
        SummaryQueryValidator.NONDETERMINISTIC.keySet().stream()
            .map(Enum::name)
            .collect(Collectors.toSet());
    Set<String> overlap = new TreeSet<>(denied);
    overlap.retainAll(REVIEWED_DETERMINISTIC);
    assertEquals("classified both ways", Set.of(), overlap);
    Set<String> unclassified =
        Arrays.stream(BuiltinFunctionName.values())
            .map(Enum::name)
            .filter(n -> !denied.contains(n) && !REVIEWED_DETERMINISTIC.contains(n))
            .collect(Collectors.toCollection(TreeSet::new));
    assertEquals("unclassified BuiltinFunctionName entries", Set.of(), unclassified);
    Set<String> stale = new TreeSet<>(REVIEWED_DETERMINISTIC);
    stale.removeAll(EnumSet.allOf(BuiltinFunctionName.class).stream().map(Enum::name).toList());
    assertEquals("names no longer in BuiltinFunctionName", Set.of(), stale);
  }

  @Test
  public void everyDeniedFunctionHasARejectionCase() {
    // Each denied entry is exercised by a real query above, by its PPL name.
    Set<String> covered =
        Set.of(
            "NOW",
            "CURDATE",
            "CURRENT_DATE",
            "CURTIME",
            "CURRENT_TIME",
            "CURRENT_TIMESTAMP",
            "LOCALTIME",
            "LOCALTIMESTAMP",
            "SYSDATE",
            "UTC_DATE",
            "UTC_TIME",
            "UTC_TIMESTAMP",
            "UNIX_TIMESTAMP",
            "EARLIEST",
            "LATEST",
            "RAND",
            "GEOIP",
            "TAKE",
            "FIRST",
            "LAST",
            "LIST",
            "VALUES");
    Set<String> windowOnly = Set.of("ROW_NUMBER", "NTH_VALUE", "RANK", "DENSE_RANK");
    Set<String> denied =
        SummaryQueryValidator.NONDETERMINISTIC.keySet().stream()
            .map(Enum::name)
            .collect(Collectors.toCollection(TreeSet::new));
    Set<String> expected = new TreeSet<>(covered);
    expected.addAll(windowOnly);
    assertEquals(expected, denied);
  }

  // --- rule 5 (pure part): target ---

  @Test
  public void rejectsBadTargets() {
    String q = "source=logs-*" + STATS;
    assertOnly(SummaryQueryValidator.validate(q, "summary-*"), "target");
    assertOnly(SummaryQueryValidator.validate(q, "a,b"), "target");
    assertOnly(SummaryQueryValidator.validate(q, ".hidden"), "target");
    assertOnly(SummaryQueryValidator.validate(q, " "), "target");
    assertOnly(SummaryQueryValidator.validate(q, null), "target");
    // logs-* would read its own output on the next window.
    assertOnly(SummaryQueryValidator.validate(q, "logs-summary"), "target");
    assertOnly(SummaryQueryValidator.validate("source=logs" + STATS, "logs"), "target");
  }

  @Test
  public void anUpperCaseTargetIsInvalid() {
    String q = "source=logs-*" + STATS;
    assertOnly(SummaryQueryValidator.validate(q, "Summary-Errors"), "target");
  }

  @Test
  public void eachTargetViolationHasItsOwnHint() {
    String q = "source=logs-*" + STATS;
    String wildcard = hintOf(SummaryQueryValidator.validate(q, "summary-*"));
    String dot = hintOf(SummaryQueryValidator.validate(q, ".hidden"));
    String upper = hintOf(SummaryQueryValidator.validate(q, "Upper"));
    String own = hintOf(SummaryQueryValidator.validate(q, "logs-summary"));
    assertTrue(own, own.contains("source pattern"));
    for (String hint : List.of(wildcard, dot, upper)) {
      assertFalse(hint, hint.contains("source pattern"));
    }
    assertEquals(4, java.util.Set.of(wildcard, dot, upper, own).size());
  }

  private static String hintOf(Result r) {
    assertEquals(1, r.violations().size());
    return r.violations().get(0).hint();
  }

  @Test
  public void aSpanAliasThatDuplicatesAGroupKeyIsADuplicateColumn() {
    Result r =
        SummaryQueryValidator.validate(
            "source=logs | stats count() as c by span(@timestamp, 5m) as host, host", TARGET);
    assertEquals(List.of("window_stats:stats"), ruleAndCommand(r));
    String reason = r.violations().get(0).reason();
    assertTrue(reason, reason.contains("[host]") && reason.contains("more than once"));
    assertNull(r.query());
  }

  @Test
  public void aSpanThatOverflowsADurationIsAWindowStatsViolation() {
    for (String span :
        List.of("999999999999999999d", "999999999999999999m", "999999999999999999h")) {
      Result r =
          SummaryQueryValidator.validate(
              "source=logs | stats count() as c by span(@timestamp, " + span + ") as ts", TARGET);
      assertEquals(span, List.of("window_stats:stats"), ruleAndCommand(r));
    }
  }

  @Test
  public void windowLongerThanTheCapIsRejected() {
    for (String span : List.of("367d", "1500000d", "999999999d", "8785h")) {
      Result r =
          SummaryQueryValidator.validate(
              "source=logs | stats count() as c by span(@timestamp, " + span + ") as ts", TARGET);
      assertEquals(span, List.of("window_stats:stats"), ruleAndCommand(r));
      assertTrue(r.violations().get(0).reason(), r.violations().get(0).reason().contains("366d"));
    }
    assertTrue(
        SummaryQueryValidator.validate(
                "source=logs | stats count() as c by span(@timestamp, 366d) as ts", TARGET)
            .valid());
  }

  /**
   * Every name of {@code [a-z0-9][a-z0-9._-]*} is accepted, and the window rewrite names it as one
   * quoted index, so PPL can't split {@code a.b} into a qualifier and an index.
   */
  @Test
  public void everyLetterDigitDotUnderscoreDashNameIsAcceptedOrRefusedByTheRealParser() {
    String first = "abcefhimnorstxz019";
    String rest = "abcxz09._-";
    java.util.Random rnd = new java.util.Random(7);
    List<String> names =
        new java.util.ArrayList<>(
            List.of(
                "a.b",
                "c.b",
                "a..b",
                "x.",
                "0",
                "123",
                "1e3",
                "true",
                "by",
                "2026-sales",
                "1a",
                "a.b-c",
                "stats"));
    for (int i = 0; i < 1000; i++) {
      StringBuilder t = new StringBuilder().append(first.charAt(rnd.nextInt(first.length())));
      int n = rnd.nextInt(6);
      for (int k = 0; k < n; k++) t.append(rest.charAt(rnd.nextInt(rest.length())));
      names.add(t.toString());
    }
    for (String target : names) {
      Result r = SummaryQueryValidator.validate("source=logs-*" + STATS, target);
      assertTrue(target + ": " + r.violations(), r.valid());
      String q =
          WindowQueryRewriter.rewrite(
                  r.query(), java.time.Instant.parse("2026-11-01T00:00:00Z"), target)
              .query();
      new org.opensearch.sql.ppl.antlr.PPLSyntaxParser().parse(q);
      assertTrue(q, q.contains("collect index=`" + target + "` id="));
    }
  }

  /**
   * A target row with a column named like the source's time field falls into a later window's time
   * filter when the source (through an alias) also reads the target, and is counted again.
   */
  @Test
  public void aQuotedIndexListIsNotOneSource() {
    Result r =
        SummaryQueryValidator.validate(
            "source=`logs1,tu8` | stats count() as c by span(@timestamp, 5m) as ts", "tu8");
    assertTrue(r.violations().toString(), ruleAndCommand(r).contains("allowed_commands:source"));
  }

  @Test
  public void dateMathSourceIsRejected() {
    Result r =
        SummaryQueryValidator.validate(
            "source=`<logs-{now/d}>` | stats count() as c by span(@timestamp, 5m) as ts", TARGET);
    assertEquals(List.of("deterministic_functions:source"), ruleAndCommand(r));
  }

  @Test
  public void wildcardRenameOntoTheSpanFieldIsRejected() {
    for (String rename :
        List.of("created* as @timestamp*", "c*d as @timestam*", "@time* as t*", "* as x*")) {
      String q =
          "source=logs | rename " + rename + " | stats count() as c by span(@timestamp, 5m) as ts";
      Result r = SummaryQueryValidator.validate(q, TARGET);
      assertEquals(q, List.of("window_stats:rename"), ruleAndCommand(r));
    }
    // A wildcard rename that can't touch the span field is fine.
    assertTrue(
        SummaryQueryValidator.validate(
                "source=logs | rename host* as h* | stats count() as c by span(@timestamp, 5m) as"
                    + " ts",
                TARGET)
            .valid());
  }

  @Test
  public void outputColumnNamedLikeTheTimeFieldIsRejected() {
    for (String q :
        List.of(
            "source=logs | stats count() as c by span(@timestamp, 5m) as `@timestamp`",
            "source=logs | stats count() as c by span(ts, 5m) as ts",
            "source=logs | stats max(ts) as ts by span(ts, 5m) as w")) {
      Result r = SummaryQueryValidator.validate(q, TARGET);
      assertEquals(q, List.of("window_stats:stats"), ruleAndCommand(r));
      assertTrue(q, r.violations().get(0).reason().contains("time field"));
    }
  }

  @Test
  public void targetWithColonIsRejected() {
    String q = "source=logs-*" + STATS;
    for (String t : List.of("a:b", "a#b", "a\\\\b", "a?b", "a\"b", ".", "..", "a`b")) {
      assertOnly(SummaryQueryValidator.validate(q, t), "target");
    }
  }

  @Test
  public void targetsOpenSearchRefusesAreRejected() {
    String q = "source=logs-*" + STATS;
    for (String t : List.of("_foo", "-foo", "+foo", "x".repeat(256))) {
      assertOnly(SummaryQueryValidator.validate(q, t), "target");
    }
    assertTrue(SummaryQueryValidator.validate(q, "x".repeat(255)).valid());
  }

  @Test
  public void targetsPplCannotReadAfterCollectAreRejected() {
    String q = "source=logs-*" + STATS;
    for (String t : List.of("<sum-{now/d}>", "a b", "a|b")) {
      assertOnly(SummaryQueryValidator.validate(q, t), "target");
    }
    // Legal index names that the quoted rewrite carries: accepted.
    for (String t : List.of("a'b", "sum(x)", "a=b")) {
      assertTrue(t, SummaryQueryValidator.validate(q, t).valid());
    }
    String dateMath =
        SummaryQueryValidator.validate(q, "<sum-{now/d}>").violations().get(0).reason();
    assertTrue(dateMath, dateMath.contains("date math"));
  }

  @Test
  public void anAggregateAliasThatDuplicatesAGroupKeyIsADuplicateColumn() {
    for (String q :
        List.of(
            "source=logs | stats count() as host by span(@timestamp, 5m) as ts, host",
            "source=logs | stats count() as ts by span(@timestamp, 5m) as ts",
            "source=logs | stats count() as c, max(v) as c by span(@timestamp, 5m) as ts",
            "source=logs | stats count() as c by span(@timestamp, 5m) as ts, host, host")) {
      Result r = SummaryQueryValidator.validate(q, TARGET);
      assertEquals(q, List.of("window_stats:stats"), ruleAndCommand(r));
      assertTrue(q, r.violations().get(0).reason().contains("more than once"));
    }
  }

  // --- all violations at once ---

  @Test
  public void returnsEveryViolationInOneCall() {
    Result r =
        SummaryQueryValidator.validate(
            "source=a,b | head 10 | eval t = now() | sort x | stats count() by service | where"
                + " c > 1",
            ".a");
    assertEquals(
        List.of(
            "allowed_commands:source",
            "allowed_commands:head",
            "deterministic_functions:eval",
            "allowed_commands:sort",
            "window_stats:stats",
            "nothing_after_stats:where",
            "target:"),
        ruleAndCommand(r));
    assertNull(r.query());
    for (Violation v : r.violations()) {
      assertFalse(v.toString(), v.reason().isBlank());
      assertFalse(v.toString(), v.hint().isBlank());
    }
  }

  @Test
  public void syntaxErrorIsOneViolation() {
    Result r = SummaryQueryValidator.validate("source=logs | stats count( by", TARGET);
    assertEquals(List.of("syntax:"), ruleAndCommand(r));
    assertNull(r.query());
  }

  // --- helpers ---

  private static SummaryQuery assertValid(String query) {
    Result r = SummaryQueryValidator.validate(query, TARGET);
    assertEquals(query, List.of(), r.violations());
    assertNotNull(r.query());
    return r.query();
  }

  private static void assertOnly(String query, String rule, String command) {
    Result r = SummaryQueryValidator.validate(query, TARGET);
    assertEquals(query, List.of(rule + ":" + command), ruleAndCommand(r));
    assertNull(query, r.query());
  }

  private static void assertOnly(Result r, String rule) {
    assertEquals(List.of(rule + ":"), ruleAndCommand(r));
  }

  private static List<String> ruleAndCommand(Result r) {
    return r.violations().stream().map(v -> v.rule() + ":" + v.command()).toList();
  }

  /**
   * Entries reviewed as deterministic for a re-run of the same window. Notes: functions given a
   * TIME value (not DATE/TIMESTAMP) borrow today's date in some paths, e.g. ExprTimeValue; that is
   * documented, not rejected, since TIME-typed source fields are rare. Approximate aggregates are
   * deterministic per input set but not re-aggregatable across windows.
   */
  private static final Set<String> REVIEWED_DETERMINISTIC =
      Set.of(
          "ABS",
          "CEIL",
          "CEILING",
          "CONV",
          "CRC32",
          "E",
          "EXP",
          "EXPM1",
          "FLOOR",
          "LN",
          "LOG",
          "LOG10",
          "LOG2",
          "PI",
          "POW",
          "POWER",
          "RINT",
          "ROUND",
          "SIGN",
          "SIGNUM",
          "SINH",
          "SQRT",
          "CBRT",
          "TRUNCATE",
          "ACOS",
          "ASIN",
          "ATAN",
          "ATAN2",
          "COS",
          "COSH",
          "COT",
          "DEGREES",
          "RADIANS",
          "SIN",
          "TAN",
          "SPAN",
          "SCALAR_MAX",
          "SCALAR_MIN",
          "SPAN_BUCKET",
          "WIDTH_BUCKET",
          "MINSPAN_BUCKET",
          "RANGE_BUCKET",
          "ARRAY",
          "FOREACH_JSON_ARRAY",
          "FOREACH_PAIR_COLLECTION",
          "FOREACH_STATE",
          "ARRAY_LENGTH",
          "ARRAY_SLICE",
          "ARRAY_COMPACT",
          "MAP_APPEND",
          "MAP_CONCAT",
          "MAP_REMOVE",
          "MVAPPEND",
          "MVJOIN",
          "MVINDEX",
          "MVFIND",
          "MVZIP",
          "SPLIT",
          "MVDEDUP",
          "MVMAP",
          "FORALL",
          "EXISTS",
          "FILTER",
          "TRANSFORM",
          "REDUCE",
          "ADDDATE",
          "ADDTIME",
          "CONVERT_TZ",
          "DATE",
          "DATEDIFF",
          "DATETIME",
          "DATE_ADD",
          "DATE_FORMAT",
          "DATE_SUB",
          "DAY",
          "DAYNAME",
          "DAYOFMONTH",
          "DAY_OF_MONTH",
          "DAYOFWEEK",
          "DAYOFYEAR",
          "DAY_OF_WEEK",
          "DAY_OF_YEAR",
          "EXTRACT",
          "FROM_DAYS",
          "FROM_UNIXTIME",
          "GET_FORMAT",
          "HOUR",
          "HOUR_OF_DAY",
          "LAST_DAY",
          "MAKEDATE",
          "MAKETIME",
          "MICROSECOND",
          "MINUTE",
          "MINUTE_OF_DAY",
          "MINUTE_OF_HOUR",
          "MONTH",
          "MONTH_OF_YEAR",
          "MONTHNAME",
          "PERIOD_ADD",
          "PERIOD_DIFF",
          "QUARTER",
          "SEC_TO_TIME",
          "SECOND",
          "SECOND_OF_MINUTE",
          "STR_TO_DATE",
          "SUBDATE",
          "SUBTIME",
          "TIME",
          "TIMEDIFF",
          "TIME_TO_SEC",
          "TIMESTAMP",
          "TIMESTAMPADD",
          "TIMESTAMPDIFF",
          "TIME_FORMAT",
          "TO_DAYS",
          "TO_SECONDS",
          "STRFTIME",
          "WEEK",
          "WEEKDAY",
          "WEEKOFYEAR",
          "WEEK_OF_YEAR",
          "YEAR",
          "YEARWEEK",
          "TOSTRING",
          "TONUMBER",
          "CIDRMATCH",
          "MD5",
          "SHA1",
          "SHA2",
          "ADD",
          "ADDFUNCTION",
          "DIVIDE",
          "DIVIDEFUNCTION",
          "MOD",
          "MODULUS",
          "MODULUSFUNCTION",
          "MULTIPLY",
          "MULTIPLYFUNCTION",
          "SUBTRACT",
          "SUBTRACTFUNCTION",
          "AND",
          "OR",
          "XOR",
          "NOT",
          "EQUAL",
          "NOTEQUAL",
          "LESS",
          "LTE",
          "GREATER",
          "GTE",
          "LIKE",
          "ILIKE",
          "NOT_LIKE",
          "AVG",
          "SUM",
          "COUNT",
          "MIN",
          "MAX",
          "VARSAMP",
          "VARPOP",
          "STDDEV_SAMP",
          "STDDEV_POP",
          "PERCENTILE_APPROX",
          "MEDIAN",
          "DISTINCT_COUNT_APPROX",
          "NESTED",
          "ASCII",
          "CONCAT",
          "CONCAT_WS",
          "LEFT",
          "LENGTH",
          "LOCATE",
          "LOWER",
          "LTRIM",
          "POSITION",
          "REGEXP",
          "REGEXP_MATCH",
          "REX_EXTRACT",
          "REX_EXTRACT_MULTI",
          "REX_OFFSET",
          "REPLACE",
          "REVERSE",
          "RIGHT",
          "RTRIM",
          "STRCMP",
          "SUBSTR",
          "SUBSTRING",
          "TRIM",
          "UPPER",
          "JSON_VALID",
          "JSON",
          "JSON_OBJECT",
          "JSON_ARRAY",
          "JSON_ARRAY_LENGTH",
          "JSON_EXTRACT",
          "JSON_EXTRACT_ALL",
          "JSON_KEYS",
          "JSON_SET",
          "JSON_DELETE",
          "JSON_APPEND",
          "JSON_EXTEND",
          "IS_NULL",
          "IS_NOT_NULL",
          "IFNULL",
          "IF",
          "NULLIF",
          "ISNULL",
          "COALESCE",
          "IS_PRESENT",
          "IS_EMPTY",
          "IS_BLANK",
          "BRAIN",
          "INTERVAL",
          "AUTO",
          "NUM",
          "CTIME",
          "MKTIME",
          "DUR2SEC",
          "MEMK",
          "MSTIME",
          "RMUNIT",
          "RMCOMMA",
          "NONE",
          "CAST_TO_STRING",
          "CAST_TO_BYTE",
          "CAST_TO_SHORT",
          "CAST_TO_INT",
          "CAST_TO_LONG",
          "CAST_TO_FLOAT",
          "CAST_TO_DOUBLE",
          "CAST_TO_BOOLEAN",
          "CAST_TO_DATE",
          "CAST_TO_TIME",
          "CAST_TO_TIMESTAMP",
          "CAST_TO_DATETIME",
          "CAST_TO_IP",
          "CAST_TO_JSON",
          "TYPEOF",
          "MATCH",
          "SIMPLE_QUERY_STRING",
          "MATCH_PHRASE",
          "MATCHPHRASE",
          "MATCHPHRASEQUERY",
          "QUERY_STRING",
          "MATCH_BOOL_PREFIX",
          "HIGHLIGHT",
          "MATCH_PHRASE_PREFIX",
          "SCORE",
          "SCOREQUERY",
          "SCORE_QUERY",
          "QUERY",
          "MATCH_QUERY",
          "MATCHQUERY",
          "MULTI_MATCH",
          "MULTIMATCH",
          "MULTIMATCHQUERY",
          "WILDCARDQUERY",
          "WILDCARD_QUERY",
          "INTERNAL_ITEM",
          "INTERNAL_PATTERN_PARSER",
          "INTERNAL_PATTERN",
          "INTERNAL_UNCOLLECT_PATTERNS",
          "INTERNAL_GROK",
          "INTERNAL_PARSE",
          "INTERNAL_REGEXP_REPLACE_PG_4",
          "INTERNAL_REGEXP_REPLACE_5",
          "INTERNAL_TRANSLATE3");
}
