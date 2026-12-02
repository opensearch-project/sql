/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.List;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.sql.executor.TimeBounds;
import org.opensearch.sql.ppl.domain.PPLQueryRequest;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.Result;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.SummaryQuery;
import org.opensearch.sql.ppl.summary.WindowQueryRewriter.WindowQuery;

public class WindowQueryRewriterTest {

  private static final Instant S = Instant.parse("2026-11-01T00:05:00Z");

  private static final String KERNEL_EXAMPLE =
      "source=logs-* | where status >= 500 | stats count() as total_errors, dc(client_ip) as"
          + " total_clients by span(@timestamp, 5m) as ts, service";

  // --- golden outputs ---

  @Test
  public void kernelExample() {
    WindowQuery w = WindowQueryRewriter.rewrite(valid(KERNEL_EXAMPLE), S, "summary-errors");
    assertEquals(
        "source=logs-* | where @timestamp >= '2026-11-01T00:05:00Z' and @timestamp <"
            + " '2026-11-01T00:10:00Z' | where status >= 500 | stats count() as total_errors,"
            + " dc(client_ip) as total_clients by span(@timestamp, 5m) as ts, service"
            + " | collect index=`summary-errors` id=ts,service",
        w.query());
    assertEquals("2026-11-01T00:05:00Z", w.startTime());
    assertEquals("2026-11-01T00:10:00Z", w.endTime());
    assertEquals("@timestamp", w.timeField());
  }

  @Test
  public void implicitTimestampAndDefaultSpanNameAreQuoted() {
    WindowQuery w =
        WindowQueryRewriter.rewrite(
            valid("source=logs | stats count() as c by span(5m), service"), S, "out");
    assertEquals(
        "source=logs | where @timestamp >= '2026-11-01T00:05:00Z' and @timestamp <"
            + " '2026-11-01T00:10:00Z' | stats count() as c by span(5m), service"
            + " | collect index=`out` id=`span(5m)`,service",
        w.query());
    assertEquals("@timestamp", w.timeField());
  }

  @Test
  public void quotedFieldsStayQuotedAndTimeFieldIsUnquoted() {
    WindowQuery w =
        WindowQueryRewriter.rewrite(
            valid("source=logs | stats count() as c by span(`event time`, 1h) as `hour`, `svc`"),
            Instant.parse("2026-11-01T03:00:00Z"),
            "out");
    assertEquals(
        "source=logs | where `event time` >= '2026-11-01T03:00:00Z' and `event time` <"
            + " '2026-11-01T04:00:00Z' | stats count() as c by span(`event time`, 1h) as"
            + " `hour`, `svc` | collect index=`out` id=hour,svc",
        w.query());
    assertEquals("event time", w.timeField());
  }

  @Test
  public void whereGoesAfterSearchTermsOnTheSource() {
    WindowQuery w =
        WindowQueryRewriter.rewrite(
            valid("source=logs status=500 | stats count() as c by span(@timestamp, 5m) as ts"),
            S,
            "out");
    assertTrue(
        w.query(),
        w.query()
            .startsWith("source=logs status=500 | where @timestamp >= '2026-11-01T00:05:00Z' and"));
  }

  @Test
  public void spanAfterKeysStillPutsSpanFirstInIds() {
    WindowQuery w =
        WindowQueryRewriter.rewrite(
            valid("source=logs | stats count() as c by service, host, span(@timestamp, 1d) as d"),
            Instant.parse("2026-11-01T00:00:00Z"),
            "out");
    assertTrue(w.query(), w.query().endsWith(" | collect index=`out` id=d,service,host"));
    assertEquals("2026-11-02T00:00:00Z", w.endTime());
  }

  @Test
  public void trailingCommentAndWhitespaceAreDroppedSoCollectIsNotCommentedOut() {
    WindowQuery w =
        WindowQueryRewriter.rewrite(
            valid(
                "source=logs /* keep */ | stats count() as c by span(@timestamp, 5m) as ts  //"
                    + " trailing\n"),
            S,
            "out");
    assertEquals(
        "source=logs | where @timestamp >= '2026-11-01T00:05:00Z' and @timestamp <"
            + " '2026-11-01T00:10:00Z' /* keep */ | stats count() as c by span(@timestamp, 5m)"
            + " as ts | collect index=`out` id=ts",
        w.query());
  }

  @Test
  public void readIsRewriteWithoutCollect() {
    SummaryQuery q = valid(KERNEL_EXAMPLE);
    WindowQuery write = WindowQueryRewriter.rewrite(q, S, "summary-errors");
    WindowQuery read = WindowQueryRewriter.read(q, S);
    assertEquals(write.query(), read.query() + " | collect index=`summary-errors` id=ts,service");
    assertEquals(write.startTime(), read.startTime());
  }

  @Test
  public void schemaProbeIsAnEmptyRangeWithoutCollect() {
    assertEquals(
        "source=logs-* | where @timestamp >= '1970-01-01T00:00:00Z' and @timestamp <"
            + " '1970-01-01T00:00:00Z' | where status >= 500 | stats count() as total_errors,"
            + " dc(client_ip) as total_clients by span(@timestamp, 5m) as ts, service",
        WindowQueryRewriter.schemaProbe(valid(KERNEL_EXAMPLE)));
  }

  @Test
  public void rejectsUnalignedWindowStart() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            WindowQueryRewriter.rewrite(
                valid(KERNEL_EXAMPLE), Instant.parse("2026-11-01T00:06:00Z"), "out"));
  }

  @Test
  public void rewrittenQueriesStillPassTheValidatorWithoutCollect() {
    // The runner's own where must not trip the rules, or a schema probe or dry run would fail.
    for (String query :
        List.of(
            KERNEL_EXAMPLE,
            "source=logs | stats count() as c by span(5m), service",
            "source=logs | stats count() as c by span(`event time`, 1h) as `hour`, `svc`")) {
      SummaryQuery q = valid(query);
      Instant start = WindowPlanner.align(S, q.window());
      assertEquals(
          List.of(),
          SummaryQueryValidator.validate(WindowQueryRewriter.read(q, start).query(), "out")
              .violations());
    }
  }

  // --- request-level bounds always parse: PPLQueryRequest.getTimeBounds drops bad ones silently
  // ---

  @Test
  public void requestBoundsAlwaysParse() {
    for (String query :
        List.of(
            KERNEL_EXAMPLE,
            "source=logs | stats count() as c by span(5m), service",
            "source=logs | stats count() as c by span(`event time`, 1h) as `hour`",
            "source=logs | stats count() as c by span(ts, 1d) as d")) {
      SummaryQuery q = valid(query);
      Instant start = WindowPlanner.align(Instant.parse("2026-11-23T21:17:43Z"), q.window());
      WindowQuery w = WindowQueryRewriter.rewrite(q, start, "out");
      JSONObject body = w.toRequestJson();
      assertEquals(w.query(), body.getString("query"));
      TimeBounds bounds = new PPLQueryRequest(w.query(), body, "/_plugins/_ppl").getTimeBounds();
      assertNotNull(query + ": bounds were dropped", bounds);
      assertEquals(new TimeBounds(q.timeField(), w.startTime(), w.endTime()), bounds);
      // Encodable: the bounds survive the trip to the storage engine instead of being skipped.
      assertNotEquals(query, "logs", bounds.encodeInto("logs"));
      assertEquals(bounds, TimeBounds.decode(bounds.encodeInto("logs")).bounds());
      // ISO-8601 instants, which strict_date_optional_time (the engine's first format) reads.
      assertEquals(start, Instant.from(DateTimeFormatter.ISO_INSTANT.parse(w.startTime())));
      assertEquals(
          start.plus(q.window()), Instant.from(DateTimeFormatter.ISO_INSTANT.parse(w.endTime())));
    }
  }

  private static SummaryQuery valid(String query) {
    Result r = SummaryQueryValidator.validate(query, "out");
    assertEquals(query, List.of(), r.violations());
    return r.query();
  }

  /** Every target the validator accepts reads back as the same index in collect index=. */
  @Test
  public void rewrittenQueryParsesForEveryAcceptedTarget() {
    String chars = "abz09._-+#'()=<>{}/|`!@$%^&~"; // legal and illegal index-name characters
    java.util.Random rnd = new java.util.Random(42);
    int accepted = 0;
    for (int i = 0; i < 2000; i++) {
      StringBuilder t = new StringBuilder();
      int n = 1 + rnd.nextInt(6);
      for (int k = 0; k < n; k++) t.append(chars.charAt(rnd.nextInt(chars.length())));
      String target = t.toString();
      Result r =
          SummaryQueryValidator.validate(
              "source=logs | stats count() as c by span(@timestamp, 5m) as ts", target);
      if (!r.valid()) continue;
      accepted++;
      String q = WindowQueryRewriter.rewrite(r.query(), S, target).query();
      try {
        new org.opensearch.sql.ppl.antlr.PPLSyntaxParser().parse(q);
      } catch (RuntimeException e) {
        throw new AssertionError("accepted target [" + target + "] does not parse: " + q, e);
      }
      assertTrue(target, q.contains("collect index=`" + target + "` id="));
    }
    assertTrue("some targets are accepted", accepted > 50);
  }
}
