/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.json.JSONObject;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.SummaryQuery;

/**
 * Rewrites a validated summary query to cover one window {@code [s, s+W)} (kernel doc §4.2): a
 * {@code where} on the span field right after the source, and a {@code collect} with deterministic
 * ids after the window {@code stats}. The {@code where} is what makes the result exact; the
 * request-level bounds only let the engine prune indices, and are dropped silently if unusable.
 */
public final class WindowQueryRewriter {

  private static final Pattern BARE_NAME =
      Pattern.compile("@?[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*");

  private WindowQueryRewriter() {}

  /**
   * A query for one window and the request-level bounds to send with it.
   *
   * @param startTime the window start, ISO-8601 UTC
   * @param endTime the window end (exclusive in the query), ISO-8601 UTC
   * @param timeField the span field, unquoted
   */
  public record WindowQuery(String query, String startTime, String endTime, String timeField) {
    /**
     * The PPL request body: the query plus {@code start_time}, {@code end_time}, {@code
     * time_field}.
     */
    public JSONObject toRequestJson() {
      return new JSONObject()
          .put("query", query)
          .put("start_time", startTime)
          .put("end_time", endTime)
          .put("time_field", timeField);
    }
  }

  /** The window's query, writing its rows to {@code target} with ids from the group columns. */
  public static WindowQuery rewrite(SummaryQuery q, Instant windowStart, String target) {
    WindowQuery read = read(q, windowStart);
    List<String> ids = new ArrayList<>();
    ids.add(name(q.spanName()));
    q.groupKeys().forEach(k -> ids.add(name(k)));
    return new WindowQuery(
        // Quoted: unquoted, PPL reads a.b as qualifier a and index b, and refuses 2026-x or true.
        // The validator refuses a target with a backtick.
        read.query() + " | collect index=`" + target + "` id=" + String.join(",", ids),
        read.startTime(),
        read.endTime(),
        read.timeField());
  }

  /** The window's query without the write: what a dry run or a check against raw stats runs. */
  public static WindowQuery read(SummaryQuery q, Instant windowStart) {
    if (!WindowPlanner.align(windowStart, q.window()).equals(windowStart)) {
      throw new IllegalArgumentException(
          "window start [" + windowStart + "] is not aligned to the window [" + q.window() + "]");
    }
    Instant end = windowStart.plus(q.window());
    return new WindowQuery(
        bounded(q, windowStart, end), windowStart.toString(), end.toString(), q.timeField());
  }

  /** The query over an empty range: zero rows, but the response schema has the output types. */
  public static String schemaProbe(SummaryQuery q) {
    return bounded(q, Instant.EPOCH, Instant.EPOCH);
  }

  private static String bounded(SummaryQuery q, Instant start, Instant end) {
    String f = q.timeFieldText();
    return q.text().substring(0, q.sourceEnd())
        + " | where "
        + f
        + " >= '"
        + start
        + "' and "
        + f
        + " < '"
        + end
        + "'"
        + q.text().substring(q.sourceEnd(), q.statsEnd());
  }

  /** An output column name as PPL reads it: bare when it can be, else backtick-quoted. */
  private static String name(String column) {
    if (BARE_NAME.matcher(column).matches()) {
      return column;
    }
    if (column.indexOf('`') >= 0) {
      throw new IllegalArgumentException("column name [" + column + "] cannot be quoted");
    }
    return "`" + column + "`";
  }
}
