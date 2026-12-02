/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import java.time.Duration;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Durations a summary accepts: a positive whole number of minutes ({@code m}), hours ({@code h}) or
 * days ({@code d}), at least one minute. These are fixed lengths, so windows stay epoch-aligned in
 * UTC; calendar units (months, quarters, years) and sub-minute units are refused.
 */
public final class SummaryDuration {

  public static final Duration MIN = Duration.ofMinutes(1);
  public static final Duration MAX_DELAY = Duration.ofHours(24);

  /** The longest window: a year, so the schedule and window math stay well inside their types. */
  public static final Duration MAX_WINDOW = Duration.ofDays(366);

  private static final Pattern FORMAT = Pattern.compile("([0-9]{1,9})([A-Za-z]+)");

  private SummaryDuration() {}

  /**
   * Parses a window span or delay such as {@code 5m}, {@code 2h} or {@code 1d}.
   *
   * @throws IllegalArgumentException naming what is wrong
   */
  public static Duration parse(String text) {
    Matcher m = text == null ? null : FORMAT.matcher(text);
    if (m == null || !m.matches()) {
      throw new IllegalArgumentException(
          String.format(
              Locale.ROOT,
              "invalid duration [%s]: expected a whole number followed by m, h or d, such as 5m",
              text));
    }
    return fromSpan(Long.parseLong(m.group(1)), m.group(2));
  }

  /** Parses a {@code delay}: as {@link #parse}, and at most 24h. */
  public static Duration parseDelay(String text) {
    Duration delay = parse(text);
    if (delay.compareTo(MAX_DELAY) > 0) {
      throw new IllegalArgumentException(
          String.format(Locale.ROOT, "delay [%s] must be at most 24h", text));
    }
    return delay;
  }

  /**
   * The duration of a PPL span literal's value and unit, e.g. {@code span(@timestamp, 5m)} is
   * {@code (5, "m")}. The unit is case-sensitive, as in PPL, where {@code M} is a month.
   */
  public static Duration fromSpan(long value, String unit) {
    Duration duration =
        switch (unit) {
          case "m" -> Duration.ofMinutes(value);
          case "h" -> Duration.ofHours(value);
          case "d" -> Duration.ofDays(value);
          default -> throw new IllegalArgumentException(unsupportedUnit(value, unit));
        };
    if (duration.compareTo(MIN) < 0) {
      throw new IllegalArgumentException(
          String.format(Locale.ROOT, "duration [%d%s] must be at least 1m", value, unit));
    }
    if (duration.compareTo(MAX_WINDOW) > 0) {
      throw new IllegalArgumentException(
          String.format(Locale.ROOT, "duration [%d%s] must be at most 366d", value, unit));
    }
    return duration;
  }

  private static String unsupportedUnit(long value, String unit) {
    String kind =
        switch (unit) {
          case "M", "mon", "MON", "month", "months", "MONTH", "MONTHS" -> "a month";
          case "y", "Y", "year", "years", "YEAR", "YEARS" -> "a year";
          case "q", "Q", "qtr", "quarter", "quarters", "QTR", "QUARTER", "QUARTERS" -> "a quarter";
          default -> null;
        };
    String why =
        kind == null
            ? "unsupported unit"
            : "unsupported unit: " + kind + " is a calendar unit, not a fixed duration";
    return String.format(Locale.ROOT, "duration [%d%s]: %s; use m, h or d", value, unit, why);
  }
}
