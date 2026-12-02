/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.Test;

public class WindowPlannerTest {

  private static final Duration W5 = Duration.ofMinutes(5);
  private static final Duration DELAY = Duration.ofMinutes(2);

  private static Instant t(String iso) {
    return Instant.parse(iso);
  }

  // --- align ---

  @Test
  public void alignRoundsDownToEpochMultiple() {
    assertEquals(t("2026-11-01T00:05:00Z"), WindowPlanner.align(t("2026-11-01T00:07:59.999Z"), W5));
  }

  @Test
  public void alignKeepsAlignedInstant() {
    assertEquals(t("2026-11-01T00:05:00Z"), WindowPlanner.align(t("2026-11-01T00:05:00Z"), W5));
  }

  @Test
  public void alignDaysIsUtcMidnight() {
    assertEquals(
        t("2026-11-23T00:00:00Z"),
        WindowPlanner.align(t("2026-11-23T23:59:59Z"), Duration.ofDays(1)));
  }

  @Test
  public void alignBeforeEpochRoundsDownNotTowardZero() {
    assertEquals(t("1969-12-31T23:55:00Z"), WindowPlanner.align(t("1969-12-31T23:58:00Z"), W5));
  }

  @Test
  public void alignIsEpochBasedForNonDivisorSpans() {
    // 7m does not divide an hour: buckets are epoch multiples, as PPL span buckets are.
    Duration w7 = Duration.ofMinutes(7);
    Instant aligned = WindowPlanner.align(t("2026-11-01T00:00:00Z"), w7);
    assertEquals(0, aligned.toEpochMilli() % w7.toMillis());
    assertTrue(!aligned.isAfter(t("2026-11-01T00:00:00Z")));
    assertTrue(aligned.plus(w7).isAfter(t("2026-11-01T00:00:00Z")));
  }

  // --- plan ---

  @Test
  public void nullCheckpointStartsAtAlignedStartTime() {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-11-01T00:03:00Z"), null, t("2026-11-01T00:09:00Z"), DELAY, 12);
    assertEquals(List.of(t("2026-11-01T00:00:00Z")), plan.due());
    assertEquals(1, plan.windowsBehind());
  }

  @Test
  public void checkpointWinsOverStartTime() {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5,
            t("2026-11-01T00:00:00Z"),
            t("2026-11-01T00:10:00Z"),
            t("2026-11-01T00:22:00Z"),
            DELAY,
            12);
    assertEquals(List.of(t("2026-11-01T00:10:00Z"), t("2026-11-01T00:15:00Z")), plan.due());
    assertEquals(2, plan.windowsBehind());
  }

  @Test
  public void windowIsDueExactlyAtNowMinusDelay() {
    // [00:00, 00:05) is due when 00:05 <= now - 2m, i.e. at now = 00:07:00.000.
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-11-01T00:00:00Z"), null, t("2026-11-01T00:07:00Z"), DELAY, 12);
    assertEquals(List.of(t("2026-11-01T00:00:00Z")), plan.due());
    assertEquals(1, plan.windowsBehind());
  }

  @Test
  public void windowIsNotDueOneMilliBeforeNowMinusDelay() {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-11-01T00:00:00Z"), null, t("2026-11-01T00:06:59.999Z"), DELAY, 12);
    assertEquals(List.of(), plan.due());
    assertEquals(0, plan.windowsBehind());
  }

  @Test
  public void nothingDueWhenStartIsInTheFuture() {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-12-01T00:00:00Z"), null, t("2026-11-01T00:00:00Z"), DELAY, 12);
    assertEquals(List.of(), plan.due());
    assertEquals(0, plan.windowsBehind());
  }

  @Test
  public void dueIsCappedButWindowsBehindIsNot() {
    // One hour back at W=5m with no delay: 12 windows due; a day back: 288.
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-11-01T00:00:00Z"), null, t("2026-11-02T00:00:00Z"), Duration.ZERO, 12);
    assertEquals(12, plan.due().size());
    assertEquals(t("2026-11-01T00:00:00Z"), plan.due().get(0));
    assertEquals(t("2026-11-01T00:55:00Z"), plan.due().get(11));
    assertEquals(288, plan.windowsBehind());
  }

  @Test
  public void dueWindowsAreOldestFirstAndContiguous() {
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            W5, t("2026-11-01T00:00:00Z"), null, t("2026-11-01T00:30:00Z"), DELAY, 3);
    assertEquals(
        List.of(t("2026-11-01T00:00:00Z"), t("2026-11-01T00:05:00Z"), t("2026-11-01T00:10:00Z")),
        plan.due());
    assertEquals(5, plan.windowsBehind());
  }

  @Test
  public void windowsBehindDoesNotIterateOverHugeBacklogs() {
    // Ten years back at W=1m: about 5.26 million windows, counted not enumerated.
    WindowPlanner.Plan plan =
        WindowPlanner.plan(
            Duration.ofMinutes(1),
            t("2016-11-01T00:00:00Z"),
            null,
            t("2026-11-01T00:00:00Z"),
            Duration.ZERO,
            12);
    assertEquals(12, plan.due().size());
    assertEquals(
        Duration.between(t("2016-11-01T00:00:00Z"), t("2026-11-01T00:00:00Z")).toMinutes(),
        plan.windowsBehind());
  }

  @Test
  public void unalignedCheckpointFailsLoudly() {
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                WindowPlanner.plan(
                    W5,
                    t("2026-11-01T00:00:00Z"),
                    t("2026-11-01T00:03:00Z"),
                    t("2026-11-01T01:00:00Z"),
                    DELAY,
                    12));
    assertTrue(e.getMessage(), e.getMessage().contains("not aligned"));
  }

  @Test
  public void maxWindowsPerRunMustBePositive() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            WindowPlanner.plan(
                W5, t("2026-11-01T00:00:00Z"), null, t("2026-11-01T01:00:00Z"), DELAY, 0));
  }

  // --- SummaryDuration ---

  @Test
  public void parsesMinutesHoursDays() {
    assertEquals(Duration.ofMinutes(5), SummaryDuration.parse("5m"));
    assertEquals(Duration.ofHours(2), SummaryDuration.parse("2h"));
    assertEquals(Duration.ofDays(1), SummaryDuration.parse("1d"));
    assertEquals(Duration.ofMinutes(1), SummaryDuration.parse("1m"));
  }

  @Test
  public void rejectsBelowOneMinute() {
    assertRejected("0m", "at least 1m");
    assertRejected("30s", "unit");
    assertRejected("500ms", "unit");
  }

  @Test
  public void rejectsMonthsAndYears() {
    // PPL spans read 'M' as month; calendar units are not fixed durations.
    assertRejected("1M", "month");
    assertRejected("1mon", "month");
    assertRejected("1y", "year");
    assertRejected("2q", "quarter");
  }

  @Test
  public void rejectsWeeksAndMalformed() {
    assertRejected("1w", "unit");
    assertRejected("", "duration");
    assertRejected(null, "duration");
    assertRejected("m", "duration");
    assertRejected("-5m", "duration");
    assertRejected("5 m", "duration");
    assertRejected("1.5h", "duration");
    assertRejected("99999999999999d", "duration");
  }

  @Test
  public void delayAllowsOneMinuteToOneDay() {
    assertEquals(Duration.ofMinutes(1), SummaryDuration.parseDelay("1m"));
    assertEquals(Duration.ofHours(24), SummaryDuration.parseDelay("24h"));
    assertEquals(Duration.ofDays(1), SummaryDuration.parseDelay("1d"));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> SummaryDuration.parseDelay("25h"));
    assertTrue(e.getMessage(), e.getMessage().contains("at most 24h"));
  }

  @Test
  public void fromSpanMapsPplSpanUnits() {
    assertEquals(Duration.ofMinutes(5), SummaryDuration.fromSpan(5, "m"));
    assertEquals(Duration.ofHours(1), SummaryDuration.fromSpan(1, "h"));
    assertEquals(Duration.ofDays(1), SummaryDuration.fromSpan(1, "d"));
    assertThrows(IllegalArgumentException.class, () -> SummaryDuration.fromSpan(1, "M"));
    assertThrows(IllegalArgumentException.class, () -> SummaryDuration.fromSpan(30, "s"));
    assertThrows(IllegalArgumentException.class, () -> SummaryDuration.fromSpan(0, "m"));
  }

  private static void assertRejected(String text, String messagePart) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> SummaryDuration.parse(text));
    assertTrue(
        "message [" + e.getMessage() + "] should mention [" + messagePart + "]",
        e.getMessage().contains(messagePart));
  }
}
