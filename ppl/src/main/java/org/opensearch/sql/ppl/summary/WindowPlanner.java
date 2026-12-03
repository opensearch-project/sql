/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.summary;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;

/**
 * Which windows a summary run should compute. A window {@code [s, s+W)} starts at an epoch multiple
 * of {@code W} in UTC, which is how PPL {@code span} buckets are aligned, and is due once {@code s
 * + W <= now - delay}. Pure: the caller supplies the clock.
 */
public final class WindowPlanner {

  private WindowPlanner() {}

  /**
   * @param due the windows to run now, as start instants, oldest first, at most {@code
   *     maxWindowsPerRun} of them
   * @param windowsBehind every window that is due, not capped; for status
   */
  public record Plan(List<Instant> due, long windowsBehind) {}

  /** {@code t} rounded down to an epoch multiple of {@code window}. */
  public static Instant align(Instant t, Duration window) {
    long w = window.toMillis();
    long ms = t.toEpochMilli();
    return Instant.ofEpochMilli(ms - Math.floorMod(ms, w));
  }

  /**
   * @param checkpoint end of the last completed window, or null before the first
   * @throws IllegalStateException if {@code checkpoint} is not on a window boundary, since every
   *     window after it would then straddle two PPL span buckets
   */
  public static Plan plan(
      Duration window,
      Instant startTime,
      @Nullable Instant checkpoint,
      Instant now,
      Duration delay,
      int maxWindowsPerRun) {
    if (maxWindowsPerRun < 1) {
      throw new IllegalArgumentException("maxWindowsPerRun must be at least 1");
    }
    if (checkpoint != null && !align(checkpoint, window).equals(checkpoint)) {
      throw new IllegalStateException(
          String.format(
              Locale.ROOT,
              "checkpoint [%s] is not aligned to the window [%s]",
              checkpoint,
              window));
    }
    long w = window.toMillis();
    long next = (checkpoint != null ? checkpoint : align(startTime, window)).toEpochMilli();
    long cutoff = now.minus(delay).toEpochMilli();
    long behind = cutoff < next ? 0 : Math.floorDiv(cutoff - next, w);
    List<Instant> due = new ArrayList<>();
    for (long i = 0; i < Math.min(behind, maxWindowsPerRun); i++) {
      due.add(Instant.ofEpochMilli(next + i * w));
    }
    return new Plan(List.copyOf(due), behind);
  }
}
