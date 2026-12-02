/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import java.io.IOException;
import java.time.Instant;
import lombok.Builder;
import lombok.Getter;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.ToXContentObject;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.core.xcontent.XContentParserUtils;

/**
 * Progress of one summary, stored in the state index under the summary id. {@code seqNo} and {@code
 * primaryTerm} come from the read and are used for compare-and-set. They are not serialized.
 */
@Getter
@Builder(toBuilder = true)
public class SummaryState implements ToXContentObject {
  public static final String RUNNING = "running";
  public static final String STOPPED = "stopped";
  public static final String FAILED = "failed";

  private final String id;
  @Builder.Default private final String state = RUNNING;

  /** End of the last completed window. Null before the first one. */
  private final Instant checkpoint;

  private final int consecutiveFailures;

  /**
   * Consecutive windows that succeeded but wrote 0 rows; a filter that never matches shows here.
   */
  private final long emptyWindowsStreak;

  private final LastRun lastRun;
  private final LastError lastError;
  private final long skippedTicks;
  private final Instant lastSkippedAt;
  private final Instant currentRunStartedAt;

  /**
   * The {@code created_at} of the job doc this state belongs to. A tick of a deleted (or deleted
   * and re-created) summary sees a different value, or no doc, and must not run.
   */
  private final Instant jobCreatedAt;

  @Builder.Default private final long seqNo = -2; // UNASSIGNED_SEQ_NO
  @Builder.Default private final long primaryTerm = 0;

  @Getter
  @Builder(toBuilder = true)
  public static class LastRun {
    private final Instant startedAt;
    private final Instant finishedAt;
    private final int windowsCompleted;
    private final long rowsWritten;
    private final long tookMs;
  }

  @Getter
  @Builder(toBuilder = true)
  public static class LastError {
    private final Instant at;
    private final Instant windowStart;
    private final String type;
    private final String reason;
  }

  @Override
  public XContentBuilder toXContent(XContentBuilder b, ToXContent.Params params)
      throws IOException {
    b.startObject()
        .field("state", state)
        .field("consecutive_failures", consecutiveFailures)
        .field("empty_windows_streak", emptyWindowsStreak)
        .field("skipped_ticks", skippedTicks);
    time(b, "checkpoint", checkpoint);
    time(b, "last_skipped_at", lastSkippedAt);
    time(b, "current_run_started_at", currentRunStartedAt);
    time(b, "job_created_at", jobCreatedAt);
    if (lastRun != null) {
      b.startObject("last_run");
      time(b, "started_at", lastRun.startedAt);
      time(b, "finished_at", lastRun.finishedAt);
      b.field("windows_completed", lastRun.windowsCompleted)
          .field("rows_written", lastRun.rowsWritten)
          .field("took_ms", lastRun.tookMs)
          .endObject();
    }
    if (lastError != null) {
      b.startObject("last_error");
      time(b, "at", lastError.at);
      time(b, "window_start", lastError.windowStart);
      b.field("type", lastError.type).field("reason", lastError.reason).endObject();
    }
    return b.endObject();
  }

  private static void time(XContentBuilder b, String name, Instant t) throws IOException {
    if (t != null) b.field(name, t.toEpochMilli());
  }

  /** Lenient: unknown fields are skipped. */
  public static SummaryState parse(XContentParser p, String id, long seqNo, long primaryTerm)
      throws IOException {
    SummaryStateBuilder b = SummaryState.builder().id(id).seqNo(seqNo).primaryTerm(primaryTerm);
    XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, p.nextToken(), p);
    while (p.nextToken() != XContentParser.Token.END_OBJECT) {
      String field = p.currentName();
      if (p.nextToken() == XContentParser.Token.VALUE_NULL) continue; // null is absent
      switch (field) {
        case "state" -> b.state(p.text());
        case "checkpoint" -> b.checkpoint(Instant.ofEpochMilli(p.longValue()));
        case "consecutive_failures" -> b.consecutiveFailures(p.intValue());
        case "empty_windows_streak" -> b.emptyWindowsStreak(p.longValue());
        case "skipped_ticks" -> b.skippedTicks(p.longValue());
        case "last_skipped_at" -> b.lastSkippedAt(Instant.ofEpochMilli(p.longValue()));
        case "current_run_started_at" -> b.currentRunStartedAt(Instant.ofEpochMilli(p.longValue()));
        case "job_created_at" -> b.jobCreatedAt(Instant.ofEpochMilli(p.longValue()));
        case "last_run" -> b.lastRun(parseLastRun(p));
        case "last_error" -> b.lastError(parseLastError(p));
        default -> p.skipChildren();
      }
    }
    return b.build();
  }

  private static LastRun parseLastRun(XContentParser p) throws IOException {
    LastRun.LastRunBuilder b = LastRun.builder();
    while (p.nextToken() != XContentParser.Token.END_OBJECT) {
      String field = p.currentName();
      if (p.nextToken() == XContentParser.Token.VALUE_NULL) continue; // null is absent
      switch (field) {
        case "started_at" -> b.startedAt(Instant.ofEpochMilli(p.longValue()));
        case "finished_at" -> b.finishedAt(Instant.ofEpochMilli(p.longValue()));
        case "windows_completed" -> b.windowsCompleted(p.intValue());
        case "rows_written" -> b.rowsWritten(p.longValue());
        case "took_ms" -> b.tookMs(p.longValue());
        default -> p.skipChildren();
      }
    }
    return b.build();
  }

  private static LastError parseLastError(XContentParser p) throws IOException {
    LastError.LastErrorBuilder b = LastError.builder();
    while (p.nextToken() != XContentParser.Token.END_OBJECT) {
      String field = p.currentName();
      if (p.nextToken() == XContentParser.Token.VALUE_NULL) continue; // null is absent
      switch (field) {
        case "at" -> b.at(Instant.ofEpochMilli(p.longValue()));
        case "window_start" -> b.windowStart(Instant.ofEpochMilli(p.longValue()));
        case "type" -> b.type(p.text());
        case "reason" -> b.reason(p.text());
        default -> p.skipChildren();
      }
    }
    return b.build();
  }
}
