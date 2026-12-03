/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import lombok.Builder;
import lombok.Getter;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.jobscheduler.spi.ScheduledJobParameter;
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule;
import org.opensearch.jobscheduler.spi.schedule.Schedule;

/**
 * A PPL summary's definition, stored as one doc in {@link SummaryJobExtension#JOB_INDEX}. The doc
 * is immutable after create except for {@code enabled}; progress lives in the state index. See
 * summaries-kernel-v1 §4.3 and §6 (schema_version 1).
 */
@Getter
@Builder(toBuilder = true)
public class SummaryJob implements ScheduledJobParameter {
  public static final int SCHEMA_VERSION = 1;
  public static final long DEFAULT_DELAY_SECONDS = 120;

  private final String name;
  private final boolean enabled;
  private final Instant enabledTime;
  private final Instant lastUpdateTime;
  private final Schedule schedule;
  private final Long lockDurationSeconds;

  @Builder.Default private final int schemaVersion = SCHEMA_VERSION;
  private final String query;
  private final String target;
  private final String timeField;

  /** Columns of the window stats' {@code by} clause, span alias first. They form the doc id. */
  @Builder.Default private final List<String> groupBy = List.of();

  private final long windowSeconds;
  @Builder.Default private final long delaySeconds = DEFAULT_DELAY_SECONDS;
  private final Instant startTime;
  private final Instant createdAt;
  private final String createdBy;
  private final String description;

  /** The creator, stored at create time and re-injected on every run. Null if none was present. */
  private final String runAsUser;

  /** Security role NAMES ({@code User.roles}), not backend roles. This is what gets injected. */
  private final List<String> runAsRoles;

  private final List<String> runAsBackendRoles;
  private final String runAsTenant;

  /** One tick per window. Minutes cover every allowed span unit (m, h, d). */
  public static IntervalSchedule intervalFor(long windowSeconds, Instant start) {
    // The validator caps a window at 366d; toIntExact refuses anything that would wrap negative.
    return new IntervalSchedule(start, Math.toIntExact(windowSeconds / 60), ChronoUnit.MINUTES);
  }

  @Override
  public XContentBuilder toXContent(XContentBuilder b, ToXContent.Params params)
      throws IOException {
    b.startObject()
        .field("name", name)
        .field("schema_version", schemaVersion)
        .field("enabled", enabled)
        .field("query", query)
        .field("target", target)
        .field("time_field", timeField)
        .field("group_by", groupBy)
        .field("window_seconds", windowSeconds)
        .field("delay_seconds", delaySeconds);
    if (schedule != null) b.field("schedule", schedule);
    if (enabledTime != null) b.field("enabled_time", enabledTime.toEpochMilli());
    if (lastUpdateTime != null) b.field("last_update_time", lastUpdateTime.toEpochMilli());
    if (lockDurationSeconds != null) b.field("lock_duration_seconds", lockDurationSeconds);
    if (startTime != null) b.field("start_time", startTime.toEpochMilli());
    if (createdAt != null) b.field("created_at", createdAt.toEpochMilli());
    if (createdBy != null) b.field("created_by", createdBy);
    if (description != null) b.field("description", description);
    if (runAsUser != null || runAsRoles != null) {
      b.startObject("run_as");
      if (runAsUser != null) b.field("user", runAsUser);
      if (runAsRoles != null) b.field("roles", runAsRoles);
      if (runAsBackendRoles != null) b.field("backend_roles", runAsBackendRoles);
      if (runAsTenant != null) b.field("requested_tenant", runAsTenant);
      b.endObject();
    }
    return b.endObject();
  }
}
