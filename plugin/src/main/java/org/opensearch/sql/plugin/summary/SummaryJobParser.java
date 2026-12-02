/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.core.xcontent.XContentParserUtils;
import org.opensearch.jobscheduler.spi.ScheduledJobParser;
import org.opensearch.jobscheduler.spi.schedule.ScheduleParser;

/**
 * Parses a summary job doc. Unknown fields are skipped, so a newer node can add fields without
 * breaking an older one (summaries-kernel-v1 §6). Flint's scheduler parser throws instead.
 */
public final class SummaryJobParser {
  private SummaryJobParser() {}

  public static ScheduledJobParser parser() {
    return (p, id, version) -> parse(p, id);
  }

  static SummaryJob parse(XContentParser p, String id) throws IOException {
    SummaryJob.SummaryJobBuilder b = SummaryJob.builder().name(id);
    XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, p.nextToken(), p);
    while (p.nextToken() != XContentParser.Token.END_OBJECT) {
      String field = p.currentName();
      p.nextToken();
      switch (field) {
        case "name" -> b.name(p.text());
        case "schema_version" -> b.schemaVersion(p.intValue());
        case "enabled" -> b.enabled(p.booleanValue());
        case "query" -> b.query(p.text());
        case "target" -> b.target(p.text());
        case "time_field" -> b.timeField(p.text());
        case "group_by" -> b.groupBy(strings(p));
        case "window_seconds" -> b.windowSeconds(p.longValue());
        case "delay_seconds" -> b.delaySeconds(p.longValue());
        case "schedule" -> b.schedule(ScheduleParser.parse(p));
        case "enabled_time" -> b.enabledTime(Instant.ofEpochMilli(p.longValue()));
        case "last_update_time" -> b.lastUpdateTime(Instant.ofEpochMilli(p.longValue()));
        case "lock_duration_seconds" -> b.lockDurationSeconds(p.longValue());
        case "start_time" -> b.startTime(Instant.ofEpochMilli(p.longValue()));
        case "created_at" -> b.createdAt(Instant.ofEpochMilli(p.longValue()));
        case "created_by" -> b.createdBy(p.text());
        case "description" -> b.description(p.text());
        case "run_as" -> runAs(p, b);
        default -> p.skipChildren();
      }
    }
    return b.build();
  }

  private static void runAs(XContentParser p, SummaryJob.SummaryJobBuilder b) throws IOException {
    XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, p.currentToken(), p);
    while (p.nextToken() != XContentParser.Token.END_OBJECT) {
      String field = p.currentName();
      p.nextToken();
      switch (field) {
        case "user" -> b.runAsUser(p.text());
        case "roles" -> b.runAsRoles(strings(p));
        case "backend_roles" -> b.runAsBackendRoles(strings(p));
        case "requested_tenant" -> b.runAsTenant(p.text());
        default -> p.skipChildren();
      }
    }
  }

  private static List<String> strings(XContentParser p) throws IOException {
    XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_ARRAY, p.currentToken(), p);
    List<String> out = new java.util.ArrayList<>();
    while (p.nextToken() != XContentParser.Token.END_ARRAY) {
      out.add(p.text());
    }
    return out;
  }
}
