/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.junit.Test;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;

public class SummaryJobParserTest {

  private static SummaryJob sample() {
    return SummaryJob.builder()
        .name("errors_by_service")
        .enabled(true)
        .enabledTime(Instant.ofEpochMilli(1_700_000_000_000L))
        .lastUpdateTime(Instant.ofEpochMilli(1_700_000_001_000L))
        .schedule(SummaryJob.intervalFor(300, Instant.ofEpochMilli(1_700_000_000_000L)))
        .lockDurationSeconds(360L)
        .query("source=logs-* | stats count() as total by span(@timestamp, 5m) as ts, service")
        .target("summary-errors")
        .timeField("@timestamp")
        .groupBy(List.of("ts", "service"))
        .windowSeconds(300)
        .delaySeconds(120)
        .startTime(Instant.parse("2026-11-01T00:00:00Z"))
        .createdAt(Instant.parse("2026-11-23T20:00:00Z"))
        .createdBy("alice")
        .description("5xx per service")
        .runAsUser("alice")
        .runAsRoles(List.of("logs_reader"))
        .runAsBackendRoles(List.of("backend_x"))
        .runAsTenant("__user__")
        .build();
  }

  private static String json(SummaryJob job) throws IOException {
    XContentBuilder b = JsonXContent.contentBuilder();
    job.toXContent(b, ToXContent.EMPTY_PARAMS);
    return b.toString();
  }

  private static SummaryJob parse(String id, String json) throws IOException {
    try (XContentParser p =
        JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS, json)) {
      return (SummaryJob) SummaryJobParser.parser().parse(p, id, null);
    }
  }

  @Test
  public void roundTripKeepsEveryField() throws IOException {
    SummaryJob job = sample();
    String first = json(job);
    SummaryJob parsed = parse("errors_by_service", first);

    assertEquals(first, json(parsed));
    assertEquals("errors_by_service", parsed.getName());
    assertTrue(parsed.isEnabled());
    assertEquals(300, parsed.getWindowSeconds());
    assertEquals(120, parsed.getDelaySeconds());
    assertEquals(Instant.parse("2026-11-01T00:00:00Z"), parsed.getStartTime());
    assertEquals(List.of("ts", "service"), parsed.getGroupBy());
    assertEquals("alice", parsed.getRunAsUser());
    assertEquals(List.of("logs_reader"), parsed.getRunAsRoles());
    assertEquals(List.of("backend_x"), parsed.getRunAsBackendRoles());
    assertEquals("__user__", parsed.getRunAsTenant());
    assertEquals(Long.valueOf(360), parsed.getLockDurationSeconds());
    assertEquals(parsed.getSchedule(), job.getSchedule());
  }

  @Test
  public void unknownFieldsAreSkippedAtEveryLevel() throws IOException {
    String doc =
        "{\"name\":\"s\",\"enabled\":true,\"future_scalar\":1,\"future_obj\":{\"a\":[1,{\"b\":2}]},"
            + "\"query\":\"source=a | stats count() by span(t, 1m)\",\"target\":\"t\","
            + "\"run_as\":{\"user\":\"bob\",\"roles\":[\"r\"],\"future\":{\"x\":1}},"
            + "\"future_list\":[1,2,3]}";
    SummaryJob parsed = parse("s", doc);

    assertEquals("s", parsed.getName());
    assertEquals("t", parsed.getTarget());
    assertEquals("bob", parsed.getRunAsUser());
    assertEquals(List.of("r"), parsed.getRunAsRoles());
  }

  @Test
  public void missingFieldsGetDefaults() throws IOException {
    SummaryJob parsed = parse("s", "{\"query\":\"q\",\"target\":\"t\"}");

    assertEquals(1, parsed.getSchemaVersion());
    assertEquals(120, parsed.getDelaySeconds());
    assertFalse("a job without enabled must not run", parsed.isEnabled());
    assertNull(parsed.getRunAsUser());
    assertNull(parsed.getRunAsRoles());
    assertEquals(List.of(), parsed.getGroupBy());
    assertEquals("s", parsed.getName());
  }

  @Test
  public void schemaVersionIsWrittenAndRead() throws IOException {
    assertTrue(json(sample()).contains("\"schema_version\":1"));
    assertEquals(
        7,
        parse("s", "{\"schema_version\":7,\"query\":\"q\",\"target\":\"t\"}").getSchemaVersion());
  }

  @Test
  public void intervalIsOneTickPerWindow() {
    assertEquals(
        new org.opensearch.jobscheduler.spi.schedule.IntervalSchedule(
            Instant.ofEpochSecond(0), 5, java.time.temporal.ChronoUnit.MINUTES),
        SummaryJob.intervalFor(300, Instant.ofEpochSecond(0)));
    assertEquals(
        new org.opensearch.jobscheduler.spi.schedule.IntervalSchedule(
            Instant.ofEpochSecond(0), 1440, java.time.temporal.ChronoUnit.MINUTES),
        SummaryJob.intervalFor(86400, Instant.ofEpochSecond(0)));
  }
}
