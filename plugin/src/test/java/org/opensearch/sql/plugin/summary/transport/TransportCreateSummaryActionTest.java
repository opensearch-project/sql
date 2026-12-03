/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryState;
import org.opensearch.transport.TransportService;

public class TransportCreateSummaryActionTest {
  static final Instant NOW = Instant.parse("2026-11-01T01:00:00Z");
  static final String QUERY =
      "source=logs-* | where status >= 500 | stats count() as total_errors, avg(latency) as"
          + " avg_latency by span(@timestamp, 5m) as ts, service";

  FakeSummaryBackend backend;
  boolean enabled;
  boolean calcite;
  TransportCreateSummaryAction action;

  @Before
  public void setUp() {
    backend = new FakeSummaryBackend();
    backend.pplResult =
        probe(
            "ts",
            "timestamp",
            "service",
            "string",
            "total_errors",
            "bigint",
            "avg_latency",
            "double");
    backend.caller =
        new User("alice", List.of("backend-a"), List.of("summary_writer"), Map.of(), null);
    backend.secured = true;
    enabled = true;
    calcite = true;
    action =
        new TransportCreateSummaryAction(
            mock(TransportService.class),
            new ActionFilters(Set.of()),
            new SummaryService(
                backend,
                () -> enabled,
                () -> calcite,
                () -> TimeValue.timeValueMinutes(5),
                () -> NOW),
            Runnable::run);
  }

  static String probe(String... nameType) {
    JSONArray schema = new JSONArray();
    for (int i = 0; i < nameType.length; i += 2) {
      schema.put(new JSONObject().put("name", nameType[i]).put("type", nameType[i + 1]));
    }
    return new JSONObject()
        .put("schema", schema)
        .put("datarows", new JSONArray())
        .put("total", 0)
        .put("size", 0)
        .toString();
  }

  static String body(String query, String target) {
    return new JSONObject()
        .put("query", query)
        .put("target", target)
        .put("start_time", "2026-11-01T00:03:00Z")
        .put("description", "5xx per service")
        .toString();
  }

  SummaryResponse run(SummaryRequest request) {
    AtomicReference<SummaryResponse> ok = new AtomicReference<>();
    AtomicReference<Exception> err = new AtomicReference<>();
    action.doExecute(null, request, ActionListener.wrap(ok::set, err::set));
    if (err.get() instanceof RuntimeException re) throw re;
    assertNull(err.get());
    return ok.get();
  }

  SummaryException fails(SummaryRequest request) {
    try {
      run(request);
    } catch (SummaryException e) {
      return e;
    }
    throw new AssertionError("expected a SummaryException");
  }

  static SummaryRequest create(String id, String body) {
    return new SummaryRequest(id, body, false, 0);
  }

  @Test
  public void createWritesTargetJobAndStateAndAnswers201WithTheGetBody() {
    SummaryResponse resp = run(create("errors_by_service", body(QUERY, "summary-errors")));

    assertEquals(RestStatus.CREATED, resp.getStatus());
    JSONObject json = new JSONObject(resp.getJson());
    assertEquals("errors_by_service", json.getString("id"));
    JSONObject summary = json.getJSONObject("summary");
    assertEquals("5m", summary.getString("window"));
    assertEquals("2m", summary.getString("delay"));
    assertEquals("2026-11-01T00:00:00Z", summary.getString("start_time"));
    assertEquals("alice", summary.getString("created_by"));
    assertEquals(1, summary.getInt("schema_version"));
    assertEquals("running", json.getJSONObject("status").getString("state"));
    assertTrue(json.getJSONObject("status").isNull("checkpoint"));

    // Order matters: the target first (as the caller), the job doc last of the plugin writes
    // that can fail on a duplicate id, then the state.
    assertEquals(
        List.of("create-target:summary-errors", "job:errors_by_service", "state:errors_by_service"),
        backend.writes);

    SummaryJob job = backend.jobs.get("errors_by_service");
    assertTrue(job.isEnabled());
    assertEquals(QUERY, job.getQuery());
    assertEquals("summary-errors", job.getTarget());
    assertEquals("@timestamp", job.getTimeField());
    assertEquals(List.of("ts", "service"), job.getGroupBy());
    assertEquals(300, job.getWindowSeconds());
    assertEquals(120, job.getDelaySeconds());
    assertEquals(Instant.parse("2026-11-01T00:00:00Z"), job.getStartTime());
    assertEquals(Long.valueOf(5 * 60 + 60), job.getLockDurationSeconds());
    assertNotNull(job.getSchedule());
    // Role NAMES are stored for injection, not backend roles (kernel §5).
    assertEquals("alice", job.getRunAsUser());
    assertEquals(List.of("summary_writer"), job.getRunAsRoles());
    assertEquals(List.of("backend-a"), job.getRunAsBackendRoles());

    SummaryState state = backend.states.get("errors_by_service");
    assertEquals(SummaryState.RUNNING, state.getState());
    assertNull(state.getCheckpoint());
  }

  @Test
  public void schemaProbeMapsOutputTypesToTargetMappingsAndWritesMeta() {
    backend.pplResult =
        probe(
            "ts",
            "timestamp",
            "service",
            "string",
            "c",
            "bigint",
            "i",
            "int",
            "d",
            "double",
            "f",
            "float",
            "b",
            "boolean");
    String q = "source=logs-* | stats count() as c by span(@timestamp, 5m) as ts, service";
    run(create("s1", body(q, "t1")));

    FakeSummaryBackend.TargetIndex target = backend.targets.get("t1");
    assertEquals(
        Map.of(
            "ts", "date",
            "service", "keyword",
            "c", "long",
            "i", "long",
            "d", "double",
            "f", "double",
            "b", "boolean"),
        target.fieldTypes());
    assertEquals("s1", target.meta().get("ppl_summary_id"));
    assertEquals(q, target.meta().get("query"));
    // The probe is the empty-range query, with no collect.
    String probe = backend.pplQueries.get(0);
    assertTrue(probe, probe.contains("where @timestamp >= '1970-01-01T00:00:00Z'"));
    assertFalse(probe, probe.contains("collect"));
  }

  @Test
  public void anOutputTypeWithNoTargetMappingIsAnInvalidQuery() {
    backend.pplResult = probe("ts", "timestamp", "service", "struct");
    SummaryException e =
        fails(
            create(
                "s1",
                body(
                    "source=l | stats count() as c by span(@timestamp, 5m) as ts, service", "t1")));
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
    assertEquals(SummaryException.INVALID_QUERY, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("service"));
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aSpanOnANonDateFieldIsAnInvalidQuery() {
    backend.pplResult = probe("ts", "bigint", "c", "bigint");
    SummaryException e =
        fails(
            create(
                "s1", body("source=l | stats count() as c by span(@timestamp, 5m) as ts", "t1")));
    assertEquals(SummaryException.INVALID_QUERY, e.getType());
    assertEquals("window_stats", e.getDetails().get(0).get("rule"));
  }

  @Test
  public void anExistingIdIs409AndWritesNothing() {
    run(create("dup", body(QUERY, "t1")));
    backend.writes.clear();

    SummaryException e = fails(create("dup", body(QUERY, "t2")));
    assertEquals(RestStatus.CONFLICT, e.getStatus());
    assertEquals(SummaryException.ALREADY_EXISTS, e.getType());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aTargetOwnedByAnotherSummaryIsATargetConflict() {
    backend.targets.put(
        "t1",
        new SummaryBackend.TargetIndex(
            Map.of("ts", "date"), Map.of("ppl_summary_id", "someone_else")));
    SummaryException e = fails(create("mine", body(QUERY, "t1")));
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("someone_else"));
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void anAliasTargetCannotTakeAnotherSummarysIndex() {
    backend.targets.put(
        "backing",
        new SummaryBackend.TargetIndex(
            Map.of("ts", "date"), Map.of("ppl_summary_id", "someone_else")));
    backend.targets.put(
        "al", new SummaryBackend.TargetIndex(Map.of(), Map.of(), List.of("backing")));

    SummaryException e = fails(create("mine", body(QUERY, "al")));
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("alias"));
    assertFalse("no backing index name: " + e.getMessage(), e.getMessage().contains("backing"));
    assertTrue(backend.writes.isEmpty());
    assertEquals("someone_else", backend.targets.get("backing").meta().get("ppl_summary_id"));
  }

  @Test
  public void aMultiIndexAliasIsRefusedByDryRunToo() {
    backend.targets.put(
        "al", new SummaryBackend.TargetIndex(Map.of(), Map.of(), List.of("a", "b")));
    SummaryException e = fails(new SummaryRequest("mine", body(QUERY, "al"), true, 0));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aNonEmptyTargetThatIsNotOursIsATargetConflict() {
    backend.targets.put("t1", new SummaryBackend.TargetIndex(Map.of(), Map.of()));
    backend.docCounts.put("t1", 3L);
    SummaryException e = fails(create("mine", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void anEmptyTargetThatIsNotOursGetsTheMappingAndMeta() {
    backend.targets.put(
        "t1", new SummaryBackend.TargetIndex(Map.of("service", "keyword"), Map.of()));
    run(create("mine", body(QUERY, "t1")));
    assertEquals("put-mapping:t1", backend.writes.get(0));
    assertEquals("mine", backend.targets.get("t1").meta().get("ppl_summary_id"));
  }

  @Test
  public void aTargetFieldOfAnotherTypeIsATargetConflict() {
    backend.targets.put(
        "t1",
        new SummaryBackend.TargetIndex(
            Map.of("ts", "date", "service", "long"), Map.of("ppl_summary_id", "mine")));
    SummaryException e = fails(create("mine", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("service"));
  }

  @Test
  public void reCreatingOnItsOwnTargetResumesAtTheNewestWindowInIt() {
    backend.targets.put(
        "t1",
        new SummaryBackend.TargetIndex(
            Map.of("ts", "date", "service", "keyword"), Map.of("ppl_summary_id", "mine")));
    backend.maxTimes.put("t1", Instant.parse("2026-11-01T00:10:00Z"));
    run(create("mine", body(QUERY, "t1")));

    assertFalse(backend.writes.contains("create-target:t1"));
    // The newest window may be half written, so it is redone, not skipped.
    assertEquals(Instant.parse("2026-11-01T00:10:00Z"), backend.states.get("mine").getCheckpoint());
  }

  private void ownTarget(String query) {
    backend.targets.put(
        "t1",
        new SummaryBackend.TargetIndex(
            Map.of("ts", "date", "service", "keyword", "total_errors", "long"),
            Map.of("ppl_summary_id", "mine", "query", query)));
    backend.maxTimes.put("t1", Instant.parse("2026-11-01T00:10:00Z"));
  }

  @Test
  public void reCreatingOnItsOwnTargetWithADifferentQueryIsATargetConflict() {
    ownTarget(QUERY + " | sort ts"); // any other text than the one being created
    SummaryException e = fails(create("mine", body(QUERY, "t1")));
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("query"));
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void startTimeMoreThanNWindowsBehindIsRejectedOrWarned() {
    // NOW = 01:00, W = 5m, delay 2m, start 00:00: 11 windows are due.
    SummaryService limited =
        new SummaryService(
            backend,
            () -> true,
            () -> true,
            () -> TimeValue.timeValueMinutes(5),
            () -> 10,
            () -> NOW);
    for (boolean dryRun : List.of(true, false)) {
      try {
        limited.create(new SummaryRequest("s1", body(QUERY, "t1"), dryRun, 0));
        throw new AssertionError("expected a refusal, dry run " + dryRun);
      } catch (SummaryException e) {
        assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
        assertEquals(SummaryException.INVALID_REQUEST, e.getType());
        assertTrue(e.getMessage(), e.getMessage().contains("11 windows"));
        assertTrue(
            e.getMessage(), e.getMessage().contains("plugins.ppl.summaries.max_backfill_windows"));
        assertTrue(e.getMessage(), e.getMessage().contains("[10]"));
      }
    }
    assertTrue(backend.writes.isEmpty());

    SummaryService enough =
        new SummaryService(
            backend,
            () -> true,
            () -> true,
            () -> TimeValue.timeValueMinutes(5),
            () -> 11,
            () -> NOW);
    assertEquals(
        RestStatus.CREATED,
        enough.create(new SummaryRequest("s1", body(QUERY, "t1"), false, 0)).getStatus());
  }

  @Test
  public void aTargetMatchingADataStreamTemplateIsATargetConflictOnDryRunAndCreate() {
    backend.dataStreamTemplates.put("ds-new", "qa-ds");
    for (boolean dryRun : List.of(true, false)) {
      SummaryException e = fails(new SummaryRequest("s1", body(QUERY, "ds-new"), dryRun, 0));
      assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
      // the template's name is not the caller's to read
      assertFalse(e.getMessage(), e.getMessage().contains("qa-ds"));
      assertTrue(e.getMessage(), e.getMessage().contains("data stream"));
    }
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aStateWriteFailureAtCreateLeavesNoScheduledJob() {
    backend.writeStateFailure = new RuntimeException("cluster_block_exception");
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    // not the caller's fault and not a permission problem: 503, no system index in the reason
    assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.getStatus());
    assertEquals(SummaryException.STATE_UNAVAILABLE, e.getType());
    assertFalse(e.getMessage(), e.getMessage().contains(".plugins-ppl-summaries"));
    assertFalse("no job left scheduled", backend.jobs.containsKey("s1"));
    assertNull(
        "the target is not left owned by the failed id",
        backend.targets.get("t1").meta().get("ppl_summary_id"));
    backend.writeStateFailure = null;
    assertEquals(
        "a retried create works",
        RestStatus.CREATED,
        run(create("s1", body(QUERY, "t1"))).getStatus());
  }

  @Test
  public void createReplacesAStateDocLeftByAnEarlierSummaryOfTheSameId() {
    // A delete that removed the job but failed on the state doc leaves one behind.
    String id = "s1";
    backend.states.put(
        id,
        SummaryState.builder()
            .id(id)
            .jobCreatedAt(Instant.parse("2026-10-01T00:00:00Z"))
            .checkpoint(Instant.parse("2026-10-02T00:00:00Z"))
            .build());

    SummaryResponse r = run(create(id, body(QUERY, "t1")));

    assertEquals(RestStatus.CREATED, r.getStatus());
    assertEquals(NOW, backend.states.get(id).getJobCreatedAt());
  }

  @Test
  public void createThatLosesTheStateRaceTakesTheJobBack() {
    String id = "s1";
    backend.beforeStateCreate =
        () -> backend.states.put(id, SummaryState.builder().id(id).jobCreatedAt(NOW).build());

    SummaryException e = fails(create(id, body(QUERY, "t1")));

    assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.getStatus());
    assertFalse("the job is taken back", backend.jobs.containsKey(id));
  }

  @Test
  public void theStateDocCarriesTheJobsCreatedAt() {
    run(create("s1", body(QUERY, "t1")));
    assertEquals(NOW, backend.jobs.get("s1").getCreatedAt());
    assertEquals(
        "the runner matches a tick to its create by this",
        NOW,
        backend.states.get("s1").getJobCreatedAt());
  }

  @Test
  public void createResponseNextRunAtIsTheFirstWindowEndPlusDelay() {
    // QA N4: start_time = now, W = 5m, delay = 3m. The tick at 01:03 has no window to run (the
    // first window [01:00, 01:05) closes at 01:08), so the first run, and next_run_at, is 01:08.
    String b =
        new JSONObject()
            .put("query", QUERY)
            .put("target", "t1")
            .put("start_time", "2026-11-01T01:00:00Z")
            .put("delay", "3m")
            .toString();
    JSONObject json = new JSONObject(run(create("s1", b)).getJson());
    assertEquals("2026-11-01T01:08:00Z", json.getJSONObject("status").getString("next_run_at"));
  }

  @Test
  public void firstTickIsWindowEndPlusDelay() {
    // NOW = 01:00, W = 5m, delay = 2m: the window [00:55, 01:00) closes at 01:02.
    JSONObject json = new JSONObject(run(create("s1", body(QUERY, "t1"))).getJson());
    assertEquals("2026-11-01T01:02:00Z", json.getJSONObject("status").getString("next_run_at"));
    SummaryJob job = backend.jobs.get("s1");
    assertEquals(
        Instant.parse("2026-11-01T01:07:00Z"),
        job.getSchedule().getNextExecutionTime(Instant.parse("2026-11-01T01:02:00Z")));
  }

  @Test
  public void reCreateOnOwnTargetChecksWriteAsTheCaller() {
    ownTarget(QUERY);
    backend.putMappingFailure =
        new OpenSearchSecurityException(
            "no permissions for [indices:admin/mapping/put]", RestStatus.FORBIDDEN);
    try {
      run(create("mine", body(QUERY, "t1")));
      throw new AssertionError("expected a 403");
    } catch (OpenSearchSecurityException e) {
      assertEquals(RestStatus.FORBIDDEN, e.status());
    }
    assertFalse(backend.jobs.containsKey("mine"));

    backend.putMappingFailure = null;
    run(create("mine", body(QUERY, "t1")));
    assertTrue(backend.writes.toString(), backend.writes.contains("put-mapping:t1"));
  }

  @Test
  public void reCreateOnOwnClosedTargetIsTargetConflict() {
    ownTarget(QUERY);
    backend.maxTimeFailure =
        new org.opensearch.indices.IndexClosedException(
            new org.opensearch.core.index.Index("t1", "u"));
    SummaryException e = fails(create("mine", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
  }

  @Test
  public void anInvalidIndexNameOrALostCreateRaceIsATargetConflict() {
    backend.createTargetFailure =
        new org.opensearch.indices.InvalidIndexNameException("_t", "must not start with '_'");
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("must not start with"));

    backend.createTargetFailure =
        new org.opensearch.ResourceAlreadyExistsException(
            new org.opensearch.core.index.Index("t1", "u"));
    e = fails(create("s2", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("at the same time"));
    assertFalse(backend.jobs.containsKey("s2"));
  }

  @Test
  public void aDataStreamTargetIsCalledADataStream() {
    backend.targets.put(
        "ds-t", new SummaryBackend.TargetIndex(Map.of(), Map.of(), List.of(".ds-ds-t-000001")));
    SummaryException e = fails(create("s1", body(QUERY, "ds-t")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("data stream"));
    assertFalse(e.getMessage(), e.getMessage().contains("alias"));
  }

  @Test
  public void conflictReasonsGiveTheirAdviceOnce() {
    backend.targetFailure("t1");
    SummaryException closed = fails(create("s1", body(QUERY, "t1")));
    assertEquals(
        "target [t1] can't be used: it is closed; open it or choose another target.",
        closed.getMessage());

    backend.getTargetFailure = null;
    ownTarget(QUERY + " | sort ts");
    SummaryException changed = fails(create("mine", body(QUERY, "t1")));
    assertEquals(changed.getMessage(), 1, count(changed.getMessage(), "hoose another"));

    backend.targets.put(
        "t2",
        new SummaryBackend.TargetIndex(Map.of("ts", "date"), Map.of("ppl_summary_id", "gone")));
    SummaryException owned = fails(create("s3", body(QUERY, "t2")));
    assertTrue(owned.getMessage(), owned.getMessage().contains("was built by summary [gone]"));
  }

  private static int count(String s, String part) {
    return s.split(java.util.regex.Pattern.quote(part), -1).length - 1;
  }

  @Test
  public void recreateWithAChangedLiteralAfterAnEscapedQuoteIsAConflict() {
    assertNotEquals(
        SummaryService.normalize("where s != 'x\\'s  y'"),
        SummaryService.normalize("where s != 'x\\'s y'"));
    assertEquals(
        SummaryService.normalize("where  s != 'x\\'s  y'"),
        SummaryService.normalize("where s !=   'x\\'s  y'"));
  }

  @Test
  public void aStartTimeBeyondEpochMillisIsAnInvalidRequest() {
    for (String t :
        List.of(
            "+999999999-12-31T23:59:59Z",
            "-999999999-01-01T00:00:00Z",
            "+10000-01-01T00:00:00Z",
            "+292278994-01-01T00:00:00Z")) {
      String b =
          new JSONObject().put("query", QUERY).put("target", "t1").put("start_time", t).toString();
      assertEquals(
          t,
          SummaryException.INVALID_REQUEST,
          fails(new SummaryRequest("s1", b, true, 0)).getType());
    }
  }

  @Test
  public void backfillRefusalOnResumeNamesTheResumePoint() {
    ownTarget(QUERY);
    backend.maxTimes.put("t1", Instant.parse("2026-11-01T00:10:00Z"));
    SummaryService limited =
        new SummaryService(
            backend,
            () -> true,
            () -> true,
            () -> TimeValue.timeValueMinutes(5),
            () -> 3,
            () -> NOW);
    try {
      limited.create(new SummaryRequest("mine", body(QUERY, "t1"), true, 0));
      throw new AssertionError("expected a refusal");
    } catch (SummaryException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("resume"));
      assertTrue(e.getMessage(), e.getMessage().contains("2026-11-01T00:10:00Z"));
    }
  }

  @Test
  public void recreateWithADifferentLiteralIsAConflict() {
    String q =
        "source=logs-* | where msg = 'a  b' | stats count() as c by span(@timestamp, 5m) as ts";
    ownTarget(q);
    SummaryException e = fails(create("mine", body(q.replace("'a  b'", "'a b'"), "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
  }

  @Test
  public void reCreatingOnItsOwnTargetWithTheSameQueryStillWorks() {
    ownTarget("  " + QUERY.replace(" | ", "\n| ") + " ");
    assertEquals(RestStatus.CREATED, run(create("mine", body(QUERY, "t1"))).getStatus());
  }

  @Test
  public void reCreatingWithAnEarlierStartTimeThanTheTargetIsRefusedOrReported() {
    ownTarget(QUERY);
    JSONObject json = new JSONObject(run(create("mine", body(QUERY, "t1"))).getJson());
    assertEquals("2026-11-01T00:10:00Z", json.getString("resumed_at"));
    // The requested start is still shown, so the gap is visible.
    assertEquals("2026-11-01T00:00:00Z", json.getJSONObject("summary").getString("start_time"));
  }

  @Test
  public void aFreshCreateHasNoResumePoint() {
    JSONObject json = new JSONObject(run(create("mine", body(QUERY, "t1"))).getJson());
    assertTrue(json.isNull("resumed_at"));
  }

  @Test
  public void dryRunOverAReusedTargetShowsTheResumeWindow() {
    ownTarget(QUERY);
    JSONObject json =
        new JSONObject(run(new SummaryRequest("mine", body(QUERY, "t1"), true, 0)).getJson());
    assertEquals("2026-11-01T00:10:00Z", json.getString("resumed_at"));
    assertEquals(
        List.of("2026-11-01T00:10:00Z", "2026-11-01T00:15:00Z", "2026-11-01T00:20:00Z"),
        json.getJSONArray("first_windows").toList());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void dryRunAnswers200WithMappingsAndFirstWindowsAndWritesNothing() {
    SummaryResponse resp = run(new SummaryRequest("s1", body(QUERY, "t1"), true, 0));

    assertEquals(RestStatus.OK, resp.getStatus());
    JSONObject json = new JSONObject(resp.getJson());
    assertTrue(json.getBoolean("valid"));
    assertFalse(json.getBoolean("target_exists"));
    assertEquals(
        "date",
        json.getJSONObject("target_mappings")
            .getJSONObject("properties")
            .getJSONObject("ts")
            .getString("type"));
    assertEquals(
        List.of("2026-11-01T00:00:00Z", "2026-11-01T00:05:00Z", "2026-11-01T00:10:00Z"),
        json.getJSONArray("first_windows").toList());
    JSONObject summary = json.getJSONObject("summary");
    assertEquals("5m", summary.getString("window"));
    assertEquals(List.of("ts", "service"), summary.getJSONArray("group_by").toList());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void everyQueryViolationIsReportedInOneCall() {
    SummaryException e =
        fails(
            create(
                "s1",
                body(
                    "source=l | head 5 | eval t = now() | stats count() as c by span(@timestamp,"
                        + " 5m) as ts",
                    "t1")));
    assertEquals(SummaryException.INVALID_QUERY, e.getType());
    assertTrue(e.getDetails().toString(), e.getDetails().size() >= 2);
    for (Map<String, Object> d : e.getDetails()) {
      assertTrue(d.keySet().containsAll(Set.of("rule", "command", "reason", "hint")));
    }
    assertTrue(backend.pplQueries.isEmpty());
  }

  @Test
  public void badRequestFieldsAreInvalidRequest() {
    for (String bad :
        List.of(
            new JSONObject(body(QUERY, "t1")).put("extra", 1).toString(),
            new JSONObject(body(QUERY, "t1")).put("delay", "30s").toString(),
            new JSONObject(body(QUERY, "t1")).put("delay", "25h").toString(),
            new JSONObject(body(QUERY, "t1")).put("start_time", "yesterday").toString(),
            new JSONObject()
                .put("query", QUERY)
                .put("start_time", "2026-11-01T00:00:00Z")
                .toString(),
            new JSONObject(body(QUERY, "t1")).put("description", "x".repeat(1001)).toString(),
            "not json")) {
      SummaryException e = fails(create("s1", bad));
      assertEquals(bad, SummaryException.INVALID_REQUEST, e.getType());
    }
    SummaryException badId = fails(create("Bad Id!", body(QUERY, "t1")));
    assertEquals(SummaryException.INVALID_REQUEST, badId.getType());
  }

  @Test
  public void disabledBySettingIsSummariesDisabled() {
    enabled = false;
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(SummaryException.DISABLED, e.getType());
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
  }

  @Test
  public void aForbiddenSchemaProbeFailsTheCreateUnchangedAndWritesNothing() {
    OpenSearchSecurityException forbidden =
        new OpenSearchSecurityException(
            "no permissions for [indices:data/read/search]", RestStatus.FORBIDDEN);
    backend.pplFailure = forbidden;
    try {
      run(create("s1", body(QUERY, "t1")));
      throw new AssertionError("expected 403");
    } catch (OpenSearchSecurityException e) {
      assertSame(forbidden, e);
    }
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void calciteOffIsRejectedAtCreate() {
    calcite = false;
    for (boolean dryRun : List.of(false, true)) {
      SummaryException e = fails(new SummaryRequest("s1", body(QUERY, "t1"), dryRun, 0));
      assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
      assertEquals(SummaryException.INVALID_REQUEST, e.getType());
      assertTrue(e.getMessage(), e.getMessage().contains("plugins.calcite.enabled"));
    }
    assertTrue(backend.pplQueries.isEmpty());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void unknownFieldInQueryIs400InvalidQuery() {
    // What PPL throws for a by-key the source doesn't have (measured, review B8).
    backend.pplFailure =
        ErrorReport.wrap(new IllegalArgumentException("Field [nosuch] not found.")).build();
    String q = "source=logs-* | stats count() as c by span(@timestamp, 5m) as ts, nosuch";
    for (boolean dryRun : List.of(false, true)) {
      SummaryException e = fails(new SummaryRequest("s1", body(q, "t1"), dryRun, 0));
      assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
      assertEquals(SummaryException.INVALID_QUERY, e.getType());
      assertEquals(1, e.getDetails().size());
      Map<String, Object> d = e.getDetails().get(0);
      assertEquals(Set.of("rule", "command", "reason", "hint"), d.keySet());
      assertEquals("semantic", d.get("rule"));
      assertEquals("Field [nosuch] not found.", d.get("reason"));
    }
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aMissingSourceIndexIsAnInvalidQueryWithADetail() {
    backend.pplFailure = new IndexNotFoundException("nosuch");
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(RestStatus.BAD_REQUEST, e.getStatus());
    assertEquals(SummaryException.INVALID_QUERY, e.getType());
    assertEquals("semantic", e.getDetails().get(0).get("rule"));
    assertTrue(e.getMessage(), e.getMessage().contains("nosuch"));
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aClosedTargetIsATargetConflict() {
    backend.getTargetFailure =
        new org.opensearch.indices.IndexClosedException(
            new org.opensearch.core.index.Index("t1", "u"));
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("closed"));
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void aClosedTargetThatTheMappingReadDoesNotReportIsATargetConflict() {
    // A node answers the mapping read for a closed index with no mappings; the count then fails.
    backend.targets.put("t1", new SummaryBackend.TargetIndex(Map.of(), Map.of()));
    backend.countDocsFailure =
        new org.opensearch.indices.IndexClosedException(
            new org.opensearch.core.index.Index("t1", "u"));
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertTrue(e.getMessage(), e.getMessage().contains("closed"));
  }

  @Test
  public void aSecuredClusterWithNoCallerRefusesToStoreASummary() {
    backend.caller = null;
    SummaryException e = fails(create("s1", body(QUERY, "t1")));
    assertEquals(SummaryException.IDENTITY_MISSING, e.getType());
    assertTrue(backend.writes.isEmpty());
  }

  @Test
  public void withoutSecurityTheSummaryHasNoStoredIdentity() {
    backend.secured = false;
    backend.caller = null;
    run(create("s1", body(QUERY, "t1")));
    SummaryJob job = backend.jobs.get("s1");
    assertNull(job.getRunAsUser());
    assertNull(job.getRunAsRoles());
  }
}
