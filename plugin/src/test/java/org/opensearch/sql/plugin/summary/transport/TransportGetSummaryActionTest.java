/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryState;
import org.opensearch.transport.TransportService;

public class TransportGetSummaryActionTest {
  static final Instant NOW = Instant.parse("2026-11-01T01:00:00Z");
  static final User ALICE =
      new User("alice", List.of("team-a"), List.of("summary_writer"), Map.of(), null);
  static final User BOB =
      new User("bob", List.of("team-b"), List.of("summary_writer"), Map.of(), null);
  static final User ADMIN =
      new User("admin", List.of("admin"), List.of("all_access"), Map.of(), null);

  FakeSummaryBackend backend;
  SummaryService service;
  boolean enabled;

  @Before
  public void setUp() {
    backend = new FakeSummaryBackend();
    backend.secured = true;
    enabled = true;
    service =
        new SummaryService(
            backend, () -> enabled, () -> true, () -> TimeValue.timeValueMinutes(5), () -> NOW);
    backend.jobs.put("alices", job("alices", ALICE, "t-alice"));
    backend.jobs.put("bobs", job("bobs", BOB, "t-bob"));
    backend.targets.put(
        "t-alice", new SummaryBackend.TargetIndex(Map.of(), Map.of("ppl_summary_id", "alices")));
    backend.targets.put(
        "t-bob", new SummaryBackend.TargetIndex(Map.of(), Map.of("ppl_summary_id", "bobs")));
    backend.states.put(
        "alices",
        SummaryState.builder()
            .id("alices")
            .jobCreatedAt(CREATED)
            .checkpoint(Instant.parse("2026-11-01T00:50:00Z"))
            .consecutiveFailures(1)
            .emptyWindowsStreak(9)
            .lastError(
                SummaryState.LastError.builder()
                    .at(Instant.parse("2026-11-01T00:56:00Z"))
                    .windowStart(Instant.parse("2026-11-01T00:50:00Z"))
                    .type("window_failed")
                    .reason("boom")
                    .build())
            .seqNo(3)
            .primaryTerm(1)
            .build());
  }

  static SummaryJob job(String id, User owner, String target) {
    Instant start = Instant.parse("2026-11-01T00:00:00Z");
    return SummaryJob.builder()
        .name(id)
        .enabled(true)
        .enabledTime(start)
        .lastUpdateTime(start)
        .schedule(SummaryJob.intervalFor(300, start))
        .lockDurationSeconds(360L)
        .query("source=l | stats count() as c by span(@timestamp, 5m) as ts")
        .target(target)
        .timeField("@timestamp")
        .groupBy(List.of("ts"))
        .windowSeconds(300)
        .delaySeconds(120)
        .startTime(start)
        .createdAt(start)
        .createdBy(owner.getName())
        .runAsUser(owner.getName())
        .runAsRoles(owner.getRoles().stream().toList())
        .runAsBackendRoles(owner.getBackendRoles().stream().toList())
        .build();
  }

  <A extends TransportSummaryAction> SummaryResponse run(A action, SummaryRequest request) {
    AtomicReference<SummaryResponse> ok = new AtomicReference<>();
    AtomicReference<Exception> err = new AtomicReference<>();
    action.doExecute(null, request, ActionListener.wrap(ok::set, err::set));
    if (err.get() instanceof RuntimeException re) throw re;
    return ok.get();
  }

  SummaryResponse get(String id) {
    return run(
        new TransportGetSummaryAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run),
        SummaryRequest.of(id));
  }

  SummaryException fails(Runnable r) {
    try {
      r.run();
    } catch (SummaryException e) {
      return e;
    }
    throw new AssertionError("expected a SummaryException");
  }

  @Test
  public void theOwnerGetsTheDefinitionAndStatus() {
    backend.caller = ALICE;
    JSONObject json = new JSONObject(get("alices").getJson());

    assertEquals("alices", json.getString("id"));
    JSONObject summary = json.getJSONObject("summary");
    assertEquals("t-alice", summary.getString("target"));
    assertEquals("5m", summary.getString("window"));
    assertEquals("2m", summary.getString("delay"));
    assertEquals("2026-11-01T00:00:00Z", summary.getString("start_time"));
    assertEquals("alice", summary.getString("created_by"));
    assertFalse("the stored identity is not exposed", summary.has("run_as"));

    JSONObject status = json.getJSONObject("status");
    assertEquals("running", status.getString("state"));
    assertEquals("2026-11-01T00:50:00Z", status.getString("checkpoint"));
    // now - delay = 00:58, so [00:50, 00:55) is the only due window.
    assertEquals(1, status.getInt("windows_behind"));
    assertEquals(600, status.getLong("lag_seconds"));
    assertEquals(1, status.getInt("consecutive_failures"));
    assertEquals(9, status.getLong("empty_windows_streak"));
    assertEquals("window_failed", status.getJSONObject("last_error").getString("type"));
    assertEquals(
        "2026-11-01T00:50:00Z", status.getJSONObject("last_error").getString("window_start"));
    assertEquals("2026-11-01T01:05:00Z", status.getString("next_run_at"));
    assertTrue(status.isNull("current_run_started_at"));
    assertEquals(0, status.getInt("skipped_ticks"));
  }

  @Test
  public void aNonOwnerGets404TheSameAsForAMissingId() {
    backend.caller = BOB;
    SummaryException hidden = fails(() -> get("alices"));
    SummaryException missing = fails(() -> get("nope"));

    assertEquals(RestStatus.NOT_FOUND, hidden.getStatus());
    assertEquals(SummaryException.NOT_FOUND, hidden.getType());
    assertEquals(missing.getMessage().replace("nope", "alices"), hidden.getMessage());
  }

  @Test
  public void theOwnerStillSeesTheirSummaryAfterLosingABackendRole() {
    // Same user name, the backend roles changed (LDAP/SAML group churn).
    backend.caller = new User("alice", List.of(), List.of("summary_writer"), Map.of(), null);
    assertEquals("alices", new JSONObject(get("alices").getJson()).getString("id"));
    backend.caller =
        new User("alice", List.of("team-c"), List.of("summary_writer"), Map.of(), null);
    assertEquals("alices", new JSONObject(get("alices").getJson()).getString("id"));
  }

  @Test
  public void anAdminSeesEverySummary() {
    backend.caller = ADMIN;
    assertEquals(RestStatus.OK, get("alices").getStatus());
    assertEquals(RestStatus.OK, get("bobs").getStatus());
  }

  @Test
  public void beforeTheFirstTickTheStatusIsRunningWithNoCheckpoint() {
    backend.states.put("bobs", SummaryState.builder().id("bobs").jobCreatedAt(CREATED).build());
    backend.caller = BOB;
    JSONObject status = new JSONObject(get("bobs").getJson()).getJSONObject("status");
    assertEquals("running", status.getString("state"));
    assertTrue(status.isNull("checkpoint"));
    assertTrue(status.isNull("lag_seconds"));
    assertEquals(11, status.getInt("windows_behind"));
  }

  @Test
  public void listShowsOnlyTheCallersOwnSummaries() {
    TransportListSummariesAction list =
        new TransportListSummariesAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    backend.caller = ALICE;
    JSONObject json =
        new JSONObject(run(list, new SummaryRequest(null, null, false, 100)).getJson());
    assertEquals(1, json.getInt("total"));
    JSONObject row = json.getJSONArray("summaries").getJSONObject(0);
    assertEquals("alices", row.getString("id"));
    assertEquals("t-alice", row.getString("target"));
    assertEquals("5m", row.getString("window"));
    assertEquals("running", row.getString("state"));
    assertEquals("boom", row.getString("last_error_reason"));

    backend.caller = ADMIN;
    json = new JSONObject(run(list, new SummaryRequest(null, null, false, 100)).getJson());
    assertEquals(2, json.getInt("total"));
  }

  @Test
  public void deleteRemovesJobAndStateAndKeepsTheTarget() {
    TransportDeleteSummaryAction delete =
        new TransportDeleteSummaryAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    backend.caller = BOB;
    assertEquals(
        SummaryException.NOT_FOUND,
        fails(() -> run(delete, SummaryRequest.of("alices"))).getType());
    assertTrue(backend.writes.isEmpty());

    backend.caller = ALICE;
    SummaryResponse resp = run(delete, SummaryRequest.of("alices"));
    assertEquals(RestStatus.OK, resp.getStatus());
    assertEquals(List.of("delete-job:alices", "delete-state:alices"), backend.writes);
    assertFalse(backend.jobs.containsKey("alices"));
    assertFalse(backend.states.containsKey("alices"));
    assertEquals("t-alice", new JSONObject(resp.getJson()).getString("target"));
  }

  static final Instant CREATED = Instant.parse("2026-11-01T00:00:00Z"); // job()'s created_at

  TransportStartSummaryAction startAction() {
    return new TransportStartSummaryAction(
        mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
  }

  TransportStopSummaryAction stopAction() {
    return new TransportStopSummaryAction(
        mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
  }

  @Test
  public void getShowsAMissingStateDocAsFailedWithStateMissing() {
    backend.states.remove("alices");
    backend.caller = ALICE;
    JSONObject status = new JSONObject(get("alices").getJson()).getJSONObject("status");
    assertEquals("failed", status.getString("state"));
    assertEquals("state_missing", status.getJSONObject("last_error").getString("type"));
    assertTrue(status.isNull("next_run_at"));
  }

  @Test
  public void startRebuildsAMissingStateDocWithTheJobsCreatedAt() {
    backend.states.remove("alices");
    backend.maxTimes.put("t-alice", Instant.parse("2026-11-01T00:47:00Z"));
    backend.caller = ALICE;
    JSONObject started = new JSONObject(run(startAction(), SummaryRequest.of("alices")).getJson());

    SummaryState s = backend.states.get("alices");
    assertEquals(CREATED, s.getJobCreatedAt());
    assertEquals(SummaryState.RUNNING, s.getState());
    // resumes at the newest window in the target, as a re-create does
    assertEquals(Instant.parse("2026-11-01T00:45:00Z"), s.getCheckpoint());
    assertEquals("2026-11-01T00:45:00Z", started.getString("resumed_at"));
    assertEquals("running", started.getJSONObject("status").getString("state"));
  }

  @Test
  public void startRebuildThatLosesTheCreateRaceToAnotherWriterIsAConflict() {
    backend.states.remove("alices");
    backend.beforeStateCreate =
        () ->
            backend.states.put(
                "alices", SummaryState.builder().id("alices").jobCreatedAt(CREATED).build());
    backend.caller = ALICE;

    SummaryException e = fails(() -> run(startAction(), SummaryRequest.of("alices")));

    assertEquals(RestStatus.CONFLICT, e.getStatus());
    assertEquals(SummaryException.CHANGED, e.getType());
  }

  @Test
  public void startRebuildsAStateDocWithoutTheJobsCreatedAt() {
    backend.states.put("alices", SummaryState.builder().id("alices").build());
    backend.caller = ALICE;
    run(startAction(), SummaryRequest.of("alices"));
    assertEquals(CREATED, backend.states.get("alices").getJobCreatedAt());
  }

  @Test
  public void aStartOnAHealthyStateDocDoesNotWriteIt() {
    // A rewrite would change the doc's seq_no and make a running tick lose its checkpoint.
    backend.states.put(
        "bobs", SummaryState.builder().id("bobs").jobCreatedAt(CREATED).seqNo(4).build());
    backend.caller = BOB;
    run(startAction(), SummaryRequest.of("bobs"));
    assertFalse(backend.writes.toString(), backend.writes.contains("state:bobs"));
    assertTrue(backend.jobs.get("bobs").isEnabled());
  }

  @Test
  public void startWithAMissingTargetIsATargetConflict() {
    backend.states.remove("alices");
    backend.targets.remove("t-alice");
    backend.caller = ALICE;
    SummaryException e = fails(() -> run(startAction(), SummaryRequest.of("alices")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
    assertNull(backend.states.get("alices"));
  }

  @Test
  public void startRebuildOnATargetOwnedByAnotherSummaryIsATargetConflict() {
    backend.states.remove("alices");
    backend.targets.put(
        "t-alice",
        new SummaryBackend.TargetIndex(Map.of(), Map.of("ppl_summary_id", "someone_else")));
    backend.caller = ALICE;
    SummaryException e = fails(() -> run(startAction(), SummaryRequest.of("alices")));
    assertEquals(SummaryException.TARGET_CONFLICT, e.getType());
  }

  @Test
  public void startRebuildRespectsMaxBackfillWindows() {
    backend.states.remove("alices"); // empty target: the rebuild restarts at start_time (11 due)
    SummaryService limited =
        new SummaryService(
            backend,
            () -> true,
            () -> true,
            () -> TimeValue.timeValueMinutes(5),
            () -> 2,
            () -> NOW);
    backend.caller = ALICE;
    try {
      limited.start(SummaryRequest.of("alices"));
      throw new AssertionError("expected the backfill limit");
    } catch (SummaryException e) {
      assertEquals(SummaryException.INVALID_REQUEST, e.getType());
    }
    assertNull(backend.states.get("alices"));
  }

  @Test
  public void startThatLosesTheStateRaceIsAConflictNotA500() {
    backend.loseWrites = 100;
    backend.caller = ALICE;
    SummaryException e = fails(() -> run(startAction(), SummaryRequest.of("alices")));
    assertEquals(RestStatus.CONFLICT, e.getStatus());
    assertEquals(SummaryException.CHANGED, e.getType());
  }

  @Test
  public void getOfAStaleStateDocShowsNoProgress() {
    backend.states.put(
        "alices",
        SummaryState.builder()
            .id("alices")
            .jobCreatedAt(Instant.parse("2026-10-01T00:00:00Z"))
            .checkpoint(Instant.parse("2026-11-01T00:55:00Z"))
            .build());
    backend.caller = ALICE;
    JSONObject status = new JSONObject(get("alices").getJson()).getJSONObject("status");
    assertEquals("state_missing", status.getJSONObject("last_error").getString("type"));
    assertTrue(status.isNull("checkpoint"));
    assertTrue(status.isNull("windows_behind"));
    assertTrue(status.isNull("lag_seconds"));
  }

  @Test
  public void stopWithNoStateDocWritesNone() {
    backend.states.remove("alices");
    backend.caller = ALICE;
    run(stopAction(), SummaryRequest.of("alices"));
    assertFalse(backend.jobs.get("alices").isEnabled());
    assertNull(backend.states.get("alices"));
  }

  @Test
  public void stopDisablesAndKeepsTheCheckpointAndStartResetsFailures() {
    TransportStopSummaryAction stop =
        new TransportStopSummaryAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    TransportStartSummaryAction start =
        new TransportStartSummaryAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    backend.caller = BOB;
    assertEquals(
        SummaryException.NOT_FOUND, fails(() -> run(stop, SummaryRequest.of("alices"))).getType());

    backend.caller = ALICE;
    JSONObject stopped = new JSONObject(run(stop, SummaryRequest.of("alices")).getJson());
    assertEquals("stopped", stopped.getJSONObject("status").getString("state"));
    assertFalse(backend.jobs.get("alices").isEnabled());
    assertEquals(
        Instant.parse("2026-11-01T00:50:00Z"), backend.states.get("alices").getCheckpoint());
    assertTrue(stopped.getJSONObject("status").isNull("next_run_at"));

    backend.states.put(
        "alices",
        backend.states.get("alices").toBuilder()
            .state(SummaryState.FAILED)
            .consecutiveFailures(5)
            .build());
    JSONObject started = new JSONObject(run(start, SummaryRequest.of("alices")).getJson());
    assertEquals("running", started.getJSONObject("status").getString("state"));
    assertEquals(0, started.getJSONObject("status").getInt("consecutive_failures"));
    assertTrue(backend.jobs.get("alices").isEnabled());
    assertEquals(NOW, backend.jobs.get("alices").getEnabledTime());
  }

  @Test
  public void ownerSeesTheirSummaryFromAnyTenant() {
    // Created over REST with no tenant header; read from Dashboards, which sends one (B6).
    for (String tenant : java.util.Arrays.asList(null, "__user__", "global_tenant", "team")) {
      backend.caller =
          new User("alice", List.of("team-a"), List.of("summary_writer"), Map.of(), tenant);
      assertEquals(String.valueOf(tenant), RestStatus.OK, get("alices").getStatus());
    }
    // And the reverse: created in a tenant, read with none.
    backend.jobs.put(
        "alices", backend.jobs.get("alices").toBuilder().runAsTenant("__user__").build());
    backend.caller = ALICE;
    assertEquals(RestStatus.OK, get("alices").getStatus());
    // The tenant never widens access: another user in the same tenant still gets 404.
    backend.caller = new User("bob", List.of("team-b"), List.of(), Map.of(), "__user__");
    assertEquals(SummaryException.NOT_FOUND, fails(() -> get("alices")).getType());
  }

  @Test
  public void superAdminCertWithNoUserIs403IdentityMissing() {
    // The admin certificate reaches the action with no user transient (review M2).
    backend.caller = null;
    TransportListSummariesAction list =
        new TransportListSummariesAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    for (Runnable call :
        List.<Runnable>of(
            () -> get("alices"),
            () -> get("nope"),
            () -> run(list, new SummaryRequest(null, null, false, 100)))) {
      SummaryException e = fails(call);
      assertEquals(RestStatus.FORBIDDEN, e.getStatus());
      assertEquals(SummaryException.IDENTITY_MISSING, e.getType());
      assertTrue(e.getMessage(), e.getMessage().contains("all_access"));
    }
  }

  @Test
  public void whenSummariesAreDisabledGetShowsDisabledAndNoNextRun() {
    enabled = false;
    backend.caller = ALICE;
    JSONObject status = new JSONObject(get("alices").getJson()).getJSONObject("status");
    assertEquals("disabled", status.getString("state"));
    assertTrue(status.isNull("next_run_at"));
    // The stored state is left alone, so turning the setting back on resumes as it was.
    assertEquals(SummaryState.RUNNING, backend.states.get("alices").getState());

    TransportListSummariesAction list =
        new TransportListSummariesAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
    JSONObject row =
        new JSONObject(run(list, new SummaryRequest(null, null, false, 100)).getJson())
            .getJSONArray("summaries")
            .getJSONObject(0);
    assertEquals("disabled", row.getString("state"));

    enabled = true;
    status = new JSONObject(get("alices").getJson()).getJSONObject("status");
    assertEquals("running", status.getString("state"));
    assertFalse(status.isNull("next_run_at"));
  }

  @Test
  public void ownedSummaryIsVisibleWhenSecurityIsOff() {
    // Created by alice while security was on; the plugin is now disabled.
    backend.secured = false;
    backend.caller = null;
    assertEquals(RestStatus.OK, get("alices").getStatus());
  }

  @Test
  public void withoutSecurityAnUnownedSummaryIsVisibleToTheUnsecuredCaller() {
    backend.secured = false;
    backend.caller = null;
    backend.jobs.put(
        "open",
        job("open", ALICE, "t").toBuilder()
            .runAsUser(null)
            .runAsRoles(null)
            .runAsBackendRoles(null)
            .createdBy(null)
            .build());
    assertEquals(RestStatus.OK, get("open").getStatus());
    assertNull(backend.caller);
  }
}
