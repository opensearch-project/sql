/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.client.Request;

/**
 * Correctness under failure (summaries design doc 7.2). Faults are injected the way a real cluster
 * produces them: a write block on the target, deletes and rewinds by hand, and an ingest pipeline
 * on the state index that rejects checkpoint writes. No production hook. A separate class from
 * {@link PPLSummariesIT} so each suite stays under the suite timeout.
 */
public class PPLSummariesFaultIT extends PPLSummariesTestCase {

  /**
   * M7a: delete + re-create over a half-written newest window must finish that window. Fails if the
   * re-create resumes after the newest window found in the target.
   */
  @Test
  public void reCreateOverAHalfWrittenWindowFinishesIt() throws Exception {
    Instant start = floorMinute(Instant.now().minus(7, ChronoUnit.MINUTES));
    String raw = seedSmall("sumfi_half", start, 4);
    String id = createOn("it_half", raw, start);
    String target = "it_half_target";
    awaitCheckpointAtLeast(id, start.plus(4, ChronoUnit.MINUTES));
    awaitRunOver(id);
    assertEquals(8, count(target));

    client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
    // the newest window keeps only half of its groups, as after a failed bulk
    Request del = new Request("POST", "/" + target + "/_delete_by_query");
    del.addParameter("refresh", "true");
    del.setJsonEntity(
        "{\"query\":{\"bool\":{\"filter\":[{\"term\":{\"svc\":\"b\"}},"
            + "{\"term\":{\"ts\":\""
            + start.plus(3, ChronoUnit.MINUTES)
            + "\"}}]}}}");
    client().performRequest(del);
    assertEquals(7, count(target));

    Request again = new Request("PUT", "/_plugins/_ppl/_summaries/" + id);
    again.setJsonEntity(body(raw, target, start));
    assertEquals(201, client().performRequest(again).getStatusLine().getStatusCode());
    awaitStatus(id, s -> !s.isNull("last_run"));
    awaitRunOver(id);

    assertEquals("the half-written window was finished", 8, count(target));
    assertTargetEqualsRaw(target, raw, start, start.plus(4, ChronoUnit.MINUTES));
  }

  /**
   * M7b: a checkpoint write that errors (not a lost compare-and-set) shows in the status and keeps
   * the checkpoint; the window is redone once the fault clears. Fails if the error is only logged.
   */
  @Test
  public void aFailedCheckpointWriteIsReportedAndTheWindowIsRedone() throws Exception {
    Instant start = floorMinute(Instant.now().minus(7, ChronoUnit.MINUTES));
    String raw = seedSmall("sumfi_state", start, 4);
    // Create first: it makes the state index if this test runs before any other summary test,
    // and its state doc has no checkpoint yet, so the pipeline below doesn't reject it.
    String id = createOn("it_state", raw, start);
    failStateWrites(true);
    String target = "it_state_target";

    JSONObject failed = awaitStatus(id, s -> !s.isNull("last_error"));
    assertEquals("state_write_failed", failed.getJSONObject("last_error").getString("type"));
    assertTrue(failed.getInt("consecutive_failures") >= 1);
    assertTrue("the checkpoint did not move", failed.isNull("checkpoint"));
    assertEquals("running", failed.getString("state"));
    assertTrue("the window itself was written", count(target) > 0);

    failStateWrites(false);
    JSONObject healed =
        awaitStatus(
            id,
            s ->
                s.isNull("last_error")
                    && !s.isNull("checkpoint")
                    && Instant.parse(s.getString("checkpoint"))
                        .isAfter(start.plus(3, ChronoUnit.MINUTES)));
    assertEquals(0, healed.getInt("consecutive_failures"));
    assertEquals("no duplicates after the redo", 8, count(target));
    assertTargetEqualsRaw(target, raw, start, start.plus(4, ChronoUnit.MINUTES));
  }

  /**
   * Late data: before a retry it is counted and overwrites in place (a new group adds a row, a
   * grown count replaces its row). After the checkpoint has passed it is not counted.
   */
  @Test
  public void lateDataBeforeARetryIsCountedAndAfterTheCheckpointIsNot() throws Exception {
    Instant start = floorMinute(Instant.now().minus(7, ChronoUnit.MINUTES));
    String raw = seedSmall("sumfi_late", start, 4);
    String id = createOn("it_late", raw, start);
    String target = "it_late_target";
    setWriteBlock(target, true);
    awaitStatus(id, s -> !s.isNull("last_error"));

    addRaw(raw, start.plusSeconds(20), "a"); // grows an existing group
    addRaw(raw, start.plusSeconds(30), "c"); // a group the first attempt could not have had
    setWriteBlock(target, false);
    awaitStatus(
        id,
        s ->
            s.isNull("last_error")
                && !s.isNull("checkpoint")
                && Instant.parse(s.getString("checkpoint"))
                    .isAfter(start.plus(3, ChronoUnit.MINUTES)));
    awaitRunOver(id);
    assertEquals("8 original groups + the new one", 9, count(target));
    assertTargetEqualsRaw(target, raw, start, start.plus(4, ChronoUnit.MINUTES));

    // past the checkpoint: another doc in the first window is picked up by no later run
    addRaw(raw, start.plusSeconds(40), "a");
    Instant finished = Instant.parse(status(id).getJSONObject("last_run").getString("finished_at"));
    awaitStatus(
        id,
        s ->
            s.isNull("current_run_started_at")
                && Instant.parse(s.getJSONObject("last_run").getString("finished_at"))
                    .isAfter(finished));
    JSONArray row =
        executeQuery(
                "source="
                    + target
                    + " | where svc = 'a' and ts = '"
                    + ppl(start)
                    + "' | fields total")
            .getJSONArray("datarows");
    assertEquals("the late doc is lost, by design", 2, row.getJSONArray(0).getLong(0));
  }

  /**
   * Known limit (orphan row): a group written by an earlier attempt that the retry no longer
   * produces stays in the target. Pins the behaviour so a change to it is deliberate.
   */
  @Test
  public void aGroupThatDisappearsBetweenAttemptsLeavesAnOrphanRow() throws Exception {
    Instant start = floorMinute(Instant.now().minus(7, ChronoUnit.MINUTES));
    String raw = seedSmall("sumfi_orphan", start, 4);
    String id = createOn("it_orphan", raw, start);
    String target = "it_orphan_target";
    awaitCheckpointAtLeast(id, start.plus(4, ChronoUnit.MINUTES));
    awaitRunOver(id);
    assertEquals(8, count(target));
    client().performRequest(new Request("POST", "/_plugins/_ppl/_summaries/" + id + "/_stop"));

    Request del = new Request("POST", "/" + raw + "/_delete_by_query");
    del.addParameter("refresh", "true");
    del.setJsonEntity(
        "{\"query\":{\"bool\":{\"filter\":[{\"term\":{\"svc\":\"b\"}},"
            + "{\"range\":{\"@timestamp\":{\"gte\":\""
            + start.plus(1, ChronoUnit.MINUTES)
            + "\",\"lt\":\""
            + start.plus(2, ChronoUnit.MINUTES)
            + "\"}}}]}}}");
    client().performRequest(del);
    Request rewind =
        new Request("POST", "/.plugins-ppl-summaries-state/_update/" + id + "?refresh=true");
    rewind.setJsonEntity("{\"doc\": {\"checkpoint\": " + start.toEpochMilli() + "}}");
    client().performRequest(rewind);
    client().performRequest(new Request("POST", "/_plugins/_ppl/_summaries/" + id + "/_start"));
    awaitCheckpointAtLeast(id, start.plus(4, ChronoUnit.MINUTES));
    awaitRunOver(id);

    assertEquals("the row of the vanished group stays", 8, count(target));
  }

  /**
   * Delete during a run: the in-flight window's checkpoint write loses its compare-and-set, and
   * neither the job nor the state doc comes back.
   */
  @Test
  public void deleteDuringARunLeavesNoJobAndNoState() throws Exception {
    Instant start = floorMinute(Instant.now().minus(30, ChronoUnit.MINUTES));
    String id = create("it_del_run", start);
    awaitStatus(id, s -> !s.isNull("current_run_started_at"));

    client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
    Thread.sleep(75_000); // longer than a tick: a surviving job would run again
    assertEquals(404, statusOf(new Request("GET", "/_plugins/_ppl/_summaries/" + id)));
    assertEquals(404, statusOf(new Request("GET", "/.plugins-ppl-summaries-state/_doc/" + id)));
    assertEquals(404, statusOf(new Request("GET", "/.plugins-ppl-summaries/_doc/" + id)));
  }
}
