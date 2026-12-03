/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import static org.junit.Assert.assertEquals;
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
import org.opensearch.transport.TransportService;

public class TransportListSummariesActionTest {
  static final User ALICE =
      new User("alice", List.of("team-a"), List.of("summary_writer"), Map.of(), null);
  static final User BOB =
      new User("bob", List.of("team-b"), List.of("summary_writer"), Map.of(), null);

  FakeSummaryBackend backend;
  TransportListSummariesAction list;

  @Before
  public void setUp() {
    backend = new FakeSummaryBackend();
    backend.secured = true;
    SummaryService service =
        new SummaryService(
            backend,
            () -> true,
            () -> true,
            () -> TimeValue.timeValueMinutes(5),
            () -> Instant.parse("2026-11-01T01:00:00Z"));
    list =
        new TransportListSummariesAction(
            mock(TransportService.class), new ActionFilters(Set.of()), service, Runnable::run);
  }

  JSONObject list(User caller, int size) {
    backend.caller = caller;
    AtomicReference<SummaryResponse> ok = new AtomicReference<>();
    AtomicReference<Exception> err = new AtomicReference<>();
    list.doExecute(
        null, new SummaryRequest(null, null, false, size), ActionListener.wrap(ok::set, err::set));
    if (err.get() instanceof RuntimeException re) throw re;
    return new JSONObject(ok.get().getJson());
  }

  @Test
  public void listAppliesSizeAfterTheOwnershipFilter() {
    // The other users' summaries sort first, so cutting to `size` before the filter drops bob's.
    for (String id : List.of("a1", "a2", "a3")) {
      backend.jobs.put(id, TransportGetSummaryActionTest.job(id, ALICE, "t-" + id));
    }
    backend.jobs.put("zb1", TransportGetSummaryActionTest.job("zb1", BOB, "t-zb1"));
    backend.jobs.put("zb2", TransportGetSummaryActionTest.job("zb2", BOB, "t-zb2"));

    JSONObject json = list(BOB, 1);

    assertEquals(1, json.getJSONArray("summaries").length());
    assertEquals("zb1", json.getJSONArray("summaries").getJSONObject(0).getString("id"));
    assertEquals(2, list(BOB, 10).getInt("total"));
  }

  @Test
  public void totalIsTheVisibleCountNotThePageSize() {
    backend.jobs.put("a1", TransportGetSummaryActionTest.job("a1", ALICE, "t-a1"));
    backend.jobs.put("zb1", TransportGetSummaryActionTest.job("zb1", BOB, "t-zb1"));
    backend.jobs.put("zb2", TransportGetSummaryActionTest.job("zb2", BOB, "t-zb2"));

    JSONObject bob = list(BOB, 1);
    assertEquals(1, bob.getJSONArray("summaries").length());
    assertEquals(2, bob.getInt("total"));

    User admin = new User("boss", List.of(), List.of("all_access"), Map.of(), null);
    JSONObject all = list(admin, 2);
    assertEquals(2, all.getJSONArray("summaries").length());
    assertEquals(3, all.getInt("total"));
  }
}
