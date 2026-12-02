/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.transport.client.Client;

public class SummaryStateStoreTest {
  private Client client;
  private SummaryStateStore store;

  @Before
  public void setUp() {
    client = mock(Client.class);
    store = new SummaryStateStore.OpenSearch(client);
  }

  private static SummaryState full() {
    return SummaryState.builder()
        .id("s")
        .state(SummaryState.RUNNING)
        .checkpoint(Instant.ofEpochMilli(1_700_000_300_000L))
        .consecutiveFailures(2)
        .emptyWindowsStreak(7)
        .skippedTicks(3)
        .lastSkippedAt(Instant.ofEpochMilli(1_700_000_100_000L))
        .currentRunStartedAt(Instant.ofEpochMilli(1_700_000_200_000L))
        .lastRun(
            SummaryState.LastRun.builder()
                .startedAt(Instant.ofEpochMilli(1_700_000_000_000L))
                .finishedAt(Instant.ofEpochMilli(1_700_000_001_000L))
                .windowsCompleted(4)
                .rowsWritten(42)
                .tookMs(1000)
                .build())
        .lastError(
            SummaryState.LastError.builder()
                .at(Instant.ofEpochMilli(1_700_000_002_000L))
                .windowStart(Instant.ofEpochMilli(1_700_000_000_000L))
                .type("window_failed")
                .reason("boom")
                .build())
        .build();
  }

  private static String json(SummaryState s) throws IOException {
    XContentBuilder b = JsonXContent.contentBuilder();
    s.toXContent(b, ToXContent.EMPTY_PARAMS);
    return b.toString();
  }

  @Test
  public void stateRoundTripsAndSkipsUnknownFields() throws IOException {
    String first = json(full());
    String withExtra = first.substring(0, first.length() - 1) + ",\"future\":{\"a\":[1]}}";
    try (var p =
        JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS, withExtra)) {
      SummaryState parsed = SummaryState.parse(p, "s", 5, 2);
      assertEquals(first, json(parsed));
      assertEquals(5, parsed.getSeqNo());
      assertEquals(2, parsed.getPrimaryTerm());
    }
  }

  /** M1: a null field is an absent field, as the job parser treats it. */
  @Test
  public void nullFieldsParseAsAbsent() throws IOException {
    String doc =
        "{\"state\":\"running\",\"checkpoint\":null,\"last_skipped_at\":null,"
            + "\"current_run_started_at\":null,\"last_run\":null,\"last_error\":null,"
            + "\"consecutive_failures\":2,\"skipped_ticks\":null}";
    try (var p =
        JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS, doc)) {
      SummaryState parsed = SummaryState.parse(p, "s", 5, 2);
      org.junit.Assert.assertNull(parsed.getCheckpoint());
      org.junit.Assert.assertNull(parsed.getLastRun());
      org.junit.Assert.assertNull(parsed.getLastError());
      assertEquals(2, parsed.getConsecutiveFailures());
      assertEquals(0, parsed.getSkippedTicks());
    }
    String nested =
        "{\"last_error\":{\"type\":null,\"window_start\":null,\"reason\":\"r\"},"
            + "\"last_run\":{\"started_at\":null,\"rows_written\":3}}";
    try (var p =
        JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS, nested)) {
      SummaryState parsed = SummaryState.parse(p, "s", 5, 2);
      org.junit.Assert.assertNull(parsed.getLastError().getType());
      assertEquals("r", parsed.getLastError().getReason());
      assertEquals(3, parsed.getLastRun().getRowsWritten());
    }
  }

  private IndexResponse indexResponse(long seqNo, long term) {
    return new IndexResponse(new ShardId("i", "u", 0), "s", seqNo, term, 1, true);
  }

  @Test
  public void compareAndSetSendsTheSeqNoAndTermOfTheRead() {
    doAnswer(
            i -> {
              i.<ActionListener<IndexResponse>>getArgument(1).onResponse(indexResponse(8, 2));
              return null;
            })
        .when(client)
        .index(any(IndexRequest.class), any());
    AtomicReference<Optional<SummaryState>> out = new AtomicReference<>();

    store.compareAndSet(
        full().toBuilder().seqNo(7).primaryTerm(2).build(),
        ActionListener.wrap(
            out::set,
            e -> {
              throw new AssertionError(e);
            }));

    ArgumentCaptor<IndexRequest> req = ArgumentCaptor.forClass(IndexRequest.class);
    verify(client).index(req.capture(), any());
    assertEquals(SummaryJobExtension.STATE_INDEX, req.getValue().index());
    assertEquals("s", req.getValue().id());
    assertEquals(7, req.getValue().ifSeqNo());
    assertEquals(2, req.getValue().ifPrimaryTerm());
    assertEquals(8, out.get().orElseThrow().getSeqNo());
  }

  @Test
  public void compareAndSetConflictIsLostNotAnException() {
    doAnswer(
            i -> {
              i.<ActionListener<IndexResponse>>getArgument(1)
                  .onFailure(
                      new VersionConflictEngineException(
                          new ShardId("i", "u", 0), "s", "current version [9] is different"));
              return null;
            })
        .when(client)
        .index(any(IndexRequest.class), any());
    AtomicReference<Optional<SummaryState>> out = new AtomicReference<>();
    AtomicReference<Exception> failure = new AtomicReference<>();

    store.compareAndSet(
        full().toBuilder().seqNo(7).primaryTerm(2).build(),
        ActionListener.wrap(out::set, failure::set));

    assertNull(failure.get());
    assertFalse(out.get().isPresent());
  }

  @Test
  public void otherFailuresStillFail() {
    RuntimeException boom = new RuntimeException("boom");
    doAnswer(
            i -> {
              i.<ActionListener<IndexResponse>>getArgument(1).onFailure(boom);
              return null;
            })
        .when(client)
        .index(any(IndexRequest.class), any());
    AtomicReference<Exception> failure = new AtomicReference<>();

    store.compareAndSet(full(), ActionListener.wrap(r -> {}, failure::set));

    assertEquals(boom, failure.get());
  }

  @Test
  public void createIsOpTypeCreateAndConflictMeansAlreadyThere() {
    doAnswer(
            i -> {
              i.<ActionListener<IndexResponse>>getArgument(1)
                  .onFailure(
                      new VersionConflictEngineException(
                          new ShardId("i", "u", 0), "s", "document already exists"));
              return null;
            })
        .when(client)
        .index(any(IndexRequest.class), any());
    AtomicReference<Optional<SummaryState>> out = new AtomicReference<>();

    store.create(
        SummaryState.builder().id("s").build(),
        ActionListener.wrap(
            out::set,
            e -> {
              throw new AssertionError(e);
            }));

    ArgumentCaptor<IndexRequest> req = ArgumentCaptor.forClass(IndexRequest.class);
    verify(client).index(req.capture(), any());
    assertEquals(org.opensearch.action.DocWriteRequest.OpType.CREATE, req.getValue().opType());
    assertFalse(out.get().isPresent());
  }

  @Test
  public void getParsesTheDocAndReturnsEmptyWhenMissing() throws IOException {
    GetResponse present = mock(GetResponse.class);
    when(present.isExists()).thenReturn(true);
    when(present.getSeqNo()).thenReturn(4L);
    when(present.getPrimaryTerm()).thenReturn(1L);
    when(present.getSourceAsBytesRef()).thenReturn(new BytesArray(json(full())));
    GetResponse missing = mock(GetResponse.class);
    when(missing.isExists()).thenReturn(false);
    doAnswer(
            i -> {
              GetRequest r = i.getArgument(0);
              i.<ActionListener<GetResponse>>getArgument(1)
                  .onResponse("s".equals(r.id()) ? present : missing);
              return null;
            })
        .when(client)
        .get(any(GetRequest.class), any());
    AtomicReference<Optional<SummaryState>> a = new AtomicReference<>();
    AtomicReference<Optional<SummaryState>> b = new AtomicReference<>();

    store.get("s", ActionListener.wrap(a::set, e -> {}));
    store.get("nope", ActionListener.wrap(b::set, e -> {}));

    assertEquals(4, a.get().orElseThrow().getSeqNo());
    assertEquals(2, a.get().orElseThrow().getConsecutiveFailures());
    assertFalse(b.get().isPresent());
  }

  @Test
  public void disableJobUpdatesOnlyTheEnabledFlag() {
    doAnswer(
            i -> {
              i.<ActionListener<UpdateResponse>>getArgument(1)
                  .onResponse(mock(UpdateResponse.class));
              return null;
            })
        .when(client)
        .update(any(UpdateRequest.class), any());
    AtomicReference<Boolean> done = new AtomicReference<>(false);

    store.disableJob("s", ActionListener.wrap(v -> done.set(true), e -> {}));

    ArgumentCaptor<UpdateRequest> req = ArgumentCaptor.forClass(UpdateRequest.class);
    verify(client).update(req.capture(), any());
    assertEquals(SummaryJobExtension.JOB_INDEX, req.getValue().index());
    assertEquals("s", req.getValue().id());
    assertTrue(req.getValue().doc().source().utf8ToString().contains("\"enabled\":false"));
    assertTrue(done.get());
  }

  @Test
  public void ensureIndicesCreatesBothFromTheBundledFilesAndToleratesExisting() {
    Client deep = mock(Client.class);
    org.opensearch.transport.client.AdminClient admin =
        mock(org.opensearch.transport.client.AdminClient.class);
    org.opensearch.transport.client.IndicesAdminClient indices =
        mock(org.opensearch.transport.client.IndicesAdminClient.class);
    when(deep.admin()).thenReturn(admin);
    when(admin.indices()).thenReturn(indices);
    java.util.List<org.opensearch.action.admin.indices.create.CreateIndexRequest> seen =
        new java.util.ArrayList<>();
    doAnswer(
            i -> {
              seen.add(i.getArgument(0));
              i.<ActionListener<?>>getArgument(1)
                  .onFailure(new org.opensearch.ResourceAlreadyExistsException("exists"));
              return null;
            })
        .when(indices)
        .create(any(org.opensearch.action.admin.indices.create.CreateIndexRequest.class), any());
    AtomicReference<Boolean> done = new AtomicReference<>(false);

    new SummaryStateStore.OpenSearch(deep)
        .ensureIndices(
            ActionListener.wrap(
                v -> done.set(true),
                e -> {
                  throw new AssertionError(e);
                }));

    assertEquals(2, seen.size());
    assertEquals(SummaryJobExtension.JOB_INDEX, seen.get(0).index());
    assertEquals(SummaryJobExtension.STATE_INDEX, seen.get(1).index());
    assertTrue(seen.get(0).mappings().contains("dynamic"));
    assertEquals("1", seen.get(0).settings().get("index.number_of_shards"));
    assertTrue(done.get());
  }

  /** Found by PPLSummariesSecurityIT on 2 nodes: the master's answer arrives wrapped. */
  @Test
  public void ensureIndicesToleratesAnAlreadyExistsWrappedByTheTransport() {
    Client deep = mock(Client.class);
    org.opensearch.transport.client.AdminClient admin =
        mock(org.opensearch.transport.client.AdminClient.class);
    org.opensearch.transport.client.IndicesAdminClient indices =
        mock(org.opensearch.transport.client.IndicesAdminClient.class);
    when(deep.admin()).thenReturn(admin);
    when(admin.indices()).thenReturn(indices);
    doAnswer(
            i -> {
              i.<ActionListener<?>>getArgument(1)
                  .onFailure(
                      new org.opensearch.transport.RemoteTransportException(
                          "[node][127.0.0.1:9300][indices:admin/create]",
                          new org.opensearch.ResourceAlreadyExistsException("exists")));
              return null;
            })
        .when(indices)
        .create(any(org.opensearch.action.admin.indices.create.CreateIndexRequest.class), any());
    AtomicReference<Boolean> done = new AtomicReference<>(false);

    new SummaryStateStore.OpenSearch(deep)
        .ensureIndices(
            ActionListener.wrap(
                v -> done.set(true),
                e -> {
                  throw new AssertionError(e);
                }));

    assertTrue(done.get());
  }
}
