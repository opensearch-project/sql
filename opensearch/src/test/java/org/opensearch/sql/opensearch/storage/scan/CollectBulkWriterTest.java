/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchPhaseExecutionException;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.response.error.ErrorMessageFactory;

/** Unit tests for the collect bulk writer (no cluster). */
class CollectBulkWriterTest {

  private static final RelDataType BIGINT =
      OpenSearchTypeFactory.TYPE_FACTORY.createSqlType(SqlTypeName.BIGINT);
  private static final RelDataType VARCHAR =
      OpenSearchTypeFactory.TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR);

  private final List<BulkRequest> seen = new ArrayList<>();

  /** A client whose bulk answers item i with {@code outcome(i)} (null = success). */
  private OpenSearchClient client(Function<Integer, BulkItemResponse.Failure> outcome) {
    OpenSearchClient client = mock(OpenSearchClient.class);
    when(client.bulk(any()))
        .thenAnswer(
            inv -> {
              BulkRequest req = inv.getArgument(0);
              seen.add(req);
              BulkItemResponse[] items = new BulkItemResponse[req.numberOfActions()];
              for (int i = 0; i < items.length; i++) {
                BulkItemResponse.Failure f = outcome.apply(i);
                DocWriteRequest<?> r = req.requests().get(i);
                items[i] =
                    f != null
                        ? new BulkItemResponse(i, r.opType(), f)
                        : new BulkItemResponse(
                            i,
                            r.opType(),
                            new IndexResponse(
                                new ShardId("dest", "_na_", 0), "id" + i, 1, 1, 1, true));
              }
              return new BulkResponse(items, 1);
            });
    return client;
  }

  /** A failed item; a 429 is a rejected execution, as core reports a full write queue. */
  private static BulkItemResponse.Failure failure(RestStatus status, String reason) {
    RuntimeException cause =
        status == RestStatus.TOO_MANY_REQUESTS
            ? new OpenSearchRejectedExecutionException(reason)
            : new RuntimeException(reason);
    return new BulkItemResponse.Failure("dest", "x", cause, status);
  }

  /**
   * A flood-stage block set while the query runs fails each item with 429. It is not a rejection:
   * the write fails at once instead of waiting out the budget.
   */
  @Test
  void itemFloodStageBlockIsNotRetried() {
    List<Long> slept = new ArrayList<>();
    CollectBulkWriter w =
        writer(
                client(
                    i ->
                        new BulkItemResponse.Failure(
                            "dest",
                            "x",
                            new ClusterBlockException(
                                Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)),
                            RestStatus.TOO_MANY_REQUESTS)),
                List.of(),
                100)
            .withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class, w::finish);
    assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
    assertEquals(List.of(), slept);
  }

  /**
   * Large rows are sent in batches capped by size as well as by count, so a 1,000-row batch of big
   * rows cannot exceed the coordinating node's indexing-pressure limit on its own.
   */
  @Test
  void largeRowsAreBatchedBySize() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 1000);
    String big = "x".repeat(1024 * 1024);
    for (int i = 0; i < 12; i++) {
      w.add(new Object[] {big, (long) i});
    }
    assertEquals(new CollectBulkWriter.Result(12, 0), w.finish());
    assertTrue(seen.size() >= 3, "batches: " + seen.size());
    for (BulkRequest req : seen) {
      assertTrue(
          req.estimatedSizeInBytes() <= CollectBulkWriter.MAX_BATCH_BYTES + 2 * big.length(),
          "batch bytes: " + req.estimatedSizeInBytes());
    }
  }

  private CollectBulkWriter writer(OpenSearchClient c, List<String> idFields, int batch) {
    return new CollectBulkWriter(
        c, "dest", List.of("host", "n"), List.of(VARCHAR, BIGINT), idFields, batch);
  }

  /** Regression: every non-429 item failure was swallowed (HTTP 200). */
  @Test
  void anyFailedItemFailsTheQueryWithCountsAndFirstReason() {
    CollectBulkWriter w =
        writer(
            client(
                i -> i == 1 ? failure(RestStatus.BAD_REQUEST, "mapper_parsing_exception x") : null),
            List.of(),
            100);
    w.add(new Object[] {"a", 1L});
    w.add(new Object[] {"b", 2L});
    w.add(new Object[] {"c", 3L});
    OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class, w::finish);
    assertEquals(RestStatus.BAD_REQUEST, e.status());
    assertTrue(e.getMessage().contains("rows_failed=1"), e.getMessage());
    assertTrue(e.getMessage().contains("mapper_parsing_exception x"), e.getMessage());
    assertTrue(e.getMessage().contains("rows_written=2"), e.getMessage());
  }

  /**
   * Regression: a null id after earlier batches were written failed the query without saying how
   * much had been written.
   */
  @Test
  void nullIdInALaterBatchReportsRowsWritten() {
    CollectBulkWriter w = writer(client(i -> null), List.of("host"), 2);
    for (int i = 0; i < 4; i++) {
      w.add(new Object[] {"h" + i, 1L});
    }
    OpenSearchStatusException e =
        assertThrows(OpenSearchStatusException.class, () -> w.add(new Object[] {null, 1L}));
    assertEquals(RestStatus.BAD_REQUEST, e.status());
    assertTrue(e.getMessage().contains("rows_written=4"), e.getMessage());
    assertTrue(e.getMessage().contains("all null"), e.getMessage());
    // An unsupported input fails the query; it is not a rejected row, so no rows_failed.
    assertTrue(e.getMessage().startsWith("collect does not support rows whose id"), e.getMessage());
    assertFalse(e.getMessage().contains("rows_failed"), e.getMessage());
  }

  /** Regression: a user with no write grant on dest got HTTP 200 and 0 rows. */
  @Test
  void securityItemFailureSurfacesAs403() {
    CollectBulkWriter w =
        writer(client(i -> failure(RestStatus.FORBIDDEN, "no permissions")), List.of(), 100);
    w.add(new Object[] {"a", 1L});
    OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class, w::finish);
    assertEquals(RestStatus.FORBIDDEN, e.status());
  }

  @Test
  void failureInAnEarlierBatchStopsTheWrite() {
    CollectBulkWriter w =
        writer(client(i -> failure(RestStatus.BAD_REQUEST, "boom")), List.of(), 2);
    w.add(new Object[] {"a", 1L});
    assertThrows(OpenSearchStatusException.class, () -> w.add(new Object[] {"b", 2L}));
    assertEquals(1, seen.size());
  }

  /** A 429 on the first bulk is retried alone; only the rejected item is resent. */
  @Test
  void rejectedItemsAreRetriedAndThenSucceed() {
    CollectBulkWriter w =
        writer(
            client(
                i ->
                    seen.size() == 1 && i == 0
                        ? failure(RestStatus.TOO_MANY_REQUESTS, "busy")
                        : null),
            List.of(),
            100);
    w.add(new Object[] {"a", 1L});
    w.add(new Object[] {"b", 2L});
    assertEquals(2, w.finish().rowsWritten());
    assertEquals(List.of(2, 1), seen.stream().map(BulkRequest::numberOfActions).toList());
  }

  @Test
  void successReturnsCountsAndSkipsAllNullRows() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 100);
    w.add(new Object[] {"a", 1L});
    w.add(new Object[] {null, null});
    w.add(new Object[] {"b", null});
    CollectBulkWriter.Result r = w.finish();
    assertEquals(2, r.rowsWritten());
    assertEquals(0, r.rowsFailed());
  }

  @Test
  void batchesAtBatchSize() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 2);
    for (int i = 0; i < 5; i++) {
      w.add(new Object[] {"a", (long) i});
    }
    assertEquals(5, w.finish().rowsWritten());
    assertEquals(List.of(2, 2, 1), seen.stream().map(BulkRequest::numberOfActions).toList());
  }

  /** Regression: random _id made every re-run or retry append duplicates. */
  @Test
  void idOptionUsesDeterministicIdAndIndexOpType() {
    CollectBulkWriter w = writer(client(i -> null), List.of("host"), 100);
    w.add(new Object[] {"a", 1L});
    w.add(new Object[] {"a", 2L});
    w.finish();
    IndexRequest r0 = (IndexRequest) seen.get(0).requests().get(0);
    IndexRequest r1 = (IndexRequest) seen.get(0).requests().get(1);
    assertNotNull(r0.id());
    assertEquals(CollectDocs.documentId(List.of("a")), r0.id());
    assertEquals(r0.id(), r1.id());
    assertEquals(DocWriteRequest.OpType.INDEX, r0.opType());
  }

  @Test
  void withoutIdOptionIdsAreAutoGenerated() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 100);
    w.add(new Object[] {"a", 1L});
    w.finish();
    assertNull(((IndexRequest) seen.get(0).requests().get(0)).id());
  }

  /** Regression: rows whose id fields are all null collapsed into one _id. */
  @Test
  void rowWithAllNullIdFieldsFailsLoudly() {
    CollectBulkWriter w = writer(client(i -> null), List.of("host"), 100);
    OpenSearchStatusException e =
        assertThrows(OpenSearchStatusException.class, () -> w.add(new Object[] {null, 1L}));
    assertEquals(RestStatus.BAD_REQUEST, e.status());
    assertTrue(e.getMessage().contains("host"), e.getMessage());
  }

  /** A null in only some id fields is a legitimate key part and still hashes distinctly. */
  @Test
  void partiallyNullIdIsAccepted() {
    CollectBulkWriter w = writer(client(i -> null), List.of("host", "n"), 100);
    w.add(new Object[] {"a", null});
    assertEquals(1, w.finish().rowsWritten());
  }

  /** Regression: unbounded sleeping on the worker (about 13 s per batch). */
  @Test
  void retryBackoffTotalIsBounded() {
    List<Long> slept = new ArrayList<>();
    CollectBulkWriter w =
        writer(client(i -> failure(RestStatus.TOO_MANY_REQUESTS, "busy")), List.of(), 100)
            .withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    OpenSearchStatusException e = assertThrows(OpenSearchStatusException.class, w::finish);
    assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
    assertTrue(slept.size() > 0);
    assertTrue(
        slept.stream().mapToLong(Long::longValue).sum() <= CollectBulkWriter.MAX_BACKOFF_MILLIS,
        slept.toString());
  }

  /** A whole-request rejection is retried by the writer, from the same budget as rejected items. */
  @Test
  void wholeRequestRejectionIsRetriedThenSucceeds() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient c = mock(OpenSearchClient.class);
    BulkResponse ok = new BulkResponse(new BulkItemResponse[0], 1);
    when(c.bulk(any()))
        .thenThrow(new OpenSearchRejectedExecutionException("rejected"))
        .thenThrow(
            new OpenSearchStatusException(
                "OpenSearch exception [type=rejected_execution_exception, reason=busy]",
                RestStatus.TOO_MANY_REQUESTS))
        .thenReturn(ok);
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    w.finish();
    assertEquals(2, slept.size());
  }

  /** Regression: item and whole-request retries nested, about 44 s of sleep per batch. */
  @Test
  void itemAndWholeRequestRetriesShareOneBudget() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient items = client(i -> failure(RestStatus.TOO_MANY_REQUESTS, "busy"));
    OpenSearchClient c = mock(OpenSearchClient.class);
    int[] calls = {0};
    when(c.bulk(any()))
        .thenAnswer(
            inv -> {
              if (calls[0]++ % 2 == 1) {
                throw new OpenSearchRejectedExecutionException("rejected");
              }
              return items.bulk(inv.getArgument(0));
            });
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    RuntimeException e = assertThrows(RuntimeException.class, w::finish);
    assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
    assertTrue(
        slept.stream().mapToLong(Long::longValue).sum() <= CollectBulkWriter.MAX_BACKOFF_MILLIS,
        slept.toString());
  }

  /** A missing index fails the whole request; it surfaces unchanged, after no sleep. */
  @Test
  void wholeRequestMissingIndexIsNotRetried() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any())).thenThrow(new IndexNotFoundException("dest"));
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    assertThrows(IndexNotFoundException.class, w::finish);
    assertEquals(List.of(), slept);
  }

  /** A write block (403) on the whole request is not retried. */
  @Test
  void wholeRequestWriteBlockIsNotRetried() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenThrow(new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK)));
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    ClusterBlockException e = assertThrows(ClusterBlockException.class, w::finish);
    assertEquals(RestStatus.FORBIDDEN, e.status());
    assertEquals(List.of(), slept);
  }

  /**
   * A flood-stage block ({@code read_only_allow_delete}, 429) is not a rejection: like core's
   * BulkProcessor, the writer retries only rejected executions, so the block fails at once.
   */
  @Test
  void wholeRequestFloodStageBlockIsNotRetried() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenThrow(
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)));
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    ClusterBlockException e = assertThrows(ClusterBlockException.class, w::finish);
    assertEquals(RestStatus.TOO_MANY_REQUESTS, e.status());
    assertEquals(List.of(), slept);
  }

  /** The same block through the REST client: a 429 status exception that is not a rejection. */
  @Test
  void wholeRequestRestFloodStageBlockIsNotRetried() {
    List<Long> slept = new ArrayList<>();
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenThrow(
            new OpenSearchStatusException(
                "OpenSearch exception [type=cluster_block_exception, reason=index [dest] blocked"
                    + " by: [TOO_MANY_REQUESTS/12/disk usage exceeded flood-stage watermark,"
                    + " index has read-only-allow-delete block];]",
                RestStatus.TOO_MANY_REQUESTS));
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(slept::add);
    w.add(new Object[] {"a", 1L});
    assertThrows(OpenSearchStatusException.class, w::finish);
    assertEquals(List.of(), slept);
  }

  /**
   * A client that handles requests as core's TransportBulkAction does: it refuses a request whose
   * auto-id timestamp is already set, then stamps an id on each id-less request. Call {@code n}
   * answers as {@code modes.get(n)}: {@code "item"} answers every item 429, {@code "whole"} rejects
   * the whole request; calls past the list succeed.
   */
  private OpenSearchClient coreLikeClient(List<String> modes) {
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenAnswer(
            inv -> {
              BulkRequest req = inv.getArgument(0);
              seen.add(req);
              for (DocWriteRequest<?> r : req.requests()) {
                IndexRequest ir = (IndexRequest) r;
                if (ir.getAutoGeneratedTimestamp() != IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP) {
                  throw new IllegalArgumentException(
                      "autoGeneratedTimestamp should not be set externally");
                }
                ir.process(Version.CURRENT, null, "dest");
              }
              String mode = seen.size() <= modes.size() ? modes.get(seen.size() - 1) : "ok";
              if (mode.equals("whole")) {
                throw new OpenSearchRejectedExecutionException("rejected");
              }
              BulkItemResponse[] items = new BulkItemResponse[req.numberOfActions()];
              for (int i = 0; i < items.length; i++) {
                items[i] =
                    mode.equals("item")
                        ? new BulkItemResponse(
                            i,
                            DocWriteRequest.OpType.INDEX,
                            new BulkItemResponse.Failure(
                                "dest",
                                req.requests().get(i).id(),
                                new OpenSearchRejectedExecutionException("busy"),
                                RestStatus.TOO_MANY_REQUESTS))
                        : new BulkItemResponse(
                            i,
                            DocWriteRequest.OpType.INDEX,
                            new IndexResponse(
                                new ShardId("dest", "_na_", 0), "id" + i, 1, 1, 1, true));
              }
              return new BulkResponse(items, 1);
            });
    return c;
  }

  /** A cancelled query fails with the cancellation, and says how many rows were written. */
  @Test
  void cancelReportsRowsWritten() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 1000);
    java.util.Iterator<Object[]> rows =
        java.util.stream.IntStream.range(0, 2500)
            .mapToObj(i -> new Object[] {"h" + i, (long) i})
            .iterator();
    org.apache.calcite.linq4j.Enumerator<Object[]> cancelled =
        new org.apache.calcite.linq4j.Enumerator<>() {
          Object[] current;

          @Override
          public Object[] current() {
            return current;
          }

          @Override
          public boolean moveNext() {
            if (!rows.hasNext()) {
              throw new RuntimeException(
                  new org.opensearch.core.tasks.TaskCancelledException("The task is cancelled."));
            }
            current = rows.next();
            return true;
          }

          @Override
          public void reset() {}

          @Override
          public void close() {}
        };
    org.opensearch.core.tasks.TaskCancelledException e =
        assertThrows(
            org.opensearch.core.tasks.TaskCancelledException.class,
            () -> EnumerableCollectSink.writeRows(cancelled, w));
    assertTrue(e.getMessage().contains("rows_written=2000"), e.getMessage());
    assertEquals(RestStatus.INTERNAL_SERVER_ERROR, e.status());
    assertEquals(2, seen.size());
  }

  /** Without id=, a 429 item is resent as a fresh request, which core accepts. */
  @Test
  void rejectedAutoIdItemIsResentAsCoreAccepts() {
    CollectBulkWriter w =
        writer(coreLikeClient(List.of("item")), List.of(), 100).withSleeper(ms -> {});
    w.add(new Object[] {"a", 1L});
    w.add(new Object[] {"b", 2L});
    assertEquals(2, w.finish().rowsWritten());
    assertEquals(List.of(2, 2), seen.stream().map(BulkRequest::numberOfActions).toList());
    assertEquals(
        java.util.Map.of("host", "b", "n", 2),
        ((IndexRequest) seen.get(1).requests().get(1)).sourceAsMap());
  }

  /**
   * Without id=, the resent copy of a 429 item carries the id its first send got, so it routes to
   * the same shard and converges; op type CREATE keeps a resend from writing the row twice.
   */
  @Test
  void rejectedAutoIdItemIsResentWithItsFirstIdAsCreate() {
    CollectBulkWriter w =
        writer(coreLikeClient(List.of("item", "item")), List.of(), 100).withSleeper(ms -> {});
    w.add(new Object[] {"a", 1L});
    w.finish();
    IndexRequest first = (IndexRequest) seen.get(0).requests().get(0);
    IndexRequest second = (IndexRequest) seen.get(1).requests().get(0);
    IndexRequest third = (IndexRequest) seen.get(2).requests().get(0);
    assertNotNull(first.id());
    assertEquals(first.id(), second.id());
    assertEquals(first.id(), third.id());
    assertEquals(DocWriteRequest.OpType.CREATE, second.opType());
    assertEquals(DocWriteRequest.OpType.CREATE, third.opType());
  }

  /** Over the REST client the sent request has no id; the item response carries the one used. */
  @Test
  void rejectedAutoIdItemTakesItsIdFromTheItemResponse() {
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenAnswer(
            inv -> {
              BulkRequest req = inv.getArgument(0);
              seen.add(req);
              BulkItemResponse item =
                  seen.size() == 1
                      ? new BulkItemResponse(
                          0,
                          DocWriteRequest.OpType.INDEX,
                          new BulkItemResponse.Failure(
                              "dest",
                              "auto1",
                              new OpenSearchRejectedExecutionException("busy"),
                              RestStatus.TOO_MANY_REQUESTS))
                      : new BulkItemResponse(
                          0,
                          DocWriteRequest.OpType.CREATE,
                          new IndexResponse(
                              new ShardId("dest", "_na_", 0), "auto1", 1, 1, 1, true));
              return new BulkResponse(new BulkItemResponse[] {item}, 1);
            });
    CollectBulkWriter w = writer(c, List.of(), 100).withSleeper(ms -> {});
    w.add(new Object[] {"a", 1L});
    assertEquals(1, w.finish().rowsWritten());
    IndexRequest resent = (IndexRequest) seen.get(1).requests().get(0);
    assertEquals("auto1", resent.id());
    assertEquals(DocWriteRequest.OpType.CREATE, resent.opType());
  }

  /** A resent id-less row that already exists (409) was written by an earlier send: count once. */
  @Test
  void resentAutoIdConflictCountsAsWritten() {
    int[] calls = {0};
    CollectBulkWriter w =
        writer(
                client(
                    i ->
                        calls[0]++ == 0
                            ? failure(RestStatus.TOO_MANY_REQUESTS, "busy")
                            : failure(RestStatus.CONFLICT, "version conflict, document exists")),
                List.of(),
                100)
            .withSleeper(ms -> {});
    w.add(new Object[] {"a", 1L});
    assertEquals(1, w.finish().rowsWritten());
  }

  /** A 409 on a first send is a real failure (only a resend of an id-less row may conflict). */
  @Test
  void conflictOnAFirstSendFails() {
    CollectBulkWriter w =
        writer(client(i -> failure(RestStatus.CONFLICT, "conflict")), List.of(), 100);
    w.add(new Object[] {"a", 1L});
    assertThrows(OpenSearchStatusException.class, w::finish);
  }

  /** With id=, the resent item keeps its id and op type. */
  @Test
  void rejectedItemWithIdIsResentWithTheSameId() {
    CollectBulkWriter w =
        writer(coreLikeClient(List.of("item")), List.of("host"), 100).withSleeper(ms -> {});
    w.add(new Object[] {"a", 1L});
    w.finish();
    IndexRequest first = (IndexRequest) seen.get(0).requests().get(0);
    IndexRequest resent = (IndexRequest) seen.get(1).requests().get(0);
    assertNotNull(first.id());
    assertEquals(first.id(), resent.id());
    assertEquals(DocWriteRequest.OpType.INDEX, resent.opType());
  }

  /** With SCALAR row format the row is the single value. */
  @Test
  void scalarRowFormatTreatsObjectArrayAsTheColumnValue() {
    RelDataType row =
        OpenSearchTypeFactory.TYPE_FACTORY.builder().add("a", VARCHAR).add("b", BIGINT).build();
    List<IndexRequest> sent = new ArrayList<>();
    OpenSearchClient c = client(i -> null);
    CollectBulkWriter w =
        new CollectBulkWriter(c, "dest", List.of("r"), List.of(row), List.of(), 100, true);
    w.add(new Object[] {"x", 2L});
    w.finish();
    assertEquals(
        java.util.Map.of("r", java.util.Map.of("a", "x", "b", 2)),
        ((IndexRequest) seen.get(0).requests().get(0)).sourceAsMap());
  }

  /** An input that yields {@code n} rows, then throws {@code failure}. */
  private static org.apache.calcite.linq4j.Enumerator<Object[]> failingAfter(
      int n, RuntimeException failure) {
    return new org.apache.calcite.linq4j.Enumerator<>() {
      int i = 0;

      @Override
      public Object[] current() {
        return new Object[] {"h" + i, (long) i};
      }

      @Override
      public boolean moveNext() {
        if (i >= n) {
          if (failure == null) {
            return false;
          }
          throw failure;
        }
        i++;
        return true;
      }

      @Override
      public void reset() {}

      @Override
      public void close() {}
    };
  }

  /** A memory-limit trip mid-write keeps its type (so its status) and says how many rows landed. */
  @Test
  void memoryLimitTripMidWriteReportsRowsWritten() {
    CollectBulkWriter w = writer(client(i -> null), List.of(), 1000);
    org.opensearch.sql.exception.NonFallbackCalciteException e =
        assertThrows(
            org.opensearch.sql.exception.NonFallbackCalciteException.class,
            () ->
                EnumerableCollectSink.writeRows(
                    failingAfter(
                        2500,
                        new org.opensearch.sql.exception.NonFallbackCalciteException(
                            "Insufficient resources to continue processing query")),
                    w));
    assertTrue(e.getMessage().contains("rows_written=2000"), e.getMessage());
    assertTrue(e.getMessage().startsWith("Insufficient resources"), e.getMessage());
  }

  /** A whole-request failure after earlier batches keeps its status and reports the rows. */
  @Test
  void wholeRequestFailureAfterEarlierBatchesReportsRowsWritten() {
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenAnswer(
            inv -> {
              BulkRequest r = inv.getArgument(0);
              BulkItemResponse[] items = new BulkItemResponse[r.numberOfActions()];
              for (int i = 0; i < items.length; i++) {
                items[i] =
                    new BulkItemResponse(
                        i,
                        DocWriteRequest.OpType.INDEX,
                        new IndexResponse(new ShardId("dest", "_na_", 0), "id" + i, 1, 1, 1, true));
              }
              return new BulkResponse(items, 1);
            })
        .thenThrow(new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK)));
    CollectBulkWriter w = writer(c, List.of(), 1000);
    ClusterBlockException e =
        assertThrows(
            ClusterBlockException.class,
            () -> EnumerableCollectSink.writeRows(failingAfter(5000, null), w));
    assertEquals(RestStatus.FORBIDDEN, e.status());
    String body = ErrorMessageFactory.createErrorMessage(e, 500).toString();
    assertTrue(body.contains("\"type\": \"ClusterBlockException\""), body);
    assertTrue(body.contains("rows_written=1000; those rows stay in the destination"), body);
  }

  /** A whole-request failure before the first batch is written comes back unchanged. */
  @Test
  void wholeRequestFailureBeforeAnyBatchHasNoCount() {
    OpenSearchClient c = mock(OpenSearchClient.class);
    ClusterBlockException block =
        new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK));
    when(c.bulk(any())).thenThrow(block);
    CollectBulkWriter w = writer(c, List.of(), 1000);
    ClusterBlockException e =
        assertThrows(
            ClusterBlockException.class,
            () -> EnumerableCollectSink.writeRows(failingAfter(10, null), w));
    assertSame(block, e);
    String body = ErrorMessageFactory.createErrorMessage(e, 500).toString();
    assertFalse(body.contains("rows_written"), body);
  }

  /** A whole-request rejection after the budget, past earlier batches: same type, count added. */
  @Test
  void wholeRequestRejectionAfterEarlierBatchesKeepsItsType() {
    OpenSearchClient ok = client(i -> null);
    OpenSearchClient c = mock(OpenSearchClient.class);
    int[] calls = {0};
    when(c.bulk(any()))
        .thenAnswer(
            inv -> {
              if (calls[0]++ == 0) {
                return ok.bulk(inv.getArgument(0));
              }
              throw new OpenSearchRejectedExecutionException("rejected");
            });
    CollectBulkWriter w = writer(c, List.of(), 1000).withSleeper(ms -> {});
    OpenSearchRejectedExecutionException e =
        assertThrows(
            OpenSearchRejectedExecutionException.class,
            () -> EnumerableCollectSink.writeRows(failingAfter(5000, null), w));
    assertTrue(
        e.getMessage().startsWith("rejected; collect stopped after rows_written=1000"),
        e.getMessage());
  }

  /**
   * A source search failing after some batches were written: executionFailure returns the failed
   * search, and its rendered reason still gives the count.
   */
  @Test
  void sourceSearchFailureMidWriteKeepsRowsWritten() {
    SearchPhaseExecutionException spee =
        new SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new ShardSearchFailure[] {
              new ShardSearchFailure(new IllegalArgumentException("boom on page 3"))
            });
    RuntimeException fetch =
        new org.opensearch.sql.exception.NonFallbackCalciteException(
            "Failed to fetch data from the index",
            new java.util.concurrent.ExecutionException(spee));
    CollectBulkWriter w = writer(client(i -> null), List.of(), 1000);
    assertThrows(
        RuntimeException.class,
        () -> EnumerableCollectSink.writeRows(failingAfter(2500, fetch), w));
    // executionFailure surfaces the failed search itself; the count rides on it.
    assertEquals(List.of("2000"), spee.getMetadata(EnumerableCollectSink.ROWS_WRITTEN_METADATA));
    String body = ErrorMessageFactory.createErrorMessage(spee, 500).toString();
    assertTrue(body.contains("rows_written=2000"), body);
  }

  /** A cancel during the final flush reports the rows too. */
  @Test
  void cancelDuringTheFinalFlushReportsRowsWritten() {
    OpenSearchClient c = mock(OpenSearchClient.class);
    when(c.bulk(any()))
        .thenThrow(
            new RuntimeException(
                new org.opensearch.core.tasks.TaskCancelledException("The task is cancelled.")));
    CollectBulkWriter w = writer(c, List.of(), 1000);
    org.opensearch.core.tasks.TaskCancelledException e =
        assertThrows(
            org.opensearch.core.tasks.TaskCancelledException.class,
            () -> EnumerableCollectSink.writeRows(failingAfter(10, null), w));
    // Nothing was written, so no count (and no "those rows stay").
    assertEquals("The task is cancelled.", e.getMessage());
  }
}
