/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongConsumer;
import org.apache.calcite.rel.type.RelDataType;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BackoffPolicy;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.sql.opensearch.client.OpenSearchClient;

/**
 * Batches rows into bulk index requests for {@code collect}. Rejected items (429) are retried with
 * backoff; any other failed item fails the whole query with the counts and the first reason.
 */
final class CollectBulkWriter {

  /** Outcome of a successful write; {@code rowsFailed} is 0 because any failure throws. */
  record Result(long rowsWritten, long rowsFailed) {}

  /**
   * Upper bound on the total time one batch sleeps between retries of rejections (429 items or a
   * rejected whole request, one shared budget); past it the rejection fails the query. shortcut:
   * the sleep still blocks the SQL worker thread, which the synchronous bulk call blocks anyway;
   * the bound keeps the stall short.
   */
  static final long MAX_BACKOFF_MILLIS = 5000;

  /**
   * A batch is sent once it reaches this estimated size, even below its row count, as core's {@code
   * BulkProcessor} does by default. Without it, 1,000 large rows could exceed the coordinating
   * node's indexing-pressure limit (10% of heap) and be rejected on every retry.
   */
  static final long MAX_BATCH_BYTES = 5L * 1024 * 1024;

  private final OpenSearchClient client;
  private final String index;
  private final List<String> names;
  private final List<RelDataType> types;
  private final List<String> idFields;
  private final List<Integer> idPositions;
  private final int batchSize;

  /** SCALAR row format (row is the value), non-scalar (row is Object[]), or null to guess. */
  private final Boolean scalarRow;

  private Map<String, RelDataType> memberTypes = Map.of();
  private Set<String> flattenedColumns = Set.of();
  private LongConsumer sleeper = CollectBulkWriter::sleep;
  private BulkRequest bulk = new BulkRequest();
  private long written = 0;

  /** Ids of id-less rows the current batch resent as CREATE with the id of their first send. */
  private final Set<String> resentAutoIds = new HashSet<>();

  /** Guesses the row shape from the row object; prefer the constructor taking the row format. */
  CollectBulkWriter(
      OpenSearchClient client,
      String index,
      List<String> names,
      List<RelDataType> types,
      List<String> idFields,
      int batchSize) {
    this(client, index, names, types, idFields, batchSize, null);
  }

  /**
   * @param scalarRow whether the input's {@code PhysType} format is {@code JavaRowFormat.SCALAR}
   */
  CollectBulkWriter(
      OpenSearchClient client,
      String index,
      List<String> names,
      List<RelDataType> types,
      List<String> idFields,
      int batchSize,
      Boolean scalarRow) {
    this.client = client;
    this.index = index;
    this.names = names;
    this.types = types;
    this.batchSize = batchSize;
    this.scalarRow = scalarRow;
    this.idFields = List.copyOf(idFields);
    this.idPositions = new ArrayList<>();
    for (String f : idFields) {
      int pos = names.indexOf(f);
      if (pos < 0) {
        throw new IllegalArgumentException("collect id field [" + f + "] is not in the input");
      }
      idPositions.add(pos);
    }
  }

  /** Types of struct members by dotted path, for columns whose struct value carries no types. */
  CollectBulkWriter withMemberTypes(Map<String, RelDataType> memberTypes) {
    this.memberTypes = memberTypes;
    return this;
  }

  /** Dotted columns that copy a member of another column, and so are not written. */
  CollectBulkWriter withFlattenedColumns(Set<String> flattenedColumns) {
    this.flattenedColumns = flattenedColumns;
    return this;
  }

  CollectBulkWriter withSleeper(LongConsumer sleeper) {
    this.sleeper = sleeper;
    return this;
  }

  /** Adds a row; all-null rows are skipped. May flush a full batch (and so may throw). */
  void add(Object row) {
    Object[] values =
        scalarRow != null
            ? CollectDocs.rowValues(row, scalarRow)
            : (row instanceof Object[] arr) ? arr : new Object[] {row};
    Map<String, Object> doc =
        CollectDocs.toDocument(names, types, values, memberTypes, flattenedColumns);
    if (doc == null) {
      return;
    }
    IndexRequest req = new IndexRequest(index).source(doc);
    if (!idPositions.isEmpty()) {
      List<Object> idValues = new ArrayList<>();
      for (int p : idPositions) {
        idValues.add(CollectDocs.toJson(values[p], types.get(p)));
      }
      if (idValues.stream().allMatch(Objects::isNull)) {
        // All rows with a null key would share one _id and silently overwrite each other. Earlier
        // batches are already written, so the error says how many rows landed.
        // An unsupported input, not a row the destination rejected: no rows_failed count.
        throw new OpenSearchStatusException(
            "collect does not support rows whose id field(s) "
                + idFields
                + " are all null: such a row has no identity. Filter these rows out (where"
                + " isnotnull(...)) or give them a value (fillnull) before collect. The query"
                + " stopped after rows_written="
                + written
                + "; those rows stay in the destination.",
            RestStatus.BAD_REQUEST);
      }
      req.id(CollectDocs.documentId(idValues)).opType(DocWriteRequest.OpType.INDEX);
    }
    bulk.add(req);
    if (bulk.numberOfActions() >= batchSize || bulk.estimatedSizeInBytes() >= MAX_BATCH_BYTES) {
      flush();
    }
  }

  /** Rows written so far, by the batches already sent. */
  long rowsWritten() {
    return written;
  }

  Result finish() {
    if (bulk.numberOfActions() > 0) {
      flush();
    }
    return new Result(written, 0);
  }

  private void flush() {
    BulkRequest request = bulk;
    bulk = new BulkRequest();
    int total = request.numberOfActions();
    BulkRequest pending = request;
    java.util.Iterator<Long> backoff = boundedBackoff().iterator();
    long okInBatch = 0;
    resentAutoIds.clear();
    while (true) {
      BulkResponse response;
      try {
        response = client.bulk(pending);
      } catch (RuntimeException e) {
        // A whole-request rejection (indexing pressure, full write queue) happens before any item
        // runs, so resending its requests cannot duplicate rows. It shares the batch's budget.
        if (isRejection(e) && backoff.hasNext()) {
          sleeper.accept(backoff.next());
          BulkRequest again = new BulkRequest();
          pending.requests().forEach(r -> again.add(resendable((IndexRequest) r, null)));
          pending = again;
          continue;
        }
        // Items an earlier retry round wrote count too.
        written += okInBatch;
        throw e;
      }
      BulkRequest retry = new BulkRequest();
      BulkItemResponse firstFailure = null;
      long failed = 0;
      long retried = 0;
      for (BulkItemResponse item : response.getItems()) {
        IndexRequest sent = (IndexRequest) pending.requests().get(item.getItemId());
        if (!item.isFailed()) {
          okInBatch++;
        } else if (item.getFailure().getStatus() == RestStatus.CONFLICT
            && resentAutoIds.contains(sent.id())) {
          // A resent id-less row (op type CREATE) that exists: an earlier send wrote it.
          okInBatch++;
        } else if (item.getFailure().getStatus() == RestStatus.TOO_MANY_REQUESTS
            && isRejectionCause(item.getFailure().getCause())
            && backoff.hasNext()) {
          retry.add(resendable(sent, item.getId()));
          retried++;
        } else {
          failed++;
          if (firstFailure == null) {
            firstFailure = item;
          }
        }
      }
      if (failed > 0) {
        written += okInBatch;
        BulkItemResponse.Failure f = firstFailure.getFailure();
        throw new OpenSearchStatusException(
            String.format(
                "collect failed: rows_written=%d rows_failed=%d (of %d in the failing bulk write"
                    + " to [%s]). First failure: [%s] %s",
                written, failed + retried, total, index, f.getStatus(), f.getMessage()),
            f.getStatus());
      }
      if (retried == 0) {
        written += okInBatch;
        return;
      }
      sleeper.accept(backoff.next());
      pending = retry;
    }
  }

  /**
   * A fresh copy of a sent request. Core's bulk action stamps an auto-generated id and timestamp on
   * each id-less request it receives, and refuses a request that already carries them, so a
   * rejected request cannot be sent again as is. With {@code id=} the copy keeps the computed id.
   * Without it, the copy takes the id the first send got ({@code assignedId} from the item
   * response, else the one core stamped on the request) with op type CREATE: the same id routes to
   * the same shard, so retries converge, and CREATE keeps a resend from writing the row twice. A
   * request that never got an id (a whole request rejected before core reached it) was not written
   * and is resent as a fresh id-less request.
   */
  private IndexRequest resendable(IndexRequest sent, String assignedId) {
    IndexRequest copy = new IndexRequest(index).source(sent.source(), sent.getContentType());
    if (!idPositions.isEmpty()) {
      copy.id(sent.id()).opType(DocWriteRequest.OpType.INDEX);
      return copy;
    }
    String id = assignedId != null ? assignedId : sent.id();
    if (id != null) {
      copy.id(id).opType(DocWriteRequest.OpType.CREATE);
      resentAutoIds.add(id);
    }
    return copy;
  }

  /**
   * Whether a whole-request failure is a rejected execution (full write queue, indexing pressure),
   * the only failure retried, as in core's BulkProcessor. A 429 block ({@code
   * read_only_allow_delete}) is not one: waiting out the budget would not lift it. Over the REST
   * client a rejection arrives as a 429 status exception naming its type.
   */
  private static boolean isRejection(RuntimeException e) {
    if (ExceptionsHelper.unwrap(e, OpenSearchRejectedExecutionException.class) != null) {
      return true;
    }
    return e instanceof OpenSearchStatusException
        && ((OpenSearchStatusException) e).status() == RestStatus.TOO_MANY_REQUESTS
        && e.getMessage() != null
        && e.getMessage().contains("rejected_execution_exception");
  }

  /**
   * Whether a 429 item failed because it was rejected (full write queue, shard indexing pressure),
   * not because of a {@code read_only_allow_delete} block. Over the REST client the cause is a
   * parsed exception naming its type in the message.
   */
  private static boolean isRejectionCause(Exception cause) {
    if (cause == null) {
      return false;
    }
    if (ExceptionsHelper.unwrap(cause, OpenSearchRejectedExecutionException.class) != null) {
      return true;
    }
    String message = cause.getMessage();
    return message != null && message.contains("rejected_execution_exception");
  }

  /**
   * The default exponential delays, cut off so their sum stays within {@link #MAX_BACKOFF_MILLIS}.
   */
  private static List<Long> boundedBackoff() {
    List<Long> delays = new ArrayList<>();
    long total = 0;
    for (TimeValue t : BackoffPolicy.exponentialBackoff()) {
      if (total + t.millis() > MAX_BACKOFF_MILLIS) {
        break;
      }
      total += t.millis();
      delays.add(t.millis());
    }
    return delays;
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new OpenSearchStatusException(
          "collect interrupted while retrying rejected writes", RestStatus.SERVICE_UNAVAILABLE);
    }
  }
}
