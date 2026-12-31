/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.util.Collections;
import java.util.Iterator;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.jetbrains.annotations.TestOnly;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.BytesStreamInput;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.exception.NoCursorException;
import org.opensearch.sql.executor.pagination.PlanSerializer;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.request.OpenSearchQueryRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.sql.opensearch.storage.OpenSearchStorageEngine;
import org.opensearch.sql.planner.SerializablePlan;
import org.opensearch.sql.storage.TableScanOperator;
import org.opensearch.tasks.CancellableTask;

/** OpenSearch index scan operator. */
@EqualsAndHashCode(onlyExplicitlyIncluded = true, callSuper = false)
@ToString(onlyExplicitlyIncluded = true)
public class OpenSearchIndexScan extends TableScanOperator implements SerializablePlan {

  /** OpenSearch client. */
  private OpenSearchClient client;

  /** Search request. */
  @EqualsAndHashCode.Include @ToString.Include private OpenSearchRequest request;

  /** Largest number of rows allowed in the response. */
  @EqualsAndHashCode.Include @ToString.Include private int maxResponseSize;

  /** Number of rows returned. */
  private Integer queryCount;

  /**
   * Whether the cursor (including PIT) has been serialized for a subsequent page request. When
   * true, {@link #close()} must preserve the PIT because a future request will resume from it.
   */
  private boolean cursorSerialized = false;

  /** Search response for current batch. */
  private Iterator<ExprValue> iterator;

  /** The task of the PPL query this scan reads for, or null (SQL); see {@link #hasNext}. */
  private CancellableTask cancellableTask;

  /** Creates index scan based on a provided OpenSearchRequestBuilder. */
  public OpenSearchIndexScan(
      OpenSearchClient client, int maxResponseSize, OpenSearchRequest request) {
    this.maxResponseSize = maxResponseSize;
    this.client = client;
    this.request = request;
  }

  @TestOnly
  public OpenSearchIndexScan(OpenSearchClient client, OpenSearchRequest request) {
    this(client, Integer.MAX_VALUE, request);
  }

  @Override
  public void open() {
    super.open();
    iterator = Collections.emptyIterator();
    queryCount = 0;
    cancellableTask = OpenSearchQueryManager.getCancellableTask();
    fetchNextBatch();
  }

  @Override
  public boolean hasNext() {
    // Check for thread interruption to support query timeout
    if (Thread.currentThread().isInterrupted()) {
      throw new OpenSearchTimeoutException(new InterruptedException("Query execution interrupted"));
    }

    // A cancelled query reads no further rows, as OpenSearchIndexEnumerator does.
    if (cancellableTask != null && cancellableTask.isCancelled()) {
      throw new TaskCancelledException("The task is cancelled.");
    }

    // For pagination and limit, we need to limit the return rows count to pageSize or limit size
    if (queryCount >= maxResponseSize) {
      return false;
    }

    if (!iterator.hasNext()) {
      fetchNextBatch();
    }
    return iterator.hasNext();
  }

  @Override
  public ExprValue next() {
    // Check for thread interruption to support query timeout
    if (Thread.currentThread().isInterrupted()) {
      throw new OpenSearchTimeoutException(new InterruptedException("Query execution interrupted"));
    }

    queryCount++;
    return iterator.next();
  }

  private void fetchNextBatch() {
    OpenSearchResponse response = client.search(request);
    if (!response.isEmpty()) {
      iterator = response.iterator();
    }
  }

  @Override
  public void close() {
    super.close();

    if (request.hasAnotherBatch() && cursorSerialized) {
      // PIT has been serialized into a cursor for the next page request.
      // Only clean up in-memory state; the PIT must survive for the next request.
      client.cleanup(request);
    } else {
      // No more pages, or query failed/aborted before cursor was serialized.
      // Force delete the PIT to prevent leaking.
      client.forceCleanup(request);
    }
  }

  /**
   * Force cleanup of server-side resources (PIT) regardless of pagination state. Used by {@link
   * org.opensearch.sql.planner.physical.CursorCloseOperator} when the client explicitly closes a
   * cursor mid-pagination.
   */
  @Override
  public void forceClose() {
    super.close();
    client.forceCleanup(request);
  }

  @Override
  public String explain() {
    return request.toString();
  }

  /**
   * No-args constructor.
   *
   * @deprecated Exists only to satisfy Java serialization API.
   */
  @Deprecated(since = "introduction")
  public OpenSearchIndexScan() {}

  @Override
  public void readExternal(ObjectInput in) throws IOException {
    int reqSize = in.readInt();
    byte[] requestStream = new byte[reqSize];
    int read = 0;
    do {
      int currentRead = in.read(requestStream, read, reqSize - read);
      if (currentRead == -1) {
        throw new IOException();
      }
      read += currentRead;
    } while (read < reqSize);

    var engine =
        (OpenSearchStorageEngine)
            ((PlanSerializer.CursorDeserializationStream) in).resolveObject("engine");

    client = engine.getClient();
    try (BytesStreamInput bsi = new BytesStreamInput(requestStream)) {
      request = new OpenSearchQueryRequest(bsi, engine);
    }
    maxResponseSize = in.readInt();
  }

  @Override
  public void writeExternal(ObjectOutput out) throws IOException {
    if (!request.hasAnotherBatch()) {
      throw new NoCursorException();
    }
    // request is not directly Serializable so..
    // 1. Serialize request to an opensearch byte stream.
    BytesStreamOutput reqOut = new BytesStreamOutput();
    request.writeTo(reqOut);
    reqOut.flush();

    // 2. Extract byte[] from the opensearch byte stream
    var reqAsBytes = reqOut.bytes().toBytesRef().bytes;

    // 3. Write out the byte[] to object output stream.
    out.writeInt(reqOut.size());
    out.write(reqAsBytes, 0, reqOut.size());

    out.writeInt(maxResponseSize);

    // Mark that the PIT has been serialized into a cursor, so close() preserves it.
    cursorSerialized = true;
  }
}
