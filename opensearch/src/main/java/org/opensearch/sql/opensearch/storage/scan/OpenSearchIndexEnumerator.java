/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.calcite.linq4j.Enumerator;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.data.model.ExprValueUtils;
import org.opensearch.sql.exception.NonFallbackCalciteException;
import org.opensearch.sql.expression.HighlightExpression;
import org.opensearch.sql.monitor.ResourceMonitor;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.request.OpenSearchQueryRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.tasks.CancellableTask;

/**
 * Supports a simple iteration over a collection for OpenSearch index
 *
 * <p>Analogous to LINQ's System.Collections.Enumerator. Unlike LINQ, if the underlying collection
 * has been modified it is only optional that an implementation of the Enumerator interface detects
 * it and throws a {@link java.util.ConcurrentModificationException}.
 */
public class OpenSearchIndexEnumerator implements Enumerator<Object> {

  /** OpenSearch client. */
  private final OpenSearchClient client;

  private final BackgroundSearchScanner bgScanner;

  private final List<String> fields;

  /** Search request. */
  @EqualsAndHashCode.Include @ToString.Include private OpenSearchRequest request;

  /** Largest number of rows allowed in the response. */
  @EqualsAndHashCode.Include @ToString.Include private final int maxResponseSize;

  /** How many moveNext() calls to perform resource check once. */
  private static final long NUMBER_OF_NEXT_CALL_TO_CHECK = 1000;

  /** ResourceMonitor. */
  private final ResourceMonitor monitor;

  /** Number of rows returned. */
  private Integer queryCount = 0;

  /** Search response for current batch. */
  private Iterator<ExprValue> iterator;

  private ExprValue current = null;

  private CancellableTask cancellableTask;

  @Nullable private final SourceProgress progress;

  public OpenSearchIndexEnumerator(
      OpenSearchClient client,
      List<String> fields,
      int maxResponseSize,
      int maxResultWindow,
      int queryBucketSize,
      OpenSearchRequest request,
      ResourceMonitor monitor,
      @Nullable SourceProgress progress) {
    org.opensearch.sql.monitor.ResourceStatus status = monitor.getStatus();
    if (!status.isHealthy()) {
      throw new NonFallbackCalciteException(
          String.format(
              "Insufficient resources to start query: %s. "
                  + "To increase the limit, adjust the 'plugins.query.memory_limit' setting "
                  + "(default: 85%%).",
              status.getFormattedDescription()));
    }

    this.fields = fields;
    this.request = request;
    this.maxResponseSize = maxResponseSize;
    this.monitor = monitor;
    this.client = client;
    this.progress = progress;
    if (progress != null) {
      progress.start(maxResponseSize);
      progress.rootRows(
          (totalHits, aggregations) ->
              request.reducedResponse(totalHits, aggregations).map(this::cells).orElse(List.of()));
    }
    this.bgScanner =
        new BackgroundSearchScanner(client, maxResultWindow, queryBucketSize, progress);
    this.bgScanner.startScanning(request);
    this.cancellableTask = OpenSearchQueryManager.getCancellableTask();
    OpenSearchIndexEnumerators.register(this);
  }

  /** The cells {@link #current()} would return for each row of a response, up to the limit. */
  private List<Object[]> cells(OpenSearchResponse response) {
    List<Object[]> rows = new ArrayList<>();
    Iterator<ExprValue> values = response.iterator();
    while (values.hasNext() && rows.size() < maxResponseSize) {
      rows.add(cellsOf(values.next()));
    }
    return rows;
  }

  private Iterator<ExprValue> fetchNextBatch() {
    BackgroundSearchScanner.SearchBatchResult result = bgScanner.fetchNextBatch(request);
    return result.iterator();
  }

  @Override
  public Object current() {
    try {
      /* In Calcite enumerable operators, row of single column will be optimized to a scalar value.
       * See {@link PhysTypeImpl}
       */
      if (fields.size() == 1) {
        return resolveForCalcite(current, fields.getFirst());
      }
      return cellsOf(current);
    } catch (RuntimeException | Error e) {
      closeOpen();
      throw e;
    }
  }

  private Object[] cellsOf(ExprValue value) {
    return fields.stream().map(field -> resolveForCalcite(value, field)).toArray();
  }

  private Object resolveForCalcite(ExprValue value, String rawPath) {
    if (HighlightExpression.HIGHLIGHT_FIELD.equals(rawPath)) {
      ExprValue hl = ExprValueUtils.getTupleValue(value).get(HighlightExpression.HIGHLIGHT_FIELD);
      return (hl != null && !hl.isMissing() && !hl.isNull()) ? hl : null;
    }
    return ExprValueUtils.resolveRefPaths(value, List.of(rawPath.split("\\."))).valueForCalcite();
  }

  @Override
  public boolean moveNext() {
    try {
      return advance();
    } catch (RuntimeException | Error e) {
      // close() is the only place that deletes the PIT. If this call throws, Calcite may never
      // receive an enumerator it can close, so close every scan this query opened.
      closeOpen();
      throw e;
    }
  }

  private boolean advance() {
    if (queryCount >= maxResponseSize) {
      markComplete();
      return false;
    }

    if (cancellableTask != null && cancellableTask.isCancelled()) {
      throw new TaskCancelledException("The task is cancelled.");
    }

    boolean shouldCheck = (queryCount % NUMBER_OF_NEXT_CALL_TO_CHECK == 0);
    if (shouldCheck) {
      org.opensearch.sql.monitor.ResourceStatus status = this.monitor.getStatus();
      if (!status.isHealthy()) {
        throw new NonFallbackCalciteException(
            String.format(
                "Insufficient resources to continue processing query: %s. "
                    + "Rows processed: %d. "
                    + "To increase the limit, adjust the 'plugins.query.memory_limit' setting "
                    + "(default: 85%%).",
                status.getFormattedDescription(), queryCount));
      }
    }

    if (iterator == null || (!iterator.hasNext() && !this.bgScanner.isScanDone())) {
      iterator = fetchNextBatch();
    }
    if (iterator.hasNext()) {
      current = iterator.next();
      queryCount++;
      return true;
    } else {
      markComplete();
      return false;
    }
  }

  private void markComplete() {
    if (progress != null) {
      progress.complete();
    }
  }

  @Override
  public void reset() {
    try {
      if (progress != null) {
        progress.start(maxResponseSize);
      }
      bgScanner.reset(request);
      iterator = bgScanner.fetchNextBatch(request).iterator();
      queryCount = 0;
    } catch (RuntimeException | Error e) {
      closeOpen();
      throw e;
    }
  }

  /** Starts a nested cleanup scope for one query execution on this thread. */
  public static void openScope() {
    OpenSearchIndexEnumerators.enter();
  }

  /**
   * Closes every index enumerator still open in the current query scope. Used when a query fails
   * before Calcite can close the scans it opened.
   */
  public static void closeOpen() {
    OpenSearchIndexEnumerators.closeCurrent();
  }

  /** PIT id of this scan, or {@code null} when the request has none or is already closed. */
  @Nullable
  String pitId() {
    if (request instanceof OpenSearchQueryRequest queryRequest) {
      return queryRequest.getPitId();
    }
    return null;
  }

  @Override
  public void close() {
    // Not marked complete: failing and fallback queries close their scans too.
    iterator = Collections.emptyIterator();
    queryCount = 0;
    try {
      if (bgScanner != null) {
        bgScanner.close();
      }
      if (request != null) {
        client.forceCleanup(request);
        request = null;
      }
    } finally {
      OpenSearchIndexEnumerators.unregister(this);
    }
  }
}
