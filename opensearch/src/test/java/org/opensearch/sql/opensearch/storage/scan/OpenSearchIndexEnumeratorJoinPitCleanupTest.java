/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.EnumerableDefaults;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.JoinType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.data.model.ExprValueUtils;
import org.opensearch.sql.monitor.ResourceMonitor;
import org.opensearch.sql.monitor.ResourceStatus;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.request.OpenSearchQueryRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.sql.opensearch.response.ShardStats;

/**
 * Calcite's merge-join enumerator calls {@code moveNext()} from its constructor. When that first
 * search fails, the join enumerator is never returned, so nothing closes the scans that already
 * opened a PIT.
 */
class OpenSearchIndexEnumeratorJoinPitCleanupTest {

  private OpenSearchClient client;
  private ResourceMonitor monitor;
  private OpenSearchRequest leftRequest;
  private OpenSearchRequest rightRequest;

  @BeforeEach
  void setUp() {
    client = mock(OpenSearchClient.class);
    when(client.getNodeClient()).thenReturn(Optional.empty());
    monitor = mock(ResourceMonitor.class);
    when(monitor.getStatus())
        .thenReturn(ResourceStatus.healthy(ResourceStatus.ResourceType.MEMORY));
    leftRequest = mock(OpenSearchQueryRequest.class);
    rightRequest = mock(OpenSearchQueryRequest.class);
  }

  @AfterEach
  void closeLeftoverScopes() {
    OpenSearchIndexEnumerator.closeOpen();
  }

  @Test
  void mergeJoinClosesLeftPitWhenLeftFirstSearchFails() {
    when(client.search(leftRequest, null)).thenThrow(new RuntimeException("left search failed"));

    assertThrows(RuntimeException.class, () -> mergeJoin().enumerator());

    verify(client).forceCleanup(leftRequest);
  }

  @Test
  void mergeJoinClosesBothPitsWhenRightFirstSearchFails() {
    OpenSearchResponse leftResponse = response(1);
    when(client.search(leftRequest, null)).thenReturn(leftResponse);
    when(client.search(rightRequest, null)).thenThrow(new RuntimeException("right search failed"));

    assertThrows(RuntimeException.class, () -> mergeJoin().enumerator());

    verify(client).search(rightRequest, null);
    verify(client).forceCleanup(leftRequest);
    verify(client).forceCleanup(rightRequest);
  }

  @Test
  void errorAboveScanReleasesPitWhenQueryScopeEnds() {
    OpenSearchResponse leftResponse = response(1);
    when(client.search(leftRequest, null)).thenReturn(leftResponse);
    OpenSearchIndexEnumerator.openScope();
    OpenSearchIndexEnumerator scan = newScan(leftRequest);

    scan.moveNext();
    // A where clause above head can overflow after the scan has already returned rows.
    assertThrows(ArithmeticException.class, () -> overflowAboveScan());

    verify(client, never()).forceCleanup(leftRequest);
    OpenSearchIndexEnumerator.closeOpen();
    verify(client).forceCleanup(leftRequest);
  }

  @Test
  void innerScopeDoesNotCloseOuterScan() {
    OpenSearchResponse leftResponse = response(1);
    OpenSearchResponse rightResponse = response(1);
    when(client.search(leftRequest, null)).thenReturn(leftResponse);
    when(client.search(rightRequest, null)).thenReturn(rightResponse);

    OpenSearchIndexEnumerator.openScope();
    OpenSearchIndexEnumerator outer = newScan(leftRequest);
    outer.moveNext();

    OpenSearchIndexEnumerator.openScope();
    OpenSearchIndexEnumerator inner = newScan(rightRequest);
    inner.moveNext();
    OpenSearchIndexEnumerator.closeOpen();

    verify(client).forceCleanup(rightRequest);
    verify(client, never()).forceCleanup(leftRequest);

    outer.moveNext();
    OpenSearchIndexEnumerator.closeOpen();
    verify(client).forceCleanup(leftRequest);
  }

  @Test
  void failedPitDeleteDoesNotStopCleanupOfTheOtherScan() {
    OpenSearchResponse leftResponse = response(1);
    when(client.search(leftRequest, null)).thenReturn(leftResponse);
    when(((OpenSearchQueryRequest) leftRequest).getPitId()).thenReturn("left-pit");
    doThrow(new IllegalStateException("delete failed")).when(client).forceCleanup(leftRequest);
    when(client.search(rightRequest, null)).thenThrow(new RuntimeException("right search failed"));

    assertThrows(RuntimeException.class, () -> mergeJoin().enumerator());

    verify(client).forceCleanup(leftRequest);
    verify(client).forceCleanup(rightRequest);
  }

  @Test
  void currentFailureClosesTheScan() {
    OpenSearchIndexEnumerator scan = newScan(leftRequest);

    assertThrows(RuntimeException.class, scan::current);

    verify(client).forceCleanup(leftRequest);
  }

  @Test
  void resetFailureClosesTheScan() {
    when(client.search(leftRequest, null)).thenThrow(new RuntimeException("reset search failed"));
    OpenSearchIndexEnumerator scan = newScan(leftRequest);

    assertThrows(RuntimeException.class, scan::reset);

    verify(client).forceCleanup(leftRequest);
  }

  private static void overflowAboveScan() {
    throw new ArithmeticException("long overflow");
  }

  private Enumerable<Object> mergeJoin() {
    return EnumerableDefaults.mergeJoin(
        enumerable(leftRequest),
        enumerable(rightRequest),
        row -> 1,
        row -> 1,
        (left, right) -> left,
        JoinType.INNER,
        null);
  }

  private Enumerable<Object> enumerable(OpenSearchRequest request) {
    return new AbstractEnumerable<>() {
      @Override
      public Enumerator<Object> enumerator() {
        return newScan(request);
      }
    };
  }

  private OpenSearchIndexEnumerator newScan(OpenSearchRequest request) {
    return new OpenSearchIndexEnumerator(
        client, List.of("id", "value"), 10, 10, 10, request, monitor, null);
  }

  private static OpenSearchResponse response(int rows) {
    OpenSearchResponse response = mock(OpenSearchResponse.class);
    when(response.getShardStats()).thenReturn(ShardStats.UNKNOWN);
    when(response.getHitsSize()).thenReturn(rows);
    when(response.iterator())
        .thenReturn(
            Collections.nCopies(rows, ExprValueUtils.tupleValue(Map.of("id", 1, "value", "row")))
                .iterator());
    return response;
  }
}
