/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.exception.NonFallbackCalciteException;
import org.opensearch.sql.monitor.ResourceMonitor;
import org.opensearch.sql.monitor.ResourceStatus;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.request.OpenSearchQueryRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.sql.opensearch.response.ShardStats;
import org.opensearch.transport.client.node.NodeClient;

class OpenSearchIndexEnumeratorTest {

  private OpenSearchClient client;
  private OpenSearchRequest request;
  private ResourceMonitor monitor;
  private SourceProgress progress;

  @BeforeEach
  void setUp() {
    client = mock(OpenSearchClient.class);
    when(client.getNodeClient()).thenReturn(Optional.empty());
    request = mock(OpenSearchQueryRequest.class);
    monitor = mock(ResourceMonitor.class);
    when(monitor.getStatus())
        .thenReturn(ResourceStatus.healthy(ResourceStatus.ResourceType.MEMORY));
    progress = mock(SourceProgress.class);
  }

  @Test
  void startsProgressWithRowLimitAndCompletesWhenExhausted() {
    OpenSearchResponse response = response(1);
    when(client.search(request, progress)).thenReturn(response);
    OpenSearchIndexEnumerator enumerator = enumerator(5);

    verify(progress).start(5);
    assertTrue(enumerator.moveNext());
    verify(progress, never()).complete();
    assertFalse(enumerator.moveNext());
    verify(progress).complete();
  }

  @Test
  void completesWhenRowLimitIsReached() {
    OpenSearchResponse response = response(3);
    when(client.search(request, progress)).thenReturn(response);
    OpenSearchIndexEnumerator enumerator = enumerator(1);

    assertTrue(enumerator.moveNext());
    assertFalse(enumerator.moveNext());
    verify(progress).complete();
  }

  @Test
  void closeDoesNotComplete() {
    OpenSearchResponse response = response(3);
    when(client.search(request, progress)).thenReturn(response);
    OpenSearchIndexEnumerator enumerator = enumerator(5);

    enumerator.close();
    verify(progress, never()).complete();
  }

  /** The request's PIT is open before the scan checks memory. */
  @Test
  void aScanRefusedForMemoryReleasesItsPit() {
    when(monitor.getStatus())
        .thenReturn(
            ResourceStatus.unhealthy(ResourceStatus.ResourceType.MEMORY, 2, 1, "over the limit"));
    IllegalStateException failedRelease = new IllegalStateException("delete failed");
    doThrow(failedRelease).when(client).forceCleanup(request);

    NonFallbackCalciteException refused =
        assertThrows(NonFallbackCalciteException.class, () -> enumerator(5));

    verify(client).forceCleanup(request);
    assertSame(failedRelease, refused.getSuppressed()[0]);
  }

  @Test
  void aScanTheBackgroundPoolRefusesReleasesItsPit() {
    ExecutorService pool = mock(ExecutorService.class);
    RejectedExecutionException full = new RejectedExecutionException("queue is full");
    doThrow(full).when(pool).execute(any());
    NodeClient node = mock(NodeClient.class, RETURNS_DEEP_STUBS);
    when(node.threadPool().executor(anyString())).thenReturn(pool);
    when(client.getNodeClient()).thenReturn(Optional.of(node));

    assertSame(full, assertThrows(RejectedExecutionException.class, () -> enumerator(5)));
    verify(client).forceCleanup(request);
  }

  private OpenSearchIndexEnumerator enumerator(int maxResponseSize) {
    return new OpenSearchIndexEnumerator(
        client, List.of("f"), maxResponseSize, 10, 10, request, monitor, progress);
  }

  private static OpenSearchResponse response(int rows) {
    OpenSearchResponse response = mock(OpenSearchResponse.class);
    when(response.getShardStats()).thenReturn(ShardStats.UNKNOWN);
    when(response.getHitsSize()).thenReturn(rows);
    when(response.iterator())
        .thenReturn(Collections.nCopies(rows, mock(ExprValue.class)).iterator());
    return response;
  }
}
