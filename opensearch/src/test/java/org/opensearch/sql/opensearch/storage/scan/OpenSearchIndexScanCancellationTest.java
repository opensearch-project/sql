/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.tasks.CancellableTask;

/** The V2 scan of a PPL query reads no further rows once the query's task is cancelled. */
class OpenSearchIndexScanCancellationTest {

  private final CancellableTask task =
      new CancellableTask(1, "transport", "action", "", TaskId.EMPTY_TASK_ID, Map.of()) {
        @Override
        public boolean shouldCancelChildrenOnCancellation() {
          return true;
        }
      };

  @AfterEach
  void clearTask() {
    OpenSearchQueryManager.clearCancellableTask();
  }

  private static OpenSearchIndexScan scan() {
    OpenSearchClient client = mock(OpenSearchClient.class);
    OpenSearchResponse empty = mock(OpenSearchResponse.class);
    when(empty.isEmpty()).thenReturn(true);
    when(client.search(any())).thenReturn(empty);
    return new OpenSearchIndexScan(client, mock(OpenSearchRequest.class));
  }

  @Test
  void stopsOnceTheQueryTaskIsCancelled() {
    OpenSearchQueryManager.setCancellableTask(task);
    try (OpenSearchIndexScan scan = scan()) {
      scan.open();
      assertFalse(scan.hasNext());
      task.cancel("by user request");
      assertThrows(TaskCancelledException.class, scan::hasNext);
    }
  }

  @Test
  void aScanWithoutTaskRunsAsBefore() {
    try (OpenSearchIndexScan scan = scan()) {
      scan.open();
      task.cancel("by user request");
      assertFalse(scan.hasNext());
    }
  }
}
