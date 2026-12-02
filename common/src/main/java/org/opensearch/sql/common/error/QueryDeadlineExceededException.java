/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.error;

/**
 * Raised when a query runs past its deadline, the {@code plugins.ppl.query.timeout} budget. Maps to
 * HTTP 408. Lives here, and not next to the opensearch module's {@code QueryTimeoutException},
 * because the planner can't see {@code OpenSearchException}.
 */
public class QueryDeadlineExceededException extends RuntimeException implements NonFallbackError {

  public QueryDeadlineExceededException(String message) {
    super(message);
  }
}
