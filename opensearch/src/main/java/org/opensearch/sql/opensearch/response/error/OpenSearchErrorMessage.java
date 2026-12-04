/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.response.error;

import java.util.List;
import java.util.Locale;
import org.opensearch.OpenSearchException;
import org.opensearch.action.search.SearchPhaseExecutionException;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.sql.opensearch.storage.scan.EnumerableCollectSink;

/** OpenSearch Error Message. */
public class OpenSearchErrorMessage extends ErrorMessage {

  OpenSearchErrorMessage(OpenSearchException exception, int defaultStatus) {
    super(exception, exception.status() != null ? exception.status().getStatus() : defaultStatus);
  }

  @Override
  protected String fetchReason() {
    String reason = "Error occurred in OpenSearch engine: " + exception.getMessage();
    // A collect that failed after writing some rows: the count, which the type's own message
    // cannot carry.
    List<String> written =
        ((OpenSearchException) exception).getMetadata(EnumerableCollectSink.ROWS_WRITTEN_METADATA);
    if (written != null && !written.isEmpty()) {
      reason = EnumerableCollectSink.withRowsWritten(reason, written.get(0));
    }
    return reason;
  }

  /**
   * Currently Sql-Jdbc plugin only supports string type as reason and details in the error
   * messages.
   */
  @Override
  protected String fetchDetails() {
    StringBuilder details = new StringBuilder();
    if (exception instanceof SearchPhaseExecutionException) {
      details.append(
          fetchSearchPhaseExecutionExceptionDetails((SearchPhaseExecutionException) exception));
    } else {
      details.append(((OpenSearchException) exception).getDetailedMessage());
    }
    details.append(
        "\nFor more details, please send request for Json format to see the raw response from "
            + "OpenSearch engine.");
    return details.toString();
  }

  /**
   * Could not deliver the exactly same error messages due to the limit of JDBC types. Currently our
   * cases occurred only SearchPhaseExecutionException instances among all types of OpenSearch
   * exceptions according to the survey, see all types:
   * OpenSearchException.OpenSearchExceptionHandle. Either add methods of fetching details for
   * different types, or re-make a consistent message by not giving detailed messages/root causes
   * but only a suggestion message.
   */
  private String fetchSearchPhaseExecutionExceptionDetails(
      SearchPhaseExecutionException exception) {
    StringBuilder details = new StringBuilder();
    ShardSearchFailure[] shardFailures = exception.shardFailures();
    for (ShardSearchFailure failure : shardFailures) {
      details.append(
          String.format(
              Locale.ROOT, "Shard[%d]: %s\n", failure.shardId(), failure.getCause().toString()));
    }
    return details.toString();
  }
}
