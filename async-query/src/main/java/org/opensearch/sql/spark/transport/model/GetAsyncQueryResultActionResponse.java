/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.spark.transport.model;

import java.io.IOException;
import lombok.Getter;
import org.opensearch.Version;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

public class GetAsyncQueryResultActionResponse extends ActionResponse {

  /** First version that sends {@link #partial}; a GET is forwarded to the job's owner node. */
  private static final Version PARTIAL_SINCE = Version.V_3_11_0;

  @Getter private final String result;

  /** The result doesn't cover everything the query asked for, so the REST layer answers 206. */
  @Getter private final boolean partial;

  public GetAsyncQueryResultActionResponse(String result) {
    this(result, false);
  }

  public GetAsyncQueryResultActionResponse(String result, boolean partial) {
    this.result = result;
    this.partial = partial;
  }

  public GetAsyncQueryResultActionResponse(StreamInput in) throws IOException {
    super(in);
    result = in.readString();
    partial = in.getVersion().onOrAfter(PARTIAL_SINCE) && in.readBoolean();
  }

  @Override
  public void writeTo(StreamOutput streamOutput) throws IOException {
    streamOutput.writeString(result);
    if (streamOutput.getVersion().onOrAfter(PARTIAL_SINCE)) {
      streamOutput.writeBoolean(partial);
    }
  }
}
