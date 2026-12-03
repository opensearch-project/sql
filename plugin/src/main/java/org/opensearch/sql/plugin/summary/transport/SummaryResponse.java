/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.io.IOException;
import lombok.Getter;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.rest.RestStatus;

/** A summaries API response: the HTTP status and the JSON body. */
@Getter
public class SummaryResponse extends ActionResponse {
  private final RestStatus status;
  private final String json;

  public SummaryResponse(RestStatus status, String json) {
    this.status = status;
    this.json = json;
  }

  public SummaryResponse(StreamInput in) throws IOException {
    super(in);
    this.status = RestStatus.fromCode(in.readVInt());
    this.json = in.readString();
  }

  @Override
  public void writeTo(StreamOutput out) throws IOException {
    out.writeVInt(status.getStatus());
    out.writeString(json);
  }
}
