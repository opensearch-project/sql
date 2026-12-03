/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.io.IOException;
import lombok.Getter;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

/**
 * One request to a summaries action. Which operation it is comes from the action (and so from the
 * action name the security plugin checks), never from the request.
 */
@Getter
public class SummaryRequest extends ActionRequest {
  /** The summary id; null for list. */
  private final String id;

  /** The create body as JSON; null for the other operations. */
  private final String body;

  private final boolean dryRun;

  /** List page size. */
  private final int size;

  public SummaryRequest(String id, String body, boolean dryRun, int size) {
    this.id = id;
    this.body = body;
    this.dryRun = dryRun;
    this.size = size;
  }

  public static SummaryRequest of(String id) {
    return new SummaryRequest(id, null, false, 0);
  }

  public SummaryRequest(StreamInput in) throws IOException {
    super(in);
    this.id = in.readOptionalString();
    this.body = in.readOptionalString();
    this.dryRun = in.readBoolean();
    this.size = in.readVInt();
  }

  @Override
  public void writeTo(StreamOutput out) throws IOException {
    super.writeTo(out);
    out.writeOptionalString(id);
    out.writeOptionalString(body);
    out.writeBoolean(dryRun);
    out.writeVInt(size);
  }

  @Override
  public ActionRequestValidationException validate() {
    return null;
  }
}
