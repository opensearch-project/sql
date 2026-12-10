/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import lombok.Getter;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.InputStreamStreamInput;
import org.opensearch.core.common.io.stream.OutputStreamStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;

public class TransportPPLQueryResponse extends ActionResponse {
  private static final String DEFAULT_CONTENT_TYPE = "application/json; charset=UTF-8";

  @Getter private final String result;
  @Getter private final String contentType;

  /** The rows don't cover everything the query asked for, so the REST layer answers 206. */
  @Getter private final boolean partial;

  public TransportPPLQueryResponse(String result) {
    this(result, DEFAULT_CONTENT_TYPE, false);
  }

  public TransportPPLQueryResponse(String result, String contentType) {
    this(result, contentType, false);
  }

  public TransportPPLQueryResponse(String result, boolean partial) {
    this(result, DEFAULT_CONTENT_TYPE, partial);
  }

  public TransportPPLQueryResponse(String result, String contentType, boolean partial) {
    this.result = result;
    this.contentType = contentType;
    this.partial = partial;
  }

  public TransportPPLQueryResponse(StreamInput in) throws IOException {
    super(in);
    result = in.readString();
    contentType = in.readString();
    // Alerting and skills read this response through their own copy of the class (the thin jar),
    // which may be from another build. The flag is written last and read only when present, so a
    // reader from before it skips it and a newer reader of an older writer sees false.
    partial = in.available() > 0 && in.readBoolean();
  }

  @Override
  public void writeTo(StreamOutput out) throws IOException {
    out.writeString(result);
    out.writeString(contentType);
    out.writeBoolean(partial);
  }

  public static TransportPPLQueryResponse fromActionResponse(ActionResponse actionResponse) {
    if (actionResponse instanceof TransportPPLQueryResponse) {
      return (TransportPPLQueryResponse) actionResponse;
    }

    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputStreamStreamOutput osso = new OutputStreamStreamOutput(baos)) {
      actionResponse.writeTo(osso);
      try (StreamInput input =
          new InputStreamStreamInput(new ByteArrayInputStream(baos.toByteArray()))) {
        return new TransportPPLQueryResponse(input);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(
          "failed to parse ActionResponse into TransportPPLQueryResponse", e);
    }
  }
}
