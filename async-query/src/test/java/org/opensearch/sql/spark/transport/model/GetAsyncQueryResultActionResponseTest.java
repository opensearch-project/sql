/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.spark.transport.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.opensearch.Version;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;

/**
 * A GET is forwarded to the node that owns the job, so this response crosses nodes and must stay
 * readable by a node from before the partial flag during a rolling upgrade.
 */
public class GetAsyncQueryResultActionResponseTest {

  @Test
  public void partialFlagSurvivesARoundTripOnTheCurrentVersion() throws IOException {
    GetAsyncQueryResultActionResponse read =
        roundTrip(new GetAsyncQueryResultActionResponse("{}", true), Version.CURRENT);
    assertEquals("{}", read.getResult());
    assertTrue(read.isPartial());
  }

  @Test
  public void flagIsNotSentToANodeFromBeforeIt() throws IOException {
    try (BytesStreamOutput out = new BytesStreamOutput()) {
      out.setVersion(Version.V_3_10_0);
      new GetAsyncQueryResultActionResponse("{}", true).writeTo(out);
      try (StreamInput in = out.bytes().streamInput()) {
        in.setVersion(Version.V_3_10_0);
        assertEquals("{}", in.readString());
        // The older node reads every byte it was sent.
        assertEquals(0, in.available());
      }
    }
  }

  @Test
  public void responseFromANodeFromBeforeTheFlagReadsAsComplete() throws IOException {
    GetAsyncQueryResultActionResponse read =
        roundTrip(new GetAsyncQueryResultActionResponse("{}", true), Version.V_3_10_0);
    assertEquals("{}", read.getResult());
    assertFalse(read.isPartial());
  }

  private static GetAsyncQueryResultActionResponse roundTrip(
      GetAsyncQueryResultActionResponse response, Version version) throws IOException {
    try (BytesStreamOutput out = new BytesStreamOutput()) {
      out.setVersion(version);
      response.writeTo(out);
      try (StreamInput in = out.bytes().streamInput()) {
        in.setVersion(version);
        return new GetAsyncQueryResultActionResponse(in);
      }
    }
  }
}
