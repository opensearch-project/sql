/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import org.junit.Test;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;

/**
 * Wire format of {@link TransportPPLQueryResponse}. Alerting and skills read it through their own
 * copy of the class, which may come from another build, so the partial flag must not break either
 * an older reader or an older writer.
 */
public class TransportPPLQueryResponseWireTest {

  @Test
  public void partialFlagSurvivesARoundTrip() throws IOException {
    TransportPPLQueryResponse read = roundTrip(new TransportPPLQueryResponse("{}", "ct", true));
    assertEquals("{}", read.getResult());
    assertEquals("ct", read.getContentType());
    assertTrue(read.isPartial());

    assertFalse(roundTrip(new TransportPPLQueryResponse("{}", "ct")).isPartial());
  }

  @Test
  public void responseFromAWriterWithoutTheFlagReadsAsComplete() throws IOException {
    try (BytesStreamOutput out = new BytesStreamOutput()) {
      out.writeString("{}");
      out.writeString("ct");
      try (StreamInput in = out.bytes().streamInput()) {
        TransportPPLQueryResponse read = new TransportPPLQueryResponse(in);
        assertEquals("{}", read.getResult());
        assertFalse(read.isPartial());
      }
    }
  }

  @Test
  public void readerWithoutTheFlagStillReadsTheFieldsItKnows() throws IOException {
    try (BytesStreamOutput out = new BytesStreamOutput()) {
      new TransportPPLQueryResponse("{}", "ct", true).writeTo(out);
      try (StreamInput in = out.bytes().streamInput()) {
        // An older reader reads only these two, leaving the flag unread.
        assertEquals("{}", in.readString());
        assertEquals("ct", in.readString());
      }
    }
  }

  @Test
  public void fromActionResponseKeepsTheFlag() {
    assertTrue(
        TransportPPLQueryResponse.fromActionResponse(new TransportPPLQueryResponse("{}", true))
            .isPartial());
  }

  private static TransportPPLQueryResponse roundTrip(TransportPPLQueryResponse response)
      throws IOException {
    try (BytesStreamOutput out = new BytesStreamOutput()) {
      response.writeTo(out);
      try (StreamInput in = out.bytes().streamInput()) {
        return new TransportPPLQueryResponse(in);
      }
    }
  }
}
