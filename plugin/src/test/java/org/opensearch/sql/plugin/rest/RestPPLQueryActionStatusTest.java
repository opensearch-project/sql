/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.rest;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.RestResponse;
import org.opensearch.sql.plugin.transport.TransportPPLQueryResponse;
import org.opensearch.tasks.Task;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.transport.client.node.NodeClient;

/** The HTTP status {@link RestPPLQueryAction} answers a query with. */
public class RestPPLQueryActionStatusTest {

  @Test
  public void partialResultIsAnsweredWith206() throws Exception {
    assertEquals(RestStatus.PARTIAL_CONTENT, statusFor(new TransportPPLQueryResponse("{}", true)));
  }

  @Test
  public void completeResultIsAnsweredWith200() throws Exception {
    assertEquals(RestStatus.OK, statusFor(new TransportPPLQueryResponse("{}")));
  }

  @Test
  public void partialResultKeepsTheBodyAndContentType() throws Exception {
    String body = "{\"status\":200,\"warnings\":[{\"type\":\"PARTIAL_RESULT\"}]}";
    RestResponse response = responseFor(new TransportPPLQueryResponse(body, true));
    assertEquals(body, response.content().utf8ToString());
    assertEquals("application/json; charset=UTF-8", response.contentType());
  }

  private static RestStatus statusFor(TransportPPLQueryResponse transportResponse)
      throws Exception {
    return responseFor(transportResponse).status();
  }

  @SuppressWarnings("unchecked")
  private static RestResponse responseFor(TransportPPLQueryResponse transportResponse)
      throws Exception {
    NodeClient client = mock(NodeClient.class);
    // RestCancellableNodeClient tags the task with the local node's id.
    when(client.getLocalNodeId()).thenReturn("node");
    when(client.executeLocally(any(), any(), any(ActionListener.class)))
        .thenAnswer(
            invocation -> {
              invocation
                  .<ActionListener<TransportPPLQueryResponse>>getArgument(2)
                  .onResponse(transportResponse);
              return mock(Task.class);
            });

    RestRequest request =
        new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY)
            .withMethod(RestRequest.Method.POST)
            .withPath(RestPPLQueryAction.QUERY_API_ENDPOINT)
            .withParams(Map.of())
            .withContent(new BytesArray("{\"query\": \"source=t\"}"), XContentType.JSON)
            .build();
    RestChannel channel = mock(RestChannel.class);
    when(channel.request()).thenReturn(request);

    new RestPPLQueryAction().handleRequest(request, channel, client);

    ArgumentCaptor<RestResponse> captor = ArgumentCaptor.forClass(RestResponse.class);
    verify(channel).sendResponse(captor.capture());
    return captor.getValue();
  }
}
