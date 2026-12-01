/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan.context;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.opensearch.storage.OpenSearchIndex;

class PushDownContextTest {

  private static final OSRequestBuilderAction NO_OP = requestBuilder -> {};

  @Test
  void containsProjectDigestMatchesPushedProjectNames() {
    PushDownContext context = new PushDownContext(mock(OpenSearchIndex.class));
    context.add(PushDownType.PROJECT, new ProjectDigest(List.of("a", "b"), List.of(0, 1)), NO_OP);

    assertTrue(context.containsProjectDigest(List.of("a", "b")));
    assertFalse(context.containsProjectDigest(List.of("b", "a")));
    assertFalse(context.containsProjectDigest(List.of("a")));
  }

  @Test
  void containsProjectDigestIgnoresOtherPushdownTypes() {
    PushDownContext context = new PushDownContext(mock(OpenSearchIndex.class));
    // Same digest value as a project would have, but under another pushdown type.
    context.add(PushDownType.FILTER, List.of("a"), NO_OP);

    assertFalse(context.containsProjectDigest(List.of("a")));
  }
}
