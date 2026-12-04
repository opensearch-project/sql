/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK;

import java.io.IOException;
import org.hamcrest.Matchers;
import org.junit.After;
import org.junit.Test;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.common.setting.Settings;

/**
 * End-to-end checks that deeply nested PPL queries are rejected with a 400 (not a node crash) and
 * that the nesting limit follows the {@code plugins.query.max_expression_depth} cluster setting.
 */
public class MaxExpressionDepthIT extends PPLIntegTestCase {

  @Override
  public void init() throws Exception {
    super.init();
    loadIndex(Index.BANK);
  }

  @After
  public void resetDepthSetting() throws IOException {
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.MAX_EXPRESSION_DEPTH.getKeyValue(), null));
  }

  /** A query nested far past the default limit is a client error, and the node stays up. */
  @Test
  public void veryDeeplyNestedQueryIsRejectedByDefault() throws IOException {
    ResponseException e =
        expectThrows(ResponseException.class, () -> executeQuery(nestedWhere(2000)));
    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertThat(e.getMessage(), Matchers.containsString("nested too deeply"));

    // The node is still serving requests.
    executeQuery(String.format("source=%s | fields firstname | head 1", TEST_INDEX_BANK));
  }

  /** The rejection threshold tracks the cluster setting, up and down, without a restart. */
  @Test
  public void theDepthLimitIsConfigurable() throws IOException {
    // Depth 10 is fine under the default limit (1000).
    executeQuery(nestedWhere(10));

    // Lower the limit below 10 -> now rejected.
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.MAX_EXPRESSION_DEPTH.getKeyValue(), "5"));
    ResponseException e =
        expectThrows(ResponseException.class, () -> executeQuery(nestedWhere(10)));
    assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
    assertThat(e.getMessage(), Matchers.containsString("nested too deeply"));

    // Raise the limit above 10 -> accepted again.
    updateClusterSettings(
        new ClusterSetting("persistent", Settings.Key.MAX_EXPRESSION_DEPTH.getKeyValue(), "50"));
    executeQuery(nestedWhere(10));
  }

  private String nestedWhere(int depth) {
    return String.format(
        "source=%s | where %sage >= 0%s | fields firstname",
        TEST_INDEX_BANK, "(".repeat(depth), ")".repeat(depth));
  }
}
