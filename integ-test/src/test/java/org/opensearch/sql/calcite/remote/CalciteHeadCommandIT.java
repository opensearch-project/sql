/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_ACCOUNT;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;

import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.ppl.HeadCommandIT;

public class CalciteHeadCommandIT extends HeadCommandIT {
  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
  }

  @Test
  public void testHeadOffsetPastEarlierHeadReturnsNoRows() throws IOException {
    // Used to fail with 500 "[size] parameter cannot be negative": the second head's offset skips
    // past the one row the first head leaves, and the pushed-down request size went negative.
    verifyDataRows(
        executeQuery(String.format("source=%s | head 1 | head 6 from 2", TEST_INDEX_ACCOUNT)));
    verifyDataRows(
        executeQuery(
            String.format("source=%s | head 2 | fields age | head 3 from 3", TEST_INDEX_ACCOUNT)));
  }
}
