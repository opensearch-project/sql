/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;

import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.ppl.PPLIntegTestCase;

/**
 * Stacked and mixed aggregations that used to fail while planning (opensearch-project/sql#5984,
 * #6013, #6016, #6023).
 */
public class CalcitePPLStackedStatsIT extends PPLIntegTestCase {

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
    loadIndex(Index.BANK);
  }

  @Test
  public void testCountOverGlobalStats() throws IOException {
    verifyDataRows(
        executeQuery(
            String.format("source=%s | stats count() as a | stats count() as c", TEST_INDEX_BANK)),
        rows(1));
  }

  @Test
  public void testAvgOverFilteredEmptyBigint() throws IOException {
    verifyDataRows(
        executeQuery(
            String.format(
                "source=%s | stats count() as c by gender | where c > 100 | stats avg(c) as a",
                TEST_INDEX_BANK)),
        rows((Object) null));
  }

  @Test
  public void testDcOfConstantWithAvgByField() throws IOException {
    verifyDataRows(
        executeQuery(
            String.format(
                "source=%s | eval e = 20 | stats dc(e) as a, avg(age) as b by gender",
                TEST_INDEX_BANK)),
        rows(1, 33.666666666666664, "F"),
        rows(1, 34.25, "M"));
  }

  @Test
  public void testDcAndAvgOfGlobalStatsOutput() throws IOException {
    verifyDataRows(
        executeQuery(
            String.format(
                "source=%s | stats count(age) as a | stats avg(a) as b, dc(a) as c by a",
                TEST_INDEX_BANK)),
        rows(7.0, 1, 7));
  }

  @Test
  public void testSumAndDcGroupedByPreviousAggregate() throws IOException {
    String stacked =
        String.format(
            "source=%s | stats avg(age) as a1 by age | stats sum(age) as a2, dc(age) as a3 by age,"
                + " a1",
            TEST_INDEX_BANK);
    verifyDataRows(executeQuery(stacked + " | stats count() as c"), rows(6));
    verifyDataRows(executeQuery(stacked + " | stats dc(a2) as a5 by a3"), rows(6, 1));
  }
}
