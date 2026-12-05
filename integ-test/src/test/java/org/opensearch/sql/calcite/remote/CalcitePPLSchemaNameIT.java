/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_STATE_COUNTRY;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifySchemaInOrder;

import java.io.IOException;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.sql.ppl.PPLIntegTestCase;

/** The response schema must carry the names later commands resolve. */
public class CalcitePPLSchemaNameIT extends PPLIntegTestCase {

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
    loadIndex(Index.STATE_COUNTRY);
  }

  private JSONObject query(String tail) throws IOException {
    return executeQuery(String.format("source = %s | %s", TEST_INDEX_STATE_COUNTRY, tail));
  }

  /** #5985 */
  @Test
  public void testEvalSelfAssignAfterStats() throws IOException {
    JSONObject result = query("stats count() as x | eval x = x | fields x");
    verifySchemaInOrder(result, schema("x", "bigint"));
    verifyDataRows(result, rows(4));
  }

  /** #6017 */
  @Test
  public void testEvalAliasAfterSingleFieldAndWhere() throws IOException {
    JSONObject result = query("fields age | where age > 60 | eval e = age | fields e | dedup e");
    verifySchemaInOrder(result, schema("e", "int"));
    verifyDataRows(result, rows(70));
  }

  /** #6018 */
  @Test
  public void testRenameAfterDedup() throws IOException {
    JSONObject result = query("where age > 60 | fields name, age | dedup name | rename age as r");
    verifySchemaInOrder(result, schema("name", "string"), schema("r", "int"));
    verifyDataRows(result, rows("Jake", 70));
  }

  /** #6019 */
  @Test
  public void testIdenticalAggregationsKeepAliases() throws IOException {
    JSONObject result = query("stats dc(age) as a1, dc(age) as a2 | fields a2");
    verifySchemaInOrder(result, schema("a2", "bigint"));
    verifyDataRows(result, rows(4));
    result = query("stats dc(age) as a1, dc(age) as a2 | stats max(a2) as m");
    verifySchemaInOrder(result, schema("m", "bigint"));
    verifyDataRows(result, rows(4));
  }
}
