/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_STATE_COUNTRY;
import static org.opensearch.sql.util.Capability.WILDCARD_COLUMN_ORDER;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifyErrorMessageContains;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;
import static org.opensearch.sql.util.MatcherUtils.verifySchemaInOrder;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.hamcrest.Matcher;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.sql.ppl.PPLIntegTestCase;
import org.opensearch.sql.util.RequiresCapability;

public class CalcitePPLRenameIT extends PPLIntegTestCase {

  public void init() throws Exception {
    super.init();
    enableCalcite();

    loadIndex(Index.STATE_COUNTRY);
  }

  @Test
  public void testRename() throws IOException {
    JSONObject result =
        executeQuery(
            String.format("source = %s | rename age as renamed_age", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("renamed_age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "name", "country", "state", "month", "year", "renamed_age");
  }

  @Test
  public void testRefRenamedField() {
    Throwable e =
        assertThrowsWithReplace(
            IllegalArgumentException.class,
            () ->
                executeQuery(
                    String.format(
                        "source = %s | rename age as renamed_age | fields age",
                        TEST_INDEX_STATE_COUNTRY)));
    verifyErrorMessageContains(e, "Field [age] not found.");
  }

  @Test
  public void testRenameToMetaField() throws IOException {
    Throwable e =
        assertThrowsWithReplace(
            IllegalArgumentException.class,
            () ->
                executeQuery(
                    String.format("source = %s | rename name as _id", TEST_INDEX_STATE_COUNTRY)));
    verifyErrorMessageContains(e, "Cannot use metadata field [_id] in Rename command.");

    // Test rename to _ID, which is allowed as metadata fields name is case-sensitive
    JSONObject result =
        executeQuery(String.format("source = %s | rename age as _ID", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("_ID", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "name", "country", "state", "month", "year", "_ID");
  }

  @Test
  public void testMultipleRename() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | rename name as renamed_name, country as renamed_country"
                    + "| fields renamed_name, age, renamed_country",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("renamed_name", "string"),
        schema("age", "int"),
        schema("renamed_country", "string"));
    verifyDataRows(
        result,
        rows("Jake", 70, "USA"),
        rows("Hello", 30, "USA"),
        rows("John", 25, "Canada"),
        rows("Jane", 20, "Canada"));
  }

  @Test
  public void testRenameInAgg() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | rename age as user_age | stats avg(user_age) by country",
                TEST_INDEX_STATE_COUNTRY));
    verifySchemaInOrder(result, schema("avg(user_age)", "double"), schema("country", "string"));
    verifyDataRows(result, rows(22.5, "Canada"), rows(50.0, "USA"));
  }

  @Test
  public void testMultipleRenameWithBackticks() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s |  rename name as `renamed_name`, country as `renamed_country`"
                    + "| fields `renamed_name`, `age`, `renamed_country`",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("renamed_name", "string"),
        schema("age", "int"),
        schema("renamed_country", "string"));
    verifyDataRows(
        result,
        rows("Jake", 70, "USA"),
        rows("Hello", 30, "USA"),
        rows("John", 25, "Canada"),
        rows("Jane", 20, "Canada"));
  }

  @Test
  public void testRenameWithBackticksInAgg() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | rename age as `user_age` | stats avg(`user_age`) by country",
                TEST_INDEX_STATE_COUNTRY));
    verifySchemaInOrder(result, schema("avg(`user_age`)", "double"), schema("country", "string"));
    verifyDataRows(result, rows(22.5, "Canada"), rows(50.0, "USA"));
  }

  @Test
  public void testRenameWildcardFields() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename *ame as *AME", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("nAME", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "nAME", "country", "state", "month", "year", "age");
  }

  @Test
  public void testRenameMultipleWildcardFields() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename *nt* as *NT*", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("couNTry", "string"),
        schema("year", "int"),
        schema("moNTh", "int"));
    verifyStandardDataRows(result, "name", "couNTry", "state", "moNTh", "year", "age");
  }

  @Test
  public void testRenameWildcardPrefix() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename *me as new_*", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("new_na", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "new_na", "country", "state", "month", "year", "age");
  }

  @Test
  public void testRenameFullWildcard() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields name, age | rename * as old_*", TEST_INDEX_STATE_COUNTRY));
    verifySchema(result, schema("old_name", "string"), schema("old_age", "int"));
    verifyDataRows(result, rows("Jake", 70), rows("Hello", 30), rows("John", 25), rows("Jane", 20));
  }

  @Test
  @RequiresCapability(
      value = WILDCARD_COLUMN_ORDER,
      note = "rename * returns columns in a different order on the AE route.")
  public void testRenameFullWildcardExcludesMetadataFields() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename * as old_*", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("old_name", "string"),
        schema("old_age", "int"),
        schema("old_state", "string"),
        schema("old_country", "string"),
        schema("old_year", "int"),
        schema("old_month", "int"));
    verifyDataRows(
        result,
        rows("Jake", "USA", "California", 4, 2023, 70),
        rows("Hello", "USA", "New York", 4, 2023, 30),
        rows("John", "Canada", "Ontario", 4, 2023, 25),
        rows("Jane", "Canada", "Quebec", 4, 2023, 20));
  }

  @Test
  public void testRenamePartialWildcardExcludesMetadataFields() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename _* as meta_*", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result);
  }

  @Test
  public void testRenameMultipleWildcards() throws IOException {
    JSONObject result =
        executeQuery(
            String.format("source = %s | rename m*n*h as M*N*H", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("MoNtH", "int"));
    verifyStandardDataRows(result, "name", "country", "state", "MoNtH", "year", "age");
  }

  @Test
  public void testMultipleRenameWithWildcard() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields name, age | rename name as user_name | rename user_name as"
                    + " final_name",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(result, schema("final_name", "string"), schema("age", "int"));
    verifyDataRows(result, rows("Jake", 70), rows("Hello", 30), rows("John", 25), rows("Jane", 20));
  }

  @Test
  public void testChainedRename() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields name, age | rename name as user_name, user_name as"
                    + " final_name",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(result, schema("final_name", "string"), schema("age", "int"));
    verifyDataRows(result, rows("Jake", 70), rows("Hello", 30), rows("John", 25), rows("Jane", 20));
  }

  @Test
  public void testChainedRenameWithWildcard() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields name, age | rename *ame as *_ame, *_ame as *_AME",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(result, schema("n_AME", "string"), schema("age", "int"));
    verifyDataRows(result, rows("Jake", 70), rows("Hello", 30), rows("John", 25), rows("Jane", 20));
  }

  @Test
  public void testWildcardRenameWithExistingTargets() throws IOException {
    // The first target precedes its source, the second follows it, and the third is new.
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields country, name, state, age, month, year"
                    + " | rename country as dst_1, name as src_1, age as src_2, month as dst_2,"
                    + " year as src_3 | rename src_* as dst_*, dst_* as out_*",
                TEST_INDEX_STATE_COUNTRY));
    verifySchemaInOrder(
        result,
        schema("out_1", "string"),
        schema("state", "string"),
        schema("out_2", "int"),
        schema("out_3", "int"));
    verifyDataRows(
        result,
        rows("Jake", "California", 70, 2023),
        rows("Hello", "New York", 30, 2023),
        rows("John", "Ontario", 25, 2023),
        rows("Jane", "Quebec", 20, 2023));
  }

  @Test
  public void testRenameOverwritesTargetCreatedInSameCommand() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | fields name, age, state | rename name as user_value, age as"
                    + " user_value",
                TEST_INDEX_STATE_COUNTRY));
    verifySchemaInOrder(result, schema("user_value", "int"), schema("state", "string"));
    verifyDataRows(
        result,
        rows(70, "California"),
        rows(30, "New York"),
        rows(25, "Ontario"),
        rows(20, "Quebec"));
  }

  @Test
  public void testRenamingToExistingField() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename name as age", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("age", "string"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    // After `rename name as age`, the original name column overwrites the original age column;
    // the (number) age values are gone and only the (string) name values remain under "age".
    verifyDataRowsByColumn(
        result,
        rowOf("age", "Jake", "country", "USA", "state", "California", "month", 4, "year", 2023),
        rowOf("age", "Hello", "country", "USA", "state", "New York", "month", 4, "year", 2023),
        rowOf("age", "John", "country", "Canada", "state", "Ontario", "month", 4, "year", 2023),
        rowOf("age", "Jane", "country", "Canada", "state", "Quebec", "month", 4, "year", 2023));
  }

  @Test
  public void testRenamingNonExistentField() throws IOException {
    JSONObject result =
        executeQuery(
            String.format("source = %s | rename none as nothing", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result);
  }

  @Test
  public void testRenamingNonExistentFieldToExistingField() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename none as age", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyDataRowsByColumn(
        result,
        rowOf("name", "Jake", "country", "USA", "state", "California", "month", 4, "year", 2023),
        rowOf("name", "Hello", "country", "USA", "state", "New York", "month", 4, "year", 2023),
        rowOf("name", "John", "country", "Canada", "state", "Ontario", "month", 4, "year", 2023),
        rowOf("name", "Jane", "country", "Canada", "state", "Quebec", "month", 4, "year", 2023));
  }

  @Test
  public void testWildcardPatternDifferentCounts() {
    Throwable e =
        assertThrowsWithReplace(
            IllegalArgumentException.class,
            () ->
                executeQuery(
                    String.format("source = %s | rename *a*e as *new", TEST_INDEX_STATE_COUNTRY)));
    verifyErrorMessageContains(e, "Source and target patterns have different wildcard counts");
  }

  @Test
  public void testRenameSameField() throws IOException {
    JSONObject result =
        executeQuery(String.format("source = %s | rename age as age", TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("name", "string"),
        schema("age", "int"),
        schema("state", "string"),
        schema("country", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result);
  }

  @Test
  public void testMultipleRenameWithoutComma() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | rename name as user_name age as user_age country as location",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("user_name", "string"),
        schema("user_age", "int"),
        schema("state", "string"),
        schema("location", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "user_name", "location", "state", "month", "year", "user_age");
  }

  @Test
  public void testRenameMixedCommaAndSpace() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | rename name as user_name, age as user_age country as location",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(
        result,
        schema("user_name", "string"),
        schema("user_age", "int"),
        schema("state", "string"),
        schema("location", "string"),
        schema("year", "int"),
        schema("month", "int"));
    verifyStandardDataRows(result, "user_name", "location", "state", "month", "year", "user_age");
  }

  /**
   * Build a {@code column -> value} map from interleaved varargs ({@code key1, val1, key2, val2,
   * ...}). Preserves insertion order so the expected-row mapping reads naturally at the call site.
   */
  private static Map<String, Object> rowOf(Object... pairs) {
    if (pairs.length % 2 != 0) {
      throw new IllegalArgumentException("rowOf expects an even number of args (key, value, ...)");
    }
    Map<String, Object> row = new LinkedHashMap<>();
    for (int i = 0; i < pairs.length; i += 2) {
      row.put((String) pairs[i], pairs[i + 1]);
    }
    return row;
  }

  private void verifyStandardDataRows(JSONObject result) {
    verifyStandardDataRows(result, "name", "country", "state", "month", "year", "age");
  }

  /**
   * Verify the four canonical state_country rows independently of column order.
   *
   * <p>The schema check above ({@code verifySchema}) is set-equality on column names; the data row
   * check {@code verifyDataRows} is positional. The two paths the analytics-engine route can take
   * return columns in different orders (parquet preserves storage order, the v2 / Lucene path
   * preserves {@code _source} iteration order), and either is valid given the contract {@code
   * verifySchema} declares. To avoid baking either order into the test, this helper takes the
   * canonical-position column names as varargs and reorders the canonical row values to match
   * whatever column order the response actually returned.
   *
   * @param result the response JSON
   * @param canonicalColumns the column names of the four canonical rows in {@code (name-or-renamed,
   *     country-or-renamed, state, month, year, age-or-renamed)} order. Pass the rename target
   *     where applicable.
   */
  private void verifyStandardDataRows(JSONObject result, String... canonicalColumns) {
    if (canonicalColumns.length != 6) {
      throw new IllegalArgumentException(
          "verifyStandardDataRows expects 6 canonical column names; got "
              + canonicalColumns.length);
    }
    Object[][] canonicalValues =
        new Object[][] {
          {"Jake", "USA", "California", 4, 2023, 70},
          {"Hello", "USA", "New York", 4, 2023, 30},
          {"John", "Canada", "Ontario", 4, 2023, 25},
          {"Jane", "Canada", "Quebec", 4, 2023, 20}
        };
    Map<String, Object>[] expectedRows = new LinkedHashMap[canonicalValues.length];
    for (int i = 0; i < canonicalValues.length; i++) {
      Map<String, Object> row = new LinkedHashMap<>();
      for (int c = 0; c < canonicalColumns.length; c++) {
        row.put(canonicalColumns[c], canonicalValues[i][c]);
      }
      expectedRows[i] = row;
    }
    verifyDataRowsByColumn(result, expectedRows);
  }

  /**
   * Match expected rows against the response by column name, ignoring the response's column
   * emission order. For each expected row (a {@code column-name -> value} map), the value at each
   * schema position is looked up by name. Tests using this helper become engine-order agnostic: a
   * parquet-backed response and a Lucene-backed response yield the same assertion outcome as long
   * as the column-name-to-value mapping agrees.
   */
  @SafeVarargs
  @SuppressWarnings("varargs")
  private final void verifyDataRowsByColumn(
      JSONObject result, Map<String, Object>... expectedRows) {
    JSONArray schema = result.getJSONArray("schema");
    int n = schema.length();
    String[] columnOrder = new String[n];
    for (int i = 0; i < n; i++) {
      columnOrder[i] = schema.getJSONObject(i).getString("name");
    }
    @SuppressWarnings({"unchecked", "rawtypes"})
    Matcher<JSONArray>[] rowMatchers = new Matcher[expectedRows.length];
    for (int r = 0; r < expectedRows.length; r++) {
      Object[] reordered = new Object[n];
      for (int c = 0; c < n; c++) {
        if (!expectedRows[r].containsKey(columnOrder[c])) {
          throw new IllegalArgumentException(
              "Expected row at index "
                  + r
                  + " is missing canonical value for response column ["
                  + columnOrder[c]
                  + "]; provided keys: "
                  + expectedRows[r].keySet());
        }
        reordered[c] = expectedRows[r].get(columnOrder[c]);
      }
      rowMatchers[r] = rows(reordered);
    }
    verifyDataRows(result, rowMatchers);
  }
}
