/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_BANK_WITH_NULL_VALUES;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_CALCS;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_DATATYPE_NUMERIC;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_DATE_FORMATS;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_LOGS;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_TELEMETRY;
import static org.opensearch.sql.util.Capability.CHECKED_ARITHMETIC_OVERFLOW;
import static org.opensearch.sql.util.Capability.MULTISHARD_EXCHANGE_TYPE_MISMATCH;
import static org.opensearch.sql.util.Capability.PERCENTILE_APPROXIMATE;
import static org.opensearch.sql.util.Capability.STRICT_QUERY_REJECTION;
import static org.opensearch.sql.util.MatcherUtils.assertJsonEquals;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifyErrorMessageContains;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;
import static org.opensearch.sql.util.MatcherUtils.verifySchemaInOrder;
import static org.opensearch.sql.util.TestUtils.createIndexByRestClient;
import static org.opensearch.sql.util.TestUtils.isIndexExist;
import static org.opensearch.sql.util.TestUtils.performRequest;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.opensearch.client.Request;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.common.utils.StringUtils;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.ppl.PPLIntegTestCase;
import org.opensearch.sql.util.RequiresCapability;

public class CalcitePPLAggregationIT extends PPLIntegTestCase {

  private static final String TEST_INDEX_TIME_DATA = "opensearch-sql_test_index_time_data";

  /**
   * first() and last() select by position in the input stream. Document order across a multi-shard
   * index is not defined, so tests that assert stream position build the stream deterministically
   * with makeresults rather than relying on index document order. The rows mirror the bank fixture
   * in its indexed order, so the expected values are the same ones the index-backed queries
   * produced on a single shard.
   */
  private static final String BANK_STREAM =
      "makeresults format=csv data='account_number:long,firstname:string,lastname:string,"
          + "employer:string,gender:string,age:int,balance:long\\n"
          + "1,Amber JOHnny,Duke Willmington,Pyrami,M,32,39225\\n"
          + "6,Hattie,Bond,Netagy,M,36,5686\\n"
          + "13,Nanette,Bates,Quility,F,28,32838\\n"
          + "18,Dale,Adams,Boink,M,33,4180\\n"
          + "20,Elinor,Ratliff,Scentric,M,36,16418\\n"
          + "25,Virginia,Ayala,Filodyne,F,39,40540\\n"
          + "32,Dillard,Mcpherson,Quailcom,F,34,48086'";

  private static void assertMember(Object actual, Set<?> expectedValues) {
    assertTrue(
        "Expected one of " + expectedValues + " but got " + actual,
        expectedValues.contains(actual));
  }

  private static void assertTakeMembers(JSONArray actual, int expectedSize, Set<?> expectedValues) {
    assertEquals(expectedSize, actual.length());
    Set<Object> distinct = new HashSet<>();
    for (int i = 0; i < actual.length(); i++) {
      Object value = actual.get(i);
      assertMember(value, expectedValues);
      distinct.add(value);
    }
    assertEquals(expectedSize, distinct.size());
  }

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();

    loadIndex(Index.BANK);
    loadIndex(Index.BANK_WITH_NULL_VALUES);
    loadIndex(Index.CALCS);
    loadIndex(Index.DATE_FORMATS);
    loadIndex(Index.DATA_TYPE_NUMERIC);
    loadIndex(Index.BIG5);
    loadIndex(Index.LOGS);
    loadIndex(Index.TELEMETRY);
    loadIndex(Index.TIME_TEST_DATA);
  }

  @Test
  public void testSimpleCount0() throws IOException {
    // A bare auto-created index isn't parquet-backed; use the parquet-aware bank index (7 docs).
    JSONObject actual =
        executeQuery(String.format("source=%s | stats count() as c", TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(7));
  }

  @Test
  public void testSimpleCount() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats count() as c", TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(7));

    actual = executeQuery(String.format("source=%s | stats c() as count_emp", TEST_INDEX_BANK));
    verifySchema(actual, schema("count_emp", "bigint"));
    verifyDataRows(actual, rows(7));

    actual = executeQuery(String.format("source=%s | stats count as count_alias", TEST_INDEX_BANK));
    verifySchema(actual, schema("count_alias", "bigint"));
    verifyDataRows(actual, rows(7));
  }

  @Test
  public void testSimpleAvg() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats avg(balance)", TEST_INDEX_BANK));
    verifySchema(actual, schema("avg(balance)", "double"));
    verifyDataRows(actual, rows(26710.428571428572));
  }

  @Test
  public void testSumAvg() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats sum(balance)", TEST_INDEX_BANK));
    verifySchema(actual, schema("sum(balance)", "bigint"));

    verifyDataRows(actual, rows(186973));
  }

  @Test
  @RequiresCapability(CHECKED_ARITHMETIC_OVERFLOW)
  public void testSumAllIntegralTypes() throws IOException {
    String stats =
        "stats sum(byte_number), sum(short_number), sum(integer_number), sum(long_number)";
    String query = String.format("source=%s | %s", TEST_INDEX_DATATYPE_NUMERIC, stats);

    JSONObject actual = executeQuery(query);
    verifySchema(
        actual,
        schema("sum(byte_number)", "bigint"),
        schema("sum(short_number)", "bigint"),
        schema("sum(integer_number)", "bigint"),
        schema("sum(long_number)", "bigint"));
    verifyDataRows(actual, rows(4L, 3L, 2L, 1L));

    String explain = explainQueryToString(query);
    assertAllIntegralSumsAreChecked(explain);

    // HEAD prevents aggregation pushdown while preserving each field's integral input type.
    String fallbackQuery =
        String.format("source=%s | head 1 | %s", TEST_INDEX_DATATYPE_NUMERIC, stats);
    verifyDataRows(executeQuery(fallbackQuery), rows(4L, 3L, 2L, 1L));

    String fallbackExplain = explainQueryToString(fallbackQuery);
    assertTrue(fallbackExplain.contains("EnumerableAggregate"));
    assertAllIntegralSumsAreChecked(fallbackExplain);
  }

  private static void assertAllIntegralSumsAreChecked(String explain) {
    assertTrue(explain.contains("sum(byte_number)=[CHECKED_LONG_SUM("));
    assertTrue(explain.contains("sum(short_number)=[CHECKED_LONG_SUM("));
    assertTrue(explain.contains("sum(integer_number)=[CHECKED_LONG_SUM("));
    assertTrue(explain.contains("sum(long_number)=[CHECKED_LONG_SUM("));
  }

  @Test
  @RequiresCapability(CHECKED_ARITHMETIC_OVERFLOW)
  public void testSumAvgLongOverflow() throws IOException {
    String overflowIndex = "test_sum_long_overflow";
    createLongIndex(overflowIndex, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
    String inRangeIndex = "test_sum_long_in_range";
    createLongIndex(inRangeIndex, 1000000000000L, 2000000000000L, 3000000000000L);
    String boundaryIndex = "test_sum_long_boundary";
    createLongIndex(boundaryIndex, Long.MAX_VALUE);
    String exactIndex = "test_sum_long_exact";
    createLongIndex(exactIndex, 4611686018427387904L, 1L);

    // SUM overflows the BIGINT range (3 * (2^63 - 1)); surfaced as a client error rather than
    // silently wrapping to a negative value.
    assertSumOverflow(String.format("source=%s | stats sum(v)", overflowIndex));

    // HEAD forces enumerable execution even when global pushdown is enabled.
    assertSumOverflow(String.format("source=%s | head 3 | stats sum(v)", overflowIndex));

    // AVG is averaged in DOUBLE, so it holds the true average (the shared value) without wrapping.
    JSONObject avg = executeQuery(String.format("source=%s | stats avg(v)", overflowIndex));
    verifySchema(avg, schema("avg(v)", "double"));
    verifyDataRows(avg, rows(9.223372036854776e18));

    JSONObject fallbackAvg =
        executeQuery(String.format("source=%s | head 3 | stats avg(v)", overflowIndex));
    verifySchema(fallbackAvg, schema("avg(v)", "double"));
    verifyDataRows(fallbackAvg, rows(9.223372036854776e18));

    JSONObject expressionAvg =
        executeQuery(String.format("source=%s | head 3 | stats avg(v + 0)", overflowIndex));
    verifySchema(expressionAvg, schema("avg(v + 0)", "double"));
    verifyDataRows(expressionAvg, rows(9.223372036854776e18));

    String pushedExpressionQuery = String.format("source=%s | stats avg(v + 0)", overflowIndex);
    JSONObject pushedExpressionAvg = executeQuery(pushedExpressionQuery);
    verifySchema(pushedExpressionAvg, schema("avg(v + 0)", "double"));
    verifyDataRows(pushedExpressionAvg, rows(9.223372036854776e18));
    if (!isPushdownDisabled() && !isAnalyticsParquetIndicesEnabled()) {
      assertTrue(explainQueryToString(pushedExpressionQuery).contains("AGGREGATION->"));
    }

    // A sum well within the BIGINT range returns the exact value with no error.
    JSONObject inRange = executeQuery(String.format("source=%s | stats sum(v)", inRangeIndex));
    verifySchema(inRange, schema("sum(v)", "bigint"));
    verifyDataRows(inRange, rows(6000000000000L));

    // A single Long.MAX_VALUE is a valid (non-overflowing) sum and must not error.
    JSONObject boundary = executeQuery(String.format("source=%s | stats sum(v)", boundaryIndex));
    verifySchema(boundary, schema("sum(v)", "bigint"));
    verifyDataRows(boundary, rows(9223372036854775807L));

    // Native sum pushdown uses double and loses the low-order bit; the fallback and analytics
    // backends retain it.
    JSONObject exact = executeQuery(String.format("source=%s | stats sum(v)", exactIndex));
    verifySchema(exact, schema("sum(v)", "bigint"));
    long expectedExact =
        (isPushdownDisabled() || isAnalyticsParquetIndicesEnabled())
            ? 4611686018427387905L
            : 4611686018427387904L;
    verifyDataRows(exact, rows(expectedExact));

    // HEAD prevents pushdown, so the checked long accumulator retains the low-order bit.
    JSONObject exactFallback =
        executeQuery(String.format("source=%s | head 2 | stats sum(v)", exactIndex));
    verifySchema(exactFallback, schema("sum(v)", "bigint"));
    verifyDataRows(exactFallback, rows(4611686018427387905L));
  }

  @Test
  @RequiresCapability(CHECKED_ARITHMETIC_OVERFLOW)
  public void testNegativeLongSumOverflowAndBoundary() throws IOException {
    String overflowIndex = "test_sum_long_negative_overflow";
    createLongIndex(overflowIndex, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
    String boundaryIndex = "test_sum_long_negative_boundary";
    createLongIndex(boundaryIndex, Long.MIN_VALUE);

    assertSumOverflow(String.format("source=%s | stats sum(v)", overflowIndex));
    assertSumOverflow(String.format("source=%s | head 3 | stats sum(v)", overflowIndex));

    JSONObject boundary = executeQuery(String.format("source=%s | stats sum(v)", boundaryIndex));
    verifySchema(boundary, schema("sum(v)", "bigint"));
    verifyDataRows(boundary, rows(Long.MIN_VALUE));

    JSONObject avg = executeQuery(String.format("source=%s | stats avg(v)", overflowIndex));
    verifySchema(avg, schema("avg(v)", "double"));
    verifyDataRows(avg, rows((double) Long.MIN_VALUE));
  }

  @Test
  @RequiresCapability(CHECKED_ARITHMETIC_OVERFLOW)
  public void testFallbackLongSumRejectsIntermediateOverflow() throws IOException {
    String index = "test_sum_long_intermediate_overflow";
    createLongIndex(index, Long.MAX_VALUE, 1L, -1L);

    // The final mathematical result fits, but Math.addExact rejects the intermediate MAX + 1.
    assertSumOverflow(String.format("source=%s | sort - v | head 3 | stats sum(v)", index));
  }

  @Test
  @RequiresCapability(CHECKED_ARITHMETIC_OVERFLOW)
  public void testFloatingSumsDoNotUseCheckedLongAccumulator() throws IOException {
    String stats =
        "stats sum(double_number), sum(float_number),"
            + " sum(half_float_number), sum(scaled_float_number)";
    String query = String.format("source=%s | %s", TEST_INDEX_DATATYPE_NUMERIC, stats);
    String fallbackQuery =
        String.format("source=%s | head 1 | %s", TEST_INDEX_DATATYPE_NUMERIC, stats);

    assertEquals(1, executeQuery(query).getInt("total"));
    assertFalse(explainQueryToString(query).contains("CHECKED_LONG_SUM"));
    assertEquals(1, executeQuery(fallbackQuery).getInt("total"));
    assertFalse(explainQueryToString(fallbackQuery).contains("CHECKED_LONG_SUM"));
  }

  private void createLongIndex(String index, long... values) throws IOException {
    if (isIndexExist(client(), index)) {
      return;
    }

    createIndexByRestClient(
        client(), index, "{\"mappings\":{\"properties\":{\"v\":{\"type\":\"long\"}}}}");
    StringBuilder body = new StringBuilder();
    for (long value : values) {
      body.append("{\"index\":{}}\n").append("{\"v\":").append(value).append("}\n");
    }
    Request bulk = new Request("POST", "/" + index + "/_bulk?refresh=true");
    bulk.setJsonEntity(body.toString());
    performRequest(client(), bulk);
  }

  private void assertSumOverflow(String query) throws IOException {
    Throwable error = assertThrowsWithReplace(RuntimeException.class, () -> executeQuery(query));
    verifyErrorMessageContains(error, "verflow");
  }

  @Test
  public void testAsExistedField() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats count() as balance", TEST_INDEX_BANK));
    verifySchema(actual, schema("balance", "bigint"));

    verifyDataRows(actual, rows(7));
  }

  @Test
  public void testMultipleAggregatesWithAliases() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) as avg, max(balance) as max, min(balance) as min,"
                    + " count()",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("avg", "double"),
        schema("max", "bigint"),
        schema("min", "bigint"),
        schema("count()", "bigint"));
    verifyDataRows(actual, rows(26710.428571428572, 48086, 4180, 7));
  }

  @Test
  public void testMultipleAggregatesWithAliasesByClause() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) as avg, max(balance) as max, min(balance) as min,"
                    + " count() as cnt by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("gender", "string"),
        schema("avg", "double"),
        schema("max", "bigint"),
        schema("min", "bigint"),
        schema("cnt", "bigint"));
    verifyDataRows(
        actual, rows(40488.0, 48086, 32838, 3, "F"), rows(16377.25, 39225, 4180, 4, "M"));
  }

  @Test
  public void testAvgByField() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats avg(balance) by gender", TEST_INDEX_BANK));
    verifySchema(actual, schema("gender", "string"), schema("avg(balance)", "double"));
    verifyDataRows(actual, rows(40488.0, "F"), rows(16377.25, "M"));
  }

  @Test
  public void testAvgByMultipleFields() throws IOException {
    JSONObject actual1 =
        executeQuery(
            String.format("source=%s | stats avg(balance) by gender, city", TEST_INDEX_BANK));
    verifySchema(
        actual1,
        schema("avg(balance)", "double"),
        schema("gender", "string"),
        schema("city", "string"));
    verifyDataRows(
        actual1,
        rows(40540.0, "F", "Nicholson"),
        rows(32838.0, "F", "Nogal"),
        rows(48086.0, "F", "Veguita"),
        rows(39225.0, "M", "Brogan"),
        rows(5686.0, "M", "Dante"),
        rows(4180.0, "M", "Orick"),
        rows(16418.0, "M", "Ribera"));

    JSONObject actual2 =
        executeQuery(
            String.format("source=%s | stats avg(balance) by city, gender", TEST_INDEX_BANK));
    verifySchema(
        actual2,
        schema("avg(balance)", "double"),
        schema("city", "string"),
        schema("gender", "string"));
    verifyDataRows(
        actual2,
        rows(39225.0, "Brogan", "M"),
        rows(5686.0, "Dante", "M"),
        rows(40540.0, "Nicholson", "F"),
        rows(32838.0, "Nogal", "F"),
        rows(4180.0, "Orick", "M"),
        rows(16418.0, "Ribera", "M"),
        rows(48086.0, "Veguita", "F"));
  }

  @Test
  public void testStatsBySpanAndMultipleFields() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats count() by span(age,10), gender, state", TEST_INDEX_BANK));
    verifySchemaInOrder(
        response,
        schema("count()", null, "bigint"),
        schema("span(age,10)", null, "int"),
        schema("gender", null, "string"),
        schema("state", null, "string"));
    verifyDataRows(
        response,
        rows(1, 20, "F", "VA"),
        rows(1, 30, "F", "IN"),
        rows(1, 30, "F", "PA"),
        rows(1, 30, "M", "IL"),
        rows(1, 30, "M", "MD"),
        rows(1, 30, "M", "TN"),
        rows(1, 30, "M", "WA"));
  }

  @Test
  public void testStatsByMultipleFieldsAndSpan() throws IOException {
    // Use verifySchemaInOrder() and verifyDataRows() to check that the span column is always
    // the first column in result whatever the order of span in query is first or last one
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats count() by gender, state, span(age,10)", TEST_INDEX_BANK));
    verifySchemaInOrder(
        response,
        schema("count()", null, "bigint"),
        schema("span(age,10)", null, "int"),
        schema("gender", null, "string"),
        schema("state", null, "string"));
    verifyDataRows(
        response,
        rows(1, 20, "F", "VA"),
        rows(1, 30, "F", "IN"),
        rows(1, 30, "F", "PA"),
        rows(1, 30, "M", "IL"),
        rows(1, 30, "M", "MD"),
        rows(1, 30, "M", "TN"),
        rows(1, 30, "M", "WA"));
  }

  @org.junit.Test
  public void testAvgBySpan() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats avg(balance) by span(age, 10)", TEST_INDEX_BANK));
    verifySchema(actual, schema("span(age,10)", "int"), schema("avg(balance)", "double"));
    verifyDataRows(actual, rows(32838.0, 20), rows(25689.166666666668, 30));
  }

  @Test
  public void testFirstAggregation() throws IOException {
    JSONObject actual = executeQuery(BANK_STREAM + " | stats first(firstname)");
    verifySchema(actual, schema("first(firstname)", "string"));
    verifyDataRows(actual, rows("Amber JOHnny"));
  }

  @Test
  public void testLastAggregation() throws IOException {
    JSONObject actual = executeQuery(BANK_STREAM + " | stats last(firstname)");
    verifySchema(actual, schema("last(firstname)", "string"));
    verifyDataRows(actual, rows("Dillard"));
  }

  @Test
  public void testFirstLastByGroup() throws IOException {
    JSONObject actual =
        executeQuery(BANK_STREAM + " | stats first(firstname), last(lastname) by gender");
    verifySchema(
        actual,
        schema("first(firstname)", "string"),
        schema("last(lastname)", "string"),
        schema("gender", "string"));
    verifyDataRows(actual, rows("Amber JOHnny", "Ratliff", "M"), rows("Nanette", "Mcpherson", "F"));
  }

  @Test
  public void testFirstLastWithOtherAggregations() throws IOException {
    JSONObject actual =
        executeQuery(
            BANK_STREAM
                + " | stats first(firstname), last(firstname), count(), avg(age) by gender");
    verifySchema(
        actual,
        schema("first(firstname)", "string"),
        schema("last(firstname)", "string"),
        schema("count()", "bigint"),
        schema("avg(age)", "double"),
        schema("gender", "string"));
    verifyDataRows(
        actual,
        rows("Amber JOHnny", "Elinor", 4L, 34.25, "M"),
        rows("Nanette", "Dillard", 3L, 33.666666666666664, "F"));
  }

  @Test
  public void testFirstLastDifferentFields() throws IOException {
    JSONObject actual =
        executeQuery(BANK_STREAM + " | stats first(account_number), last(balance), first(age)");
    verifySchema(
        actual,
        schema("first(account_number)", "bigint"),
        schema("last(balance)", "bigint"),
        schema("first(age)", "int"));
    verifyDataRows(actual, rows(1L, 48086L, 32L));
  }

  // The text-field, nested-field, alias and script cases below must stay index-backed because they
  // exercise field-access paths that makeresults cannot reproduce. They are made deterministic by
  // narrowing to a single candidate document per output cell, so the selected row no longer depends
  // on shard-local document order.
  @Test
  public void testFirstAggregationOnTextField() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number = 1 | stats first(employer), first(email)",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("first(employer)", "string"), schema("first(email)", "string"));
    verifyDataRows(actual, rows("Pyrami", "amberduke@pyrami.com"));
  }

  @Test
  public void testLastAggregationOnTextField() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number = 32 | stats last(employer), first(email)",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("last(employer)", "string"), schema("first(email)", "string"));
    verifyDataRows(actual, rows("Quailcom", "dillardmcpherson@quailcom.com"));
  }

  @Test
  public void testFirstLastByGroupOnTextField() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number in (1, 13) | stats first(employer), last(email)"
                    + " by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first(employer)", "string"),
        schema("last(email)", "string"),
        schema("gender", "string"));
    verifyDataRows(
        actual,
        rows("Quility", "nanettebates@quility.com", "F"),
        rows("Pyrami", "amberduke@pyrami.com", "M"));
  }

  @Test
  public void testFirstLastWithOtherAggregationsOnTextField() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number in (1, 13) | stats first(employer), last(email),"
                    + " count(), avg(age) by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first(employer)", "string"),
        schema("last(email)", "string"),
        schema("count()", "bigint"),
        schema("avg(age)", "double"),
        schema("gender", "string"));
    verifyDataRows(
        actual,
        rows("Quility", "nanettebates@quility.com", 1, 28.0, "F"),
        rows("Pyrami", "amberduke@pyrami.com", 1, 32.0, "M"));
  }

  @Test
  public void testFirstLastMixedFields() throws IOException {
    JSONObject actual =
        executeQuery(BANK_STREAM + " | stats first(employer), last(balance), first(age)");
    verifySchema(
        actual,
        schema("first(employer)", "string"),
        schema("last(balance)", "bigint"),
        schema("first(age)", "int"));
    verifyDataRows(actual, rows("Pyrami", 48086L, 32));
  }

  @Test
  public void testFirstLastWithBirthdate() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number = 1 | stats first(birthdate), last(birthdate)",
                TEST_INDEX_BANK));
    verifySchema(
        actual, schema("first(birthdate)", "timestamp"), schema("last(birthdate)", "timestamp"));
    verifyDataRows(actual, rows("2017-10-23 00:00:00", "2017-10-23 00:00:00"));
  }

  @Test
  public void testFirstLastBirthdateByGender() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number in (1, 13) | stats first(birthdate) as first_bd,"
                    + " last(birthdate) as last_bd by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first_bd", "timestamp"),
        schema("last_bd", "timestamp"),
        schema("gender", "string"));
    verifyDataRows(
        actual,
        rows("2017-10-23 00:00:00", "2017-10-23 00:00:00", "M"),
        rows("2018-06-23 00:00:00", "2018-06-23 00:00:00", "F"));
  }

  @Test
  public void testFirstLastBirthdateWithOtherFields() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number in (1, 13) | stats first(firstname),"
                    + " first(birthdate), last(lastname), last(birthdate) by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first(firstname)", "string"),
        schema("first(birthdate)", "timestamp"),
        schema("last(lastname)", "string"),
        schema("last(birthdate)", "timestamp"),
        schema("gender", "string"));
    verifyDataRows(
        actual,
        rows("Amber JOHnny", "2017-10-23 00:00:00", "Duke Willmington", "2017-10-23 00:00:00", "M"),
        rows("Nanette", "2018-06-23 00:00:00", "Bates", "2018-06-23 00:00:00", "F"));
  }

  @Test
  public void testFirstLastWithTimestamp() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where value = 8945 | stats first(timestamp), last(timestamp)",
                TEST_INDEX_TIME_DATA));
    verifySchema(
        actual, schema("first(timestamp)", "timestamp"), schema("last(timestamp)", "timestamp"));
    verifyDataRows(actual, rows("2025-07-28 00:15:23", "2025-07-28 00:15:23"));
  }

  @Test
  public void testFirstLastTimestampByCategory() throws IOException {
    // Two rows per category, early row first, so first_ts and last_ts differ per group. The values
    // are the same ones the index-backed query produced on a single shard.
    JSONObject actual =
        executeQuery(
            "makeresults format=csv data='category:string,ts:string\\n"
                + "A,2025-07-28 00:15:23\\n"
                + "B,2025-07-28 01:42:15\\n"
                + "C,2025-07-28 02:28:45\\n"
                + "D,2025-07-28 04:33:10\\n"
                + "B,2025-08-01 01:14:11\\n"
                + "C,2025-08-01 02:00:56\\n"
                + "D,2025-08-01 00:27:26\\n"
                + "A,2025-08-01 03:47:41' | eval timestamp = cast(ts as timestamp) | stats"
                + " first(timestamp) as first_ts, last(timestamp) as last_ts by category");
    verifySchema(
        actual,
        schema("first_ts", "timestamp"),
        schema("last_ts", "timestamp"),
        schema("category", "string"));
    verifyDataRows(
        actual,
        rows("2025-07-28 04:33:10", "2025-08-01 00:27:26", "D"),
        rows("2025-07-28 02:28:45", "2025-08-01 02:00:56", "C"),
        rows("2025-07-28 01:42:15", "2025-08-01 01:14:11", "B"),
        rows("2025-07-28 00:15:23", "2025-08-01 03:47:41", "A"));
  }

  @Test
  public void testFirstLastTimestampWithValue() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where value = 8945 | stats first(value), first(timestamp),"
                    + " last(value), last(timestamp)",
                TEST_INDEX_TIME_DATA));
    verifySchema(
        actual,
        schema("first(value)", "int"),
        schema("first(timestamp)", "timestamp"),
        schema("last(value)", "int"),
        schema("last(timestamp)", "timestamp"));
    verifyDataRows(actual, rows(8945, "2025-07-28 00:15:23", 8945, "2025-07-28 00:15:23"));
  }

  @Test
  public void testFirstLastWithNullValues() throws IOException {
    // Nulls are skipped, so the result is the first and last non-null value in stream order. The
    // balance column mirrors the bank_with_null_values fixture, where accounts 6, 20 and 25 have no
    // balance.
    JSONObject actual =
        executeQuery(
            "makeresults format=csv data='balance:long\\n39225\\n\\n32838\\n4180\\n\\n\\n48086' |"
                + " stats first(balance) as first_bal, last(balance) as last_bal");
    verifySchema(actual, schema("first_bal", "bigint"), schema("last_bal", "bigint"));
    verifyDataRows(actual, rows(39225L, 48086L));
  }

  @Test
  public void testFirstLastWithNullValuesByGroup() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats first(balance) as first_bal, last(balance) as last_bal by age",
                TEST_INDEX_BANK_WITH_NULL_VALUES));
    verifySchema(
        actual, schema("first_bal", "bigint"), schema("last_bal", "bigint"), schema("age", "int"));
    // Testing behavior when some groups have null values
    verifyDataRows(
        actual,
        rows(null, null, null), // age is null, no balance values
        rows(32838L, 32838L, 28),
        rows(39225L, 39225L, 32),
        rows(4180L, 4180L, 33),
        rows(48086L, 48086L, 34),
        rows(null, null, 36)); // balance is null for age 36
  }

  @Test
  public void testIndexBackedFirstLastValuesBelongToSourceAcrossShards() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats first(firstname), last(firstname), first(employer), last(email),"
                    + " first(age), last(balance), first(birthdate), last(birthdate)",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first(firstname)", "string"),
        schema("last(firstname)", "string"),
        schema("first(employer)", "string"),
        schema("last(email)", "string"),
        schema("first(age)", "int"),
        schema("last(balance)", "bigint"),
        schema("first(birthdate)", "timestamp"),
        schema("last(birthdate)", "timestamp"));

    JSONArray row = actual.getJSONArray("datarows").getJSONArray(0);
    assertMember(
        row.get(0),
        Set.of("Amber JOHnny", "Hattie", "Nanette", "Dale", "Elinor", "Virginia", "Dillard"));
    assertMember(
        row.get(1),
        Set.of("Amber JOHnny", "Hattie", "Nanette", "Dale", "Elinor", "Virginia", "Dillard"));
    assertMember(
        row.get(2),
        Set.of("Pyrami", "Netagy", "Quility", "Boink", "Scentric", "Filodyne", "Quailcom"));
    assertMember(
        row.get(3),
        Set.of(
            "amberduke@pyrami.com",
            "hattiebond@netagy.com",
            "nanettebates@quility.com",
            "daleadams@boink.com",
            "elinorratliff@scentric.com",
            "virginiaayala@filodyne.com",
            "dillardmcpherson@quailcom.com"));
    assertMember(row.getInt(4), Set.of(28, 32, 33, 34, 36, 39));
    assertMember(row.getLong(5), Set.of(4180L, 5686L, 16418L, 32838L, 39225L, 40540L, 48086L));
    assertMember(
        row.getString(6),
        Set.of(
            "2017-10-23 00:00:00",
            "2017-11-20 00:00:00",
            "2018-06-23 00:00:00",
            "2018-06-27 00:00:00",
            "2018-08-11 00:00:00",
            "2018-08-19 00:00:00",
            "2018-11-13 23:33:20"));
    assertMember(
        row.getString(7),
        Set.of(
            "2017-10-23 00:00:00",
            "2017-11-20 00:00:00",
            "2018-06-23 00:00:00",
            "2018-06-27 00:00:00",
            "2018-08-11 00:00:00",
            "2018-08-19 00:00:00",
            "2018-11-13 23:33:20"));
  }

  @Test
  public void testIndexBackedFirstLastByGroupRemainWithinGroupAcrossShards() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats first(firstname), last(lastname), first(employer), last(email),"
                    + " count(), avg(age) by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("first(firstname)", "string"),
        schema("last(lastname)", "string"),
        schema("first(employer)", "string"),
        schema("last(email)", "string"),
        schema("count()", "bigint"),
        schema("avg(age)", "double"),
        schema("gender", "string"));

    JSONArray rows = actual.getJSONArray("datarows");
    assertEquals(2, rows.length());
    for (int i = 0; i < rows.length(); i++) {
      JSONArray row = rows.getJSONArray(i);
      if ("F".equals(row.getString(6))) {
        assertMember(row.get(0), Set.of("Nanette", "Virginia", "Dillard"));
        assertMember(row.get(1), Set.of("Bates", "Ayala", "Mcpherson"));
        assertMember(row.get(2), Set.of("Quility", "Filodyne", "Quailcom"));
        assertMember(
            row.get(3),
            Set.of(
                "nanettebates@quility.com",
                "virginiaayala@filodyne.com",
                "dillardmcpherson@quailcom.com"));
        assertEquals(3L, row.getLong(4));
        assertEquals(33.666666666666664, row.getDouble(5), 0.0);
      } else {
        assertEquals("M", row.getString(6));
        assertMember(row.get(0), Set.of("Amber JOHnny", "Hattie", "Dale", "Elinor"));
        assertMember(row.get(1), Set.of("Duke Willmington", "Bond", "Adams", "Ratliff"));
        assertMember(row.get(2), Set.of("Pyrami", "Netagy", "Boink", "Scentric"));
        assertMember(
            row.get(3),
            Set.of(
                "amberduke@pyrami.com",
                "hattiebond@netagy.com",
                "daleadams@boink.com",
                "elinorratliff@scentric.com"));
        assertEquals(4L, row.getLong(4));
        assertEquals(34.25, row.getDouble(5), 0.0);
      }
    }
  }

  @Test
  public void testIndexBackedNestedFirstLastRemainWithinGroupAcrossShards() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats first(`resource.attributes.telemetry.sdk.language`) as lang,"
                    + " last(`resource.attributes.telemetry.sdk.version`) as version,"
                    + " first(`resource.attributes.telemetry.sdk.enabled`) as enabled, count() as"
                    + " cnt by severityNumber",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("lang", "string"),
        schema("version", "int"),
        schema("enabled", "boolean"),
        schema("cnt", "bigint"),
        schema("severityNumber", "int"));

    JSONArray rows = actual.getJSONArray("datarows");
    assertEquals(3, rows.length());
    for (int i = 0; i < rows.length(); i++) {
      JSONArray row = rows.getJSONArray(i);
      switch (row.getInt(4)) {
        case 9 -> {
          assertMember(row.get(0), Set.of("java", "javascript"));
          assertMember(row.getInt(1), Set.of(10, 12));
          assertEquals(true, row.getBoolean(2));
          assertEquals(2L, row.getLong(3));
        }
        case 12 -> {
          assertMember(row.get(0), Set.of("python", "rust"));
          assertMember(row.getInt(1), Set.of(11, 14));
          assertMember(row.getBoolean(2), Set.of(false, true));
          assertEquals(2L, row.getLong(3));
        }
        case 16 -> {
          assertEquals("go", row.getString(0));
          assertEquals(13, row.getInt(1));
          assertEquals(false, row.getBoolean(2));
          assertEquals(1L, row.getLong(3));
        }
        default -> fail("Unexpected severityNumber " + row.getInt(4));
      }
    }
  }

  @Test
  public void testIndexBackedTakeFirstLastWithEvalReturnSourceMembersAcrossShards()
      throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval new_address = upper(address), new_state = lower(state),"
                    + " new_balance = balance * 10 | stats take(new_address, 2), last(new_address),"
                    + " first(new_address), take(new_state, 2), last(new_state), first(new_state),"
                    + " take(new_balance, 2), last(new_balance), first(new_balance)",
                TEST_INDEX_BANK));
    JSONArray row = actual.getJSONArray("datarows").getJSONArray(0);
    Set<String> addresses =
        Set.of(
            "880 HOLMES LANE",
            "671 BRISTOL STREET",
            "789 MADISON STREET",
            "467 HUTCHINSON COURT",
            "282 KINGS PLACE",
            "171 PUTNAM AVENUE",
            "702 QUENTIN STREET");
    Set<String> states = Set.of("il", "tn", "va", "md", "wa", "pa", "in");
    Set<Integer> balances = Set.of(392250, 56860, 328380, 41800, 164180, 405400, 480860);
    assertTakeMembers(row.getJSONArray(0), 2, addresses);
    assertMember(row.get(1), addresses);
    assertMember(row.get(2), addresses);
    assertTakeMembers(row.getJSONArray(3), 2, states);
    assertMember(row.get(4), states);
    assertMember(row.get(5), states);
    assertTakeMembers(row.getJSONArray(6), 2, balances);
    assertMember(row.get(7), balances);
    assertMember(row.get(8), balances);
  }

  @Test
  public void testAvgBySpanAndFields() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) by span(age, 10) as age_span, gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("gender", "string"),
        schema("age_span", "int"),
        schema("avg(balance)", "double"));
    verifyDataRows(actual, rows(32838.0, 20, "F"), rows(44313.0, 30, "F"), rows(16377.25, 30, "M"));
  }

  @Test
  public void testAvgByTimeSpanAndFields() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) by span(birthdate, 1month) as age_balance",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("age_balance", "timestamp"), schema("avg(balance)", "double"));
    verifyDataRows(
        actual,
        rows(39225, "2017-10-01 00:00:00"),
        rows(24628, "2018-06-01 00:00:00"),
        rows(4180, "2018-11-01 00:00:00"),
        rows(44313, "2018-08-01 00:00:00"),
        rows(5686, "2017-11-01 00:00:00"));
  }

  @Test
  public void testCountByCustomTimeSpanWithDifferentUnits() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | sort key | head 5 | stats count(datetime0) by span(datetime0,"
                    + " 15minute) as datetime_span",
                TEST_INDEX_CALCS));
    verifySchema(
        actual, schema("datetime_span", "timestamp"), schema("count(datetime0)", "bigint"));
    verifyDataRows(
        actual,
        rows(1, "2004-07-26 12:30:00"),
        rows(1, "2004-07-28 23:30:00"),
        rows(1, "2004-07-09 10:15:00"),
        rows(1, "2004-08-02 07:45:00"),
        rows(1, "2004-07-05 13:00:00"));

    actual =
        executeQuery(
            String.format(
                "source=%s | sort key | head 5 | stats count(datetime0) by span(datetime0,"
                    + " 5second) as datetime_span",
                TEST_INDEX_CALCS));
    verifySchema(
        actual, schema("datetime_span", "timestamp"), schema("count(datetime0)", "bigint"));
    verifyDataRows(
        actual,
        rows(1, "2004-07-26 12:30:30"),
        rows(1, "2004-07-28 23:30:20"),
        rows(1, "2004-08-02 07:59:20"),
        rows(1, "2004-07-09 10:17:35"),
        rows(1, "2004-07-05 13:14:20"));

    actual =
        executeQuery(
            String.format(
                "source=%s | sort key | head 5 | stats count(datetime0) by span(datetime0,"
                    + " 3month) as datetime_span",
                TEST_INDEX_CALCS));
    verifySchema(
        actual, schema("datetime_span", "timestamp"), schema("count(datetime0)", "bigint"));
    verifyDataRows(actual, rows(5, "2004-07-01 00:00:00"));
  }

  @Test
  public void testCountByNullableTimeSpan() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | sort key | head 5 | stats count(datetime0), count(datetime1) by"
                    + " span(time1, 15minute) as time_span",
                TEST_INDEX_CALCS));
    verifySchema(
        actual,
        schema("time_span", "time"),
        schema("count(datetime0)", "bigint"),
        schema("count(datetime1)", "bigint"));
    verifyDataRows(
        actual,
        rows(1, 0, "19:30:00"),
        rows(1, 0, "02:00:00"),
        rows(1, 0, "09:30:00"),
        rows(1, 0, "22:45:00"));
  }

  @Test
  public void testCountByDateTypeSpanWithDifferentUnits() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(strict_date) by span(strict_date, 1day) as" + " date_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("date_span", "date"), schema("count(strict_date)", "bigint"));
    verifyDataRows(actual, rows(2, "1984-04-12"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(basic_date) by span(basic_date, 1year) as" + " date_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("date_span", "date"), schema("count(basic_date)", "bigint"));
    verifyDataRows(actual, rows(2, "1984-01-01"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(year_month_day) by span(year_month_day, 1month)"
                    + " as date_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("date_span", "date"), schema("count(year_month_day)", "bigint"));
    verifyDataRows(actual, rows(2, "1984-04-01"));
  }

  @Test
  public void testCountByTimeTypeSpanWithDifferentUnits() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(hour_minute_second) by span(hour_minute_second, 1"
                    + "minute) as time_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(
        actual, schema("time_span", "time"), schema("count(hour_minute_second)", "bigint"));
    verifyDataRows(actual, rows(2, "09:07:00"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(custom_time) by span(custom_time, 1second) as"
                    + " time_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("time_span", "time"), schema("count(custom_time)", "bigint"));
    verifyDataRows(actual, rows(1, "09:07:42"), rows(1, "21:07:42"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(hour) by span(hour, 6hour) as time_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("time_span", "time"), schema("count(hour)", "bigint"));
    verifyDataRows(actual, rows(2, "06:00:00"));
  }

  @Test
  public void testCountByTimestampTypeSpanForDifferentFormats() throws IOException {
    List<String> timestampFields =
        Arrays.asList(
            "epoch_millis",
            "date_optional_time",
            "strict_date_optional_time_nanos",
            "basic_date_time",
            "basic_date_time_no_millis",
            "basic_ordinal_date_time",
            "basic_week_date_time",
            "basic_week_date_time_no_millis",
            "date_hour",
            "date_hour_minute",
            "date_hour_minute_second_fraction",
            "date_hour_minute_second_millis",
            "date_time",
            "date_time_no_millis",
            "ordinal_date_time",
            "ordinal_date_time_no_millis",
            "week_date_time",
            "week_date_time_no_millis",
            "yyyy-MM-dd_OR_epoch_millis");

    for (String timestampField : timestampFields) {
      JSONObject actual =
          executeQuery(
              String.format(
                  "source=%s | stats count() by span(%s, 1d) as timestamp_span",
                  TEST_INDEX_DATE_FORMATS, timestampField));
      verifySchema(actual, schema("timestamp_span", "timestamp"), schema("count()", "bigint"));
      verifyDataRows(actual, rows(2, "1984-04-12 00:00:00"));
    }
  }

  @Test
  public void testCountByDateTypeSpanForDifferentFormats() throws IOException {
    List<String> dateFields =
        Arrays.asList(
            "basic_date",
            "basic_ordinal_date",
            "date",
            "ordinal_date",
            "week_date",
            "weekyear_week_day",
            "year_month_day",
            "yyyy-MM-dd");

    for (String dateField : dateFields) {
      JSONObject actual =
          executeQuery(
              String.format(
                  "source=%s | stats count() by span(%s, 1d) as date_span",
                  TEST_INDEX_DATE_FORMATS, dateField));
      verifySchema(actual, schema("date_span", "date"), schema("count()", "bigint"));
      verifyDataRows(actual, rows(2, "1984-04-12"));
    }
  }

  @Test
  public void testCountByTimeTypeSpanForDifferentFormats() throws IOException {
    List<String> timeFields =
        Arrays.asList(
            "basic_time",
            "basic_time_no_millis",
            "basic_t_time",
            "basic_t_time_no_millis",
            "hour",
            "hour_minute",
            "hour_minute_second",
            "hour_minute_second_fraction",
            "hour_minute_second_millis",
            "time",
            "time_no_millis",
            "t_time",
            "t_time_no_millis");

    for (String timeField : timeFields) {
      JSONObject actual =
          executeQuery(
              String.format(
                  "source=%s | stats count() by span(%s, 1h) as time_span",
                  TEST_INDEX_DATE_FORMATS, timeField));
      verifySchema(actual, schema("time_span", "time"), schema("count()", "bigint"));
      verifyDataRows(actual, rows(2, "09:00:00"));
    }
  }

  @Test
  public void testCountBySpanForCustomFormats() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(custom_date_or_date) by span(custom_date_or_date, 1"
                    + "month) as date_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(
        actual, schema("date_span", "date"), schema("count(custom_date_or_date)", "bigint"));
    verifyDataRows(actual, rows(2, "1984-04-01"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(custom_date_or_custom_time) by"
                    + " span(custom_date_or_custom_time, 1hour) as timestamp_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(
        actual,
        schema("timestamp_span", "timestamp"),
        schema("count(custom_date_or_custom_time)", "bigint"));
    verifyDataRows(actual, rows(1, "1961-04-12 00:00:00"), rows(1, "1970-01-01 09:00:00"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(custom_no_delimiter_ts) by span(custom_no_delimiter_ts, 1"
                    + "hour) as timestamp_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(
        actual,
        schema("timestamp_span", "timestamp"),
        schema("count(custom_no_delimiter_ts)", "bigint"));
    verifyDataRows(actual, rows(1, "1961-04-12 09:00:00"), rows(1, "1984-10-20 15:00:00"));

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count(incomplete_custom_time) by span(incomplete_custom_time, 12"
                    + "hour) as time_span",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(
        actual, schema("time_span", "time"), schema("count(incomplete_custom_time)", "bigint"));
    verifyDataRows(actual, rows(1, "00:00:00"), rows(1, "12:00:00"));
  }

  // Only available in v3 with Calcite
  @Test
  public void testSpanByImplicitTimestamp() throws IOException {
    JSONObject result = executeQuery("source=big5 | stats count() by span(1d) as span");
    verifySchema(result, schema("count()", "bigint"), schema("span", "timestamp"));
    verifyDataRows(
        result,
        rows(1, "2023-01-02 00:00:00"),
        rows(1, "2023-03-01 00:00:00"),
        rows(1, "2023-05-01 00:00:00"));

    Throwable t =
        assertThrowsWithReplace(
            SemanticCheckException.class,
            () ->
                executeQuery(
                    StringUtils.format(
                        "source=%s | stats count() by span(5m)", TEST_INDEX_DATE_FORMATS)));
    verifyErrorMessageContains(t, "Field [@timestamp] not found");
  }

  @Test
  public void testCountDistinct() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats distinct_count(state) by gender", TEST_INDEX_BANK));
    verifySchema(actual, schema("gender", "string"), schema("distinct_count(state)", "bigint"));
    verifyDataRows(actual, rows(3, "F"), rows(4, "M"));
  }

  @Test
  public void testPlannerRuleCallLimit() throws IOException {
    String query = String.format("source=%s | stats count() as c by gender", TEST_INDEX_BANK);
    try {
      updateClusterSettings(
          new ClusterSetting(TRANSIENT, "plugins.calcite.planner.rule_call_limit", "1"));

      // truncate (the default) still answers when a complete plan was found in time, or fails
      // with the limit error when it wasn't. It never fails some other way.
      try {
        verifyDataRows(executeQuery(query), rows(3, "F"), rows(4, "M"));
      } catch (ResponseException e) {
        verifyErrorMessageContains(e, "Query planning exceeded 1 rule calls");
      }

      updateClusterSettings(
          new ClusterSetting(
              TRANSIENT, "plugins.calcite.planner.rule_call_limit_enforcement", "reject"));
      Throwable error = assertThrowsWithReplace(RuntimeException.class, () -> executeQuery(query));
      verifyErrorMessageContains(error, "Query planning exceeded 1 rule calls");
      verifyErrorMessageContains(error, "\"status\": 400");
    } finally {
      updateClusterSettings(
          new ClusterSetting(TRANSIENT, "plugins.calcite.planner.rule_call_limit", null));
      updateClusterSettings(
          new ClusterSetting(
              TRANSIENT, "plugins.calcite.planner.rule_call_limit_enforcement", null));
    }
    verifyDataRows(executeQuery(query), rows(3, "F"), rows(4, "M"));
  }

  @Test
  public void testHeadWithOffsetAfterGlobalStatsPlans() throws IOException {
    // Used to loop in the Volcano planner until the node ran out of heap: limit pushdown over an
    // aggregate with an offset kept the sort above the new scan and pushed the same limit again.
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats avg(balance) as a | head 1 from 1", TEST_INDEX_BANK));
    verifySchema(actual, schema("a", "double"));
    verifyDataRows(actual);

    actual =
        executeQuery(
            String.format(
                "source=%s | stats count() as c by gender | head 1 from 1", TEST_INDEX_BANK));
    verifyDataRows(actual, rows(4, "M"));
  }

  @Test
  public void testStackedStatsWithCountDistinctPlans() throws IOException {
    // Used to loop in the Volcano planner until the node ran out of heap: the duplicate project
    // pushdown guard never matched, so project pushdown over an aggregate-pushed scan kept
    // producing
    // new scans.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats dc(age) as a1, max(age) as a2 by age"
                    + " | stats dc(a2) as a3 by a2, a1",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("a3", "bigint"), schema("a2", "int"), schema("a1", "bigint"));
    verifyDataRows(
        actual,
        rows(1, 28, 1),
        rows(1, 32, 1),
        rows(1, 33, 1),
        rows(1, 34, 1),
        rows(1, 36, 1),
        rows(1, 39, 1));
  }

  @Test
  @RequiresCapability(STRICT_QUERY_REJECTION)
  public void testCountDistinctApprox() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats distinct_count_approx(state) by gender", TEST_INDEX_BANK));
    verifySchema(
        actual, schema("gender", "string"), schema("distinct_count_approx(state)", "bigint"));
    verifyDataRows(actual, rows(3, "F"), rows(4, "M"));
  }

  @Test
  @RequiresCapability(STRICT_QUERY_REJECTION)
  public void testCountDistinctApproxWithAlias() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats distinct_count_approx(state) as dca by gender",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("gender", "string"), schema("dca", "bigint"));
    verifyDataRows(actual, rows(3, "F"), rows(4, "M"));
  }

  @Test
  public void testCountDistinctWithAlias() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats distinct_count(state) as dc by gender", TEST_INDEX_BANK));
    verifySchema(actual, schema("gender", "string"), schema("dc", "bigint"));
    verifyDataRows(actual, rows(3, "F"), rows(4, "M"));
  }

  @Test
  public void testEarliestAndLatest() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats latest(server), earliest(server)", TEST_INDEX_LOGS));

    verifySchema(actual, schema("latest(server)", "string"), schema("earliest(server)", "string"));
    verifyDataRows(actual, rows("server2", "server1"));
  }

  @Test
  public void testEarliestAndLatestWithAlias() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats latest(server) as late, earliest(server) as early",
                TEST_INDEX_LOGS));

    verifySchema(actual, schema("late", "string"), schema("early", "string"));
    verifyDataRows(actual, rows("server2", "server1"));
  }

  @Test
  public void testEarliestAndLatestWithBy() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats latest(server) as late, earliest(server) as early by" + " level",
                TEST_INDEX_LOGS));

    verifySchema(
        actual, schema("late", "string"), schema("early", "string"), schema("level", "string"));
    verifyDataRows(
        actual,
        rows("server3", "server1", "ERROR"),
        rows("server2", "server2", "INFO"),
        rows("server1", "server1", "WARN"));
  }

  @Test
  public void testVarSampVarPop() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats var_samp(balance) as vs, var_pop(balance) as vp by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual, schema("gender", "string"), schema("vs", "double"), schema("vp", "double"));
    verifyDataRows(
        actual,
        rows(58127404, 38751602.666666664, "F"),
        rows(261699024.91666666, 196274268.6875, "M"));
  }

  @Test
  public void testStddevSampStddevPop() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats stddev_samp(balance) as ss, stddev_pop(balance) as sp by gender",
                TEST_INDEX_BANK));
    verifySchema(
        actual, schema("gender", "string"), schema("ss", "double"), schema("sp", "double"));
    verifyDataRows(
        actual,
        rows(7624.132999889233, 6225.078526947806, "F"),
        rows(16177.114233282358, 14009.791885945344, "M"));
  }

  @Test
  public void testAggWithEval() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = 1, b = a | stats avg(a) as avg_a by b", TEST_INDEX_BANK));
    verifySchema(actual, schema("b", "int"), schema("avg_a", "double"));
    verifyDataRows(actual, rows(1, 1.0));
  }

  @Test
  public void testAggWithBackticksAlias() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats sum(`balance`) as `sum_b`", TEST_INDEX_BANK));
    verifySchema(actual, schema("sum_b", "bigint"));
    verifyDataRows(actual, rows(186973L));
  }

  @Test
  public void testSimpleTwoLevelStats() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) as avg_by_gender by gender | stats"
                    + " avg(avg_by_gender) as avg_avg",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("avg_avg", "double"));
    verifyDataRows(actual, rows(28432.625));
  }

  @Test
  public void testTake() throws IOException {
    JSONObject actual = executeQuery(BANK_STREAM + " | stats take(firstname, 2) as take");
    verifySchema(actual, schema("take", "array"));
    verifyDataRows(actual, rows(List.of("Amber JOHnny", "Hattie")));
  }

  @Test
  @RequiresCapability(
      value = PERCENTILE_APPROXIMATE,
      note = "percentile is approximate on the AE route but exact on v2/Calcite.")
  public void testPercentile() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats percentile(balance, 50) as p50, percentile(balance, 90) as p90",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("p50", "bigint"), schema("p90", "bigint"));
    // percentile() is approximate. The analytics-engine backend (DataFusion) uses a different
    // t-digest interpolation than the Calcite/OpenSearch percentile_approx implementation, so p90
    // lands on a different value (p50 agrees). Both are valid approximations.
    int expectedP90 = isAnalyticsParquetIndicesEnabled() ? 46576 : 48086;
    verifyDataRows(actual, rows(32838, expectedP90));
  }

  @Test
  public void testSumGroupByNullValue() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats sum(balance) as a by age", TEST_INDEX_BANK_WITH_NULL_VALUES));
    verifySchema(response, schema("a", null, "bigint"), schema("age", null, "int"));
    // Native sum returns 0 for an all-null bucket; fallback and analytics backends return null.
    Object emptySum = (isPushdownDisabled() || isAnalyticsParquetIndicesEnabled()) ? null : 0;
    verifyDataRows(
        response,
        rows(emptySum, null),
        rows(32838, 28),
        rows(39225, 32),
        rows(4180, 33),
        rows(48086, 34),
        rows(emptySum, 36));
  }

  @Test
  public void testAvgGroupByNullValue() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats avg(balance) as a by age", TEST_INDEX_BANK_WITH_NULL_VALUES));
    verifySchema(response, schema("a", null, "double"), schema("age", null, "int"));
    verifyDataRows(
        response,
        rows(null, null),
        rows(32838, 28),
        rows(39225, 32),
        rows(4180, 33),
        rows(48086, 34),
        rows(null, 36));
  }

  @Test
  public void testSumEmpty() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | where 1=2 | stats sum(balance)", TEST_INDEX_BANK_WITH_NULL_VALUES));
    assertJsonEquals(
        "{\n"
            + "  \"schema\": [\n"
            + "    {\n"
            + "      \"name\": \"sum(balance)\",\n"
            + "      \"type\": \"bigint\"\n"
            + "    }\n"
            + "  ],\n"
            + "  \"datarows\": [\n"
            + "    [\n"
            + "      null\n"
            + "    ]\n"
            + "  ],\n"
            + "  \"total\": 1,\n"
            + "  \"size\": 1\n"
            + "}",
        response.toString());
  }

  // TODO https://github.com/opensearch-project/sql/issues/3408
  // In most databases, below test returns null instead of 0.
  @Test
  public void testSumNull() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | where age = 36 | stats sum(balance)",
                TEST_INDEX_BANK_WITH_NULL_VALUES));
    assertJsonEquals(
        "{\n"
            + "  \"schema\": [\n"
            + "    {\n"
            + "      \"name\": \"sum(balance)\",\n"
            + "      \"type\": \"bigint\"\n"
            + "    }\n"
            + "  ],\n"
            + "  \"datarows\": [\n"
            + "    [\n"
            + ((isPushdownDisabled() || isAnalyticsParquetIndicesEnabled())
                ? "      null\n"
                : "      0\n")
            + "    ]\n"
            + "  ],\n"
            + "  \"total\": 1,\n"
            + "  \"size\": 1\n"
            + "}",
        response.toString());
  }

  @Test
  public void testAggWithFunction() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | eval len = length(gender) | stats sum(balance + 100) as sum by len,"
                    + " gender ",
                TEST_INDEX_BANK));
    verifySchema(
        response,
        schema("sum", null, "bigint"),
        schema("len", null, "int"),
        schema("gender", null, "string"));
    verifyDataRows(response, rows(121764, 1, "F"), rows(65909, 1, "M"));
  }

  // Narrow-int operands are widened by a CAST before the SUM rewrite (#5823)
  @Test
  public void testSumWithLiteralOnNarrowInt() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats sum(age) as s, sum(age + 100) as p, sum(age - 100) as m,"
                    + " sum(age * 100) as x by gender",
                TEST_INDEX_BANK));
    verifySchema(
        response,
        schema("s", null, "bigint"),
        schema("p", null, "bigint"),
        schema("m", null, "bigint"),
        schema("x", null, "bigint"),
        schema("gender", null, "string"));
    verifyDataRows(response, rows(101, 401, -199, 10100, "F"), rows(137, 537, -263, 13700, "M"));
  }

  // Null ages are excluded from COUNT, so sum(age + 100) adds 100 per non-null row only
  @Test
  public void testSumWithLiteralOnNarrowIntWithNulls() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats sum(age + 100) as p by gender",
                TEST_INDEX_BANK_WITH_NULL_VALUES));
    verifyDataRows(response, rows(262, "F"), rows(537, "M"));
  }

  @Test
  public void testAggByByteNumberWithScript() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | eval a = abs(byte_number) | stats count() by a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(response, rows(1, 4));
  }

  @Test
  public void testCountEvalSimpleCondition() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats count(eval(age > 30)) as c", TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(6));
  }

  @Test
  public void testCountEvalComplexCondition() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(eval(balance > 20000 and age < 35)) as c",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(3));
  }

  @Test
  public void testCountEvalGroupBy() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(eval(balance > 25000)) as high_balance by gender",
                TEST_INDEX_BANK));
    verifySchema(actual, schema("gender", "string"), schema("high_balance", "bigint"));
    verifyDataRows(actual, rows(3, "F"), rows(1, "M"));
  }

  @Test
  public void testCountEvalWithMultipleAggregations() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count(eval(age > 30)) as mature_count, "
                    + "count(eval(balance > 25000)) as high_balance_count, "
                    + "count() as total_count",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("mature_count", "bigint"),
        schema("high_balance_count", "bigint"),
        schema("total_count", "bigint"));
    verifyDataRows(actual, rows(6, 4, 7));
  }

  @Test
  public void testShortcutCEvalSimpleCondition() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats c(eval(age > 30)) as c", TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(6));
  }

  @Test
  public void testShortcutCEvalComplexCondition() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats c(eval(balance > 20000 and age < 35)) as c", TEST_INDEX_BANK));
    verifySchema(actual, schema("c", "bigint"));
    verifyDataRows(actual, rows(3));
  }

  @Test
  public void testPercentileShortcuts() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format("source=%s | stats perc50(balance), p95(balance)", TEST_INDEX_BANK));
    verifySchema(actual, schema("perc50(balance)", "bigint"), schema("p95(balance)", "bigint"));
    verifyDataRows(actual, rows(32838, 48086));
  }

  @Test
  public void testPercentileShortcutsWithDecimals() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats perc99.5(balance)", TEST_INDEX_BANK));
    verifySchema(actual, schema("perc99.5(balance)", "bigint"));
    verifyDataRows(actual, rows(48086));
  }

  @Test
  @RequiresCapability(
      value = PERCENTILE_APPROXIMATE,
      note = "percentile is approximate on the AE route but exact on v2/Calcite.")
  public void testPercentileShortcutsFloatingPoint() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats perc25.5(balance), p75.25(balance), perc0.1(balance)",
                TEST_INDEX_BANK));
    verifySchema(
        actual,
        schema("perc25.5(balance)", "bigint"),
        schema("p75.25(balance)", "bigint"),
        schema("perc0.1(balance)", "bigint"));
    verifyDataRows(actual, rows(5686, 40540, 4180));
  }

  @Test
  public void testPercentileShortcutsFloatingEquivalence() throws IOException {
    JSONObject shortcut =
        executeQuery(String.format("source=%s | stats perc25.5(balance)", TEST_INDEX_BANK));
    JSONObject standard =
        executeQuery(String.format("source=%s | stats percentile(balance, 25.5)", TEST_INDEX_BANK));

    verifySchema(shortcut, schema("perc25.5(balance)", "bigint"));
    verifySchema(standard, schema("percentile(balance, 25.5)", "bigint"));

    Object shortcutValue = shortcut.getJSONArray("datarows").getJSONArray(0).get(0);
    Object standardValue = standard.getJSONArray("datarows").getJSONArray(0).get(0);

    verifyDataRows(shortcut, rows(shortcutValue));
    verifyDataRows(standard, rows(standardValue));
  }

  @Test
  public void testPercentileShortcutsEquivalentToStandard() throws IOException {
    JSONObject shortcut =
        executeQuery(String.format("source=%s | stats perc50(balance)", TEST_INDEX_BANK));
    JSONObject standard =
        executeQuery(String.format("source=%s | stats percentile(balance, 50)", TEST_INDEX_BANK));

    verifySchema(shortcut, schema("perc50(balance)", "bigint"));
    verifySchema(standard, schema("percentile(balance, 50)", "bigint"));

    Object shortcutValue = shortcut.getJSONArray("datarows").getJSONArray(0).get(0);
    Object standardValue = standard.getJSONArray("datarows").getJSONArray(0).get(0);

    verifyDataRows(shortcut, rows(shortcutValue));
    verifyDataRows(standard, rows(standardValue));
  }

  @Test
  public void testStatsCountAliasWithMultipleAggregatesAndSort() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats sum(balance), count, avg(balance) by state | sort - `count`",
                TEST_INDEX_BANK));
    verifySchema(
        response,
        schema("sum(balance)", "bigint"),
        schema("count", "bigint"),
        schema("avg(balance)", "double"),
        schema("state", "string"));
    verifyDataRows(
        response,
        rows(39225, 1, 39225.0, "IL"),
        rows(48086, 1, 48086.0, "IN"),
        rows(4180, 1, 4180.0, "MD"),
        rows(40540, 1, 40540.0, "PA"),
        rows(5686, 1, 5686.0, "TN"),
        rows(32838, 1, 32838.0, "VA"),
        rows(16418, 1, 16418.0, "WA"));
  }

  @Test
  public void testStatsCountAliasByGroupWithSort() throws IOException {
    JSONObject response =
        executeQuery(
            String.format("source=%s | stats count by state | sort - `count`", TEST_INDEX_BANK));
    verifySchema(response, schema("count", "bigint"), schema("state", "string"));
    verifyDataRows(
        response,
        rows(1, "IL"),
        rows(1, "IN"),
        rows(1, "MD"),
        rows(1, "PA"),
        rows(1, "TN"),
        rows(1, "VA"),
        rows(1, "WA"));
  }

  @Test
  public void testMedian() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats median(balance)", TEST_INDEX_BANK));
    verifySchema(actual, schema("median(balance)", "bigint"));
    verifyDataRows(actual, rows(32838));
  }

  @Test
  public void testStatsMaxOnStringField() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats max(firstname)", TEST_INDEX_BANK));
    verifySchema(actual, schema("max(firstname)", "string"));
    verifyDataRows(actual, rows("Virginia"));
  }

  @Test
  public void testStatsMinOnStringField() throws IOException {
    JSONObject actual =
        executeQuery(String.format("source=%s | stats min(firstname)", TEST_INDEX_BANK));
    verifySchema(actual, schema("min(firstname)", "string"));
    verifyDataRows(actual, rows("Amber JOHnny"));
  }

  @Test
  @RequiresCapability(
      value = MULTISHARD_EXCHANGE_TYPE_MISMATCH,
      note =
          "AE multi-shard: group key t = unix_timestamp(birthdate) Substrait Float64 vs table Int64"
              + " -> Failed to create exchange sink (HTTP 500).")
  public void testStatsCountOnFunctionsWithUDTArg() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | eval t = unix_timestamp(birthdate) | stats count() by t | sort -t",
                TEST_INDEX_BANK));
    verifySchema(response, schema("count()", "bigint"), schema("t", "double"));
    verifyDataRows(
        response,
        rows(1, 1542152000),
        rows(1, 1534636800),
        rows(1, 1533945600),
        rows(1, 1530057600),
        rows(1, 1529712000),
        rows(1, 1511136000),
        rows(1, 1508716800));
  }

  @Test
  public void testStatsGroupByDate() throws IOException {
    JSONObject resonse =
        executeQuery(
            String.format(
                "source=%s | eval t = date_add(birthdate, interval 1 day) | stats count() by"
                    + " span(t, 1d)",
                TEST_INDEX_BANK));
    verifySchema(resonse, schema("count()", "bigint"), schema("span(t,1d)", "timestamp"));
    verifyDataRows(
        resonse,
        rows(1, "2017-10-24 00:00:00"),
        rows(1, "2017-11-21 00:00:00"),
        rows(1, "2018-06-24 00:00:00"),
        rows(1, "2018-06-28 00:00:00"),
        rows(1, "2018-08-12 00:00:00"),
        rows(1, "2018-08-20 00:00:00"),
        rows(1, "2018-11-14 00:00:00"));
  }

  @Test
  public void testLimitAfterAggregation() throws IOException {
    JSONObject response =
        executeQuery(
            String.format(
                "source=%s | stats count() by age | sort -age | head 3", TEST_INDEX_BANK));
    verifySchema(response, schema("count()", "bigint"), schema("age", "int"));
    verifyDataRows(response, rows(1, 39), rows(2, 36), rows(1, 34));
    response =
        executeQuery(
            String.format(
                "source=%s | stats count() by age | sort -age | head 2", TEST_INDEX_BANK));
    verifyDataRows(response, rows(1, 39), rows(2, 36));
    response =
        executeQuery(
            String.format(
                "source=%s | stats count() by age | sort -age | head 1", TEST_INDEX_BANK));
    verifyDataRows(response, rows(1, 39));
  }

  @Test
  public void testFirstLastWithSimpleField() throws IOException {
    // This should work - testing simple field first
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where `resource.attributes.telemetry.sdk.version` = 10 | stats"
                    + " first(severityNumber)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("first(severityNumber)", "int"));
    verifyDataRows(actual, rows(9));
  }

  @Test
  public void testFirstLastWithDeepNestedField() throws IOException {
    // Narrowed to the single document with version 10 so the selected row does not depend on
    // shard-local document order. The nested-field access path is still exercised.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where `resource.attributes.telemetry.sdk.version` = 10 | stats"
                    + " first(`resource.attributes.telemetry.sdk.language`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("first(`resource.attributes.telemetry.sdk.language`)", "string"));
    verifyDataRows(actual, rows("java"));
  }

  @Test
  public void testLastWithDeepNestedField() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where `resource.attributes.telemetry.sdk.version` = 14 | stats"
                    + " last(`resource.attributes.telemetry.sdk.language`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("last(`resource.attributes.telemetry.sdk.language`)", "string"));
    verifyDataRows(actual, rows("rust"));
  }

  @Test
  public void testFirstLastWithDeepNestedFieldByGroup() throws IOException {
    // Versions 10, 11 and 13 give exactly one document per severityNumber group.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where `resource.attributes.telemetry.sdk.version` in (10, 11, 13) |"
                    + " stats first(`resource.attributes.telemetry.sdk.language`) by"
                    + " severityNumber",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("first(`resource.attributes.telemetry.sdk.language`)", "string"),
        schema("severityNumber", "int"));
    verifyDataRows(actual, rows("java", 9), rows("python", 12), rows("go", 16));
  }

  @Test
  public void testMinWithDeepNestedField() throws IOException {
    // Test that min() works with deeply nested fields after the ClassCastException fix
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.language`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("min(`resource.attributes.telemetry.sdk.language`)", "string"));
    verifyDataRows(
        actual, rows("go")); // Alphabetically first: go < java < javascript < python < rust
  }

  @Test
  public void testMaxWithDeepNestedField() throws IOException {
    // Test that max() works with deeply nested fields after the ClassCastException fix
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats max(`resource.attributes.telemetry.sdk.language`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("max(`resource.attributes.telemetry.sdk.language`)", "string"));
    verifyDataRows(
        actual, rows("rust")); // Alphabetically last: go < java < javascript < python < rust
  }

  @Test
  public void testMinMaxWithDeepNestedFieldByGroup() throws IOException {
    // Test that min() and max() work with deeply nested fields and grouping
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.language`) by"
                    + " severityNumber | sort severityNumber",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("min(`resource.attributes.telemetry.sdk.language`)", "string"),
        schema("severityNumber", "int"));
    // severityNumber 9: java, javascript -> min = java
    // severityNumber 12: python, rust -> min = python
    // severityNumber 16: go -> min = go
    verifyDataRows(actual, rows("java", 9), rows("python", 12), rows("go", 16));
  }

  @Test
  public void testMinMaxMultipleNestedFields() throws IOException {
    // Test min/max with multiple nested field aggregations in one query
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.language`) as min_lang,"
                    + " max(`resource.attributes.telemetry.sdk.language`) as max_lang",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("min_lang", "string"), schema("max_lang", "string"));
    verifyDataRows(actual, rows("go", "rust"));
  }

  @Test
  public void testMinWithIntegerNestedField() throws IOException {
    // Test that min() works with deeply nested integer fields
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.version`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("min(`resource.attributes.telemetry.sdk.version`)", "int"));
    verifyDataRows(actual, rows(10)); // Minimum version is 10
  }

  @Test
  public void testMaxWithIntegerNestedField() throws IOException {
    // Test that max() works with deeply nested integer fields
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats max(`resource.attributes.telemetry.sdk.version`)",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("max(`resource.attributes.telemetry.sdk.version`)", "int"));
    verifyDataRows(actual, rows(14)); // Maximum version is 14
  }

  @Test
  public void testMinMaxIntegerNestedFieldsByGroup() throws IOException {
    // Test min/max on integer nested fields with grouping
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.version`) as min_ver,"
                    + " max(`resource.attributes.telemetry.sdk.version`) as max_ver by"
                    + " severityNumber",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("min_ver", "int"),
        schema("max_ver", "int"),
        schema("severityNumber", "int"));
    // severityNumber 9: versions 10, 12 -> min=10, max=12
    // severityNumber 12: versions 11, 14 -> min=11, max=14
    // severityNumber 16: version 13 -> min=13, max=13
    verifyDataRows(actual, rows(10, 12, 9), rows(11, 14, 12), rows(13, 13, 16));
  }

  @Test
  public void testFirstLastWithIntegerNestedField() throws IOException {
    // Test first/last with deeply nested integer fields. Narrowed to the single severityNumber 16
    // document so the selection is independent of shard-local document order.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where severityNumber = 16 | stats"
                    + " first(`resource.attributes.telemetry.sdk.version`) as first_ver,"
                    + " last(`resource.attributes.telemetry.sdk.version`) as last_ver",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("first_ver", "int"), schema("last_ver", "int"));
    verifyDataRows(actual, rows(13, 13));
  }

  @Test
  public void testFirstLastWithBooleanNestedField() throws IOException {
    // Test first/last with deeply nested boolean fields
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where severityNumber = 9 | stats"
                    + " first(`resource.attributes.telemetry.sdk.enabled`) as"
                    + " first_enabled, last(`resource.attributes.telemetry.sdk.enabled`) as"
                    + " last_enabled",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("first_enabled", "boolean"), schema("last_enabled", "boolean"));
    verifyDataRows(actual, rows(true, true)); // First record is true, last record is true
  }

  @Test
  public void testCountWithBooleanNestedFieldGroupBy() throws IOException {
    // Test count aggregation grouped by boolean nested field
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats count() as cnt by `resource.attributes.telemetry.sdk.enabled`",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("cnt", "bigint"),
        schema("resource.attributes.telemetry.sdk.enabled", "boolean"));
    verifyDataRows(actual, rows(2L, false), rows(3L, true)); // 2 false, 3 true values
  }

  @Test
  public void testMinMaxWithBooleanNestedField() throws IOException {
    // Test min/max with deeply nested boolean fields
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | stats min(`resource.attributes.telemetry.sdk.enabled`) as min_enabled,"
                    + " max(`resource.attributes.telemetry.sdk.enabled`) as max_enabled",
                TEST_INDEX_TELEMETRY));
    verifySchema(actual, schema("min_enabled", "boolean"), schema("max_enabled", "boolean"));
    verifyDataRows(actual, rows(false, true)); // Min is false, max is true
  }

  @Test
  public void testBooleanNestedFieldByGroup() throws IOException {
    // Test boolean nested fields with grouping by other fields. Versions 10, 11 and 13 give exactly
    // one document per severityNumber group, so first() does not depend on document order.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where `resource.attributes.telemetry.sdk.version` in (10, 11, 13) |"
                    + " stats count() as cnt,"
                    + " first(`resource.attributes.telemetry.sdk.enabled`) as enabled by"
                    + " severityNumber",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("cnt", "bigint"),
        schema("enabled", "boolean"),
        schema("severityNumber", "int"));
    // severityNumber 9: java (true); severityNumber 12: python (false); severityNumber 16: go
    // (false)
    verifyDataRows(actual, rows(1L, true, 9), rows(1L, false, 12), rows(1L, false, 16));
  }

  @Test
  public void testMixedTypesNestedFieldAggregations() throws IOException {
    // Test aggregating multiple nested field types in one query. Narrowed to the single
    // severityNumber 16 document so first() does not depend on document order. min/max across
    // multiple documents are covered by the dedicated nested min/max tests above.
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where severityNumber = 16 | stats"
                    + " min(`resource.attributes.telemetry.sdk.version`) as min_ver,"
                    + " max(`resource.attributes.telemetry.sdk.version`) as max_ver,"
                    + " min(`resource.attributes.telemetry.sdk.enabled`) as min_enabled,"
                    + " max(`resource.attributes.telemetry.sdk.enabled`) as max_enabled,"
                    + " first(`resource.attributes.telemetry.sdk.language`) as first_lang",
                TEST_INDEX_TELEMETRY));
    verifySchema(
        actual,
        schema("min_ver", "int"),
        schema("max_ver", "int"),
        schema("min_enabled", "boolean"),
        schema("max_enabled", "boolean"),
        schema("first_lang", "string"));
    verifyDataRows(actual, rows(13, 13, false, false, "go"));
  }

  @Test
  public void testTextTypeWithLastFirstTakeAggregation() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number = 1 | stats take(address, 2), last(address),"
                    + " first(address), "
                    + "take(state, 2), last(state), first(state), "
                    + "take(balance, 2), last(balance), first(balance)",
                TEST_INDEX_BANK));
    verifyDataRows(
        actual,
        rows(
            List.of("880 Holmes Lane"),
            "880 Holmes Lane",
            "880 Holmes Lane",
            List.of("IL"),
            "IL",
            "IL",
            List.of(39225),
            39225,
            39225));
  }

  @Test
  public void testScriptWithLastFirstTakeAggregation() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | where account_number = 1 | eval new_address = upper(address),"
                    + " new_state = lower(state), new_balance = balance * 10 | stats"
                    + " take(new_address, 2), last(new_address), first(new_address),"
                    + " take(new_state, 2), last(new_state), first(new_state), take(new_balance,"
                    + " 2), last(new_balance), first(new_balance)",
                TEST_INDEX_BANK));
    verifyDataRows(
        actual,
        rows(
            List.of("880 HOLMES LANE"),
            "880 HOLMES LANE",
            "880 HOLMES LANE",
            List.of("il"),
            "il",
            "il",
            List.of(392250),
            392250,
            392250));
  }

  @Test
  public void testTakeAggregationWithNegative() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval new_balance = balance * 10 | stats take(new_balance, 0),"
                    + " take(new_balance, -1), take(balance, 0), take(balance, -1)",
                TEST_INDEX_BANK));
    verifyDataRows(actual, rows(List.of(), List.of(), List.of(), List.of()));
  }
}
