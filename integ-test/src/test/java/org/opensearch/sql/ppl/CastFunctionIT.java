/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl;

import static org.junit.Assert.assertEquals;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_DATATYPE_NONNUMERIC;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_DATATYPE_NUMERIC;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_DATE_FORMATS;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_STATE_COUNTRY;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_STATE_COUNTRY_WITH_NULL;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_WEBLOGS;
import static org.opensearch.sql.util.Capability.IP_UDT_BINARY_REPRESENTATION;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifyErrorMessageContains;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.sql.common.antlr.SyntaxCheckException;
import org.opensearch.sql.exception.ExpressionEvaluationException;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.util.RequiresCapability;

public class CastFunctionIT extends PPLIntegTestCase {
  @Override
  public void init() throws Exception {
    loadIndex(Index.STATE_COUNTRY);
    loadIndex(Index.STATE_COUNTRY_WITH_NULL);
    loadIndex(Index.DATA_TYPE_NUMERIC);
    loadIndex(Index.DATA_TYPE_NONNUMERIC);
    loadIndex(Index.DATE_FORMATS);
    loadIndex(Index.WEBLOG);
  }

  @Test
  public void testCast() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(age as string) | fields a", TEST_INDEX_STATE_COUNTRY));

    verifySchema(actual, schema("a", "string"));

    verifyDataRows(actual, rows("70"), rows("30"), rows("25"), rows("20"));
  }

  @Test
  public void testCastOverriding() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval age = cast(age as STRING) | fields age",
                TEST_INDEX_STATE_COUNTRY));

    verifySchema(actual, schema("age", "string"));

    verifyDataRows(actual, rows("70"), rows("30"), rows("25"), rows("20"));
  }

  @Test
  public void testCastToUnknownType() {
    assertThrowsWithReplace(
        SyntaxCheckException.class,
        () ->
            executeQuery(
                String.format(
                    "source=%s | eval age = cast(age as VARCHAR) | fields age",
                    TEST_INDEX_STATE_COUNTRY)));
  }

  @Test
  public void testChainedCast() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval age = cast(concat(cast(age as string), '0') as DOUBLE) | fields"
                    + " age",
                TEST_INDEX_STATE_COUNTRY));

    verifySchema(actual, schema("age", "double"));

    verifyDataRows(actual, rows(700.0), rows(300.0), rows(250.0), rows(200.0));
  }

  @Test
  public void testCastNullValues() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(state as string) | fields a",
                TEST_INDEX_STATE_COUNTRY_WITH_NULL));

    verifySchema(actual, schema("a", "string"));
    verifyDataRows(
        actual,
        rows("California"),
        rows("New York"),
        rows("Ontario"),
        rows("Quebec"),
        rows((Object) null),
        rows((Object) null));
  }

  @Test
  public void testCastINT() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(integer_number as INTEGER) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(integer_number as FLOAT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(integer_number as LONG) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(integer_number as DOUBLE) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(integer_number as STRING) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows("2"));
  }

  @Test
  public void testCastLONG() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(long_number as INT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(long_number as FLOAT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(long_number as DOUBLE) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(long_number as STRING) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows("1"));
  }

  @Test
  public void testCastFLOAT() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(float_number as INT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(6));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(float_number as LONG) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(6));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(float_number as DOUBLE) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(6.199999809265137));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(float_number as STRING) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows("6.2"));
  }

  @Test
  public void testCastDOUBLE() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(double_number as INT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(5));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(double_number as LONG) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(5));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(double_number as FLOAT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(5.1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(double_number as STRING) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows("5.1"));
  }

  @Test
  public void testCastNumericSTRING() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(cast(integer_number as STRING) as INT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(cast(long_number as STRING) as LONG) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(cast(float_number as STRING) as FLOAT) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(6.2));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(cast(double_number as STRING) as DOUBLE) | fields a",
                TEST_INDEX_DATATYPE_NUMERIC));
    verifyDataRows(actual, rows(5.1));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast(cast(boolean_value as STRING) as BOOLEAN)| fields a",
                TEST_INDEX_DATATYPE_NONNUMERIC));
    verifyDataRows(actual, rows(true));
  }

  // #6014: the CASE that casts a boolean to an exact number was captured by the outer cast's
  // generated lambda and failed to compile
  @Test
  public void testChainedCastBooleanToNumbers() throws IOException {
    for (String chain :
        new String[] {
          "cast(cast(boolean_value as int) as long)",
          "cast(cast(boolean_value as long) as int)",
          "cast(cast(boolean_value as int) as double)",
          "cast(cast(boolean_value as int) as float)",
          "cast(cast(boolean_value as int) as string)",
          "cast(cast(boolean_value as double) as long)",
          "cast(cast(cast(boolean_value as int) as long) as int)"
        }) {
      JSONObject actual =
          executeQuery(
              String.format(
                  "source=%s | eval a = %s | fields a", TEST_INDEX_DATATYPE_NONNUMERIC, chain));
      assertEquals(
          chain,
          1.0,
          Double.parseDouble(
              String.valueOf(actual.getJSONArray("datarows").getJSONArray(0).get(0))),
          0.0);
    }
  }

  // #6015: docs list TIMESTAMP/DATE/TIME to NUMBER as N/A, but the cast used to return null
  @Test
  public void testCastDatetimeToNumberIsRejected() {
    for (String expr :
        new String[] {
          "cast(cast(date_value as timestamp) as long)",
          "cast(cast(date_value as timestamp) as double)",
          "cast(cast(date_value as timestamp) as int)",
          "cast(cast(date_value as date) as long)",
          "cast(cast(date_value as time) as double)"
        }) {
      Throwable t =
          assertThrowsWithReplace(
              SemanticCheckException.class,
              () ->
                  executeQuery(
                      String.format(
                          "source=%s | eval a = %s | fields a",
                          TEST_INDEX_DATATYPE_NONNUMERIC, expr)));
      verifyErrorMessageContains(t, "Cannot cast");
    }
  }

  @Test
  public void testCastDecimal() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval s = cast(0.99 as string), f = cast(12.9 as float), "
                    + "d = cast(100.00 as double), i = cast(2.9 as int) "
                    + "| fields s, f, d, i",
                TEST_INDEX_DATATYPE_NONNUMERIC));
    verifySchema(
        actual,
        schema("s", "string"),
        schema("f", "float"),
        schema("d", "double"),
        schema("i", "int"));
    verifyDataRows(actual, rows("0.99", 12.9f, 100.0d, 2));
  }

  @Test
  public void testCastDate() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast('1984-04-12' as DATE) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "date"));
    verifyDataRows(actual, rows("1984-04-12"), rows("1984-04-12"));

    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('2023-10-01 12:00:00' as date) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "date"));
    verifyDataRows(actual, rows("2023-10-01"));

    Throwable t =
        assertThrowsWithReplace(
            ExpressionEvaluationException.class,
            () ->
                executeQuery(
                    String.format(
                        "source=%s | eval a = cast('09:07:42' as DATE) | fields a",
                        TEST_INDEX_DATE_FORMATS)));

    verifyErrorMessageContains(t, "date:09:07:42 in unsupported format, please use 'yyyy-MM-dd'");
  }

  @Test
  public void testCastTime() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast('09:07:42' as TIME) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "time"));
    verifyDataRows(actual, rows("09:07:42"), rows("09:07:42"));

    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('09:07:42.12345' as TIME) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "time"));
    verifyDataRows(actual, rows("09:07:42.12345"));

    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('1985-10-09 12:00:00' as time) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "time"));
    verifyDataRows(actual, rows("12:00:00"));

    Throwable t =
        assertThrowsWithReplace(
            ExpressionEvaluationException.class,
            () ->
                executeQuery(
                    String.format(
                        "source=%s | eval a = cast('1984-04-12' as TIME) | fields a",
                        TEST_INDEX_DATE_FORMATS)));

    verifyErrorMessageContains(
        t, "time:1984-04-12 in unsupported format, please use 'HH:mm:ss[.SSSSSSSSS]'");
  }

  @Test
  public void testCastTimestamp() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast('1984-04-12 09:07:42' as TIMESTAMP) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "timestamp"));
    verifyDataRows(actual, rows("1984-04-12 09:07:42"), rows("1984-04-12 09:07:42"));

    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('2023-10-01 12:00:00.123456' as timestamp) |"
                    + " fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "timestamp"));
    verifyDataRows(actual, rows("2023-10-01 12:00:00.123456"));

    actual =
        executeQuery(
            String.format(
                "source=%s | eval a = cast('1984-04-12' as TIMESTAMP) | fields a",
                TEST_INDEX_DATE_FORMATS));
    verifySchema(actual, schema("a", "timestamp"));
    verifyDataRows(actual, rows("1984-04-12 00:00:00"), rows("1984-04-12 00:00:00"));

    Throwable t =
        assertThrowsWithReplace(
            ExpressionEvaluationException.class,
            () ->
                executeQuery(
                    String.format(
                        "source=%s | eval a = cast('09:07:42' as TIMESTAMP) | fields a",
                        TEST_INDEX_DATE_FORMATS)));

    verifyErrorMessageContains(
        t,
        "timestamp:09:07:42 in unsupported format, please use 'yyyy-MM-dd HH:mm:ss[.SSSSSSSSS]'");
  }

  @Test
  @RequiresCapability(
      value = IP_UDT_BINARY_REPRESENTATION,
      note =
          "cast(... as IP) sees the IP UDT as BINARY on the AE route"
              + " (IP_UDT_BINARY_REPRESENTATION).")
  public void testCastToIP() throws IOException {
    // Test casting IP to IP type
    JSONObject actual =
        executeQuery(
            String.format("source=%s | eval a = cast(host as IP) | fields a", TEST_INDEX_WEBLOGS));
    verifySchema(actual, schema("a", "ip"));
    verifyDataRows(
        actual,
        rows("::1"),
        rows("0.0.0.2"),
        rows("::3"),
        rows("1.2.3.4"),
        rows("1.2.3.5"),
        rows("::ffff:1234"));

    // Test casting valid IP literal to IP type
    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('192.168.1.1' as IP) | fields a",
                TEST_INDEX_WEBLOGS));
    verifySchema(actual, schema("a", "ip"));
    verifyDataRows(actual, rows("192.168.1.1"));

    // Test casting IPv6 literal to IP type
    actual =
        executeQuery(
            String.format(
                "source=%s | head 1 | eval a = cast('2001:0db8:85a3:0000:0000:8a2e:0370:7334' as"
                    + " IP) | fields a",
                TEST_INDEX_WEBLOGS));
    verifySchema(actual, schema("a", "ip"));
    verifyDataRows(actual, rows("2001:db8:85a3::8a2e:370:7334"));

    // Test casting invalid IP string to IP type
    Throwable t =
        assertThrowsWithReplace(
            SemanticCheckException.class,
            () ->
                executeQuery(
                    String.format(
                        "source=%s | head 1 | eval a = cast('invalid_ip' as IP) | fields a",
                        TEST_INDEX_WEBLOGS)));
    verifyErrorMessageContains(
        t,
        "invalid_ip IP Address error: validation options do not allow you to specify a"
            + " non-segmented single value");
  }

  @Test
  public void testCastDoubleAsString() throws IOException {
    JSONObject actual =
        executeQuery(
            String.format(
                Locale.ROOT,
                "source=%s | head 1 | eval d = cast(0 as double) | eval s = cast(d as string) |"
                    + " fields s",
                TEST_INDEX_STATE_COUNTRY));
    verifySchema(actual, schema("s", "string"));
    verifyDataRows(actual, rows("0.0"));
  }

  /**
   * A redundant date/time cast on the filtered field changes only how the predicate is executed
   * (native range query instead of a per-document script), never which rows match. Compare the
   * wrapped forms against the bare-field form to keep that guarantee enforced.
   */
  @Test
  public void testRedundantDateCastOnFilteredFieldDoesNotChangeRows() throws IOException {
    String template =
        "source=%s | where %s | sort strict_date_optional_time | fields strict_date_optional_time";
    JSONObject bare =
        executeQuery(
            String.format(
                Locale.ROOT,
                template,
                TEST_INDEX_DATE_FORMATS,
                "strict_date_optional_time >= '1984-04-12 09:07:42'"));

    for (String wrapped :
        List.of(
            "timestamp(strict_date_optional_time) >= timestamp('1984-04-12 09:07:42')",
            "cast(strict_date_optional_time as timestamp) >= timestamp('1984-04-12 09:07:42')")) {
      JSONObject actual =
          executeQuery(String.format(Locale.ROOT, template, TEST_INDEX_DATE_FORMATS, wrapped));
      assertEquals(
          "wrapping the filtered field in a redundant date cast must not change the result",
          bare.getJSONArray("datarows").toString(),
          actual.getJSONArray("datarows").toString());
    }
  }
}
