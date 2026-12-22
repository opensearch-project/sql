/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_WORKER;
import static org.opensearch.sql.legacy.TestsConstants.TEST_INDEX_WORK_INFORMATION;
import static org.opensearch.sql.util.MatcherUtils.rows;
import static org.opensearch.sql.util.MatcherUtils.schema;
import static org.opensearch.sql.util.MatcherUtils.verifyDataRows;
import static org.opensearch.sql.util.MatcherUtils.verifyNumOfRows;
import static org.opensearch.sql.util.MatcherUtils.verifySchema;

import java.io.IOException;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.sql.legacy.TestUtils;
import org.opensearch.sql.ppl.PPLIntegTestCase;

public class CalcitePPLLookupIT extends PPLIntegTestCase {

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();

    loadIndex(Index.WORKER);
    loadIndex(Index.WORK_INFORMATION);
  }

  @Test
  public void testUidAsIdReplaceDepartment() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id REPLACE department"
                    + "| fields id, name, occupation, country, salary, department",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "IT"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "DATA"),
        rows(1003, "David", "Doctor", null, 120000, "HR"),
        rows(1004, "David", null, "Canada", 0, null),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "DATA"));
  }

  @Test
  public void testUidAsIdAppendDepartment() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id APPEND department"
                    + "| fields id, name, occupation, country, salary, department",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "IT"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "DATA"),
        rows(1003, "David", "Doctor", null, 120000, "HR"),
        rows(1004, "David", null, "Canada", 0, null),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "DATA"));
  }

  @Test
  public void testUidAsIdReplaceDepartmentAsCountry() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id REPLACE department AS country"
                    + "| fields id, name, occupation, salary, country",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("salary", "int"),
        schema("country", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", 100000, "IT"),
        rows(1001, "Hello", "Artist", 70000, null),
        rows(1002, "John", "Doctor", 120000, "DATA"),
        rows(1003, "David", "Doctor", 120000, "HR"),
        rows(1004, "David", null, 0, null),
        rows(1005, "Jane", "Scientist", 90000, "DATA"));
  }

  @Test
  public void testUidAsIdAppendDepartmentAsCountry() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id APPEND department AS country"
                    + "| fields id, name, occupation, salary, country",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("salary", "int"),
        schema("country", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", 100000, "England"),
        rows(1001, "Hello", "Artist", 70000, "USA"),
        rows(1002, "John", "Doctor", 120000, "Canada"),
        rows(1003, "David", "Doctor", 120000, "HR"),
        rows(1004, "David", null, 0, "Canada"),
        rows(1005, "Jane", "Scientist", 90000, "Canada"));
  }

  @Test
  public void testUidAsIdNameReplaceDepartment() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id, name REPLACE department"
                    + "| fields id, name, occupation, country, salary, department",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "IT"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "DATA"),
        rows(1003, "David", "Doctor", null, 120000, "HR"),
        rows(1004, "David", null, "Canada", 0, null),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "DATA"));
  }

  @Test
  public void testUidAsIdNameAppendDepartment() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id, name APPEND department"
                    + "| fields id, name, occupation, country, salary, department",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "IT"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "DATA"),
        rows(1003, "David", "Doctor", null, 120000, "HR"),
        rows(1004, "David", null, "Canada", 0, null),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "DATA"));
  }

  @Test
  public void testUidASIdName() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id, name"
                    + "| fields id, name, country, salary, department, occupation",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"),
        schema("occupation", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "England", 100000, "IT", "Engineer"),
        rows(1001, "Hello", "USA", 70000, null, null),
        rows(1002, "John", "Canada", 120000, "DATA", "Scientist"),
        rows(1003, "David", null, 120000, "HR", "Doctor"),
        rows(1004, "David", "Canada", 0, null, null),
        rows(1005, "Jane", "Canada", 90000, "DATA", "Engineer"));
  }

  @Test
  public void testNameReplaceOccupationAsMajor() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| eval major = occupation"
                    + "| fields id, name, major, country, salary"
                    + "| LOOKUP %s name REPLACE occupation AS major",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("major", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "England", 100000, "Engineer"),
        rows(1001, "Hello", "USA", 70000, null),
        rows(1002, "John", "Canada", 120000, "Scientist"),
        rows(1003, "David", null, 120000, "Doctor"),
        rows(1004, "David", "Canada", 0, "Doctor"),
        rows(1005, "Jane", "Canada", 90000, "Engineer"));
  }

  @Test
  public void testNameAppendOccupationAsMajor() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| eval major = occupation"
                    + "| fields id, name, major, country, salary"
                    + "| LOOKUP %s name APPEND occupation AS major",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("major", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "England", 100000, "Engineer"),
        rows(1001, "Hello", "USA", 70000, "Artist"),
        rows(1002, "John", "Canada", 120000, "Doctor"),
        rows(1003, "David", null, 120000, "Doctor"),
        rows(1004, "David", "Canada", 0, "Doctor"),
        rows(1005, "Jane", "Canada", 90000, "Scientist"));
  }

  @Test
  public void testName() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s name"
                    + "| fields id, name, country, salary, uid, department, occupation",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("uid", "int"),
        schema("department", "string"),
        schema("occupation", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "England", 100000, 1000, "IT", "Engineer"),
        rows(1001, "Hello", "USA", 70000, null, null, null),
        rows(1002, "John", "Canada", 120000, 1002, "DATA", "Scientist"),
        rows(1003, "David", null, 120000, 1003, "HR", "Doctor"),
        rows(1004, "David", "Canada", 0, 1003, "HR", "Doctor"),
        rows(1005, "Jane", "Canada", 90000, 1005, "DATA", "Engineer"));
  }

  @Test
  public void testIdWithRename() throws IOException {
    // rename country to department for verify the case if search side is not a table
    // and its output has diffed from the original fields of source table
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| rename id as uid | rename country as department"
                    + "| LOOKUP %s uid"
                    + "| fields salary, uid, name, department, occupation",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("salary", "int"),
        schema("uid", "int"),
        schema("name", "string"),
        schema("department", "string"),
        schema("occupation", "string"));
    verifyDataRows(
        result,
        rows(100000, 1000, "Jake", "IT", "Engineer"),
        rows(70000, 1001, null, null, null),
        rows(120000, 1002, "John", "DATA", "Scientist"),
        rows(120000, 1003, "David", "HR", "Doctor"),
        rows(0, 1004, null, null, null),
        rows(90000, 1005, "Jane", "DATA", "Engineer"));
  }

  @Test
  public void testCorrectnessCombination() throws IOException {
    Request requestS = TestUtils.seedDocRequest("s", "1");
    requestS.setJsonEntity("{\"id\": 1, \"col1\": \"a\", \"col2\": \"b\"}");
    client().performRequest(requestS);
    requestS = TestUtils.seedDocRequest("s", "2");
    requestS.setJsonEntity("{\"id\": 2, \"col1\": \"aa\", \"col2\": \"bb\"}");
    client().performRequest(requestS);
    requestS = TestUtils.seedDocRequest("s", "3");
    requestS.setJsonEntity("{\"id\": 3, \"col1\": null, \"col2\": \"ccc\"}");
    client().performRequest(requestS);

    Request requestL = TestUtils.seedDocRequest("l", "1");
    requestL.setJsonEntity("{\"id\": 1, \"col1\": \"x\", \"col3\": \"y\"}");
    client().performRequest(requestL);
    requestL = TestUtils.seedDocRequest("l", "3");
    requestL.setJsonEntity("{\"id\": 3, \"col1\": \"xx\", \"col3\": \"yy\"}");
    client().performRequest(requestL);

    JSONObject result = executeQuery("source = s | LOOKUP l id | fields id, col1, col2, col3");
    verifyDataRows(
        result, rows(1, "x", "b", "y"), rows(2, null, "bb", null), rows(3, "xx", "ccc", "yy"));

    result =
        executeQuery(
            "source = s | LOOKUP l id REPLACE id, col1, col3 | fields id, col1, col2, col3");
    verifyDataRows(
        result, rows(1, "x", "b", "y"), rows(null, null, "bb", null), rows(3, "xx", "ccc", "yy"));
    result =
        executeQuery(
            "source = s | LOOKUP l id APPEND id, col1, col3 | fields id, col1, col2, col3");
    verifyDataRows(
        result, rows(1, "a", "b", "y"), rows(2, "aa", "bb", null), rows(3, "xx", "ccc", "yy"));
    result = executeQuery("source = s | LOOKUP l id REPLACE col1 | fields id, col1, col2");
    verifyDataRows(result, rows(1, "x", "b"), rows(2, null, "bb"), rows(3, "xx", "ccc"));
    result = executeQuery("source = s | LOOKUP l id APPEND col1 | fields id, col1, col2");
    verifyDataRows(result, rows(1, "a", "b"), rows(2, "aa", "bb"), rows(3, "xx", "ccc"));
    result = executeQuery("source = s | LOOKUP l id REPLACE col1 as col2 | fields id, col1, col2");
    verifyDataRows(result, rows(1, "a", "x"), rows(2, "aa", null), rows(3, null, "xx"));
    result = executeQuery("source = s | LOOKUP l id APPEND col1 as col2 | fields id, col1, col2");
    verifyDataRows(result, rows(1, "a", "b"), rows(2, "aa", "bb"), rows(3, null, "ccc"));
    result =
        executeQuery("source = s | LOOKUP l id REPLACE col1 as colA | fields id, col1, col2, colA");
    verifyDataRows(
        result, rows(1, "a", "b", "x"), rows(2, "aa", "bb", null), rows(3, null, "ccc", "xx"));
    // source = s | LOOKUP l id APPEND col1 as colA | fields id, col1, col2, colA throw exception
  }

  @Test
  public void testNameReplaceOccupation2() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s name REPLACE occupation"
                    + "| fields id, name, country, salary, occupation",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("occupation", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "England", 100000, "Engineer"),
        rows(1001, "Hello", "USA", 70000, null),
        rows(1002, "John", "Canada", 120000, "Scientist"),
        rows(1003, "David", null, 120000, "Doctor"),
        rows(1004, "David", "Canada", 0, "Doctor"),
        rows(1005, "Jane", "Canada", 90000, "Engineer"));
  }

  @Test
  public void testNameReplaceOccupationAsNewName() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s name REPLACE occupation AS new_col"
                    + "| fields id, name, occupation, country, salary, new_col",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("new_col", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "Engineer"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "Scientist"),
        rows(1003, "David", "Doctor", null, 120000, "Doctor"),
        rows(1004, "David", null, "Canada", 0, "Doctor"),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "Engineer"));
  }

  @Test
  public void testRnameAsIdShouldnWork() throws IOException {
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s | eval uid =  id | LOOKUP %s uid as id REPLACE occupation as new_col",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifyNumOfRows(result, 6);
  }

  @Test
  public void testUidAsIdOutputDepartment() throws IOException {
    // OUTPUT is a synonym for REPLACE (SPL compatibility)
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id OUTPUT department"
                    + "| fields id, name, occupation, country, salary, department",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("country", "string"),
        schema("salary", "int"),
        schema("department", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", "England", 100000, "IT"),
        rows(1001, "Hello", "Artist", "USA", 70000, null),
        rows(1002, "John", "Doctor", "Canada", 120000, "DATA"),
        rows(1003, "David", "Doctor", null, 120000, "HR"),
        rows(1004, "David", null, "Canada", 0, null),
        rows(1005, "Jane", "Scientist", "Canada", 90000, "DATA"));
  }

  @Test
  public void testUidAsIdOutputDepartmentAsCountry() throws IOException {
    // OUTPUT with field aliasing (SPL compatibility)
    JSONObject result =
        executeQuery(
            String.format(
                "source = %s"
                    + "| LOOKUP %s uid AS id OUTPUT department AS country"
                    + "| fields id, name, occupation, salary, country",
                TEST_INDEX_WORKER, TEST_INDEX_WORK_INFORMATION));
    verifySchema(
        result,
        schema("id", "int"),
        schema("name", "string"),
        schema("occupation", "string"),
        schema("salary", "int"),
        schema("country", "string"));
    verifyDataRows(
        result,
        rows(1000, "Jake", "Engineer", 100000, "IT"),
        rows(1001, "Hello", "Artist", 70000, null),
        rows(1002, "John", "Doctor", 120000, "DATA"),
        rows(1003, "David", "Doctor", 120000, "HR"),
        rows(1004, "David", null, 0, null),
        rows(1005, "Jane", "Scientist", 90000, "DATA"));
  }

  // https://github.com/opensearch-project/sql/issues/4516
  @Test
  public void testBackticksOnStructAndNestedFieldsWithSpaces() throws IOException {
    Request order = TestUtils.seedDocRequest("bt_orders", "1");
    order.setJsonEntity("{\"product_id\": \"p1\", \"name\": \"order 1\"}");
    client().performRequest(order);
    Request product = TestUtils.seedDocRequest("bt_products", "1");
    product.setJsonEntity(
        "{\"product_id\": \"p1\", \"info\": {\"Brand Name\": \"Acme\", \"Price USD\": 10}}");
    client().performRequest(product);

    JSONObject result =
        executeQuery("source = bt_orders | LOOKUP bt_products product_id APPEND `info`");
    verifyNumOfRows(result, 1);
    assertTrue(result.toString().contains("Acme"));

    result =
        executeQuery(
            "source = bt_orders | LOOKUP bt_products product_id APPEND `info.Brand Name`"
                + " | fields product_id, `info.Brand Name`");
    verifyDataRows(result, rows("p1", "Acme"));

    result =
        executeQuery(
            "source = bt_orders | LOOKUP bt_products `product_id` REPLACE `info.Brand Name` AS"
                + " `brand`  | fields product_id, brand");
    verifyDataRows(result, rows("p1", "Acme"));

    // every part of a dotted name can be backticked on its own
    result =
        executeQuery(
            "source = bt_orders | LOOKUP bt_products product_id APPEND `info`.`Brand Name`"
                + " | fields product_id, `info.Brand Name`");
    verifyDataRows(result, rows("p1", "Acme"));
  }
}
