/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.remote;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.ppl.PPLIntegTestCase;

/**
 * End-to-end value-shape tests for {@code collect}: what is actually written to {@code _source}.
 */
public class CalcitePPLCollectTypesIT extends PPLIntegTestCase {

  private static final String MAP_AB =
      "{\"mappings\":{\"properties\":{\"a\":{\"type\":\"keyword\"},\"b\":{\"type\":\"integer\"}}}}";

  @Override
  public void init() throws Exception {
    super.init();
    enableCalcite();
  }

  private void put(String path, String body) throws IOException {
    Request req = new Request("PUT", path);
    req.setJsonEntity(body);
    client().performRequest(req);
  }

  private JSONObject source(String index) throws IOException {
    client().performRequest(new Request("POST", "/" + index + "/_refresh"));
    Response r = client().performRequest(new Request("GET", "/" + index + "/_search"));
    JSONObject body =
        new JSONObject(
            new String(r.getEntity().getContent().readAllBytes(), StandardCharsets.UTF_8));
    JSONArray hits = body.getJSONObject("hits").getJSONArray("hits");
    assertEquals(1, hits.length());
    return hits.getJSONObject(0).getJSONObject("_source");
  }

  /** An object field is written once, as the object, not also as dotted keys. */
  @Test
  public void testObjectFieldIsWrittenOnceAndNestedTimestampIsIso() throws IOException {
    String mapping =
        "{\"mappings\":{\"properties\":{\"o\":{\"properties\":{\"a\":{\"type\":\"keyword\"},"
            + "\"t\":{\"type\":\"date\"}}}}}}";
    put("/collect_t_obj_src", mapping);
    put("/collect_t_obj_dst", mapping);
    put(
        "/collect_t_obj_src/_doc/1?refresh=true",
        "{\"o\":{\"a\":\"x\",\"t\":\"2026-11-23T10:00:00Z\"}}");
    executeQuery("source=collect_t_obj_src | collect index=collect_t_obj_dst");
    JSONObject src = source("collect_t_obj_dst");
    assertEquals("x", src.getJSONObject("o").getString("a"));
    assertEquals(2, src.length() + src.getJSONObject("o").length() - 1);
    assertTrue(src.toString(), !src.has("o.a"));
    assertTrue(
        src.getJSONObject("o").getString("t"),
        src.getJSONObject("o").getString("t").startsWith("2026-11-23T10:00:00"));
  }

  /**
   * Regression: projecting the object alone ({@code fields h}) left no dotted column carrying the
   * timestamp's type, so it was written as {@code yyyy-MM-dd HH:mm:ss} and a date destination
   * answered 400.
   */
  @Test
  public void testProjectedStructTimestampIsIso() throws IOException {
    String mapping =
        "{\"mappings\":{\"properties\":{\"h\":{\"properties\":{\"auth\":{\"type\":\"keyword\"},"
            + "\"ts\":{\"type\":\"date\"}}},\"k\":{\"type\":\"keyword\"}}}}";
    put("/collect_t_proj_src", mapping);
    put("/collect_t_proj_dst", mapping);
    put(
        "/collect_t_proj_src/_doc/1?refresh=true",
        "{\"h\":{\"auth\":\"x\",\"ts\":\"2023-11-14T22:13:20Z\"},\"k\":\"k1\"}");
    executeQuery("source=collect_t_proj_src | fields h | collect index=collect_t_proj_dst");
    JSONObject h = source("collect_t_proj_dst").getJSONObject("h");
    assertEquals("x", h.getString("auth"));
    assertEquals("2023-11-14T22:13:20Z", h.getString("ts"));
  }

  /** Copying an index with a nested field works. */
  @Test
  public void testNestedFieldCanBeCopied() throws IOException {
    String mapping =
        "{\"mappings\":{\"properties\":{\"n\":{\"type\":\"nested\",\"properties\":{"
            + "\"a\":{\"type\":\"keyword\"},\"t\":{\"type\":\"date\"}}}}}}";
    put("/collect_t_nest_src", mapping);
    put("/collect_t_nest_dst", mapping);
    put(
        "/collect_t_nest_src/_doc/1?refresh=true",
        "{\"n\":[{\"a\":\"x\",\"t\":\"2026-11-23T10:00:00Z\"}]}");
    executeQuery("source=collect_t_nest_src | collect index=collect_t_nest_dst");
    JSONObject n = source("collect_t_nest_dst").getJSONArray("n").getJSONObject(0);
    assertEquals("x", n.getString("a"));
  }

  /**
   * Regression: after {@code expand}, a nested field's member timestamps lost their type and were
   * written as {@code yyyy-MM-dd HH:mm:ss}, which a date-mapped destination refused with 400.
   */
  @Test
  public void testExpandNestedTimestampsAreIso() throws IOException {
    String mapping =
        "{\"mappings\":{\"properties\":{\"nest\":{\"type\":\"nested\",\"properties\":{"
            + "\"a\":{\"type\":\"keyword\"},\"ts\":{\"type\":\"date\"}}}}}}";
    String dest =
        "{\"mappings\":{\"properties\":{\"nest\":{\"properties\":{"
            + "\"a\":{\"type\":\"keyword\"},\"ts\":{\"type\":\"date\"}}}}}}";
    put("/collect_t_exp_src", mapping);
    put("/collect_t_exp_dst", dest);
    put(
        "/collect_t_exp_src/_doc/1?refresh=true",
        "{\"nest\":[{\"a\":\"x\",\"ts\":\"2026-11-20T00:00:00Z\"}]}");
    executeQuery(
        "source=collect_t_exp_src | expand nest | fields nest | collect index=collect_t_exp_dst");
    JSONObject nest = source("collect_t_exp_dst").getJSONObject("nest");
    assertEquals("x", nest.getString("a"));
    assertEquals("2026-11-20T00:00:00Z", nest.getString("ts"));
  }

  /** Intervals carry their unit. */
  @Test
  public void testIntervalsAreWrittenAsIsoDurations() throws IOException {
    put("/collect_t_iv_src/_doc/1?refresh=true", "{\"a\":1}");
    put(
        "/collect_t_iv_dst",
        "{\"mappings\":{\"properties\":{\"m\":{\"type\":\"keyword\"},\"d\":{\"type\":\"keyword\"},\"y\":{\"type\":\"keyword\"}}}}");
    executeQuery(
        "source=collect_t_iv_src | eval m = INTERVAL 5 MINUTE, d = INTERVAL 2 DAY, y = INTERVAL 1"
            + " MONTH | fields m, d, y | collect index=collect_t_iv_dst");
    JSONObject src = source("collect_t_iv_dst");
    assertEquals("PT5M", src.getString("m"));
    assertEquals("P2D", src.getString("d"));
    assertEquals("P1M", src.getString("y"));
  }

  /** Rows whose id field is null fail the query instead of collapsing. */
  @Test
  public void testAllNullIdFailsLoudly() throws IOException {
    put("/collect_t_id_src", MAP_AB);
    put("/collect_t_id_src/_doc/1?refresh=true", "{\"b\":1}");
    put(
        "/collect_t_id_dst",
        "{\"mappings\":{\"properties\":{\"a\":{\"type\":\"keyword\"},\"b\":{\"type\":\"integer\"}}}}");
    Class<? extends Exception> expected =
        isStandaloneTest() ? RuntimeException.class : ResponseException.class;
    Exception e =
        assertThrows(
            expected,
            () ->
                executeQuery(
                    "source=collect_t_id_src | fields a, b |"
                        + " collect index=collect_t_id_dst id=a"));
    assertTrue(e.getMessage(), e.getMessage().contains("are all null"));
  }

  /** A single-column input whose value is a struct is written as that column. */
  @Test
  public void testSingleStructColumnIsWrittenAsTheColumn() throws IOException {
    String mapping =
        "{\"mappings\":{\"properties\":{\"o\":{\"properties\":{\"a\":{\"type\":\"keyword\"},"
            + "\"b\":{\"type\":\"integer\"}}}}}}";
    put("/collect_t_one_src", mapping);
    put("/collect_t_one_dst", mapping);
    put("/collect_t_one_src/_doc/1?refresh=true", "{\"o\":{\"a\":\"x\",\"b\":2}}");
    executeQuery("source=collect_t_one_src | fields o | collect index=collect_t_one_dst");
    JSONObject o = source("collect_t_one_dst").getJSONObject("o");
    assertEquals("x", o.getString("a"));
    assertEquals(2, o.getInt("b"));
  }

  private static final String MAP_OBJ =
      "{\"mappings\":{\"properties\":{\"o\":{\"properties\":{\"a\":{\"type\":\"keyword\"},"
          + "\"b\":{\"type\":\"integer\"}}}}}}";

  /** Regression: after stats, rename + a reordering fields wrote the source names. */
  @Test
  public void testRenameThenReorderAfterStatsWritesNewNames() throws IOException {
    put("/collect_t_rn_src", MAP_AB);
    put("/collect_t_rn_src/_doc/1?refresh=true", "{\"a\":\"h1\",\"b\":1}");
    put(
        "/collect_t_rn_dst",
        "{\"mappings\":{\"dynamic\":\"strict\",\"properties\":{\"host\":{\"type\":\"keyword\"},"
            + "\"c\":{\"type\":\"long\"}}}}");
    executeQuery(
        "source=collect_t_rn_src | stats count() as c by a | rename a as host | fields host, c"
            + " | collect index=collect_t_rn_dst id=host");
    JSONObject src = source("collect_t_rn_dst");
    assertEquals("h1", src.getString("host"));
    assertEquals(1, src.getInt("c"));
  }

  /** Regression: a computed dotted column next to its object was silently dropped. */
  @Test
  public void testComputedMemberIsWrittenIntoTheObject() throws IOException {
    put("/collect_t_mem_src", MAP_OBJ);
    put("/collect_t_mem_dst", MAP_OBJ);
    put("/collect_t_mem_src/_doc/1?refresh=true", "{\"o\":{\"a\":\"x\",\"b\":2}}");
    executeQuery(
        "source=collect_t_mem_src | eval `o.w` = 'EXTRA' | fields o, `o.w`"
            + " | collect index=collect_t_mem_dst");
    JSONObject o = source("collect_t_mem_dst").getJSONObject("o");
    assertEquals("x", o.getString("a"));
    assertEquals(2, o.getInt("b"));
    assertEquals("EXTRA", o.getString("w"));
  }

  /** Regression: after rename o as k, the old o.* columns were written next to k. */
  @Test
  public void testRenamedObjectIsWrittenOnce() throws IOException {
    put("/collect_t_ren_src", MAP_OBJ);
    put(
        "/collect_t_ren_dst",
        "{\"mappings\":{\"dynamic\":\"strict\",\"properties\":{\"k\":{\"properties\":{"
            + "\"a\":{\"type\":\"keyword\"},\"b\":{\"type\":\"integer\"}}}}}}");
    put("/collect_t_ren_src/_doc/1?refresh=true", "{\"o\":{\"a\":\"x\",\"b\":2}}");
    executeQuery("source=collect_t_ren_src | rename o as k | collect index=collect_t_ren_dst");
    JSONObject src = source("collect_t_ren_dst");
    assertEquals(1, src.length());
    assertEquals("x", src.getJSONObject("k").getString("a"));
  }

  /** Regression: the values of a multi-valued date field were not written as ISO. */
  @Test
  public void testMultiValuedDateIsIso() throws IOException {
    String mapping = "{\"mappings\":{\"properties\":{\"t\":{\"type\":\"date\"}}}}";
    put("/collect_t_mv_src", mapping);
    put("/collect_t_mv_dst", mapping);
    put(
        "/collect_t_mv_src/_doc/1?refresh=true",
        "{\"t\":[\"2026-11-23T10:00:00Z\",\"2026-11-24T10:00:00Z\"]}");
    executeQuery("source=collect_t_mv_src | collect index=collect_t_mv_dst");
    JSONArray t = source("collect_t_mv_dst").getJSONArray("t");
    assertEquals("2026-11-23T10:00:00Z", t.getString(0));
    assertEquals("2026-11-24T10:00:00Z", t.getString(1));
  }

  /** A struct computed from source structs (coalesce) writes its timestamps as ISO. */
  @Test
  public void testComputedStructTimestampIsIso() throws IOException {
    put(
        "/collect_t_co_src",
        "{\"mappings\":{\"properties\":{\"h\":{\"properties\":{\"ts\":{\"type\":\"date\"}}},"
            + "\"g\":{\"properties\":{\"ts\":{\"type\":\"date\"}}}}}}");
    put(
        "/collect_t_co_dst",
        "{\"mappings\":{\"properties\":{\"c\":{\"properties\":{\"ts\":{\"type\":\"date\"}}}}}}");
    put("/collect_t_co_src/_doc/1?refresh=true", "{\"g\":{\"ts\":\"2026-11-23T10:00:00Z\"}}");
    executeQuery(
        "source=collect_t_co_src | eval c = coalesce(h, g) | fields c"
            + " | collect index=collect_t_co_dst");
    assertEquals(
        "2026-11-23T10:00:00Z", source("collect_t_co_dst").getJSONObject("c").getString("ts"));
  }

  /**
   * Timestamps in lists built by the query are written as ISO into a {@code date} field: {@code
   * list()} and {@code values()} return their values as strings, so the destination's mapping
   * decides. A one-element {@code array(ts)} also into a field with no mapping.
   */
  @Test
  public void testDerivedTimestampListsAreIso() throws IOException {
    put(
        "/collect_t_dl_src",
        "{\"mappings\":{\"properties\":{\"ts\":{\"type\":\"date\"},"
            + "\"tsb\":{\"type\":\"date\"},\"k\":{\"type\":\"keyword\"}}}}");
    put(
        "/collect_t_dl_src/_doc/1?refresh=true",
        "{\"ts\":\"2026-11-23T10:00:00Z\",\"tsb\":\"2026-11-24T11:00:00.5Z\",\"k\":\"x\"}");
    String[] derived = {
      "eval l = array(ts) | fields l",
      "eval l = array(ts, tsb) | fields l",
      "stats list(ts) as l by k | fields l",
      "stats values(ts) as l by k | fields l",
    };
    for (String q : derived) {
      String dst = "collect_t_dl_dst";
      client().performRequest(new Request("DELETE", "/" + dst + "*"));
      put("/" + dst, "{\"mappings\":{\"properties\":{\"l\":{\"type\":\"date\"}}}}");
      executeQuery("source=collect_t_dl_src | " + q + " | collect index=" + dst);
      assertEquals(q, "2026-11-23T10:00:00Z", source(dst).getJSONArray("l").getString(0));
    }
    put("/collect_t_dl_dyn", "{}");
    executeQuery(
        "source=collect_t_dl_src | eval l = array(ts) | fields l | collect index=collect_t_dl_dyn");
    assertEquals("2026-11-23T10:00:00Z", source("collect_t_dl_dyn").getJSONArray("l").getString(0));
  }

  /** array(array(ts)) is written as ISO timestamps too, into a date field and an unmapped one. */
  @Test
  public void testNestedArrayTimestampsAreIso() throws IOException {
    put("/collect_t_na_src", "{\"mappings\":{\"properties\":{\"ts\":{\"type\":\"date\"}}}}");
    put("/collect_t_na_src/_doc/1?refresh=true", "{\"ts\":\"2026-11-23T10:00:00Z\"}");
    put("/collect_t_na_dst", "{}");
    executeQuery(
        "source=collect_t_na_src | eval x = array(array(ts)) | fields x | collect"
            + " index=collect_t_na_dst");
    assertEquals(
        "2026-11-23T10:00:00Z",
        source("collect_t_na_dst").getJSONArray("x").getJSONArray(0).getString(0));
  }
}
