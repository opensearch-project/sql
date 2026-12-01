/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory.ExprUDT;
import org.opensearch.sql.data.model.ExprIntervalValue;
import org.opensearch.sql.data.model.ExprIpValue;

/** Unit tests for the collect row to document conversion and the deterministic {@code _id}. */
class CollectDocsTest {

  private static final OpenSearchTypeFactory TF = OpenSearchTypeFactory.TYPE_FACTORY;
  private static final RelDataType VARCHAR = TF.createSqlType(SqlTypeName.VARCHAR);
  private static final RelDataType BIGINT = TF.createSqlType(SqlTypeName.BIGINT);
  private static final RelDataType ANY = TF.createSqlType(SqlTypeName.ANY);

  private static Map<String, Object> doc(String name, RelDataType type, Object value) {
    return CollectDocs.toDocument(List.of(name), List.of(type), new Object[] {value});
  }

  /** The doc must be writable by the same XContent path IndexRequest.source(Map) uses. */
  private static void assertSerializable(Map<String, Object> doc) throws Exception {
    XContentFactory.jsonBuilder().map(doc).close();
  }

  /** Regression: ip failed with HTTP 500 "cannot write xcontent ... ExprIpValue". */
  @Test
  void ipValueIsWrittenAsString() throws Exception {
    Map<String, Object> d = doc("ip", TF.createUDT(ExprUDT.EXPR_IP), new ExprIpValue("10.0.0.1"));
    assertEquals("10.0.0.1", d.get("ip"));
    assertSerializable(d);
  }

  /** Regression: geo_point failed with HTTP 500 "cannot write xcontent ... jts Point". */
  @Test
  void geoPointIsWrittenAsLatLonObject() throws Exception {
    var point = new GeometryFactory().createPoint(new Coordinate(-122.4, 37.7)); // x=lon, y=lat
    Map<String, Object> d = doc("loc", ANY, point);
    assertEquals(Map.of("lat", 37.7, "lon", -122.4), d.get("loc"));
    assertSerializable(d);
  }

  @Test
  void binaryIsWrittenAsBase64() throws Exception {
    Map<String, Object> d = doc("b", TF.createUDT(ExprUDT.EXPR_BINARY), new byte[] {1, 2, 3});
    assertEquals("AQID", d.get("b"));
    assertSerializable(d);
  }

  @Test
  void intervalIsWrittenAsIso8601Duration() throws Exception {
    Map<String, Object> d = doc("i", ANY, new ExprIntervalValue(Duration.ofMinutes(5)));
    assertEquals("PT5M", d.get("i"));
    assertSerializable(d);
  }

  @Test
  void structAndArrayAreConvertedRecursively() throws Exception {
    var point = new GeometryFactory().createPoint(new Coordinate(1, 2));
    Map<String, Object> d =
        doc("o", ANY, Map.of("ip", new ExprIpValue("::1"), "pts", Arrays.asList(point, null)));
    @SuppressWarnings("unchecked")
    Map<String, Object> o = (Map<String, Object>) d.get("o");
    assertEquals("::1", o.get("ip"));
    assertEquals(Arrays.asList(Map.of("lat", 2.0, "lon", 1.0), null), o.get("pts"));
    assertSerializable(d);
  }

  @Test
  void rowValueIsWrittenAsObjectWithFieldNames() throws Exception {
    RelDataType row = TF.builder().add("a", VARCHAR).add("b", BIGINT).build();
    Map<String, Object> d = doc("r", row, new Object[] {"x", 2L});
    assertEquals(Map.of("a", "x", "b", 2L), d.get("r"));
    assertEquals(List.of("x", 2L), doc("l", ANY, new Object[] {"x", 2L}).get("l"));
    assertSerializable(d);
  }

  @Test
  void decimalIsWrittenUnchanged() throws Exception {
    Map<String, Object> d = doc("d", ANY, new java.math.BigDecimal("12345678901234567890.123"));
    assertEquals(new java.math.BigDecimal("12345678901234567890.123"), d.get("d"));
    assertSerializable(d);
  }

  /** A default date mapping rejects 'yyyy-MM-dd HH:mm:ss', so timestamps are ISO. */
  @Test
  void timestampIsWrittenAsIso8601Utc() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    assertEquals("2026-11-23T10:00:00Z", doc("ts", ts, "2026-11-23 10:00:00").get("ts"));
    assertEquals(
        "2026-11-23T10:00:00.123456Z", doc("ts", ts, "2026-11-23 10:00:00.123456").get("ts"));
  }

  /** Regression: an all-null row was indexed as an empty document. */
  @Test
  void allNullRowProducesNoDocument() {
    assertNull(
        CollectDocs.toDocument(
            List.of("a", "b"), List.of(VARCHAR, BIGINT), new Object[] {null, null}));
  }

  @Test
  void metadataFieldsAreNotWritten() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("_id", "a"), List.of(VARCHAR, BIGINT), new Object[] {"x", 1L});
    assertEquals(Map.of("a", 1L), d);
  }

  /** Regression: the writer and analysis used different metadata maps (_uid was written). */
  @Test
  void uidMetadataFieldIsNotWritten() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("_uid", "a"), List.of(VARCHAR, BIGINT), new Object[] {"x", 1L});
    assertEquals(Map.of("a", 1L), d);
  }

  /**
   * Golden vectors. The summary _id must be identical across versions or a re-run duplicates every
   * summary row: changing these values is a breaking change. Cross-checked with an independent
   * Python implementation of the same format: sha256 over, per value, 0x00 for null, else a type
   * tag (S string, I integral, F floating point, B boolean, O other) + 4-byte big-endian length +
   * UTF-8 text (Java String.valueOf; for doubles that is Double.toString); first 16 bytes,
   * base64url without padding.
   */
  @Test
  void documentIdGoldenVectors() {
    assertEquals("ZBd4n3kj52K_57MT4x6ofQ", CollectDocs.documentId(List.of("a", 1L)));
    assertEquals("kNC6OCPFPv65f6TZzYdlnA", CollectDocs.documentId(List.of("a")));
    assertEquals(
        "J4qf43_7oG0GmsMHbz4JWQ", CollectDocs.documentId(Arrays.asList("", null, 1.5, true)));
    // Type-tagged: the string "1" and the number 1 differ; empty string and null differ.
    assertNotEquals(CollectDocs.documentId(List.of("1")), CollectDocs.documentId(List.of(1L)));
    assertNotEquals(
        CollectDocs.documentId(List.of("")), CollectDocs.documentId(Arrays.asList((Object) null)));
    assertNotEquals(
        CollectDocs.documentId(List.of("ab", "c")), CollectDocs.documentId(List.of("a", "bc")));
    assertNotEquals(
        CollectDocs.documentId(Arrays.asList((Object) null)),
        CollectDocs.documentId(List.of("null")));
    assertEquals(CollectDocs.documentId(List.of(1)), CollectDocs.documentId(List.of(1L)));
  }

  /** Regression: a struct column and its flattened dotted columns were both written. */
  @Test
  void structColumnIsNotAlsoWrittenAsDottedKeys() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("o", "o.b", "o.c.d", "x"),
            List.of(ANY, VARCHAR, VARCHAR, VARCHAR),
            new Object[] {Map.of("b", "v", "c", Map.of("d", "w")), "v", "w", "y"});
    assertEquals(List.of("o", "x"), List.copyOf(d.keySet()));
    assertEquals(Map.of("b", "v", "c", Map.of("d", "w")), d.get("o"));
  }

  /** A dotted column without its parent column (explicit field list) is still written. */
  @Test
  void dottedColumnWithoutParentIsWritten() {
    Map<String, Object> d =
        CollectDocs.toDocument(List.of("o.b"), List.of(VARCHAR), new Object[] {"v"});
    assertEquals(Map.of("o.b", "v"), d);
  }

  /**
   * Regression: a computed dotted column next to its parent was dropped. It is written into the
   * parent object, replacing the parent's own member; a flattened copy is not written.
   */
  @Test
  void computedDottedColumnIsWrittenIntoParentObject() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("o.w", "o", "o.b", "o.n"),
            List.of(VARCHAR, ANY, VARCHAR, BIGINT),
            new Object[] {"EXTRA", Map.of("b", "v", "n", 1L), "v", 2L},
            Map.of(),
            Set.of("o.b"));
    assertEquals(List.of("o"), List.copyOf(d.keySet()));
    assertEquals(Map.of("b", "v", "n", 2L, "w", "EXTRA"), d.get("o"));
  }

  /** Regression: a dotted column under a scalar column is written as given, not dropped. */
  @Test
  void dottedColumnUnderScalarParentIsWrittenAsGiven() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("host", "host.sub"),
            List.of(VARCHAR, VARCHAR),
            new Object[] {"h1", "s"},
            Map.of(),
            Set.of());
    assertEquals(Map.of("host", "h1", "host.sub", "s"), d);
  }

  /** Regression: after rename h as k, the flattened h.* columns were written next to k. */
  @Test
  void flattenedColumnOfRenamedStructIsNotWritten() {
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("k", "h.ts"),
            List.of(ANY, VARCHAR),
            new Object[] {Map.of("ts", "x"), "x"},
            Map.of(),
            Set.of("h.ts"));
    assertEquals(Map.of("k", Map.of("ts", "x")), d);
  }

  /** Regression: a multi-valued date field keeps its scalar type; its values were not ISO. */
  @Test
  void multiValuedTimestampIsWrittenAsIso8601Utc() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    assertEquals(
        List.of("2026-11-23T10:00:00Z", "2026-11-24T10:00:00Z"),
        doc("ts", ts, List.of("2026-11-23 10:00:00", "2026-11-24 10:00:00")).get("ts"));
  }

  /**
   * Only strings in PPL's timestamp form are converted. A multi-valued field inside {@code array()}
   * arrives as the list's text, which was turned into an invalid date.
   */
  @Test
  void stringNotInTimestampFormIsWrittenUnchanged() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    String listText = "[2026-11-20 11:00:00, 2026-11-20 12:00:00.123]";
    assertEquals(
        List.of("2026-11-20T10:00:00Z", listText),
        doc("l", TF.createArrayType(ts, -1), List.of("2026-11-20 10:00:00", listText)).get("l"));
  }

  /**
   * {@code list()} and {@code values()} return strings; written to a timestamp field of the
   * destination, their elements are timestamps.
   */
  @Test
  void stringListIntoTimestampFieldIsWrittenAsTimestamps() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    RelDataType strings = TF.createArrayType(TF.createSqlType(SqlTypeName.VARCHAR), -1);
    RelDataType dest =
        TF.builder()
            .add("l", ts)
            .add("k", TF.createSqlType(SqlTypeName.VARCHAR))
            .add("ts", ts)
            .build();
    List<RelDataType> types =
        CollectDocs.withDestinationTypes(
            List.of("l", "k", "m"), List.of(strings, strings, strings), dest, TF);
    assertEquals(
        List.of("2026-11-23T10:00:00Z"),
        doc("l", types.get(0), List.of("2026-11-23 10:00:00")).get("l"));
    assertEquals(strings, types.get(1));
    assertEquals(strings, types.get(2));
  }

  /** An array inside an array arrives as a JDBC array; its timestamps are written as ISO too. */
  @Test
  void timestampsInANestedArrayAreWrittenAsIso8601Utc() throws Exception {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    RelDataType nested = TF.createArrayType(TF.createArrayType(ts, -1), -1);
    java.sql.Array inner = org.mockito.Mockito.mock(java.sql.Array.class);
    org.mockito.Mockito.when(inner.getArray()).thenReturn(new Object[] {"2026-11-23 10:00:00"});
    assertEquals(
        List.of(List.of("2026-11-23T10:00:00Z")), doc("x", nested, List.of(inner)).get("x"));
  }

  /** Regression: a timestamp nested in a struct was not converted to ISO. */
  @Test
  void timestampNestedInStructIsWrittenAsIso8601Utc() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("evt", "evt.ts", "evt.in.ts"),
            List.of(ANY, ts, ts),
            new Object[] {
              Map.of("ts", "2026-11-23 10:00:00", "in", Map.of("ts", "2026-11-23 10:00:01")),
              "2026-11-23 10:00:00",
              "2026-11-23 10:00:01"
            });
    assertEquals(
        Map.of("ts", "2026-11-23T10:00:00Z", "in", Map.of("ts", "2026-11-23T10:00:01Z")),
        d.get("evt"));
  }

  /**
   * {@code fields h | collect} has one STRUCT column and no dotted column, so the member types must
   * come from elsewhere; the timestamp was written as {@code yyyy-MM-dd HH:mm:ss}.
   */
  @Test
  void singleStructColumnTimestampUsesMemberTypes() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("h"),
            List.of(ANY),
            new Object[] {
              Map.of(
                  "auth",
                  "x",
                  "in",
                  Map.of("ts", "2026-11-23 10:00:01"),
                  "ts",
                  "2026-11-23 10:00:00")
            },
            Map.of("h.ts", ts, "h.in.ts", ts),
            Set.of());
    assertEquals(
        Map.of(
            "auth", "x", "in", Map.of("ts", "2026-11-23T10:00:01Z"), "ts", "2026-11-23T10:00:00Z"),
        d.get("h"));
  }

  /** Same for an array of objects (nested type): the element path stays the field path. */
  @Test
  void timestampInArrayOfStructsIsWrittenAsIso8601Utc() {
    RelDataType ts = TF.createUDT(ExprUDT.EXPR_TIMESTAMP);
    Map<String, Object> d =
        CollectDocs.toDocument(
            List.of("n", "n.ts"),
            List.of(ANY, ts),
            new Object[] {
              List.of(Map.of("ts", "2026-11-23 10:00:00")), List.of("2026-11-23 10:00:00")
            });
    assertEquals(List.of(Map.of("ts", "2026-11-23T10:00:00Z")), d.get("n"));
  }

  /** Regression: intervals were written as bare numbers (unit lost). */
  @Test
  void dayTimeIntervalIsWrittenAsIso8601Duration() {
    RelDataType t =
        TF.createSqlIntervalType(
            new SqlIntervalQualifier(TimeUnit.MINUTE, null, SqlParserPos.ZERO));
    assertEquals("PT5M", doc("i", t, 5L).get("i"));
    RelDataType day =
        TF.createSqlIntervalType(new SqlIntervalQualifier(TimeUnit.DAY, null, SqlParserPos.ZERO));
    assertEquals("P2D", doc("i", day, 2L).get("i"));
  }

  @Test
  void yearMonthIntervalIsWrittenAsIso8601Period() {
    RelDataType t =
        TF.createSqlIntervalType(new SqlIntervalQualifier(TimeUnit.MONTH, null, SqlParserPos.ZERO));
    assertEquals("P1M", doc("i", t, 1).get("i"));
    assertEquals("P14M", doc("i", t, 14L).get("i"));
  }

  /** Regression: a ROW value in a single-column scalar row read as the row. */
  @Test
  void rowValueIsNotMistakenForTheWholeRowWhenFormatIsScalar() {
    RelDataType row = TF.builder().add("a", VARCHAR).add("b", BIGINT).build();
    Object[] rowValue = {"x", 2L};
    assertEquals(1, CollectDocs.rowValues(rowValue, true).length);
    assertSame(rowValue, CollectDocs.rowValues(rowValue, true)[0]);
    assertSame(rowValue, CollectDocs.rowValues(rowValue, false));
    assertEquals(Map.of("a", "x", "b", 2L), doc("r", row, rowValue).get("r"));
  }
}
