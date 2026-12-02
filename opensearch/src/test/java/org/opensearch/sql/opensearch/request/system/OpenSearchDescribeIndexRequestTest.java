/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request.system;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.data.model.ExprValueUtils.stringValue;
import static org.opensearch.sql.lang.PPLLangSpec.PPL_SPEC;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.mapping.IndexMapping;

@ExtendWith(MockitoExtension.class)
class OpenSearchDescribeIndexRequestTest {

  @Mock private OpenSearchClient client;

  @Mock private IndexMapping mapping;

  @Mock private IndexMapping mapping2;

  /**
   * Merging must not mutate the mappings it reads: {@code MergeRuleHelper} rewrites the accumulated
   * type's nested {@code properties} in place, so without a copy the first index's nested field
   * would be merged into the second's and a fetched mapping would no longer describe its index.
   */
  @Test
  void getFieldTypesLeavesFetchedMappingsIntact() {
    Map<String, OpenSearchDataType> keywordSide =
        Map.of("attrs", nestedObject("env", OpenSearchDataType.MappingType.Keyword));
    Map<String, OpenSearchDataType> textSide =
        Map.of("attrs", nestedObject("env", OpenSearchDataType.MappingType.Text));
    when(mapping.getFieldMappings()).thenReturn(keywordSide);
    when(mapping2.getFieldMappings()).thenReturn(textSide);
    when(client.getIndexMappings("idx-*"))
        .thenReturn(ImmutableMap.of("idx-keyword", mapping, "idx-text", mapping2));

    OpenSearchDescribeIndexRequest request = new OpenSearchDescribeIndexRequest(client, "idx-*");
    request.getFieldTypes();

    // Each fetched mapping must still declare the type it came with.
    assertEquals(
        OpenSearchDataType.MappingType.Keyword, nestedFieldType(keywordSide, "attrs", "env"));
    assertEquals(OpenSearchDataType.MappingType.Text, nestedFieldType(textSide, "attrs", "env"));
  }

  /**
   * An object-vs-scalar conflict falls through to {@code LatestRule}, so the merged type must not
   * depend on the iteration order of the fetched mappings (#5752: the JDK randomizes the order of
   * its immutable maps per JVM). The index that sorts last by name wins, in either order.
   */
  @Test
  void getFieldTypesDoesNotDependOnIndexMappingIterationOrder() {
    when(mapping.getFieldMappings())
        .thenReturn(Map.of("z", OpenSearchDataType.of(OpenSearchDataType.MappingType.Keyword)));
    when(mapping2.getFieldMappings())
        .thenReturn(Map.of("z", nestedObject("name", OpenSearchDataType.MappingType.Keyword)));
    when(client.getIndexMappings("a-*"))
        .thenReturn(ImmutableMap.of("a-scalar", mapping, "a-object", mapping2));
    when(client.getIndexMappings("b-*"))
        .thenReturn(ImmutableMap.of("a-object", mapping2, "a-scalar", mapping));

    OpenSearchDataType first =
        new OpenSearchDescribeIndexRequest(client, "a-*").getFieldTypes().get("z");
    OpenSearchDataType second =
        new OpenSearchDescribeIndexRequest(client, "b-*").getFieldTypes().get("z");

    assertEquals(first.getMappingType(), second.getMappingType());
  }

  private static OpenSearchDataType nestedObject(
      String innerField, OpenSearchDataType.MappingType innerType) {
    return OpenSearchDataType.of(
        OpenSearchDataType.MappingType.Object,
        Map.of("properties", Map.of(innerField, Map.of("type", innerType.toString()))));
  }

  /** Empty object merged first must accept a populated sibling's leaf (regression: #5791). */
  @Test
  void getFieldTypesMergesEmptyObjectWithPopulatedSibling() {
    Map<String, Object> emptyLeaf = Map.of("type", "object");
    Map<String, Object> populatedLeaf =
        Map.of("type", "object", "properties", Map.of("leaf", Map.of("type", "keyword")));
    when(mapping.getFieldMappings()).thenReturn(Map.of("a", nestedObjectTo("c", emptyLeaf)));
    when(mapping2.getFieldMappings()).thenReturn(Map.of("a", nestedObjectTo("c", populatedLeaf)));
    // Empty side first so it becomes the accumulator whose c has no properties.
    when(client.getIndexMappings("idx-*"))
        .thenReturn(ImmutableMap.of("idx-empty", mapping, "idx-populated", mapping2));

    OpenSearchDescribeIndexRequest request = new OpenSearchDescribeIndexRequest(client, "idx-*");
    Map<String, OpenSearchDataType> result = request.getFieldTypes();

    OpenSearchDataType c = result.get("a").getProperties().get("b").getProperties().get("c");
    assertEquals(
        OpenSearchDataType.MappingType.Keyword, c.getProperties().get("leaf").getMappingType());
  }

  /** Builds {@code a: object -> b: object -> c}, with {@code c}'s inner mapping supplied. */
  private static OpenSearchDataType nestedObjectTo(String leafField, Map<String, Object> leaf) {
    return OpenSearchDataType.of(
        OpenSearchDataType.MappingType.Object,
        Map.of(
            "type",
            "object",
            "properties",
            Map.of("b", Map.of("type", "object", "properties", Map.of(leafField, leaf)))));
  }

  private static OpenSearchDataType.MappingType nestedFieldType(
      Map<String, OpenSearchDataType> mappings, String parent, String child) {
    return mappings.get(parent).getProperties().get(child).getMappingType();
  }

  @Test
  void testSearch() {
    when(mapping.getFieldMappings())
        .thenReturn(Map.of("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Keyword)));
    when(client.getIndexMappings("index")).thenReturn(ImmutableMap.of("test", mapping));

    final List<ExprValue> results = new OpenSearchDescribeIndexRequest(client, "index").search();
    assertEquals(1, results.size());
    assertThat(
        results.get(0).tupleValue(),
        anyOf(
            hasEntry("TABLE_NAME", stringValue("index")),
            hasEntry("COLUMN_NAME", stringValue("name")),
            hasEntry("TYPE_NAME", stringValue("STRING"))));
  }

  @Test
  void testSearchWithLangSpec() {
    when(mapping.getFieldMappings())
        .thenReturn(Map.of("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Keyword)));
    when(client.getIndexMappings("index")).thenReturn(ImmutableMap.of("test", mapping));

    final List<ExprValue> results =
        new OpenSearchDescribeIndexRequest(client, "index", PPL_SPEC).search();
    assertEquals(1, results.size());
    assertThat(
        results.get(0).tupleValue(),
        anyOf(
            hasEntry("TABLE_NAME", stringValue("index")),
            hasEntry("COLUMN_NAME", stringValue("name")),
            hasEntry("TYPE_NAME", stringValue("STRING"))));
  }

  /** The client resolves "cluster:index" itself, so the name reaches it unchanged. */
  @Test
  void testCrossClusterNameReachesTheClientUnchanged() {
    when(mapping.getFieldMappings())
        .thenReturn(Map.of("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Keyword)));
    when(client.getIndexMappings("ccs:index")).thenReturn(ImmutableMap.of("ccs:index", mapping));

    final List<ExprValue> results =
        new OpenSearchDescribeIndexRequest(client, "ccs:index").search();
    assertEquals(1, results.size());
    assertThat(
        results.get(0).tupleValue(),
        anyOf(
            hasEntry("TABLE_NAME", stringValue("index")),
            hasEntry("COLUMN_NAME", stringValue("name")),
            hasEntry("TYPE_NAME", stringValue("STRING"))));
  }

  @Test
  void testToString() {
    assertEquals(
        "OpenSearchDescribeIndexRequest{indexName='index'}",
        new OpenSearchDescribeIndexRequest(client, "index").toString());
  }

  @Test
  void testMergeObjectInsideMap() {
    OpenSearchDescribeIndexRequest openSearchDescribeIndexRequest =
        new OpenSearchDescribeIndexRequest(client, "index");
    when(mapping.getFieldMappings()).thenReturn(prepareMap1());
    when(mapping2.getFieldMappings()).thenReturn(prepareMap2());
    when(client.getIndexMappings("index"))
        .thenReturn(ImmutableMap.of("test1", mapping, "test2", mapping2));
    Map<String, OpenSearchDataType> result = openSearchDescribeIndexRequest.getFieldTypes();
    assertEquals(1, result.size());
    assertEquals(result.get("name"), prepareMapResult().get("name"));
  }

  @Test
  void testMergeObjectInsideMapWithLatest() {
    OpenSearchDescribeIndexRequest openSearchDescribeIndexRequest =
        new OpenSearchDescribeIndexRequest(client, "index");
    when(mapping.getFieldMappings())
        .thenReturn(
            Map.of(
                "name",
                OpenSearchDataType.of(
                    OpenSearchDataType.MappingType.Object,
                    Map.of(
                        "type", "object", "properties", Map.of("attr", Map.of("type", "text"))))));
    when(mapping2.getFieldMappings())
        .thenReturn(
            Map.of(
                "name",
                OpenSearchDataType.of(
                    OpenSearchDataType.MappingType.Object,
                    Map.of(
                        "type",
                        "object",
                        "properties",
                        Map.of("attr", Map.of("type", "integer"))))));
    when(client.getIndexMappings("index"))
        .thenReturn(ImmutableMap.of("test1", mapping, "test2", mapping2));
    Map<String, OpenSearchDataType> result = openSearchDescribeIndexRequest.getFieldTypes();
    assertEquals(1, result.size());
    assertEquals(
        result.get("name"),
        OpenSearchDataType.of(
            OpenSearchDataType.MappingType.Object,
            Map.of("type", "object", "properties", Map.of("attr", Map.of("type", "integer")))));
  }

  private Map<String, OpenSearchDataType> prepareMap1() {
    Map<String, OpenSearchDataType> map = new HashMap<>();
    Map<String, Object> innerMap = new LinkedHashMap<>();
    innerMap.put("type", "object");
    innerMap.put(
        "properties",
        Map.of(
            "attr1",
            Map.of("type", "text"),
            "recursive",
            Map.of("type", "nested", "properties", Map.of("attr1", Map.of("type", "text")))));
    map.put("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Object, innerMap));
    return map;
  }

  private Map<String, OpenSearchDataType> prepareMap2() {
    Map<String, OpenSearchDataType> map = new HashMap<>();
    Map<String, Object> innerMap = new LinkedHashMap<>();
    innerMap.put("type", "object");
    innerMap.put(
        "properties",
        Map.of(
            "attr2",
            Map.of("type", "text"),
            "recursive",
            Map.of("type", "nested", "properties", Map.of("attr2", Map.of("type", "text")))));
    map.put("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Object, innerMap));
    return map;
  }

  private Map<String, OpenSearchDataType> prepareMapResult() {
    Map<String, OpenSearchDataType> map = new HashMap<>();
    Map<String, Object> innerMap = new LinkedHashMap<>();
    innerMap.put("type", "object");
    innerMap.put(
        "properties",
        Map.of(
            "attr2",
            Map.of("type", "text"),
            "attr1",
            Map.of("type", "text"),
            "recursive",
            Map.of(
                "type",
                "nested",
                "properties",
                Map.of("attr1", Map.of("type", "text"), "attr2", Map.of("type", "text")))));
    map.put("name", OpenSearchDataType.of(OpenSearchDataType.MappingType.Object, innerMap));
    return map;
  }
}
