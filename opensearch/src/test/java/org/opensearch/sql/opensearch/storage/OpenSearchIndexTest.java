/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.hasEntry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.data.type.ExprCoreType.INTEGER;
import static org.opensearch.sql.data.type.ExprCoreType.STRING;
import static org.opensearch.sql.expression.DSL.named;
import static org.opensearch.sql.expression.DSL.ref;
import static org.opensearch.sql.opensearch.data.type.OpenSearchDataType.MappingType;
import static org.opensearch.sql.planner.logical.LogicalPlanDSL.eval;
import static org.opensearch.sql.planner.logical.LogicalPlanDSL.project;
import static org.opensearch.sql.planner.logical.LogicalPlanDSL.remove;
import static org.opensearch.sql.planner.logical.LogicalPlanDSL.rename;
import static org.opensearch.sql.planner.logical.LogicalPlanDSL.sort;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelFieldCollation.Direction;
import org.apache.calcite.rel.RelFieldCollation.NullDirection;
import org.apache.calcite.rex.RexBuilder;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.sql.ast.tree.Sort;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.data.type.ExprType;
import org.opensearch.sql.expression.Expression;
import org.opensearch.sql.expression.NamedExpression;
import org.opensearch.sql.expression.ReferenceExpression;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.type.OpenSearchTextType;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.mapping.IndexMapping;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.storage.scan.CalciteLogicalIndexScan;
import org.opensearch.sql.opensearch.storage.scan.OpenSearchIndexScan;
import org.opensearch.sql.opensearch.storage.scan.context.SortExprDigest;
import org.opensearch.sql.planner.logical.LogicalPlan;
import org.opensearch.sql.planner.logical.LogicalPlanDSL;
import org.opensearch.sql.planner.physical.PhysicalPlanDSL;
import org.opensearch.transport.client.node.NodeClient;

@ExtendWith(MockitoExtension.class)
class OpenSearchIndexTest {

  public static final TimeValue SCROLL_TIMEOUT = new TimeValue(1);
  public static final OpenSearchRequest.IndexName INDEX_NAME =
      new OpenSearchRequest.IndexName("test");

  @Mock private OpenSearchClient client;

  @Mock private OpenSearchExprValueFactory exprValueFactory;

  @Mock private Settings settings;

  @Mock private IndexMapping mapping;

  private OpenSearchIndex index;

  @BeforeEach
  void setUp() {
    this.index = new OpenSearchIndex(client, settings, "test");
    lenient().when(settings.getSettingValue(Settings.Key.FIELD_TYPE_TOLERANCE)).thenReturn(true);
    lenient()
        .when(settings.getSettingValue(Settings.Key.SQL_CURSOR_KEEP_ALIVE))
        .thenReturn(TimeValue.timeValueMinutes(1));
  }

  @Test
  void isExist() {
    when(client.exists("test")).thenReturn(true);

    assertTrue(index.exists());
  }

  @Test
  void createIndex() {
    Map<String, Object> mappings =
        Map.of(
            "properties",
            Map.of(
                "name", "text",
                "age", "integer"));
    doNothing().when(client).createIndex("test", mappings);

    Map<String, ExprType> schema = new HashMap<>();
    schema.put(
        "name",
        OpenSearchTextType.of(Map.of("keyword", OpenSearchDataType.of(MappingType.Keyword))));
    schema.put("age", INTEGER);
    index.create(schema);
    verify(client).createIndex(any(), any());
  }

  @Test
  void getFieldTypes() {
    when(mapping.getFieldMappings())
        .thenReturn(
            ImmutableMap.<String, MappingType>builder()
                .put("name", MappingType.Keyword)
                .put("address", MappingType.Text)
                .put("age", MappingType.Integer)
                .put("account_number", MappingType.Long)
                .put("balance1", MappingType.Float)
                .put("balance2", MappingType.Double)
                .put("gender", MappingType.Boolean)
                .put("family", MappingType.Nested)
                .put("employer", MappingType.Object)
                .put("birthday", MappingType.Date)
                .put("id1", MappingType.Byte)
                .put("id2", MappingType.Short)
                .put("blob", MappingType.Binary)
                .build()
                .entrySet()
                .stream()
                .collect(
                    Collectors.toMap(Map.Entry::getKey, e -> OpenSearchDataType.of(e.getValue()))));
    when(client.getIndexMappings("test")).thenReturn(ImmutableMap.of("test", mapping));

    // Run more than once to confirm caching logic is covered and can work
    for (int i = 0; i < 2; i++) {
      Map<String, ExprType> fieldTypes = index.getFieldTypes();
      assertThat(
          fieldTypes,
          allOf(
              aMapWithSize(13),
              hasEntry("name", ExprCoreType.STRING),
              hasEntry("address", (ExprType) OpenSearchDataType.of(MappingType.Text)),
              hasEntry("age", ExprCoreType.INTEGER),
              hasEntry("account_number", ExprCoreType.LONG),
              hasEntry("balance1", ExprCoreType.FLOAT),
              hasEntry("balance2", ExprCoreType.DOUBLE),
              hasEntry("gender", ExprCoreType.BOOLEAN),
              hasEntry("family", ExprCoreType.ARRAY),
              hasEntry("employer", ExprCoreType.STRUCT),
              hasEntry("birthday", (ExprType) OpenSearchDataType.of(MappingType.Date)),
              hasEntry("id1", ExprCoreType.BYTE),
              hasEntry("id2", ExprCoreType.SHORT),
              hasEntry("blob", (ExprType) OpenSearchDataType.of(MappingType.Binary))));
    }
  }

  @Test
  void sortOnAliasSpanningMultipleIndicesUsesMappedSortTypes() {
    when(mapping.getFieldMappings())
        .thenReturn(
            Map.of(
                "message",
                    OpenSearchTextType.of(
                        Map.of("raw", OpenSearchDataType.of(MappingType.Keyword))),
                "time", OpenSearchDataType.of(MappingType.Date),
                "latency", OpenSearchDataType.of(MappingType.Double)));
    when(client.getIndexMappings("test"))
        .thenReturn(Map.of("a", mapping, "b", Mockito.mock(IndexMapping.class)));
    when(client.getIndexMaxResultWindows("test")).thenReturn(Map.of("a", 10000, "b", 10000));
    var types = new JavaTypeFactoryImpl();
    var cluster = RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(types));
    var table = Mockito.mock(RelOptTable.class);
    when(table.getRowType()).thenReturn(types.builder().build());
    var scan = new CalciteLogicalIndexScan(cluster, table, index);
    var sorted =
        scan.pushdownSortExpr(
            List.of(
                new SortExprDigest("message", Direction.ASCENDING, NullDirection.FIRST),
                new SortExprDigest("time", Direction.DESCENDING, NullDirection.LAST),
                new SortExprDigest("latency", Direction.ASCENDING, NullDirection.FIRST)));

    assertEquals(
        List.of(
            SortBuilders.fieldSort("message.raw").unmappedType("keyword").missing("_first"),
            SortBuilders.fieldSort("time")
                .unmappedType("date")
                .order(SortOrder.DESC)
                .missing("_last"),
            SortBuilders.fieldSort("latency").unmappedType("double").missing("_first")),
        sorted.getPushDownContext().createRequestBuilder().getSourceBuilder().sorts());
    verify(client).getIndexMappings("test");
  }

  @Test
  void checkCacheUsedForFieldMappings() {
    when(mapping.getFieldMappings())
        .thenReturn(Map.of("name", OpenSearchDataType.of(MappingType.Keyword)));
    when(client.getIndexMappings("test")).thenReturn(ImmutableMap.of("test", mapping));

    OpenSearchIndex index = new OpenSearchIndex(client, settings, "test");
    assertThat(index.getFieldTypes(), allOf(aMapWithSize(1), hasEntry("name", STRING)));
    assertFalse(index.spansMultipleIndices());
    assertThat(
        index.getFieldOpenSearchTypes(),
        allOf(aMapWithSize(1), hasEntry("name", OpenSearchDataType.of(STRING))));

    lenient()
        .when(mapping.getFieldMappings())
        .thenReturn(Map.of("name", OpenSearchDataType.of(MappingType.Integer)));

    assertThat(index.getFieldTypes(), allOf(aMapWithSize(1), hasEntry("name", STRING)));
    assertThat(
        index.getFieldOpenSearchTypes(),
        allOf(aMapWithSize(1), hasEntry("name", OpenSearchDataType.of(STRING))));
  }

  @Test
  void getReservedFieldTypes() {
    Map<String, ExprType> fieldTypes = index.getReservedFieldTypes();
    assertThat(
        fieldTypes,
        allOf(
            aMapWithSize(6),
            hasEntry("_id", ExprCoreType.STRING),
            hasEntry("_index", ExprCoreType.STRING),
            hasEntry("_routing", ExprCoreType.STRING),
            hasEntry("_sort", ExprCoreType.LONG),
            hasEntry("_score", ExprCoreType.FLOAT),
            hasEntry("_maxscore", ExprCoreType.FLOAT)));
  }

  @Test
  void getMaxInnerResultWindowTakesSmallestAndCaches() {
    OpenSearchIndex multi = new OpenSearchIndex(client, settings, "a,b");
    when(client.getIndexMaxInnerResultWindows("a", "b")).thenReturn(Map.of("a", 500, "b", 200));
    assertEquals(200, multi.getMaxInnerResultWindow());
    assertEquals("b", multi.getMaxInnerResultWindowIndex());
    assertEquals(200, multi.getMaxInnerResultWindow());
    verify(client, times(1)).getIndexMaxInnerResultWindows("a", "b");
  }

  @Test
  void getMaxInnerResultWindowDefaultsWhenNothingIsRead() {
    OpenSearchIndex remote = new OpenSearchIndex(client, settings, "dead:b");
    when(client.getIndexMaxInnerResultWindows("dead:b")).thenReturn(Map.of());
    assertEquals(100, remote.getMaxInnerResultWindow());
    assertEquals("dead:b", remote.getMaxInnerResultWindowIndex());
  }

  @Test
  void implementRelationOperatorOnly() {
    when(client.getIndexMaxResultWindows("test")).thenReturn(Map.of("test", 10000));
    LogicalPlan plan = index.createScanBuilder();
    Integer maxResultWindow = index.getMaxResultWindow();
    final var requestBuilder =
        new OpenSearchRequestBuilder(exprValueFactory, maxResultWindow, settings);
    assertEquals(
        new OpenSearchIndexScan(
            client, requestBuilder.build(INDEX_NAME, SCROLL_TIMEOUT, client, true)),
        index.implement(index.optimize(plan)));
  }

  @Test
  void implementRelationOperatorWithOptimization() {
    when(client.getIndexMaxResultWindows("test")).thenReturn(Map.of("test", 10000));
    LogicalPlan plan = index.createScanBuilder();
    Integer maxResultWindow = index.getMaxResultWindow();
    final var requestBuilder =
        new OpenSearchRequestBuilder(exprValueFactory, maxResultWindow, settings);
    assertEquals(
        new OpenSearchIndexScan(
            client, requestBuilder.build(INDEX_NAME, SCROLL_TIMEOUT, client, true)),
        index.implement(plan));
  }

  @Test
  void implementOtherLogicalOperators() {
    when(client.getIndexMaxResultWindows("test")).thenReturn(Map.of("test", 10000));
    when(client.getNodeClient()).thenReturn(Optional.of(Mockito.mock(NodeClient.class)));
    NamedExpression include = named("age", ref("age", INTEGER));
    ReferenceExpression exclude = ref("name", STRING);
    ReferenceExpression dedupeField = ref("name", STRING);
    Map<ReferenceExpression, ReferenceExpression> mappings =
        ImmutableMap.of(ref("name", STRING), ref("lastname", STRING));
    Pair<ReferenceExpression, Expression> newEvalField =
        ImmutablePair.of(ref("name1", STRING), ref("name", STRING));
    Pair<Sort.SortOption, Expression> sortField =
        ImmutablePair.of(Sort.SortOption.DEFAULT_ASC, ref("name1", STRING));

    LogicalPlan plan =
        project(
            LogicalPlanDSL.dedupe(
                sort(
                    eval(
                        remove(rename(index.createScanBuilder(), mappings), exclude), newEvalField),
                    sortField),
                dedupeField),
            include);

    Integer maxResultWindow = index.getMaxResultWindow();
    final var requestBuilder =
        new OpenSearchRequestBuilder(exprValueFactory, maxResultWindow, settings);
    assertEquals(
        PhysicalPlanDSL.project(
            PhysicalPlanDSL.dedupe(
                PhysicalPlanDSL.sort(
                    PhysicalPlanDSL.eval(
                        PhysicalPlanDSL.remove(
                            PhysicalPlanDSL.rename(
                                new OpenSearchIndexScan(
                                    client,
                                    requestBuilder.build(INDEX_NAME, SCROLL_TIMEOUT, client, true)),
                                mappings),
                            exclude),
                        newEvalField),
                    sortField),
                dedupeField),
            include),
        index.implement(plan));
  }

  @Test
  void isFieldTypeTolerance() {
    when(settings.getSettingValue(Settings.Key.FIELD_TYPE_TOLERANCE))
        .thenReturn(true)
        .thenReturn(false);
    assertTrue(index.isFieldTypeTolerance());
    assertFalse(index.isFieldTypeTolerance());
  }
}
