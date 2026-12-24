/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import static org.junit.Assert.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;
import static org.opensearch.index.query.QueryBuilders.*;
import static org.opensearch.search.sort.FieldSortBuilder.DOC_FIELD_NAME;
import static org.opensearch.search.sort.SortOrder.ASC;
import static org.opensearch.sql.data.type.ExprCoreType.INTEGER;
import static org.opensearch.sql.data.type.ExprCoreType.STRING;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.join.ScoreMode;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.*;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.sql.ast.expression.DataType;
import org.opensearch.sql.ast.expression.Literal;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.expression.DSL;
import org.opensearch.sql.expression.NamedExpression;
import org.opensearch.sql.expression.ReferenceExpression;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.type.OpenSearchAliasType;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.type.OpenSearchTextType;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder.PushDownUnSupportedException;
import org.opensearch.sql.opensearch.response.agg.CompositeAggregationParser;
import org.opensearch.sql.opensearch.response.agg.OpenSearchAggregationResponseParser;
import org.opensearch.sql.opensearch.response.agg.SinglePercentileParser;
import org.opensearch.sql.opensearch.response.agg.SingleValueParser;
import org.opensearch.sql.planner.logical.LogicalNested;
import org.opensearch.transport.client.node.NodeClient;

@ExtendWith(MockitoExtension.class)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OpenSearchRequestBuilderTest {

  private static final TimeValue DEFAULT_QUERY_TIMEOUT = TimeValue.timeValueMinutes(1L);
  private static final Integer DEFAULT_OFFSET = 0;
  private static final Integer MAX_RESULT_WINDOW = 500;

  private static final OpenSearchRequest.IndexName indexName =
      new OpenSearchRequest.IndexName("test");

  @Mock private OpenSearchExprValueFactory exprValueFactory;

  @Mock private OpenSearchClient client;

  @Mock private Settings settings;

  private OpenSearchRequestBuilder requestBuilder;

  @BeforeEach
  void setup() {
    requestBuilder = new OpenSearchRequestBuilder(exprValueFactory, MAX_RESULT_WINDOW, settings);
    lenient().when(settings.getSettingValue(Settings.Key.FIELD_TYPE_TOLERANCE)).thenReturn(false);
  }

  @Test
  void build_query_request() {
    Integer limit = 200;
    Integer offset = 0;
    requestBuilder.pushDownLimit(limit, offset);
    requestBuilder.pushDownTrackedScore(true);

    assertEquals(
        OpenSearchQueryRequest.of(
            "test",
            new SearchSourceBuilder()
                .from(offset)
                .size(limit)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .trackScores(true),
            exprValueFactory,
            List.of()),
        requestBuilder.build(indexName, null, client));
  }

  @Test
  void push_down_limit_with_offset_past_earlier_limit_requests_no_rows() {
    // `head 1 | head 6 from 2`: the first head leaves one row, the offset skips past it.
    requestBuilder.pushDownLimit(1, 0);
    requestBuilder.pushDownLimit(6, 2);

    OpenSearchRequest request = requestBuilder.build(indexName, null, client);

    assertEquals(0, requestBuilder.getMaxResponseSize());
    assertNotNull(request);
  }

  @Test
  void build_query_request_push_down_size() {
    Integer limit = 200;
    Integer offset = 0;
    requestBuilder.pushDownLimit(limit, offset);
    requestBuilder.pushDownTrackedScore(true);

    assertNotNull(requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void build_PIT_request_with_correct_size() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    Integer limit = 1;
    Integer offset = 0;
    requestBuilder.pushDownLimit(limit, offset);
    requestBuilder.pushDownPageSize(2);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder().from(offset).size(2).timeout(DEFAULT_QUERY_TIMEOUT),
            exprValueFactory,
            List.of(),
            TimeValue.timeValueMinutes(1),
            "samplePITId"),
        requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void build_PIT_request_does_not_prune_when_pruning_disabled() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    when(settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED)).thenReturn(false);
    OpenSearchRequest.IndexName wildcard = new OpenSearchRequest.IndexName("test-*");
    requestBuilder.pushDownFilter(rangeQuery("@timestamp").gte("now-1d"));
    requestBuilder.pushDownLimit(1, 0);
    requestBuilder.pushDownPageSize(2);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test-*"),
            new SearchSourceBuilder()
                .from(0)
                .size(2)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .query(rangeQuery("@timestamp").gte("now-1d")),
            exprValueFactory,
            List.of(),
            TimeValue.timeValueMinutes(1),
            "samplePITId"),
        requestBuilder.build(wildcard, DEFAULT_QUERY_TIMEOUT, client));
    verify(client, never()).getNodeClient();
  }

  @Test
  void build_PIT_request_does_not_prune_without_a_node_client() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    when(settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED)).thenReturn(true);
    // Only the node client can issue the pruning probes, so a REST client leaves the wildcard be.
    when(client.getNodeClient()).thenReturn(Optional.empty());
    OpenSearchRequest.IndexName wildcard = new OpenSearchRequest.IndexName("test-*");
    requestBuilder.pushDownFilter(rangeQuery("@timestamp").gte("now-1d"));
    requestBuilder.pushDownLimit(1, 0);
    requestBuilder.pushDownPageSize(2);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test-*"),
            new SearchSourceBuilder()
                .from(0)
                .size(2)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .query(rangeQuery("@timestamp").gte("now-1d")),
            exprValueFactory,
            List.of(),
            TimeValue.timeValueMinutes(1),
            "samplePITId"),
        requestBuilder.build(wildcard, DEFAULT_QUERY_TIMEOUT, client));
  }

  /** A plain search skips the shards that cannot match on its own, so it is never probed. */
  @Test
  void build_plain_request_is_not_pruned() {
    try (var pruners = whenPruned(new OpenSearchRequest.IndexName("test-a"), false)) {
      requestBuilder.pushDownLimit(400, 0);
      assertEquals(
          OpenSearchQueryRequest.of(
              "test-*",
              new SearchSourceBuilder()
                  .from(0)
                  .size(400)
                  .timeout(DEFAULT_QUERY_TIMEOUT)
                  .query(rangeQuery("@timestamp").gte("now-1d")),
              exprValueFactory,
              List.of()),
          requestBuilder.build(new OpenSearchRequest.IndexName("test-*"), null, client));
      assertTrue(pruners.constructed().isEmpty());
    }
  }

  @Test
  void build_aggregation_request_is_not_pruned() {
    try (var pruners = whenPruned(new OpenSearchRequest.IndexName("test-*"), true)) {
      AggregationBuilder agg = AggregationBuilders.count("c").field("_index");
      requestBuilder.pushDownAggregation(
          Pair.of(List.of(agg), new CompositeAggregationParser(new SingleValueParser("c"))));
      OpenSearchRequest request =
          requestBuilder.build(new OpenSearchRequest.IndexName("test-*"), null, client);
      assertEquals(
          new OpenSearchRequest.IndexName("test-*"),
          ((OpenSearchQueryRequest) request).getIndexName());
      assertTrue(pruners.constructed().isEmpty());
    }
  }

  @Test
  void build_PIT_request_opens_the_PIT_on_the_pruned_indices() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    try (var ignored = whenPruned(new OpenSearchRequest.IndexName("test-a"), false)) {
      requestBuilder.pushDownLimit(600, 0);
      OpenSearchRequest request =
          requestBuilder.build(
              new OpenSearchRequest.IndexName("test-*"), DEFAULT_QUERY_TIMEOUT, client);
      assertEquals(
          new OpenSearchRequest.IndexName("test-a"),
          ((OpenSearchQueryRequest) request).getIndexName());
      verify(client)
          .createPit(argThat(pit -> Arrays.equals(new String[] {"test-a"}, pit.indices())));
    }
  }

  @Test
  void build_PIT_request_opens_no_PIT_when_no_index_matches() {
    try (var ignored = whenPruned(new OpenSearchRequest.IndexName("test-*"), true)) {
      requestBuilder.pushDownLimit(600, 0);
      assertEquals(
          new OpenSearchEmptyRequest(exprValueFactory),
          requestBuilder.build(
              new OpenSearchRequest.IndexName("test-*"), DEFAULT_QUERY_TIMEOUT, client));
      verify(client, never()).createPit(any());
    }
  }

  private MockedConstruction<IndexPruner> whenPruned(
      OpenSearchRequest.IndexName name, boolean matchesNothing) {
    // Lenient: reads that are never pruned never consult the setting or the client.
    lenient().when(settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED)).thenReturn(true);
    lenient().when(client.getNodeClient()).thenReturn(Optional.of(mock(NodeClient.class)));
    requestBuilder.pushDownFilter(rangeQuery("@timestamp").gte("now-1d"));
    return mockConstruction(
        IndexPruner.class,
        (pruner, context) ->
            when(pruner.prune(any(), any()))
                .thenReturn(new IndexPruner.Result(name, matchesNothing)));
  }

  @Test
  void buildRequestWithPit_pageSizeNull_sizeGreaterThanMaxResultWindow() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    Integer limit = 600;
    Integer offset = 0;
    requestBuilder = new OpenSearchRequestBuilder(exprValueFactory, MAX_RESULT_WINDOW, settings);
    requestBuilder.pushDownLimit(limit, offset);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder()
                .from(offset)
                .size(MAX_RESULT_WINDOW - offset)
                .timeout(DEFAULT_QUERY_TIMEOUT),
            exprValueFactory,
            List.of(),
            TimeValue.timeValueMinutes(1),
            "samplePITId"),
        requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void buildRequestWithPit_pageSizeNull_sizeLessThanMaxResultWindow() {
    Integer limit = 400;
    Integer offset = 0;
    requestBuilder = new OpenSearchRequestBuilder(exprValueFactory, MAX_RESULT_WINDOW, settings);
    requestBuilder.pushDownLimit(limit, offset);

    assertEquals(
        OpenSearchQueryRequest.of(
            "test",
            new SearchSourceBuilder().from(offset).size(limit).timeout(DEFAULT_QUERY_TIMEOUT),
            exprValueFactory,
            List.of()),
        requestBuilder.build(indexName, null, client));
  }

  @Test
  void buildRequestWithPit_pageSizeNotNull_startFromZero() {
    int pageSize = 200;
    int offset = 0;
    int limit = 400;
    requestBuilder.pushDownPageSize(pageSize);
    requestBuilder.pushDownLimit(limit, offset);
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder().from(offset).size(pageSize).timeout(DEFAULT_QUERY_TIMEOUT),
            exprValueFactory,
            List.of(),
            TimeValue.timeValueMinutes(1),
            "samplePITId"),
        requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void buildRequestWithPit_pageSizeNotNull_startFromNonZero() {
    int pageSize = 200;
    int offset = 100;
    int limit = 400;
    requestBuilder.pushDownPageSize(pageSize);
    requestBuilder.pushDownLimit(limit, offset);
    assertThrows(
        UnsupportedOperationException.class,
        () -> {
          requestBuilder.build(indexName, TimeValue.timeValueMinutes(1), client);
        });
  }

  @Test
  void test_push_down_query() {
    QueryBuilder query = QueryBuilders.termQuery("intA", 1);
    requestBuilder.pushDownFilter(query);

    var r = requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client);
    Function<SearchRequest, SearchResponse> querySearch =
        searchRequest -> {
          assertEquals(
              new SearchSourceBuilder()
                  .from(DEFAULT_OFFSET)
                  .size(MAX_RESULT_WINDOW)
                  .timeout(DEFAULT_QUERY_TIMEOUT)
                  .query(query),
              searchRequest.source());
          return mock();
        };
    Function<SearchScrollRequest, SearchResponse> scrollSearch =
        searchScrollRequest -> {
          throw new UnsupportedOperationException();
        };
    r.search(querySearch, scrollSearch);
  }

  @Test
  void test_push_down_aggregation() {
    AggregationBuilder aggBuilder =
        AggregationBuilders.composite(
            "composite_buckets", Collections.singletonList(new TermsValuesSourceBuilder("longA")));
    OpenSearchAggregationResponseParser responseParser =
        new CompositeAggregationParser(new SingleValueParser("AVG(intA)"));
    requestBuilder.pushDownAggregation(Pair.of(List.of(aggBuilder), responseParser));

    assertEquals(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(0)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .aggregation(aggBuilder),
        requestBuilder.getSourceBuilder());
    verify(exprValueFactory).setParser(responseParser);
  }

  @Test
  void test_push_down_percentile_aggregation() {
    AggregationBuilder aggBuilder =
        AggregationBuilders.composite(
            "composite_buckets", Collections.singletonList(new TermsValuesSourceBuilder("longA")));
    OpenSearchAggregationResponseParser responseParser =
        new CompositeAggregationParser(new SinglePercentileParser("PERCENTILE(intA, 50)"));
    requestBuilder.pushDownAggregation(Pair.of(List.of(aggBuilder), responseParser));

    assertEquals(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(0)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .aggregation(aggBuilder),
        requestBuilder.getSourceBuilder());
    verify(exprValueFactory).setParser(responseParser);
  }

  @Test
  void test_push_down_query_and_sort() {
    QueryBuilder query = QueryBuilders.termQuery("intA", 1);
    requestBuilder.pushDownFilter(query);

    FieldSortBuilder sortBuilder = SortBuilders.fieldSort("intA");
    requestBuilder.pushDownSort(List.of(sortBuilder));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .query(query)
            .sort(sortBuilder),
        requestBuilder);
  }

  @Test
  void test_push_down_query_not_null() {
    SearchSourceBuilder sourceBuilder = requestBuilder.getSourceBuilder();
    sourceBuilder.query(QueryBuilders.termQuery("name", "John"));

    QueryBuilder query = QueryBuilders.termQuery("intA", 1);
    requestBuilder.pushDownFilter(query);

    BoolQueryBuilder expectedQuery =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("name", "John")).filter(query);

    SearchSourceBuilder expectedSourceBuilder =
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .query(expectedQuery);

    assertSearchSourceBuilder(expectedSourceBuilder, requestBuilder);
  }

  @Test
  void test_push_down_query_with_bool_filter() {
    BoolQueryBuilder initialBoolQuery =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("name", "John"));

    SearchSourceBuilder sourceBuilder = requestBuilder.getSourceBuilder();
    sourceBuilder.query(initialBoolQuery);

    QueryBuilder newQuery = QueryBuilders.termQuery("intA", 1);
    requestBuilder.pushDownFilter(newQuery);
    initialBoolQuery.filter(newQuery);
    SearchSourceBuilder expectedSourceBuilder =
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .query(initialBoolQuery);

    assertSearchSourceBuilder(expectedSourceBuilder, requestBuilder);
  }

  @Test
  void test_push_down_query_with_bool_filter_for_calcite() {
    BoolQueryBuilder initialBoolQuery =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("name", "John"));

    SearchSourceBuilder sourceBuilder = requestBuilder.getSourceBuilder();
    sourceBuilder.query(initialBoolQuery);

    QueryBuilder newQuery = QueryBuilders.termQuery("intA", 1);
    requestBuilder.pushDownFilterForCalcite(newQuery);
    initialBoolQuery.filter(newQuery);
    SearchSourceBuilder expectedSourceBuilder =
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .query(QueryBuilders.boolQuery().filter(initialBoolQuery).filter(newQuery));

    assertSearchSourceBuilder(expectedSourceBuilder, requestBuilder);
  }

  void assertSearchSourceBuilder(
      SearchSourceBuilder expected, OpenSearchRequestBuilder requestBuilder)
      throws UnsupportedOperationException {
    Function<SearchRequest, SearchResponse> querySearch =
        searchRequest -> {
          assertEquals(expected, searchRequest.source());
          return when(mock(SearchResponse.class).getHits())
              .thenReturn(
                  new SearchHits(
                      new SearchHit[0], new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0.0f))
              .getMock();
        };
    Function<SearchScrollRequest, SearchResponse> scrollSearch =
        searchScrollRequest -> {
          throw new UnsupportedOperationException();
        };
    requestBuilder
        .build(indexName, DEFAULT_QUERY_TIMEOUT, client)
        .search(querySearch, scrollSearch);
  }

  @Test
  void test_push_down_sort() {
    FieldSortBuilder sortBuilder = SortBuilders.fieldSort("intA");
    requestBuilder.pushDownSort(List.of(sortBuilder));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .sort(sortBuilder),
        requestBuilder);
  }

  @Test
  void test_push_down_non_field_sort() {
    ScoreSortBuilder sortBuilder = SortBuilders.scoreSort();
    requestBuilder.pushDownSort(List.of(sortBuilder));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .sort(sortBuilder),
        requestBuilder);
  }

  @Test
  void test_push_down_multiple_sort() {
    requestBuilder.pushDownSort(
        List.of(SortBuilders.fieldSort("intA"), SortBuilders.fieldSort("intB")));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .sort(SortBuilders.fieldSort("intA"))
            .sort(SortBuilders.fieldSort("intB")),
        requestBuilder);
  }

  @Test
  void test_push_down_project() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    Set<ReferenceExpression> references = Set.of(DSL.ref("intA", INTEGER));
    requestBuilder.pushDownProjects(references);

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .sort(DOC_FIELD_NAME, ASC)
            .sort(SortBuilders.shardDocSort())
            .pointInTimeBuilder(new PointInTimeBuilder("samplePITId"))
            .fetchSource(new String[] {"intA"}, new String[0]),
        requestBuilder);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder()
                .from(DEFAULT_OFFSET)
                .size(MAX_RESULT_WINDOW)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .sort(DOC_FIELD_NAME, ASC)
                .sort(SortBuilders.shardDocSort())
                .pointInTimeBuilder(new PointInTimeBuilder("samplePITId"))
                .fetchSource("intA", null),
            exprValueFactory,
            List.of("intA"),
            DEFAULT_QUERY_TIMEOUT,
            "samplePITId"),
        requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void test_push_down_project_limit() {
    Set<ReferenceExpression> references = Set.of(DSL.ref("intA", INTEGER));
    requestBuilder.pushDownProjects(references);

    Integer limit = 200;
    Integer offset = 0;
    requestBuilder.pushDownLimit(limit, offset);

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(offset)
            .size(limit)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .fetchSource(new String[] {"intA"}, new String[0]),
        requestBuilder);

    assertEquals(
        OpenSearchQueryRequest.of(
            "test",
            new SearchSourceBuilder()
                .from(offset)
                .size(limit)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .fetchSource("intA", null),
            exprValueFactory,
            List.of("intA")),
        requestBuilder.build(indexName, null, client));
  }

  @Test
  void test_push_down_project_limit_and_offset() {
    Set<ReferenceExpression> references = Set.of(DSL.ref("intA", INTEGER));
    requestBuilder.pushDownProjects(references);

    Integer limit = 200;
    Integer offset = 10;
    requestBuilder.pushDownLimit(limit, offset);

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(offset)
            .size(limit)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .fetchSource(new String[] {"intA"}, new String[0]),
        requestBuilder);

    assertEquals(
        OpenSearchQueryRequest.of(
            "test",
            new SearchSourceBuilder()
                .from(offset)
                .size(limit)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .fetchSource("intA", null),
            exprValueFactory,
            List.of("intA")),
        requestBuilder.build(indexName, null, client));
  }

  @Test
  void test_push_down_nested() {
    List<Map<String, ReferenceExpression>> args =
        List.of(
            Map.of(
                "field", new ReferenceExpression("message.info", STRING),
                "path", new ReferenceExpression("message", STRING)));

    List<NamedExpression> projectList =
        List.of(new NamedExpression("message.info", DSL.nested(DSL.ref("message.info", STRING))));

    LogicalNested nested = new LogicalNested(null, args, projectList);
    requestBuilder.pushDownNested(nested.getFields());

    NestedQueryBuilder nestedQuery =
        nestedQuery("message", matchAllQuery(), ScoreMode.None)
            .innerHit(
                new InnerHitBuilder()
                    .setFetchSourceContext(
                        new FetchSourceContext(true, new String[] {"message.info"}, null)));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .query(boolQuery().filter(boolQuery().must(nestedQuery)))
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT),
        requestBuilder);
  }

  @Test
  void test_push_down_project_with_alias_type() {
    when(client.createPit(any(CreatePitRequest.class))).thenReturn("samplePITId");
    Set<ReferenceExpression> references =
        Set.of(
            DSL.ref("intA", OpenSearchTextType.of()),
            DSL.ref("intB", new OpenSearchAliasType("intA", OpenSearchTextType.of())));
    requestBuilder.pushDownProjects(references);

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT)
            .sort(DOC_FIELD_NAME, ASC)
            .sort(SortBuilders.shardDocSort())
            .pointInTimeBuilder(new PointInTimeBuilder("samplePITId"))
            .fetchSource(new String[] {"intA"}, new String[0]),
        requestBuilder);

    assertEquals(
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder()
                .from(DEFAULT_OFFSET)
                .size(MAX_RESULT_WINDOW)
                .timeout(DEFAULT_QUERY_TIMEOUT)
                .sort(DOC_FIELD_NAME, ASC)
                .sort(SortBuilders.shardDocSort())
                .pointInTimeBuilder(new PointInTimeBuilder("samplePITId"))
                .fetchSource("intA", null),
            exprValueFactory,
            List.of("intA"),
            DEFAULT_QUERY_TIMEOUT,
            "samplePITId"),
        requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void test_push_down_multiple_nested_with_same_path() {
    List<Map<String, ReferenceExpression>> args =
        List.of(
            Map.of(
                "field", new ReferenceExpression("message.info", STRING),
                "path", new ReferenceExpression("message", STRING)),
            Map.of(
                "field", new ReferenceExpression("message.from", STRING),
                "path", new ReferenceExpression("message", STRING)));
    List<NamedExpression> projectList =
        List.of(
            new NamedExpression("message.info", DSL.nested(DSL.ref("message.info", STRING))),
            new NamedExpression("message.from", DSL.nested(DSL.ref("message.from", STRING))));

    LogicalNested nested = new LogicalNested(null, args, projectList);
    requestBuilder.pushDownNested(nested.getFields());

    NestedQueryBuilder nestedQuery =
        nestedQuery("message", matchAllQuery(), ScoreMode.None)
            .innerHit(
                new InnerHitBuilder()
                    .setFetchSourceContext(
                        new FetchSourceContext(
                            true, new String[] {"message.info", "message.from"}, null)));
    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .query(boolQuery().filter(boolQuery().must(nestedQuery)))
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT),
        requestBuilder);
  }

  @Test
  void test_push_down_nested_with_filter() {
    List<Map<String, ReferenceExpression>> args =
        List.of(
            Map.of(
                "field", new ReferenceExpression("message.info", STRING),
                "path", new ReferenceExpression("message", STRING)));

    List<NamedExpression> projectList =
        List.of(new NamedExpression("message.info", DSL.nested(DSL.ref("message.info", STRING))));

    LogicalNested nested = new LogicalNested(null, args, projectList);
    requestBuilder.getSourceBuilder().query(QueryBuilders.rangeQuery("myNum").gt(3));
    requestBuilder.pushDownNested(nested.getFields());

    NestedQueryBuilder nestedQuery =
        nestedQuery("message", matchAllQuery(), ScoreMode.None)
            .innerHit(
                new InnerHitBuilder()
                    .setFetchSourceContext(
                        new FetchSourceContext(true, new String[] {"message.info"}, null)));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .query(
                boolQuery()
                    .filter(
                        boolQuery()
                            .must(QueryBuilders.rangeQuery("myNum").gt(3))
                            .must(nestedQuery)))
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT),
        requestBuilder);
  }

  @Test
  void testPushDownNestedWithNestedFilter() {
    List<Map<String, ReferenceExpression>> args =
        List.of(
            Map.of(
                "field", new ReferenceExpression("message.info", STRING),
                "path", new ReferenceExpression("message", STRING)));

    List<NamedExpression> projectList =
        List.of(new NamedExpression("message.info", DSL.nested(DSL.ref("message.info", STRING))));

    QueryBuilder innerFilterQuery = QueryBuilders.rangeQuery("myNum").gt(3);
    QueryBuilder filterQuery =
        QueryBuilders.nestedQuery("message", innerFilterQuery, ScoreMode.None);
    LogicalNested nested = new LogicalNested(null, args, projectList);
    requestBuilder.getSourceBuilder().query(filterQuery);
    requestBuilder.pushDownNested(nested.getFields());

    NestedQueryBuilder nestedQuery =
        nestedQuery("message", matchAllQuery(), ScoreMode.None)
            .innerHit(
                new InnerHitBuilder()
                    .setFetchSourceContext(
                        new FetchSourceContext(true, new String[] {"message.info"}, null)));

    assertSearchSourceBuilder(
        new SearchSourceBuilder()
            .query(boolQuery().filter(boolQuery().must(filterQuery)))
            .from(DEFAULT_OFFSET)
            .size(MAX_RESULT_WINDOW)
            .timeout(DEFAULT_QUERY_TIMEOUT),
        requestBuilder);
  }

  @Test
  void test_push_type_mapping() {
    Map<String, OpenSearchDataType> typeMapping = Map.of("intA", OpenSearchDataType.of(INTEGER));
    requestBuilder.pushTypeMapping(typeMapping);

    verify(exprValueFactory).extendTypeMapping(typeMapping);
  }

  @Test
  void push_down_highlight_with_repeating_fields() {
    requestBuilder.pushDownHighlight("name", Map.of());
    var exception =
        assertThrows(
            SemanticCheckException.class, () -> requestBuilder.pushDownHighlight("name", Map.of()));
    assertEquals("Duplicate field name in highlight", exception.getMessage());
  }

  @Test
  void test_push_down_highlight_with_pre_tags() {
    requestBuilder.pushDownHighlight(
        "name", Map.of("pre_tags", new Literal("pre1", DataType.STRING)));

    SearchSourceBuilder sourceBuilder = requestBuilder.getSourceBuilder();
    assertNotNull(sourceBuilder.highlighter());
    assertEquals(1, sourceBuilder.highlighter().fields().size());
    HighlightBuilder.Field field = sourceBuilder.highlighter().fields().get(0);
    assertEquals("name", field.name());
    assertEquals("pre1", field.preTags()[0]);
  }

  @Test
  void test_push_down_highlight_with_post_tags() {
    requestBuilder.pushDownHighlight(
        "name", Map.of("post_tags", new Literal("post1", DataType.STRING)));

    SearchSourceBuilder sourceBuilder = requestBuilder.getSourceBuilder();
    assertNotNull(sourceBuilder.highlighter());
    assertEquals(1, sourceBuilder.highlighter().fields().size());
    HighlightBuilder.Field field = sourceBuilder.highlighter().fields().get(0);
    assertEquals("name", field.name());
    assertEquals("post1", field.postTags()[0]);
  }

  @Test
  void push_down_page_size() {
    requestBuilder.pushDownPageSize(3);
    assertSearchSourceBuilder(
        new SearchSourceBuilder().from(DEFAULT_OFFSET).size(3).timeout(DEFAULT_QUERY_TIMEOUT),
        requestBuilder);
  }

  @Test
  void exception_when_non_zero_offset_and_page_size() {
    requestBuilder.pushDownPageSize(3);
    requestBuilder.pushDownLimit(300, 2);
    assertThrows(
        UnsupportedOperationException.class,
        () -> requestBuilder.build(indexName, DEFAULT_QUERY_TIMEOUT, client));
  }

  @Test
  void maxResponseSize_is_page_size() {
    requestBuilder.pushDownPageSize(4);
    assertEquals(4, requestBuilder.getMaxResponseSize());
  }

  @Test
  void maxResponseSize_is_limit() {
    requestBuilder.pushDownLimit(100, 0);
    assertEquals(100, requestBuilder.getMaxResponseSize());
  }

  @Test
  void exception_when_pushDown_limit_with_offset_exceed_maxResultWindow() {
    Exception e =
        assertThrows(
            PushDownUnSupportedException.class,
            () -> requestBuilder.pushDownLimit(100, MAX_RESULT_WINDOW));
    assertEquals(
        "Requested offset 500 should be less than the max result window 500", e.getMessage());
  }
}
