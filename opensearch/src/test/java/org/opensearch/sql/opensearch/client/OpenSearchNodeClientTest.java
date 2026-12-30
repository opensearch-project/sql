/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.client;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.opensearch.client.OpenSearchClient.META_CLUSTER_NAME;
import static org.opensearch.sql.opensearch.data.type.OpenSearchDataType.MappingType;

import com.google.common.base.Charsets;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import java.io.IOException;
import java.net.URL;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.SneakyThrows;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.lucene.search.TotalHits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.create.CreateIndexResponse;
import org.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.opensearch.action.admin.indices.exists.indices.IndicesExistsResponse;
import org.opensearch.action.admin.indices.get.GetIndexResponse;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.search.*;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.Strings;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.data.model.ExprIntegerValue;
import org.opensearch.sql.data.model.ExprTupleValue;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.executor.Warning;
import org.opensearch.sql.opensearch.data.type.OpenSearchAliasType;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.type.OpenSearchTextType;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.mapping.IndexMapping;
import org.opensearch.sql.opensearch.request.OpenSearchQueryRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.request.OpenSearchScrollRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.transport.RemoteClusterService;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.node.NodeClient;

@ExtendWith(MockitoExtension.class)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OpenSearchNodeClientTest {

  private static final String TEST_MAPPING_FILE = "mappings/accounts.json";
  private static final String TEST_MAPPING_SETTINGS_FILE = "mappings/accounts2.json";

  @Mock(answer = RETURNS_DEEP_STUBS)
  private NodeClient nodeClient;

  @Mock private OpenSearchExprValueFactory factory;

  @Mock private SearchHit searchHit;

  @Mock private GetIndexResponse indexResponse;

  private final ExprTupleValue exprTupleValue =
      ExprTupleValue.fromExprValueMap(Map.of("id", new ExprIntegerValue(1)));

  private OpenSearchClient client;

  private final RemoteClusterServiceProvider remoteClusters = new RemoteClusterServiceProvider();

  @BeforeEach
  void setUp() {
    this.client = new OpenSearchNodeClient(nodeClient, remoteClusters);
    // Cleanup runs on the generic pool; here on the test's own thread.
    lenient()
        .when(nodeClient.threadPool().generic())
        .thenReturn(OpenSearchExecutors.newDirectExecutorService());
  }

  @Test
  void is_index_exist() {
    when(nodeClient.admin().indices().exists(any(IndicesExistsRequest.class)).actionGet())
        .thenReturn(new IndicesExistsResponse(true));

    assertTrue(client.exists("test"));
  }

  @Test
  void is_index_not_exist() {
    String indexName = "test";
    when(nodeClient.admin().indices().exists(any(IndicesExistsRequest.class)).actionGet())
        .thenReturn(new IndicesExistsResponse(false));

    assertFalse(client.exists(indexName));
  }

  @Test
  void is_index_exist_with_exception() {
    when(nodeClient.admin().indices().exists(any())).thenThrow(RuntimeException.class);

    assertThrows(IllegalStateException.class, () -> client.exists("test"));
  }

  @Test
  void create_index() {
    String indexName = "test";
    Map<String, Object> mappings = ImmutableMap.of("properties", ImmutableMap.of("name", "text"));
    when(nodeClient.admin().indices().create(any(CreateIndexRequest.class)).actionGet())
        .thenReturn(new CreateIndexResponse(true, true, indexName));

    client.createIndex(indexName, mappings);
  }

  @Test
  void create_index_with_exception() {
    when(nodeClient.admin().indices().create(any())).thenThrow(RuntimeException.class);

    assertThrows(IllegalStateException.class, () -> client.createIndex("test", ImmutableMap.of()));
  }

  @Test
  void get_index_mappings() throws IOException {
    URL url = Resources.getResource(TEST_MAPPING_FILE);
    String mappings = Resources.toString(url, Charsets.UTF_8);
    String indexName = "test";
    mockNodeClientIndicesMappings(indexName, mappings);

    Map<String, IndexMapping> indexMappings = client.getIndexMappings(indexName);

    var mapping = indexMappings.values().iterator().next().getFieldMappings();
    var parsedTypes = OpenSearchDataType.traverseAndFlatten(mapping);
    assertAll(
        () -> assertEquals(1, indexMappings.size()),
        // 11 types extended to 18 after flattening
        () -> assertEquals(11, mapping.size()),
        () -> assertEquals(18, parsedTypes.size()),
        () -> assertEquals("TEXT", mapping.get("address").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Text), parsedTypes.get("address")),
        () -> assertEquals("INTEGER", mapping.get("age").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Integer), parsedTypes.get("age")),
        () -> assertEquals("DOUBLE", mapping.get("balance").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Double), parsedTypes.get("balance")),
        () -> assertEquals("KEYWORD", mapping.get("city").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Keyword), parsedTypes.get("city")),
        () -> assertEquals("TIMESTAMP", mapping.get("birthday").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Date), parsedTypes.get("birthday")),
        () -> assertEquals("GEO_POINT", mapping.get("location").legacyTypeName()),
        () ->
            assertEquals(OpenSearchTextType.of(MappingType.GeoPoint), parsedTypes.get("location")),
        // unknown type isn't parsed and ignored
        () -> assertFalse(mapping.containsKey("new_field")),
        () -> assertNull(parsedTypes.get("new_field")),
        () -> assertEquals("TEXT", mapping.get("field with spaces").legacyTypeName()),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Text), parsedTypes.get("field with spaces")),
        () -> assertEquals("TEXT", mapping.get("employer").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Text), parsedTypes.get("employer")),
        // `employer` is a `text` with `fields`
        () -> assertTrue(((OpenSearchTextType) parsedTypes.get("employer")).getFields().size() > 0),
        () -> assertEquals("TEXT", parsedTypes.get("employer_alias").legacyTypeName()),
        () ->
            assertEquals(
                new OpenSearchAliasType("employer", OpenSearchTextType.of(MappingType.Text)),
                parsedTypes.get("employer_alias")),
        () -> assertEquals("NESTED", mapping.get("projects").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Nested), parsedTypes.get("projects")),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Boolean), parsedTypes.get("projects.active")),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Date), parsedTypes.get("projects.release")),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Nested), parsedTypes.get("projects.members")),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Text), parsedTypes.get("projects.members.name")),
        () -> assertEquals("OBJECT", mapping.get("manager").legacyTypeName()),
        () -> assertEquals(OpenSearchTextType.of(MappingType.Object), parsedTypes.get("manager")),
        () ->
            assertEquals(OpenSearchTextType.of(MappingType.Text), parsedTypes.get("manager.name")),
        // `manager.name` is a `text` with `fields`
        () ->
            assertTrue(
                ((OpenSearchTextType) parsedTypes.get("manager.name")).getFields().size() > 0),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Keyword), parsedTypes.get("manager.address")),
        () ->
            assertEquals(
                OpenSearchTextType.of(MappingType.Long), parsedTypes.get("manager.salary")));
  }

  @Test
  void get_index_mappings_with_empty_mapping() {
    String indexName = "test";
    mockNodeClientIndicesMappings(indexName, "");
    Map<String, IndexMapping> indexMappings = client.getIndexMappings(indexName);
    assertEquals(1, indexMappings.size());

    IndexMapping indexMapping = indexMappings.values().iterator().next();
    assertEquals(0, indexMapping.size());
  }

  @Test
  void get_index_mappings_with_IOException() {
    String indexName = "test";
    when(nodeClient.admin().indices()).thenThrow(RuntimeException.class);

    assertThrows(IllegalStateException.class, () -> client.getIndexMappings(indexName));
  }

  @Test
  void get_index_mappings_with_index_patterns() {
    mockNodeClientIndicesMappings("", null);
    ErrorReport report = assertThrows(ErrorReport.class, () -> client.getIndexMappings("test*"));
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("test*")),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void get_index_mappings_with_question_wildcard_returns_index_not_found_error() {
    mockNodeClientIndicesMappings("", null);
    ErrorReport report = assertThrows(ErrorReport.class, () -> client.getIndexMappings("test-?"));
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("test-?")),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  // emptyMappingException is tested directly to avoid Mockito varargs-matching limitations
  // that prevent the deep-stub from matching multi-argument prepareGetMappings calls.
  @Test
  void empty_mapping_exception_star_wildcard_produces_compatible_mapping_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("ocsf-1.1.0*");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("ocsf-1.1.0*")),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_question_wildcard_produces_compatible_mapping_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("test-?");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_date_math_produces_compatible_mapping_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("<logs-{now/d}>");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_exclusion_produces_compatible_mapping_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("-logs-old");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_all_alias_produces_compatible_mapping_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("_all");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_null_element_is_ignored_when_checking_for_pattern() {
    ErrorReport report = OpenSearchClient.emptyMappingException((String) null);
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertFalse(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_multi_arg_literals_produces_index_not_found_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("index-a", "index-b");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("index-a")),
        () -> assertTrue(report.getDetails().contains("index-b")));
  }

  @Test
  void empty_mapping_exception_non_pattern_produces_no_index_found_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException("exact-index");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("exact-index")),
        () -> assertFalse(report.getDetails().contains("compatible mapping")));
  }

  @Test
  void empty_mapping_exception_null_array_does_not_throw() {
    ErrorReport report = OpenSearchClient.emptyMappingException((String[]) null);
    assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode());
  }

  @Test
  void empty_mapping_exception_comma_separated_single_string_produces_no_index_found_message() {
    // A comma inside a single string element is not a wildcard pattern — report plain not-found
    ErrorReport report = OpenSearchClient.emptyMappingException("index1,index2");
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertFalse(report.getDetails().contains("compatible mapping")),
        () -> assertTrue(report.getDetails().contains("index1,index2")));
  }

  @Test
  void empty_mapping_exception_empty_array_produces_no_index_expression_message() {
    ErrorReport report = OpenSearchClient.emptyMappingException(new String[0]);
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("No index expression was provided")));
  }

  @Test
  void get_index_mappings_with_non_pattern_single_name_returns_index_not_found_error() {
    mockNodeClientIndicesMappings("", null);
    ErrorReport report =
        assertThrows(ErrorReport.class, () -> client.getIndexMappings("exact-index"));
    assertAll(
        () -> assertEquals(ErrorCode.INDEX_NOT_FOUND, report.getCode()),
        () -> assertTrue(report.getDetails().contains("exact-index")));
  }

  @Test
  void get_index_mappings_with_non_exist_index() {
    when(nodeClient.admin().indices().prepareGetMappings(any()).setLocal(anyBoolean()).get())
        .thenThrow(IndexNotFoundException.class);

    assertThrows(ErrorReport.class, () -> client.getIndexMappings("non_exist_index"));
  }

  @Test
  void get_index_max_result_windows() throws IOException {
    URL url = Resources.getResource(TEST_MAPPING_SETTINGS_FILE);
    String indexMetadata = Resources.toString(url, Charsets.UTF_8);
    String indexName = "accounts";
    mockNodeClientSettings(indexName, indexMetadata);

    Map<String, Integer> indexMaxResultWindows = client.getIndexMaxResultWindows(indexName);
    assertEquals(1, indexMaxResultWindows.size());

    Integer indexMaxResultWindow = indexMaxResultWindows.values().iterator().next();
    assertEquals(100, indexMaxResultWindow);
  }

  @Test
  void get_index_max_result_windows_with_default_settings() throws IOException {
    URL url = Resources.getResource(TEST_MAPPING_FILE);
    String indexMetadata = Resources.toString(url, Charsets.UTF_8);
    String indexName = "accounts";
    mockNodeClientSettings(indexName, indexMetadata);

    Map<String, Integer> indexMaxResultWindows = client.getIndexMaxResultWindows(indexName);
    assertEquals(1, indexMaxResultWindows.size());

    Integer indexMaxResultWindow = indexMaxResultWindows.values().iterator().next();
    assertEquals(10000, indexMaxResultWindow);
  }

  @Test
  void get_index_max_result_windows_with_IOException() {
    String indexName = "test";
    when(nodeClient.admin().indices()).thenThrow(RuntimeException.class);

    assertThrows(IllegalStateException.class, () -> client.getIndexMaxResultWindows(indexName));
  }

  /** Jacoco enforce this constant lambda be tested. */
  @Test
  void test_all_fields_predicate() {
    assertTrue(OpenSearchNodeClient.ALL_FIELDS.apply("any_index").test("any_field"));
  }

  @Test
  void search() {
    // Mock first scroll request
    SearchResponse searchResponse = mock(SearchResponse.class);
    when(nodeClient.search(any()).actionGet()).thenReturn(searchResponse);
    when(searchResponse.getScrollId()).thenReturn("scroll123");
    when(searchResponse.getHits())
        .thenReturn(
            new SearchHits(
                new SearchHit[] {searchHit}, new TotalHits(1L, TotalHits.Relation.EQUAL_TO), 1.0F));
    when(searchHit.getSourceAsString()).thenReturn("{\"id\", 1}");
    when(factory.construct(any(), anyBoolean())).thenReturn(exprTupleValue);

    // Mock second scroll request followed
    SearchResponse scrollResponse = mock(SearchResponse.class);
    when(nodeClient.searchScroll(any()).actionGet()).thenReturn(scrollResponse);
    when(scrollResponse.getHits()).thenReturn(SearchHits.empty());

    // Verify response for first scroll request
    OpenSearchScrollRequest request =
        new OpenSearchScrollRequest(
            new OpenSearchRequest.IndexName("test"),
            TimeValue.timeValueMinutes(1),
            new SearchSourceBuilder(),
            factory,
            List.of("id"));
    OpenSearchResponse response1 = client.search(request);
    assertFalse(response1.isEmpty());

    Iterator<ExprValue> hits = response1.iterator();
    assertTrue(hits.hasNext());
    assertEquals(exprTupleValue.tupleValue().get("id"), hits.next().tupleValue().get("id"));
    assertFalse(hits.hasNext());

    // Verify response for second scroll request
    request.setScrollId("scroll123");
    OpenSearchResponse response2 = client.search(request);
    assertTrue(response2.isEmpty());
  }

  @Test
  void search_reportsProgressOfTrackedRequest() {
    SearchResponse searchResponse = mock(SearchResponse.class);
    when(searchResponse.getHits()).thenReturn(SearchHits.empty());
    SearchRequest tracked = new SearchRequest("test");
    when(nodeClient.search(tracked).actionGet()).thenReturn(searchResponse);
    SourceProgress progress = mock(SourceProgress.class);
    SourceProgress.Tracked handle = mock(SourceProgress.Tracked.class);
    when(handle.request()).thenReturn(tracked);
    when(progress.track(any())).thenReturn(handle);

    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.of(
            new OpenSearchRequest.IndexName("test"), new SearchSourceBuilder(), factory, List.of());
    client.search(request, progress);

    verify(progress).track(any());
    verify(handle).onResponse(searchResponse);
  }

  @Test
  void search_ignoresProgressTrackingFailures() {
    SearchResponse searchResponse = mock(SearchResponse.class);
    when(searchResponse.getHits()).thenReturn(SearchHits.empty());
    when(nodeClient.search(any()).actionGet()).thenReturn(searchResponse);
    SourceProgress progress = mock(SourceProgress.class);
    when(progress.track(any())).thenThrow(new IllegalStateException("progress bug"));

    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.of(
            new OpenSearchRequest.IndexName("test"), new SearchSourceBuilder(), factory, List.of());
    assertNotNull(client.search(request, progress));
  }

  @Test
  void schedule() {
    AtomicBoolean isRun = new AtomicBoolean(false);
    client.schedule(
        () -> {
          isRun.set(true);
        });
    assertTrue(isRun.get());
  }

  @Test
  @SneakyThrows
  void cleanup() {
    ClearScrollRequestBuilder requestBuilder = mock(ClearScrollRequestBuilder.class);
    when(nodeClient.prepareClearScroll()).thenReturn(requestBuilder);
    when(requestBuilder.addScrollId(any())).thenReturn(requestBuilder);
    when(requestBuilder.get()).thenReturn(null);

    OpenSearchScrollRequest request =
        new OpenSearchScrollRequest(
            new OpenSearchRequest.IndexName("test"),
            TimeValue.timeValueMinutes(1),
            new SearchSourceBuilder(),
            factory,
            List.of());
    request.setScrollId("scroll123");
    // Enforce cleaning by setting a private field.
    FieldUtils.writeField(request, "needClean", true, true);
    client.cleanup(request);
    assertFalse(request.isScroll());

    InOrder inOrder = Mockito.inOrder(nodeClient, requestBuilder);
    inOrder.verify(nodeClient).prepareClearScroll();
    inOrder.verify(requestBuilder).addScrollId("scroll123");
    inOrder.verify(requestBuilder).get();
  }

  @Test
  void cleanup_without_scrollId() {
    OpenSearchScrollRequest request =
        new OpenSearchScrollRequest(
            new OpenSearchRequest.IndexName("test"),
            TimeValue.timeValueMinutes(1),
            new SearchSourceBuilder(),
            factory,
            List.of());
    client.cleanup(request);
    verify(nodeClient, never()).prepareClearScroll();
  }

  @Test
  void cleanup_with_nothing_to_free_uses_no_other_thread() {
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.of(
            new OpenSearchRequest.IndexName("test"), new SearchSourceBuilder(), factory, List.of());
    client.cleanup(request);
    client.forceCleanup(request);
    verify(nodeClient.threadPool(), never()).generic();
  }

  @Test
  @SneakyThrows
  void cleanup_rethrows_exception() {
    when(nodeClient.prepareClearScroll()).thenThrow(new RuntimeException());

    OpenSearchScrollRequest request =
        new OpenSearchScrollRequest(
            new OpenSearchRequest.IndexName("test"),
            TimeValue.timeValueMinutes(1),
            new SearchSourceBuilder(),
            factory,
            List.of());
    request.setScrollId("scroll123");
    // Enforce cleaning by setting a private field.
    FieldUtils.writeField(request, "needClean", true, true);
    assertThrows(IllegalStateException.class, () -> client.cleanup(request));
  }

  @Test
  @SneakyThrows
  void cleanup_pit_request() {
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");
    // Enforce cleaning by setting a private field.
    FieldUtils.writeField(request, "needClean", true, true);
    client.cleanup(request);
    verify(nodeClient).execute(any(), any());
  }

  @Test
  @SneakyThrows
  void cleanup_pit_request_throw_exception() {
    DeletePitRequest deletePitRequest = new DeletePitRequest("samplePitId");
    ActionFuture<DeletePitResponse> actionFuture = mock(ActionFuture.class);
    when(actionFuture.get()).thenThrow(new ExecutionException("Execution failed", new Throwable()));
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenReturn(actionFuture);
    assertThrows(RuntimeException.class, () -> client.deletePit(deletePitRequest));
  }

  @Test
  @SneakyThrows
  void create_pit() {
    CreatePitRequest createPitRequest =
        new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY);
    CreatePitResponse createPitResponse = mock(CreatePitResponse.class);
    when(createPitResponse.getId()).thenReturn("samplePitId");
    whenPitCreation(listener -> listener.onResponse(createPitResponse));

    String pitId = client.createPit(createPitRequest);
    assertEquals("samplePitId", pitId);

    verify(nodeClient).execute(eq(CreatePitAction.INSTANCE), eq(createPitRequest), any());
  }

  @Test
  @SneakyThrows
  void create_pit_over_some_shards_records_a_warning() {
    CreatePitResponse createPitResponse = mock(CreatePitResponse.class);
    when(createPitResponse.getTotalShards()).thenReturn(2);
    when(createPitResponse.getSuccessfulShards()).thenReturn(1);
    whenPitCreation(listener -> listener.onResponse(createPitResponse));

    CalcitePlanContext.drainWarnings();
    client.createPit(
        new CreatePitRequest(TimeValue.timeValueMinutes(5), true, Strings.EMPTY_ARRAY));

    List<Warning> warnings = CalcitePlanContext.drainWarnings();
    assertEquals(1, warnings.size());
    assertEquals(
        "Results are partial: 1 of 2 shards did not return data.", warnings.get(0).getMessage());
  }

  @Test
  @SneakyThrows
  void create_pit_request_throw_exception() {
    CreatePitRequest createPitRequest =
        new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY);
    whenPitCreation(listener -> listener.onFailure(new IllegalStateException("Execution failed")));
    RuntimeException e =
        assertThrows(RuntimeException.class, () -> client.createPit(createPitRequest));
    assertEquals("Error occurred while creating PIT for internal plugin operation", e.getMessage());
  }

  @Test
  @SneakyThrows
  void create_pit_is_a_child_of_the_query_task_and_delete_pit_is_not() {
    CancellableTask task = mock(CancellableTask.class);
    when(task.getId()).thenReturn(7L);
    when(nodeClient.getLocalNodeId()).thenReturn("node-1");
    // Read as each request is sent, which is when OpenSearch registers it under its parent.
    AtomicReference<TaskId> createParent = new AtomicReference<>();
    AtomicReference<TaskId> deleteParent = new AtomicReference<>();
    doAnswer(
            invocation -> {
              createParent.set(invocation.<CreatePitRequest>getArgument(1).getParentTask());
              invocation
                  .<ActionListener<CreatePitResponse>>getArgument(2)
                  .onResponse(mock(CreatePitResponse.class));
              return null;
            })
        .when(nodeClient)
        .execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class), any());
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              deleteParent.set(invocation.<DeletePitRequest>getArgument(1).getParentTask());
              return mock(ActionFuture.class);
            });

    OpenSearchQueryManager.setCancellableTask(task);
    try {
      client.createPit(
          new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY));
      client.deletePit(new DeletePitRequest("samplePitId"));
    } finally {
      OpenSearchQueryManager.clearCancellableTask();
    }

    assertEquals(new TaskId("node-1", 7L), createParent.get());
    // OpenSearch refuses new children of a cancelled task, so a child delete would leak the PIT.
    assertFalse(deleteParent.get().isSet());
  }

  @Test
  void a_cancelled_query_sends_no_pit_creation_and_no_search() {
    CancellableTask task = mock(CancellableTask.class);
    when(task.isCancelled()).thenReturn(true);
    OpenSearchRequest request = mock(OpenSearchRequest.class);
    when(request.search(any(), any()))
        .thenAnswer(
            invocation -> {
              invocation
                  .<Function<SearchRequest, SearchResponse>>getArgument(0)
                  .apply(new SearchRequest());
              return null;
            });
    OpenSearchRequest scroll = mock(OpenSearchRequest.class);
    when(scroll.search(any(), any()))
        .thenAnswer(
            invocation -> {
              invocation
                  .<Function<SearchScrollRequest, SearchResponse>>getArgument(1)
                  .apply(new SearchScrollRequest("scroll123"));
              return null;
            });

    OpenSearchQueryManager.setCancellableTask(task);
    try {
      assertThrows(
          TaskCancelledException.class,
          () ->
              client.createPit(
                  new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
      assertThrows(TaskCancelledException.class, () -> client.search(request));
      assertThrows(TaskCancelledException.class, () -> client.search(scroll));
    } finally {
      OpenSearchQueryManager.clearCancellableTask();
    }
    verify(nodeClient, never()).execute(eq(CreatePitAction.INSTANCE), any(), any());
    verify(nodeClient, never()).search(any());
    verify(nodeClient, never()).searchScroll(any());
  }

  @Test
  void an_interrupted_wait_for_a_pit_keeps_the_interrupt_and_deletes_the_pit_when_it_arrives() {
    AtomicReference<ActionListener<CreatePitResponse>> creation = new AtomicReference<>();
    CreatePitResponse created = mock(CreatePitResponse.class);
    when(created.getId()).thenReturn("latePitId");
    // The creation does not answer before a cancel interrupts the waiting thread.
    doAnswer(
            invocation -> {
              creation.set(invocation.getArgument(2));
              Thread.currentThread().interrupt();
              return null;
            })
        .when(nodeClient)
        .execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class), any());

    RuntimeException e;
    boolean interrupted;
    try {
      e =
          assertThrows(
              RuntimeException.class,
              () ->
                  client.createPit(
                      new CreatePitRequest(
                          TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
    } finally {
      interrupted = Thread.interrupted();
    }
    assertTrue(interrupted, "the interrupt is kept for the query's thread");
    assertEquals("Error occurred while creating PIT for internal plugin operation", e.getMessage());
    assertInstanceOf(InterruptedException.class, e.getCause());
    verify(nodeClient, never()).execute(eq(DeletePitAction.INSTANCE), any(), any());

    creation.get().onResponse(created);

    ArgumentCaptor<DeletePitRequest> deleted = ArgumentCaptor.forClass(DeletePitRequest.class);
    verify(nodeClient).execute(eq(DeletePitAction.INSTANCE), deleted.capture(), any());
    assertEquals(List.of("latePitId"), deleted.getValue().getPitIds());
  }

  @Test
  void a_failed_pit_creation_after_an_interrupted_wait_deletes_nothing() {
    AtomicReference<ActionListener<CreatePitResponse>> creation = new AtomicReference<>();
    doAnswer(
            invocation -> {
              creation.set(invocation.getArgument(2));
              Thread.currentThread().interrupt();
              return null;
            })
        .when(nodeClient)
        .execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class), any());
    try {
      assertThrows(
          RuntimeException.class,
          () ->
              client.createPit(
                  new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
    } finally {
      Thread.interrupted();
    }

    creation.get().onFailure(new IllegalStateException("no PIT"));

    verify(nodeClient, never()).execute(eq(DeletePitAction.INSTANCE), any(), any());
  }

  /** OpenSearch fails a delete sent from an interrupted thread, so another thread sends it. */
  @Test
  @SneakyThrows
  void force_cleanup_on_an_interrupted_thread_deletes_the_pit_from_another_thread() {
    AtomicReference<Thread> deleteThread = new AtomicReference<>();
    AtomicBoolean interruptedInDelete = new AtomicBoolean(true);
    ActionFuture<DeletePitResponse> deleted = mock(ActionFuture.class);
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              deleteThread.set(Thread.currentThread());
              interruptedInDelete.set(Thread.currentThread().isInterrupted());
              return deleted;
            });
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");
    ExecutorService pool = Executors.newSingleThreadExecutor();
    when(nodeClient.threadPool().generic()).thenReturn(pool);

    boolean interrupted;
    Thread.currentThread().interrupt();
    try {
      client.forceCleanup(request);
    } finally {
      interrupted = Thread.interrupted();
      pool.shutdown();
    }
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    assertNotSame(Thread.currentThread(), deleteThread.get());
    assertFalse(interruptedInDelete.get());
    assertTrue(interrupted, "the interrupt is kept for the query's thread");
  }

  @Test
  @SneakyThrows
  void cleanup_of_a_query_that_is_not_interrupted_stays_on_its_thread() {
    AtomicReference<Thread> deleteThread = new AtomicReference<>();
    ActionFuture<DeletePitResponse> deleted = mock(ActionFuture.class);
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              deleteThread.set(Thread.currentThread());
              return deleted;
            });
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");

    client.forceCleanup(request);

    assertSame(Thread.currentThread(), deleteThread.get());
    verify(deleted).get();
    verify(nodeClient.threadPool(), never()).generic();
  }

  @Test
  @SneakyThrows
  void a_pit_delete_the_interrupt_stopped_is_sent_again() {
    // The timeout interrupts the query while it deletes, which fails the delete before it is sent.
    ActionFuture<DeletePitResponse> stopped = mock(ActionFuture.class);
    when(stopped.get()).thenThrow(new InterruptedException());
    ActionFuture<DeletePitResponse> deleted = mock(ActionFuture.class);
    List<Thread> deleteThreads = new CopyOnWriteArrayList<>();
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              deleteThreads.add(Thread.currentThread());
              return deleteThreads.size() == 1 ? stopped : deleted;
            });
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");
    ExecutorService pool = Executors.newSingleThreadExecutor();
    when(nodeClient.threadPool().generic()).thenReturn(pool);

    boolean interrupted;
    try {
      client.forceCleanup(request);
    } finally {
      interrupted = Thread.interrupted();
      pool.shutdown();
    }
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    assertEquals(2, deleteThreads.size());
    assertNotSame(Thread.currentThread(), deleteThreads.get(1));
    assertTrue(interrupted, "the interrupt is kept for the query's thread");
  }

  @Test
  @SneakyThrows
  void cleanup_on_an_interrupted_thread_deletes_the_pit_from_another_thread() {
    AtomicReference<Thread> deleteThread = new AtomicReference<>();
    ActionFuture<DeletePitResponse> deleted = mock(ActionFuture.class);
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              deleteThread.set(Thread.currentThread());
              return deleted;
            });
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");
    FieldUtils.writeField(request, "needClean", true, true);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    when(nodeClient.threadPool().generic()).thenReturn(pool);

    Thread.currentThread().interrupt();
    try {
      client.cleanup(request);
    } finally {
      Thread.interrupted();
      pool.shutdown();
    }
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    assertNotNull(deleteThread.get());
    assertNotSame(Thread.currentThread(), deleteThread.get());
  }

  @Test
  @SneakyThrows
  void cleanup_on_an_interrupted_thread_clears_the_scroll_from_another_thread() {
    AtomicReference<Thread> clearThread = new AtomicReference<>();
    ClearScrollRequestBuilder requestBuilder = mock(ClearScrollRequestBuilder.class);
    when(nodeClient.prepareClearScroll()).thenReturn(requestBuilder);
    when(requestBuilder.addScrollId(any())).thenReturn(requestBuilder);
    when(requestBuilder.get())
        .thenAnswer(
            invocation -> {
              clearThread.set(Thread.currentThread());
              return null;
            });
    OpenSearchScrollRequest request =
        new OpenSearchScrollRequest(
            new OpenSearchRequest.IndexName("test"),
            TimeValue.timeValueMinutes(1),
            new SearchSourceBuilder(),
            factory,
            List.of());
    request.setScrollId("scroll123");
    FieldUtils.writeField(request, "needClean", true, true);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    when(nodeClient.threadPool().generic()).thenReturn(pool);

    boolean interrupted;
    Thread.currentThread().interrupt();
    try {
      client.cleanup(request);
    } finally {
      interrupted = Thread.interrupted();
      pool.shutdown();
    }
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    verify(requestBuilder).addScrollId("scroll123");
    assertNotSame(Thread.currentThread(), clearThread.get());
    assertTrue(interrupted);
  }

  @Test
  @SneakyThrows
  void an_interrupted_query_does_not_wait_for_its_pit_delete() {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch deleted = new CountDownLatch(1);
    when(nodeClient.execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class)))
        .thenAnswer(
            invocation -> {
              release.await(10, TimeUnit.SECONDS);
              deleted.countDown();
              throw new IllegalStateException("the delete failed, which is only logged");
            });
    OpenSearchQueryRequest request =
        OpenSearchQueryRequest.pitOf(
            new OpenSearchRequest.IndexName("test"),
            new SearchSourceBuilder(),
            factory,
            List.of(),
            TimeValue.timeValueMinutes(1L),
            "samplePitId");
    ExecutorService pool = Executors.newSingleThreadExecutor();
    when(nodeClient.threadPool().generic()).thenReturn(pool);

    Thread.currentThread().interrupt();
    boolean interrupted;
    try {
      client.forceCleanup(request);
      assertEquals(1, deleted.getCount(), "returned while the delete is still running");
    } finally {
      interrupted = Thread.interrupted();
      release.countDown();
      pool.shutdown();
    }
    assertTrue(interrupted);
    assertTrue(deleted.await(5, TimeUnit.SECONDS), "the delete still runs to its end");
  }

  @Test
  void a_pit_that_arrives_after_the_query_was_cancelled_is_deleted() {
    TestTask task = new TestTask();
    when(nodeClient.getLocalNodeId()).thenReturn("node-1");
    CreatePitResponse created = mock(CreatePitResponse.class);
    when(created.getId()).thenReturn("earlyPitId");
    // The PIT is created, then the task cancelled, before the query starts to wait.
    doAnswer(
            invocation -> {
              invocation.<ActionListener<CreatePitResponse>>getArgument(2).onResponse(created);
              task.cancel("by user request");
              return null;
            })
        .when(nodeClient)
        .execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class), any());

    OpenSearchQueryManager.setCancellableTask(task);
    try {
      assertThrows(
          TaskCancelledException.class,
          () ->
              client.createPit(
                  new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
    } finally {
      OpenSearchQueryManager.clearCancellableTask();
    }

    ArgumentCaptor<DeletePitRequest> deleted = ArgumentCaptor.forClass(DeletePitRequest.class);
    verify(nodeClient).execute(eq(DeletePitAction.INSTANCE), deleted.capture(), any());
    assertEquals(List.of("earlyPitId"), deleted.getValue().getPitIds());
  }

  @Test
  void a_pit_refused_for_a_cancelled_query_fails_as_cancelled() {
    whenPitCreation(
        listener -> listener.onFailure(new TaskCancelledException("The task is cancelled.")));

    assertThrows(
        TaskCancelledException.class,
        () ->
            client.createPit(
                new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
  }

  @Test
  void a_late_pit_is_deleted_with_the_context_of_its_query() {
    ThreadContext context = new ThreadContext(Settings.EMPTY);
    when(nodeClient.threadPool().getThreadContext()).thenReturn(context);
    AtomicReference<ActionListener<CreatePitResponse>> pending = new AtomicReference<>();
    whenPitCreation(pending::set);
    AtomicReference<String> userAtDelete = new AtomicReference<>();
    doAnswer(
            invocation -> {
              userAtDelete.set(context.getHeader("user"));
              return null;
            })
        .when(nodeClient)
        .execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class), any());

    try (ThreadContext.StoredContext ignored = context.stashContext()) {
      context.putHeader("user", "alice");
      Thread.currentThread().interrupt();
      assertThrows(
          RuntimeException.class,
          () ->
              client.createPit(
                  new CreatePitRequest(TimeValue.timeValueMinutes(5), false, Strings.EMPTY_ARRAY)));
    } finally {
      Thread.interrupted();
    }
    CreatePitResponse created = mock(CreatePitResponse.class);
    when(created.getId()).thenReturn("latePitId");
    pending.get().onResponse(created); // on a thread that no longer has the user

    assertEquals("alice", userAtDelete.get());
  }

  private void whenPitCreation(Consumer<ActionListener<CreatePitResponse>> answer) {
    doAnswer(
            invocation -> {
              answer.accept(invocation.getArgument(2));
              return null;
            })
        .when(nodeClient)
        .execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class), any());
  }

  /** A real cancellable task, so cancelling it runs its callbacks. */
  private static final class TestTask extends CancellableTask {
    TestTask() {
      super(1L, "transport", "test", "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    @Override
    public boolean shouldCancelChildrenOnCancellation() {
      return true;
    }
  }

  @Test
  void get_indices() {
    AliasMetadata aliasMetadata = mock(AliasMetadata.class);
    final var openMap = Map.of("index", List.of(aliasMetadata));
    when(aliasMetadata.alias()).thenReturn("index_alias");
    when(nodeClient.admin().indices().prepareGetIndex().setLocal(true).get())
        .thenReturn(indexResponse);
    when(indexResponse.getIndices()).thenReturn(new String[] {"index"});
    when(indexResponse.aliases()).thenReturn(openMap);

    final List<String> indices = client.indices();
    assertEquals(2, indices.size());
  }

  @Test
  void meta() {
    Settings settings = mock(Settings.class);
    when(nodeClient.settings()).thenReturn(settings);
    when(settings.get(anyString(), anyString())).thenReturn("cluster-name");

    final Map<String, String> meta = client.meta();
    assertEquals("cluster-name", meta.get(META_CLUSTER_NAME));
  }

  @Test
  void ml() {
    assertNotNull(client.getNodeClient());
  }

  @Test
  void get_index_mappings_error_message_includes_single_index() {
    String underlyingError = "Connection timeout";
    when(nodeClient.admin().indices()).thenThrow(new RuntimeException(underlyingError));

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> client.getIndexMappings("test_index"));

    assertAll(
        () -> assertTrue(exception.getMessage().contains("test_index")),
        () -> assertTrue(exception.getMessage().contains(underlyingError)));
  }

  @Test
  void get_index_mappings_error_message_includes_multiple_indices() {
    String underlyingError = "Access denied";
    when(nodeClient.admin().indices()).thenThrow(new RuntimeException(underlyingError));

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () -> client.getIndexMappings("index1", "index2", "index3"));

    assertAll(
        () -> assertTrue(exception.getMessage().contains("index1")),
        () -> assertTrue(exception.getMessage().contains("index2")),
        () -> assertTrue(exception.getMessage().contains("index3")),
        () -> assertTrue(exception.getMessage().contains(underlyingError)));
  }

  @Test
  void get_index_max_result_windows_error_message_includes_single_index() {
    String underlyingError = "Network error";
    when(nodeClient.admin().indices()).thenThrow(new RuntimeException(underlyingError));

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> client.getIndexMaxResultWindows("test_index"));

    assertAll(
        () -> assertTrue(exception.getMessage().contains("test_index")),
        () -> assertTrue(exception.getMessage().contains(underlyingError)));
  }

  @Test
  void get_index_max_result_windows_error_message_includes_multiple_indices() {
    String underlyingError = "Permission denied";
    when(nodeClient.admin().indices()).thenThrow(new RuntimeException(underlyingError));

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () -> client.getIndexMaxResultWindows("logs-2024", "metrics-2024"));

    assertAll(
        () -> assertTrue(exception.getMessage().contains("logs-2024")),
        () -> assertTrue(exception.getMessage().contains("metrics-2024")),
        () -> assertTrue(exception.getMessage().contains(underlyingError)));
  }

  /** Names without a cluster prefix take the local path and never need the remote service. */
  @Test
  void get_index_mappings_of_local_names_does_not_resolve_remote_clusters() {
    // The provider is never filled here: asking it would throw.
    mockNodeClientIndicesMappings("logs", "");

    assertEquals(Set.of("logs"), client.getIndexMappings("logs").keySet());
  }

  @Test
  void get_index_mappings_merges_local_and_remote_indices() {
    givenRemoteClusters(Map.of("", new String[] {"logs"}, "cape", new String[] {"logs-*"}));
    mockNodeClientIndicesMappings("logs", "");
    givenRemoteIndex("cape", "logs-1", 50000);

    assertEquals(
        Set.of("logs", "cape:logs-1"), client.getIndexMappings("logs", "cape:logs-*").keySet());
  }

  @Test
  void get_index_max_result_windows_merges_local_and_remote_indices() throws IOException {
    givenRemoteClusters(Map.of("", new String[] {"accounts"}, "cape", new String[] {"logs-*"}));
    mockNodeClientSettings(
        "accounts",
        Resources.toString(Resources.getResource(TEST_MAPPING_SETTINGS_FILE), Charsets.UTF_8));
    givenRemoteIndex("cape", "logs-1", 50000);

    assertEquals(
        Map.of("accounts", 100, "cape:logs-1", 50000),
        client.getIndexMaxResultWindows("accounts", "cape:logs-*"));
  }

  @Test
  void get_index_max_inner_result_windows_merges_local_and_remote_indices() throws IOException {
    givenRemoteClusters(Map.of("", new String[] {"accounts"}, "cape", new String[] {"logs-*"}));
    mockNodeClientSettings(
        "accounts",
        Resources.toString(Resources.getResource(TEST_MAPPING_SETTINGS_FILE), Charsets.UTF_8));
    givenRemoteIndex(
        "cape",
        "logs-1",
        Settings.builder()
            .put("index.max_result_window", 50000)
            .put("index.max_inner_result_window", 500)
            .build());

    assertEquals(
        Map.of("accounts", 100, "cape:logs-1", 500),
        client.getIndexMaxInnerResultWindows("accounts", "cape:logs-*"));
  }

  @Test
  void get_index_max_inner_result_windows_of_local_index() throws IOException {
    mockNodeClientSettings(
        "accounts",
        Resources.toString(Resources.getResource(TEST_MAPPING_SETTINGS_FILE), Charsets.UTF_8));

    assertEquals(Map.of("accounts", 100), client.getIndexMaxInnerResultWindows("accounts"));
  }

  /** Skipped remotes add nothing when local indices are named too, as in a search. */
  @Test
  void get_index_mappings_answers_from_local_indices_when_every_remote_is_skipped() {
    RemoteClusterService remotes =
        givenRemoteClusters(Map.of("", new String[] {"logs"}, "dead", new String[] {"logs-*"}));
    mockNodeClientIndicesMappings("logs", "");
    Client remote = mock(Client.class, RETURNS_DEEP_STUBS);
    when(nodeClient.getRemoteClusterClient("dead")).thenReturn(remote);
    when(remote
            .admin()
            .indices()
            .prepareGetMappings(any(String[].class))
            .setLocal(true)
            .get(any(TimeValue.class)))
        .thenThrow(new IllegalStateException("Unable to open any proxy connections"));
    when(remotes.isSkipUnavailable("dead")).thenReturn(true);

    assertEquals(Set.of("logs"), client.getIndexMappings("logs", "dead:logs-*").keySet());
  }

  /** A name repeated in the expression is read as usual, as on the local-only path. */
  @Test
  void get_index_mappings_accepts_a_repeated_local_name_with_remote_names() {
    givenRemoteClusters(Map.of("", new String[] {"logs", "logs"}, "cape", new String[] {"logs-*"}));
    MappingMetadata logs = mock(MappingMetadata.class);
    when(logs.getSourceAsMap()).thenReturn(Map.of());
    // Matches any number of names, so the repeated "logs" reaches GetMappings as given.
    when(nodeClient
            .admin()
            .indices()
            .prepareGetMappings(any(String[].class))
            .setLocal(anyBoolean())
            .get()
            .mappings())
        .thenReturn(Map.of("logs", logs));
    givenRemoteIndex("cape", "logs-1", 10000);

    assertEquals(
        Set.of("logs", "cape:logs-1"),
        client.getIndexMappings("logs", "logs", "cape:logs-*").keySet());
  }

  /** With no local indices, every remote skipped leaves no fields to query: an error. */
  @Test
  void get_index_mappings_fails_when_every_remote_is_skipped_and_no_local_index_is_named() {
    RemoteClusterService remotes = givenRemoteClusters(Map.of("dead", new String[] {"logs-*"}));
    Client remote = mock(Client.class, RETURNS_DEEP_STUBS);
    when(nodeClient.getRemoteClusterClient("dead")).thenReturn(remote);
    when(remote
            .admin()
            .indices()
            .prepareGetMappings(any(String[].class))
            .setLocal(true)
            .get(any(TimeValue.class)))
        .thenThrow(new IllegalStateException("Unable to open any proxy connections"));
    when(remotes.isSkipUnavailable("dead")).thenReturn(true);

    ErrorReport report =
        assertThrows(ErrorReport.class, () -> client.getIndexMappings("dead:logs-*"));
    assertEquals(
        "Remote cluster [dead] is unavailable and was skipped (skip_unavailable is true)",
        report.getCause().getMessage());
  }

  /** A ':' whose prefix is not a registered cluster, as in date math, stays a local name. */
  @Test
  void get_index_mappings_keeps_an_unregistered_prefix_local() {
    String dateMath = "<logs-{now/d{yyyy.MM.dd|+12:00}}>";
    givenRemoteClusters(Map.of("", new String[] {dateMath}));
    mockNodeClientIndicesMappings("logs-2026.10.08", "");

    assertEquals(Set.of("logs-2026.10.08"), client.getIndexMappings(dateMath).keySet());
    verify(nodeClient, never()).getRemoteClusterClient(any());
  }

  @AfterEach
  void resetRemoteCache() {
    RemoteMappingsReader.clear();
  }

  private RemoteClusterService givenRemoteClusters(Map<String, String[]> indicesByCluster) {
    RemoteClusterService remotes = mock(RemoteClusterService.class);
    Map<String, OriginalIndices> groups = new java.util.LinkedHashMap<>();
    indicesByCluster.forEach(
        (alias, indices) ->
            groups.put(alias, new OriginalIndices(indices, SearchRequest.DEFAULT_INDICES_OPTIONS)));
    when(remotes.groupIndices(eq(SearchRequest.DEFAULT_INDICES_OPTIONS), any(), any()))
        .thenReturn(groups);
    remoteClusters.set(remotes);
    return remotes;
  }

  private void givenRemoteIndex(String alias, String index, int maxResultWindow) {
    givenRemoteIndex(
        alias, index, Settings.builder().put("index.max_result_window", maxResultWindow).build());
  }

  private void givenRemoteIndex(String alias, String index, Settings settings) {
    Client remote = mock(Client.class, RETURNS_DEEP_STUBS);
    when(nodeClient.getRemoteClusterClient(alias)).thenReturn(remote);
    when(remote
            .admin()
            .indices()
            .prepareGetMappings(any(String[].class))
            .setLocal(true)
            .get(any(TimeValue.class)))
        .thenReturn(
            new GetMappingsResponse(
                Map.of(
                    index,
                    new MappingMetadata(
                        "_doc", Map.of("properties", Map.of("f", Map.of("type", "keyword")))))));
    when(remote.admin().indices().getSettings(any()).actionGet(any(TimeValue.class)))
        .thenReturn(new GetSettingsResponse(Map.of(index, settings), Map.of()));
  }

  public void mockNodeClientIndicesMappings(String indexName, String mappings) {
    GetMappingsResponse mockResponse = mock(GetMappingsResponse.class);
    MappingMetadata emptyMapping = mock(MappingMetadata.class);
    when(nodeClient.admin().indices().prepareGetMappings(any()).setLocal(anyBoolean()).get())
        .thenReturn(mockResponse);
    try {
      Map<String, MappingMetadata> metadata;
      if (mappings == null) {
        metadata = Map.of();
      } else if (mappings.isEmpty()) {
        when(emptyMapping.getSourceAsMap()).thenReturn(Map.of());
        metadata = Map.of(indexName, emptyMapping);
      } else {
        metadata = Map.of(indexName, IndexMetadata.fromXContent(createParser(mappings)).mapping());
      }
      when(mockResponse.mappings()).thenReturn(metadata);
    } catch (IOException e) {
      throw new IllegalStateException("Failed to mock node client", e);
    }
  }

  private void mockNodeClientSettings(String indexName, String indexMetadata) throws IOException {
    GetSettingsResponse mockResponse = mock(GetSettingsResponse.class);
    when(nodeClient.admin().indices().prepareGetSettings(any()).setLocal(anyBoolean()).get())
        .thenReturn(mockResponse);
    Map<String, Settings> metadata =
        Map.of(indexName, IndexMetadata.fromXContent(createParser(indexMetadata)).getSettings());

    when(mockResponse.getIndexToSettings()).thenReturn(metadata);
  }

  private XContentParser createParser(String mappings) throws IOException {
    return XContentType.JSON
        .xContent()
        .createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, mappings);
  }
}
