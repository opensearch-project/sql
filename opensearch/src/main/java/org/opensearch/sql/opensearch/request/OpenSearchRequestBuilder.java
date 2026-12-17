/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toList;
import static org.opensearch.index.query.QueryBuilders.matchAllQuery;
import static org.opensearch.index.query.QueryBuilders.nestedQuery;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.lucene.search.join.ScoreMode;
import org.jetbrains.annotations.TestOnly;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.InnerHitBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.sql.ast.expression.Literal;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.common.utils.StringUtils;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.expression.ReferenceExpression;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.response.agg.CountAsTotalHitsParser;
import org.opensearch.sql.opensearch.response.agg.OpenSearchAggregationResponseParser;

/** OpenSearch search request builder. */
@Log4j2
@EqualsAndHashCode
@Getter
@ToString
public class OpenSearchRequestBuilder {

  /** Search request source builder. */
  private final SearchSourceBuilder sourceBuilder;

  /** Query size of the request -- how many rows will be returned. */
  private int requestedTotalSize = Integer.MAX_VALUE;

  /** Size of each page request to return. */
  private Integer pageSize = null;

  /** OpenSearchExprValueFactory. */
  @EqualsAndHashCode.Exclude @ToString.Exclude
  private final OpenSearchExprValueFactory exprValueFactory;

  @EqualsAndHashCode.Exclude @ToString.Exclude private final int maxResultWindow;

  private int startFrom = 0;

  @EqualsAndHashCode.Exclude @ToString.Exclude private final Settings settings;

  /** Memoized because build() runs once per scan on the calling thread. */
  @EqualsAndHashCode.Exclude @ToString.Exclude private IndexPruner.Result pruned;

  public static class PushDownUnSupportedException extends RuntimeException {
    public PushDownUnSupportedException(String message) {
      super(message);
    }

    public PushDownUnSupportedException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** Constructor. */
  public OpenSearchRequestBuilder(
      OpenSearchExprValueFactory exprValueFactory, int maxResultWindow, Settings settings) {
    this.settings = settings;
    this.maxResultWindow = maxResultWindow;
    this.sourceBuilder =
        new SearchSourceBuilder()
            .from(startFrom)
            .timeout(OpenSearchRequest.DEFAULT_QUERY_TIMEOUT)
            .trackScores(false);
    this.exprValueFactory = exprValueFactory;
  }

  /**
   * Build DSL request.
   *
   * @return query request with PIT or scroll request
   * @deprecated for testing only now.
   */
  @TestOnly
  @Deprecated
  public OpenSearchRequest build(
      OpenSearchRequest.IndexName indexName, TimeValue cursorKeepAlive, OpenSearchClient client) {
    return build(indexName, cursorKeepAlive, client, false);
  }

  public OpenSearchRequest build(
      OpenSearchRequest.IndexName indexName,
      TimeValue cursorKeepAlive,
      OpenSearchClient client,
      boolean isMappingEmpty) {
    /* Don't use PIT search:
     * 1. If the size of source is 0. It means this is an aggregation request and no need to use pit.
     * 2. If mapping is empty. It means no data in the index. PIT search relies on `_id` fields to do sort, thus it will fail if using PIT search in this case.
     */
    if (sourceBuilder.size() == 0 || isMappingEmpty) {
      return OpenSearchQueryRequest.of(indexName, sourceBuilder, exprValueFactory, List.of());
    }
    return buildRequestWithPit(indexName, cursorKeepAlive, client);
  }

  private OpenSearchRequest buildRequestWithPit(
      OpenSearchRequest.IndexName indexName, TimeValue cursorKeepAlive, OpenSearchClient client) {
    int size = requestedTotalSize;
    FetchSourceContext fetchSource = this.sourceBuilder.fetchSource();
    List<String> includes = fetchSource != null ? Arrays.asList(fetchSource.includes()) : List.of();

    if (pageSize == null) {
      if (startFrom + size > maxResultWindow) {
        sourceBuilder.size(maxResultWindow - startFrom);
        return pitRequest(indexName, cursorKeepAlive, client, includes);
      } else {
        sourceBuilder.from(startFrom);
        sourceBuilder.size(size);
        // Search with non-Pit request
        return OpenSearchQueryRequest.of(indexName, sourceBuilder, exprValueFactory, includes);
      }
    } else {
      if (startFrom != 0) {
        throw new UnsupportedOperationException("Non-zero offset is not supported with pagination");
      }
      sourceBuilder.size(pageSize);
      return pitRequest(indexName, cursorKeepAlive, client, includes);
    }
  }

  /**
   * A PIT search of the indices that can match, or no search at all when none can. Only PIT reads
   * are pruned here: PIT creation opens a context on every shard it names, while a plain search
   * skips the shards that cannot match on its own.
   */
  private OpenSearchRequest pitRequest(
      OpenSearchRequest.IndexName indexName,
      TimeValue cursorKeepAlive,
      OpenSearchClient client,
      List<String> includes) {
    IndexPruner.Result result = prune(indexName, client);
    if (result.matchesNothing()) {
      return new OpenSearchEmptyRequest(exprValueFactory);
    }
    String pitId = createPit(result.indexName(), cursorKeepAlive, client);
    return OpenSearchQueryRequest.pitOf(
        result.indexName(), sourceBuilder, exprValueFactory, includes, cursorKeepAlive, pitId);
  }

  private IndexPruner.Result prune(OpenSearchRequest.IndexName indexName, OpenSearchClient client) {
    if (!Boolean.TRUE.equals(settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED))) {
      return new IndexPruner.Result(indexName, false);
    }

    if (pruned == null) {
      // Only the node client can issue the pruning probes, so the REST client never prunes.
      pruned =
          client
              .getNodeClient()
              .map(
                  nodeClient -> new IndexPruner(nodeClient).prune(indexName, sourceBuilder.query()))
              .orElse(new IndexPruner.Result(indexName, false));
      log.info(
          "Index expression has {} names after pruning, matches nothing: {}",
          pruned.indexName().getIndexNames().length,
          pruned.matchesNothing());
      log.debug("Pruned index expression from {} to {}", indexName, pruned.indexName());
    }
    return pruned;
  }

  private String createPit(
      OpenSearchRequest.IndexName indexName, TimeValue cursorKeepAlive, OpenSearchClient client) {
    // Allow partial creation, as the search path allows partial results: a missing shard makes the
    // result partial, which the response reports, rather than failing the query outright.
    CreatePitRequest createPitRequest =
        new CreatePitRequest(cursorKeepAlive, true, indexName.getIndexNames());
    return client.createPit(createPitRequest);
  }

  boolean isBoolFilterQuery(QueryBuilder current) {
    return (current instanceof BoolQueryBuilder);
  }

  /**
   * Push down query to DSL request.
   *
   * @param query query request
   */
  public void pushDownFilter(QueryBuilder query) {
    QueryBuilder current = sourceBuilder.query();

    if (current == null) {
      sourceBuilder.query(query);
    } else {
      if (isBoolFilterQuery(current)) {
        ((BoolQueryBuilder) current).filter(query);
      } else {
        sourceBuilder.query(QueryBuilders.boolQuery().filter(current).filter(query));
      }
    }
  }

  /**
   * Push down query to DSL request specific for Calcite. It won't update the current query builder
   * due to Calcite's special planning mechanism.
   *
   * @param query query request
   */
  public void pushDownFilterForCalcite(QueryBuilder query) {
    QueryBuilder current = sourceBuilder.query();

    if (current == null) {
      sourceBuilder.query(query);
    } else {
      sourceBuilder.query(QueryBuilders.boolQuery().filter(current).filter(query));
    }
  }

  /**
   * Push down aggregation to DSL request.
   *
   * @param builderAndParser pair of aggregation query and aggregation parser.
   */
  public void pushDownAggregation(
      Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> builderAndParser) {
    builderAndParser.getLeft().forEach(sourceBuilder::aggregation);
    sourceBuilder.size(0);
    exprValueFactory.setParser(builderAndParser.getRight());
    // no need to sort docs for aggregation
    if (sourceBuilder.sorts() != null) {
      sourceBuilder.sorts().clear();
    }
    if (builderAndParser.getRight() instanceof CountAsTotalHitsParser) {
      sourceBuilder.trackTotalHits(true);
    }
  }

  /**
   * Push down sort to DSL request.
   *
   * @param sortBuilders sortBuilders.
   */
  public void pushDownSort(List<SortBuilder<?>> sortBuilders) {
    for (SortBuilder<?> sortBuilder : sortBuilders) {
      sourceBuilder.sort(sortBuilder);
    }
  }

  /**
   * Push down sort builder suppliers to DSL request.
   *
   * @param sortBuilderSuppliers a mixed of field sort builder suppliers and script sort builder
   *     suppliers
   */
  public void pushDownSortSuppliers(List<Supplier<SortBuilder<?>>> sortBuilderSuppliers) {
    for (Supplier<SortBuilder<?>> sortBuilderSupplier : sortBuilderSuppliers) {
      sourceBuilder.sort(sortBuilderSupplier.get());
    }
  }

  /** Push down the limit to requestedTotalSize for paginating aggregation. */
  public void pushDownLimitToRequestTotal(Integer limit, Integer offset) {
    requestedTotalSize = Math.min(requestedTotalSize, limit + offset);
  }

  /** Reset the requestedTotalSize since we convert composite aggregation to others. */
  public void resetRequestTotal() {
    requestedTotalSize = Integer.MAX_VALUE;
  }

  public void pushDownLimit(Integer limit, Integer offset) {
    // If there are multiple limit, we take the minimum among them
    // E.g. for `source=t | head 10 | head 5`, we take 5
    // This also ensures that the limit won't exceed the initial default value. (set to
    // Settings.Key.QUERY_SIZE_LIMIT in OpenSearchIndex)
    // Besides, there may be cases when the existing requestedTotalSize does not satisfy the
    // new limit and offset. E.g. for `head 11 | head 10 from 2`, the new requested total size
    // is 9. We need to adjust it accordingly.
    // When the offset is past what the earlier limit left (`head 1 | head 6 from 2`), nothing is
    // left to return, so the size is 0 rather than negative.
    int newRequestedTotalSize = Math.max(0, Math.min(limit, requestedTotalSize - offset));
    // If there are multiple offset, we aggregate the offset
    // E.g. for `head 10 from 1 | head 5 from 2` equals to `head 5 from 3`
    int newStartFrom = startFrom + offset;

    if (newStartFrom >= maxResultWindow) {
      throw new PushDownUnSupportedException(
          String.format(
              "Requested offset %d should be less than the max result window %d",
              newStartFrom, maxResultWindow));
    }

    requestedTotalSize = newRequestedTotalSize;
    startFrom = newStartFrom;
    sourceBuilder.from(startFrom).size(requestedTotalSize);
  }

  public void pushDownTrackedScore(boolean trackScores) {
    sourceBuilder.trackScores(trackScores);
  }

  public void pushDownPageSize(int pageSize) {
    this.pageSize = pageSize;
  }

  /**
   * Add highlight to DSL requests.
   *
   * @param field name of the field to highlight
   */
  public void pushDownHighlight(String field, Map<String, Literal> arguments) {
    String unquotedField = StringUtils.unquoteText(field);
    if (sourceBuilder.highlighter() != null) {
      // OS does not allow duplicates of highlight fields
      if (sourceBuilder.highlighter().fields().stream()
          .anyMatch(f -> f.name().equals(unquotedField))) {
        throw new SemanticCheckException(String.format("Duplicate field %s in highlight", field));
      }

      sourceBuilder.highlighter().field(unquotedField);
    } else {
      HighlightBuilder highlightBuilder = new HighlightBuilder().field(unquotedField);
      sourceBuilder.highlighter(highlightBuilder);
    }

    // lastFieldIndex denotes previously set highlighter with field parameter
    int lastFieldIndex = sourceBuilder.highlighter().fields().size() - 1;
    if (arguments.containsKey("pre_tags")) {
      sourceBuilder
          .highlighter()
          .fields()
          .get(lastFieldIndex)
          .preTags(arguments.get("pre_tags").toString());
    }
    if (arguments.containsKey("post_tags")) {
      sourceBuilder
          .highlighter()
          .fields()
          .get(lastFieldIndex)
          .postTags(arguments.get("post_tags").toString());
    }
  }

  /** Push down project list to DSL requests. */
  public void pushDownProjects(Set<ReferenceExpression> projects) {
    pushDownProjectStream(projects.stream().map(ReferenceExpression::getRawPath));
  }

  public void pushDownProjectStream(Stream<String> projects) {
    sourceBuilder.fetchSource(projects.distinct().toArray(String[]::new), new String[0]);
  }

  public void pushTypeMapping(Map<String, OpenSearchDataType> typeMapping) {
    exprValueFactory.extendTypeMapping(typeMapping);
  }

  public void pushDownCollapse(String field) {
    sourceBuilder.collapse(new CollapseBuilder(field));
  }

  /**
   * Push down nested to sourceBuilder.
   *
   * @param nestedArgs : Nested arguments to push down.
   */
  public void pushDownNested(List<Map<String, ReferenceExpression>> nestedArgs) {
    initBoolQueryFilter();
    List<NestedQueryBuilder> nestedQueries = extractNestedQueries(query());
    groupFieldNamesByPath(nestedArgs)
        .forEach(
            (path, fieldNames) ->
                buildInnerHit(fieldNames, findNestedQueryWithSamePath(nestedQueries, path)));
  }

  /**
   * InnerHit must be added to the NestedQueryBuilder. We need to extract the nested queries
   * currently in the query if there is already a filter push down with nested query.
   *
   * @param query : current query.
   * @return : grouped nested queries currently in query.
   */
  private List<NestedQueryBuilder> extractNestedQueries(QueryBuilder query) {
    List<NestedQueryBuilder> result = new ArrayList<>();
    if (query instanceof NestedQueryBuilder) {
      result.add((NestedQueryBuilder) query);
    } else if (query instanceof BoolQueryBuilder) {
      BoolQueryBuilder boolQ = (BoolQueryBuilder) query;
      Stream.of(boolQ.filter(), boolQ.must(), boolQ.should())
          .flatMap(Collection::stream)
          .forEach(q -> result.addAll(extractNestedQueries(q)));
    }
    return result;
  }

  public int getMaxResponseSize() {
    return pageSize == null ? requestedTotalSize : pageSize;
  }

  /** Initialize bool query for push down. */
  private void initBoolQueryFilter() {
    if (sourceBuilder.query() == null) {
      sourceBuilder.query(QueryBuilders.boolQuery());
    } else {
      sourceBuilder.query(QueryBuilders.boolQuery().must(sourceBuilder.query()));
    }

    sourceBuilder.query(QueryBuilders.boolQuery().filter(sourceBuilder.query()));
  }

  /**
   * Map all field names in nested queries that use same path.
   *
   * @param fields : Fields for nested queries.
   * @return : Map of path and associated field names.
   */
  private Map<String, List<String>> groupFieldNamesByPath(
      List<Map<String, ReferenceExpression>> fields) {
    // TODO filter out reverse nested when supported - .filter(not(isReverseNested()))
    return fields.stream()
        .collect(
            Collectors.groupingBy(
                m -> m.get("path").toString(), mapping(m -> m.get("field").toString(), toList())));
  }

  /**
   * Build inner hits portion to nested query.
   *
   * @param paths : Set of all paths used in nested queries.
   * @param query : Current pushDown query.
   */
  private void buildInnerHit(List<String> paths, NestedQueryBuilder query) {
    query.innerHit(
        new InnerHitBuilder()
            .setFetchSourceContext(
                new FetchSourceContext(true, paths.toArray(new String[0]), null)));
  }

  /**
   * We need to group nested queries with same path for adding new fields with same path of inner
   * hits. If we try to add additional inner hits with same path we get an OS error.
   *
   * @param nestedQueries Current list of nested queries in query.
   * @param path path comparing with current nested queries.
   * @return Query with same path or new empty nested query.
   */
  private NestedQueryBuilder findNestedQueryWithSamePath(
      List<NestedQueryBuilder> nestedQueries, String path) {
    return nestedQueries.stream()
        .filter(query -> isSamePath(path, query))
        .findAny()
        .orElseGet(createEmptyNestedQuery(path));
  }

  /**
   * Check if is nested query is of the same path value.
   *
   * @param path Value of path to compare with nested query.
   * @param query nested query builder to compare with path.
   * @return true if nested query has same path.
   */
  private boolean isSamePath(String path, NestedQueryBuilder query) {
    return nestedQuery(path, query.query(), query.scoreMode()).equals(query);
  }

  /** Create a nested query with match all filter to place inner hits. */
  private Supplier<NestedQueryBuilder> createEmptyNestedQuery(String path) {
    return () -> {
      NestedQueryBuilder nestedQuery = nestedQuery(path, matchAllQuery(), ScoreMode.None);
      ((BoolQueryBuilder) query().filter().get(0)).must(nestedQuery);
      return nestedQuery;
    };
  }

  /**
   * Return current query.
   *
   * @return : Current source builder query.
   */
  private BoolQueryBuilder query() {
    return (BoolQueryBuilder) sourceBuilder.query();
  }
}
