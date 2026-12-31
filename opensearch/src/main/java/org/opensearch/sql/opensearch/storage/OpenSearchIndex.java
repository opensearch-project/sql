/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage;

import static org.opensearch.search.aggregations.MultiBucketConsumerService.DEFAULT_MAX_BUCKETS;

import com.google.common.annotations.VisibleForTesting;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.util.CompositeMap;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.IndexSettings;
import org.opensearch.sql.calcite.plan.AbstractOpenSearchTable;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.data.type.ExprType;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.monitor.OpenSearchMemoryHealthy;
import org.opensearch.sql.opensearch.monitor.OpenSearchResourceMonitor;
import org.opensearch.sql.opensearch.planner.physical.ADOperator;
import org.opensearch.sql.opensearch.planner.physical.MLCommonsOperator;
import org.opensearch.sql.opensearch.planner.physical.MLOperator;
import org.opensearch.sql.opensearch.planner.physical.OpenSearchEvalOperator;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.request.system.OpenSearchDescribeIndexRequest;
import org.opensearch.sql.opensearch.storage.scan.CalciteLogicalIndexScan;
import org.opensearch.sql.opensearch.storage.scan.OpenSearchIndexScan;
import org.opensearch.sql.opensearch.storage.scan.OpenSearchIndexScanBuilder;
import org.opensearch.sql.planner.DefaultImplementor;
import org.opensearch.sql.planner.logical.LogicalAD;
import org.opensearch.sql.planner.logical.LogicalEval;
import org.opensearch.sql.planner.logical.LogicalML;
import org.opensearch.sql.planner.logical.LogicalMLCommons;
import org.opensearch.sql.planner.logical.LogicalPlan;
import org.opensearch.sql.planner.physical.PhysicalPlan;
import org.opensearch.sql.storage.read.TableScanBuilder;
import org.opensearch.transport.client.node.NodeClient;

/** OpenSearch table (index) implementation. */
public class OpenSearchIndex extends AbstractOpenSearchTable {

  public static final String METADATA_FIELD_ID = "_id";
  public static final String METADATA_FIELD_INDEX = "_index";
  public static final String METADATA_FIELD_SCORE = "_score";
  public static final String METADATA_FIELD_MAXSCORE = "_maxscore";
  public static final String METADATA_FIELD_SORT = "_sort";

  public static final String METADATA_FIELD_ROUTING = "_routing";

  public static final java.util.Map<String, ExprType> METADATAFIELD_TYPE_MAP =
      new LinkedHashMap<>() {
        {
          put(METADATA_FIELD_ID, ExprCoreType.STRING);
          put(METADATA_FIELD_INDEX, ExprCoreType.STRING);
          put(METADATA_FIELD_SCORE, ExprCoreType.FLOAT);
          put(METADATA_FIELD_MAXSCORE, ExprCoreType.FLOAT);
          put(METADATA_FIELD_SORT, ExprCoreType.LONG);
          put(METADATA_FIELD_ROUTING, ExprCoreType.STRING);
        }
      };

  /** OpenSearch client connection. */
  @Getter private final OpenSearchClient client;

  @Getter private final Settings settings;

  /** {@link OpenSearchRequest.IndexName}. */
  @Getter private final OpenSearchRequest.IndexName indexName;

  /** The cached mapping of field and type in index. */
  private Map<String, OpenSearchDataType> cachedFieldOpenSearchTypes = null;

  private boolean multipleIndices;

  /** The cached ExprType of fields. */
  private Map<String, ExprType> cachedFieldTypes = null;

  /** The cached mapping of alias type field to its original path. */
  private Map<String, String> aliasMapping = null;

  /** The cached max result window setting of index. */
  private Integer cachedMaxResultWindow = null;

  private static final int DEFAULT_MAX_INNER_RESULT_WINDOW =
      IndexSettings.MAX_INNER_RESULT_WINDOW_SETTING.getDefault(
          org.opensearch.common.settings.Settings.EMPTY);

  /** The cached max inner result window setting of index. */
  private Map.Entry<String, Integer> cachedMaxInnerResultWindow = null;

  /** Constructor. */
  public OpenSearchIndex(OpenSearchClient client, Settings settings, String indexName) {
    this.client = client;
    this.settings = settings;
    this.indexName = new OpenSearchRequest.IndexName(indexName);
  }

  @Override
  public RelNode toRel(RelOptTable.ToRelContext context, RelOptTable relOptTable) {
    final RelOptCluster cluster = context.getCluster();
    return new CalciteLogicalIndexScan(cluster, relOptTable, this);
  }

  @Override
  public boolean exists() {
    return client.exists(indexName.toString());
  }

  @Override
  public void create(Map<String, ExprType> schema) {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> properties = new HashMap<>();
    mappings.put("properties", properties);

    for (Map.Entry<String, ExprType> colType : schema.entrySet()) {
      properties.put(colType.getKey(), colType.getValue().legacyTypeName().toLowerCase());
    }
    client.createIndex(indexName.toString(), mappings);
  }

  /*
   * TODO: Assume indexName doesn't have wildcard.
   *  Need to either handle field name conflicts
   *   or lazy evaluate when query engine pulls field type.
   */
  /**
   * Get simplified parsed mapping info. Unlike {@link #getFieldOpenSearchTypes()} it returns a
   * flattened map.
   *
   * @return A map between field names and matching `ExprCoreType`s.
   */
  @Override
  public Map<String, ExprType> getFieldTypes() {
    resolveFieldOpenSearchTypes();
    if (cachedFieldTypes == null) {
      cachedFieldTypes =
          OpenSearchDataType.traverseAndFlatten(cachedFieldOpenSearchTypes).entrySet().stream()
              .collect(
                  LinkedHashMap::new,
                  (map, item) -> map.put(item.getKey(), item.getValue().getExprType()),
                  Map::putAll);
    }
    return cachedFieldTypes;
  }

  @Override
  public Map<String, ExprType> getReservedFieldTypes() {
    return METADATAFIELD_TYPE_MAP;
  }

  // Return all field types including reserved fields
  public Map<String, ExprType> getAllFieldTypes() {
    return CompositeMap.of(getFieldTypes(), getReservedFieldTypes());
  }

  public Map<String, String> getAliasMapping() {
    resolveFieldOpenSearchTypes();
    if (aliasMapping == null) {
      aliasMapping =
          OpenSearchDataType.traverseAndFlatten(cachedFieldOpenSearchTypes).entrySet().stream()
              .filter(entry -> entry.getValue().getOriginalPath().isPresent())
              .collect(
                  Collectors.toUnmodifiableMap(
                      Entry::getKey, entry -> entry.getValue().getOriginalPath().get()));
    }
    return aliasMapping;
  }

  /**
   * Get parsed mapping info.
   *
   * @return A complete map between field names and their types.
   */
  public Map<String, OpenSearchDataType> getFieldOpenSearchTypes() {
    resolveFieldOpenSearchTypes();
    return cachedFieldOpenSearchTypes;
  }

  /** An alias or data stream can span multiple indices even without a wildcard in its name. */
  public boolean spansMultipleIndices() {
    resolveFieldOpenSearchTypes();
    return multipleIndices;
  }

  /** Fetch and cache the merged field types. */
  private void resolveFieldOpenSearchTypes() {
    if (cachedFieldOpenSearchTypes == null) {
      var mappings = client.getIndexMappings(indexName.getIndexNames());
      multipleIndices = mappings.size() > 1;
      cachedFieldOpenSearchTypes = OpenSearchDescribeIndexRequest.mergeFieldTypes(mappings);
    }
  }

  /** Get the max result window setting of the table. */
  public Integer getMaxResultWindow() {
    if (cachedMaxResultWindow == null) {
      cachedMaxResultWindow =
          new OpenSearchDescribeIndexRequest(client, indexName).getMaxResultWindow();
    }
    return cachedMaxResultWindow;
  }

  /**
   * The smallest index.max_inner_result_window of the table's indices, which caps top_hits size.
   */
  public int getMaxInnerResultWindow() {
    return smallestInnerResultWindow().getValue();
  }

  /** The index whose index.max_inner_result_window is the smallest, or the table name if unread. */
  public String getMaxInnerResultWindowIndex() {
    return smallestInnerResultWindow().getKey();
  }

  private Map.Entry<String, Integer> smallestInnerResultWindow() {
    if (cachedMaxInnerResultWindow == null) {
      cachedMaxInnerResultWindow =
          client.getIndexMaxInnerResultWindows(indexName.getIndexNames()).entrySet().stream()
              .min(Map.Entry.comparingByValue())
              .<Map.Entry<String, Integer>>map(e -> Map.entry(e.getKey(), e.getValue()))
              .orElse(Map.entry(indexName.toString(), DEFAULT_MAX_INNER_RESULT_WINDOW));
    }
    return cachedMaxInnerResultWindow;
  }

  public Integer getQueryBucketSize() {
    return Math.min(settings.getSettingValue(Settings.Key.QUERY_BUCKET_SIZE), getMaxBuckets());
  }

  public Integer getMaxBuckets() {
    try {
      return settings.getSettingValue(Settings.Key.SEARCH_MAX_BUCKETS);
    } catch (Exception e) {
      return DEFAULT_MAX_BUCKETS;
    }
  }

  /** TODO: Push down operations to index scan operator as much as possible in future. */
  @Override
  public PhysicalPlan implement(LogicalPlan plan) {
    // TODO: Leave it here to avoid impact Prometheus and AD operators. Need to move to Planner.
    return plan.accept(new OpenSearchDefaultImplementor(client), null);
  }

  @Override
  public TableScanBuilder createScanBuilder() {
    final TimeValue cursorKeepAlive = settings.getSettingValue(Settings.Key.SQL_CURSOR_KEEP_ALIVE);
    var builder = createRequestBuilder();
    Function<OpenSearchRequestBuilder, OpenSearchIndexScan> createScanOperator =
        requestBuilder ->
            new OpenSearchIndexScan(
                client,
                requestBuilder.getMaxResponseSize(),
                requestBuilder.build(
                    indexName, cursorKeepAlive, client, cachedFieldOpenSearchTypes.isEmpty()));
    return new OpenSearchIndexScanBuilder(builder, createScanOperator);
  }

  private OpenSearchExprValueFactory createExprValueFactory() {
    Map<String, OpenSearchDataType> allFields = new HashMap<>();
    getReservedFieldTypes().forEach((k, v) -> allFields.put(k, OpenSearchDataType.of(v)));
    allFields.putAll(getFieldOpenSearchTypes());
    return new OpenSearchExprValueFactory(
        allFields, settings.getSettingValue(Settings.Key.FIELD_TYPE_TOLERANCE));
  }

  public boolean isFieldTypeTolerance() {
    return settings.getSettingValue(Settings.Key.FIELD_TYPE_TOLERANCE);
  }

  @VisibleForTesting
  @RequiredArgsConstructor
  public static class OpenSearchDefaultImplementor extends DefaultImplementor<OpenSearchIndexScan> {

    private final OpenSearchClient client;

    @Override
    public PhysicalPlan visitMLCommons(LogicalMLCommons node, OpenSearchIndexScan context) {
      Optional<NodeClient> nc = client.getNodeClient();
      if (nc.isEmpty()) {
        throw new UnsupportedOperationException(
            "Unable to run Machine Learning operators on clients outside of the local node");
      }
      return new MLCommonsOperator(
          visitChild(node, context), node.getAlgorithm(), node.getArguments(), nc.get());
    }

    @Override
    public PhysicalPlan visitAD(LogicalAD node, OpenSearchIndexScan context) {
      Optional<NodeClient> nc = client.getNodeClient();
      if (nc.isEmpty()) {
        throw new UnsupportedOperationException(
            "Unable to run Anomaly Detector operators on clients outside of the local node");
      }
      return new ADOperator(visitChild(node, context), node.getArguments(), nc.get());
    }

    @Override
    public PhysicalPlan visitML(LogicalML node, OpenSearchIndexScan context) {
      Optional<NodeClient> nc = client.getNodeClient();
      if (nc.isEmpty()) {
        throw new UnsupportedOperationException(
            "Unable to run Machine Learning operators on clients outside of the local node");
      }
      return new MLOperator(visitChild(node, context), node.getArguments(), nc.get());
    }

    @Override
    public PhysicalPlan visitEval(LogicalEval node, OpenSearchIndexScan context) {
      Optional<NodeClient> nc = client.getNodeClient();
      if (nc.isEmpty()) {
        throw new UnsupportedOperationException(
            "Unable to run Eval operators on clients outside of the local node");
      }
      return new OpenSearchEvalOperator(visitChild(node, context), node.getExpressions(), nc.get());
    }
  }

  public OpenSearchRequestBuilder createRequestBuilder() {
    return new OpenSearchRequestBuilder(createExprValueFactory(), getMaxResultWindow(), settings);
  }

  public OpenSearchResourceMonitor createOpenSearchResourceMonitor() {
    return new OpenSearchResourceMonitor(getSettings(), new OpenSearchMemoryHealthy(settings));
  }

  /** The v3 API to build an OpenSearchRequest, calling by CalciteEnumerableIndexScan */
  public OpenSearchRequest buildRequest(OpenSearchRequestBuilder requestBuilder) {
    final TimeValue cursorKeepAlive = settings.getSettingValue(Settings.Key.SQL_CURSOR_KEEP_ALIVE);
    return requestBuilder.build(
        indexName, cursorKeepAlive, client, cachedFieldOpenSearchTypes.isEmpty());
  }
}
