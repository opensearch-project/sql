/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.List;
import java.util.Optional;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.adapter.enumerable.PhysType;
import org.apache.calcite.adapter.enumerable.PhysTypeImpl;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.tree.Blocks;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.calcite.plan.Scannable;
import org.opensearch.sql.calcite.plan.rule.OpenSearchRules;
import org.opensearch.sql.calcite.utils.TimewrapPivot;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.opensearch.executor.progress.PartialAggregation;
import org.opensearch.sql.opensearch.executor.progress.QueryProgressTracker;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.storage.OpenSearchIndex;
import org.opensearch.sql.opensearch.storage.scan.context.AggSpec;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownContext;
import org.opensearch.sql.opensearch.storage.scan.context.SinglePageDateHistogram;
import org.opensearch.sql.opensearch.util.OpenSearchRelOptUtil;

/** The physical relational operator representing a scan of an OpenSearchIndex type. */
public class CalciteEnumerableIndexScan extends AbstractCalciteIndexScan
    implements Scannable, EnumerableRel {
  private static final Logger LOG = LogManager.getLogger(CalciteEnumerableIndexScan.class);

  /**
   * Creates an CalciteOpenSearchIndexScan.
   *
   * @param cluster Cluster
   * @param table Table
   * @param osIndex OpenSearch index
   */
  public CalciteEnumerableIndexScan(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      List<RelHint> hints,
      RelOptTable table,
      OpenSearchIndex osIndex,
      RelDataType schema,
      PushDownContext pushDownContext) {
    super(cluster, traitSet, hints, table, osIndex, schema, pushDownContext);
  }

  @Override
  protected AbstractCalciteIndexScan buildScan(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      List<RelHint> hints,
      RelOptTable table,
      OpenSearchIndex osIndex,
      RelDataType schema,
      PushDownContext pushDownContext) {
    return new CalciteEnumerableIndexScan(
        cluster, traitSet, hints, table, osIndex, schema, pushDownContext);
  }

  @Override
  public AbstractCalciteIndexScan copy() {
    return new CalciteEnumerableIndexScan(
        getCluster(), traitSet, hints, table, osIndex, schema, pushDownContext.clone());
  }

  @Override
  public void register(RelOptPlanner planner) {
    for (RelOptRule rule : OpenSearchRules.OPEN_SEARCH_OPT_RULES) {
      planner.addRule(rule);
    }

    // remove this rule otherwise opensearch can't correctly interpret approx_count_distinct()
    // it is converted to cardinality aggregation in OpenSearch
    planner.removeRule(CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES);
  }

  @Override
  public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
    /* In Calcite enumerable operators, row of single column will be optimized to a scalar value.
     * See {@link PhysTypeImpl}.
     * Since we need to combine this operator with their original ones,
     * let's follow this convention to apply the optimization here and ensure `scan` method
     * returns the correct data format for single column rows.
     * See {@link OpenSearchIndexEnumerator}
     * Besides, we replace all dots in fields to avoid the Calcite codegen bug.
     * https://github.com/opensearch-project/sql/issues/4619
     */
    PhysType physType =
        PhysTypeImpl.of(
            implementor.getTypeFactory(),
            OpenSearchRelOptUtil.replaceDot(getCluster().getTypeFactory(), getRowType()),
            pref.preferArray());

    Expression scanOperator = implementor.stash(this, CalciteEnumerableIndexScan.class);
    // One source per use: the planner may share a scan, e.g. both sides of a self-join.
    Optional<QueryProgressTracker> tracker = QueryProgressTracker.current();
    Expression scan =
        tracker.isEmpty()
            ? Expressions.call(scanOperator, "scan")
            : Expressions.call(
                scanOperator,
                "scan",
                implementor.stash(tracker.get().addSource(), SourceProgress.class));
    return implementor.result(physType, Blocks.toBlock(scan));
  }

  /**
   * This Enumerator may be iterated for multiple times, so we need to create opensearch request for
   * each time to avoid reusing source builder. That's because the source builder has stats like PIT
   * or SearchAfter recorded during previous search.
   */
  @Override
  public Enumerable<@Nullable Object> scan() {
    return scan(null);
  }

  @Override
  public Enumerable<@Nullable Object> scanAsRoot() {
    Optional<QueryProgressTracker> tracker = QueryProgressTracker.current();
    if (tracker.isEmpty()) {
      return scan(null);
    }
    SourceProgress progress = tracker.get().addSource();
    Integer batchedReduceSize =
        osIndex.getSettings() == null
            ? null
            : osIndex.getSettings().getSettingValue(Settings.Key.QUERY_ASYNC_BATCHED_REDUCE_SIZE);
    // These rows are the result, so a merge of some shards' aggregations is a running result.
    // Timewrap reshapes the rows at the end. Batched merges must not change the final result.
    boolean mergeEarly =
        batchedReduceSize != null
            && batchedReduceSize >= 2
            && pushDownContext.isAggregatePushed()
            && pushDownContext.getAggSpec() != null
            && pushDownContext.getAggSpec().isMergesInAnyOrder()
            && !TimewrapPivot.isTimewrap();
    PushDownContext context = mergeEarly ? singlePageHistogram() : pushDownContext;
    if (mergeEarly) {
      PartialAggregation aggregation =
          new PartialAggregation(batchedReduceSize, osIndex.getMaxBuckets(), getRowType());
      progress.reduceInto(aggregation);
      tracker.get().partialRows().interim(aggregation::snapshot);
    }
    return scan(progress, context);
  }

  /**
   * A composite grouped only by a date histogram that is sure to fit in one page, such as a time
   * chart over a bounded range, is sent as one {@code date_histogram} search instead: same buckets,
   * but its shard results are merged as they arrive, so every bucket grows while it runs.
   */
  private PushDownContext singlePageHistogram() {
    AggSpec spec = pushDownContext.getAggSpec();
    if (!spec.isCompositeAggregation()
        || !SinglePageDateHistogram.fits(
            pushDownContext.createRequestBuilder().getSourceBuilder())) {
      return pushDownContext;
    }
    PushDownContext context = pushDownContext.clone();
    context.setAggSpec(spec.withDateHistogram());
    return context;
  }

  public Enumerable<@Nullable Object> scan(@Nullable SourceProgress progress) {
    return scan(progress, pushDownContext);
  }

  private Enumerable<@Nullable Object> scan(
      @Nullable SourceProgress progress, PushDownContext context) {
    return new AbstractEnumerable<>() {
      @Override
      public Enumerator<Object> enumerator() {
        OpenSearchRequestBuilder requestBuilder = context.createRequestBuilder();
        return new OpenSearchIndexEnumerator(
            osIndex.getClient(),
            getRowType().getFieldNames(),
            requestBuilder.getMaxResponseSize(),
            requestBuilder.getMaxResultWindow(),
            osIndex.getQueryBucketSize(),
            osIndex.buildRequest(requestBuilder),
            osIndex.createOpenSearchResourceMonitor(),
            progress);
      }
    };
  }
}
