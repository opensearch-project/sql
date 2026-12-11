/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static org.opensearch.sql.opensearch.executor.OpenSearchQueryManager.SQL_RUNNING_RESULT_THREAD_POOL_NAME;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.function.Supplier;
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
import org.apache.calcite.rel.type.RelDataType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.sql.calcite.plan.Scannable;
import org.opensearch.sql.calcite.plan.rule.OpenSearchRules;
import org.opensearch.sql.calcite.plan.running.ResidualPlan;
import org.opensearch.sql.calcite.plan.running.RunningRowsSource;
import org.opensearch.sql.calcite.utils.TimewrapPivot;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.ThreadResourceAccounting;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.executor.progress.PartialAggregation;
import org.opensearch.sql.opensearch.executor.progress.QueryProgressTracker;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.storage.OpenSearchIndex;
import org.opensearch.sql.opensearch.storage.scan.context.AggSpec;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownContext;
import org.opensearch.sql.opensearch.storage.scan.context.SinglePageDateHistogram;
import org.opensearch.sql.opensearch.util.OpenSearchRelOptUtil;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.threadpool.ThreadPool;

/** The physical relational operator representing a scan of an OpenSearchIndex type. */
public class CalciteEnumerableIndexScan extends AbstractCalciteIndexScan
    implements Scannable, EnumerableRel, RunningRowsSource {
  private static final Logger LOG = LogManager.getLogger(CalciteEnumerableIndexScan.class);

  /** The Calcite steps above this scan, compiled to compute a current result; null if none. */
  private @Nullable ResidualPlan residualPlan;

  /** Cached {@link #runsAsOneSearch()}: the push-down context of a scan does not change. */
  private @Nullable Boolean oneSearch;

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
    // These rows are the result, so a merge of some shards' aggregations is a running result.
    return scan(progress, mergeEarly(progress, tracker.get(), null));
  }

  @Override
  public boolean canReportRunningRows() {
    // The steps above run on a SQL thread, which needs the node's thread pool.
    return QueryProgressTracker.current().isPresent()
        && osIndex.getClient().getNodeClient().isPresent()
        && batchedReduceSize().isPresent()
        && runsAsOneSearch();
  }

  @Override
  public RelDataType runningRowType() {
    return OpenSearchRelOptUtil.replaceDot(getCluster().getTypeFactory(), getRowType());
  }

  @Override
  public void reportRunningRowsThrough(ResidualPlan plan) {
    this.residualPlan = plan;
  }

  /**
   * Registers a running result for this scan's aggregation if its shard results can be merged
   * early, and returns the push-down context to search with.
   *
   * @param residual the Calcite steps above this scan, or null if this scan is the root
   */
  private PushDownContext mergeEarly(
      SourceProgress progress, QueryProgressTracker tracker, ResidualPlan residual) {
    Optional<Integer> batchedReduceSize = batchedReduceSize();
    if (batchedReduceSize.isEmpty()) {
      return pushDownContext;
    }
    PartialAggregation aggregation =
        new PartialAggregation(
            batchedReduceSize.get(),
            osIndex.getMaxBuckets(),
            getRowType(),
            residual,
            residual == null ? null : residualEvaluator(),
            maxResultRows());
    progress.reduceInto(aggregation);
    tracker.partialRows().interim(aggregation::snapshot);
    return singlePageHistogram();
  }

  /** At most as many running rows as the final result can have: buckets and the size limit. */
  private int maxResultRows() {
    Integer sizeLimit =
        osIndex.getSettings() == null
            ? null
            : osIndex.getSettings().getSettingValue(Settings.Key.QUERY_SIZE_LIMIT);
    return sizeLimit == null
        ? osIndex.getMaxBuckets()
        : Math.min(osIndex.getMaxBuckets(), sizeLimit);
  }

  /**
   * The batch size for early merges, if this scan's aggregation can be merged early without
   * changing its result. Timewrap reshapes the rows at the end.
   */
  private Optional<Integer> batchedReduceSize() {
    Integer size =
        osIndex.getSettings() == null
            ? null
            : osIndex.getSettings().getSettingValue(Settings.Key.QUERY_ASYNC_BATCHED_REDUCE_SIZE);
    boolean eligible =
        size != null
            && size >= 2
            && pushDownContext.isAggregatePushed()
            && pushDownContext.getAggSpec() != null
            && pushDownContext.getAggSpec().isMergesInAnyOrder()
            && !TimewrapPivot.isTimewrap();
    return eligible ? Optional.of(size) : Optional.empty();
  }

  /**
   * Runs a task on the running-result pool, in the thread context of the query that creates this
   * evaluator, captured now since a task is submitted later from a search thread. The work is
   * accounted to the query's task, as the background scanner's is.
   */
  private Consumer<Runnable> residualEvaluator() {
    ThreadPool threadPool = osIndex.getClient().getNodeClient().orElseThrow().threadPool();
    ThreadContext threadContext = threadPool.getThreadContext();
    Supplier<ThreadContext.StoredContext> queryContext = threadContext.newRestorableContext(false);
    CancellableTask task = OpenSearchQueryManager.getCancellableTask();
    ExecutorService executor = threadPool.executor(SQL_RUNNING_RESULT_THREAD_POOL_NAME);
    return evaluation ->
        executor.execute(
            () -> {
              try (ThreadContext.StoredContext ignored = queryContext.get()) {
                if (task != null) {
                  OpenSearchQueryManager.setCancellableTask(task);
                }
                try (ThreadResourceAccounting.Scope accounting =
                    ThreadResourceAccounting.enter(task)) {
                  evaluation.run();
                } finally {
                  if (task != null) {
                    OpenSearchQueryManager.clearCancellableTask();
                  }
                }
              }
            });
  }

  /**
   * A composite grouped only by a date histogram that is sure to fit in one page, such as a time
   * chart over a bounded range, is sent as one {@code date_histogram} search instead: same buckets,
   * but its shard results are merged as they arrive, so every bucket grows while it runs.
   */
  private PushDownContext singlePageHistogram() {
    if (!pushDownContext.getAggSpec().isCompositeAggregation() || !runsAsOneSearch()) {
      return pushDownContext;
    }
    PushDownContext context = pushDownContext.clone();
    context.setAggSpec(pushDownContext.getAggSpec().withDateHistogram());
    return context;
  }

  /**
   * Whether the aggregation is answered by one search, so its shard results can be merged early:
   * any aggregation but a paged composite, which is sent as one search only when it is a
   * single-page date histogram.
   */
  private boolean runsAsOneSearch() {
    if (oneSearch == null) {
      AggSpec spec = pushDownContext.getAggSpec();
      oneSearch =
          spec == null
              || !spec.isCompositeAggregation()
              || SinglePageDateHistogram.fits(
                  pushDownContext.createRequestBuilder().getSourceBuilder());
    }
    return oneSearch;
  }

  public Enumerable<@Nullable Object> scan(@Nullable SourceProgress progress) {
    Optional<QueryProgressTracker> tracker = QueryProgressTracker.current();
    if (progress != null && residualPlan != null && tracker.isPresent()) {
      // The steps above this scan were compiled again to compute the current result from a merge.
      return scan(progress, mergeEarly(progress, tracker.get(), residualPlan));
    }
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
