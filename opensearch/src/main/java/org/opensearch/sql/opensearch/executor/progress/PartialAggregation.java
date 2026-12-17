/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor.progress;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.TotalHits;
import org.opensearch.common.util.BigArrays;
import org.opensearch.search.aggregations.InternalAggregation.ReduceContext;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator.PipelineTree;
import org.opensearch.sql.calcite.plan.running.ResidualPlan;
import org.opensearch.sql.calcite.utils.CalciteClassLoaderHelper;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.executor.ExecutionEngine.Schema;
import org.opensearch.sql.executor.Warning;
import org.opensearch.sql.executor.pagination.Cursor;
import org.opensearch.sql.job.QueryResult;
import org.opensearch.sql.opensearch.executor.ResultRows;

/**
 * The running result of a pushed-down aggregation: the latest merge of the shard results that have
 * arrived, converted the same way as the final response. When Calcite steps run above the
 * aggregation, the merge's rows go through those steps, compiled once as a {@link ResidualPlan}.
 * Those steps can run any expression, so they run on a SQL worker thread, never on the search
 * thread: one evaluation at a time, always on the newest merge.
 *
 * <p>A merge is built on the search thread that made it, before the coordinator merges it again:
 * reducing it elsewhere would race with that merge, which can change its inputs (a t-digest
 * compresses the digests it adds). A partial merge is built only once a reader has asked since the
 * last one.
 */
public final class PartialAggregation {

  private static final Logger LOG = LogManager.getLogger(PartialAggregation.class);

  private final int batchedReduceSize;
  private final int maxBuckets;
  private final ResidualPlan residual;
  private final Consumer<Runnable> evaluator;
  private final int maxRows;
  private final AtomicReference<Merge> pending = new AtomicReference<>();
  private final AtomicBoolean evaluating = new AtomicBoolean();
  private final String[] columnNames;
  private final List<RelDataType> fieldTypes;
  private volatile BiFunction<TotalHits, InternalAggregations, List<Object[]>> rootRows;
  private volatile boolean wanted = true;
  private volatile Optional<QueryResult.Rows> latest = Optional.empty();

  public PartialAggregation(int batchedReduceSize, int maxBuckets, RelDataType rowType) {
    this(batchedReduceSize, maxBuckets, rowType, null, null, maxBuckets);
  }

  /**
   * A running result computed by the Calcite steps above the aggregation: each merge's rows go
   * through {@code residual}, and the result has its row type.
   *
   * @param evaluator runs an evaluation of the steps off the search thread, in the query's thread
   *     context
   * @param maxRows the most rows a running result has, as the final result
   */
  public PartialAggregation(
      int batchedReduceSize,
      int maxBuckets,
      RelDataType leafRowType,
      ResidualPlan residual,
      Consumer<Runnable> evaluator,
      int maxRows) {
    RelDataType rowType = residual == null ? leafRowType : residual.rowType();
    this.batchedReduceSize = batchedReduceSize;
    this.maxBuckets = maxBuckets;
    this.residual = residual;
    this.evaluator = evaluator;
    this.maxRows = maxRows;
    this.columnNames = rowType.getFieldNames().toArray(String[]::new);
    this.fieldTypes = rowType.getFieldList().stream().map(RelDataTypeField::getType).toList();
  }

  public int batchedReduceSize() {
    return batchedReduceSize;
  }

  /** Converts a merged result into the cells the root returns; empty if the request has none. */
  public void rootRows(BiFunction<TotalHits, InternalAggregations, List<Object[]>> rootRows) {
    this.rootRows = rootRows;
  }

  /** The latest merge built; asks for the next one. Does not block. */
  public Optional<QueryResult.Rows> snapshot() {
    wanted = true;
    return latest;
  }

  /** Called on the search thread that made the merge. */
  void onReduce(
      TotalHits totalHits,
      InternalAggregations aggregations,
      PipelineTree pipelines,
      boolean last,
      List<Warning> warnings) {
    BiFunction<TotalHits, InternalAggregations, List<Object[]>> convert = rootRows;
    // The last merge is always built, so the running result never trails the final one, unless
    // steps run above the aggregation: then it is evaluated later, on another thread, and an
    // evaluation that finishes after the query ended is dropped. The final rows replace it anyway.
    if ((!wanted && !last) || convert == null) {
      return;
    }
    wanted = false;
    try {
      Optional<QueryResult.Rows> built =
          build(totalHits, aggregations, pipelines, last, warnings, convert);
      if (built != null) {
        latest = built;
      }
    } catch (Exception e) {
      LOG.debug("Failed to build the running result of an aggregation", e);
    }
  }

  /** The rows of a merge, or null if they are computed later (see {@link #evaluatePending}). */
  private Optional<QueryResult.Rows> build(
      TotalHits totalHits,
      InternalAggregations merged,
      PipelineTree pipelines,
      boolean last,
      List<Warning> warnings,
      BiFunction<TotalHits, InternalAggregations, List<Object[]>> convert)
      throws Exception {
    // A partial merge skips the final steps, such as trimming terms buckets to size.
    InternalAggregations aggregations =
        last
            ? merged
            : InternalAggregations.topLevelReduce(
                List.of(merged),
                ReduceContext.forFinalReduction(
                    BigArrays.NON_RECYCLING_INSTANCE, null, bucketLimit(), pipelines));
    List<Object[]> cells = convert.apply(totalHits, aggregations);
    if (residual != null) {
      // The steps above run later, on a SQL thread, which sets the result; until then the previous
      // result stays.
      pending.set(new Merge(cells, warnings));
      scheduleEvaluation();
      return null;
    }
    if (cells.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(rows(cells, warnings));
  }

  /** Starts an evaluation unless one is running; the running one picks up the newest merge. */
  private void scheduleEvaluation() {
    if (evaluating.compareAndSet(false, true)) {
      try {
        evaluator.accept(this::evaluatePending);
      } catch (RuntimeException e) {
        evaluating.set(false);
        LOG.debug("Failed to schedule the steps above an aggregation", e);
      }
    }
  }

  private void evaluatePending() {
    while (true) {
      Merge merge = pending.getAndSet(null);
      if (merge == null) {
        evaluating.set(false);
        // A merge that arrived after the check above would otherwise wait for the next one.
        if (pending.get() == null || !evaluating.compareAndSet(false, true)) {
          return;
        }
        continue;
      }
      try {
        List<Object[]> cells =
            merge.cells().isEmpty()
                ? List.of()
                : CalciteClassLoaderHelper.withCalciteClassLoader(
                    () -> residual.evaluate(merge.cells(), maxRows), ResidualPlan.class);
        if (residual.isClosed()) {
          // The query ended; keep the last running result instead of clearing it. No merge is
          // evaluated after this.
          pending.set(null);
          evaluating.set(false);
          return;
        }
        latest = cells.isEmpty() ? Optional.empty() : Optional.of(rows(cells, merge.warnings()));
      } catch (Throwable t) {
        if (t instanceof VirtualMachineError && !(t instanceof StackOverflowError)) {
          // Out of memory and the like are for the node to handle.
          evaluating.set(false);
          throw (VirtualMachineError) t;
        }
        // Anything a step throws, Error or not, only loses the running result: an Error escaping
        // to a pool thread is fatal to the node, and the query and its final result are not
        // affected.
        LOG.debug("Failed to run the steps above an aggregation on a merge", t);
      }
    }
  }

  private QueryResult.Rows rows(List<Object[]> cells, List<Warning> warnings)
      throws java.sql.SQLException {
    List<ExprValue> tuples = new ArrayList<>(cells.size());
    for (Object[] row : cells) {
      tuples.add(ResultRows.tuple(columnNames, fieldTypes, row));
    }
    Schema schema = new Schema(ResultRows.columns(columnNames, fieldTypes, tuples));
    return new QueryResult.Rows(schema, tuples, Cursor.None, warnings, 0);
  }

  private record Merge(List<Object[]> cells, List<Warning> warnings) {}

  /** Gives up on a merge with more buckets than a search may return. */
  private IntConsumer bucketLimit() {
    int[] buckets = {0};
    return count -> {
      buckets[0] += count;
      if (buckets[0] > maxBuckets) {
        throw new IllegalStateException("more than " + maxBuckets + " buckets");
      }
    };
  }
}
