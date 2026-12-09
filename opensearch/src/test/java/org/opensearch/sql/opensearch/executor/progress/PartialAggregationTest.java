/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor.progress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.calcite.DataContexts;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.junit.jupiter.api.Test;
import org.opensearch.common.util.BigArrays;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregation.ReduceContext;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregator.BucketCountThresholds;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.metrics.InternalSum;
import org.opensearch.search.aggregations.metrics.InternalValueCount;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator.PipelineTree;
import org.opensearch.sql.calcite.plan.running.ResidualPlan;
import org.opensearch.sql.calcite.plan.running.StateStore;
import org.opensearch.sql.data.model.ExprValueUtils;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.job.QueryResult;

class PartialAggregationTest {

  private static final TotalHits HITS = new TotalHits(10, TotalHits.Relation.EQUAL_TO);

  @Test
  void noMergeOrNoConverterHasNoRows() {
    PartialAggregation aggregation = maxOf();
    assertTrue(aggregation.snapshot().isEmpty());

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    assertTrue(aggregation.snapshot().isEmpty());
  }

  @Test
  void buildsTheMergeWithTheRootRowType() {
    PartialAggregation aggregation = maxOf();
    aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {maxValue(aggs)}));

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    QueryResult.Rows rows = aggregation.snapshot().orElseThrow();
    assertEquals(ExprCoreType.DOUBLE, rows.schema().getColumns().get(0).getExprType());
    assertEquals(List.of(ExprValueUtils.tupleValue(Map.of("m", 7D))), rows.rows());

    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, false, List.of());
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("m", 9D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void buildsAMergeOnlyOnceAReaderHasAsked() {
    AtomicInteger builds = new AtomicInteger();
    PartialAggregation aggregation = maxOf();
    aggregation.rootRows(
        (hits, aggs) -> {
          builds.incrementAndGet();
          return List.<Object[]>of(new Object[] {maxValue(aggs)});
        });

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    aggregation.onReduce(HITS, max(8), PipelineTree.EMPTY, false, List.of());
    assertEquals(1, builds.get());
    // A read returns the merge built so far without building, and asks for the next one.
    assertEquals(7D, cell(aggregation));
    assertEquals(1, builds.get());

    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, false, List.of());
    assertEquals(2, builds.get());
    assertEquals(9D, cell(aggregation));
  }

  @Test
  void alwaysBuildsTheLastMerge() {
    PartialAggregation aggregation = maxOf();
    aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {maxValue(aggs)}));
    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());

    // Nobody has read the first merge, but the last one still replaces it.
    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, true, List.of());
    assertEquals(9D, cell(aggregation));
  }

  @Test
  void finishesAPartialMergeButUsesTheLastAsItIs() {
    PartialAggregation aggregation = termsOf(100);

    // A partial merge keeps every bucket; the final reduce trims them to the requested size.
    aggregation.onReduce(HITS, terms(2, "a", "b", "c"), PipelineTree.EMPTY, false, List.of());
    assertEquals(2, aggregation.snapshot().orElseThrow().rows().size());

    aggregation.onReduce(HITS, terms(2, "a", "b", "c"), PipelineTree.EMPTY, true, List.of());
    assertEquals(3, aggregation.snapshot().orElseThrow().rows().size());
  }

  @Test
  void aMergeWithMoreBucketsThanASearchMayReturnHasNoRows() {
    PartialAggregation aggregation = termsOf(2);
    aggregation.onReduce(HITS, terms(5, "a", "b", "c"), PipelineTree.EMPTY, false, List.of());
    assertTrue(aggregation.snapshot().isEmpty());
  }

  @Test
  void aConversionFailureOrNoCellsHasNoRows() {
    PartialAggregation failing = maxOf();
    failing.rootRows(
        (hits, aggs) -> {
          throw new IllegalStateException("boom");
        });
    failing.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    assertTrue(failing.snapshot().isEmpty());

    PartialAggregation empty = maxOf();
    empty.rootRows((hits, aggs) -> List.of());
    empty.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    assertTrue(empty.snapshot().isEmpty());
  }

  @Test
  void reducingAPartialMergeLeavesLaterMergesUnchanged() {
    // The coordinator merges two shards, then merges that with the third, as a batch size of 2
    // does. Building the running result from the first merge must not change the last.
    InternalAggregations expected = mergeOfThreeShards(null);
    PartialAggregation aggregation =
        new PartialAggregation(2, 100, rowType("k", SqlTypeName.VARCHAR));
    aggregation.rootRows(
        (hits, aggs) ->
            ((StringTerms) aggs.get("k"))
                .getBuckets().stream().map(b -> new Object[] {b.getKeyAsString()}).toList());
    assertEquals(expected, mergeOfThreeShards(aggregation));
    assertTrue(aggregation.snapshot().isPresent());
  }

  private static InternalAggregations mergeOfThreeShards(PartialAggregation aggregation) {
    InternalAggregations partial =
        InternalAggregations.reduce(
            List.of(shard(1, "a", "b"), shard(2, "b", "c")),
            ReduceContext.forPartialReduction(
                BigArrays.NON_RECYCLING_INSTANCE, null, () -> PipelineTree.EMPTY));
    if (aggregation != null) {
      aggregation.onReduce(HITS, partial, PipelineTree.EMPTY, false, List.of());
    }
    return InternalAggregations.topLevelReduce(
        List.of(partial, shard(3, "a", "c")),
        ReduceContext.forFinalReduction(
            BigArrays.NON_RECYCLING_INSTANCE, null, count -> {}, PipelineTree.EMPTY));
  }

  /** A shard's count and sum of a long field, overall and per key. */
  private static InternalAggregations shard(long value, String... keys) {
    List<StringTerms.Bucket> buckets =
        java.util.Arrays.stream(keys)
            .map(
                key ->
                    new StringTerms.Bucket(
                        new BytesRef(key),
                        value,
                        InternalAggregations.from(List.of(sum("s", value))),
                        false,
                        0,
                        DocValueFormat.RAW))
            .toList();
    StringTerms terms =
        new StringTerms(
            "k",
            BucketOrder.key(true),
            BucketOrder.key(true),
            null,
            DocValueFormat.RAW,
            10,
            false,
            0,
            buckets,
            0,
            new BucketCountThresholds(1, 0, 10, 10));
    return InternalAggregations.from(
        List.of(
            terms,
            sum("total", value * keys.length),
            new InternalMax("m", value, DocValueFormat.RAW, null),
            new InternalValueCount("c", keys.length, null)));
  }

  private static InternalSum sum(String name, double value) {
    return new InternalSum(name, value, DocValueFormat.RAW, null);
  }

  @Test
  void stepsAboveRunOnTheEvaluatorNotInTheReduce() {
    List<Runnable> tasks = new ArrayList<>();
    StateStore store = new StateStore(1);
    PartialAggregation aggregation =
        residualOf(store, context -> store.enumerable().select(v -> (Double) v * 2), tasks::add);

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    // The reduce only handed the merge over.
    assertEquals(1, tasks.size());
    assertTrue(aggregation.snapshot().isEmpty());

    tasks.removeFirst().run();
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("twice", 14D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void theNewestMergeIsEvaluatedOnce() {
    List<Runnable> tasks = new ArrayList<>();
    AtomicInteger evaluations = new AtomicInteger();
    StateStore store = new StateStore(1);
    PartialAggregation aggregation =
        residualOf(
            store,
            context -> {
              evaluations.incrementAndGet();
              return store.enumerable().select(v -> (Double) v * 2);
            },
            tasks::add);

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    aggregation.snapshot();
    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, false, List.of());
    // One evaluation is scheduled at a time; it picks up the newest merge.
    assertEquals(1, tasks.size());
    tasks.removeFirst().run();
    assertEquals(1, evaluations.get());
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("twice", 18D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void anErrorInAStepOnlyLosesTheRunningResult() {
    List<Runnable> tasks = new ArrayList<>();
    AtomicInteger calls = new AtomicInteger();
    StateStore store = new StateStore(1);
    PartialAggregation aggregation =
        residualOf(
            store,
            context -> {
              if (calls.incrementAndGet() == 1) {
                throw new StackOverflowError();
              }
              return store.enumerable().select(v -> (Double) v * 2);
            },
            tasks::add);

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    tasks.removeFirst().run();
    assertTrue(aggregation.snapshot().isEmpty());

    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, true, List.of());
    tasks.removeFirst().run();
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("twice", 18D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void anAssertionErrorInAStepDoesNotEscapeTheEvaluator() {
    // An Error escaping a worker thread halts the node.
    List<Runnable> tasks = new ArrayList<>();
    StateStore store = new StateStore(1);
    PartialAggregation aggregation =
        residualOf(
            store,
            context -> {
              throw new AssertionError("step failed");
            },
            tasks::add);

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, true, List.of());
    tasks.removeFirst().run();
    assertTrue(aggregation.snapshot().isEmpty());
  }

  @Test
  void anEvaluationAfterTheQueryEndedKeepsTheLastResult() {
    List<Runnable> tasks = new ArrayList<>();
    StateStore store = new StateStore(1);
    ResidualPlan residual =
        new ResidualPlan(
            context -> store.enumerable().select(v -> (Double) v * 2),
            store,
            rowType("twice", SqlTypeName.DOUBLE));
    residual.bind(DataContexts.EMPTY);
    PartialAggregation aggregation =
        new PartialAggregation(5, 100, rowType("m", SqlTypeName.DOUBLE), residual, tasks::add, 100);
    aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {maxValue(aggs)}));

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    tasks.removeFirst().run();
    aggregation.snapshot();
    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, true, List.of());
    // The query ends before the pending merge is evaluated.
    residual.close();
    tasks.removeFirst().run();
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("twice", 14D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void anyOtherErrorInAStepOnlyLosesTheRunningResult() {
    List<Runnable> tasks = new ArrayList<>();
    AtomicInteger calls = new AtomicInteger();
    StateStore store = new StateStore(1);
    PartialAggregation aggregation =
        residualOf(
            store,
            context -> {
              if (calls.incrementAndGet() == 1) {
                throw new java.util.ServiceConfigurationError("no provider");
              }
              return store.enumerable().select(v -> (Double) v * 2);
            },
            tasks::add);

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, false, List.of());
    tasks.removeFirst().run();
    assertTrue(aggregation.snapshot().isEmpty());
    // The next merge is still evaluated.
    aggregation.onReduce(HITS, max(9), PipelineTree.EMPTY, true, List.of());
    assertEquals(1, tasks.size());
    tasks.removeFirst().run();
    assertEquals(
        List.of(ExprValueUtils.tupleValue(Map.of("twice", 18D))),
        aggregation.snapshot().orElseThrow().rows());
  }

  @Test
  void aRunningResultHasAtMostTheRowsTheFinalResultCan() {
    List<Runnable> tasks = new ArrayList<>();
    StateStore store = new StateStore(1);
    // The steps return each merge row three times.
    ResidualPlan residual =
        new ResidualPlan(
            context -> store.enumerable().concat(store.enumerable()).concat(store.enumerable()),
            store,
            rowType("m", SqlTypeName.DOUBLE));
    residual.bind(DataContexts.EMPTY);
    PartialAggregation aggregation =
        new PartialAggregation(5, 100, rowType("m", SqlTypeName.DOUBLE), residual, tasks::add, 2);
    aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {maxValue(aggs)}));

    aggregation.onReduce(HITS, max(7), PipelineTree.EMPTY, true, List.of());
    tasks.removeFirst().run();
    assertEquals(2, aggregation.snapshot().orElseThrow().rows().size());
  }

  private PartialAggregation residualOf(
      StateStore store, Bindable<Object> steps, Consumer<Runnable> evaluator) {
    ResidualPlan residual = new ResidualPlan(steps, store, rowType("twice", SqlTypeName.DOUBLE));
    residual.bind(DataContexts.EMPTY);
    PartialAggregation aggregation =
        new PartialAggregation(5, 100, rowType("m", SqlTypeName.DOUBLE), residual, evaluator, 100);
    aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {maxValue(aggs)}));
    return aggregation;
  }

  private static PartialAggregation maxOf() {
    return new PartialAggregation(5, 100, rowType("m", SqlTypeName.DOUBLE));
  }

  private static PartialAggregation termsOf(int maxBuckets) {
    PartialAggregation aggregation =
        new PartialAggregation(5, maxBuckets, rowType("k", SqlTypeName.VARCHAR));
    aggregation.rootRows(
        (hits, aggs) ->
            ((StringTerms) aggs.asList().get(0))
                .getBuckets().stream().map(b -> new Object[] {b.getKeyAsString()}).toList());
    return aggregation;
  }

  private static double cell(PartialAggregation aggregation) {
    return aggregation.snapshot().orElseThrow().rows().get(0).tupleValue().get("m").doubleValue();
  }

  private static double maxValue(InternalAggregations aggs) {
    return ((InternalMax) aggs.asList().get(0)).getValue();
  }

  private static RelDataType rowType(String name, SqlTypeName type) {
    RelDataTypeFactory factory = new JavaTypeFactoryImpl();
    return factory.builder().add(name, factory.createSqlType(type)).build();
  }

  private static InternalAggregations max(double value) {
    return InternalAggregations.from(
        List.of(new InternalMax("m", value, DocValueFormat.RAW, null)));
  }

  private static InternalAggregations terms(int size, String... keys) {
    List<StringTerms.Bucket> buckets =
        java.util.Arrays.stream(keys)
            .map(
                key ->
                    new StringTerms.Bucket(
                        new BytesRef(key),
                        1,
                        InternalAggregations.EMPTY,
                        false,
                        0,
                        DocValueFormat.RAW))
            .toList();
    StringTerms terms =
        new StringTerms(
            "k",
            BucketOrder.key(true),
            BucketOrder.key(true),
            null,
            DocValueFormat.RAW,
            size,
            false,
            0,
            buckets,
            0,
            new BucketCountThresholds(1, 0, size, size));
    return InternalAggregations.from(List.of(terms));
  }
}
