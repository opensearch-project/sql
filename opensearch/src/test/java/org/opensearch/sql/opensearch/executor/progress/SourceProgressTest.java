/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor.progress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.lucene.search.TotalHits;
import org.junit.jupiter.api.Test;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchShard;
import org.opensearch.action.search.SearchTask;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.bucket.composite.InternalComposite;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.sql.executor.Warning;

class SourceProgressTest {

  private static final double DELTA = 1e-9;

  @Test
  void singleRequest_reportsFinishedShardsThenOne() {
    SourceProgress progress = new SourceProgress();
    SourceProgress.ShardListener listener = listenerOf(progress, plainSearch());

    listener.onListShards(shards(3), shards(1), null, false);
    assertEquals(0.25D, progress.fractionDone(), DELTA);
    listener.onQueryResult(0);
    listener.onQueryFailure(1, null, new RuntimeException());
    assertEquals(0.75D, progress.fractionDone(), DELTA);

    respond(hitsResponse(4, 4, TotalHits.Relation.EQUAL_TO));
    assertEquals(1D, progress.fractionDone(), DELTA);
  }

  @Test
  void finishedShardsNeverExceedTotal() {
    SourceProgress progress = new SourceProgress();
    SourceProgress.ShardListener listener = listenerOf(progress, plainSearch());
    listener.onListShards(shards(1), List.of(), null, false);
    listener.onQueryResult(0);
    listener.onQueryResult(0);
    assertEquals(1D, progress.fractionDone(), DELTA);
  }

  @Test
  void pitPaging_readsUnitsOverExactTotal() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    SourceProgress.ShardListener first = listenerOf(progress, pitSearch());
    first.onListShards(shards(2), List.of(), null, false);
    first.onQueryResult(0);
    // The first page is 10 of at most 100 rows, half of its shards have finished.
    assertEquals(0.05D, progress.fractionDone(), DELTA);

    respond(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    assertEquals(0.25D, progress.fractionDone(), DELTA);

    SourceProgress.ShardListener second = listenerOf(progress, pitSearch());
    second.onListShards(shards(2), List.of(), null, false);
    second.onQueryResult(0);
    assertEquals(0.375D, progress.fractionDone(), DELTA);

    respond(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    assertEquals(0.5D, progress.fractionDone(), DELTA);
  }

  @Test
  void pitPaging_estimateIsCappedByRowLimit() {
    SourceProgress progress = new SourceProgress();
    progress.start(20);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(10, 1_000, TotalHits.Relation.EQUAL_TO));
    assertEquals(0.5D, progress.fractionDone(), DELTA);
  }

  @Test
  void pitPaging_lowerBoundTotalGrowsWithUnitsRead() {
    SourceProgress progress = new SourceProgress();
    progress.start(1_000_000);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(5, 10, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
    assertEquals(0.5D, progress.fractionDone(), DELTA);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(5, 10, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
    // The lower bound is reached, so the estimate is one page beyond what was read.
    assertEquals(10D / 15D, progress.fractionDone(), DELTA);
  }

  @Test
  void compositePaging_readsBucketDocCountsAndIgnoresRowLimit() {
    SourceProgress progress = new SourceProgress();
    progress.start(1);
    listenerOf(progress, compositeSearch());
    respond(compositeResponse(100, 30L, 10L));
    assertEquals(0.4D, progress.fractionDone(), DELTA);
  }

  @Test
  void compositeFirstPage_reportsShardsScaledByPageShare() {
    SourceProgress progress = new SourceProgress();
    progress.start(4);
    SourceProgress.ShardListener listener = listenerOf(progress, compositeSearch());
    listener.onListShards(shards(2), List.of(), null, false);
    listener.onQueryResult(0);
    // Composite pages default to 10 buckets, which covers the 4-row limit.
    assertEquals(0.5D, progress.fractionDone(), DELTA);
  }

  @Test
  void firstPageOfUnknownSize_reportsZero() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    SourceProgress.ShardListener listener =
        listenerOf(
            progress,
            new SearchRequest()
                .source(
                    new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder("pit"))));
    listener.onListShards(shards(1), List.of(), null, false);
    listener.onQueryResult(0);
    assertEquals(0D, progress.fractionDone(), DELTA);
  }

  @Test
  void start_beginsFreshPassUnlessComplete() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    assertEquals(0.25D, progress.fractionDone(), DELTA);

    progress.start(100);
    assertEquals(0D, progress.fractionDone(), DELTA);

    progress.complete();
    progress.start(100);
    assertEquals(1D, progress.fractionDone(), DELTA);
  }

  @Test
  void track_keepsDefaultPitCountWithRowLimitOnFirstPageOnly() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    SearchRequest first = pitSearch();
    listenerOf(progress, first);
    SearchRequest trackedFirst = lastTracked.request();
    assertEquals(10_000, trackedFirst.source().trackTotalHitsUpTo().intValue());
    assertNull(first.source().trackTotalHitsUpTo(), "the scan's own builder is not changed");

    respond(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    SearchRequest second = pitSearch();
    assertSame(second.source(), progress.track(second).request().source());
    assertNull(new SourceProgress().track(plainSearch()).request().source().trackTotalHitsUpTo());
  }

  @Test
  void track_countsCompositeTotalExactly() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    assertEquals(
        Integer.MAX_VALUE,
        progress.track(compositeSearch()).request().source().trackTotalHitsUpTo().intValue());
  }

  @Test
  void exactTotal_isKeptWhenLaterPagesReportLowerBound() {
    SourceProgress progress = new SourceProgress();
    progress.start(1_000_000);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    listenerOf(progress, pitSearch());
    respond(hitsResponse(10, 10, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
    assertEquals(0.5D, progress.fractionDone(), DELTA);
  }

  @Test
  void pitTotalAtRowLimit_isExactForProgress() {
    SourceProgress progress = new SourceProgress();
    progress.start(20);
    listenerOf(progress, pitSearch());
    respond(hitsResponse(10, 20, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
    assertEquals(0.5D, progress.fractionDone(), DELTA);
  }

  @Test
  void track_countsUnboundedPitTotalExactly() {
    SourceProgress progress = new SourceProgress();
    progress.start(Integer.MAX_VALUE);
    assertEquals(
        Integer.MAX_VALUE,
        progress.track(pitSearch()).request().source().trackTotalHitsUpTo().intValue());
  }

  @Test
  void lateResponseOfEarlierPass_doesNotChangeCurrentPass() {
    SourceProgress progress = new SourceProgress();
    progress.start(100);
    listenerOf(progress, pitSearch());
    SourceProgress.Tracked earlier = lastTracked;
    progress.start(100);
    earlier.onResponse(hitsResponse(10, 40, TotalHits.Relation.EQUAL_TO));
    assertEquals(0D, progress.fractionDone(), DELTA);
    // The new pass still treats its first request as the first page.
    assertEquals(
        10_000, progress.track(pitSearch()).request().source().trackTotalHitsUpTo().intValue());
  }

  @Test
  void track_keepsSearchPipeline() {
    SearchRequest request = plainSearch().pipeline("my_pipeline");
    assertEquals("my_pipeline", new SourceProgress().track(request).request().pipeline());
  }

  @Test
  void complete_reportsOne() {
    SourceProgress progress = new SourceProgress();
    listenerOf(progress, pitSearch());
    progress.complete();
    assertEquals(1D, progress.fractionDone(), DELTA);
  }

  @Test
  void track_returnsCopyAndLeavesOtherTasksUntouched() {
    SourceProgress progress = new SourceProgress();
    SearchRequest original = plainSearch();
    SearchRequest tracked = progress.track(original).request();
    assertNotSame(original, tracked);
    assertSame(original.source(), tracked.source());
    SearchTask untracked =
        original.createTask(1L, "transport", "search", TaskId.EMPTY_TASK_ID, null);
    assertNotSame(SourceProgress.ShardListener.class, untracked.getProgressListener().getClass());
  }

  @Test
  void singleAggregation_mergesEarlyAndKeepsEachReduce() {
    SourceProgress progress = new SourceProgress();
    PartialAggregation aggregation = new PartialAggregation(5, 100, maxRowType());
    aggregation.rootRows(
        (hits, aggs) ->
            List.<Object[]>of(new Object[] {((InternalMax) aggs.asList().get(0)).getValue()}));
    progress.reduceInto(aggregation);

    SourceProgress.ShardListener listener = listenerOf(progress, maxSearch());
    assertEquals(5, lastTracked.request().getBatchedReduceSize());

    listener.onPartialReduce(shards(5), HITS, max(3), 1);
    assertEquals(3D, firstCell(aggregation));
    listener.onFinalReduce(shards(10), HITS, max(8), 2);
    assertEquals(8D, firstCell(aggregation));
  }

  @Test
  void singleAggregation_warnsOnceAShardHasNoCopyOrFails() {
    SourceProgress progress = new SourceProgress();
    PartialAggregation aggregation = new PartialAggregation(5, 100, maxRowType());
    aggregation.rootRows(
        (hits, aggs) ->
            List.<Object[]>of(new Object[] {((InternalMax) aggs.asList().get(0)).getValue()}));
    progress.reduceInto(aggregation);
    SourceProgress.ShardListener listener = listenerOf(progress, maxSearch());
    listener.onListShards(shards(4), List.of(), null, false);

    listener.onPartialReduce(shards(2), HITS, max(3), 1);
    assertTrue(aggregation.snapshot().orElseThrow().warnings().isEmpty());

    listener.onQueryFailure(3, null, new RuntimeException("no shard available"));
    listener.onPartialReduce(shards(3), HITS, max(5), 2);
    List<Warning> warnings = aggregation.snapshot().orElseThrow().warnings();
    assertEquals(1, warnings.size());
    assertEquals(Warning.TYPE_PARTIAL_RESULT, warnings.get(0).getType());
    assertEquals(
        "Results are partial: 1 of 4 shards did not return data.", warnings.get(0).getMessage());
  }

  @Test
  void otherSearches_keepTheDefaultMergeAndNoReduce() {
    for (SearchRequest request : List.of(plainSearch(), pitSearch(), compositeSearch())) {
      SourceProgress progress = new SourceProgress();
      PartialAggregation aggregation = new PartialAggregation(5, 100, maxRowType());
      aggregation.rootRows((hits, aggs) -> List.<Object[]>of(new Object[] {1D}));
      progress.reduceInto(aggregation);

      SourceProgress.ShardListener listener = listenerOf(progress, request);
      assertEquals(
          SearchRequest.DEFAULT_BATCHED_REDUCE_SIZE, lastTracked.request().getBatchedReduceSize());
      listener.onPartialReduce(shards(5), HITS, max(3), 1);
      assertTrue(aggregation.snapshot().isEmpty());
    }
  }

  @Test
  void singleAggregationWithoutReduceInto_keepsTheDefaultMerge() {
    listenerOf(new SourceProgress(), maxSearch());
    assertEquals(
        SearchRequest.DEFAULT_BATCHED_REDUCE_SIZE, lastTracked.request().getBatchedReduceSize());
  }

  private static final TotalHits HITS = new TotalHits(10, TotalHits.Relation.EQUAL_TO);

  private static double firstCell(PartialAggregation aggregation) {
    return aggregation.snapshot().orElseThrow().rows().get(0).tupleValue().get("m").doubleValue();
  }

  private static SearchRequest maxSearch() {
    return new SearchRequest("test")
        .source(
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.max("m").field("n")));
  }

  private static InternalAggregations max(double value) {
    return InternalAggregations.from(
        List.of(new InternalMax("m", value, DocValueFormat.RAW, null)));
  }

  private static RelDataType maxRowType() {
    RelDataTypeFactory factory = new JavaTypeFactoryImpl();
    return factory.builder().add("m", factory.createSqlType(SqlTypeName.DOUBLE)).build();
  }

  private SourceProgress.Tracked lastTracked;

  private SourceProgress.ShardListener listenerOf(SourceProgress progress, SearchRequest request) {
    lastTracked = progress.track(request);
    SearchTask task =
        lastTracked
            .request()
            .createTask(1L, "transport", "search", TaskId.EMPTY_TASK_ID, Collections.emptyMap());
    return (SourceProgress.ShardListener) task.getProgressListener();
  }

  private void respond(SearchResponse response) {
    lastTracked.onResponse(response);
  }

  private static List<SearchShard> shards(int count) {
    return Collections.nCopies(count, mock(SearchShard.class));
  }

  private static SearchRequest plainSearch() {
    return new SearchRequest("test").source(new SearchSourceBuilder());
  }

  private static SearchRequest pitSearch() {
    return new SearchRequest()
        .source(
            new SearchSourceBuilder().size(10).pointInTimeBuilder(new PointInTimeBuilder("pit")));
  }

  private static SearchRequest compositeSearch() {
    return new SearchRequest("test")
        .source(
            new SearchSourceBuilder()
                .size(0)
                .aggregation(
                    AggregationBuilders.composite(
                        "composite", List.of(new TermsValuesSourceBuilder("k").field("k")))));
  }

  private static SearchResponse hitsResponse(
      int pageSize, long total, TotalHits.Relation relation) {
    SearchHit[] hits = new SearchHit[pageSize];
    for (int i = 0; i < pageSize; i++) {
      hits[i] = new SearchHit(i);
    }
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits()).thenReturn(new SearchHits(hits, new TotalHits(total, relation), 1F));
    return response;
  }

  private static SearchResponse compositeResponse(long total, long... docCounts) {
    return compositeResponse(total, TotalHits.Relation.EQUAL_TO, docCounts);
  }

  private static SearchResponse compositeResponse(
      long total, TotalHits.Relation relation, long... docCounts) {
    List<InternalComposite.InternalBucket> buckets =
        java.util.Arrays.stream(docCounts)
            .mapToObj(
                count -> {
                  InternalComposite.InternalBucket bucket =
                      mock(InternalComposite.InternalBucket.class);
                  when(bucket.getDocCount()).thenReturn(count);
                  return bucket;
                })
            .toList();
    InternalComposite composite = mock(InternalComposite.class);
    when(composite.getBuckets()).thenReturn(buckets);
    SearchResponse response = mock(SearchResponse.class);
    when(response.getAggregations()).thenReturn(new Aggregations(List.of(composite)));
    when(response.getHits())
        .thenReturn(new SearchHits(new SearchHit[0], new TotalHits(total, relation), 0F));
    return response;
  }
}
