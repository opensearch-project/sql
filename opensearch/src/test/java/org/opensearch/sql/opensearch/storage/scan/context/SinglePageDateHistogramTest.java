/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan.context;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;

class SinglePageDateHistogramTest {

  private static final String DAY_ONE = "2026-11-01T00:00:00.000Z";
  // 30 days, so 30 or 31 daily buckets.
  private static final String DAY_THIRTY = "2026-12-01T00:00:00.000Z";

  @Test
  void fitsWhenTheRangeHasFewerBucketsThanThePage() {
    assertTrue(SinglePageDateHistogram.fits(search(range(DAY_ONE, DAY_THIRTY), daily(), 100)));
    assertTrue(SinglePageDateHistogram.fits(search(range(DAY_ONE, DAY_THIRTY), daily(), 32)));
    assertFalse(SinglePageDateHistogram.fits(search(range(DAY_ONE, DAY_THIRTY), daily(), 31)));
  }

  @Test
  void usesTheTightestBoundsInTheConjunction() {
    QueryBuilder query =
        QueryBuilders.boolQuery()
            .must(range("2026-01-01T00:00:00.000Z", DAY_THIRTY))
            .filter(QueryBuilders.boolQuery().must(range(DAY_ONE, "2027-01-01T00:00:00.000Z")))
            .must(QueryBuilders.termQuery("k", "a"));
    assertTrue(SinglePageDateHistogram.fits(search(query, daily(), 32)));
  }

  @Test
  void needsBothBoundsOnTheHistogramField() {
    assertFalse(SinglePageDateHistogram.fits(search(null, daily(), 100)));
    assertFalse(
        SinglePageDateHistogram.fits(
            search(QueryBuilders.rangeQuery("t").gte(DAY_ONE).format("date_time"), daily(), 100)));
    assertFalse(
        SinglePageDateHistogram.fits(
            search(
                QueryBuilders.rangeQuery("other").gte(DAY_ONE).lte(DAY_THIRTY).format("date_time"),
                daily(),
                100)));
    // A bound that only some documents must meet does not bound the buckets.
    assertFalse(
        SinglePageDateHistogram.fits(
            search(QueryBuilders.boolQuery().should(range(DAY_ONE, DAY_THIRTY)), daily(), 100)));
    // Date math is not resolved.
    assertFalse(
        SinglePageDateHistogram.fits(
            search(QueryBuilders.rangeQuery("t").gte("now-30d").lte("now"), daily(), 100)));
  }

  @Test
  void acceptsEpochMillisAndCalendarIntervals() {
    long start = 1_700_000_000_000L;
    QueryBuilder millis = QueryBuilders.rangeQuery("t").gte(start).lte(start + 86_400_000L * 30);
    assertTrue(SinglePageDateHistogram.fits(search(millis, daily(), 100)));
    DateHistogramValuesSourceBuilder weekly =
        new DateHistogramValuesSourceBuilder("w")
            .field("t")
            .calendarInterval(DateHistogramInterval.WEEK);
    assertTrue(SinglePageDateHistogram.fits(search(range(DAY_ONE, DAY_THIRTY), weekly, 10)));
  }

  @Test
  void onlyACompositeGroupedByOneAscendingDateHistogramWithoutNulls() {
    QueryBuilder query = range(DAY_ONE, DAY_THIRTY);
    assertFalse(
        SinglePageDateHistogram.fits(
            search(query, List.of(daily(), new TermsValuesSourceBuilder("k").field("k")), 100)));
    assertFalse(SinglePageDateHistogram.fits(search(query, daily().missingBucket(true), 100)));
    assertFalse(SinglePageDateHistogram.fits(search(query, daily().order(SortOrder.DESC), 100)));
    assertFalse(
        SinglePageDateHistogram.fits(
            new SearchSourceBuilder()
                .query(query)
                .aggregation(
                    AggregationBuilders.dateHistogram("d")
                        .field("t")
                        .fixedInterval(DateHistogramInterval.DAY))));
    assertFalse(SinglePageDateHistogram.fits(new SearchSourceBuilder().query(query)));
  }

  private static QueryBuilder range(String from, String to) {
    return QueryBuilders.rangeQuery("t").gte(from).lte(to).format("date_time");
  }

  private static DateHistogramValuesSourceBuilder daily() {
    return new DateHistogramValuesSourceBuilder("day")
        .field("t")
        .fixedInterval(DateHistogramInterval.DAY);
  }

  private static SearchSourceBuilder search(
      QueryBuilder query, CompositeValuesSourceBuilder<?> source, int size) {
    return search(query, List.of(source), size);
  }

  private static SearchSourceBuilder search(
      QueryBuilder query, List<CompositeValuesSourceBuilder<?>> sources, int size) {
    return new SearchSourceBuilder()
        .query(query)
        .aggregation(AggregationBuilders.composite("composite_buckets", sources).size(size));
  }
}
