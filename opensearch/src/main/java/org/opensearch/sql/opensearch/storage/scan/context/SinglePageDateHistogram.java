/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan.context;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.Optional;
import java.util.OptionalLong;
import org.opensearch.common.time.DateFormatter;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.ConstantScoreQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;

/**
 * Whether a composite aggregation grouped only by a date histogram is sure to fit in one page: the
 * query bounds the histogram's field on both sides, and the buckets between the bounds are fewer
 * than the page size. Such a composite can be sent as a plain {@code date_histogram}, which returns
 * the same buckets in one search whose shard results OpenSearch can merge as they arrive.
 */
public final class SinglePageDateHistogram {

  private static final String DEFAULT_DATE_FORMAT = "strict_date_optional_time||epoch_millis";
  // A time zone, an offset or a shorter calendar unit (a DST day) can add a bucket at either end.
  private static final long EDGE_BUCKETS = 2;

  private SinglePageDateHistogram() {}

  public static boolean fits(SearchSourceBuilder source) {
    if (source == null || source.aggregations() == null) {
      return false;
    }
    Collection<AggregationBuilder> roots = source.aggregations().getAggregatorFactories();
    if (roots.size() != 1
        || !source.aggregations().getPipelineAggregatorFactories().isEmpty()
        || !(roots.iterator().next() instanceof CompositeAggregationBuilder composite)
        || composite.sources().size() != 1
        || !(composite.sources().getFirst() instanceof DateHistogramValuesSourceBuilder histogram)
        || histogram.field() == null
        || histogram.script() != null
        || histogram.missingBucket()
        || histogram.order() == SortOrder.DESC) {
      return false;
    }
    OptionalLong interval = intervalMillis(histogram);
    if (interval.isEmpty() || interval.getAsLong() <= 0) {
      return false;
    }
    Bounds bounds = new Bounds();
    collect(source.query(), histogram.field(), bounds);
    if (bounds.from == null || bounds.to == null || bounds.to < bounds.from) {
      return false;
    }
    long buckets = (bounds.to - bounds.from) / interval.getAsLong() + EDGE_BUCKETS;
    return buckets <= composite.size();
  }

  private static OptionalLong intervalMillis(DateHistogramValuesSourceBuilder histogram) {
    for (IntervalSupplier supplier :
        new IntervalSupplier[] {histogram::getIntervalAsFixed, histogram::getIntervalAsCalendar}) {
      try {
        return OptionalLong.of(supplier.get().estimateMillis());
      } catch (IllegalArgumentException | IllegalStateException ignored) {
        // Not this kind of interval.
      }
    }
    return OptionalLong.empty();
  }

  /** The tightest bounds on the field among the clauses every matching document satisfies. */
  private static void collect(QueryBuilder query, String field, Bounds bounds) {
    if (query instanceof BoolQueryBuilder bool) {
      bool.must().forEach(q -> collect(q, field, bounds));
      bool.filter().forEach(q -> collect(q, field, bounds));
    } else if (query instanceof ConstantScoreQueryBuilder constant) {
      collect(constant.innerQuery(), field, bounds);
    } else if (query instanceof RangeQueryBuilder range && field.equals(range.fieldName())) {
      millis(range, range.from())
          .ifPresent(
              from -> bounds.from = bounds.from == null ? from : Math.max(bounds.from, from));
      millis(range, range.to())
          .ifPresent(to -> bounds.to = bounds.to == null ? to : Math.min(bounds.to, to));
    }
  }

  private static Optional<Long> millis(RangeQueryBuilder range, Object value) {
    if (value instanceof Number number) {
      return Optional.of(number.longValue());
    }
    if (!(value instanceof String text)) {
      return Optional.empty();
    }
    try {
      ZoneId zone = range.timeZone() == null ? ZoneOffset.UTC : ZoneId.of(range.timeZone());
      String format = range.format() == null ? DEFAULT_DATE_FORMAT : range.format();
      return Optional.of(DateFormatter.forPattern(format).withZone(zone).parseMillis(text));
    } catch (RuntimeException e) {
      // Date math such as "now-15m", or a value the format does not parse.
      return Optional.empty();
    }
  }

  private static final class Bounds {
    private Long from;
    private Long to;
  }

  @FunctionalInterface
  private interface IntervalSupplier {
    DateHistogramInterval get();
  }
}
