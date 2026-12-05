/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Holder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Test;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.opensearch.sql.data.type.ExprType;
import org.opensearch.sql.expression.function.PPLBuiltinOperators;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType;
import org.opensearch.sql.opensearch.data.type.OpenSearchDataType.MappingType;
import org.opensearch.sql.opensearch.request.AggregateAnalyzer.ExpressionNotAnalyzableException;
import org.opensearch.sql.opensearch.response.agg.ArgMaxMinParser;
import org.opensearch.sql.opensearch.response.agg.BucketAggregationParser;
import org.opensearch.sql.opensearch.response.agg.CheckedLongSumParser;
import org.opensearch.sql.opensearch.response.agg.FilterParser;
import org.opensearch.sql.opensearch.response.agg.MetricParserHelper;
import org.opensearch.sql.opensearch.response.agg.NoBucketAggregationParser;
import org.opensearch.sql.opensearch.response.agg.OpenSearchAggregationResponseParser;
import org.opensearch.sql.opensearch.response.agg.SingleValueParser;
import org.opensearch.sql.opensearch.response.agg.StatsParser;
import org.opensearch.sql.opensearch.response.agg.TopHitsParser;

class AggregateAnalyzerTest {
  private static final int BUCKET_SIZE = 1000;
  private final RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
  private final List<String> schema = List.of("a", "b", "c", "d");
  private final RelDataType rowType =
      typeFactory.createStructType(
          ImmutableList.of(
              typeFactory.createSqlType(SqlTypeName.INTEGER),
              typeFactory.createSqlType(SqlTypeName.VARCHAR),
              typeFactory.createSqlType(SqlTypeName.VARCHAR),
              typeFactory.createSqlType(SqlTypeName.BOOLEAN)),
          schema);
  final Map<String, ExprType> fieldTypes =
      Map.of(
          "a",
          OpenSearchDataType.of(MappingType.Integer),
          "b",
          OpenSearchDataType.of(
              MappingType.Text, Map.of("fields", Map.of("keyword", Map.of("type", "keyword")))),
          "c",
          OpenSearchDataType.of(MappingType.Text), // Text without keyword cannot be push down
          "d",
          OpenSearchDataType.of(MappingType.Boolean)); // Boolean field for script filter test

  @Test
  void analyze_aggCall_simple() throws ExpressionNotAnalyzableException {
    AggregateCall countCall =
        AggregateCall.create(
            SqlStdOperatorTable.COUNT,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "cnt");
    AggregateCall avgCall =
        AggregateCall.create(
            SqlStdOperatorTable.AVG,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "avg");
    AggregateCall sumCall =
        AggregateCall.create(
            SqlStdOperatorTable.SUM,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "sum");
    AggregateCall minCall =
        AggregateCall.create(
            SqlStdOperatorTable.MIN,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "min");
    AggregateCall maxCall =
        AggregateCall.create(
            SqlStdOperatorTable.MAX,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "max");

    List<String> outputFields = List.of("cnt", "avg", "sum", "min", "max");
    Aggregate aggregate =
        createMockAggregate(
            List.of(countCall, avgCall, sumCall, minCall, maxCall), ImmutableBitSet.of());
    Project project = createMockProject(List.of(0));
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, project, outputFields, helper);
    assertEquals(
        "[{\"cnt\":{\"value_count\":{\"field\":\"_index\"}}},"
            + " {\"avg\":{\"avg\":{\"field\":\"a\"}}},"
            + " {\"sum\":{\"sum\":{\"field\":\"a\"}}},"
            + " {\"min\":{\"min\":{\"field\":\"a\"}}},"
            + " {\"max\":{\"max\":{\"field\":\"a\"}}}]",
        result.getLeft().toString());
    assertInstanceOf(NoBucketAggregationParser.class, result.getRight());
    MetricParserHelper metricsParser =
        ((NoBucketAggregationParser) result.getRight()).getMetricsParser();
    assertEquals(5, metricsParser.getMetricParserMap().size());
    metricsParser
        .getMetricParserMap()
        .forEach(
            (k, v) -> {
              assertTrue(outputFields.contains(k));
              assertInstanceOf(SingleValueParser.class, v);
            });
  }

  @Test
  void analyze_checkedLongSum() throws ExpressionNotAnalyzableException {
    AggregateCall checkedLongSumCall =
        AggregateCall.create(
            PPLBuiltinOperators.CHECKED_LONG_SUM,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.BIGINT),
            "checked_sum");
    Aggregate aggregate = createMockAggregate(List.of(checkedLongSumCall), ImmutableBitSet.of());
    Project project = createMockProject(List.of(0));
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);

    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, project, List.of("checked_sum"), helper);

    SumAggregationBuilder builder =
        assertInstanceOf(SumAggregationBuilder.class, result.getLeft().getFirst());
    assertEquals("a", builder.field());
    NoBucketAggregationParser parser =
        assertInstanceOf(NoBucketAggregationParser.class, result.getRight());
    assertInstanceOf(
        CheckedLongSumParser.class,
        parser.getMetricsParser().getMetricParserMap().get("checked_sum"));
  }

  @Test
  void analyze_checkedLongSumExpressionUsesNativeScriptedSum()
      throws ExpressionNotAnalyzableException {
    buildAggregation("checked_sum")
        .withAggCall(
            b ->
                b.aggregateCall(
                        PPLBuiltinOperators.CHECKED_LONG_SUM,
                        b.call(SqlStdOperatorTable.PLUS, b.field("a"), b.literal(1)))
                    .as("checked_sum"))
        .expectDslTemplate("[{\"checked_sum\":{\"sum\":{\"script\":*}}}]")
        .expectResponseParser(
            new MetricParserHelper(List.of(new CheckedLongSumParser("checked_sum"))))
        .verify();
  }

  @Test
  void analyze_bigintAvgUsesNativeField() throws ExpressionNotAnalyzableException {
    buildAggregation("avg")
        .withAggCall(b -> b.aggregateCall(PPLBuiltinOperators.BIGINT_AVG, b.field("a")).as("avg"))
        .expectDslQuery("[{\"avg\":{\"avg\":{\"field\":\"a\"}}}]")
        .expectResponseParser(new MetricParserHelper(List.of(new SingleValueParser("avg"))))
        .verify();
  }

  @Test
  void analyze_aggCall_extended() throws ExpressionNotAnalyzableException {
    AggregateCall varSampCall =
        AggregateCall.create(
            SqlStdOperatorTable.VAR_SAMP,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "var_samp");
    AggregateCall varPopCall =
        AggregateCall.create(
            SqlStdOperatorTable.VAR_POP,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "var_pop");
    AggregateCall stddevSampCall =
        AggregateCall.create(
            SqlStdOperatorTable.STDDEV_SAMP,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "stddev_samp");
    AggregateCall stddevPopCall =
        AggregateCall.create(
            SqlStdOperatorTable.STDDEV_SAMP,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(0),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "stddev_pop");
    List<String> outputFields = List.of("var_samp", "var_pop", "stddev_samp", "stddev_pop");
    Aggregate aggregate =
        createMockAggregate(
            List.of(varSampCall, varPopCall, stddevSampCall, stddevPopCall), ImmutableBitSet.of());
    Project project = createMockProject(List.of(0));
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, project, outputFields, helper);
    assertEquals(
        "[{\"var_samp\":{\"extended_stats\":{\"field\":\"a\",\"sigma\":2.0}}},"
            + " {\"var_pop\":{\"extended_stats\":{\"field\":\"a\",\"sigma\":2.0}}},"
            + " {\"stddev_samp\":{\"extended_stats\":{\"field\":\"a\",\"sigma\":2.0}}},"
            + " {\"stddev_pop\":{\"extended_stats\":{\"field\":\"a\",\"sigma\":2.0}}}]",
        result.getLeft().toString());
    assertInstanceOf(NoBucketAggregationParser.class, result.getRight());
    MetricParserHelper metricsParser =
        ((NoBucketAggregationParser) result.getRight()).getMetricsParser();
    assertEquals(4, metricsParser.getMetricParserMap().size());
    metricsParser
        .getMetricParserMap()
        .forEach(
            (k, v) -> {
              assertTrue(outputFields.contains(k));
              assertInstanceOf(StatsParser.class, v);
            });
  }

  @Test
  void analyze_groupBy() throws ExpressionNotAnalyzableException {
    AggregateCall aggCall =
        AggregateCall.create(
            SqlStdOperatorTable.COUNT,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "cnt");
    List<String> outputFields = List.of("a", "b", "cnt");
    Aggregate aggregate = createMockAggregate(List.of(aggCall), ImmutableBitSet.of(0, 1));
    Project project = createMockProject(List.of(0, 1));
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, project, outputFields, helper);

    assertEquals(
        "[{\"composite_buckets\":{\"composite\":{\"size\":1000,\"sources\":["
            + "{\"a\":{\"terms\":{\"field\":\"a\",\"missing_bucket\":true,\"missing_order\":\"first\",\"order\":\"asc\"}}},"
            + "{\"b\":{\"terms\":{\"field\":\"b.keyword\",\"missing_bucket\":true,\"missing_order\":\"first\",\"order\":\"asc\"}}}]}}}]",
        result.getLeft().toString());
    assertInstanceOf(BucketAggregationParser.class, result.getRight());
    assertInstanceOf(BucketAggregationParser.class, result.getRight());
    MetricParserHelper metricsParser =
        ((BucketAggregationParser) result.getRight()).getMetricsParser();
    assertEquals(1, metricsParser.getMetricParserMap().size());
    metricsParser
        .getMetricParserMap()
        .forEach(
            (k, v) -> {
              assertTrue(outputFields.contains(k));
              assertInstanceOf(SingleValueParser.class, v);
            });
  }

  @Test
  void analyze_aggCall_TextWithoutKeyword_countPushesDownAsScript()
      throws ExpressionNotAnalyzableException {
    // count(FIELD) on a text field with no .keyword sub-field must not fall back to an
    // unbounded client-side scan. The metric aggregation is built with a script value source
    // that reads the value from _source, matching the pattern used by TermQuery/LikeQuery.
    Hook.CURRENT_TIME.addThread((Consumer<Holder<Long>>) h -> h.set(0L));

    SchemaPlus root = Frameworks.createRootSchema(true);
    root.add(
        "test",
        new AbstractTable() {
          @Override
          public RelDataType getRowType(RelDataTypeFactory tf) {
            return rowType;
          }
        });
    RelBuilder rb =
        RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(root).build()).scan("test");

    AggregateCall aggCall =
        AggregateCall.create(
            SqlStdOperatorTable.COUNT,
            false,
            false,
            false,
            ImmutableList.of(),
            // arg #2 in the row type is `c` — text without .keyword sub-field
            ImmutableList.of(2),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.BIGINT),
            "cnt");

    RelNode rel = rb.aggregate(rb.groupKey(), List.of(aggCall)).build();
    Aggregate aggregate = (Aggregate) rel;

    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(
            rowType, fieldTypes, aggregate.getCluster(), true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, null, List.of("cnt"), helper);

    String dsl = result.getLeft().toString();
    // The value_count metric must use a script value source (not a raw field) on `c`.
    assertTrue(
        dsl.contains("\"cnt\":{\"value_count\":{\"script\":{"),
        "expected value_count metric on 'c' to use a script, but got: " + dsl);
    assertTrue(
        dsl.contains("\"lang\":\"opensearch_compounded_script\""),
        "expected compounded script lang, but got: " + dsl);
    assertTrue(
        dsl.contains("\"DIGESTS\":[\"c\"]"),
        "expected script to reference field 'c' via DIGESTS, but got: " + dsl);
  }

  @Test
  void analyze_groupBy_TextWithoutKeyword() throws ExpressionNotAnalyzableException {
    // Grouping by a text field with no .keyword sub-field must not fall back to an unbounded
    // client-side scan. Instead, the composite terms bucket is built with a script value source
    // that reads the field from _source, matching the pattern used by TermQuery/LikeQuery.
    Hook.CURRENT_TIME.addThread((Consumer<Holder<Long>>) h -> h.set(0L));

    SchemaPlus root = Frameworks.createRootSchema(true);
    root.add(
        "test",
        new AbstractTable() {
          @Override
          public RelDataType getRowType(RelDataTypeFactory tf) {
            return rowType;
          }
        });
    RelBuilder rb =
        RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(root).build()).scan("test");

    AggregateCall aggCall =
        AggregateCall.create(
            SqlStdOperatorTable.COUNT,
            false,
            false,
            false,
            ImmutableList.of(),
            ImmutableList.of(),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "cnt");

    RelNode rel = rb.aggregate(rb.groupKey(ImmutableBitSet.of(2)), List.of(aggCall)).build();
    Aggregate aggregate = (Aggregate) rel;
    Project project = null;

    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(
            rowType, fieldTypes, aggregate.getCluster(), true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(aggregate, project, List.of("c", "cnt"), helper);

    String dsl = result.getLeft().toString();
    // Composite bucket for `c` must use a script value source (not a raw field).
    assertTrue(
        dsl.contains(
            "\"composite_buckets\":{\"composite\":{\"size\":1000,\"sources\":["
                + "{\"c\":{\"terms\":{\"script\":{"),
        "expected composite terms bucket on 'c' to use a script, but got: " + dsl);
    // The script must be tagged as a Calcite compounded script and reference the `c` field.
    assertTrue(
        dsl.contains("\"lang\":\"opensearch_compounded_script\""),
        "expected compounded script lang, but got: " + dsl);
    assertTrue(
        dsl.contains("\"DIGESTS\":[\"c\"]"),
        "expected script to reference field 'c' via DIGESTS, but got: " + dsl);
    assertInstanceOf(BucketAggregationParser.class, result.getRight());
  }

  @Test
  void analyze_firstAggregation() throws ExpressionNotAnalyzableException {
    buildAggregation("first_a")
        .withAggCall(b -> b.aggregateCall(PPLBuiltinOperators.FIRST, b.field("a")).as("first_a"))
        .expectDslQuery(
            "[{\"first_a\":{\"top_hits\":{\"from\":0,\"size\":1,\"version\":false,\"seq_no_primary_term\":false,\"explain\":false,\"_source\":false,\"fields\":[{\"field\":\"a\"}]}}}]")
        .expectResponseParser(
            new MetricParserHelper(List.of(new TopHitsParser("first_a", true, false))))
        .verify();
  }

  @Test
  void analyze_lastAggregation() throws ExpressionNotAnalyzableException {
    buildAggregation("last_b")
        .withAggCall(b -> b.aggregateCall(PPLBuiltinOperators.LAST, b.field("b")).as("last_b"))
        .expectDslQuery(
            "[{\"last_b\":{\"top_hits\":{\"from\":0,\"size\":1,\"version\":false,\"seq_no_primary_term\":false,\"explain\":false,\"_source\":false,\"fields\":[{\"field\":\"b\"}],\"sort\":[{\"_doc\":{\"order\":\"desc\"}}]}}}]")
        .expectResponseParser(
            new MetricParserHelper(List.of(new TopHitsParser("last_b", true, false))))
        .verify();
  }

  @Test
  void analyze_aggCall_TextWithoutKeyword_minSortsByScript()
      throws ExpressionNotAnalyzableException {
    buildAggregation("min_c")
        .withAggCall(b -> b.aggregateCall(SqlStdOperatorTable.MIN, b.field("c")).as("min_c"))
        .expectDslQuery(
            "[{\"min_c\":{\"top_hits\":{\"from\":0,\"size\":1,\"version\":false,\"seq_no_primary_term\":false,\"explain\":false,\"_source\":false,\"fields\":[{\"field\":\"c\"}],\"sort\":[{\"_script\":{\"script\":{\"source\":\"{\\\"langType\\\":\\\"calcite\\\",\\\"script\\\":\\\"rO0ABXQAaXsKICAiZHluYW1pY1BhcmFtIjogMCwKICAidHlwZSI6IHsKICAgICJ0eXBlIjogIlZBUkNIQVIiLAogICAgIm51bGxhYmxlIjogdHJ1ZSwKICAgICJwcmVjaXNpb24iOiAtMQogIH0KfQ==\\\"}\",\"lang\":\"opensearch_compounded_script\",\"params\":{\"MISSING_MAX\":true,\"utcTimestamp\":0,\"SOURCES\":[1],\"DIGESTS\":[\"c\"]}},\"type\":\"string\",\"order\":\"asc\"}}]}}}]")
        .expectResponseParser(
            new MetricParserHelper(List.of(new TopHitsParser("min_c", true, false))))
        .verify();
  }

  @Test
  void analyze_aggCall_TextWithoutKeyword_argMinSortsBySecondArgument()
      throws ExpressionNotAnalyzableException {
    // the value a is an integer, so the sort type has to come from c and not from a
    buildAggregation("earliest_a")
        .withAggCall(
            b ->
                b.aggregateCall(SqlStdOperatorTable.ARG_MIN, b.field("a"), b.field("c"))
                    .as("earliest_a"))
        .expectDslQuery(
            "[{\"earliest_a\":{\"top_hits\":{\"from\":0,\"size\":1,\"version\":false,\"seq_no_primary_term\":false,\"explain\":false,\"_source\":false,\"fields\":[{\"field\":\"a\"}],\"sort\":[{\"_script\":{\"script\":{\"source\":\"{\\\"langType\\\":\\\"calcite\\\",\\\"script\\\":\\\"rO0ABXQAaXsKICAiZHluYW1pY1BhcmFtIjogMCwKICAidHlwZSI6IHsKICAgICJ0eXBlIjogIlZBUkNIQVIiLAogICAgIm51bGxhYmxlIjogdHJ1ZSwKICAgICJwcmVjaXNpb24iOiAtMQogIH0KfQ==\\\"}\",\"lang\":\"opensearch_compounded_script\",\"params\":{\"MISSING_MAX\":true,\"utcTimestamp\":0,\"SOURCES\":[1],\"DIGESTS\":[\"c\"]}},\"type\":\"string\",\"order\":\"asc\"}}]}}}]")
        .expectResponseParser(new MetricParserHelper(List.of(new ArgMaxMinParser("earliest_a"))))
        .verify();
  }

  @Test
  void analyze_aggCall_TextWithoutKeyword_argMinOfExpressionSortsOnlyBySecondArgument()
      throws ExpressionNotAnalyzableException {
    buildAggregation("earliest_expr")
        .withAggCall(
            b ->
                b.aggregateCall(
                        SqlStdOperatorTable.ARG_MIN,
                        b.call(SqlStdOperatorTable.PLUS, b.field("a"), b.literal(1)),
                        b.field("c"))
                    .as("earliest_expr"))
        .expectDslTemplate(
            "[{\"earliest_expr\":{\"top_hits\":{*\"script_fields\":*,\"sort\":[{\"_script\":{\"script\":{\"source\":\"{\\\"langType\\\":\\\"calcite\\\",\\\"script\\\":\\\"rO0ABXQAaXsKICAiZHluYW1pY1BhcmFtIjogMCwKICAidHlwZSI6IHsKICAgICJ0eXBlIjogIlZBUkNIQVIiLAogICAgIm51bGxhYmxlIjogdHJ1ZSwKICAgICJwcmVjaXNpb24iOiAtMQogIH0KfQ==\\\"}\",\"lang\":\"opensearch_compounded_script\",\"params\":{\"MISSING_MAX\":true,\"utcTimestamp\":0,\"SOURCES\":[1],\"DIGESTS\":[\"c\"]}},\"type\":\"string\",\"order\":\"asc\"}}]}}}]")
        .expectResponseParser(new MetricParserHelper(List.of(new ArgMaxMinParser("earliest_expr"))))
        .verify();
  }

  @Test
  void analyze_aggCall_TextWithoutKeyword_argMaxSortsBySecondArgument()
      throws ExpressionNotAnalyzableException {
    // the value b has a keyword subfield, so a sort on b.keyword would be the wrong field
    buildAggregation("latest_b")
        .withAggCall(
            b ->
                b.aggregateCall(SqlStdOperatorTable.ARG_MAX, b.field("b"), b.field("c"))
                    .as("latest_b"))
        .expectDslQuery(
            "[{\"latest_b\":{\"top_hits\":{\"from\":0,\"size\":1,\"version\":false,\"seq_no_primary_term\":false,\"explain\":false,\"_source\":false,\"fields\":[{\"field\":\"b\"}],\"sort\":[{\"_script\":{\"script\":{\"source\":\"{\\\"langType\\\":\\\"calcite\\\",\\\"script\\\":\\\"rO0ABXQAaXsKICAiZHluYW1pY1BhcmFtIjogMCwKICAidHlwZSI6IHsKICAgICJ0eXBlIjogIlZBUkNIQVIiLAogICAgIm51bGxhYmxlIjogdHJ1ZSwKICAgICJwcmVjaXNpb24iOiAtMQogIH0KfQ==\\\"}\",\"lang\":\"opensearch_compounded_script\",\"params\":{\"MISSING_MAX\":false,\"utcTimestamp\":0,\"SOURCES\":[1],\"DIGESTS\":[\"c\"]}},\"type\":\"string\",\"order\":\"desc\"}}]}}}]")
        .expectResponseParser(new MetricParserHelper(List.of(new ArgMaxMinParser("latest_b"))))
        .verify();
  }

  @Test
  void analyze_aggCall_simpleFilter() throws ExpressionNotAnalyzableException {
    buildAggregation("filter_cnt")
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.COUNT,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.GREATER_THAN, b.field("a"), b.literal(0))),
                    "filter_cnt"))
        .expectDslQuery(
            "[{\"filter_cnt\":{\"filter\":{\"range\":{\"a\":{"
                + "\"from\":0,"
                + "\"to\":null,"
                + "\"include_lower\":false,"
                + "\"include_upper\":true,"
                + "\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_cnt\":{\"value_count\":{\"field\":\"_index\"}}}}}]")
        .expectResponseParser(
            new MetricParserHelper(
                List.of(
                    FilterParser.builder()
                        .name("filter_cnt")
                        .metricsParser(new SingleValueParser("filter_cnt"))
                        .build())))
        .verify();
  }

  @Test
  void analyze_aggCall_simpleFilter_distinct() throws ExpressionNotAnalyzableException {
    buildAggregation("filter_distinct_cnt")
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.COUNT,
                    true, // distinct = true
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.EQUALS, b.field("a"), b.literal(10))),
                    "filter_distinct_cnt",
                    b.field("a")))
        .expectDslQuery(
            "[{\"filter_distinct_cnt\":{\"filter\":{\"term\":{\"a\":{\"value\":10,\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_distinct_cnt\":{\"cardinality\":{\"field\":\"a\"}}}}}]")
        .expectResponseParser(
            new MetricParserHelper(
                List.of(
                    FilterParser.builder()
                        .name("filter_distinct_cnt")
                        .metricsParser(new SingleValueParser("filter_distinct_cnt"))
                        .build())))
        .verify();
  }

  @Test
  void analyze_aggCall_complexFilter() throws ExpressionNotAnalyzableException {
    buildAggregation("filter_count_range")
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.COUNT,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(
                            SqlStdOperatorTable.AND,
                            b.call(
                                SqlStdOperatorTable.GREATER_THAN_OR_EQUAL,
                                b.field("a"),
                                b.literal(30)),
                            b.call(
                                SqlStdOperatorTable.LESS_THAN_OR_EQUAL,
                                b.field("a"),
                                b.literal(50)))),
                    "filter_count_range"))
        .expectDslQuery(
            "[{\"filter_count_range\":{\"filter\":{\"range\":{\"a\":{\"from\":30.0,\"to\":50.0,"
                + "\"include_lower\":true,\"include_upper\":true,\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_count_range\":{\"value_count\":{\"field\":\"_index\"}}}}}]")
        .expectResponseParser(
            new MetricParserHelper(
                List.of(
                    FilterParser.builder()
                        .name("filter_count_range")
                        .metricsParser(new SingleValueParser("filter_count_range"))
                        .build())))
        .verify();
  }

  @Test
  void analyze_aggCall_complexScriptFilter() throws ExpressionNotAnalyzableException {
    buildAggregation("filter_bool_count", "filter_complex_count")
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.COUNT,
                    false,
                    b.call(SqlStdOperatorTable.IS_TRUE, b.field("d")), // bool field
                    "filter_bool_count"))
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.COUNT,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(
                            SqlStdOperatorTable.OR,
                            b.call(SqlStdOperatorTable.MOD, b.field("a"), b.literal(3)),
                            b.call(SqlStdOperatorTable.LIKE, b.field("c"), b.literal("%test%")))),
                    "filter_complex_count"))
        .expectDslTemplate(
            // filter_bool_count: Boolean field IS_TRUE is now pushed down as term query (issue
            // #5054 fix)
            "[{\"filter_bool_count\":{\"filter\":{\"term\":{\"d\":{\"value\":true,\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_bool_count\":{\"value_count\":{\"field\":\"_index\"}}}}},"
                // filter_complex_count: Complex expression still uses script query
                + " {\"filter_complex_count\":{\"filter\":{\"script\":{\"script\":{\"source\":\"{\\\"langType\\\":\\\"calcite\\\",\\\"script\\\":\\\"*\\\"}\","
                + "\"lang\":\"opensearch_compounded_script\",\"params\":{*}},\"boost\":1.0}},"
                + "\"aggregations\":{\"filter_complex_count\":{\"value_count\":{\"field\":\"_index\"}}}}}]")
        .expectResponseParser(
            new MetricParserHelper(
                List.of(
                    FilterParser.builder()
                        .name("filter_bool_count")
                        .metricsParser(new SingleValueParser("filter_bool_count"))
                        .build(),
                    FilterParser.builder()
                        .name("filter_complex_count")
                        .metricsParser(new SingleValueParser("filter_complex_count"))
                        .build())))
        .verify();
  }

  @Test
  void analyze_aggCall_multipleWithFilter() throws ExpressionNotAnalyzableException {
    buildAggregation("filter_avg", "filter_sum", "filter_min", "filter_max")
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.AVG,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.EQUALS, b.field("a"), b.literal(10))),
                    "filter_avg",
                    b.field("a")))
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.SUM,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.EQUALS, b.field("a"), b.literal(20))),
                    "filter_sum",
                    b.field("a")))
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.MIN,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.EQUALS, b.field("b"), b.literal("test1"))),
                    "filter_min",
                    b.field("a")))
        .withAggCall(
            b ->
                b.aggregateCall(
                    SqlStdOperatorTable.MAX,
                    false,
                    b.call(
                        SqlStdOperatorTable.IS_TRUE,
                        b.call(SqlStdOperatorTable.EQUALS, b.field("b"), b.literal("test2"))),
                    "filter_max",
                    b.field("a")))
        .expectDslQuery(
            "[{\"filter_avg\":{\"filter\":{\"term\":{\"a\":{\"value\":10,\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_avg\":{\"avg\":{\"field\":\"a\"}}}}},"
                + " {\"filter_sum\":{\"filter\":{\"term\":{\"a\":{\"value\":20,\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_sum\":{\"sum\":{\"field\":\"a\"}}}}},"
                + " {\"filter_min\":{\"filter\":{\"term\":{\"b.keyword\":{\"value\":\"test1\",\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_min\":{\"min\":{\"field\":\"a\"}}}}},"
                + " {\"filter_max\":{\"filter\":{\"term\":{\"b.keyword\":{\"value\":\"test2\",\"boost\":1.0}}},"
                + "\"aggregations\":{\"filter_max\":{\"max\":{\"field\":\"a\"}}}}}]")
        .expectResponseParser(
            new MetricParserHelper(
                List.of(
                    FilterParser.builder()
                        .name("filter_avg")
                        .metricsParser(new SingleValueParser("filter_avg"))
                        .build(),
                    FilterParser.builder()
                        .name("filter_sum")
                        .metricsParser(new SingleValueParser("filter_sum"))
                        .build(),
                    FilterParser.builder()
                        .name("filter_min")
                        .metricsParser(new SingleValueParser("filter_min"))
                        .build(),
                    FilterParser.builder()
                        .name("filter_max")
                        .metricsParser(new SingleValueParser("filter_max"))
                        .build())))
        .verify();
  }

  private Aggregate createDedupAggregate(String sortField) {
    AggregateCall dedupCall =
        AggregateCall.create(
            org.apache.calcite.sql.fun.SqlInternalOperators.LITERAL_AGG,
            false,
            false,
            false,
            List.of(
                new org.apache.calcite.rex.RexBuilder(typeFactory)
                    .makeExactLiteral(java.math.BigDecimal.ONE)),
            ImmutableList.of(),
            -1,
            null,
            RelCollations.EMPTY,
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            "dedup");
    Aggregate aggregate = createMockAggregate(List.of(dedupCall), ImmutableBitSet.of(0));
    when(aggregate.getHints())
        .thenReturn(
            ImmutableList.of(
                org.apache.calcite.rel.hint.RelHint.builder("AGG_ARGS")
                    .hintOption("dedupSortFields", sortField + ":ASC")
                    .build()));
    return aggregate;
  }

  @Test
  void analyze_dedupSortOnTextWithKeyword_sortsOnKeywordSubField()
      throws ExpressionNotAnalyzableException {
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);
    Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
        AggregateAnalyzer.analyze(
            createDedupAggregate("b"),
            createMockProject(List.of(0, 1, 2, 3)),
            List.of("a", "dedup"),
            helper);
    String json = result.getLeft().toString();
    assertTrue(json.contains("\"sort\":[{\"b.keyword\""), json);
  }

  /** #6020: a text field without a keyword sub-field cannot be sorted on the shard. */
  @Test
  void analyze_dedupSortOnTextWithoutKeyword_isNotPushedDown() {
    AggregateAnalyzer.AggregateBuilderHelper helper =
        new AggregateAnalyzer.AggregateBuilderHelper(rowType, fieldTypes, null, true, BUCKET_SIZE);
    assertThrows(
        ExpressionNotAnalyzableException.class,
        () ->
            AggregateAnalyzer.analyze(
                createDedupAggregate("c"),
                createMockProject(List.of(0, 1, 2, 3)),
                List.of("a", "dedup"),
                helper));
  }

  @Test
  void mergesInAnyOrderOnlyWhenEveryAggregationIsExact() {
    RelDataType types =
        typeFactory.createStructType(
            ImmutableList.of(
                typeFactory.createSqlType(SqlTypeName.BIGINT),
                typeFactory.createSqlType(SqlTypeName.DOUBLE),
                typeFactory.createSqlType(SqlTypeName.VARCHAR)),
            List.of("n", "d", "k"));
    Project project = mock(Project.class);
    when(project.getRowType()).thenReturn(types);
    when(project.getProjects())
        .thenReturn(
            List.of(RexInputRef.of(0, types), RexInputRef.of(1, types), RexInputRef.of(2, types)));

    assertTrue(mergesInAnyOrder(project, call(SqlStdOperatorTable.COUNT, false)));
    assertTrue(mergesInAnyOrder(project, call(SqlStdOperatorTable.COUNT, true, 2)));
    assertTrue(mergesInAnyOrder(project, call(SqlStdOperatorTable.SUM, false, 0)));
    assertTrue(mergesInAnyOrder(project, call(SqlStdOperatorTable.AVG, false, 0)));
    assertTrue(mergesInAnyOrder(project, call(SqlStdOperatorTable.MAX, false, 1)));
    assertTrue(
        mergesInAnyOrder(
            project,
            call(SqlStdOperatorTable.MIN, false, 0),
            call(SqlStdOperatorTable.SUM, false, 0)));

    // A floating-point sum can differ in its last digits.
    assertFalse(mergesInAnyOrder(project, call(SqlStdOperatorTable.SUM, false, 1)));
    assertFalse(mergesInAnyOrder(project, call(SqlStdOperatorTable.AVG, false, 1)));
    assertFalse(
        mergesInAnyOrder(
            project,
            call(SqlStdOperatorTable.COUNT, false),
            call(SqlStdOperatorTable.STDDEV_POP, false, 0)));
    // Top hits break ties by merge position.
    assertFalse(mergesInAnyOrder(project, call(SqlStdOperatorTable.MAX, false, 2)));
    // A t-digest depends on the merge order.
    assertFalse(mergesInAnyOrder(project, call(PPLBuiltinOperators.PERCENTILE_APPROX, false, 1)));
  }

  private boolean mergesInAnyOrder(Project project, AggregateCall... calls) {
    return AggregateAnalyzer.mergesInAnyOrder(
        createMockAggregate(List.of(calls), ImmutableBitSet.of()), project);
  }

  private AggregateCall call(SqlAggFunction function, boolean distinct, Integer... args) {
    return AggregateCall.create(
        function,
        distinct,
        false,
        false,
        ImmutableList.of(),
        ImmutableList.copyOf(args),
        -1,
        null,
        RelCollations.EMPTY,
        typeFactory.createSqlType(SqlTypeName.DOUBLE),
        "agg");
  }

  private Aggregate createMockAggregate(List<AggregateCall> calls, ImmutableBitSet groups) {
    Aggregate agg = mock(Aggregate.class);
    when(agg.getGroupSet()).thenReturn(groups);
    when(agg.getAggCallList()).thenReturn(calls);
    when(agg.getHints()).thenReturn(ImmutableList.of());
    return agg;
  }

  private Project createMockProject(List<Integer> refIndex) {
    Project project = mock(Project.class);
    List<RexNode> rexNodes = new ArrayList<>();
    for (Integer index : refIndex) {
      RexInputRef ref = mock(RexInputRef.class);
      when(ref.getIndex()).thenReturn(index);
      when(ref.getType()).thenReturn(typeFactory.createSqlType(SqlTypeName.INTEGER));
      rexNodes.add(ref);
    }
    List<org.apache.calcite.util.Pair<RexNode, String>> namedProjects =
        rexNodes.stream().map(n -> org.apache.calcite.util.Pair.of(n, n.toString())).toList();
    when(project.getProjects()).thenReturn(rexNodes);
    when(project.getRowType()).thenReturn(rowType);
    when(project.getNamedProjects()).thenReturn(namedProjects);
    return project;
  }

  private AggregationTestBuilder buildAggregation(String... outputFields) {
    return new AggregationTestBuilder(List.of(outputFields));
  }

  /** Fluent API builder for creating aggregate filter tests */
  private class AggregationTestBuilder {
    private final List<String> outputFields;
    private final List<RelBuilder.AggCall> aggCalls = new ArrayList<>();
    private final RelBuilder relBuilder;
    private String expectedDsl;
    private String expectedDslTemplate;
    private MetricParserHelper expectedParser;

    AggregationTestBuilder(List<String> outputFields) {
      this.outputFields = new ArrayList<>(outputFields);
      this.relBuilder = createRelBuilder();
    }

    private RelBuilder createRelBuilder() {
      String tableName = "test";
      SchemaPlus root = Frameworks.createRootSchema(true);
      root.add(
          tableName,
          new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory tf) {
              return rowType;
            }
          });
      return RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(root).build())
          .scan(tableName);
    }

    AggregationTestBuilder withAggCall(Function<RelBuilder, RelBuilder.AggCall> aggCallBuilder) {
      aggCalls.add(aggCallBuilder.apply(relBuilder));
      return this;
    }

    AggregationTestBuilder expectDslQuery(String expectedDsl) {
      this.expectedDsl = expectedDsl;
      return this;
    }

    AggregationTestBuilder expectDslTemplate(String expectedTemplate) {
      this.expectedDslTemplate = expectedTemplate;
      return this;
    }

    AggregationTestBuilder expectResponseParser(MetricParserHelper expectedParser) {
      this.expectedParser = expectedParser;
      return this;
    }

    private boolean matchesTemplate(String actual, String template) {
      // Split template by * and escape each part separately
      String[] parts = template.split("\\*", -1);
      StringBuilder regexBuilder = new StringBuilder();

      for (int i = 0; i < parts.length; i++) {
        // Quote each literal part
        regexBuilder.append(java.util.regex.Pattern.quote(parts[i]));

        // Add wildcard regex between parts (except after the last part)
        if (i < parts.length - 1) {
          regexBuilder.append(".*?");
        }
      }

      String regexPattern = regexBuilder.toString();
      return actual.matches(regexPattern);
    }

    void verify() throws ExpressionNotAnalyzableException {
      // Set up time hook for script queries
      Hook.CURRENT_TIME.addThread((Consumer<Holder<Long>>) h -> h.set(0L));

      // Create test RelNode plan
      RelNode rel =
          relBuilder
              .aggregate(relBuilder.groupKey(), aggCalls.toArray(new RelBuilder.AggCall[0]))
              .build();

      // Run analyzer
      Aggregate agg = (Aggregate) rel;
      // Check if the input is a Project node, otherwise use null
      Project project = null;
      if (agg.getInput(0) instanceof Project) {
        project = (Project) agg.getInput(0);
      }
      AggregateAnalyzer.AggregateBuilderHelper helper =
          new AggregateAnalyzer.AggregateBuilderHelper(
              rowType, fieldTypes, agg.getCluster(), true, BUCKET_SIZE);
      Pair<List<AggregationBuilder>, OpenSearchAggregationResponseParser> result =
          AggregateAnalyzer.analyze(agg, project, outputFields, helper);

      if (expectedDsl != null) {
        assertEquals(expectedDsl, result.getLeft().toString());
      }

      if (expectedDslTemplate != null) {
        assertTrue(
            matchesTemplate(result.getLeft().toString(), expectedDslTemplate),
            "DSL should match template.\nExpected: "
                + expectedDslTemplate
                + "\nActual: "
                + result.getLeft().toString());
      }

      if (expectedParser != null) {
        assertInstanceOf(NoBucketAggregationParser.class, result.getRight());
        assertEquals(
            expectedParser, ((NoBucketAggregationParser) result.getRight()).getMetricsParser());
      }
    }
  }
}
