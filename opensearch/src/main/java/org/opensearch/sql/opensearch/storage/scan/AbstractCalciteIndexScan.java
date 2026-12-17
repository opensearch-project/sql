/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import static java.util.Objects.requireNonNull;
import static org.opensearch.sql.common.setting.Settings.Key.CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR;
import static org.opensearch.sql.opensearch.request.PredicateAnalyzer.ScriptQueryExpression.getScriptSortType;
import static org.opensearch.sql.opensearch.storage.serde.ScriptParameterHelper.MISSING_MAX;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;
import lombok.Getter;
import org.apache.calcite.adapter.enumerable.EnumerableMergeJoin;
import org.apache.calcite.adapter.enumerable.EnumerableSort;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCost;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelFieldCollation.Direction;
import org.apache.calcite.rel.RelFieldCollation.NullDirection;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.externalize.RelJsonWriter;
import org.apache.calcite.rel.externalize.RelWriterImpl;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.metadata.RelMdUtil;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.NumberUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.sql.ast.tree.HighlightConfig;
import org.opensearch.sql.calcite.plan.AliasFieldsWrappable;
import org.opensearch.sql.common.setting.Settings.Key;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.data.type.ExprType;
import org.opensearch.sql.opensearch.data.type.OpenSearchBinaryType;
import org.opensearch.sql.opensearch.data.type.OpenSearchDateType;
import org.opensearch.sql.opensearch.data.type.OpenSearchTextType;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.request.PredicateAnalyzer;
import org.opensearch.sql.opensearch.storage.OpenSearchIndex;
import org.opensearch.sql.opensearch.storage.scan.context.AbstractAction;
import org.opensearch.sql.opensearch.storage.scan.context.FilterDigest;
import org.opensearch.sql.opensearch.storage.scan.context.LimitDigest;
import org.opensearch.sql.opensearch.storage.scan.context.OSRequestBuilderAction;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownContext;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownOperation;
import org.opensearch.sql.opensearch.storage.scan.context.PushDownType;
import org.opensearch.sql.opensearch.storage.scan.context.RareTopDigest;
import org.opensearch.sql.opensearch.storage.scan.context.SortExprDigest;

/** An abstract relational operator representing a scan of an OpenSearchIndex type. */
@Getter
public abstract class AbstractCalciteIndexScan extends TableScan implements AliasFieldsWrappable {
  private static final Logger LOG = LogManager.getLogger(AbstractCalciteIndexScan.class);
  public final OpenSearchIndex osIndex;
  // The schema of this scan operator, it's initialized with the row type of the table, but may be
  // changed by push down operations.
  protected final RelDataType schema;
  // This context maintains all the push down actions, which will be applied to the requestBuilder
  // when it begins to scan data from OpenSearch.
  // Because OpenSearchRequestBuilder doesn't support deep copy while we want to keep the
  // requestBuilder independent among different plans produced in the optimization process,
  // so we cannot apply these actions right away.
  protected final PushDownContext pushDownContext;

  protected AbstractCalciteIndexScan(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      List<RelHint> hints,
      RelOptTable table,
      OpenSearchIndex osIndex,
      RelDataType schema,
      PushDownContext pushDownContext) {
    super(cluster, traitSet, hints, table);
    this.osIndex = requireNonNull(osIndex, "OpenSearch index");
    this.schema = schema;
    this.pushDownContext = pushDownContext;
  }

  @Override
  public RelDataType deriveRowType() {
    return this.schema;
  }

  @Override
  public RelWriter explainTerms(RelWriter pw) {
    // Build explain string with context and request builder info
    String explainString = String.valueOf(pushDownContext);
    if (pw instanceof RelJsonWriter) {
      // For JSON output, add structured items
      super.explainTerms(pw);
      if (!pushDownContext.isEmpty()) {
        pw.item("PushDownContext", explainString);
        try {
          OpenSearchRequestBuilder requestBuilder = pushDownContext.createRequestBuilder();
          pw.item("sourceBuilder", requestBuilder.getSourceBuilder().toString());
        } catch (Exception e) {
          // Ignore if request builder cannot be created
        }
      }
      return pw;
    } else {
      // For text output, use original chained format
      if (pw instanceof RelWriterImpl && !pushDownContext.isEmpty()) {
        explainString += ", " + pushDownContext.createRequestBuilder();
      }
      return super.explainTerms(pw)
          .itemIf("PushDownContext", explainString, !pushDownContext.isEmpty());
    }
  }

  protected Integer getQuerySizeLimit() {
    return osIndex.getSettings().getSettingValue(Key.QUERY_SIZE_LIMIT);
  }

  /**
   * Compute the final row count of the scan operator with the given push down operations.
   *
   * <p>The calculation logic tries to follow the same logic in Calcite.
   */
  @Override
  public double estimateRowCount(RelMetadataQuery mq) {
    return pushDownContext.stream()
        .reduce(
            osIndex.getMaxResultWindow().doubleValue(),
            (rowCount, operation) ->
                switch (operation.type()) {
                  case AGGREGATION -> mq.getRowCount((RelNode) operation.digest());
                  case PROJECT, SORT, SORT_EXPR, HIGHLIGHT -> rowCount;
                  case SORT_AGG_METRICS ->
                      NumberUtil.min(rowCount, osIndex.getQueryBucketSize().doubleValue());
                  // Refer the org.apache.calcite.rel.metadata.RelMdRowCount
                  case FILTER, SCRIPT ->
                      NumberUtil.multiply(
                          rowCount,
                          RelMdUtil.guessSelectivity(
                              ((FilterDigest) operation.digest()).condition()));
                  case LIMIT -> Math.min(rowCount, ((LimitDigest) operation.digest()).limit());
                  case RARE_TOP -> {
                    /** similar to {@link Aggregate#estimateRowCount(RelMetadataQuery)} */
                    final RareTopDigest digest = (RareTopDigest) operation.digest();
                    int factor = digest.number();
                    final int groupCount = digest.byList().size();
                    yield groupCount == 0
                        ? factor
                        : factor * rowCount * (1.0 - Math.pow(.5, groupCount));
                  }
                },
            (a, b) -> null);
  }

  /**
   * Compute the cost of the scan operator with the given push down operations.
   *
   * <p>We compute the final cost of the scan operator by accumulating the cost of each push down
   * operation including aggregation, collapse, sort and script filter, and plus an external cost.
   * The calculation logic tries to follow the same logic in Calcite.
   *
   * <p>While the left operations like project, filter, limit will be ignored in the accumulation
   * process. But they will also affect the cost of cost-counted operations after them and the final
   * external cost, which is calculated by `rows count * fields count`.
   *
   * <p>In the end, we still need to multiply the total cost by a factor to make the cost cheaper
   * than non-pushdown operators.
   */
  @Override
  public @Nullable RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq) {
    double dRows = osIndex.getMaxResultWindow().doubleValue(), dCpu = 0.0d;
    for (PushDownOperation operation : pushDownContext) {
      switch (operation.type()) {
        case AGGREGATION -> {
          dRows = mq.getRowCount((RelNode) operation.digest());
          dCpu += dRows * getAggMultiplier(operation, pushDownContext);
        }
        // Ignored Project and Highlight in cost accumulation, but they affect the external cost
        case PROJECT, HIGHLIGHT -> {}
        case SORT -> dCpu += dRows;
        case SORT_AGG_METRICS -> {
          dRows = dRows * .9 / 10; // *.9 because always bucket IS_NOT_NULL
          dCpu += dRows;
        }
        case SORT_EXPR -> {
          @SuppressWarnings("unchecked")
          List<SortExprDigest> sortKeys = (List<SortExprDigest>) operation.digest();
          long complexExprCount =
              sortKeys.stream().filter(digest -> digest.getExpression() != null).count();
          dCpu += NumberUtil.multiply(dRows, 1.1 * complexExprCount);
        }
        // Ignore cost the primitive filter but it will affect the rows count.
        case FILTER ->
            dRows =
                NumberUtil.multiply(
                    dRows,
                    RelMdUtil.guessSelectivity(((FilterDigest) operation.digest()).condition()));
        case SCRIPT -> {
          FilterDigest filterDigest = (FilterDigest) operation.digest();
          dRows = NumberUtil.multiply(dRows, RelMdUtil.guessSelectivity(filterDigest.condition()));
          // Calculate the cost of script filter by multiplying the selectivity of the filter and
          // the factor amplified by script count.
          dCpu += NumberUtil.multiply(dRows, Math.pow(1.1, filterDigest.scriptCount()));
        }
        // Ignore cost the LIMIT but it will affect the rows count.
        // Try to reduce the rows count by 1 to make the cost cheaper slightly than non-push down.
        // Because we'd like to push down LIMIT even when the fetch in LIMIT is greater than
        // dRows.
        case LIMIT -> dRows = Math.min(dRows, ((LimitDigest) operation.digest()).limit()) - 1;
        case RARE_TOP -> {
          /** similar to {@link Aggregate#computeSelfCost(RelOptPlanner, RelMetadataQuery)} */
          final RareTopDigest digest = (RareTopDigest) operation.digest();
          int factor = digest.number();
          final int groupCount = digest.byList().size();
          dRows = groupCount == 0 ? factor : factor * dRows * (1.0 - Math.pow(.5, groupCount));
          dCpu += dRows * 1.125f;
        }
      }
    }
    // Add the external cost to introduce the effect from FILTER, LIMIT and PROJECT.
    dCpu += dRows * getRowType().getFieldList().size();
    /*
     The impact factor to estimate the row count after push down an operator.

     <p>It will be multiplied to the original estimated row count of the operator, and it's set to
     less than 1 by default to make the result always less than the row count of operator without
     push down. As a result, the optimizer will prefer the plan with push down.
    */
    double estimateRowCountFactor =
        osIndex.getSettings().getSettingValue(CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR);
    return planner.getCostFactory().makeCost(dCpu * estimateRowCountFactor, 0, 0);
  }

  /** See source in {@link org.apache.calcite.rel.core.Aggregate::computeSelfCost} */
  private static float getAggMultiplier(
      PushDownOperation operation, PushDownContext pushDownContext) {
    // START CALCITE
    List<AggregateCall> aggCalls = ((Aggregate) operation.digest()).getAggCallList();
    float multiplier = 1f + (float) aggCalls.size() * 0.125f;
    for (AggregateCall aggCall : aggCalls) {
      if (aggCall.getAggregation().getName().equals("SUM")) {
        // Pretend that SUM costs a little bit more than $SUM0,
        // to make things deterministic.
        multiplier += 0.0125f;
      }
    }
    // END CALCITE

    // For script aggregation, we need to multiply the multiplier by 1.1 to make up the cost. As we
    // prefer to have non-script agg push down after optimized by {@link PPLAggregateConvertRule}
    long scriptCount =
        pushDownContext.getAggSpec() == null ? 0 : pushDownContext.getAggSpec().getScriptCount();
    multiplier *= (float) Math.pow(1.1f, scriptCount);
    return multiplier;
  }

  protected abstract AbstractCalciteIndexScan buildScan(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      List<RelHint> hints,
      RelOptTable table,
      OpenSearchIndex osIndex,
      RelDataType schema,
      PushDownContext pushDownContext);

  @Override
  public Map<String, String> getAliasMapping() {
    return osIndex.getAliasMapping();
  }

  public abstract AbstractCalciteIndexScan copy();

  protected List<String> getCollationNames(List<RelFieldCollation> collations) {
    return collations.stream()
        .map(collation -> getRowType().getFieldNames().get(collation.getFieldIndex()))
        .toList();
  }

  /**
   * Check if any sort-by collations is in aggregators that are pushed down. E.g. In `stats avg(age)
   * as avg_age by state | sort avg_age`, the sort clause has `avg_age` which is an aggregator. The
   * function will return true in this case.
   *
   * @param collations List of collation names to check against aggregators.
   * @return True if any collation name matches an aggregator output, false otherwise.
   */
  protected boolean isAnyCollationNameInAggregators(List<String> collations) {
    Stream<LogicalAggregate> aggregates =
        pushDownContext.stream()
            .filter(action -> action.type() == PushDownType.AGGREGATION)
            .map(action -> ((LogicalAggregate) action.digest()));
    return aggregates
        .map(aggregate -> isAnyCollationNameInAggregators(aggregate, collations))
        .reduce(false, Boolean::logicalOr);
  }

  private boolean isAnyCollationNameInAggregators(
      LogicalAggregate aggregate, List<String> collations) {
    List<String> fieldNames = aggregate.getRowType().getFieldNames();
    // The output fields of the aggregate are in the format of
    // [...grouping fields, ...aggregator fields], so we set an offset to skip
    // the grouping fields.
    int groupOffset = aggregate.getGroupSet().cardinality();
    List<String> fieldsWithoutGrouping = fieldNames.subList(groupOffset, fieldNames.size());
    return collations.stream()
        .map(fieldsWithoutGrouping::contains)
        .reduce(false, Boolean::logicalOr);
  }

  /**
   * The sort pushdown is not only applied in logical plan side, but also should be applied in
   * physical plan side. Because we could push down the {@link EnumerableSort} of {@link
   * EnumerableMergeJoin} to OpenSearch.
   */
  public AbstractCalciteIndexScan pushDownSort(List<RelFieldCollation> collations) {
    try {
      List<String> collationNames = getCollationNames(collations);
      if (getPushDownContext().isAggregatePushed()
          && isAnyCollationNameInAggregators(collationNames)) {
        // If aggregation is pushed down, we cannot push down sorts where its by fields contain
        // aggregators.
        return null;
      }
      RelTraitSet traitsWithCollations = getTraitSet().replace(RelCollations.of(collations));
      PushDownContext pushDownContextWithoutSort = this.pushDownContext.cloneWithoutSort();
      AbstractAction<?> action;
      Object digest;
      if (pushDownContext.isAggregatePushed()) {
        // Push down the sort into the aggregation bucket
        pushDownContextWithoutSort.setAggSpec(
            pushDownContextWithoutSort
                .getAggSpec()
                .withBucketSort(collations, getRowType().getFieldNames()));
        action = (OSRequestBuilderAction) requestBuilder -> {};
        digest = collations;
        pushDownContextWithoutSort.add(PushDownType.SORT, digest, action);
        return buildScan(
            getCluster(),
            traitsWithCollations,
            hints,
            table,
            osIndex,
            getRowType(),
            pushDownContextWithoutSort.clone());
      } else {
        // Propagate the sort to the new scan
        AbstractCalciteIndexScan newScan =
            buildScan(
                getCluster(),
                traitsWithCollations,
                hints,
                table,
                osIndex,
                getRowType(),
                // Existing collations are overridden (discarded) by the new collations,
                pushDownContextWithoutSort);
        List<SortBuilder<?>> builders = new ArrayList<>();
        for (RelFieldCollation collation : collations) {
          int index = collation.getFieldIndex();
          String fieldName = this.getRowType().getFieldNames().get(index);
          Direction direction = collation.getDirection();
          NullDirection nullDirection = collation.nullDirection;
          // Default sort order is ASCENDING
          SortOrder order = Direction.DESCENDING.equals(direction) ? SortOrder.DESC : SortOrder.ASC;
          // TODO: support script sort and distance sort
          SortBuilder<?> sortBuilder;
          if (ScoreSortBuilder.NAME.equals(fieldName)) {
            sortBuilder = SortBuilders.scoreSort();
          } else {
            String missing =
                switch (nullDirection) {
                  case FIRST -> "_first";
                  case LAST -> "_last";
                  default -> null;
                };
            ExprType fieldType = osIndex.getFieldTypes().get(fieldName);
            if (fieldType instanceof OpenSearchBinaryType) {
              // A binary field has no doc values, so sort by a script that reads _source.
              RexNode ref =
                  getCluster()
                      .getRexBuilder()
                      .makeInputRef(getRowType().getFieldList().get(index).getType(), index);
              // same rule as SortExprDigest#isMissingMax
              boolean missingMax =
                  (order == SortOrder.ASC) ^ (nullDirection == NullDirection.FIRST);
              PredicateAnalyzer.ScriptQueryExpression scriptExpr =
                  new PredicateAnalyzer.ScriptQueryExpression(
                      ref,
                      getRowType(),
                      osIndex.getAllFieldTypes(),
                      getCluster(),
                      Map.of(MISSING_MAX, missingMax));
              sortBuilder =
                  SortBuilders.scriptSort(scriptExpr.getScript(), getScriptSortType(ref.getType()));
            } else {
              // Keyword field is optimized for sorting in OpenSearch
              String field = OpenSearchTextType.toKeywordSubField(fieldName, fieldType);
              sortBuilder =
                  SortBuilders.fieldSort(field)
                      .missing(missing)
                      .unmappedType(unmappedSortType(fieldType));
            }
          }
          builders.add(sortBuilder.order(order));
        }
        action = (OSRequestBuilderAction) requestBuilder -> requestBuilder.pushDownSort(builders);
        digest = builders.toString();
        newScan.pushDownContext.add(PushDownType.SORT, digest, action);
        return newScan;
      }
    } catch (Exception e) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Cannot pushdown the sort {}", getCollationNames(collations), e);
      }
    }
    return null;
  }

  /** A shard without a mapping needs a sort type before it can apply the missing-value order. */
  private @Nullable String unmappedSortType(@Nullable ExprType fieldType) {
    if (fieldType == null || !osIndex.spansMultipleIndices()) {
      return null;
    }
    ExprType type = fieldType.getOriginalExprType();
    if (type instanceof OpenSearchTextType || type == ExprCoreType.STRING) {
      // Text sorts target the keyword subfield selected by toKeywordSubField.
      return "keyword";
    }
    if (type instanceof OpenSearchDateType) {
      return "date";
    }
    if (ExprCoreType.numberTypes().contains(type)
        || type == ExprCoreType.BOOLEAN
        || type == ExprCoreType.IP) {
      return type.typeName().toLowerCase(Locale.ROOT);
    }
    return null;
  }

  /**
   * Push down sort expressions to OpenSearch level. Supports mixed RexCall and field sort
   * expressions.
   *
   * @param sortExprDigests List of SortExprDigest with expressions and collation information
   * @return CalciteLogicalIndexScan with sort expressions pushed down, or null if pushdown fails
   */
  public AbstractCalciteIndexScan pushdownSortExpr(List<SortExprDigest> sortExprDigests) {
    try {
      if (sortExprDigests == null || sortExprDigests.isEmpty()) {
        return null;
      }

      AbstractCalciteIndexScan newScan =
          buildScan(
              getCluster(),
              traitSet,
              hints,
              table,
              osIndex,
              getRowType(),
              pushDownContext.cloneWithoutSort());

      List<Supplier<SortBuilder<?>>> sortBuilderSuppliers = new ArrayList<>();
      for (SortExprDigest digest : sortExprDigests) {
        SortOrder order =
            Direction.DESCENDING.equals(digest.getDirection()) ? SortOrder.DESC : SortOrder.ASC;

        // A binary field has no doc values, so it skips the field sort and takes the script
        // sort below, which reads it from _source.
        ExprType fieldType =
            digest.isSimpleFieldReference()
                ? osIndex.getFieldTypes().get(digest.getFieldName())
                : null;
        if (digest.isSimpleFieldReference() && !(fieldType instanceof OpenSearchBinaryType)) {
          String missing =
              switch (digest.getNullDirection()) {
                case FIRST -> "_first";
                case LAST -> "_last";
                default -> null;
              };
          // A text field is sorted on its keyword sub-field; without one the shard rejects the
          // sort (#6020), so keep the sort in the engine like pushDownSort does.
          String sortField = OpenSearchTextType.toKeywordSubField(digest.getFieldName(), fieldType);
          if (sortField == null) {
            return null;
          }
          String unmappedType = unmappedSortType(fieldType);
          sortBuilderSuppliers.add(
              () ->
                  SortBuilders.fieldSort(sortField)
                      .order(order)
                      .missing(missing)
                      .unmappedType(unmappedType));
          continue;
        }
        RexNode sortExpr = digest.getEffectiveExpression(this);
        if (sortExpr == null) {
          return null;
        }
        assert digest.isSimpleFieldReference() || sortExpr instanceof RexCall
            : "sort expression should be a RexCall or a binary field reference";
        Map<String, Object> missingValueParams =
            new LinkedHashMap<>() {
              {
                put(MISSING_MAX, digest.isMissingMax());
              }
            };
        // Expression or binary field - use ScriptQueryExpression to generate script for sort
        PredicateAnalyzer.ScriptQueryExpression scriptExpr =
            new PredicateAnalyzer.ScriptQueryExpression(
                sortExpr, rowType, osIndex.getAllFieldTypes(), getCluster(), missingValueParams);
        // Determine the correct ScriptSortType based on the expression's return type
        ScriptSortType sortType = getScriptSortType(sortExpr.getType());

        sortBuilderSuppliers.add(
            () -> SortBuilders.scriptSort(scriptExpr.getScript(), sortType).order(order));
      }

      // Create action to push down sort expressions to OpenSearch
      OSRequestBuilderAction action =
          requestBuilder -> requestBuilder.pushDownSortSuppliers(sortBuilderSuppliers);

      newScan.pushDownContext.add(PushDownType.SORT_EXPR, sortExprDigests, action);
      return newScan;
    } catch (Exception e) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Cannot pushdown sort expressions: {}", sortExprDigests, e);
      }
    }
    return null;
  }

  /**
   * CalciteOpenSearchIndexScan doesn't allow push-down anymore (except Sort under some strict
   * condition) after Aggregate push-down.
   */
  public boolean noAggregatePushed() {
    if (this.getPushDownContext().isAggregatePushed()) return false;
    final RelOptTable table = this.getTable();
    return table.unwrap(OpenSearchIndex.class) != null;
  }

  public boolean isLimitPushed() {
    return this.getPushDownContext().isLimitPushed();
  }

  public boolean isMetricsOrderPushed() {
    return this.getPushDownContext().isMeasureOrderPushed();
  }

  public boolean isTopKPushed() {
    return this.getPushDownContext().isTopKPushed();
  }

  public boolean isScriptPushed() {
    return this.getPushDownContext().isScriptPushed();
  }

  public boolean isProjectPushed() {
    return this.getPushDownContext().isProjectPushed();
  }

  protected static void applyHighlightPushDown(
      OpenSearchRequestBuilder requestBuilder, HighlightConfig highlightConfig) {
    if (highlightConfig == null
        || highlightConfig.fields() == null
        || highlightConfig.fields().isEmpty()) {
      return;
    }
    HighlightBuilder hb = new HighlightBuilder();
    for (Map.Entry<String, Map<String, Object>> entry : highlightConfig.fields().entrySet()) {
      HighlightBuilder.Field field = new HighlightBuilder.Field(entry.getKey());
      applyPerFieldOptions(field, entry.getValue());
      hb.field(field);
    }

    // Apply global pre_tags / post_tags if provided
    if (highlightConfig.preTags() != null && !highlightConfig.preTags().isEmpty()) {
      hb.preTags(highlightConfig.preTags().toArray(new String[0]));
    }
    if (highlightConfig.postTags() != null && !highlightConfig.postTags().isEmpty()) {
      hb.postTags(highlightConfig.postTags().toArray(new String[0]));
    }

    // Apply global fragment_size only when explicitly specified
    if (highlightConfig.fragmentSize() != null) {
      hb.fragmentSize(highlightConfig.fragmentSize());
    }

    requestBuilder.getSourceBuilder().highlighter(hb);
  }

  @SuppressWarnings(
      "unchecked") // values are trusted types from PPLQueryRequest.parsePerFieldOptions
  private static void applyPerFieldOptions(
      HighlightBuilder.Field field, Map<String, Object> options) {
    if (options == null || options.isEmpty()) {
      return;
    }
    if (options.containsKey("fragment_size")) {
      field.fragmentSize(((Number) options.get("fragment_size")).intValue());
    }
    if (options.containsKey("number_of_fragments")) {
      field.numOfFragments(((Number) options.get("number_of_fragments")).intValue());
    }
    if (options.containsKey("type")) {
      field.highlighterType((String) options.get("type"));
    }
    if (options.containsKey("pre_tags")) {
      field.preTags(((List<String>) options.get("pre_tags")).toArray(new String[0]));
    }
    if (options.containsKey("post_tags")) {
      field.postTags(((List<String>) options.get("post_tags")).toArray(new String[0]));
    }
    if (options.containsKey("require_field_match")) {
      field.requireFieldMatch((Boolean) options.get("require_field_match"));
    }
    if (options.containsKey("no_match_size")) {
      field.noMatchSize(((Number) options.get("no_match_size")).intValue());
    }
    if (options.containsKey("order")) {
      field.order((String) options.get("order"));
    }
  }
}
