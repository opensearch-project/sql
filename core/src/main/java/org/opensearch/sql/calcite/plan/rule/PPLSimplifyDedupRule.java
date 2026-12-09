/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.rule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindow;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Pair;
import org.immutables.value.Value;
import org.opensearch.sql.calcite.plan.rel.LogicalDedup;
import org.opensearch.sql.calcite.utils.PlanUtils;

/**
 * Planner rule that simplify a composite of logical operators into a logical dedup, e.g.
 *
 * <pre>
 * | dedup 2 a, b keepempty=true
 *
 * becomes:
 * LogicalProject(...)
 * +- LogicalFilter(condition=[OR(IS NULL(a), IS NULL(b), <=(_row_number_dedup_, 2))])
 *    +- LogicalProject(..., _row_number_dedup_=[ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY a, b)])
 *
 * which is simplified to:
 *
 * LogicalDedup(dedupeFields=[a, b], allowedDuplication=2, keepempty=true)
 * </pre>
 *
 * <p>{@link #DEDUP_SIMPLIFY_UNDER_AGGREGATE_RULE} matches the same pattern directly under a
 * LogicalAggregate. RelBuilder drops the outer project when the aggregate uses no input column
 * (e.g. {@code dedup a | stats count()}), so the default rule does not see it.
 */
@Value.Enclosing
public class PPLSimplifyDedupRule extends RelRule<PPLSimplifyDedupRule.Config> {
  /** Creates a PPLSimplifyDedupRule. */
  protected PPLSimplifyDedupRule(Config config) {
    super(config);
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    final RelNode parent = call.rel(0);
    final LogicalFilter numOfDedupFilter = call.rel(1);
    final LogicalProject projectWithWindow = call.rel(2);
    final LogicalFilter bucketNonNullFilter = call.rel(3);
    RelNode dedup = buildDedup(call, numOfDedupFilter, projectWithWindow, bucketNonNullFilter);
    if (dedup == null) {
      return;
    }
    // The dedup drops the trailing row-number column and keeps every other column at its index,
    // so the parent's input references stay valid.
    if (parent instanceof LogicalProject finalProject) {
      RelBuilder relBuilder = call.builder();
      relBuilder.push(dedup);
      relBuilder.project(finalProject.getProjects(), finalProject.getRowType().getFieldNames());
      call.transformTo(relBuilder.build());
    } else if (parent instanceof LogicalAggregate aggregate) {
      call.transformTo(aggregate.copy(aggregate.getTraitSet(), List.of(dedup)));
    }
  }

  /**
   * Builds a LogicalDedup equivalent to the row-number filter pattern, or returns null if the
   * pattern cannot be simplified.
   *
   * @param call the rule call context
   * @param numOfDedupFilter the filter containing the row number condition
   * @param projectWithWindow the projection containing the ROW_NUMBER window function
   * @param bucketNonNullFilter the filter for non-null partition keys
   */
  private static @Nullable RelNode buildDedup(
      RelOptRuleCall call,
      LogicalFilter numOfDedupFilter,
      LogicalProject projectWithWindow,
      LogicalFilter bucketNonNullFilter) {
    List<RexWindow> windows = PlanUtils.getRexWindowFromProject(projectWithWindow);
    if (windows.size() != 1) {
      return null;
    }

    List<RexNode> dedupColumns = windows.get(0).partitionKeys;
    if (dedupColumns.stream()
        .filter(rex -> rex.isA(SqlKind.INPUT_REF))
        .anyMatch(
            rex ->
                rex.getType().getSqlTypeName() == SqlTypeName.MAP
                    || rex.getType().getSqlTypeName() == SqlTypeName.ARRAY)) {
      return null;
    }

    // must be row_number <= number.
    // Since we cannot push down dedup with keepEmpty=true, we don't simplify that pattern
    RexNode condition = numOfDedupFilter.getCondition();
    if (!(condition instanceof RexCall)) {
      return null;
    }
    List<RexNode> operands = ((RexCall) condition).getOperands();
    if (operands.isEmpty()) {
      return null;
    }
    RexNode lastOperand = operands.get(operands.size() - 1);
    if (!(lastOperand instanceof RexLiteral)) {
      return null;
    }
    RexLiteral literal = (RexLiteral) lastOperand;
    Integer dedupNumber = literal.getValueAs(Integer.class);
    if (dedupNumber == null) {
      return null;
    }

    RelCollation inputCollation = extractCollationFromWindow(windows.get(0));

    // Split the bucket-non-null filter into two parts:
    //   1) IS_NOT_NULL conjuncts on a partition key — these are the bucket-non-null guards PPL
    //      emits as part of the dedup pattern; LogicalDedup absorbs their semantics.
    //   2) Everything else — for example, a user `where` predicate that FilterMergeRule may
    //      have folded into the same conjunction, or a user IS_NOT_NULL filter on a non-partition
    //      column. These must be preserved as a separate filter below the new LogicalDedup so
    //      user-visible behavior is unchanged regardless of whether FilterMergeRule fired.
    Set<Integer> partitionKeyIndices = new HashSet<>();
    for (RexNode key : dedupColumns) {
      if (key instanceof RexInputRef ref) {
        partitionKeyIndices.add(ref.getIndex());
      }
    }
    List<RexNode> bucketNonNullConjuncts = new ArrayList<>();
    List<RexNode> remainingConjuncts = new ArrayList<>();
    for (RexNode conjunct : RelOptUtil.conjunctions(bucketNonNullFilter.getCondition())) {
      if (isNotNullOnPartitionKey(conjunct, partitionKeyIndices)) {
        bucketNonNullConjuncts.add(conjunct);
      } else {
        remainingConjuncts.add(conjunct);
      }
    }
    // Defensive: if no IS_NOT_NULL conjunct on a partition key is present, this filter is not
    // actually a bucket-non-null filter — bail out without transforming. The loose operand
    // predicate may have matched on an unrelated AND that happens to contain an IS_NOT_NULL on
    // some other ref.
    if (bucketNonNullConjuncts.isEmpty()) {
      return null;
    }

    RelBuilder relBuilder = call.builder();
    relBuilder.push(bucketNonNullFilter.getInput());
    if (!remainingConjuncts.isEmpty()) {
      relBuilder.filter(RexUtil.composeConjunction(relBuilder.getRexBuilder(), remainingConjuncts));
    }
    List<Pair<RexNode, String>> targetProjections =
        projectWithWindow.getNamedProjects().stream()
            .filter(p -> !p.getKey().isA(SqlKind.ROW_NUMBER))
            .collect(Collectors.toList());
    relBuilder.project(
        targetProjections.stream().map(Pair::getKey).collect(Collectors.toList()),
        targetProjections.stream().map(Pair::getValue).collect(Collectors.toList()));

    return LogicalDedup.create(
        relBuilder.build(), dedupColumns, dedupNumber, false, false, inputCollation);
  }

  private static boolean isNotNullOnPartitionKey(RexNode rex, Set<Integer> partitionKeyIndices) {
    if (!PlanUtils.isNotNullOnRef(rex)) {
      return false;
    }
    RexInputRef ref = (RexInputRef) ((RexCall) rex).getOperands().get(0);
    return partitionKeyIndices.contains(ref.getIndex());
  }

  private static @Nullable RelCollation extractCollationFromWindow(RexWindow window) {
    if (window.orderKeys.isEmpty()) {
      return null;
    }
    List<RelFieldCollation> fieldCollations = new ArrayList<>();
    for (RexFieldCollation rfc : window.orderKeys) {
      if (!(rfc.left instanceof RexInputRef ref)) {
        return null;
      }
      fieldCollations.add(
          new RelFieldCollation(ref.getIndex(), rfc.getDirection(), rfc.getNullDirection()));
    }
    RelCollation collation = RelCollations.of(fieldCollations);
    if (collation.equals(RelCollations.EMPTY)) {
      return null;
    }
    return collation;
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends OpenSearchRuleConfig {
    Config DEFAULT =
        ImmutablePPLSimplifyDedupRule.Config.builder()
            .build()
            .withOperandSupplier(
                b0 ->
                    b0.operand(LogicalProject.class)
                        .predicate(Predicate.not(PlanUtils::containsRowNumberDedup))
                        .oneInput(Config::dedupPattern));

    /** Same pattern directly under an aggregate that does not read the row-number column. */
    Config UNDER_AGGREGATE =
        ImmutablePPLSimplifyDedupRule.Config.builder()
            .build()
            .withOperandSupplier(
                b0 ->
                    b0.operand(LogicalAggregate.class)
                        .predicate(Config::ignoresRowNumberColumn)
                        .oneInput(Config::dedupPattern));

    private static RelRule.Done dedupPattern(RelRule.OperandBuilder b1) {
      return b1.operand(LogicalFilter.class)
          .predicate(Config::validDedupNumberChecker)
          .oneInput(
              b2 ->
                  b2.operand(LogicalProject.class)
                      .predicate(PlanUtils::containsRowNumberDedup)
                      .oneInput(
                          b3 ->
                              b3.operand(LogicalFilter.class)
                                  .predicate(PlanUtils::mayBeFilterFromBucketNonNull)
                                  .anyInputs()));
    }

    private static boolean ignoresRowNumberColumn(LogicalAggregate aggregate) {
      int rowNumberIndex = aggregate.getInput().getRowType().getFieldCount() - 1;
      return !RelOptUtil.getAllFields(aggregate).contains(rowNumberIndex);
    }

    @Override
    default PPLSimplifyDedupRule toRule() {
      return new PPLSimplifyDedupRule(this);
    }

    private static boolean validDedupNumberChecker(LogicalFilter filter) {
      return filter.getCondition().isA(SqlKind.LESS_THAN_OR_EQUAL)
          && PlanUtils.containsRowNumberDedup(filter);
    }

    /**
     * Check if the condition is null or less than. Should be useful if we can push down Dedup with
     * keepEmpty=true in the future.
     */
    private static boolean isNullOrLessThan(RexNode node) {
      if (node.isA(SqlKind.LESS_THAN_OR_EQUAL)) return true;
      if (!node.isA(SqlKind.OR)) return false;
      boolean hasLessThan = false;
      for (RexNode operand : ((RexCall) node).getOperands()) {
        if (operand.isA(SqlKind.LESS_THAN_OR_EQUAL)) {
          if (hasLessThan) return false; // only one less than
          hasLessThan = true;
        } else if (!operand.isA(SqlKind.IS_NULL)) {
          return false; // only null if not less_than
        }
      }
      return hasLessThan; // should be one less than
    }
  }

  public static final PPLSimplifyDedupRule DEDUP_SIMPLIFY_RULE =
      PPLSimplifyDedupRule.Config.DEFAULT.toRule();

  public static final PPLSimplifyDedupRule DEDUP_SIMPLIFY_UNDER_AGGREGATE_RULE =
      PPLSimplifyDedupRule.Config.UNDER_AGGREGATE.toRule();
}
