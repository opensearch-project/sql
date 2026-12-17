/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.planner.rules;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.rules.SubstitutionRule;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.immutables.value.Value;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.sql.calcite.plan.rel.LogicalDedup;
import org.opensearch.sql.calcite.plan.rule.OpenSearchRuleConfig;
import org.opensearch.sql.calcite.utils.PPLHintUtils;
import org.opensearch.sql.calcite.utils.PlanUtils;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.opensearch.storage.scan.AbstractCalciteIndexScan;
import org.opensearch.sql.opensearch.storage.scan.CalciteLogicalIndexScan;
import org.opensearch.sql.utils.Utils;

@Value.Enclosing
public class DedupPushdownRule extends InterruptibleRelRule<DedupPushdownRule.Config>
    implements SubstitutionRule {
  private static final Logger LOG = LogManager.getLogger();

  protected DedupPushdownRule(Config config) {
    super(config);
  }

  @Override
  protected void onMatchImpl(RelOptRuleCall call) {
    final LogicalDedup logicalDedup = call.rel(0);
    if (call.rels[1] instanceof LogicalFilter filter) {
      // Push the filter into the scan, then synthesize an identity project so the standard
      // apply() can run on the resulting Dedup → Project → Scan shape. If the filter is only
      // partially pushable, pushDownFilter returns a Filter wrapping the residual condition over
      // the new scan; we can't strip a residual filter without breaking semantics, so bail.
      final CalciteLogicalIndexScan scan = call.rel(2);
      if (!(scan.pushDownFilter(filter) instanceof CalciteLogicalIndexScan newScan)) {
        return;
      }
      RelBuilder relBuilder = call.builder();
      relBuilder.push(newScan);
      // force=true so the identity project is materialized (apply() requires a LogicalProject)
      relBuilder.project(
          relBuilder.fields(), newScan.getRowType().getFieldNames(), /* force= */ true);
      LogicalProject identityProject = (LogicalProject) relBuilder.build();
      apply(call, logicalDedup, identityProject, newScan);
      return;
    }
    final LogicalProject projectWithExpr = call.rel(1);
    final CalciteLogicalIndexScan scan = call.rel(2);
    apply(call, logicalDedup, projectWithExpr, scan);
  }

  protected void apply(
      RelOptRuleCall call,
      LogicalDedup dedup,
      LogicalProject project,
      CalciteLogicalIndexScan scan) {

    List<RexNode> dedupColumns = dedup.getDedupeFields();
    if (dedupColumns.stream()
        .filter(rex -> rex.isA(SqlKind.INPUT_REF))
        .anyMatch(
            rex ->
                rex.getType().getSqlTypeName() == SqlTypeName.MAP
                    || rex.getType().getSqlTypeName() == SqlTypeName.ARRAY)) {
      // TODO https://github.com/opensearch-project/sql/issues/5006
      LOG.debug("Cannot pushdown the dedup since the dedup fields contains MAP/ARRAY type");
      // fallback to non-pushdown
      return;
    }

    RelBuilder relBuilder = call.builder();
    relBuilder.push(project);

    List<RexNode> targetProjections = new ArrayList<>();
    Set<Integer> dedupFieldsIndexSet = new HashSet<>();
    for (RexNode dedupColumn : dedupColumns) {
      if (dedupColumn instanceof RexInputRef ref) {
        targetProjections.add(dedupColumn);
        dedupFieldsIndexSet.add(ref.getIndex());
      } else {
        LOG.warn("The dedup column {} is illegal.", dedupColumn);
        return;
      }
    }
    IntStream.range(0, project.getProjects().size())
        .boxed()
        .filter(index -> !dedupFieldsIndexSet.contains(index))
        .map(relBuilder::field)
        .forEach(targetProjections::add);

    relBuilder.project(targetProjections);
    LogicalProject targetChildProject = (LogicalProject) relBuilder.peek();

    if (targetChildProject.getNamedProjects().stream()
        .limit(dedupColumns.size())
        .anyMatch(
            pair ->
                Utils.resolveNestedPath(pair.getValue(), scan.getOsIndex().getFieldTypes())
                    != null)) {
      // fallback to non-pushdown if the dedup columns contain nested fields.
      return;
    }

    // Each bucket keeps its rows in a top_hits, whose size the shard caps at
    // index.max_inner_result_window. Reject rather than fall back to a full scan.
    int allowed = dedup.getAllowedDuplication();
    int maxInnerResultWindow = scan.getOsIndex().getMaxInnerResultWindow();
    if (allowed > maxInnerResultWindow) {
      String details =
          String.format(
              Locale.ROOT,
              "dedup %d keeps up to %d documents per group, but index.max_inner_result_window of"
                  + " [%s] is %d. Use a dedup count of %d or less, or raise"
                  + " index.max_inner_result_window on the index.",
              allowed,
              allowed,
              scan.getOsIndex().getMaxInnerResultWindowIndex(),
              maxInnerResultWindow,
              maxInnerResultWindow);
      throw ErrorReport.wrap(new OpenSearchStatusException(details, RestStatus.BAD_REQUEST))
          .code(ErrorCode.UNSUPPORTED_OPERATION)
          .reason("The dedup count exceeds index.max_inner_result_window.")
          .details(details)
          .build();
    }

    // 2 Push an Aggregate
    // We push down a LITERAL_AGG with dedupNumer for converting the dedup command to aggregate:
    // (1) Pass the dedupNumer to AggregateAnalyzer.processAggregateCalls()
    // (2) Distinguish it from an optimization operator and user defined aggregator.
    // (LITERAL_AGG is used in optimization normally, see {@link SqlKind#LITERAL_AGG})
    List<Integer> newGroupByList = IntStream.range(0, dedupColumns.size()).boxed().toList();
    relBuilder.aggregate(
        relBuilder.groupKey(relBuilder.fields(newGroupByList)),
        relBuilder.literalAgg(dedup.getAllowedDuplication()));

    // add bucket_nullable = false hint
    PPLHintUtils.addIgnoreNullBucketHintToAggregate(relBuilder);
    // add dedup sort hint if input collation is available.
    //
    // The collation's field indices refer to the dedup's input row type (i.e. `project`'s output).
    // Before handing the hint off to AggregateAnalyzer — which resolves indices against the SCAN's
    // row type (`project.getInput()`) — permute each collation index through `project`'s source
    // mapping. If any sort key is a computed column (not a bare `RexInputRef`) we can't push it as
    // an OS `top_hits` sort, so drop the hint entirely and let Calcite restore order post-dedup.
    if (dedup.getInputCollation() != null
        && !dedup.getInputCollation().getFieldCollations().isEmpty()) {
      RelCollation scanCollation = resolveCollationToScanSchema(dedup, project);
      if (scanCollation != null) {
        PPLHintUtils.addDedupSortHintToAggregate(
            relBuilder, scanCollation, project.getInput().getRowType().getFieldNames());
      }
    }
    // peek the aggregate after hint being added
    LogicalAggregate aggregate = (LogicalAggregate) relBuilder.build();
    assert aggregate.getGroupSet().asList().equals(newGroupByList)
        : "The group set of aggregate should be exactly the same as the generated group list";

    CalciteLogicalIndexScan newScan =
        (CalciteLogicalIndexScan) scan.pushDownAggregate(aggregate, targetChildProject);
    if (newScan != null) {
      // Back to original project order
      call.transformTo(newScan.copyWithNewSchema(dedup.getRowType()));
      PlanUtils.tryPruneRelNodes(call);
    }
  }

  /**
   * Rewrite {@code dedup.inputCollation} into scan-schema indices. The collation was captured in
   * {@link org.opensearch.sql.calcite.plan.rule.PPLSimplifyDedupRule} against a specific row type;
   * by the time we reach this rule Calcite may have swapped in a different input, so the
   * collation's indices may be stale. Strategy:
   *
   * <ol>
   *   <li>If the collation's indices are all valid in {@code project}'s output, permute them
   *       through {@code project.getProjects()} into scan indices (mirrors {@code
   *       Project.getMapping} + {@code RelCollations.permute}).
   *   <li>Otherwise, resolve each collation position by name: look up {@code
   *       dedup.inputCollationFieldNames[idx]} in the scan's row type.
   * </ol>
   *
   * A computed-column sort key (non-{@code RexInputRef}) is not pushable as an OS field sort, so
   * returns {@code null} in that case. Returns {@code null} also if any sort key cannot be resolved
   * by either path.
   */
  private static @Nullable RelCollation resolveCollationToScanSchema(
      LogicalDedup dedup, LogicalProject project) {
    RelCollation collation = dedup.getInputCollation();
    int projectOutputSize = project.getRowType().getFieldCount();
    int maxIdx = -1;
    for (RelFieldCollation fc : collation.getFieldCollations()) {
      maxIdx = Math.max(maxIdx, fc.getFieldIndex());
    }
    if (maxIdx < projectOutputSize) {
      List<RexNode> projections = project.getProjects();
      List<RelFieldCollation> remapped = new ArrayList<>();
      for (RelFieldCollation fc : collation.getFieldCollations()) {
        RexNode expr = projections.get(fc.getFieldIndex());
        if (!(expr instanceof RexInputRef ref)) {
          return null;
        }
        remapped.add(fc.withFieldIndex(ref.getIndex()));
      }
      return RelCollations.of(remapped);
    }
    List<String> originalNames = dedup.getInputCollationFieldNames();
    if (originalNames == null) {
      return null;
    }
    List<String> scanNames = project.getInput().getRowType().getFieldNames();
    List<RelFieldCollation> remapped = new ArrayList<>();
    for (RelFieldCollation fc : collation.getFieldCollations()) {
      int oldIdx = fc.getFieldIndex();
      if (oldIdx < 0 || oldIdx >= originalNames.size()) {
        return null;
      }
      int scanIdx = scanNames.indexOf(originalNames.get(oldIdx));
      if (scanIdx < 0) {
        return null;
      }
      remapped.add(fc.withFieldIndex(scanIdx));
    }
    return RelCollations.of(remapped);
  }

  @Value.Immutable
  public interface Config extends OpenSearchRuleConfig {
    // +- LogicalDedup
    //    +- LogicalProject
    //       +- CalciteLogicalIndexScan
    Config DEFAULT =
        ImmutableDedupPushdownRule.Config.builder()
            .build()
            .withDescription("Dedup-to-Aggregate")
            .withOperandSupplier(
                b0 ->
                    b0.operand(LogicalDedup.class)
                        // Cannot push dedup operator if keepEmpty=true
                        .predicate(dedup -> !dedup.getKeepEmpty())
                        .oneInput(
                            b1 ->
                                b1.operand(LogicalProject.class)
                                    .oneInput(
                                        b2 ->
                                            b2.operand(CalciteLogicalIndexScan.class)
                                                .predicate(Config::tableScanChecker)
                                                .noInputs())));

    // +- LogicalDedup
    //    +- LogicalFilter      (e.g. a `where` predicate preserved below dedup by
    //    +- CalciteLogicalIndexScan   PPLSimplifyDedupRule when an upstream `where` is folded
    //                                 into the bucket-non-null filter)
    Config WITH_FILTER =
        ImmutableDedupPushdownRule.Config.builder()
            .build()
            .withDescription("Dedup-to-Aggregate-WithFilter")
            .withOperandSupplier(
                b0 ->
                    b0.operand(LogicalDedup.class)
                        .predicate(dedup -> !dedup.getKeepEmpty())
                        .oneInput(
                            b1 ->
                                b1.operand(LogicalFilter.class)
                                    .oneInput(
                                        b2 ->
                                            b2.operand(CalciteLogicalIndexScan.class)
                                                .predicate(Config::tableScanChecker)
                                                .noInputs())));

    /**
     * Project must be not pushed since the name of expression would lose after project pushed. E.g.
     * in query "eval new_a = a + 1 | dedup b", the "new_a" will lose.
     */
    private static boolean tableScanChecker(AbstractCalciteIndexScan scan) {
      return Predicate.not(AbstractCalciteIndexScan::isLimitPushed)
          .and(AbstractCalciteIndexScan::noAggregatePushed)
          .test(scan);
    }

    @Override
    default DedupPushdownRule toRule() {
      return new DedupPushdownRule(this);
    }
  }
}
