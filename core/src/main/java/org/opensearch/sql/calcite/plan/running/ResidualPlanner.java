/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.apache.calcite.adapter.enumerable.EnumerableCalc;
import org.apache.calcite.adapter.enumerable.EnumerableLimit;
import org.apache.calcite.adapter.enumerable.EnumerableLimitSort;
import org.apache.calcite.adapter.enumerable.EnumerableSort;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Finds the plans whose current result can be computed while they run, and builds their residual
 * plan: a single running leaf with only row steps above it. Anything else is not eligible and runs
 * as before, without a current result.
 */
public final class ResidualPlanner {

  /**
   * Steps that compute their output from the rows below them alone, so re-running them on a newer
   * set of leaf rows gives the current result: eval, fields, where, sort and head. Subclasses count
   * too: a sort under the system limit is planned as a top-k, a subclass of the limit sort.
   */
  private static final Set<Class<? extends RelNode>> ROW_STEPS =
      Set.of(
          EnumerableCalc.class,
          EnumerableSort.class,
          EnumerableLimit.class,
          EnumerableLimitSort.class);

  private ResidualPlanner() {}

  /**
   * The plan's running leaf, if the plan is a single running leaf with only row steps above and its
   * result has no column whose running and final values could be converted differently.
   */
  public static Optional<RunningRowsSource> runningLeaf(RelNode root) {
    if (!convertsLikeFinalRows(root.getRowType())) {
      return Optional.empty();
    }
    List<RelNode> leaves = new ArrayList<>();
    if (!collect(root, leaves) || leaves.size() != 1) {
      return Optional.empty();
    }
    return leaves.getFirst() instanceof RunningRowsSource source && source.canReportRunningRows()
        ? Optional.of(source)
        : Optional.empty();
  }

  /**
   * Final rows are read through JDBC accessors, which turn a struct, a standard date and time or
   * binary data into other objects, also inside an array or a map; a running result is the steps'
   * raw output. Other types read the same.
   */
  static boolean convertsLikeFinalRows(RelDataType rowType) {
    return rowType.getFieldList().stream().allMatch(field -> readsLikeFinal(field.getType()));
  }

  private static boolean readsLikeFinal(RelDataType type) {
    if (NOT_LIKE_FINAL.contains(type.getSqlTypeName())
        || SqlTypeName.INTERVAL_TYPES.contains(type.getSqlTypeName())) {
      return false;
    }
    if (type.getComponentType() != null && !readsLikeFinal(type.getComponentType())) {
      return false;
    }
    return type.getKeyType() == null
        || (readsLikeFinal(type.getKeyType()) && readsLikeFinal(type.getValueType()));
  }

  private static final Set<SqlTypeName> NOT_LIKE_FINAL =
      Set.of(
          SqlTypeName.ROW,
          SqlTypeName.STRUCTURED,
          SqlTypeName.DATE,
          SqlTypeName.TIME,
          SqlTypeName.TIME_WITH_LOCAL_TIME_ZONE,
          SqlTypeName.TIMESTAMP,
          SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
          SqlTypeName.TIME_TZ,
          SqlTypeName.TIMESTAMP_TZ,
          SqlTypeName.BINARY,
          SqlTypeName.VARBINARY);

  /** False if a step is not a row step; collects the leaves otherwise. */
  private static boolean collect(RelNode node, List<RelNode> leaves) {
    if (node.getInputs().isEmpty()) {
      leaves.add(node);
      return true;
    }
    if (ROW_STEPS.stream().noneMatch(step -> step.isInstance(node))) {
      return false;
    }
    for (RelNode input : node.getInputs()) {
      if (!collect(input, leaves)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Compiles the steps above the leaf, with the leaf replaced by a scan of a {@link StateStore}.
   *
   * @param compile compiles a plan with the same root as {@code root} into a bindable
   */
  public static ResidualPlan plan(
      RelNode root,
      RunningRowsSource leaf,
      RelDataType resultRowType,
      Function<RelNode, Bindable<Object>> compile) {
    StateStore store = new StateStore(leaf.getRowType().getFieldCount());
    StateStoreScan scan =
        new StateStoreScan(
            leaf.getCluster(), leaf.getTraitSet(), leaf.getRowType(), leaf.runningRowType(), store);
    return new ResidualPlan(compile.apply(replace(root, leaf, scan)), store, resultRowType);
  }

  private static RelNode replace(RelNode node, RelNode leaf, RelNode replacement) {
    if (node == leaf) {
      return replacement;
    }
    List<RelNode> inputs = new ArrayList<>(node.getInputs().size());
    for (RelNode input : node.getInputs()) {
      inputs.add(replace(input, leaf, replacement));
    }
    return node.copy(node.getTraitSet(), inputs);
  }
}
