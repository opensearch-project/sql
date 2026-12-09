/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import java.util.List;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.adapter.enumerable.PhysType;
import org.apache.calcite.adapter.enumerable.PhysTypeImpl;
import org.apache.calcite.linq4j.tree.Blocks;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.type.RelDataType;

/**
 * The leaf of a residual plan: replays the rows a running leaf reported last, from a {@link
 * StateStore}, in place of that leaf.
 */
public final class StateStoreScan extends AbstractRelNode implements EnumerableRel {

  private final StateStore store;
  private final RelDataType physicalRowType;

  StateStoreScan(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelDataType rowType,
      RelDataType physicalRowType,
      StateStore store) {
    super(cluster, traitSet);
    this.rowType = rowType;
    this.physicalRowType = physicalRowType;
    this.store = store;
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new StateStoreScan(getCluster(), traitSet, rowType, physicalRowType, store);
  }

  @Override
  public RelWriter explainTerms(RelWriter pw) {
    return super.explainTerms(pw).item("rowType", rowType.getFullTypeString());
  }

  @Override
  public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
    PhysType physType =
        PhysTypeImpl.of(implementor.getTypeFactory(), physicalRowType, pref.preferArray());
    return implementor.result(
        physType,
        Blocks.toBlock(Expressions.call(implementor.stash(store, StateStore.class), "enumerable")));
  }
}
