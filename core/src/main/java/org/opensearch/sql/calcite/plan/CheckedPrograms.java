/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import com.google.common.collect.Lists;
import java.util.List;
import java.util.Objects;
import org.apache.calcite.plan.RelOptCostImpl;
import org.apache.calcite.plan.RelOptLattice;
import org.apache.calcite.plan.RelOptMaterialization;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRules;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.metadata.ChainedRelMetadataProvider;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.tools.RelBuilder;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * Calcite's standard optimization program ({@code Programs.standard()}), with a cancellation check
 * between its steps, at each node the field-trimming step visits, and before every rule of its last
 * step, the calc step, where chained expressions are merged. The cancellation comes from the
 * planner the program runs on.
 *
 * <p>shortcut: this rebuilds {@code Programs.standard(DefaultRelMetadataProvider.INSTANCE, true)}
 * from Calcite 1.42, step for step, because its steps run Hep planners and a field trimmer that
 * this code cannot reach otherwise. Recheck it when Calcite is upgraded; {@code
 * CalcitePPLCancellationTest} compares the plans of both. The sub-query, decorrelation and measure
 * steps are checked at their boundaries only.
 */
public final class CheckedPrograms {

  private CheckedPrograms() {}

  /** The standard program, checked between steps and inside the trim and calc steps. */
  public static Program standard() {
    RelMetadataProvider metadataProvider = DefaultRelMetadataProvider.INSTANCE;
    List<Program> steps =
        List.of(
            Programs.subQuery(metadataProvider),
            Programs.decorrelate(),
            Programs.measure(metadataProvider),
            CheckedPrograms::trim,
            CheckedPrograms::volcano,
            calc(metadataProvider));
    return (planner, rel, requiredOutputTraits, materializations, lattices) -> {
      QueryCancellation cancellation = PlanningCheckpoints.cancellationOf(planner);
      RelNode current = rel;
      for (Program step : steps) {
        cancellation.checkCancelled();
        current = step.run(planner, current, requiredOutputTraits, materializations, lattices);
      }
      cancellation.checkCancelled();
      return current;
    };
  }

  /** Calcite's trim step, with a trimmer that checks the cancellation at each node it visits. */
  private static RelNode trim(
      RelOptPlanner planner,
      RelNode rel,
      RelTraitSet requiredOutputTraits,
      List<RelOptMaterialization> materializations,
      List<RelOptLattice> lattices) {
    RelBuilder relBuilder = RelFactories.LOGICAL_BUILDER.create(rel.getCluster(), null);
    return new CheckingRelFieldTrimmer(null, relBuilder).trim(rel);
  }

  /** Calcite's Volcano step of the standard program, unchanged. */
  private static RelNode volcano(
      RelOptPlanner planner,
      RelNode rel,
      RelTraitSet requiredOutputTraits,
      List<RelOptMaterialization> materializations,
      List<RelOptLattice> lattices) {
    for (RelOptMaterialization materialization : materializations) {
      planner.addMaterialization(materialization);
    }
    for (RelOptLattice lattice : lattices) {
      planner.addLattice(lattice);
    }
    planner.setRoot(rel);
    final RelNode rootRel2 =
        rel.getTraitSet().equals(requiredOutputTraits)
            ? rel
            : planner.changeTraits(rel, requiredOutputTraits);
    Objects.requireNonNull(rootRel2, "rootRel2");
    planner.setRoot(rootRel2);
    final RelOptPlanner planner2 = planner.chooseDelegate();
    final RelNode rootRel3 = planner2.findBestExp();
    return Objects.requireNonNull(rootRel3, "could not implement exp");
  }

  /**
   * Calcite's calc step ({@code Programs.calc}), whose Hep planner also checks the cancellation of
   * the planner the program runs on before every rule.
   */
  static Program calc(RelMetadataProvider metadataProvider) {
    HepProgramBuilder builder = HepProgram.builder();
    for (RelOptRule rule : RelOptRules.CALC_RULES) {
      builder.addRuleInstance(rule);
    }
    HepProgram program = builder.build();
    return (planner, rel, requiredOutputTraits, materializations, lattices) -> {
      HepPlanner hepPlanner = new HepPlanner(program, null, true, null, RelOptCostImpl.FACTORY);
      PlanningCheckpoints.checkBeforeEveryRule(
          hepPlanner, PlanningCheckpoints.cancellationOf(planner));
      List<RelMetadataProvider> list = Lists.newArrayList(metadataProvider);
      hepPlanner.registerMetadataProviders(list);
      for (RelOptMaterialization materialization : materializations) {
        hepPlanner.addMaterialization(materialization);
      }
      for (RelOptLattice lattice : lattices) {
        hepPlanner.addLattice(lattice);
      }
      rel.getCluster().setMetadataProvider(ChainedRelMetadataProvider.of(list));
      hepPlanner.setRoot(rel);
      return hepPlanner.findBestExp();
    };
  }
}
