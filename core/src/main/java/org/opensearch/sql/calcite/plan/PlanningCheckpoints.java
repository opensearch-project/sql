/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.RelOptListener;
import org.apache.calcite.plan.RelOptPlanner;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * Where planning checks whether its query was cancelled. The query's {@link QueryCancellation}
 * travels in the planner's {@link Context}, so planner code finds it from the planner it runs on.
 *
 * <p>The checks sit between units of planning work: before every planner rule, at each analyzed
 * plan node and expression, between the steps of the optimization program and before code
 * generation. A single long Calcite call between two checks is not cut short, except where it
 * visits a field reference (see {@link CheckedInputRef}).
 */
public final class PlanningCheckpoints {

  private PlanningCheckpoints() {}

  /** The cancellation in {@code context}, or {@link QueryCancellation#NONE}. */
  public static QueryCancellation cancellationOf(@Nullable Context context) {
    return context == null
        ? QueryCancellation.NONE
        : context.maybeUnwrap(QueryCancellation.class).orElse(QueryCancellation.NONE);
  }

  /** The cancellation of the query {@code planner} plans, or {@link QueryCancellation#NONE}. */
  public static QueryCancellation cancellationOf(RelOptPlanner planner) {
    return cancellationOf(planner.getContext());
  }

  /**
   * A listener that checks {@code cancellation} before every rule a planner attempts, on a Hep
   * planner and on Volcano. Volcano wraps what a listener throws in "Error while applying rule".
   */
  public static RelOptListener beforeEveryRule(QueryCancellation cancellation) {
    return new RelOptListener() {
      @Override
      public void ruleAttempted(RuleAttemptedEvent event) {
        if (event.isBefore()) {
          cancellation.checkCancelled();
        }
      }

      @Override
      public void relEquivalenceFound(RelEquivalenceEvent event) {}

      @Override
      public void ruleProductionSucceeded(RuleProductionEvent event) {}

      @Override
      public void relDiscarded(RelDiscardedEvent event) {}

      @Override
      public void relChosen(RelChosenEvent event) {}
    };
  }

  /** Makes {@code planner} check {@code cancellation} before every rule, unless it is NONE. */
  public static void checkBeforeEveryRule(RelOptPlanner planner, QueryCancellation cancellation) {
    if (cancellation != QueryCancellation.NONE) {
      planner.addListener(beforeEveryRule(cancellation));
    }
  }
}
