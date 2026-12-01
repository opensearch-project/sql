/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptListener;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.util.CancelFlag;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.exception.QueryEngineException;

/**
 * Per-query cap on Volcano rule calls. Planner rules that never converge would otherwise loop until
 * the node runs out of heap (opensearch-project/sql#6007), and planning can't be cancelled.
 *
 * <p>Each {@code CalcitePlanContext} owns a {@link Scope}. Every Volcano planner created while that
 * scope is {@link #install installed} on the thread counts against its budget: the context's own
 * planner, which {@code prepareStatement} reuses, and any planner prepare creates. When the budget
 * runs out, {@link Enforcement#TRUNCATE} raises the planner's {@link CancelFlag}, so Volcano stops
 * exploring and keeps the cheapest plan found so far, and {@link Enforcement#REJECT} fails the
 * query.
 */
public final class RuleCallLimit {
  private static final Logger LOG = LogManager.getLogger(RuleCallLimit.class);

  /** Default for {@code plugins.calcite.planner.rule_call_limit}. */
  public static final int DEFAULT_LIMIT = 100_000;

  /** The setting that controls the limit, named in error messages. */
  public static final String LIMIT_SETTING = "plugins.calcite.planner.rule_call_limit";

  /** The setting that controls the enforcement, named in error messages. */
  public static final String ENFORCEMENT_SETTING =
      "plugins.calcite.planner.rule_call_limit_enforcement";

  private static final ThreadLocal<Scope> CURRENT = new ThreadLocal<>();

  private RuleCallLimit() {}

  /** What to do when a query reaches the limit. */
  public enum Enforcement {
    TRUNCATE,
    REJECT;

    public String value() {
      return name().toLowerCase(Locale.ROOT);
    }

    /** Parses a setting value, case-insensitively. */
    public static Enforcement of(String value) {
      for (Enforcement e : values()) {
        if (e.value().equalsIgnoreCase(value)) {
          return e;
        }
      }
      throw new IllegalArgumentException(
          String.format(
              Locale.ROOT,
              "Invalid value [%s] for [%s]: expected one of [truncate, reject]",
              value,
              ENFORCEMENT_SETTING));
    }
  }

  /** The limit for one query. A limit of 0 or less means no limit. */
  public record Budget(int limit, Enforcement enforcement) {
    public static final Budget UNLIMITED = new Budget(0, Enforcement.TRUNCATE);

    public boolean isLimited() {
      return limit > 0;
    }
  }

  /** Thrown from the planner when a query reaches the limit under {@link Enforcement#REJECT}. */
  public static class ExceededException extends QueryEngineException {
    public ExceededException(int limit) {
      super(
          String.format(
              Locale.ROOT,
              "Query planning exceeded %d rule calls (%s). The query may be too complex to plan, or"
                  + " planner rules may not converge on it.",
              limit,
              LIMIT_SETTING));
    }
  }

  /** Creates the scope for one query. */
  public static Scope newScope(@Nullable Budget budget) {
    return new Scope(budget == null ? Budget.UNLIMITED : budget);
  }

  /**
   * Makes {@code scope} the current one on this thread until the returned handle is closed, so that
   * planners created meanwhile count against it.
   */
  public static Installation install(Scope scope) {
    Scope previous = CURRENT.get();
    CURRENT.set(scope);
    return () -> {
      if (previous == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(previous);
      }
    };
  }

  /** Handle returned by {@link #install}; closing it restores the previous scope. */
  public interface Installation extends AutoCloseable {
    @Override
    void close();
  }

  /**
   * Adds this thread's cancel flag to a planner context, so that it is in place when the planner is
   * constructed. Returns the context unchanged when no limited scope is open.
   */
  public static Context withCancelFlag(Context context) {
    Scope scope = CURRENT.get();
    if (scope == null || !scope.budget.isLimited()) {
      return context;
    }
    return Contexts.chain(Contexts.of(scope.cancelFlag), context);
  }

  /** Makes the planner count its rule calls against this thread's budget, if any. */
  public static void attach(RelOptPlanner planner) {
    Scope scope = CURRENT.get();
    if (scope != null && scope.budget.isLimited()) {
      planner.addListener(scope.listener);
    }
  }

  /** The budget and rule-call count for one query. */
  public static final class Scope {
    private final Budget budget;
    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final CancelFlag cancelFlag = new CancelFlag(cancelled);
    private final Listener listener = new Listener();
    private volatile long ruleCalls = 0;
    private volatile boolean exceeded = false;

    private Scope(Budget budget) {
      this.budget = budget;
    }

    public long ruleCalls() {
      return ruleCalls;
    }

    /** Whether this query reached the limit. */
    public boolean exceeded() {
      return exceeded;
    }

    public Budget budget() {
      return budget;
    }

    private void onRuleCall() {
      if (++ruleCalls <= budget.limit() || exceeded) {
        return;
      }
      exceeded = true;
      if (budget.enforcement() == Enforcement.REJECT) {
        throw new ExceededException(budget.limit());
      }
      LOG.warn(
          "Query planning reached {} rule calls ({}); keeping the cheapest plan found so far.",
          budget.limit(),
          LIMIT_SETTING);
      cancelled.set(true);
    }

    private final class Listener implements RelOptListener {
      @Override
      public void ruleAttempted(RuleAttemptedEvent event) {
        if (event.isBefore()) {
          onRuleCall();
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
    }
  }
}
