/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.BlockStatement;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.GotoExpressionKind;
import org.apache.calcite.linq4j.tree.GotoStatement;
import org.apache.calcite.linq4j.tree.Statement;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCost;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * A pass-through step that checks the query's {@link QueryCancellation} before every row it hands
 * up.
 *
 * <p>Joins, aggregations, sorts, windows and set operations can read much of their input before
 * they return a row, so a cancelled query used to run until they were done. {@link #insert} puts a
 * checkpoint over each of their inputs just before code generation. It runs after planning, costs
 * nothing in the plan, and explains as its input, so plans and profiles do not show it.
 *
 * <p>Work an operator does between two input rows is not checked, such as a nested loop join that
 * compares many buffered inner rows to one outer row and returns few of them.
 */
public final class ExecutionCheckpoint extends SingleRel implements EnumerableRel {

  private static final Logger LOG = LogManager.getLogger(ExecutionCheckpoint.class);

  private final QueryCancellation cancellation;

  private ExecutionCheckpoint(
      RelOptCluster cluster, RelTraitSet traits, RelNode input, QueryCancellation cancellation) {
    super(cluster, traits, input);
    this.cancellation = cancellation;
  }

  /**
   * Returns {@code rel} with a checkpoint for {@code cancellation} over each input of every
   * operator that buffers it. The checkpoint is a safety net, so this never fails a plan: on any
   * error it returns {@code rel}, without the checkpoints not yet placed.
   */
  public static RelNode insert(RelNode rel, QueryCancellation cancellation) {
    try {
      RelNode checked = insertBelow(rel, cancellation, new IdentityHashMap<>());
      // The rows the plan returns are read back into the response, after a sort or an aggregation
      // has handed them over, so they are checked too. A scan that is the whole plan is run as a
      // scan, which checks each row itself.
      return checked instanceof EnumerableRel
              && !(checked instanceof Scannable)
              && !(checked instanceof ExecutionCheckpoint)
          ? new ExecutionCheckpoint(
              checked.getCluster(), checked.getTraitSet(), checked, cancellation)
          : checked;
    } catch (RuntimeException | StackOverflowError e) {
      LOG.warn("Running the plan without execution checkpoints", e);
      return rel;
    }
  }

  /** {@code done} maps each node already visited, so a subtree the plan shares is visited once. */
  private static RelNode insertBelow(
      RelNode rel, QueryCancellation cancellation, Map<RelNode, RelNode> done) {
    RelNode result = done.get(rel);
    if (result == null) {
      result = checkInputs(rel, cancellation, done);
      done.put(rel, result);
    }
    return result;
  }

  private static RelNode checkInputs(
      RelNode rel, QueryCancellation cancellation, Map<RelNode, RelNode> done) {
    List<RelNode> inputs = rel.getInputs();
    if (inputs.isEmpty()) {
      return rel;
    }
    boolean buffers = buffersInput(rel);
    List<RelNode> checked = new ArrayList<>(inputs.size());
    boolean changed = false;
    for (RelNode input : inputs) {
      RelNode newInput = insertBelow(input, cancellation, done);
      // Not twice over one input, so a plan that is inserted again keeps its checkpoints.
      if (buffers
          && newInput instanceof EnumerableRel
          && !(newInput instanceof ExecutionCheckpoint)) {
        newInput =
            new ExecutionCheckpoint(
                newInput.getCluster(), newInput.getTraitSet(), newInput, cancellation);
      }
      changed |= newInput != input;
      checked.add(newInput);
    }
    if (!changed) {
      return rel;
    }
    try {
      return rel.copy(rel.getTraitSet(), checked);
    } catch (RuntimeException | AssertionError copyFailed) {
      // A merge join's constructor checks its inputs' collation, which the calc step drops from
      // the inputs it rebuilds, so no copy of it passes. Its inputs are replaced in place, as the
      // calc step's Hep planner itself builds the final plan. This is the query's own final plan,
      // so nothing else sees the change.
      return replaceInputs(rel, inputs, checked, copyFailed);
    }
  }

  private static RelNode replaceInputs(
      RelNode rel, List<RelNode> inputs, List<RelNode> checked, Throwable copyFailed) {
    try {
      for (int i = 0; i < checked.size(); i++) {
        if (checked.get(i) != inputs.get(i)) {
          rel.replaceInput(i, checked.get(i));
        }
      }
    } catch (RuntimeException e) {
      // AbstractRelNode.replaceInput throws for a class that does not override it.
      e.addSuppressed(copyFailed);
      LOG.warn("Keeping {} without some execution checkpoints below it", rel.getRelTypeName(), e);
    }
    return rel;
  }

  private static boolean buffersInput(RelNode rel) {
    return rel instanceof Join
        || rel instanceof Correlate
        || rel instanceof Aggregate
        || rel instanceof Sort
        || rel instanceof Window
        || rel instanceof SetOp;
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new ExecutionCheckpoint(getCluster(), traitSet, sole(inputs), cancellation);
  }

  @Override
  public @Nullable RelOptCost computeSelfCost(RelOptPlanner planner, RelMetadataQuery mq) {
    return planner.getCostFactory().makeZeroCost();
  }

  /** Explains as its input, so a plan reads the same with or without checkpoints. */
  @Override
  public void explain(RelWriter pw) {
    getInput().explain(pw);
  }

  @Override
  public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
    Result input = implementor.visitChild(this, 0, (EnumerableRel) getInput(), pref);
    Expression stashed = implementor.stash(cancellation, QueryCancellation.class);
    return new Result(checkReturned(input.block, stashed), input.physType, input.format);
  }

  /**
   * Rewrites {@code return input;} at the end of {@code block} to return {@code checked(input,
   * cancellation)}.
   */
  private static BlockStatement checkReturned(BlockStatement block, Expression cancellation) {
    List<Statement> statements = block.statements;
    if (statements.isEmpty()
        || !(statements.get(statements.size() - 1) instanceof GotoStatement last)
        || last.kind != GotoExpressionKind.Return
        || last.expression == null) {
      LOG.debug("No execution checkpoint: the generated block does not end in a return");
      return block;
    }
    BlockBuilder builder = new BlockBuilder();
    for (int i = 0; i < statements.size() - 1; i++) {
      builder.add(statements.get(i));
    }
    builder.add(
        Expressions.return_(
            last.labelTarget,
            Expressions.call(ExecutionCheckpoint.class, "checked", last.expression, cancellation)));
    return builder.toBlock();
  }

  /**
   * Called by generated code: {@code input}, whose enumerators check {@code cancellation} before
   * every row and, once the query is cancelled, close their input and throw its failure.
   */
  public static <T> Enumerable<T> checked(Enumerable<T> input, QueryCancellation cancellation) {
    return new AbstractEnumerable<>() {
      @Override
      public Enumerator<T> enumerator() {
        return new CheckedEnumerator<>(input.enumerator(), cancellation);
      }
    };
  }

  private static final class CheckedEnumerator<T> implements Enumerator<T> {
    private final Enumerator<T> rows;
    private final QueryCancellation cancellation;

    private CheckedEnumerator(Enumerator<T> rows, QueryCancellation cancellation) {
      this.rows = rows;
      this.cancellation = cancellation;
    }

    @Override
    public T current() {
      return rows.current();
    }

    /**
     * Closes the input before it throws. Calcite does not close a chain of operators whose first
     * row fails, so a scan below, for example on a join's probe side, would otherwise keep its
     * point in time open until it expires. Only the input below this checkpoint is closed. Calcite
     * may close the input again later.
     */
    @Override
    public boolean moveNext() {
      RuntimeException failure = cancellation.failure();
      if (failure != null) {
        try {
          rows.close();
        } catch (RuntimeException closeFailed) {
          failure.addSuppressed(closeFailed);
        }
        throw failure;
      }
      return rows.moveNext();
    }

    @Override
    public void reset() {
      rows.reset();
    }

    @Override
    public void close() {
      rows.close();
    }
  }
}
