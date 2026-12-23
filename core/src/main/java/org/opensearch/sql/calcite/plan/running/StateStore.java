/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;

/**
 * The rows a running leaf reported, read by {@link StateStoreScan} in the residual plan. Each
 * evaluation reads the one list it was given, through a thread-local, so concurrent evaluations
 * never see each other's rows. A report replaces the list as a whole; a list is not changed after
 * it is handed to an evaluation.
 */
public final class StateStore {

  private final int columnCount;
  private final ThreadLocal<View> view = new ThreadLocal<>();

  public StateStore(int columnCount) {
    this.columnCount = columnCount;
  }

  /**
   * Runs an evaluation that reads these rows until {@code stopped} is true, so a step that reads
   * all of its input first, such as a sort or a filter, stops too.
   */
  <T> T read(List<Object[]> rows, BooleanSupplier stopped, Supplier<T> evaluation) {
    if (view.get() != null) {
      throw new IllegalStateException("A state store view is already being read");
    }
    view.set(new View(rows, stopped));
    try {
      return evaluation.get();
    } finally {
      view.remove();
    }
  }

  /** Called by the generated code of the residual plan. */
  public Enumerable<Object> enumerable() {
    View current = view.get();
    if (current == null) {
      throw new IllegalStateException("A state store is read outside an evaluation");
    }
    BooleanSupplier stopped = current.stopped();
    Enumerable<Object[]> enumerable =
        Linq4j.asEnumerable(current.rows()).takeWhile(row -> !stopped.getAsBoolean());
    // A row of one column is a scalar in Calcite's generated code.
    return columnCount == 1 ? enumerable.select(row -> row[0]) : enumerable.select(row -> row);
  }

  private record View(List<Object[]> rows, BooleanSupplier stopped) {}
}
