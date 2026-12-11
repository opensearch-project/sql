/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.runtime.Bindable;

/**
 * The Calcite steps above a running leaf, compiled once when the query is prepared, with the leaf
 * replaced by a {@link StateStoreScan}. Evaluating it on the rows the leaf reported last gives the
 * query's current result, without re-planning or restarting the query.
 */
public final class ResidualPlan {

  private final Bindable<Object> bindable;
  private final StateStore store;
  private final RelDataType rowType;
  private volatile DataContext dataContext;
  private volatile boolean closed;

  public ResidualPlan(Bindable<Object> bindable, StateStore store, RelDataType rowType) {
    this.bindable = bindable;
    this.store = store;
    this.rowType = rowType;
  }

  /** The row type of the query's result, which is also the row type of each evaluation. */
  public RelDataType rowType() {
    return rowType;
  }

  /** The query's own data context, so the steps read the same parameters and time. */
  public void bind(DataContext dataContext) {
    if (!closed) {
      this.dataContext = dataContext;
    }
  }

  /**
   * Called when the query's own execution ends: finished, failed or cancelled. Later evaluations
   * return no rows, so a merge that arrives late cannot run the steps on a closed context.
   */
  public void close() {
    closed = true;
    dataContext = null;
  }

  /** Whether the query's own execution has ended. */
  public boolean isClosed() {
    return closed;
  }

  /**
   * The current result for the leaf's rows, or an empty list before the query has started or after
   * it has ended. Returns at most {@code maxRows} rows.
   */
  public List<Object[]> evaluate(List<Object[]> leafRows, int maxRows) {
    DataContext context = dataContext;
    if (context == null || closed) {
      return List.of();
    }
    int columns = rowType.getFieldCount();
    return store.read(
        leafRows,
        this::isClosed,
        () -> {
          List<Object[]> rows = new ArrayList<>();
          try (Enumerator<Object> enumerator = bindable.bind(context).enumerator()) {
            // Stops early once the query ends: a slow step must not keep working for it. The store
            // stops too, for a step that reads all of its input before its first row.
            while (rows.size() < maxRows && !closed && enumerator.moveNext()) {
              Object current = enumerator.current();
              // A row of one column is a scalar in Calcite's generated code.
              rows.add(columns == 1 ? new Object[] {current} : (Object[]) current);
            }
          }
          return rows;
        });
  }
}
