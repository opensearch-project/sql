/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.calcite.DataContexts;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

class ResidualPlanTest {

  private final RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();

  @Test
  void evaluatesTheStepsOnTheGivenRowsOnly() {
    StateStore store = new StateStore(2);
    ResidualPlan plan = plan(store, 2, context -> store.enumerable());
    plan.bind(DataContexts.EMPTY);

    List<Object[]> rows = plan.evaluate(List.of(row(1L, "a"), row(2L, "b"), row(3L, "c")), 2);
    assertEquals(2, rows.size());
    assertArrayEquals(row(1L, "a"), rows.get(0));
    assertArrayEquals(row(2L, "b"), rows.get(1));
  }

  @Test
  void aRowOfOneColumnIsAScalarInsideAndAnArrayOutside() {
    StateStore store = new StateStore(1);
    ResidualPlan plan = plan(store, 1, context -> store.enumerable());
    plan.bind(DataContexts.EMPTY);
    List<Object[]> rows = plan.evaluate(List.of(row(7L), row(8L)), 10);
    assertArrayEquals(row(7L), rows.get(0));
    assertArrayEquals(row(8L), rows.get(1));
  }

  @Test
  void noRowsBeforeTheQueryStartsOrAfterItEnds() {
    StateStore store = new StateStore(1);
    ResidualPlan plan = plan(store, 1, context -> store.enumerable());
    assertTrue(plan.evaluate(List.<Object[]>of(row(1L)), 10).isEmpty());

    plan.bind(DataContexts.EMPTY);
    assertEquals(1, plan.evaluate(List.<Object[]>of(row(1L)), 10).size());

    plan.close();
    assertTrue(plan.evaluate(List.<Object[]>of(row(1L)), 10).isEmpty());
    // A late bind after the query ended does not reopen it.
    plan.bind(DataContexts.EMPTY);
    assertTrue(plan.evaluate(List.<Object[]>of(row(1L)), 10).isEmpty());
  }

  @Test
  void aStepThatReadsAllItsInputFirstStopsWhenTheQueryEnds() {
    StateStore store = new StateStore(1);
    AtomicInteger read = new AtomicInteger();
    ResidualPlan[] plan = new ResidualPlan[1];
    plan[0] =
        plan(
            store,
            1,
            context -> {
              // Like a sort: reads every input row before returning the first.
              List<Object> all =
                  store
                      .enumerable()
                      .select(
                          value -> {
                            if (read.incrementAndGet() == 1) {
                              plan[0].close();
                            }
                            return value;
                          })
                      .toList();
              return Linq4j.asEnumerable(all);
            });
    plan[0].bind(DataContexts.EMPTY);

    plan[0].evaluate(List.of(row(1L), row(2L), row(3L)), 10);
    assertEquals(1, read.get());
  }

  @Test
  void concurrentEvaluationsEachReadTheirOwnRows() throws Exception {
    StateStore store = new StateStore(1);
    CyclicBarrier bothReading = new CyclicBarrier(2);
    // Each evaluation reads the store only after the other has started, so a shared view would
    // make one of them see the other's rows.
    ResidualPlan plan =
        plan(
            store,
            1,
            context -> {
              try {
                bothReading.await(10, TimeUnit.SECONDS);
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
              return store.enumerable();
            });
    plan.bind(DataContexts.EMPTY);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<List<Object[]>> first =
          pool.submit(() -> plan.evaluate(List.<Object[]>of(row(1L)), 10));
      Future<List<Object[]>> second =
          pool.submit(() -> plan.evaluate(List.<Object[]>of(row(2L), row(3L)), 10));
      assertEquals(1, first.get(10, TimeUnit.SECONDS).size());
      assertArrayEquals(row(1L), first.get().get(0));
      assertEquals(2, second.get(10, TimeUnit.SECONDS).size());
      assertArrayEquals(row(2L), second.get().get(0));
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void theStoreIsReadableOnlyDuringAnEvaluation() {
    StateStore store = new StateStore(1);
    assertThrows(IllegalStateException.class, store::enumerable);
    store.read(List.<Object[]>of(row(1L)), () -> false, () -> store.enumerable().count());
    assertThrows(IllegalStateException.class, store::enumerable);
    assertThrows(
        IllegalStateException.class,
        () ->
            store.read(List.of(), () -> false, () -> store.read(List.of(), () -> false, () -> 0)));
  }

  private ResidualPlan plan(StateStore store, int columns, Bindable<Object> bindable) {
    RelDataTypeFactory.Builder builder = typeFactory.builder();
    for (int i = 0; i < columns; i++) {
      builder.add("c" + i, typeFactory.createSqlType(SqlTypeName.BIGINT));
    }
    RelDataType rowType = builder.build();
    return new ResidualPlan(bindable, store, rowType);
  }

  private static Object[] row(Object... cells) {
    return cells;
  }
}
