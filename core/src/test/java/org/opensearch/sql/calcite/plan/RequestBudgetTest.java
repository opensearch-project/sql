/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.calcite.plan.RequestBudget.Limits;
import org.opensearch.sql.calcite.plan.RequestBudget.Mode;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.common.error.QueryDeadlineExceededException;
import org.opensearch.sql.common.error.ResourceLimitExceededException;
import org.opensearch.sql.exception.NonFallbackCalciteException;
import org.opensearch.sql.exception.NonFallbackErrors;

class RequestBudgetTest {
  private final AtomicLong nanos = new AtomicLong(1_000);
  private final AtomicLong bytes = new AtomicLong(0);
  private final AtomicBoolean cancelled = new AtomicBoolean(false);

  private RequestBudget budget(Mode mode, long timeoutMs, long maxBytes) {
    return new RequestBudget(
        new Limits(mode, timeoutMs, maxBytes), nanos::get, bytes::get, cancelled::get);
  }

  private void advanceMillis(long ms) {
    nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms));
  }

  @Test
  void offModeCheckIsNoOpEvenWhenCancelledAndPastDeadline() {
    RequestBudget b = budget(Mode.OFF, 1, 1);
    b.setDeadlineNanos(nanos.get());
    cancelled.set(true);
    advanceMillis(10);
    bytes.set(100);
    assertDoesNotThrow(() -> b.check("x"));
  }

  @Test
  void checkOrderIsCancelThenDeadlineThenBudget() {
    RequestBudget b = budget(Mode.ENFORCE, 1, 0);
    b.setDeadlineNanos(nanos.get() + TimeUnit.MILLISECONDS.toNanos(5));
    advanceMillis(10); // past the deadline and the wall budget
    assertThrows(QueryDeadlineExceededException.class, () -> b.check("x"));
    cancelled.set(true);
    assertThrows(TaskCancelledException.class, () -> b.check("x"));
  }

  @Test
  void logOnlyEnforcesCancelAndDeadlineButNotBudgets() {
    RequestBudget b = budget(Mode.LOG_ONLY, 1, 1);
    advanceMillis(10);
    bytes.set(100);
    b.enterThread();
    bytes.set(300);
    assertDoesNotThrow(() -> b.check("x"));
    assertDoesNotThrow(() -> b.check("x"));
    b.setDeadlineNanos(nanos.get());
    assertThrows(QueryDeadlineExceededException.class, () -> b.check("x"));
    cancelled.set(true);
    assertThrows(TaskCancelledException.class, () -> b.check("x"));
  }

  @Test
  void enforceThrowsResourceLimitWithCodeOnWallBudget() {
    RequestBudget b = budget(Mode.ENFORCE, 5, 0);
    advanceMillis(5);
    assertDoesNotThrow(() -> b.check("x"));
    advanceMillis(1);
    ErrorReport e = assertThrows(ErrorReport.class, () -> b.check("rule"));
    assertTrue(e.getCause() instanceof ResourceLimitExceededException);
    assertEquals(ErrorCode.RESOURCE_LIMIT_EXCEEDED, e.getCode());
    assertTrue(e.getCause().getMessage().contains(RequestBudget.TIMEOUT_SETTING));
    assertTrue(e.getCause().getMessage().contains("rule"));
  }

  @Test
  void enforceThrowsOnAllocatedBytesOfThisThreadSinceEnter() {
    RequestBudget b = budget(Mode.ENFORCE, 0, 1000);
    bytes.set(5_000); // allocated before the query reached this thread
    b.enterThread();
    bytes.set(5_900);
    assertDoesNotThrow(() -> b.check("x"));
    bytes.set(6_100);
    ErrorReport e = assertThrows(ErrorReport.class, () -> b.check("x"));
    assertTrue(e.getCause().getMessage().contains(RequestBudget.ALLOCATION_SETTING));
  }

  @Test
  void enterThreadResetsBaselineAndExitThreadBanksTheDelta() {
    RequestBudget b = budget(Mode.ENFORCE, 0, 1000);
    b.enterThread();
    bytes.set(600);
    b.exitThread();
    bytes.set(10_000);
    b.enterThread(); // next thread hop: the 9400 bytes in between are not the query's
    bytes.set(10_300);
    assertEquals(900, b.allocatedBytes());
    assertDoesNotThrow(() -> b.check("x"));
    bytes.set(10_500);
    assertThrows(ErrorReport.class, () -> b.check("x"));
  }

  @Test
  void unlimitedBudgetsNeverThrow() {
    RequestBudget b = budget(Mode.ENFORCE, 0, 0);
    b.enterThread();
    advanceMillis(1_000_000);
    bytes.set(Long.MAX_VALUE / 2);
    assertDoesNotThrow(() -> b.check("x"));
  }

  @Test
  void deadlineMessageNamesSettingSiteAndStage() {
    RequestBudget b = budget(Mode.LOG_ONLY, 0, 0);
    b.setDeadlineNanos(nanos.get());
    b.enterStage("optimize");
    QueryDeadlineExceededException e =
        assertThrows(QueryDeadlineExceededException.class, () -> b.check("volcano"));
    assertTrue(e.getMessage().contains("plugins.ppl.query.timeout"), e.getMessage());
    assertTrue(e.getMessage().contains("volcano"), e.getMessage());
    assertTrue(e.getMessage().contains("optimize"), e.getMessage());
  }

  @Test
  void noDeadlineMeansNoTimeout() {
    RequestBudget b = budget(Mode.ENFORCE, 0, 0);
    advanceMillis(1_000_000);
    assertDoesNotThrow(() -> b.check("x"));
  }

  @Test
  void stageAccountingAccumulatesWallAndBytes() {
    RequestBudget b = budget(Mode.LOG_ONLY, 0, 0);
    b.enterStage("analyze");
    advanceMillis(3);
    bytes.addAndGet(100);
    b.exitStage("analyze");
    b.enterStage("analyze");
    advanceMillis(2);
    bytes.addAndGet(50);
    b.exitStage("analyze");
    assertEquals(TimeUnit.MILLISECONDS.toNanos(5), b.stageWallNanos("analyze"));
    assertEquals(150, b.stageAllocatedBytes("analyze"));
    assertEquals(0, b.stageWallNanos("optimize"));
  }

  @Test
  void installExposesTokenToThreadAndRestoresPrevious() {
    RequestBudget outer = budget(Mode.LOG_ONLY, 0, 0);
    RequestBudget inner = budget(Mode.LOG_ONLY, 0, 0);
    assertNull(RequestBudget.current());
    try (RequestBudget.Installation ignored = RequestBudget.install(outer)) {
      assertSame(outer, RequestBudget.current());
      try (RequestBudget.Installation ignored2 = RequestBudget.install(inner)) {
        assertSame(inner, RequestBudget.current());
      }
      assertSame(outer, RequestBudget.current());
    }
    assertNull(RequestBudget.current());
  }

  @Test
  void allThreeExceptionsKeepTheirTypeThroughWrapping() {
    RuntimeException[] thrown = new RuntimeException[3];
    RequestBudget wall = budget(Mode.ENFORCE, 1, 0);
    advanceMillis(5);
    thrown[0] = assertThrows(RuntimeException.class, () -> wall.check("x"));
    RequestBudget dl = budget(Mode.LOG_ONLY, 0, 0);
    dl.setDeadlineNanos(nanos.get());
    thrown[1] = assertThrows(RuntimeException.class, () -> dl.check("x"));
    cancelled.set(true);
    thrown[2] = assertThrows(RuntimeException.class, () -> budget(Mode.LOG_ONLY, 0, 0).check("x"));
    for (RuntimeException e : thrown) {
      Throwable wrapped =
          ErrorReport.wrap(new RuntimeException(new SQLException("planning", e))).build();
      assertTrue(NonFallbackErrors.isNonFallback(wrapped), e.getClass().getName());
    }
    // the typed cause is still reachable under the wrappers
    assertNotNull(thrown[1].getMessage());
    assertTrue(NonFallbackErrors.isNonFallback(new NonFallbackCalciteException("x")));
    assertTrue(!NonFallbackErrors.isNonFallback(new IllegalStateException("x")));
  }

  /** Overhead of an unlimited and a limited check, printed so the report can quote it. */
  @Test
  void checkOverheadStaysSmall() {
    RequestBudget limited =
        new RequestBudget(new Limits(Mode.ENFORCE, 3_600_000, Long.MAX_VALUE / 2));
    limited.setDeadlineNanos(System.nanoTime() + TimeUnit.HOURS.toNanos(1));
    limited.enterThread();
    RequestBudget unlimited = new RequestBudget(new Limits(Mode.ENFORCE, 0, 0));
    double limitedNs = nsPerCall(limited);
    double unlimitedNs = nsPerCall(unlimited);
    System.out.printf(
        "RequestBudget.check: %.1f ns/call limited, %.1f ns/call unlimited%n",
        limitedNs, unlimitedNs);
    // loose ceilings: catches an accidental lock or allocation, not a slow CI box
    assertTrue(limitedNs < 2_000, "limited " + limitedNs);
    assertTrue(unlimitedNs < 1_000, "unlimited " + unlimitedNs);
  }

  private static double nsPerCall(RequestBudget b) {
    for (int i = 0; i < 2_000_000; i++) {
      b.check("warmup");
    }
    int n = 5_000_000;
    long t0 = System.nanoTime();
    for (int i = 0; i < n; i++) {
      b.check("bench");
    }
    return (System.nanoTime() - t0) / (double) n;
  }
}
