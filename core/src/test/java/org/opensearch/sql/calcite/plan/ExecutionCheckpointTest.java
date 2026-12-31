/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.executor.QueryCancellation;

/** The rows a checkpoint hands up, and what it does with its input once the query is cancelled. */
class ExecutionCheckpointTest {

  private volatile boolean cancelled;

  private final QueryCancellation cancellation =
      () -> cancelled ? new IllegalStateException("cancelled") : null;

  private final RecordingInput input = new RecordingInput(List.of(1, 2));

  @Test
  void handsUpEveryRowWhileTheQueryRuns() {
    Enumerator<Integer> rows = ExecutionCheckpoint.checked(input, cancellation).enumerator();

    assertTrue(rows.moveNext());
    assertEquals(1, rows.current());
    assertTrue(rows.moveNext());
    assertEquals(2, rows.current());
    assertFalse(rows.moveNext());
    assertFalse(input.closed);
    rows.close();
    assertTrue(input.closed);
  }

  @Test
  void closesItsInputBeforeItThrowsOnceCancelled() {
    Enumerator<Integer> rows = ExecutionCheckpoint.checked(input, cancellation).enumerator();
    assertTrue(rows.moveNext());

    cancelled = true;

    IllegalStateException failure = assertThrows(IllegalStateException.class, rows::moveNext);
    assertEquals("cancelled", failure.getMessage());
    assertTrue(input.closed);
    // Only the row read before the cancel.
    assertEquals(1, input.moves);
  }

  @Test
  void aFailureToCloseTheInputIsSuppressed() {
    RuntimeException closeFailed = new RuntimeException("close failed");
    input.closeFailure = closeFailed;
    cancelled = true;
    Enumerator<Integer> rows = ExecutionCheckpoint.checked(input, cancellation).enumerator();

    IllegalStateException failure = assertThrows(IllegalStateException.class, rows::moveNext);

    assertEquals("cancelled", failure.getMessage());
    assertArrayEquals(new Throwable[] {closeFailed}, failure.getSuppressed());
  }

  @Test
  void theFirstRowOfACancelledQueryClosesTheInputThatNothingElseCloses() {
    cancelled = true;
    Enumerable<Integer> rows = ExecutionCheckpoint.checked(input, cancellation);

    // Calcite reads the first row when it creates the iterator, which is lost when that fails.
    assertThrows(IllegalStateException.class, rows::iterator);

    assertTrue(input.closed);
    assertEquals(0, input.moves);
  }

  @Test
  void theInputCanBeClosedAgainAfterTheCancel() {
    cancelled = true;
    Enumerator<Integer> rows = ExecutionCheckpoint.checked(input, cancellation).enumerator();
    assertThrows(IllegalStateException.class, rows::moveNext);

    rows.close();

    assertEquals(2, input.closes);
  }

  /** An input that records how it was read and closed. */
  private static final class RecordingInput extends AbstractEnumerable<Integer> {
    private final List<Integer> values;
    int moves;
    int closes;
    boolean closed;
    RuntimeException closeFailure;

    RecordingInput(List<Integer> values) {
      this.values = values;
    }

    @Override
    public Enumerator<Integer> enumerator() {
      Enumerator<Integer> delegate = Linq4j.enumerator(values);
      return new Enumerator<>() {
        @Override
        public Integer current() {
          return delegate.current();
        }

        @Override
        public boolean moveNext() {
          moves++;
          return delegate.moveNext();
        }

        @Override
        public void reset() {
          delegate.reset();
        }

        @Override
        public void close() {
          closes++;
          closed = true;
          if (closeFailure != null) {
            throw closeFailure;
          }
        }
      };
    }
  }
}
