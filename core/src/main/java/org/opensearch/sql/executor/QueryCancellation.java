/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.executor;

import org.opensearch.sql.common.error.ErrorReport;

/**
 * Whether one query was cancelled. Parsing and planning check it and stop with {@link #failure()}.
 * It travels with the query; it holds no global or thread state.
 *
 * <p>A check may throw deep inside planning, where the code around it may catch or wrap the
 * failure. That is safe: the query stays cancelled, so a later check throws again, and its answer
 * is the cancellation's failure ({@link #failureReport}) in place of whatever failure it ended
 * with.
 */
public interface QueryCancellation {

  /** For a query that nothing can cancel. */
  QueryCancellation NONE = () -> null;

  /** What the query must fail with once it is cancelled, or {@code null} while it may run. */
  RuntimeException failure();

  /** Whether the query was cancelled. */
  default boolean isCancelled() {
    return failure() != null;
  }

  /** Throws {@link #failure()} once the query is cancelled, and returns otherwise. */
  default void checkCancelled() {
    RuntimeException failure = failure();
    if (failure != null) {
      throw failure;
    }
  }

  /**
   * What the query answers with once it is cancelled: {@link #failure()} as an {@link ErrorReport},
   * as a stage reports any other failure, so the response has the same fields. It keeps the stage,
   * location and context of {@code replaced} when that is a report, since the query stopped where
   * {@code replaced} was raised. Its code and reason are the cancellation's, not those of {@code
   * replaced}.
   *
   * @param replaced the failure the cancelled query ended with, or null
   * @return the report, or {@code null} while the query may run
   */
  default ErrorReport failureReport(Exception replaced) {
    RuntimeException failure = failure();
    if (failure == null) {
      return null;
    }
    ErrorReport.Builder report = ErrorReport.wrap(failure);
    if (replaced instanceof ErrorReport replacedReport) {
      report.stage(replacedReport.getStage());
      replacedReport.getLocationChain().forEach(report::location);
      replacedReport.getContext().forEach(report::context);
    }
    return report.build();
  }

  /**
   * Whether the request times out by itself, so the query needs no timer of its own. Its threads
   * work on it inside {@link #enterThread} scopes.
   */
  default boolean hasRequestTimeout() {
    return false;
  }

  /**
   * Marks the current thread as working on the query until the returned scope closes. For a query
   * with a request timeout, a cancel interrupts the thread meanwhile, so a blocking wait ends.
   * Close the scope on the same thread.
   */
  default Scope enterThread() {
    return () -> {};
  }

  /** The time a thread works on the query, from {@link #enterThread} until it closes. */
  interface Scope extends AutoCloseable {
    @Override
    void close();
  }
}
