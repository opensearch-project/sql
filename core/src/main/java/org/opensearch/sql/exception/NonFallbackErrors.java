/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.exception;

import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.common.error.NonFallbackError;

/** Decides whether a Calcite failure may be retried on the legacy engine. */
public final class NonFallbackErrors {
  private NonFallbackErrors() {}

  /**
   * Whether {@code t}, or anything in its cause chain (ErrorReport, SQLException, plain wrappers),
   * is a {@link NonFallbackError} or a cancelled task. Stage handlers wrap every failure, so a test
   * on the top exception alone misses them.
   */
  public static boolean isNonFallback(Throwable t) {
    // The depth bound only guards against a cause cycle.
    for (int depth = 0; t != null && depth < 64; depth++, t = t.getCause()) {
      if (t instanceof NonFallbackError || t instanceof TaskCancelledException) {
        return true;
      }
    }
    return false;
  }
}
