/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.exception;

import org.opensearch.sql.common.error.NonFallbackError;

/** Non-fallback to v2 exception for Calcite. */
public class NonFallbackCalciteException extends QueryEngineException implements NonFallbackError {

  public NonFallbackCalciteException(String message) {
    super(message);
  }

  public NonFallbackCalciteException(String message, Throwable cause) {
    super(message, cause);
  }
}
