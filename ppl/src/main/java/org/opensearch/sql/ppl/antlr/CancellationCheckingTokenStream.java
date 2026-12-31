/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.ppl.antlr;

import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.TokenSource;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * Checks the query's cancellation every 1,024 token steps, including the steps inside one ANTLR
 * prediction and the lexing of each fetched token. The cancellation's failure is not a {@code
 * RecognitionException}, so the generated parser's catch clauses do not swallow it.
 */
final class CancellationCheckingTokenStream extends CommonTokenStream {

  /** A power of two. */
  static final int CHECK_INTERVAL = 1024;

  private final QueryCancellation cancellation;
  private int steps; // one parse runs on one thread

  CancellationCheckingTokenStream(TokenSource source, QueryCancellation cancellation) {
    super(source);
    this.cancellation = cancellation;
  }

  @Override
  public void consume() {
    if ((++steps & (CHECK_INTERVAL - 1)) == 0) {
      cancellation.checkCancelled();
    }
    super.consume();
  }
}
