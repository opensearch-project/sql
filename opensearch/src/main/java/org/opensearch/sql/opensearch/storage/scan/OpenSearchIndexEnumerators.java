/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Tracks the index enumerators opened by the current query scope so a failed query can close every
 * scan it started. Calcite may call {@code moveNext()} from a constructor such as {@code
 * MergeJoinEnumerator}; if that call throws, the caller never receives an enumerator it can close.
 * Closing only the scan that failed is not enough, because the other side of a join may already
 * have opened a PIT.
 *
 * <p>Scopes nest. An inner query on the same thread closes only the scans it opened.
 */
final class OpenSearchIndexEnumerators {

  private static final Logger LOG = LogManager.getLogger(OpenSearchIndexEnumerators.class);

  private static final ThreadLocal<Deque<Set<OpenSearchIndexEnumerator>>> SCOPES =
      ThreadLocal.withInitial(ArrayDeque::new);

  private OpenSearchIndexEnumerators() {}

  /** Starts a nested scope for one query execution. */
  static void enter() {
    SCOPES.get().push(newScope());
  }

  static void register(OpenSearchIndexEnumerator enumerator) {
    currentScope().add(enumerator);
  }

  static void unregister(OpenSearchIndexEnumerator enumerator) {
    Deque<Set<OpenSearchIndexEnumerator>> scopes = SCOPES.get();
    for (Set<OpenSearchIndexEnumerator> scope : scopes) {
      scope.remove(enumerator);
    }
    dropEmptyScopes(scopes);
  }

  /**
   * Closes every enumerator still open in the current scope and leaves that scope. Safe to call
   * more than once.
   */
  static void closeCurrent() {
    Deque<Set<OpenSearchIndexEnumerator>> scopes = SCOPES.get();
    if (scopes.isEmpty()) {
      SCOPES.remove();
      return;
    }
    List<OpenSearchIndexEnumerator> toClose = new ArrayList<>(scopes.pop());
    dropEmptyScopes(scopes);
    for (OpenSearchIndexEnumerator enumerator : toClose) {
      try {
        enumerator.close();
      } catch (RuntimeException e) {
        // Keep closing the rest. The query failure that triggered cleanup is the error to report.
        LOG.warn("Failed to close PIT {} while cleaning up a query scan", enumerator.pitId(), e);
      }
    }
  }

  private static Set<OpenSearchIndexEnumerator> currentScope() {
    Deque<Set<OpenSearchIndexEnumerator>> scopes = SCOPES.get();
    if (scopes.isEmpty()) {
      // Unit tests and other callers may open a scan without an engine scope.
      scopes.push(newScope());
    }
    return scopes.peek();
  }

  private static Set<OpenSearchIndexEnumerator> newScope() {
    return Collections.newSetFromMap(new IdentityHashMap<>());
  }

  private static void dropEmptyScopes(Deque<Set<OpenSearchIndexEnumerator>> scopes) {
    if (scopes.isEmpty()) {
      SCOPES.remove();
    }
  }
}
