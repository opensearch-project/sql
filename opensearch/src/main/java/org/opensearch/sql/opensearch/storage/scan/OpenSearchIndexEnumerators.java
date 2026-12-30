/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * Tracks the index enumerators opened on this thread so a failed query can close every scan it
 * started. Calcite may call {@code moveNext()} from a constructor such as {@code
 * MergeJoinEnumerator}; if that call throws, the caller never receives an enumerator it can close.
 * Closing only the scan that failed is not enough, because the other side of a join may already
 * have opened a PIT.
 */
final class OpenSearchIndexEnumerators {

  private static final ThreadLocal<Set<OpenSearchIndexEnumerator>> OPEN =
      ThreadLocal.withInitial(() -> Collections.newSetFromMap(new IdentityHashMap<>()));

  private OpenSearchIndexEnumerators() {}

  static void register(OpenSearchIndexEnumerator enumerator) {
    OPEN.get().add(enumerator);
  }

  static void unregister(OpenSearchIndexEnumerator enumerator) {
    Set<OpenSearchIndexEnumerator> open = OPEN.get();
    open.remove(enumerator);
    if (open.isEmpty()) {
      OPEN.remove();
    }
  }

  /** Closes every enumerator still open on this thread. Safe to call more than once. */
  static void closeAll() {
    Set<OpenSearchIndexEnumerator> open = OPEN.get();
    if (open.isEmpty()) {
      OPEN.remove();
      return;
    }
    List<OpenSearchIndexEnumerator> toClose = new ArrayList<>(open);
    OPEN.remove();
    for (OpenSearchIndexEnumerator enumerator : toClose) {
      try {
        enumerator.close();
      } catch (RuntimeException ignored) {
        // Keep closing the rest. The query failure that triggered cleanup is the error to report.
      }
    }
  }
}
