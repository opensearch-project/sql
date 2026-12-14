/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.executor;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class WarningTest {

  @Test
  void partialResultIsDetectedByType() {
    assertTrue(
        Warning.hasPartialResult(
            List.of(
                new Warning("OTHER", "m", null),
                new Warning(Warning.TYPE_PARTIAL_RESULT, "m", "d"))));
  }

  @Test
  void noPartialResultWarningMeansComplete() {
    assertFalse(Warning.hasPartialResult(null));
    assertFalse(Warning.hasPartialResult(List.of()));
    assertFalse(Warning.hasPartialResult(List.of(new Warning("OTHER", "m", null))));
  }
}
