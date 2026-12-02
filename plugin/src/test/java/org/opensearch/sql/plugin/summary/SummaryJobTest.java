/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import org.junit.Test;
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule;

public class SummaryJobTest {

  @Test
  public void intervalForNeverOverflows() {
    Instant start = Instant.parse("2026-12-01T00:00:00Z");
    IntervalSchedule year = SummaryJob.intervalFor(366L * 86400, start);
    assertEquals(366 * 1440, year.getInterval());
    assertTrue(year.getNextExecutionTime(start).isAfter(start));
    // 1,500,000 days in minutes is past Integer.MAX_VALUE: refuse it, never wrap to negative.
    assertThrows(
        ArithmeticException.class, () -> SummaryJob.intervalFor(1_500_000L * 86400, start));
  }
}
