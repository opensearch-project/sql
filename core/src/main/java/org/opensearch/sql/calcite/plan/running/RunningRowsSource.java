/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.running;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;

/**
 * A plan leaf whose rows can be reported while the query runs, such as an index scan with a
 * pushed-down aggregation: each report replaces the previous one. Lets the Calcite steps above it
 * produce a current result without waiting for the leaf to finish.
 */
public interface RunningRowsSource extends RelNode {

  /** Whether this leaf can report rows while running in the query being prepared. */
  boolean canReportRunningRows();

  /** The row type the generated code reads from this leaf. */
  RelDataType runningRowType();

  /** Reports this leaf's running rows through the plan that computes the steps above it. */
  void reportRunningRowsThrough(ResidualPlan plan);
}
