/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.junit.jupiter.api.Test;

class OpenSearchRelFieldTrimmerTest {

  /**
   * A one-row {@code Values} with no columns (what a fully trimmed global aggregate reduces to)
   * made Calcite's "keep the last field" fallback compute {@code range(-1, 0)} and fail with "Index
   * -1 out of bounds for length 0" (opensearch-project/sql#5984).
   */
  @Test
  void trimsOneRowValuesWithoutColumns() {
    RelBuilder builder = RelBuilder.create(Frameworks.newConfigBuilder().build());
    RelDataType noColumns = builder.getTypeFactory().builder().build();
    LogicalValues values =
        LogicalValues.create(
            builder.getCluster(),
            noColumns,
            ImmutableList.<ImmutableList<RexLiteral>>of(ImmutableList.of()));

    RelNode root = builder.push(values).aggregate(builder.groupKey(), builder.count()).build();

    RelNode trimmed = new OpenSearchRelFieldTrimmer(null, builder).trim(root);

    assertEquals(1, trimmed.getRowType().getFieldCount());
  }
}
