/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.externalize.RelJsonWriter;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.junit.jupiter.api.Test;

class JsonTreeRelWriterTest {

  /** percentile_approx / median carry a SqlTypeName flag literal, which stock RelJson rejects. */
  @Test
  void serializesSqlTypeNameFlagLiteral() {
    RelBuilder b = RelBuilder.create(Frameworks.newConfigBuilder().build());
    RelNode rel =
        b.values(new String[] {"x"}, 1)
            .project(b.getRexBuilder().makeFlag(SqlTypeName.DOUBLE))
            .build();
    RelJsonWriter writer = JsonTreeRelWriter.create();
    rel.explain(writer);
    String json = writer.asString();
    assertTrue(json.contains("\"literal\": \"DOUBLE\""), json);
  }
}
