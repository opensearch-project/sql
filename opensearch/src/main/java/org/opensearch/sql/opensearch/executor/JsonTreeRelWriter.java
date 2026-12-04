/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import java.util.Map;
import org.apache.calcite.rel.externalize.RelJson;
import org.apache.calcite.rel.externalize.RelJsonWriter;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.JsonBuilder;

/**
 * {@link RelJsonWriter} for the {@code json_tree} explain format. Stock {@link RelJson} only
 * serializes enums from a fixed registry, so the {@link SqlTypeName} flag literal that {@code
 * percentile_approx} (and {@code median}) carry as their result-type argument fails with "cannot
 * serialize enum value to JSON". This writes such a literal by its name; the plan is unchanged.
 */
public final class JsonTreeRelWriter {
  private JsonTreeRelWriter() {}

  public static RelJsonWriter create() {
    JsonBuilder builder = new JsonBuilder();
    return new RelJsonWriter(builder, ignored -> new SqlTypeNameAwareRelJson(builder));
  }

  @SuppressWarnings("deprecation") // RelJson.create() would drop this subclass.
  private static final class SqlTypeNameAwareRelJson extends RelJson {
    private final JsonBuilder builder;

    SqlTypeNameAwareRelJson(JsonBuilder builder) {
      super(builder);
      this.builder = builder;
    }

    @Override
    public Object toJson(RexNode node) {
      if (node instanceof RexLiteral literal && literal.getValue3() instanceof SqlTypeName name) {
        Map<String, Object> map = builder.map();
        map.put("literal", name.name());
        map.put("type", toJson(node.getType()));
        return map;
      }
      return super.toJson(node);
    }
  }
}
