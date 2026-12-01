/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.metadata;

import java.util.HashSet;
import java.util.Set;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.metadata.BuiltInMetadata;
import org.apache.calcite.rel.metadata.MetadataDef;
import org.apache.calcite.rel.metadata.MetadataHandler;
import org.apache.calcite.rel.metadata.ReflectiveRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelColumnOrigin;
import org.apache.calcite.rel.metadata.RelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexNode;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Column origins for the {@link Correlate} that {@code expand} and {@code mvexpand} build: left
 * columns come from the left input, and the unnested column comes (derived) from the array column
 * of the left input it unnests. Calcite has no handler for {@code Correlate}, so its columns had no
 * origin, and {@code collect} could not find the member types of an expanded nested field.
 */
public class OpenSearchRelMdColumnOrigins implements MetadataHandler<BuiltInMetadata.ColumnOrigin> {

  public static final RelMetadataProvider SOURCE =
      ReflectiveRelMetadataProvider.reflectiveSource(
          new OpenSearchRelMdColumnOrigins(), BuiltInMetadata.ColumnOrigin.Handler.class);

  protected OpenSearchRelMdColumnOrigins() {}

  @Override
  public MetadataDef<BuiltInMetadata.ColumnOrigin> getDef() {
    return BuiltInMetadata.ColumnOrigin.DEF;
  }

  public @Nullable Set<RelColumnOrigin> getColumnOrigins(
      Correlate rel, RelMetadataQuery mq, int iOutputColumn) {
    int nLeft = rel.getLeft().getRowType().getFieldCount();
    if (iOutputColumn < nLeft) {
      return mq.getColumnOrigins(rel.getLeft(), iOutputColumn);
    }
    // Right side: Uncollect (optionally under a limit) over a Project of $cor.<array column>.
    RelNode right = strip(rel.getRight());
    while (right instanceof Sort sort) {
      right = strip(sort.getInput());
    }
    if (!(right instanceof Uncollect uncollect)
        || uncollect.withOrdinality
        || uncollect.getRowType().getFieldCount() != 1) {
      return null;
    }
    RelNode input = strip(uncollect.getInput());
    if (!(input instanceof Project project) || project.getProjects().size() != 1) {
      return null;
    }
    RexNode expr = project.getProjects().get(0);
    if (!(expr instanceof RexFieldAccess access)
        || !(access.getReferenceExpr() instanceof RexCorrelVariable variable)
        || !variable.id.equals(rel.getCorrelationId())) {
      return null;
    }
    Set<RelColumnOrigin> array = mq.getColumnOrigins(rel.getLeft(), access.getField().getIndex());
    if (array == null) {
      return null;
    }
    Set<RelColumnOrigin> out = new HashSet<>();
    for (RelColumnOrigin o : array) {
      // An element of the array, not the column itself.
      out.add(new RelColumnOrigin(o.getOriginTable(), o.getOriginColumnOrdinal(), true));
    }
    return out;
  }

  private static RelNode strip(RelNode rel) {
    if (rel instanceof RelSubset subset) {
      RelNode best = subset.getBest() != null ? subset.getBest() : subset.getOriginal();
      return best != null ? best : rel;
    }
    if (rel instanceof HepRelVertex vertex) {
      return vertex.getCurrentRel();
    }
    return rel;
  }
}
