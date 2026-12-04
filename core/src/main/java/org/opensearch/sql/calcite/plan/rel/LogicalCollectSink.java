/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.plan.rel;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import org.apache.calcite.plan.Convention;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.metadata.RelColumnOrigin;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Logical write sink for {@code collect}: writes every input row to {@code table} and produces a
 * single row {@code (rows_written, rows_failed)}. A dedicated node rather than Calcite's
 * TableSpool, because its output row type differs from its input's.
 */
@Getter
public class LogicalCollectSink extends SingleRel {

  public static final String ROWS_WRITTEN = "rows_written";
  public static final String ROWS_FAILED = "rows_failed";

  private final RelOptTable table;
  private final List<String> idFields;

  /**
   * The input's column names as the query wrote them, captured when the sink is built. The planner
   * may swap the input for an equivalent node with other names (a rename-only Project merged into a
   * scan keeps the source names), so the writer must use these, not the planned input's.
   */
  private final List<String> fieldNames;

  /**
   * Types of the members of struct columns, by dotted output path ({@code h.ts}). A struct column's
   * own type has no member types, and a projection such as {@code fields h} drops the dotted
   * columns that carry them, so they are read from the source table when the sink is built.
   */
  private final Map<String, RelDataType> memberTypes;

  /**
   * Dotted columns that are an unchanged copy of a member of another input column ({@code h.ts}
   * next to {@code h}, or next to {@code k} after {@code rename h as k}). The index row type lists
   * every object member as its own column too; writing those would write the value twice. A dotted
   * column the query computed ({@code eval h.n = h.n * 2}) is not in this set.
   */
  private final Set<String> flattenedColumns;

  public LogicalCollectSink(
      RelOptCluster cluster,
      RelTraitSet traits,
      RelNode input,
      RelOptTable table,
      List<String> idFields,
      List<String> fieldNames,
      Map<String, RelDataType> memberTypes,
      Set<String> flattenedColumns) {
    super(cluster, traits, input);
    this.table = table;
    this.idFields = List.copyOf(idFields);
    this.fieldNames = List.copyOf(fieldNames);
    this.memberTypes = Map.copyOf(memberTypes);
    this.flattenedColumns = Set.copyOf(flattenedColumns);
  }

  /** Registers the destination's sink rules: the input may have no scan left to register them. */
  @Override
  public void register(RelOptPlanner planner) {
    super.register(planner);
    CollectTarget target = table.unwrap(CollectTarget.class);
    if (target != null) {
      target.collectSinkRules().forEach(planner::addRule);
    }
  }

  public static LogicalCollectSink create(RelNode input, RelOptTable table, List<String> idFields) {
    RelOptCluster cluster = input.getCluster();
    return new LogicalCollectSink(
        cluster,
        cluster.traitSetOf(Convention.NONE),
        input,
        table,
        idFields,
        input.getRowType().getFieldNames(),
        structMemberTypes(input),
        flattenedColumns(input));
  }

  /** See {@link #flattenedColumns}. */
  static Set<String> flattenedColumns(RelNode input) {
    RelMetadataQuery mq = input.getCluster().getMetadataQuery();
    List<String> names = input.getRowType().getFieldNames();
    List<RelColumnOrigin> origins = new ArrayList<>(names.size());
    for (int i = 0; i < names.size(); i++) {
      origins.add(unchangedOrigin(mq.getColumnOrigins(input, i)));
    }
    Set<String> out = new HashSet<>();
    for (int i = 0; i < names.size(); i++) {
      RelColumnOrigin member = origins.get(i);
      // Only an un-renamed member column: `rename h.ts as t` makes t a column of its own.
      if (member == null || !names.get(i).equals(sourceName(member))) {
        continue;
      }
      for (int j = 0; j < names.size(); j++) {
        RelColumnOrigin parent = origins.get(j);
        if (j != i
            && parent != null
            && parent.getOriginTable() == member.getOriginTable()
            && sourceName(member).startsWith(sourceName(parent) + ".")) {
          out.add(names.get(i));
          break;
        }
      }
    }
    return out;
  }

  private static RelColumnOrigin unchangedOrigin(Set<RelColumnOrigin> origins) {
    if (origins == null || origins.size() != 1) {
      return null;
    }
    RelColumnOrigin origin = origins.iterator().next();
    return origin.isDerived() ? null : origin;
  }

  private static String sourceName(RelColumnOrigin origin) {
    return origin
        .getOriginTable()
        .getRowType()
        .getFieldList()
        .get(origin.getOriginColumnOrdinal())
        .getName();
  }

  /**
   * For each column that comes from source columns (unchanged or computed), the source table's
   * dotted columns under those columns, renamed under the output column's name.
   */
  static Map<String, RelDataType> structMemberTypes(RelNode input) {
    Map<String, RelDataType> out = new LinkedHashMap<>();
    RelMetadataQuery mq = input.getCluster().getMetadataQuery();
    List<String> names = input.getRowType().getFieldNames();
    for (int i = 0; i < names.size(); i++) {
      Set<RelColumnOrigin> origins = mq.getColumnOrigins(input, i);
      if (origins == null) {
        continue;
      }
      // A computed struct (coalesce(h, g), if(c, h, g)) is one of its source structs: take their
      // members, leaving out a member whose type differs between them.
      Map<String, RelDataType> members = new LinkedHashMap<>();
      Set<String> conflicting = new HashSet<>();
      for (RelColumnOrigin origin : origins) {
        List<RelDataTypeField> source = origin.getOriginTable().getRowType().getFieldList();
        String prefix = source.get(origin.getOriginColumnOrdinal()).getName() + ".";
        for (RelDataTypeField f : source) {
          if (f.getName().startsWith(prefix)) {
            String path = names.get(i) + "." + f.getName().substring(prefix.length());
            RelDataType seen = members.putIfAbsent(path, f.getType());
            if (seen != null && !seen.equals(f.getType())) {
              conflicting.add(path);
            }
          }
        }
      }
      conflicting.forEach(members::remove);
      out.putAll(members);
    }
    return out;
  }

  /** The (rows_written, rows_failed) result row type, shared with the physical node. */
  public static RelDataType resultRowType(RelDataTypeFactory typeFactory) {
    RelDataType bigint = typeFactory.createSqlType(SqlTypeName.BIGINT);
    return typeFactory.builder().add(ROWS_WRITTEN, bigint).add(ROWS_FAILED, bigint).build();
  }

  @Override
  protected RelDataType deriveRowType() {
    return resultRowType(getCluster().getTypeFactory());
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new LogicalCollectSink(
        getCluster(),
        traitSet,
        sole(inputs),
        table,
        idFields,
        fieldNames,
        memberTypes,
        flattenedColumns);
  }

  @Override
  public RelWriter explainTerms(RelWriter pw) {
    return super.explainTerms(pw)
        .item("table", table.getQualifiedName())
        .itemIf("id", idFields, !idFields.isEmpty());
  }
}
