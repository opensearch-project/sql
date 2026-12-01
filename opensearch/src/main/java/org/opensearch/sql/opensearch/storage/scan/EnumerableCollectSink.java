/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.adapter.enumerable.JavaRowFormat;
import org.apache.calcite.adapter.enumerable.PhysType;
import org.apache.calcite.adapter.enumerable.PhysTypeImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.sql.calcite.plan.rel.LogicalCollectSink;
import org.opensearch.sql.exception.NonFallbackCalciteException;
import org.opensearch.sql.opensearch.storage.OpenSearchIndex;

/**
 * Physical write sink for {@code collect}: drains the input, bulk-writes every row to the
 * destination index and returns one row {@code (rows_written, rows_failed)}. Any rejected row fails
 * the query (see {@link CollectBulkWriter}).
 */
@Getter
public class EnumerableCollectSink extends SingleRel implements EnumerableRel {

  // shortcut: fixed batch size with no byte cap; make it a setting if wide rows need smaller bulks.
  static final int BATCH_SIZE = 1000;

  /**
   * Resolved once so codegen binds to the declared Enumerable parameter, not AbstractEnumerable.
   */
  private static final Method WRITE_ALL =
      Types.lookupMethod(EnumerableCollectSink.class, "writeAll", Enumerable.class);

  private final RelOptTable table;
  private final OpenSearchIndex osIndex;
  private final String indexName;
  private final List<String> idFields;

  /** The column names as the query wrote them; see {@link LogicalCollectSink#getFieldNames}. */
  private final List<String> fieldNames;

  /**
   * Member types of struct columns by dotted path; see {@link LogicalCollectSink#getMemberTypes}.
   */
  private final Map<String, RelDataType> memberTypes;

  /** Dotted columns not written; see {@link LogicalCollectSink#getFlattenedColumns}. */
  private final Set<String> flattenedColumns;

  /** Whether the input's rows are bare column values (single column), set by {@link #implement}. */
  private Boolean scalarRow;

  public EnumerableCollectSink(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelOptTable table,
      List<String> idFields,
      List<String> fieldNames,
      Map<String, RelDataType> memberTypes,
      Set<String> flattenedColumns) {
    super(cluster, traitSet, input);
    this.table = table;
    this.osIndex = table.unwrap(OpenSearchIndex.class);
    this.indexName = table.getQualifiedName().get(table.getQualifiedName().size() - 1);
    this.idFields = List.copyOf(idFields);
    this.fieldNames = List.copyOf(fieldNames);
    this.memberTypes = Map.copyOf(memberTypes);
    this.flattenedColumns = Set.copyOf(flattenedColumns);
    if (fieldNames.size() != input.getRowType().getFieldCount()) {
      throw new IllegalStateException(
          "collect: planned input has "
              + input.getRowType().getFieldCount()
              + " columns, expected "
              + fieldNames);
    }
  }

  @Override
  protected RelDataType deriveRowType() {
    return LogicalCollectSink.resultRowType(getCluster().getTypeFactory());
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new EnumerableCollectSink(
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

  @Override
  public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
    // Consume the child via visitChild (not a Scannable short-circuit) so collect accepts any
    // input shape; a bare scan's own scan() still drives unbounded PIT paging.
    BlockBuilder builder = new BlockBuilder();
    Result inputResult = implementor.visitChild(this, 0, (EnumerableRel) getInput(), pref);
    scalarRow = inputResult.physType.getFormat() == JavaRowFormat.SCALAR;
    PhysType physType =
        PhysTypeImpl.of(implementor.getTypeFactory(), getRowType(), pref.preferArray());
    Expression inputEnumerable = builder.append("inputEnumerable", inputResult.block);
    Expression op = implementor.stash(this, EnumerableCollectSink.class);
    builder.add(Expressions.return_(null, Expressions.call(op, WRITE_ALL, inputEnumerable)));
    return implementor.result(physType, builder.toBlock());
  }

  /** Writes every input row, then returns the single result row. Called from generated code. */
  public Enumerable<@Nullable Object> writeAll(Enumerable<@Nullable Object> input) {
    // Names from the query, types by position from the planned input (the planner keeps types).
    List<RelDataTypeField> fields = getInput().getRowType().getFieldList();
    CollectBulkWriter writer =
        new CollectBulkWriter(
                osIndex.getClient(),
                indexName,
                fieldNames,
                CollectDocs.withDestinationTypes(
                    fieldNames,
                    fields.stream().map(RelDataTypeField::getType).toList(),
                    table.getRowType(),
                    getCluster().getTypeFactory()),
                idFields,
                BATCH_SIZE,
                scalarRow)
            .withMemberTypes(memberTypes)
            .withFlattenedColumns(flattenedColumns);
    CollectBulkWriter.Result result;
    try (var rows = input.enumerator()) {
      result = writeRows(rows, writer);
    }
    return Linq4j.singletonEnumerable(new Object[] {result.rowsWritten(), result.rowsFailed()});
  }

  /**
   * Writes every row and flushes the last batch. Any failure part-way through says how many rows
   * were already written, which stay in the destination; a failure that already says so (a failed
   * bulk item) is left as it is. A cancelled query stops reading its input with a {@link
   * TaskCancelledException}, raised again with the count. Rows not yet sent are not written.
   */
  static CollectBulkWriter.Result writeRows(Enumerator<?> rows, CollectBulkWriter writer) {
    try {
      while (rows.moveNext()) {
        writer.add(rows.current());
      }
      return writer.finish();
    } catch (RuntimeException e) {
      String message = e.getMessage();
      if (message != null && message.contains("rows_written=")) {
        throw e;
      }
      long written = writer.rowsWritten();
      boolean cancelled = ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null;
      if (written == 0) {
        // Nothing was written: the failure as it is.
        throw cancelled ? new TaskCancelledException("The task is cancelled.") : e;
      }
      String n = String.valueOf(written);
      if (cancelled) {
        throw new TaskCancelledException(withRowsWritten("The task is cancelled.", n));
      }
      // An OpenSearch exception (a whole-request failure, or a failed search of the source inside
      // a wrapper) keeps its type, status and message: the count rides on it as metadata, and the
      // error response adds it to the reason (OpenSearchErrorMessage).
      Throwable os = ExceptionsHelper.unwrap(e, OpenSearchException.class);
      if (os != null) {
        ((OpenSearchException) os).addMetadata(ROWS_WRITTEN_METADATA, String.valueOf(written));
      }
      if (e instanceof NonFallbackCalciteException) {
        // A resource-monitor trip or a failed fetch: same type, so it keeps its status.
        throw new NonFallbackCalciteException(withRowsWritten(message, n), e);
      }
      if (e instanceof OpenSearchRejectedExecutionException) {
        throw new OpenSearchRejectedExecutionException(withRowsWritten(message, n));
      }
      throw e;
    }
  }

  /**
   * Metadata key carrying the rows a failed {@code collect} had already written, on an OpenSearch
   * exception whose message cannot be changed without changing its type.
   */
  public static final String ROWS_WRITTEN_METADATA = "opensearch.collect_rows_written";

  /** A failure's message with the rows already written added, after a {@code ;} or {@code .}. */
  public static String withRowsWritten(String message, String written) {
    String base = message == null ? "" : message.strip();
    String sep = base.isEmpty() ? "" : base.endsWith(";") || base.endsWith(".") ? " " : "; ";
    return base
        + sep
        + "collect stopped after rows_written="
        + written
        + "; those rows stay in the destination.";
  }
}
