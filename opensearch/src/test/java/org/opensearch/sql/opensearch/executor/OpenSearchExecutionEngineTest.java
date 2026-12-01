/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.executor;

import static com.google.common.collect.ImmutableMap.of;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.common.setting.Settings.Key.SQL_CURSOR_KEEP_ALIVE;
import static org.opensearch.sql.data.model.ExprValueUtils.tupleValue;
import static org.opensearch.sql.executor.ExecutionEngine.QueryResponse;

import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.sql.common.response.ResponseListener;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.executor.ExecutionContext;
import org.opensearch.sql.executor.ExecutionEngine;
import org.opensearch.sql.executor.ExecutionEngine.ExplainResponse;
import org.opensearch.sql.executor.pagination.PlanSerializer;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.executor.progress.QueryProgressTracker;
import org.opensearch.sql.opensearch.executor.protector.OpenSearchExecutionProtector;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.request.OpenSearchRequestBuilder;
import org.opensearch.sql.opensearch.storage.scan.OpenSearchIndexScan;
import org.opensearch.sql.planner.SerializablePlan;
import org.opensearch.sql.planner.physical.PhysicalPlan;
import org.opensearch.sql.storage.TableScanOperator;
import org.opensearch.sql.storage.split.Split;
import org.opensearch.tasks.CancellableTask;

@ExtendWith(MockitoExtension.class)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OpenSearchExecutionEngineTest {

  @Mock private OpenSearchClient client;

  @Mock private OpenSearchExecutionProtector protector;

  @Mock private static ExecutionEngine.Schema schema;

  @Mock private ExecutionContext executionContext;

  @Mock private Split split;

  @BeforeEach
  void setUp() {
    // lenient: the static PIT-detection tests below exercise no mock, so this stub is unused there.
    lenient()
        .doAnswer(
            invocation -> {
              // Run task immediately
              Runnable task = invocation.getArgument(0);
              task.run();
              return null;
            })
        .when(client)
        .schedule(any());
  }

  @Test
  void execute_successfully() {
    List<ExprValue> expected =
        Arrays.asList(
            tupleValue(of("name", "John", "age", 20)), tupleValue(of("name", "Allen", "age", 30)));
    FakePhysicalPlan plan = new FakePhysicalPlan(expected.iterator());
    when(protector.protect(plan)).thenReturn(plan);

    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    List<ExprValue> actual = new ArrayList<>();
    executor.execute(
        plan,
        new ResponseListener<>() {
          @Override
          public void onResponse(QueryResponse response) {
            actual.addAll(response.getResults());
          }

          @Override
          public void onFailure(Exception e) {
            fail("Error occurred during execution", e);
          }
        });

    assertTrue(plan.hasOpen);
    assertEquals(expected, actual);
    assertTrue(plan.hasClosed);
  }

  @Test
  void execute_with_cursor() {
    List<ExprValue> expected =
        Arrays.asList(
            tupleValue(of("name", "John", "age", 20)), tupleValue(of("name", "Allen", "age", 30)));
    var plan = new FakePhysicalPlan(expected.iterator());
    when(protector.protect(plan)).thenReturn(plan);

    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    List<ExprValue> actual = new ArrayList<>();
    executor.execute(
        plan,
        new ResponseListener<>() {
          @Override
          public void onResponse(QueryResponse response) {
            actual.addAll(response.getResults());
            assertTrue(response.getCursor().toString().startsWith("n:"));
          }

          @Override
          public void onFailure(Exception e) {
            fail("Error occurred during execution", e);
          }
        });

    assertEquals(expected, actual);
  }

  @Test
  void execute_with_failure() {
    PhysicalPlan plan = mock(PhysicalPlan.class);
    RuntimeException expected = new RuntimeException("Execution error");
    when(plan.hasNext()).thenThrow(expected);
    when(protector.protect(plan)).thenReturn(plan);

    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    AtomicReference<Exception> actual = new AtomicReference<>();
    executor.execute(
        plan,
        new ResponseListener<>() {
          @Override
          public void onResponse(QueryResponse response) {
            fail("Expected error didn't happen");
          }

          @Override
          public void onFailure(Exception e) {
            actual.set(e);
          }
        });
    assertEquals(expected, actual.get());
    verify(plan).close();
  }

  @Test
  void explain_successfully() {
    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(SQL_CURSOR_KEEP_ALIVE)).thenReturn(TimeValue.timeValueMinutes(1));

    OpenSearchExprValueFactory exprValueFactory = mock(OpenSearchExprValueFactory.class);
    final var name = new OpenSearchRequest.IndexName("test");
    final int maxResultWindow = 10000;
    final var requestBuilder =
        new OpenSearchRequestBuilder(exprValueFactory, maxResultWindow, settings);
    PhysicalPlan plan =
        new OpenSearchIndexScan(
            mock(OpenSearchClient.class),
            requestBuilder.build(name, settings.getSettingValue(SQL_CURSOR_KEEP_ALIVE), client));

    AtomicReference<ExplainResponse> result = new AtomicReference<>();
    executor.explain(
        plan,
        new ResponseListener<>() {
          @Override
          public void onResponse(ExplainResponse response) {
            result.set(response);
          }

          @Override
          public void onFailure(Exception e) {
            fail(e);
          }
        });

    assertNotNull(result.get());
  }

  @Test
  void explain_with_failure() {
    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    PhysicalPlan plan = mock(PhysicalPlan.class);
    when(plan.accept(any(), any())).thenThrow(IllegalStateException.class);

    AtomicReference<Exception> result = new AtomicReference<>();
    executor.explain(
        plan,
        new ResponseListener<>() {
          @Override
          public void onResponse(ExplainResponse response) {
            fail("Should fail as expected");
          }

          @Override
          public void onFailure(Exception e) {
            result.set(e);
          }
        });

    assertNotNull(result.get());
  }

  @Test
  void call_add_split_and_open_in_order() {
    List<ExprValue> expected =
        Arrays.asList(
            tupleValue(of("name", "John", "age", 20)), tupleValue(of("name", "Allen", "age", 30)));
    FakePhysicalPlan plan = new FakePhysicalPlan(expected.iterator());
    when(protector.protect(plan)).thenReturn(plan);
    when(executionContext.getSplit()).thenReturn(Optional.of(split));
    when(executionContext.getQuerySizeLimit()).thenReturn(null);

    OpenSearchExecutionEngine executor =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    List<ExprValue> actual = new ArrayList<>();
    executor.execute(
        plan,
        executionContext,
        new ResponseListener<>() {
          @Override
          public void onResponse(QueryResponse response) {
            actual.addAll(response.getResults());
          }

          @Override
          public void onFailure(Exception e) {
            fail("Error occurred during execution", e);
          }
        });

    assertTrue(plan.hasSplit);
    assertTrue(plan.hasOpen);
    assertEquals(expected, actual);
    assertTrue(plan.hasClosed);
  }

  /** Regression: the collect error body read "java.sql.SQLException: ..." and RuntimeException. */
  @Test
  void execution_failure_surfaces_opensearch_status_exception_from_the_sql_exception_chain() {
    OpenSearchStatusException cause =
        new OpenSearchStatusException("collect failed", RestStatus.FORBIDDEN);
    SQLException sql = new SQLException("exception while executing query: collect failed", cause);

    assertSame(cause, OpenSearchExecutionEngine.executionFailure(sql));
  }

  /** Regression: a whole-request 429 still read "java.sql.SQLException". */
  @Test
  void execution_failure_surfaces_rejected_execution_and_cluster_blocks() {
    RuntimeException rejected =
        new org.opensearch.core.concurrency.OpenSearchRejectedExecutionException("rejected");
    assertSame(
        rejected,
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query: rejected", rejected)));

    RuntimeException blocked =
        new org.opensearch.cluster.block.ClusterBlockException(
            java.util.Set.of(org.opensearch.cluster.metadata.IndexMetadata.INDEX_WRITE_BLOCK));
    assertSame(
        blocked,
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query", blocked)));
  }

  /**
   * Every OpenSearch exception keeps its own type and status, as core returns it for a plain
   * request (a destination deleted mid-write gave the SQLException prefix).
   */
  @Test
  void execution_failure_surfaces_any_opensearch_exception() {
    for (RuntimeException cause :
        List.of(
            new org.opensearch.index.IndexNotFoundException("dest"),
            new org.opensearch.OpenSearchSecurityException(
                "no permissions", RestStatus.FORBIDDEN))) {
      assertSame(
          cause,
          OpenSearchExecutionEngine.executionFailure(
              new SQLException("exception while executing query", new RuntimeException(cause))));
    }
  }

  /**
   * A shard failure keeps its root cause in the message ("all shards failed" alone says nothing).
   */
  @Test
  void execution_failure_keeps_the_shard_failure_root_cause() {
    String why =
        "[wildcard] queries cannot be executed when 'search.allow_expensive_queries' is set to"
            + " false.";
    org.opensearch.action.search.SearchPhaseExecutionException shards =
        new org.opensearch.action.search.SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new org.opensearch.action.search.ShardSearchFailure[] {
              new org.opensearch.action.search.ShardSearchFailure(
                  new org.opensearch.OpenSearchException(why))
            });
    RuntimeException e =
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query", new RuntimeException(shards)));
    assertTrue(e.getMessage().contains(why), e.getMessage());
    assertTrue(e.getMessage().startsWith("all shards failed"), e.getMessage());
    assertEquals(shards.status(), org.opensearch.ExceptionsHelper.status(e));
  }

  /** A failed search keeps its exception type, so a codegen failure is still reported as a 500. */
  @Test
  void execution_failure_keeps_the_search_failure_type() {
    org.opensearch.action.search.SearchPhaseExecutionException shards =
        new org.opensearch.action.search.SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new org.opensearch.action.search.ShardSearchFailure[] {
              new org.opensearch.action.search.ShardSearchFailure(
                  new org.opensearch.OpenSearchException(
                      "failed to create query: Failed to compile inline script"))
            });
    RuntimeException e =
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query", new RuntimeException(shards)));
    assertSame(org.opensearch.action.search.SearchPhaseExecutionException.class, e.getClass());
    assertSame(shards.getCause(), e.getCause());
    assertTrue(e.getMessage().contains("Failed to compile inline script"), e.getMessage());
    assertEquals(
        org.opensearch.core.rest.RestStatus.INTERNAL_SERVER_ERROR,
        org.opensearch.ExceptionsHelper.status(e));
  }

  /** A failed search rebuilt with its root causes keeps the metadata on it (collect's count). */
  @Test
  void execution_failure_keeps_the_search_failure_metadata() {
    org.opensearch.action.search.SearchPhaseExecutionException shards =
        new org.opensearch.action.search.SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new org.opensearch.action.search.ShardSearchFailure[] {
              new org.opensearch.action.search.ShardSearchFailure(
                  new org.opensearch.OpenSearchException("boom on page 3"))
            });
    shards.addMetadata("opensearch.collect_rows_written", "2000");
    RuntimeException e =
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query", new RuntimeException(shards)));
    // The report keeps the failed search (type, status) and gives the count in its reason.
    org.opensearch.sql.common.error.ErrorReport report =
        (org.opensearch.sql.common.error.ErrorReport) e;
    assertSame(
        org.opensearch.action.search.SearchPhaseExecutionException.class,
        report.getCause().getClass());
    assertEquals(
        java.util.List.of("2000"),
        ((org.opensearch.OpenSearchException) report.getCause())
            .getMetadata("opensearch.collect_rows_written"));
    assertTrue(report.getReason().contains("boom on page 3"), report.getReason());
    assertTrue(report.getReason().contains("rows_written=2000"), report.getReason());
    assertEquals("SearchPhaseExecutionException", report.getExceptionType());
  }

  /** A whole-request failure mid-write: original type in the report, count in the reason. */
  @Test
  void execution_failure_adds_collect_rows_written_to_the_reason() {
    org.opensearch.cluster.block.ClusterBlockException block =
        new org.opensearch.cluster.block.ClusterBlockException(
            java.util.Set.of(org.opensearch.cluster.metadata.Metadata.CLUSTER_READ_ONLY_BLOCK));
    block.addMetadata("opensearch.collect_rows_written", "8000");
    RuntimeException e =
        OpenSearchExecutionEngine.executionFailure(
            new SQLException("exception while executing query", new RuntimeException(block)));
    org.opensearch.sql.common.error.ErrorReport report =
        (org.opensearch.sql.common.error.ErrorReport) e;
    assertSame(block, report.getCause());
    assertEquals(
        "blocked by: [FORBIDDEN/6/cluster read-only (api)]; collect stopped after"
            + " rows_written=8000; those rows stay in the destination.",
        report.getReason());
    // The REST layer (SyncErrorReportRenderer.statusCodeFor) takes the status from the cause.
    assertEquals(org.opensearch.core.rest.RestStatus.FORBIDDEN, block.status());
  }

  @Test
  void execution_failure_wraps_other_sql_exceptions() {
    SQLException sql = new SQLException("exception while executing query");

    RuntimeException wrapped = OpenSearchExecutionEngine.executionFailure(sql);

    assertEquals(RuntimeException.class, wrapped.getClass());
    assertSame(sql, wrapped.getCause());
  }

  @Test
  void detects_pit_context_limit_in_nested_cause() {
    // The create-PIT rejection surfaces wrapped several layers deep, mirroring the real chain:
    // SQLException -> RuntimeException -> ExecutionException(all shards failed) -> rejection.
    Throwable rejection =
        new IllegalStateException(
            "Trying to create too many Point In Time contexts. Must be less than or equal to: [0]."
                + " This limit can be set by changing the [search.max_open_pit_context] setting.");
    Throwable chain =
        new SQLException(
            "exception while executing query: Error occurred while creating PIT",
            new RuntimeException("all shards failed", rejection));

    assertTrue(OpenSearchExecutionEngine.isPitContextLimitReached(chain));
  }

  @Test
  void does_not_flag_unrelated_failures_as_pit_context_limit() {
    Throwable chain =
        new SQLException(
            "exception while executing query", new RuntimeException("all shards failed"));

    assertFalse(OpenSearchExecutionEngine.isPitContextLimitReached(chain));
  }

  @Test
  void build_result_set_falls_back_to_name_lookup_for_non_avatica_result_sets()
      throws SQLException {
    // Non-Avatica ResultSets have no accessor list; the engine must still materialize correctly
    // using the name-based read path. The Avatica fast path (which avoids the quadratic scan
    // described in issue #5939) is exercised by Calcite-backed integration tests.
    int columnCount = 2000;
    int rowCount = 5;

    ResultSetMetaData metaData = mock(ResultSetMetaData.class);
    when(metaData.getColumnCount()).thenReturn(columnCount);
    for (int i = 1; i <= columnCount; i++) {
      when(metaData.getColumnName(i)).thenReturn("c" + i);
    }

    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.getMetaData()).thenReturn(metaData);
    AtomicReference<Integer> consumed = new AtomicReference<>(0);
    when(resultSet.next())
        .thenAnswer(
            invocation -> {
              int c = consumed.get();
              if (c >= rowCount) return false;
              consumed.set(c + 1);
              return true;
            });
    when(resultSet.getObject(anyString())).thenReturn("v");

    RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
    RelDataTypeFactory.Builder rowBuilder = typeFactory.builder();
    for (int i = 1; i <= columnCount; i++) {
      rowBuilder.add("c" + i, typeFactory.createSqlType(SqlTypeName.VARCHAR));
    }
    RelDataType rowType = rowBuilder.build();

    OpenSearchExecutionEngine engine =
        new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
    QueryResponse response = engine.buildResultSet(resultSet, rowType, null);

    assertEquals(rowCount, response.getResults().size());
    assertEquals(columnCount, response.getSchema().getColumns().size());
  }

  @Test
  void build_result_set_discards_partial_rows_when_the_result_set_fails() throws SQLException {
    ResultSetMetaData metaData = mock(ResultSetMetaData.class);
    when(metaData.getColumnCount()).thenReturn(1);
    when(metaData.getColumnName(1)).thenReturn("c");
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.getMetaData()).thenReturn(metaData);
    AtomicReference<Integer> consumed = new AtomicReference<>(0);
    when(resultSet.next())
        .thenAnswer(
            invocation -> {
              if (consumed.get() == 3) {
                throw new SQLException("scan failed");
              }
              consumed.set(consumed.get() + 1);
              return true;
            });
    when(resultSet.getObject(anyString())).thenReturn("v");
    RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
    RelDataType rowType =
        typeFactory.builder().add("c", typeFactory.createSqlType(SqlTypeName.VARCHAR)).build();

    CancellableTask task = mock(CancellableTask.class);
    QueryProgressTracker tracker = QueryProgressTracker.attach(task);
    OpenSearchQueryManager.setCancellableTask(task);
    try {
      OpenSearchExecutionEngine engine =
          new OpenSearchExecutionEngine(client, protector, new PlanSerializer(null));
      assertThrows(SQLException.class, () -> engine.buildResultSet(resultSet, rowType, null));
    } finally {
      OpenSearchQueryManager.clearCancellableTask();
    }

    assertEquals(3, consumed.get());
    assertTrue(tracker.partialRows().snapshot().isEmpty());
  }

  @Test
  void pit_context_limit_check_survives_self_referential_cause() {
    // A throwable whose cause is itself must not loop forever (getCause() == this).
    RuntimeException selfReferential =
        new RuntimeException("boom") {
          @Override
          public synchronized Throwable getCause() {
            return this;
          }
        };

    assertFalse(OpenSearchExecutionEngine.isPitContextLimitReached(selfReferential));
  }

  @RequiredArgsConstructor
  private static class FakePhysicalPlan extends TableScanOperator implements SerializablePlan {
    private final Iterator<ExprValue> it;
    private boolean hasOpen;
    private boolean hasClosed;
    private boolean hasSplit;

    @Override
    public void readExternal(ObjectInput in) {}

    @Override
    public void writeExternal(ObjectOutput out) {}

    @Override
    public void open() {
      super.open();
      hasOpen = true;
    }

    @Override
    public void close() {
      super.close();
      hasClosed = true;
    }

    @Override
    public void add(Split split) {
      assertFalse(hasOpen);
      hasSplit = true;
    }

    @Override
    public boolean hasNext() {
      return it.hasNext();
    }

    @Override
    public ExprValue next() {
      return it.next();
    }

    @Override
    public ExecutionEngine.Schema schema() {
      return schema;
    }

    @Override
    public String explain() {
      return "explain";
    }
  }
}
