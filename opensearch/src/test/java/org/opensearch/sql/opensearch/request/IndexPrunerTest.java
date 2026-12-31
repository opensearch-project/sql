/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.index.query.QueryBuilders.boolQuery;
import static org.opensearch.index.query.QueryBuilders.matchAllQuery;
import static org.opensearch.index.query.QueryBuilders.rangeQuery;
import static org.opensearch.index.query.QueryBuilders.termQuery;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.action.admin.indices.resolve.ResolveIndexAction;
import org.opensearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.opensearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.request.OpenSearchRequest.IndexName;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.transport.client.node.NodeClient;

@ExtendWith(MockitoExtension.class)
class IndexPrunerTest {

  @Mock private NodeClient node;
  @Mock private ActionFuture<FieldCapabilitiesResponse> matchFuture;
  @Mock private ActionFuture<ResolveIndexAction.Response> resolveFuture;
  @Mock private ResolveIndexAction.Response resolveResponse;

  @Nested
  class Gates {

    @Test
    void shouldNotProbeWithoutAFilter() {
      givenIndexExpression("logs-*", null).shouldNotPrune().shouldNotProbe();
    }

    @Test
    void shouldNotProbeAMatchAllFilter() {
      givenIndexExpression("logs-*", matchAllQuery()).shouldNotPrune().shouldNotProbe();
    }

    @Test
    void shouldNotPruneOneConcreteIndex() {
      givenIndexExpression(indices("logs-2024"), timeRange())
          .shouldNotPrune()
          .shouldNotProbeForMatches();
    }

    @Test
    void shouldNotPruneAnAlias() {
      givenIndexExpression(alias("logs-*"), timeRange())
          .shouldNotPrune()
          .shouldNotProbeForMatches();
    }

    @Test
    void shouldNotPruneWhenTheResolveProbeFails() {
      givenIndexExpression(unresolvable("logs-*"), timeRange())
          .shouldNotPrune()
          .shouldNotProbeForMatches();
    }
  }

  @Nested
  class AnyFilter {

    @Test
    void shouldPruneOnARangeOverAnyField() {
      givenIndexExpression(indices("logs-*"), rangeQuery("event_time").gte("now-15m"))
          .whenMatching("logs-a")
          .shouldPruneTo("logs-a");
    }

    @Test
    void shouldPruneOnAFilterWithNoRangeAtAll() {
      givenIndexExpression(indices("logs-*"), termQuery("only_in_a", "x"))
          .whenMatching("logs-a")
          .shouldPruneTo("logs-a");
    }

    @Test
    void shouldProbeTheWholeFilterForIndexMembershipOnly() {
      QueryBuilder filter = boolQuery().filter(timeRange()).filter(termQuery("status", 500));
      ArgumentCaptor<FieldCapabilitiesRequest> captor =
          ArgumentCaptor.forClass(FieldCapabilitiesRequest.class);
      givenIndexExpression(indices("logs-a-*,logs-b-*"), filter)
          .whenMatching("logs-a")
          .shouldPruneTo("logs-a");
      verify(node).fieldCaps(captor.capture());

      FieldCapabilitiesRequest probe = captor.getValue();
      assertSame(filter, probe.indexFilter());
      assertArrayEquals(new String[] {"logs-a-*", "logs-b-*"}, probe.indices());
      assertArrayEquals(new String[] {"_index"}, probe.fields());
      assertEquals(SearchRequest.DEFAULT_INDICES_OPTIONS, probe.indicesOptions());
    }

    @Test
    void shouldPruneDataStreamsByBackingIndex() {
      givenIndexExpression(ds("logs-*"), timeRange())
          .whenMatching(".ds-logs-a-000003")
          .shouldPruneTo(".ds-logs-a-000003");
    }

    @Test
    void shouldPruneAnExpressionNamingARemote() {
      givenIndexExpression(indices("logs-*,remote:logs-*"), timeRange())
          .whenMatching("logs-a", "logs-b", "logs-z", "remote:logs-r")
          .shouldPruneTo("logs-a,logs-b,logs-z,remote:logs-r");
    }

    @Test
    void shouldNeverSearchToProbe() {
      givenIndexExpression(indices("logs-*"), timeRange())
          .whenMatching("logs-a")
          .shouldPruneTo("logs-a");
      verify(node, never()).search(any());
    }
  }

  @Test
  void shouldMatchNothingWhenNoIndexCanMatch() {
    givenIndexExpression(indices("logs-*"), timeRange()).whenMatching().shouldMatchNothing();
  }

  @Test
  void shouldNotPruneWhenTheMatchProbeFails() {
    givenIndexExpression(indices("logs-*"), timeRange()).whenMatchProbeFails().shouldNotPrune();
  }

  /** The probes run as children of the query's task, and a cancelled query reads no more. */
  @Nested
  class Cancellation {

    private final CancellableTask task =
        new CancellableTask(7, "transport", "test", "", TaskId.EMPTY_TASK_ID, Map.of()) {
          @Override
          public boolean shouldCancelChildrenOnCancellation() {
            return true;
          }
        };

    @BeforeEach
    void setTask() {
      lenient().when(node.getLocalNodeId()).thenReturn("node-1");
      OpenSearchQueryManager.setCancellableTask(task);
    }

    @AfterEach
    void clearTask() {
      OpenSearchQueryManager.clearCancellableTask();
    }

    @Test
    void shouldProbeAsAChildOfTheQuerysTask() {
      givenIndexExpression(indices("logs-*"), timeRange())
          .whenMatching("logs-a")
          .shouldPruneTo("logs-a");

      ArgumentCaptor<FieldCapabilitiesRequest> probe =
          ArgumentCaptor.forClass(FieldCapabilitiesRequest.class);
      verify(node).fieldCaps(probe.capture());
      ArgumentCaptor<ResolveIndexAction.Request> resolve =
          ArgumentCaptor.forClass(ResolveIndexAction.Request.class);
      verify(node).execute(eq(ResolveIndexAction.INSTANCE), resolve.capture());
      assertEquals(new TaskId("node-1", 7), probe.getValue().getParentTask());
      assertEquals(new TaskId("node-1", 7), resolve.getValue().getParentTask());
    }

    @Test
    void shouldNotReadTheFullExpressionWhenAProbeFailsOnceCancelled() {
      givenIndexExpression(indices("logs-*"), timeRange());
      when(node.fieldCaps(any())).thenReturn(matchFuture);
      // The cancel interrupts the wait for the probe.
      when(matchFuture.actionGet(any(TimeValue.class)))
          .thenAnswer(
              invocation -> {
                task.cancel("by user request");
                throw new IllegalStateException("Future got interrupted");
              });

      TaskCancelledException e =
          assertThrows(
              TaskCancelledException.class,
              () -> new IndexPruner(node).prune(new IndexName("logs-*"), timeRange()));
      assertEquals("Future got interrupted", e.getSuppressed()[0].getMessage());
    }

    @Test
    void shouldSendNoProbeOnceCancelled() {
      task.cancel("by user request");

      assertThrows(
          TaskCancelledException.class,
          () -> new IndexPruner(node).prune(new IndexName("logs-*"), timeRange()));
      verify(node, never()).execute(eq(ResolveIndexAction.INSTANCE), any());
      verify(node, never()).fieldCaps(any());
    }
  }

  private static QueryBuilder timeRange() {
    return rangeQuery("@timestamp").gte("now-15m").lte("now");
  }

  /** Concrete indices every local {@link #indices} expression resolves to. */
  private static final List<String> RESOLVED = List.of("logs-a", "logs-b", "logs-z");

  private record Resolution(String expression, Shape shape) {
    private enum Shape {
      INDICES,
      ALIAS,
      DATA_STREAM,
      FAILURE
    }
  }

  private static Resolution indices(String expression) {
    return new Resolution(expression, Resolution.Shape.INDICES);
  }

  private static Resolution alias(String expression) {
    return new Resolution(expression, Resolution.Shape.ALIAS);
  }

  private static Resolution ds(String expression) {
    return new Resolution(expression, Resolution.Shape.DATA_STREAM);
  }

  private static Resolution unresolvable(String expression) {
    return new Resolution(expression, Resolution.Shape.FAILURE);
  }

  /** An expression the filter gate rejects, so nothing is ever resolved. */
  private Fixture givenIndexExpression(String expression, QueryBuilder filter) {
    return new Fixture(expression, filter);
  }

  /**
   * Each shape stubs only what {@code prune} reads for it, because short-circuiting leaves the rest
   * unread and Mockito rejects a stub nobody uses.
   */
  private Fixture givenIndexExpression(Resolution resolution, QueryBuilder filter) {
    when(node.execute(eq(ResolveIndexAction.INSTANCE), any())).thenReturn(resolveFuture);
    switch (resolution.shape()) {
      case FAILURE ->
          when(resolveFuture.actionGet(any(TimeValue.class)))
              .thenThrow(new RuntimeException("boom"));
      case ALIAS -> {
        whenResolved();
        when(resolveResponse.getAliases())
            .thenReturn(List.of(mock(ResolveIndexAction.ResolvedAlias.class)));
      }
      case DATA_STREAM -> {
        whenResolved();
        when(resolveResponse.getAliases()).thenReturn(List.of());
        ResolveIndexAction.ResolvedDataStream stream =
            mock(ResolveIndexAction.ResolvedDataStream.class);
        lenient().when(stream.getName()).thenReturn("logs-a");
        lenient()
            .when(stream.getBackingIndices())
            .thenReturn(new String[] {".ds-logs-a-000002", ".ds-logs-a-000003"});
        lenient().when(resolveResponse.getDataStreams()).thenReturn(List.of(stream));
        lenient().when(resolveResponse.getIndices()).thenReturn(List.of());
      }
      case INDICES -> {
        whenResolved();
        when(resolveResponse.getAliases()).thenReturn(List.of());
        lenient().when(resolveResponse.getDataStreams()).thenReturn(List.of());
        List<ResolveIndexAction.ResolvedIndex> concrete =
            RESOLVED.stream()
                .map(
                    name -> {
                      ResolveIndexAction.ResolvedIndex index =
                          mock(ResolveIndexAction.ResolvedIndex.class);
                      lenient().when(index.getName()).thenReturn(name);
                      return index;
                    })
                .toList();
        lenient().when(resolveResponse.getIndices()).thenReturn(concrete);
      }
    }
    return new Fixture(resolution.expression(), filter);
  }

  private void whenResolved() {
    when(resolveFuture.actionGet(any(TimeValue.class))).thenReturn(resolveResponse);
  }

  private final class Fixture {

    private final IndexName original;
    private final QueryBuilder filter;
    private IndexPruner.Result result;

    Fixture(String expression, QueryBuilder filter) {
      this.original = new IndexName(expression);
      this.filter = filter;
    }

    Fixture whenMatching(String... matching) {
      when(node.fieldCaps(any())).thenReturn(matchFuture);
      when(matchFuture.actionGet(any(TimeValue.class)))
          .thenReturn(new FieldCapabilitiesResponse(matching, Collections.emptyMap()));
      return this;
    }

    Fixture whenMatchProbeFails() {
      when(node.fieldCaps(any())).thenReturn(matchFuture);
      when(matchFuture.actionGet(any(TimeValue.class))).thenThrow(new RuntimeException("boom"));
      return this;
    }

    Fixture shouldPruneTo(String expected) {
      assertEquals(new IndexPruner.Result(new IndexName(expected), false), pruned());
      return this;
    }

    Fixture shouldMatchNothing() {
      assertEquals(new IndexPruner.Result(original, true), pruned());
      return this;
    }

    Fixture shouldNotPrune() {
      assertEquals(new IndexPruner.Result(original, false), pruned());
      return this;
    }

    Fixture shouldNotProbe() {
      pruned();
      verify(node, never()).execute(eq(ResolveIndexAction.INSTANCE), any());
      verify(node, never()).fieldCaps(any());
      return this;
    }

    Fixture shouldNotProbeForMatches() {
      pruned();
      verify(node, never()).fieldCaps(any());
      return this;
    }

    /** Runs the pruner once, on the first assertion, so stubbing reads before acting. */
    private IndexPruner.Result pruned() {
      if (result == null) {
        result = new IndexPruner(node).prune(original, filter);
      }
      return result;
    }
  }
}
