/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import static org.opensearch.action.search.SearchRequest.DEFAULT_INDICES_OPTIONS;

import java.util.Arrays;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.resolve.ResolveIndexAction;
import org.opensearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.request.OpenSearchRequest.IndexName;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.transport.client.node.NodeClient;

/**
 * Prunes an index expression down to the concrete indices that can match the query's filter, ahead
 * of operations that do no pruning of their own, such as PIT creation.
 *
 * <p>Field caps checks the filter on each shard the way a search's can-match phase does: an index
 * is left out only when every shard rewrites the filter to match nothing, which a date range
 * outside the shard's values or a field the index does not map can do. Field caps also leaves out,
 * without saying so, an index it failed to check, such as one whose shards are unavailable; its
 * documents are then missing from the result.
 */
@Log4j2
@RequiredArgsConstructor
public class IndexPruner {

  /** Bounds each probe. Generous because a fallback can fail the query, not merely slow it. */
  private static final TimeValue PROBE_TIMEOUT = TimeValue.timeValueSeconds(30);

  /** Every index maps it, so asking for it leaves index membership to the filter alone. */
  private static final String INDEX_FIELD = "_index";

  /** The probes are transport actions, so only the node client can issue them. */
  private final NodeClient node;

  /**
   * What pruning found.
   *
   * @param indexName expression to read, never null
   * @param matchesNothing true when field caps found no index that can match the filter
   */
  public record Result(IndexName indexName, boolean matchesNothing) {
    static Result unchanged(IndexName indexName) {
      return new Result(indexName, false);
    }
  }

  /**
   * Narrows {@code indexName} to the indices that can match {@code filter}. When pruning is not
   * safe, and on any probe failure, the expression is returned as the query named it.
   *
   * @param indexName index expression the query named
   * @param filter filter pushed down to the search, or null when there is none
   */
  public Result prune(IndexName indexName, QueryBuilder filter) {
    if (filter == null || filter instanceof MatchAllQueryBuilder) {
      return Result.unchanged(indexName);
    }
    CancellableTask task = OpenSearchQueryManager.getCancellableTask();
    try {
      IndexExpression indexExpr = new IndexExpression(indexName, node, task);
      if (!isPrunable(indexExpr)) {
        log.info("Index pruning skipped: {}", indexExpr);
        return Result.unchanged(indexName);
      }

      String[] candidates = indexExpr.probeMatching(filter);
      if (candidates.length == 0) {
        log.info("Index pruning found no index that can match the filter");
        return new Result(indexName, true);
      }
      return new Result(new IndexName(String.join(",", candidates)), false);
    } catch (Exception e) {
      if (task != null && task.isCancelled()) {
        // A cancelled query must not go on to read the full expression.
        TaskCancelledException cancelled = new TaskCancelledException("The task is cancelled.");
        cancelled.addSuppressed(e);
        throw cancelled;
      }
      log.warn("Index pruning failed; querying the full index expression", e);
    }
    return Result.unchanged(indexName);
  }

  private static boolean isPrunable(IndexExpression expression) {
    return (expression.hasWildcard() || expression.hasDataStream())
        // An alias may carry a filter or routing that substituting concrete indices would drop.
        && !expression.hasAlias();
  }

  /** The index expression a query named, resolving itself the first time it is asked to. */
  static final class IndexExpression {

    private final IndexName indexName;
    private final NodeClient node;

    /** The query's task, whose child each probe is; may be null. */
    private final CancellableTask task;

    private ResolveIndexAction.Response resolved;

    IndexExpression(IndexName indexName, NodeClient node, CancellableTask task) {
      this.indexName = indexName;
      this.node = node;
      this.task = task;
    }

    boolean hasWildcard() {
      return Arrays.stream(indexName.getIndexNames()).anyMatch(Regex::isSimpleMatchPattern);
    }

    boolean hasAlias() {
      return !resolved().getAliases().isEmpty();
    }

    boolean hasDataStream() {
      return !resolved().getDataStreams().isEmpty();
    }

    /** Indices that can match {@code filter}. Leaves out, silently, any it failed to check. */
    String[] probeMatching(QueryBuilder filter) {
      FieldCapabilitiesRequest request =
          new FieldCapabilitiesRequest()
              .indices(indexName.getIndexNames())
              .fields(INDEX_FIELD)
              .indexFilter(filter)
              // Must expand as the search will, or candidates describe a different index set.
              .indicesOptions(DEFAULT_INDICES_OPTIONS);
      return node.fieldCaps(asChild(request)).actionGet(PROBE_TIMEOUT).getIndices();
    }

    @Override
    public String toString() {
      return String.format(
          "wildcard=%s, alias=%s, dataStream=%s",
          hasWildcard(),
          // Guarded so neither a log nor a debugger inspection can fire a resolve probe.
          resolved == null ? "n/a" : hasAlias(),
          resolved == null ? "n/a" : hasDataStream());
    }

    private ResolveIndexAction.Response resolved() {
      if (resolved == null) {
        ResolveIndexAction.Request request =
            new ResolveIndexAction.Request(indexName.getIndexNames(), DEFAULT_INDICES_OPTIONS);
        resolved =
            node.execute(ResolveIndexAction.INSTANCE, asChild(request)).actionGet(PROBE_TIMEOUT);
      }
      return resolved;
    }

    /**
     * Makes {@code request} a child of the query's task, so {@code _tasks} shows it under the
     * query. Its task is not cancellable, so OpenSearch neither cancels nor refuses it with the
     * query: it is refused here once the task is cancelled, and a thread interrupt ends the wait.
     */
    private <R extends ActionRequest> R asChild(R request) {
      if (task != null) {
        if (task.isCancelled()) {
          throw new TaskCancelledException("The task is cancelled.");
        }
        request.setParentTask(new TaskId(node.getLocalNodeId(), task.getId()));
      }
      return request;
    }
  }
}
