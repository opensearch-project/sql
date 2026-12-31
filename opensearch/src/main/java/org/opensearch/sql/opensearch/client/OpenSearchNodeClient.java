/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.client;

import static org.opensearch.action.search.SearchRequest.DEFAULT_INDICES_OPTIONS;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.opensearch.action.admin.indices.exists.indices.IndicesExistsResponse;
import org.opensearch.action.admin.indices.get.GetIndexResponse;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.search.*;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IndexSettings;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.opensearch.executor.OpenSearchQueryManager;
import org.opensearch.sql.opensearch.executor.progress.SourceProgress;
import org.opensearch.sql.opensearch.mapping.IndexMapping;
import org.opensearch.sql.opensearch.request.OpenSearchRequest;
import org.opensearch.sql.opensearch.request.OpenSearchScrollRequest;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;
import org.opensearch.sql.opensearch.response.ShardStats;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.transport.RemoteClusterAware;
import org.opensearch.transport.RemoteClusterService;
import org.opensearch.transport.client.node.NodeClient;

/** OpenSearch connection by node client. */
public class OpenSearchNodeClient implements OpenSearchClient {

  private static final Logger LOG = LogManager.getLogger(OpenSearchNodeClient.class);

  public static final Function<String, Predicate<String>> ALL_FIELDS =
      (anyIndex -> (anyField -> true));

  /**
   * Thread-context key where the security plugin stores the request's user (the value of
   * ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT in opensearch-commons).
   */
  private static final String SECURITY_USER_INFO = "_opendistro_security_user_info";

  /** Longest wait for a remote cluster's mappings or settings. */
  private static final TimeValue REMOTE_METADATA_TIMEOUT = TimeValue.timeValueSeconds(10);

  /** Node client provided by OpenSearch container. */
  private final NodeClient client;

  /** Resolves "cluster:index" names; only asked for when a name has a cluster prefix. */
  private final Supplier<RemoteClusterService> remoteClusters;

  /** Constructor of OpenSearchNodeClient. */
  public OpenSearchNodeClient(NodeClient client, Supplier<RemoteClusterService> remoteClusters) {
    this.client = client;
    this.remoteClusters = remoteClusters;
  }

  @Override
  public boolean exists(String indexName) {
    try {
      IndicesExistsResponse checkExistResponse =
          client.admin().indices().exists(new IndicesExistsRequest(indexName)).actionGet();
      return checkExistResponse.isExists();
    } catch (OpenSearchSecurityException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("Failed to check if index [" + indexName + "] exists", e);
    }
  }

  @Override
  public void createIndex(String indexName, Map<String, Object> mappings) {
    try {
      // TODO: 1.pass index settings (the number of primary shards, etc); 2.check response?
      CreateIndexRequest createIndexRequest = new CreateIndexRequest(indexName).mapping(mappings);
      client.admin().indices().create(createIndexRequest).actionGet();
    } catch (Exception e) {
      throw new IllegalStateException("Failed to create index [" + indexName + "]", e);
    }
  }

  /**
   * Get field mappings of index by an index expression. Majority is copied from legacy
   * LocalClusterState.
   *
   * <p>For simplicity, removed type (deprecated) and field filter in argument list. Also removed
   * mapping cache, cluster state listener (mainly for performance and debugging).
   *
   * @param indexExpression index name expression
   * @return index mapping(s) in our class to isolate OpenSearch API
   * @throws ErrorReport with {@link org.opensearch.sql.common.error.ErrorCode#INDEX_NOT_FOUND} if
   *     no index matched or the pattern returned an empty mapping response
   */
  @Override
  public Map<String, IndexMapping> getIndexMappings(String... indexExpression) {
    IndexGroups groups = groupByCluster(indexExpression);
    if (groups.remote().isEmpty()) {
      return localIndexMappings(indexExpression);
    }
    Map<String, IndexMapping> mappings = new HashMap<>();
    if (groups.local().length > 0) {
      mappings.putAll(localIndexMappings(groups.local()));
    }
    mappings.putAll(readRemote(groups).mappings());
    return mappings;
  }

  private Map<String, IndexMapping> localIndexMappings(String... indexExpression) {
    try {
      GetMappingsResponse mappingsResponse =
          client.admin().indices().prepareGetMappings(indexExpression).setLocal(true).get();
      if (mappingsResponse.mappings().isEmpty()) {
        throw OpenSearchClient.emptyMappingException(indexExpression);
      }
      return mappingsResponse.mappings().entrySet().stream()
          .collect(
              Collectors.toUnmodifiableMap(
                  Map.Entry::getKey, cursor -> new IndexMapping(cursor.getValue())));
    } catch (IndexNotFoundException e) {
      throw IndexMappingErrors.indexNotFound(e, indexExpression[0]);
    } catch (OpenSearchSecurityException e) {
      throw IndexMappingErrors.permissionDenied(e, indexExpression[0]);
    } catch (ErrorReport e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to read mapping for index pattern ["
              + String.join(",", indexExpression)
              + "]: "
              + e.getMessage(),
          e);
    }
  }

  /**
   * Fetch index.max_result_window settings according to index expression given.
   *
   * @param indexExpression index expression
   * @return map from index name to its max result window
   */
  @Override
  public Map<String, Integer> getIndexMaxResultWindows(String... indexExpression) {
    IndexGroups groups = groupByCluster(indexExpression);
    if (groups.remote().isEmpty()) {
      return localIndexMaxResultWindows(indexExpression);
    }
    Map<String, Integer> windows = new HashMap<>();
    if (groups.local().length > 0) {
      windows.putAll(localIndexMaxResultWindows(groups.local()));
    }
    // Read with the mappings and cached together, so this is a cache hit after getIndexMappings.
    windows.putAll(readRemote(groups).windows());
    return windows;
  }

  /**
   * The remote indices' mappings and settings, read from each remote cluster and cached. If every
   * remote cluster was skipped but local indices remain, the remotes add nothing and the local
   * indices answer alone, as in a search. With no local indices there are no fields to query, so it
   * is an error.
   */
  private RemoteMappingsReader.RemoteMetadata readRemote(IndexGroups groups) {
    try {
      return new RemoteMappingsReader(client, remoteClusters.get(), REMOTE_METADATA_TIMEOUT)
          .read(
              client.threadPool().getThreadContext().getTransient(SECURITY_USER_INFO),
              groups.remote());
    } catch (RemoteMappingsReader.AllClustersSkipped e) {
      if (groups.local().length == 0) {
        throw IndexMappingErrors.allClustersSkipped(e.getMessage(), e.indexNames);
      }
      return new RemoteMappingsReader.RemoteMetadata(Map.of(), Map.of(), Map.of());
    }
  }

  /** Local index names, and remote cluster alias to the index names asked of it. */
  private record IndexGroups(String[] local, Map<String, String[]> remote) {}

  /**
   * Groups an expression by cluster. A name is remote only if its prefix is a registered remote
   * cluster (or a pattern matching one), as for search, so a local date-math name containing ':'
   * stays local.
   */
  private IndexGroups groupByCluster(String... indexExpression) {
    if (Arrays.stream(indexExpression)
        .noneMatch(name -> name.indexOf(RemoteClusterAware.REMOTE_CLUSTER_INDEX_SEPARATOR) >= 0)) {
      return new IndexGroups(indexExpression, Map.of());
    }
    Map<String, String[]> byCluster = new LinkedHashMap<>();
    remoteClusters
        .get()
        .groupIndices(DEFAULT_INDICES_OPTIONS, indexExpression, index -> false)
        .forEach((clusterAlias, indices) -> byCluster.put(clusterAlias, indices.indices()));
    String[] local = byCluster.remove(RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY);
    return new IndexGroups(local == null ? new String[0] : local, byCluster);
  }

  @Override
  public Map<String, Integer> getIndexMaxInnerResultWindows(String... indexExpression) {
    IndexGroups groups = groupByCluster(indexExpression);
    if (groups.remote().isEmpty()) {
      return localIndexSetting(IndexSettings.MAX_INNER_RESULT_WINDOW_SETTING, indexExpression);
    }
    Map<String, Integer> windows = new HashMap<>();
    if (groups.local().length > 0) {
      windows.putAll(
          localIndexSetting(IndexSettings.MAX_INNER_RESULT_WINDOW_SETTING, groups.local()));
    }
    // Read with the mappings and cached together, so this is a cache hit after getIndexMappings.
    windows.putAll(readRemote(groups).innerWindows());
    return windows;
  }

  private Map<String, Integer> localIndexMaxResultWindows(String... indexExpression) {
    return localIndexSetting(IndexSettings.MAX_RESULT_WINDOW_SETTING, indexExpression);
  }

  private Map<String, Integer> localIndexSetting(
      Setting<Integer> setting, String... indexExpression) {
    try {
      GetSettingsResponse settingsResponse =
          client.admin().indices().prepareGetSettings(indexExpression).setLocal(true).get();
      ImmutableMap.Builder<String, Integer> result = ImmutableMap.builder();
      for (Map.Entry<String, Settings> indexToSetting :
          settingsResponse.getIndexToSettings().entrySet()) {
        Settings settings = indexToSetting.getValue();
        result.put(
            indexToSetting.getKey(),
            settings.getAsInt(setting.getKey(), setting.getDefault(settings)));
      }
      return result.build();
    } catch (OpenSearchSecurityException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to read setting for index pattern ["
              + String.join(",", indexExpression)
              + "]: "
              + e.getMessage(),
          e);
    }
  }

  /** TODO: Scroll doesn't work for aggregation. Support aggregation later. */
  @Override
  public OpenSearchResponse search(OpenSearchRequest request) {
    return search(request, null);
  }

  @Override
  public OpenSearchResponse search(OpenSearchRequest request, @Nullable SourceProgress progress) {
    return request.search(
        req -> {
          SourceProgress.Tracked tracked = trackProgress(req, progress);
          SearchRequest toSend = tracked == null ? req : tracked.request();
          applyParentTask(toSend);
          SearchResponse response = client.search(toSend).actionGet();
          if (tracked != null) {
            try {
              tracked.onResponse(response);
            } catch (RuntimeException e) {
              LOG.debug("Failed to record search progress", e);
            }
          }
          return response;
        },
        req -> {
          applyParentTask(req);
          return client.searchScroll(req).actionGet();
        });
  }

  /** Progress is best-effort and must not fail the search. */
  @Nullable
  private static SourceProgress.Tracked trackProgress(
      SearchRequest req, @Nullable SourceProgress progress) {
    if (progress == null) {
      return null;
    }
    try {
      return progress.track(req);
    } catch (RuntimeException e) {
      LOG.debug("Failed to track search progress", e);
      return null;
    }
  }

  /**
   * Makes {@code req} a child of the query's task. Refuses it once the task is cancelled:
   * OpenSearch refuses a child of a cancelled task only while the task is registered, and the task
   * of an asynchronous query no longer is.
   */
  private void applyParentTask(ActionRequest req) {
    CancellableTask task = OpenSearchQueryManager.getCancellableTask();
    if (task != null) {
      if (task.isCancelled()) {
        throw new TaskCancelledException("The task is cancelled.");
      }
      req.setParentTask(new TaskId(client.getLocalNodeId(), task.getId()));
    }
  }

  /**
   * Get the combination of the indices and the alias.
   *
   * @return the combination of the indices and the alias
   */
  @Override
  public List<String> indices() {
    final GetIndexResponse indexResponse =
        client.admin().indices().prepareGetIndex().setLocal(true).get();
    final Stream<String> aliasStream =
        ImmutableList.copyOf(indexResponse.aliases().values()).stream()
            .flatMap(Collection::stream)
            .map(AliasMetadata::alias);

    return Stream.concat(Arrays.stream(indexResponse.getIndices()), aliasStream)
        .collect(Collectors.toList());
  }

  /**
   * Get meta info of the cluster.
   *
   * @return meta info of the cluster.
   */
  @Override
  public Map<String, String> meta() {
    return ImmutableMap.of(
        META_CLUSTER_NAME,
        client.settings().get("cluster.name", "opensearch"),
        "plugins.sql.pagination.api",
        client.settings().get("plugins.sql.pagination.api", "true"));
  }

  @Override
  public void forceCleanup(OpenSearchRequest request) {
    if (request instanceof OpenSearchScrollRequest) {
      request.forceClean(scrollId -> free(() -> clearScroll(scrollId, request)));
    } else {
      request.forceClean(pitId -> free(() -> deletePit(new DeletePitRequest(pitId))));
    }
  }

  @Override
  public void cleanup(OpenSearchRequest request) {
    if (request instanceof OpenSearchScrollRequest) {
      request.clean(scrollId -> free(() -> clearScroll(scrollId, request)));
    } else {
      request.clean(pitId -> free(() -> deletePit(new DeletePitRequest(pitId))));
    }
  }

  private void clearScroll(String scrollId, OpenSearchRequest request) {
    try {
      client.prepareClearScroll().addScrollId(scrollId).get();
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to clean up resources for search request " + request, e);
    }
  }

  /**
   * Runs {@code cleanup}, which frees a PIT or a scroll, on this thread, unless it is interrupted.
   * OpenSearch starts a PIT delete on the calling thread, and {@code PitService} reads a future
   * there, which throws on an interrupted thread, so nothing is sent. The query timeout can
   * interrupt the query's thread at any time. A cleanup of an interrupted thread, or one the
   * interrupt stopped, runs on a generic pool thread, which no query timeout interrupts. The query
   * does not wait for it.
   */
  private void free(Runnable cleanup) {
    if (!Thread.currentThread().isInterrupted()) {
      try {
        cleanup.run();
        return;
      } catch (RuntimeException e) {
        if (!(e.getCause() instanceof InterruptedException)
            && !Thread.currentThread().isInterrupted()) {
          throw e;
        }
        Thread.currentThread().interrupt();
      }
    }
    client
        .threadPool()
        .generic()
        .execute(
            () -> {
              try {
                cleanup.run();
              } catch (RuntimeException e) {
                LOG.warn("Failed to free the PIT or scroll of a stopped query", e);
              }
            });
  }

  @Override
  public void schedule(Runnable task) {
    // at that time, task already running the sql-worker ThreadPool.
    task.run();
  }

  @Override
  public Optional<NodeClient> getNodeClient() {
    return Optional.of(client);
  }

  @Override
  public String createPit(CreatePitRequest createPitRequest) {
    // A child of the query's task, so once the query is cancelled, a PIT creation it starts is
    // refused. One already running is cancelled only where OpenSearch makes PIT creation
    // cancellable.
    applyParentTask(createPitRequest);
    CancellableTask task = OpenSearchQueryManager.getCancellableTask();
    // A listener, so a PIT that arrives after an interrupt ended the wait is still deleted.
    CompletableFuture<CreatePitResponse> future = new CompletableFuture<>();
    this.client.execute(
        CreatePitAction.INSTANCE,
        createPitRequest,
        ContextPreservingActionListener.wrapPreservingContext(
            ActionListener.wrap(future::complete, future::completeExceptionally),
            client.threadPool().getThreadContext()));
    try {
      CreatePitResponse pitResponse = future.get();
      if (task != null && task.isCancelled()) {
        // It arrived after the query was cancelled, which no longer reads it.
        deleteAbandonedPit(pitResponse.getId());
        throw new TaskCancelledException("The task is cancelled.");
      }
      ShardStats.from(pitResponse).toWarning().ifPresent(CalcitePlanContext::addWarning);
      return pitResponse.getId();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof OpenSearchSecurityException) {
        throw (OpenSearchSecurityException) e.getCause();
      }
      if (e.getCause() instanceof TaskCancelledException cancelled) {
        throw cancelled;
      }
      throw new RuntimeException(
          "Error occurred while creating PIT for internal plugin operation", e);
    } catch (InterruptedException e) {
      // Runs now if the PIT already arrived, or else when it arrives.
      future.thenAccept(response -> deleteAbandonedPit(response.getId()));
      Thread.currentThread().interrupt();
      throw new RuntimeException(
          "Error occurred while creating PIT for internal plugin operation", e);
    }
  }

  /** Deletes, without waiting, a PIT that its query no longer reads. */
  private void deleteAbandonedPit(String pitId) {
    // Off this thread, which may be the interrupted thread of the query.
    client
        .threadPool()
        .generic()
        .execute(
            () ->
                client.execute(
                    DeletePitAction.INSTANCE,
                    new DeletePitRequest(pitId),
                    ActionListener.wrap(
                        response -> {},
                        e ->
                            LOG.warn(
                                "Failed to delete the PIT of a stopped query: {}", pitId, e))));
  }

  @Override
  public void deletePit(DeletePitRequest deletePitRequest) {
    // Not a child of the query's task. OpenSearch refuses new children of a cancelled task, and the
    // PIT must still be deleted after a cancellation.
    ActionFuture<DeletePitResponse> execute =
        this.client.execute(DeletePitAction.INSTANCE, deletePitRequest);
    try {
      execute.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof OpenSearchSecurityException) {
        throw (OpenSearchSecurityException) e.getCause();
      }
      throw new RuntimeException(
          "Error occurred while deleting PIT for internal plugin operation", e);
    } catch (InterruptedException e) {
      throw new RuntimeException(
          "Error occurred while deleting PIT for internal plugin operation", e);
    }
  }
}
