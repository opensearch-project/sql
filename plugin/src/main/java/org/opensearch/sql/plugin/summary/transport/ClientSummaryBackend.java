/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.json.JSONObject;
import org.opensearch.ExceptionsHelper;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.metadata.ComposableIndexTemplate;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.MetadataIndexTemplateService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.commons.ConfigConstants;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.Max;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.sql.opensearch.client.PluginClient;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryJobExtension;
import org.opensearch.sql.plugin.summary.SummaryJobParser;
import org.opensearch.sql.plugin.summary.SummarySecurity;
import org.opensearch.sql.plugin.summary.SummaryState;
import org.opensearch.sql.plugin.summary.SummaryStateStore;
import org.opensearch.sql.plugin.transport.PPLQueryAction;
import org.opensearch.sql.plugin.transport.TransportPPLQueryRequest;
import org.opensearch.transport.client.node.NodeClient;

/**
 * {@link SummaryBackend} on the node. {@code client} runs in the caller's thread context and is
 * used for everything that touches user data. {@code pluginClient} is used only for the job and
 * state system indices; it must never read the source or write the target (kernel §5).
 */
final class ClientSummaryBackend implements SummaryBackend {
  private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);
  private static final TimeValue PPL_TIMEOUT = TimeValue.timeValueSeconds(120);

  private final NodeClient client;
  private final PluginClient pluginClient;
  private final ThreadContext threadContext;
  private final Settings nodeSettings;

  ClientSummaryBackend(
      NodeClient client,
      PluginClient pluginClient,
      ThreadContext threadContext,
      Settings nodeSettings) {
    this.client = client;
    this.pluginClient = pluginClient;
    this.threadContext = threadContext;
    this.nodeSettings = nodeSettings;
  }

  // ---- plugin identity: system indices ----

  @Override
  public Optional<SummaryJob> getJob(String id) {
    GetResponse r = getOrMissing(new GetRequest(SummaryJobExtension.JOB_INDEX, id));
    if (r == null || !r.isExists()) return Optional.empty();
    try (XContentParser p = parser(r)) {
      return Optional.of((SummaryJob) SummaryJobParser.parser().parse(p, id, null));
    } catch (IOException e) {
      throw new IllegalStateException("unreadable summary job doc [" + id + "]", e);
    }
  }

  @Override
  public boolean createJob(SummaryJob job) {
    ensureIndices();
    try {
      XContentBuilder b = XContentFactory.jsonBuilder();
      job.toXContent(b, ToXContent.EMPTY_PARAMS);
      pluginClient
          .index(
              new IndexRequest(SummaryJobExtension.JOB_INDEX)
                  .id(job.getName())
                  .source(b)
                  .opType(DocWriteRequest.OpType.CREATE)
                  .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE))
          .actionGet(TIMEOUT);
      return true;
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (RuntimeException e) {
      if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) return false;
      throw e;
    }
  }

  @Override
  public void setJobEnabled(String id, boolean enabled, Instant at) {
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("enabled", enabled);
    doc.put("last_update_time", at.toEpochMilli());
    if (enabled) doc.put("enabled_time", at.toEpochMilli());
    pluginClient
        .update(
            new UpdateRequest(SummaryJobExtension.JOB_INDEX, id)
                .doc(doc)
                // concurrent _start/_stop on one summary: last writer wins, never a raw 409
                .retryOnConflict(3)
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE))
        .actionGet(TIMEOUT);
  }

  @Override
  public void deleteJob(String id) {
    delete(SummaryJobExtension.JOB_INDEX, id);
  }

  @Override
  public List<SummaryJob> listJobs(int size) {
    SearchResponse r;
    try {
      r =
          pluginClient
              .search(
                  new SearchRequest(SummaryJobExtension.JOB_INDEX)
                      .source(new SearchSourceBuilder().size(size).sort("_id")))
              .actionGet(TIMEOUT);
    } catch (RuntimeException e) {
      if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) return List.of();
      throw e;
    }
    List<SummaryJob> out = new ArrayList<>();
    for (SearchHit hit : r.getHits().getHits()) {
      try (XContentParser p =
          JsonXContent.jsonXContent.createParser(
              NamedXContentRegistry.EMPTY,
              DeprecationHandler.IGNORE_DEPRECATIONS,
              hit.getSourceRef().streamInput())) {
        out.add((SummaryJob) SummaryJobParser.parser().parse(p, hit.getId(), null));
      } catch (IOException e) {
        throw new IllegalStateException("unreadable summary job doc [" + hit.getId() + "]", e);
      }
    }
    return out;
  }

  @Override
  public Optional<SummaryState> getState(String id) {
    GetResponse r = getOrMissing(new GetRequest(SummaryJobExtension.STATE_INDEX, id));
    if (r == null || !r.isExists()) return Optional.empty();
    try (XContentParser p = parser(r)) {
      return Optional.of(SummaryState.parse(p, id, r.getSeqNo(), r.getPrimaryTerm()));
    } catch (IOException e) {
      throw new IllegalStateException("unreadable summary state doc [" + id + "]", e);
    }
  }

  @Override
  public boolean writeState(SummaryState state) {
    ensureIndices();
    try {
      XContentBuilder b = XContentFactory.jsonBuilder();
      state.toXContent(b, ToXContent.EMPTY_PARAMS);
      IndexRequest req =
          new IndexRequest(SummaryJobExtension.STATE_INDEX)
              .id(state.getId())
              .source(b)
              .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
      if (state.getSeqNo() >= 0) {
        req.setIfSeqNo(state.getSeqNo()).setIfPrimaryTerm(state.getPrimaryTerm());
      } else {
        req.opType(DocWriteRequest.OpType.CREATE);
      }
      pluginClient.index(req).actionGet(TIMEOUT);
      return true;
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (RuntimeException e) {
      if (ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException) return false;
      throw e;
    }
  }

  @Override
  public void deleteState(String id) {
    delete(SummaryJobExtension.STATE_INDEX, id);
  }

  private void delete(String index, String id) {
    try {
      pluginClient
          .delete(
              new DeleteRequest(index, id).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE))
          .actionGet(TIMEOUT);
    } catch (RuntimeException e) {
      if (!(ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException)) throw e;
    }
  }

  private GetResponse getOrMissing(GetRequest req) {
    try {
      return pluginClient.get(req).actionGet(TIMEOUT);
    } catch (RuntimeException e) {
      if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) return null;
      throw e;
    }
  }

  private void ensureIndices() {
    PlainActionFuture<Void> f = PlainActionFuture.newFuture();
    new SummaryStateStore.OpenSearch(pluginClient).ensureIndices(f);
    f.actionGet(TIMEOUT);
  }

  private static XContentParser parser(GetResponse r) throws IOException {
    return JsonXContent.jsonXContent.createParser(
        NamedXContentRegistry.EMPTY,
        DeprecationHandler.IGNORE_DEPRECATIONS,
        r.getSourceAsBytesRef().streamInput());
  }

  // ---- caller identity: source and target ----

  @Override
  public String runPpl(String query) {
    JSONObject body = new JSONObject().put("query", query);
    return client
        .execute(
            PPLQueryAction.INSTANCE, new TransportPPLQueryRequest(query, body, "/_plugins/_ppl"))
        .actionGet(PPL_TIMEOUT)
        .getResult();
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<TargetIndex> getTarget(String index) {
    GetMappingsResponse r;
    try {
      r =
          client
              .admin()
              .indices()
              .getMappings(new GetMappingsRequest().indices(index))
              .actionGet(TIMEOUT);
    } catch (RuntimeException e) {
      if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException)
        return Optional.empty();
      throw e;
    }
    MappingMetadata m = r.mappings().get(index);
    if (m == null && !r.mappings().isEmpty()) {
      // The name resolved to other indices: it is an alias (or a pattern).
      return Optional.of(new TargetIndex(Map.of(), Map.of(), List.copyOf(r.mappings().keySet())));
    }
    Map<String, Object> source = m == null ? Map.of() : m.sourceAsMap();
    Map<String, String> types = new LinkedHashMap<>();
    Object props = source.get("properties");
    if (props instanceof Map<?, ?> pm) {
      pm.forEach(
          (k, v) -> {
            Object t = v instanceof Map<?, ?> vm ? vm.get("type") : null;
            types.put((String) k, t == null ? "object" : t.toString());
          });
    }
    Object meta = source.get("_meta");
    return Optional.of(
        new TargetIndex(types, meta instanceof Map<?, ?> mm ? (Map<String, Object>) mm : Map.of()));
  }

  @Override
  public long countDocs(String index) {
    SearchResponse r =
        client
            .search(
                new SearchRequest(index)
                    .source(new SearchSourceBuilder().size(0).trackTotalHits(true)))
            .actionGet(TIMEOUT);
    return r.getHits().getTotalHits() == null ? 0 : r.getHits().getTotalHits().value();
  }

  @Override
  public void createTarget(String index, Map<String, Object> properties, Map<String, Object> meta) {
    client
        .admin()
        .indices()
        .create(new CreateIndexRequest(index).mapping(mapping(properties, meta)))
        .actionGet(TIMEOUT);
  }

  @Override
  public void putTargetMapping(
      String index, Map<String, Object> properties, Map<String, Object> meta) {
    client
        .admin()
        .indices()
        .putMapping(new PutMappingRequest(index).source(mapping(properties, meta)))
        .actionGet(TIMEOUT);
  }

  private static Map<String, Object> mapping(
      Map<String, Object> properties, Map<String, Object> meta) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("_meta", meta);
    m.put("properties", properties);
    return m;
  }

  @Override
  public Optional<String> dataStreamTemplate(String index) {
    // The node's own local cluster state, read in a stashed (internal) context: the plugin
    // subject has no cluster:monitor/state, and neither may the caller. Only template metadata
    // is used. A failure propagates: a dry run must not say valid when the check didn't run.
    Metadata metadata;
    try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
      metadata =
          client
              .admin()
              .cluster()
              .state(new ClusterStateRequest().clear().metadata(true).local(true))
              .actionGet(TIMEOUT)
              .getState()
              .metadata();
    }
    String name = MetadataIndexTemplateService.findV2Template(metadata, index, false);
    if (name == null) return Optional.empty();
    ComposableIndexTemplate t = metadata.templatesV2().get(name);
    return t != null && t.getDataStreamTemplate() != null ? Optional.of(name) : Optional.empty();
  }

  @Override
  public Optional<Instant> maxTime(String index, String field) {
    SearchResponse r =
        client
            .search(
                new SearchRequest(index)
                    .source(
                        new SearchSourceBuilder()
                            .size(0)
                            .aggregation(AggregationBuilders.max("m").field(field))))
            .actionGet(TIMEOUT);
    Max max = r.getAggregations().get("m");
    double v = max.getValue();
    return Double.isFinite(v) ? Optional.of(Instant.ofEpochMilli((long) v)) : Optional.empty();
  }

  // ---- who is calling ----

  @Override
  public User caller() {
    Object info =
        threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT);
    if (info instanceof User u) return u;
    if (info instanceof String s) return User.parse(s);
    return null;
  }

  /** The runner's check, so the API and the runner agree. */
  @Override
  public boolean securityEnabled() {
    return SummarySecurity.isSecured(nodeSettings);
  }
}
