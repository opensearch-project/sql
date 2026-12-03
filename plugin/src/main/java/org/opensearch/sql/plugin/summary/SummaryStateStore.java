/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.opensearch.ResourceAlreadyExistsException;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.transport.client.Client;

/**
 * Reads and writes {@link SummaryState} in {@link SummaryJobExtension#STATE_INDEX}, and flips the
 * job doc's {@code enabled} flag. Writes use compare-and-set on the seq_no and primary term of the
 * read, so a lost race is a normal result ({@link Optional#empty()}), not an exception.
 */
public interface SummaryStateStore {

  /** The state doc, or empty if the summary has none yet. */
  void get(String id, ActionListener<Optional<SummaryState>> listener);

  /**
   * Creates the initial doc. Empty if one already exists (the caller re-reads), so two ticks racing
   * to create can't both win.
   */
  void create(SummaryState initial, ActionListener<Optional<SummaryState>> listener);

  /**
   * Writes {@code next} only if the doc is still at {@code next}'s seq_no/primary term. Returns the
   * written state with its new seq_no, or empty if another writer got there first.
   */
  void compareAndSet(SummaryState next, ActionListener<Optional<SummaryState>> listener);

  /** Sets {@code enabled=false} on the job doc so job-scheduler stops ticking. */
  void disableJob(String id, ActionListener<Void> listener);

  /**
   * The index-backed store. Pass the plugin's own client ({@code PluginClient}): both indices are
   * system indices that only the plugin may write.
   */
  final class OpenSearch implements SummaryStateStore {
    private final Client client;

    public OpenSearch(Client client) {
      this.client = client;
    }

    /**
     * Creates the job and state indices from the bundled mapping and settings files. An index that
     * already exists is fine. The API's create path calls this before its first write.
     */
    public void ensureIndices(ActionListener<Void> listener) {
      ensureIndex(
          SummaryJobExtension.JOB_INDEX,
          "ppl-summaries-job-mapping.yml",
          ActionListener.wrap(
              r ->
                  ensureIndex(
                      SummaryJobExtension.STATE_INDEX, "ppl-summaries-state-mapping.yml", listener),
              listener::onFailure));
    }

    private void ensureIndex(String index, String mappingFile, ActionListener<Void> listener) {
      try {
        CreateIndexRequest req =
            new CreateIndexRequest(index)
                .mapping(resource(mappingFile), XContentType.YAML)
                .settings(resource("ppl-summaries-index-settings.yml"), XContentType.YAML);
        client
            .admin()
            .indices()
            .create(
                req,
                ActionListener.wrap(
                    r -> listener.onResponse(null),
                    e -> {
                      if (org.opensearch.ExceptionsHelper.unwrapCause(e)
                          instanceof ResourceAlreadyExistsException) {
                        listener.onResponse(null);
                      } else {
                        listener.onFailure(e);
                      }
                    }));
      } catch (IOException e) {
        listener.onFailure(e);
      }
    }

    private static String resource(String name) throws IOException {
      try (InputStream in = SummaryStateStore.class.getClassLoader().getResourceAsStream(name)) {
        if (in == null) throw new IOException("missing resource " + name);
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
      }
    }

    @Override
    public void get(String id, ActionListener<Optional<SummaryState>> listener) {
      client.get(
          new GetRequest(SummaryJobExtension.STATE_INDEX, id),
          ActionListener.wrap(
              r -> {
                if (!r.isExists()) {
                  listener.onResponse(Optional.empty());
                  return;
                }
                try (var p =
                    org.opensearch.common.xcontent.json.JsonXContent.jsonXContent.createParser(
                        org.opensearch.core.xcontent.NamedXContentRegistry.EMPTY,
                        org.opensearch.core.xcontent.DeprecationHandler.IGNORE_DEPRECATIONS,
                        r.getSourceAsBytesRef().streamInput())) {
                  listener.onResponse(
                      Optional.of(SummaryState.parse(p, id, r.getSeqNo(), r.getPrimaryTerm())));
                }
              },
              listener::onFailure));
    }

    @Override
    public void create(SummaryState initial, ActionListener<Optional<SummaryState>> listener) {
      write(initial, request(initial).create(true), listener);
    }

    @Override
    public void compareAndSet(SummaryState next, ActionListener<Optional<SummaryState>> listener) {
      write(
          next,
          request(next).setIfSeqNo(next.getSeqNo()).setIfPrimaryTerm(next.getPrimaryTerm()),
          listener);
    }

    private static IndexRequest request(SummaryState s) {
      try {
        XContentBuilder b = XContentFactory.jsonBuilder();
        s.toXContent(b, ToXContent.EMPTY_PARAMS);
        return new IndexRequest(SummaryJobExtension.STATE_INDEX)
            .id(s.getId())
            .source(b)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    private void write(
        SummaryState s, IndexRequest req, ActionListener<Optional<SummaryState>> listener) {
      client.index(
          req,
          ActionListener.wrap(
              r ->
                  listener.onResponse(
                      Optional.of(
                          s.toBuilder()
                              .seqNo(r.getSeqNo())
                              .primaryTerm(r.getPrimaryTerm())
                              .build())),
              e -> {
                if (e instanceof VersionConflictEngineException) {
                  listener.onResponse(Optional.empty());
                } else {
                  listener.onFailure(e);
                }
              }));
    }

    @Override
    public void disableJob(String id, ActionListener<Void> listener) {
      try {
        XContentBuilder b = XContentFactory.jsonBuilder().startObject().field("enabled", false);
        client.update(
            new org.opensearch.action.update.UpdateRequest(SummaryJobExtension.JOB_INDEX, id)
                .doc(b.endObject())
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE),
            ActionListener.wrap(r -> listener.onResponse(null), listener::onFailure));
      } catch (IOException e) {
        listener.onFailure(e);
      }
    }
  }
}
