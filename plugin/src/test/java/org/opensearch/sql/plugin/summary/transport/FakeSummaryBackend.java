/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.opensearch.commons.authuser.User;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryState;

/** In-memory {@link SummaryBackend} that records every write. */
class FakeSummaryBackend implements SummaryBackend {
  final Map<String, SummaryJob> jobs = new LinkedHashMap<>();
  final Map<String, SummaryState> states = new HashMap<>();
  final Map<String, TargetIndex> targets = new HashMap<>();
  final Map<String, Long> docCounts = new HashMap<>();
  final Map<String, Instant> maxTimes = new HashMap<>();
  final List<String> writes = new ArrayList<>();
  final List<String> pplQueries = new ArrayList<>();

  /** JDBC-format result of the schema probe. */
  String pplResult;

  RuntimeException pplFailure;
  RuntimeException getTargetFailure;
  RuntimeException countDocsFailure;
  RuntimeException maxTimeFailure;
  RuntimeException writeStateFailure;
  int loseWrites;

  /** Runs just before a create-only state write, to play another writer winning the race. */
  Runnable beforeStateCreate = () -> {};

  /** Index name to the data-stream-only template that would match it. */
  final Map<String, String> dataStreamTemplates = new HashMap<>();

  @Override
  public Optional<String> dataStreamTemplate(String index) {
    return Optional.ofNullable(dataStreamTemplates.get(index));
  }

  /** Makes {@code getTarget} answer as for a closed index. */
  void targetFailure(String index) {
    getTargetFailure =
        new org.opensearch.indices.IndexClosedException(
            new org.opensearch.core.index.Index(index, "u"));
  }

  RuntimeException createTargetFailure;
  RuntimeException putMappingFailure;
  User caller;
  boolean secured;

  @Override
  public Optional<SummaryJob> getJob(String id) {
    return Optional.ofNullable(jobs.get(id));
  }

  @Override
  public boolean createJob(SummaryJob job) {
    if (jobs.containsKey(job.getName())) return false;
    writes.add("job:" + job.getName());
    jobs.put(job.getName(), job);
    return true;
  }

  @Override
  public void setJobEnabled(String id, boolean enabled, Instant at) {
    writes.add("enabled:" + id + "=" + enabled);
    jobs.computeIfPresent(id, (k, j) -> j.toBuilder().enabled(enabled).enabledTime(at).build());
  }

  @Override
  public void deleteJob(String id) {
    writes.add("delete-job:" + id);
    jobs.remove(id);
  }

  @Override
  public List<SummaryJob> listJobs(int size) {
    return jobs.values().stream().limit(size).toList();
  }

  @Override
  public Optional<SummaryState> getState(String id) {
    // A doc read from an index has a seq_no; tests that put one by hand leave it unset.
    return Optional.ofNullable(states.get(id))
        .map(s -> s.getSeqNo() >= 0 ? s : s.toBuilder().seqNo(0).primaryTerm(1).build());
  }

  @Override
  public boolean writeState(SummaryState state) {
    if (writeStateFailure != null) throw writeStateFailure;
    if (loseWrites > 0 && state.getSeqNo() >= 0) {
      loseWrites--;
      return false; // a lost compare-and-set
    }
    if (state.getSeqNo() < 0) {
      // As the real backend: no seq_no means op_type create, which a doc already there refuses.
      beforeStateCreate.run();
      if (states.containsKey(state.getId())) return false;
    }
    writes.add("state:" + state.getId());
    SummaryState current = states.get(state.getId());
    long seq = current == null ? 0 : current.getSeqNo() + 1;
    states.put(state.getId(), state.toBuilder().seqNo(seq).primaryTerm(1).build());
    return true;
  }

  @Override
  public void deleteState(String id) {
    writes.add("delete-state:" + id);
    states.remove(id);
  }

  @Override
  public String runPpl(String query) {
    pplQueries.add(query);
    if (pplFailure != null) throw pplFailure;
    return pplResult;
  }

  @Override
  public Optional<TargetIndex> getTarget(String index) {
    if (getTargetFailure != null) throw getTargetFailure;
    return Optional.ofNullable(targets.get(index));
  }

  @Override
  public long countDocs(String index) {
    if (countDocsFailure != null) throw countDocsFailure;
    return docCounts.getOrDefault(index, 0L);
  }

  @Override
  public void createTarget(String index, Map<String, Object> properties, Map<String, Object> meta) {
    if (createTargetFailure != null) throw createTargetFailure;
    writes.add("create-target:" + index);
    targets.put(index, new TargetIndex(types(properties), meta));
  }

  @Override
  public void putTargetMapping(
      String index, Map<String, Object> properties, Map<String, Object> meta) {
    if (putMappingFailure != null) throw putMappingFailure;
    writes.add("put-mapping:" + index);
    Map<String, String> merged = new HashMap<>(targets.get(index).fieldTypes());
    merged.putAll(types(properties));
    targets.put(index, new TargetIndex(merged, meta));
  }

  @SuppressWarnings("unchecked")
  static Map<String, String> types(Map<String, Object> properties) {
    Map<String, String> out = new LinkedHashMap<>();
    properties.forEach((k, v) -> out.put(k, (String) ((Map<String, Object>) v).get("type")));
    return out;
  }

  @Override
  public Optional<Instant> maxTime(String index, String field) {
    if (maxTimeFailure != null) throw maxTimeFailure;
    return Optional.ofNullable(maxTimes.get(index));
  }

  @Override
  public User caller() {
    return caller;
  }

  @Override
  public boolean securityEnabled() {
    return secured;
  }
}
