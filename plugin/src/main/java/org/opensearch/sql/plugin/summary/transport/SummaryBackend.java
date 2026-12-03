/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.opensearch.commons.authuser.User;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryState;

/**
 * What the summaries API needs from the cluster, as blocking calls. Two identities are involved,
 * and each method says which one it uses:
 *
 * <ul>
 *   <li><b>plugin</b>: the plugin's own system indices (job and state docs), through {@code
 *       PluginClient}.
 *   <li><b>caller</b>: anything that touches user data (the schema probe, the target index),
 *       through the node client in the caller's thread context, so the security plugin checks the
 *       caller.
 * </ul>
 *
 * Callers run these off the transport threads (see {@link TransportSummaryAction}).
 */
public interface SummaryBackend {

  /**
   * A target as the caller sees it: field types of top-level properties, and {@code _meta}. {@code
   * aliasOf} is empty for an index; for an alias it lists the indices behind it (the other fields
   * are then empty, because they belong to those indices).
   */
  record TargetIndex(
      Map<String, String> fieldTypes, Map<String, Object> meta, List<String> aliasOf) {
    public TargetIndex(Map<String, String> fieldTypes, Map<String, Object> meta) {
      this(fieldTypes, meta, List.of());
    }
  }

  // ---- plugin identity ----

  Optional<SummaryJob> getJob(String id);

  /** Creates the job doc. False if one with this id already exists. */
  boolean createJob(SummaryJob job);

  /** Sets {@code enabled} (and {@code enabled_time} when enabling) on the job doc. */
  void setJobEnabled(String id, boolean enabled, Instant at);

  void deleteJob(String id);

  /** Up to {@code size} job docs. Empty if the job index doesn't exist. */
  List<SummaryJob> listJobs(int size);

  Optional<SummaryState> getState(String id);

  /**
   * Writes the state doc. With a seq_no from a read, compare-and-set; without one, create-only, so
   * a doc already there is never overwritten. False when the write is refused for either reason.
   */
  boolean writeState(SummaryState state);

  void deleteState(String id);

  // ---- caller identity ----

  /** Runs a PPL query as the caller and returns the JDBC-format JSON result. */
  String runPpl(String query);

  /** The target's mapping, or empty if the index doesn't exist. */
  Optional<TargetIndex> getTarget(String index);

  long countDocs(String index);

  /** Creates the target with {@code properties} and {@code _meta}. */
  void createTarget(String index, Map<String, Object> properties, Map<String, Object> meta);

  /** Adds {@code properties} and {@code _meta} to an existing target. */
  void putTargetMapping(String index, Map<String, Object> properties, Map<String, Object> meta);

  /**
   * The index template that would make {@code index} a data stream if it were created, or empty.
   * Plugin identity: it reads index-template metadata, not user data.
   */
  Optional<String> dataStreamTemplate(String index);

  /** The latest value of a date field in the index, or empty if it has none. */
  Optional<Instant> maxTime(String index, String field);

  // ---- who is calling ----

  /** The caller as the security plugin sees it, or null without the security plugin. */
  User caller();

  /** Whether the security plugin is configured on this node. */
  boolean securityEnabled();
}
