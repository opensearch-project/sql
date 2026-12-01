/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.scan;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.opensearch.OpenSearchException;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.block.ClusterBlock;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.indices.SystemIndexRegistry;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.opensearch.client.OpenSearchClient;
import org.opensearch.transport.client.node.NodeClient;

/**
 * Refuses a {@code collect} destination that resolves to a system or hidden index, or to an index
 * with a write block. The name is resolved through the cluster the way the bulk write will resolve
 * it (aliases, date math), so an alias or date-math name cannot reach a hidden index that its own
 * spelling does not reveal. Only the index settings are read: write permission is not probed.
 */
public final class CollectDestinationCheck {

  /** One concrete index or an alias; expand hidden ones too so they can be seen and refused. */
  private static final IndicesOptions OPTIONS =
      IndicesOptions.fromOptions(false, false, true, true, true);

  /** Index settings that make every write to the index fail with a 403 cluster block. */
  private static final List<String> WRITE_BLOCKS =
      List.of(
          IndexMetadata.SETTING_BLOCKS_WRITE,
          IndexMetadata.SETTING_READ_ONLY,
          IndexMetadata.SETTING_READ_ONLY_ALLOW_DELETE);

  /** The cluster block each of {@link #WRITE_BLOCKS} sets. */
  private static final List<ClusterBlock> BLOCKS =
      List.of(
          IndexMetadata.INDEX_WRITE_BLOCK,
          IndexMetadata.INDEX_READ_ONLY_BLOCK,
          IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK);

  private CollectDestinationCheck() {}

  public static void check(OpenSearchClient client, String name) {
    refuseIfSystemOrHidden(name, name, Settings.EMPTY);
    Optional<NodeClient> node = client.getNodeClient();
    if (node.isEmpty()) {
      // shortcut: the REST client (standalone tests) skips cluster resolution; only the
      // dot-prefix and system-pattern checks on the name apply there.
      return;
    }
    GetSettingsResponse response =
        node.get()
            .admin()
            .indices()
            .prepareGetSettings(name)
            .setIndicesOptions(OPTIONS)
            .setNames(
                Stream.concat(Stream.of(IndexMetadata.SETTING_INDEX_HIDDEN), WRITE_BLOCKS.stream())
                    .toArray(String[]::new))
            .get();
    Map<String, Settings> targets = response.getIndexToSettings();
    if (!targets.containsKey(name)) {
      // An alias: the bulk write goes to its write index only, so the other indices behind it
      // (older rollover generations, often write-blocked) are not checked.
      String writeIndex = writeIndex(node.get(), name);
      if (writeIndex != null && targets.containsKey(writeIndex)) {
        targets = Map.of(writeIndex, targets.get(writeIndex));
      }
    }
    for (Map.Entry<String, Settings> e : targets.entrySet()) {
      refuseIfSystemOrHidden(name, e.getKey(), e.getValue());
      refuseIfWriteBlocked(e.getKey(), e.getValue());
    }
  }

  /**
   * The index a write to alias {@code alias} goes to: the one marked {@code is_write_index}, or the
   * only index of the alias. Null when there is none, or when the caller may not read the alias
   * (then every index behind it is checked). Throws when it points to several indices and none is
   * the write index.
   */
  private static String writeIndex(NodeClient node, String alias) {
    Map<String, List<AliasMetadata>> aliases;
    try {
      aliases = node.admin().indices().prepareGetAliases(alias).get().getAliases();
    } catch (OpenSearchException e) {
      return null;
    }
    List<String> indices = new ArrayList<>();
    boolean explicitlyNotWrite = false;
    for (Map.Entry<String, List<AliasMetadata>> e : aliases.entrySet()) {
      for (AliasMetadata a : e.getValue()) {
        if (a.alias().equals(alias)) {
          if (Boolean.TRUE.equals(a.writeIndex())) {
            return e.getKey();
          }
          if (Boolean.FALSE.equals(a.writeIndex())) {
            // Explicitly not the write index: core refuses the write even when it is the only one.
            explicitlyNotWrite = true;
          }
          indices.add(e.getKey());
        }
      }
    }
    if (indices.size() > 1) {
      // The bulk write refuses this alias, as core does; so does testmode, up front.
      throw new SemanticCheckException(
          String.format(
              "collect cannot write to alias [%s]: no write index is defined. It points to"
                  + " several indices, none with is_write_index=true.",
              alias));
    }
    if (explicitlyNotWrite) {
      throw new SemanticCheckException(
          String.format(
              "collect cannot write to alias [%s]: no write index is defined. Its only index has"
                  + " is_write_index=false.",
              alias));
    }
    return indices.size() == 1 ? indices.get(0) : null;
  }

  /**
   * The bulk write would fail on the same block; fail before any row is read or written, with the
   * exception OpenSearch gives a plain index request (403, or 429 for read_only_allow_delete).
   */
  private static void refuseIfWriteBlocked(String index, Settings settings) {
    for (int i = 0; i < WRITE_BLOCKS.size(); i++) {
      if (settings.getAsBoolean(WRITE_BLOCKS.get(i), false)) {
        throw new ClusterBlockException(Map.of(index, Set.of(BLOCKS.get(i))));
      }
    }
  }

  private static void refuseIfSystemOrHidden(String name, String index, Settings settings) {
    boolean hidden = settings.getAsBoolean(IndexMetadata.SETTING_INDEX_HIDDEN, false);
    if (index.startsWith(".") || hidden || SystemIndexRegistry.matchesSystemIndexPattern(index)) {
      throw new SemanticCheckException(
          String.format(
              "collect cannot write to system or hidden index [%s]%s",
              index, index.equals(name) ? "" : " (resolved from [" + name + "])"));
    }
  }
}
