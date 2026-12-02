/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import org.opensearch.common.settings.Settings;

/**
 * Whether summaries must treat this node as secured: the one check the runner and the API share, so
 * a summary created without an identity is never run unchecked (summaries-kernel-v1 §5).
 */
public final class SummarySecurity {
  private SummarySecurity() {}

  /** Settings that keep the plugin installed but leave requests without a user. */
  private static final java.util.List<String> OFF =
      java.util.List.of(
          "plugins.security.disabled",
          "plugins.security.ssl_only",
          "opendistro_security.disabled",
          "opendistro_security.ssl_only");

  /**
   * True when the security plugin's settings are present in the node settings and it is not
   * switched off with {@code plugins.security.disabled} (the plugin stays installed then, and puts
   * no user on any request) or run in {@code plugins.security.ssl_only} mode (TLS only, no
   * authentication). [open] ask the security plugin itself instead of reading settings; deciding
   * from whether a request carries a user does not work, because the admin certificate has none.
   */
  public static boolean isSecured(Settings settings) {
    for (String off : OFF) {
      if (settings.getAsBoolean(off, false)) return false;
    }
    return settings.keySet().stream()
        .anyMatch(k -> k.startsWith("plugins.security.") || k.startsWith("opendistro_security."));
  }
}
