/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;
import org.opensearch.common.settings.Settings;

public class SummarySecurityTest {

  @Test
  public void securityIsDetectedFromItsNodeSettings() {
    assertFalse(SummarySecurity.isSecured(Settings.EMPTY));
    assertTrue(
        SummarySecurity.isSecured(
            Settings.builder().put("plugins.security.ssl.http.enabled", true).build()));
    assertTrue(
        SummarySecurity.isSecured(
            Settings.builder().put("opendistro_security.ssl.http.enabled", true).build()));
  }

  @Test
  public void sslOnlyModeIsNotSecured() {
    // ssl_only: the plugin does TLS but no authentication, so no request carries a user.
    assertFalse(
        SummarySecurity.isSecured(
            Settings.builder()
                .put("plugins.security.ssl.http.enabled", true)
                .put("plugins.security.ssl_only", true)
                .build()));
    assertTrue(
        SummarySecurity.isSecured(
            Settings.builder()
                .put("plugins.security.ssl.http.enabled", true)
                .put("plugins.security.ssl_only", false)
                .build()));
  }

  @Test
  public void installedButDisabledSecurityPluginIsNotSecured() {
    Settings disabled =
        Settings.builder()
            .put("plugins.security.ssl.http.enabled", true)
            .put("plugins.security.disabled", true)
            .build();
    assertFalse(SummarySecurity.isSecured(disabled));
    assertFalse(
        SummarySecurity.isSecured(
            Settings.builder().put("plugins.security.disabled", true).build()));
    assertTrue(
        SummarySecurity.isSecured(
            Settings.builder()
                .put("plugins.security.ssl.http.enabled", true)
                .put("plugins.security.disabled", false)
                .build()));
  }
}
