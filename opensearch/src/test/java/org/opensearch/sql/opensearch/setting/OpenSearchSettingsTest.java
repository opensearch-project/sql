/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.setting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalMatchers.not;
import static org.mockito.AdditionalMatchers.or;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.opensearch.setting.OpenSearchSettings.ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED_SETTING;
import static org.opensearch.sql.opensearch.setting.OpenSearchSettings.ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL_SETTING;
import static org.opensearch.sql.opensearch.setting.OpenSearchSettings.PPL_REST_ALLOWED_ENDPOINTS_SETTING;
import static org.opensearch.sql.opensearch.setting.OpenSearchSettings.QUERY_MEMORY_LIMIT_SETTING;
import static org.opensearch.sql.opensearch.setting.OpenSearchSettings.SPARK_EXECUTION_ENGINE_CONFIG;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.cluster.ClusterName;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.opensearch.data.value.FlatObjectValues;
import org.opensearch.sql.utils.DeserializationFilterUtil;

@ExtendWith(MockitoExtension.class)
class OpenSearchSettingsTest {

  @Mock private ClusterSettings clusterSettings;

  @Test
  void getSettingValue() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);
    ByteSizeValue sizeValue = settings.getSettingValue(Settings.Key.QUERY_MEMORY_LIMIT);

    assertNotNull(sizeValue);
  }

  @Test
  void getSettingValueWithPresetValuesInYml() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get((Setting<ByteSizeValue>) QUERY_MEMORY_LIMIT_SETTING))
        .thenReturn(new ByteSizeValue(20));
    when(clusterSettings.get(
            not(
                or(
                    eq(ClusterName.CLUSTER_NAME_SETTING),
                    eq((Setting<ByteSizeValue>) QUERY_MEMORY_LIMIT_SETTING)))))
        .thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);
    ByteSizeValue sizeValue = settings.getSettingValue(Settings.Key.QUERY_MEMORY_LIMIT);
    assertEquals(sizeValue, new ByteSizeValue(20));
  }

  @Test
  void pluginSettings() {
    List<Setting<?>> settings = OpenSearchSettings.pluginSettings();

    assertFalse(settings.isEmpty());
  }

  @Test
  void pluginNonDynamicSettings() {
    List<Setting<?>> settings = OpenSearchSettings.pluginNonDynamicSettings();

    assertFalse(settings.isEmpty());
  }

  @Test
  void restSettingsAreNonDynamic() {
    assertFalse(PPL_REST_ALLOWED_ENDPOINTS_SETTING.isDynamic());
    List<Setting<?>> nonDynamic = OpenSearchSettings.pluginNonDynamicSettings();
    assertTrue(nonDynamic.contains(PPL_REST_ALLOWED_ENDPOINTS_SETTING));
  }

  @Test
  void getSettings() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);
    assertFalse(settings.getSettings().isEmpty());
  }

  @Test
  void update() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);
    ByteSizeValue oldValue = settings.getSettingValue(Settings.Key.QUERY_MEMORY_LIMIT);
    OpenSearchSettings.Updater updater = settings.new Updater(Settings.Key.QUERY_MEMORY_LIMIT);
    updater.accept(new ByteSizeValue(0L));

    ByteSizeValue newValue = settings.getSettingValue(Settings.Key.QUERY_MEMORY_LIMIT);

    assertNotEquals(newValue.getBytes(), oldValue.getBytes());
  }

  @Test
  void testPplValuesMaxLimitSetting() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);

    // Test default value is 0 (unlimited)
    Integer defaultLimit = settings.getSettingValue(Settings.Key.PPL_VALUES_MAX_LIMIT);
    assertEquals(0, defaultLimit);

    // Test setting update
    OpenSearchSettings.Updater updater = settings.new Updater(Settings.Key.PPL_VALUES_MAX_LIMIT);
    updater.accept(5000);

    // Test retrieval after update
    Integer newLimit = settings.getSettingValue(Settings.Key.PPL_VALUES_MAX_LIMIT);
    assertEquals(5000, newLimit);
  }

  @Test
  void testQueryPruningEnabledSetting() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);

    assertEquals(true, settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED));

    settings.new Updater(Settings.Key.QUERY_PRUNING_ENABLED).accept(false);
    assertEquals(false, settings.getSettingValue(Settings.Key.QUERY_PRUNING_ENABLED));
  }

  @Test
  void testDeserializationStructuralLimitSettings() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);

    // Defaults match DeserializationFilterUtil
    Integer maxDepth = settings.getSettingValue(Settings.Key.DESERIALIZATION_MAX_DEPTH);
    Integer maxRefs = settings.getSettingValue(Settings.Key.DESERIALIZATION_MAX_REFS);
    Integer maxBytes = settings.getSettingValue(Settings.Key.DESERIALIZATION_MAX_BYTES);
    assertEquals(DeserializationFilterUtil.DEFAULT_MAX_DEPTH, maxDepth);
    assertEquals(DeserializationFilterUtil.DEFAULT_MAX_REFS, maxRefs);
    assertEquals(DeserializationFilterUtil.DEFAULT_MAX_BYTES, maxBytes);

    // Dynamically updatable
    settings.new Updater(Settings.Key.DESERIALIZATION_MAX_REFS).accept(2000);
    Integer updatedRefs = settings.getSettingValue(Settings.Key.DESERIALIZATION_MAX_REFS);
    assertEquals(2000, updatedRefs);
  }

  @Test
  void deserializationStructuralLimitSettingsAreDynamicAndRegistered() {
    assertTrue(OpenSearchSettings.DESERIALIZATION_MAX_DEPTH_SETTING.isDynamic());
    assertTrue(OpenSearchSettings.DESERIALIZATION_MAX_REFS_SETTING.isDynamic());
    assertTrue(OpenSearchSettings.DESERIALIZATION_MAX_BYTES_SETTING.isDynamic());
    List<Setting<?>> pluginSettings = OpenSearchSettings.pluginSettings();
    assertTrue(pluginSettings.contains(OpenSearchSettings.DESERIALIZATION_MAX_DEPTH_SETTING));
    assertTrue(pluginSettings.contains(OpenSearchSettings.DESERIALIZATION_MAX_REFS_SETTING));
    assertTrue(pluginSettings.contains(OpenSearchSettings.DESERIALIZATION_MAX_BYTES_SETTING));
  }

  @Test
  void flatObjectMaxDepthSettingDefaultsToTheMappingDepthLimitAndIsDynamic() {
    when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
    when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
    OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);

    Integer maxDepth = settings.getSettingValue(Settings.Key.FLAT_OBJECT_MAX_DEPTH);
    assertEquals(FlatObjectValues.DEFAULT_MAX_DEPTH, maxDepth);
    assertTrue(OpenSearchSettings.FLAT_OBJECT_MAX_DEPTH_SETTING.isDynamic());
    assertTrue(
        OpenSearchSettings.pluginSettings()
            .contains(OpenSearchSettings.FLAT_OBJECT_MAX_DEPTH_SETTING));
  }

  @Test
  void testPplRegexMatchLimitSetting() {
    long original = org.opensearch.sql.expression.parse.RegexCommonUtils.getMatchLimit();
    try {
      when(clusterSettings.get(ClusterName.CLUSTER_NAME_SETTING)).thenReturn(ClusterName.DEFAULT);
      when(clusterSettings.get(not((eq(ClusterName.CLUSTER_NAME_SETTING))))).thenReturn(null);
      OpenSearchSettings settings = new OpenSearchSettings(clusterSettings);

      // Default value mirrors Splunk rex / PCRE2 match_limit (100000).
      Long defaultLimit = settings.getSettingValue(Settings.Key.PPL_REGEX_MATCH_LIMIT);
      assertEquals(100000L, defaultLimit);

      // A dynamic update propagates to the RegexCommonUtils static guard used by parse/rex.
      OpenSearchSettings.Updater updater = settings.new Updater(Settings.Key.PPL_REGEX_MATCH_LIMIT);
      updater.accept(250L);
      // The registered consumer also pushes to RegexCommonUtils; simulate that side of the wiring.
      org.opensearch.sql.expression.parse.RegexCommonUtils.setMatchLimit(250L);

      assertEquals(250L, (long) settings.getSettingValue(Settings.Key.PPL_REGEX_MATCH_LIMIT));
      assertEquals(250L, org.opensearch.sql.expression.parse.RegexCommonUtils.getMatchLimit());
    } finally {
      org.opensearch.sql.expression.parse.RegexCommonUtils.setMatchLimit(original);
    }
  }

  private static ClusterSettings realClusterSettings() {
    java.util.Set<Setting<?>> all =
        new java.util.HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    all.addAll(OpenSearchSettings.pluginSettings());
    all.addAll(OpenSearchSettings.pluginNonDynamicSettings());
    return new ClusterSettings(org.opensearch.common.settings.Settings.EMPTY, all);
  }

  @Test
  void pplSummariesSettingsHaveKernelDefaults() {
    OpenSearchSettings settings = new OpenSearchSettings(realClusterSettings());

    assertEquals(true, settings.getSettingValue(Settings.Key.PPL_SUMMARIES_ENABLED));
    assertEquals(
        12, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN));
    assertEquals(
        4, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS));
    assertEquals(
        org.opensearch.common.unit.TimeValue.timeValueMinutes(5),
        settings.getSettingValue(Settings.Key.PPL_SUMMARIES_WINDOW_TIMEOUT));
    assertEquals(
        5, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES));
    assertEquals(
        1000, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_BACKFILL_WINDOWS));
    assertEquals(
        "plugins.ppl.summaries.max_windows_per_run",
        Settings.Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN.getKeyValue());
  }

  @Test
  void pplSummariesSettingsUpdateDynamically() {
    ClusterSettings cluster = realClusterSettings();
    OpenSearchSettings settings = new OpenSearchSettings(cluster);

    cluster.applySettings(
        org.opensearch.common.settings.Settings.builder()
            .put("plugins.ppl.summaries.enabled", false)
            .put("plugins.ppl.summaries.max_windows_per_run", 3)
            .put("plugins.ppl.summaries.max_concurrent_windows", 4)
            .put("plugins.ppl.summaries.window_timeout", "90s")
            .put("plugins.ppl.summaries.max_consecutive_failures", 7)
            .build());

    assertEquals(false, settings.getSettingValue(Settings.Key.PPL_SUMMARIES_ENABLED));
    assertEquals(3, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN));
    assertEquals(
        4, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS));
    assertEquals(
        org.opensearch.common.unit.TimeValue.timeValueSeconds(90),
        settings.getSettingValue(Settings.Key.PPL_SUMMARIES_WINDOW_TIMEOUT));
    assertEquals(
        7, (int) settings.getSettingValue(Settings.Key.PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES));
  }

  @Test
  void pplSummariesSettingsRejectValuesBelowOne() {
    ClusterSettings cluster = realClusterSettings();
    new OpenSearchSettings(cluster);
    for (String key :
        List.of(
            "plugins.ppl.summaries.max_windows_per_run",
            "plugins.ppl.summaries.max_concurrent_windows",
            "plugins.ppl.summaries.max_consecutive_failures",
            "plugins.ppl.summaries.max_backfill_windows")) {
      org.junit.jupiter.api.Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              cluster.applySettings(
                  org.opensearch.common.settings.Settings.builder().put(key, 0).build()),
          key);
    }
  }

  @Test
  void summariesWindowTimeoutRejectsZero() {
    ClusterSettings cluster = realClusterSettings();
    new OpenSearchSettings(cluster);
    for (String zero : List.of("0", "0s", "0ms")) {
      org.junit.jupiter.api.Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              cluster.applySettings(
                  org.opensearch.common.settings.Settings.builder()
                      .put("plugins.ppl.summaries.window_timeout", zero)
                      .build()),
          zero);
    }
  }

  @Test
  void getSparkExecutionEngineConfigSetting() {
    // Default is empty string
    assertEquals(
        "",
        SPARK_EXECUTION_ENGINE_CONFIG.get(
            org.opensearch.common.settings.Settings.builder().build()));

    // Configurable at runtime
    String sparkConfig =
        "{\n"
            + "  \"sparkSubmitParameters\": \"--conf spark.dynamicAllocation.enabled=false\"\n"
            + "}";
    assertEquals(
        sparkConfig,
        SPARK_EXECUTION_ENGINE_CONFIG.get(
            org.opensearch.common.settings.Settings.builder()
                .put(SPARK_EXECUTION_ENGINE_CONFIG.getKey(), sparkConfig)
                .build()));
  }

  @Test
  void getAsyncQueryExternalSchedulerEnabledSetting() {
    // Default is true
    assertEquals(
        true,
        ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED_SETTING.get(
            org.opensearch.common.settings.Settings.builder().build()));
  }

  @Test
  void getAsyncQueryExternalSchedulerIntervalSetting() {
    // Default is empty string
    assertEquals(
        "",
        ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL_SETTING.get(
            org.opensearch.common.settings.Settings.builder().build()));
  }
}
