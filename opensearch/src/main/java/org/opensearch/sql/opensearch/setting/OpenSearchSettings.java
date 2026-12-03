/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.setting;

import static org.opensearch.common.settings.Settings.EMPTY;
import static org.opensearch.common.unit.TimeValue.timeValueDays;
import static org.opensearch.common.unit.TimeValue.timeValueHours;
import static org.opensearch.common.unit.TimeValue.timeValueMinutes;
import static org.opensearch.common.unit.TimeValue.timeValueSeconds;
import static org.opensearch.sql.common.setting.Settings.Key.ENCYRPTION_MASTER_KEY;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.InputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.opensearch.cluster.ClusterName;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.SecureSetting;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.IndexSettings;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.sql.common.antlr.AstBuildGuard;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.opensearch.data.value.FlatObjectValues;
import org.opensearch.sql.utils.DeserializationFilterUtil;

/** Setting implementation on OpenSearch. */
@Log4j2
public class OpenSearchSettings extends Settings {
  /** Default settings. */
  private final Map<Settings.Key, Setting<?>> defaultSettings;

  /** Latest setting value for each registered key. Thread-safe is required. */
  @VisibleForTesting
  private final Map<Settings.Key, Object> latestSettings = new ConcurrentHashMap<>();

  public static final Setting<?> SQL_ENABLED_SETTING =
      Setting.boolSetting(
          Key.SQL_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> SQL_SLOWLOG_SETTING =
      Setting.intSetting(
          Key.SQL_SLOWLOG.getKeyValue(),
          2,
          0,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> SQL_CURSOR_KEEP_ALIVE_SETTING =
      Setting.positiveTimeSetting(
          Key.SQL_CURSOR_KEEP_ALIVE.getKeyValue(),
          timeValueMinutes(1),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_ENABLED_SETTING =
      Setting.boolSetting(
          Key.PPL_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<List<String>> PPL_REST_ALLOWED_ENDPOINTS_SETTING =
      Setting.listSetting(
          Key.PPL_REST_ALLOWED_ENDPOINTS.getKeyValue(),
          List.of("/_cluster/health"),
          Function.identity(),
          Setting.Property.NodeScope);

  /** Off rejects write commands such as {@code collect} at analysis; on defers to index perms. */
  public static final Setting<?> PPL_WRITE_COMMANDS_ENABLED_SETTING =
      Setting.boolSetting(
          Key.PPL_WRITE_COMMANDS_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<TimeValue> PPL_QUERY_TIMEOUT_SETTING =
      Setting.positiveTimeSetting(
          Key.PPL_QUERY_TIMEOUT.getKeyValue(),
          TimeValue.timeValueSeconds(300),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> PPL_SUMMARIES_ENABLED_SETTING =
      Setting.boolSetting(
          Key.PPL_SUMMARIES_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> PPL_SUMMARIES_MAX_WINDOWS_PER_RUN_SETTING =
      Setting.intSetting(
          Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN.getKeyValue(),
          12,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS_SETTING =
      Setting.intSetting(
          Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS.getKeyValue(),
          4,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<TimeValue> PPL_SUMMARIES_WINDOW_TIMEOUT_SETTING =
      Setting.timeSetting(
          Key.PPL_SUMMARIES_WINDOW_TIMEOUT.getKeyValue(),
          timeValueMinutes(5),
          org.opensearch.common.unit.TimeValue.timeValueMillis(1),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES_SETTING =
      Setting.intSetting(
          Key.PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES.getKeyValue(),
          5,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  /** Most windows a new summary may start behind: each run catches up max_windows_per_run. */
  public static final Setting<Integer> PPL_SUMMARIES_MAX_BACKFILL_WINDOWS_SETTING =
      Setting.intSetting(
          Key.PPL_SUMMARIES_MAX_BACKFILL_WINDOWS.getKeyValue(),
          1000,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_SYNTAX_LEGACY_PREFERRED_SETTING =
      Setting.boolSetting(
          Key.PPL_SYNTAX_LEGACY_PREFERRED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DEFAULT_PATTERN_METHOD_SETTING =
      Setting.simpleString(
          Key.PATTERN_METHOD.getKeyValue(),
          "SIMPLE_PATTERN",
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DEFAULT_PATTERN_MODE_SETTING =
      Setting.simpleString(
          Key.PATTERN_MODE.getKeyValue(),
          "LABEL",
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DEFAULT_PATTERN_MAX_SAMPLE_COUNT_SETTING =
      Setting.intSetting(
          Key.PATTERN_MAX_SAMPLE_COUNT.getKeyValue(),
          10,
          0,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DEFAULT_PATTERN_BUFFER_LIMIT_SETTING =
      Setting.intSetting(
          Key.PATTERN_BUFFER_LIMIT.getKeyValue(),
          100000,
          50000,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DEFAULT_PATTERN_SHOW_NUMBERED_TOKEN_SETTING =
      Setting.boolSetting(
          Key.PATTERN_SHOW_NUMBERED_TOKEN.getKeyValue(),
          false,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_REX_MAX_MATCH_LIMIT_SETTING =
      Setting.intSetting(
          Key.PPL_REX_MAX_MATCH_LIMIT.getKeyValue(),
          10,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_REGEX_MATCH_LIMIT_SETTING =
      Setting.longSetting(
          Key.PPL_REGEX_MATCH_LIMIT.getKeyValue(),
          RegexCommonUtils.DEFAULT_MATCH_LIMIT,
          1L,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_VALUES_MAX_LIMIT_SETTING =
      Setting.intSetting(
          Key.PPL_VALUES_MAX_LIMIT.getKeyValue(),
          0,
          -1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_SUBSEARCH_MAXOUT_SETTING =
      Setting.intSetting(
          Key.PPL_SUBSEARCH_MAXOUT.getKeyValue(),
          10000,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> PPL_JOIN_SUBSEARCH_MAXOUT_SETTING =
      Setting.intSetting(
          Key.PPL_JOIN_SUBSEARCH_MAXOUT.getKeyValue(),
          50000,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> CALCITE_ENGINE_ENABLED_SETTING =
      Setting.boolSetting(
          Key.CALCITE_ENGINE_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> CALCITE_FALLBACK_ALLOWED_SETTING =
      Setting.boolSetting(
          Key.CALCITE_FALLBACK_ALLOWED.getKeyValue(),
          false,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> CALCITE_PUSHDOWN_ENABLED_SETTING =
      Setting.boolSetting(
          Key.CALCITE_PUSHDOWN_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Double> CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR_SETTING =
      Setting.doubleSetting(
          Key.CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR.getKeyValue(),
          0.9,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> CALCITE_SUPPORT_ALL_JOIN_TYPES_SETTING =
      Setting.boolSetting(
          Key.CALCITE_SUPPORT_ALL_JOIN_TYPES.getKeyValue(),
          false,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> QUERY_MEMORY_LIMIT_SETTING =
      Setting.memorySizeSetting(
          Key.QUERY_MEMORY_LIMIT.getKeyValue(),
          "85%",
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> QUERY_SIZE_LIMIT_SETTING =
      Setting.intSetting(
          Key.QUERY_SIZE_LIMIT.getKeyValue(),
          IndexSettings.MAX_RESULT_WINDOW_SETTING,
          0,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> QUERY_ASYNC_MAX_RETAINED_JOBS_SETTING =
      Setting.intSetting(
          Key.QUERY_ASYNC_MAX_RETAINED_JOBS.getKeyValue(),
          1000,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> QUERY_PRUNING_ENABLED_SETTING =
      Setting.boolSetting(
          Key.QUERY_PRUNING_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> MAX_EXPRESSION_DEPTH_SETTING =
      Setting.intSetting(
          Key.MAX_EXPRESSION_DEPTH.getKeyValue(),
          AstBuildGuard.DEFAULT_MAX_DEPTH,
          0,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> DESERIALIZATION_MAX_DEPTH_SETTING =
      Setting.intSetting(
          Key.DESERIALIZATION_MAX_DEPTH.getKeyValue(),
          DeserializationFilterUtil.DEFAULT_MAX_DEPTH,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> DESERIALIZATION_MAX_REFS_SETTING =
      Setting.intSetting(
          Key.DESERIALIZATION_MAX_REFS.getKeyValue(),
          DeserializationFilterUtil.DEFAULT_MAX_REFS,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> DESERIALIZATION_MAX_BYTES_SETTING =
      Setting.intSetting(
          Key.DESERIALIZATION_MAX_BYTES.getKeyValue(),
          DeserializationFilterUtil.DEFAULT_MAX_BYTES,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  // Set the default value to QUERY_SIZE_LIMIT_SETTING
  public static final Setting<?> QUERY_BUCKET_SIZE_SETTING =
      Setting.intSetting(
          Key.QUERY_BUCKET_SIZE.getKeyValue(),
          OpenSearchSettings.QUERY_SIZE_LIMIT_SETTING,
          0,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> METRICS_ROLLING_WINDOW_SETTING =
      Setting.longSetting(
          Key.METRICS_ROLLING_WINDOW.getKeyValue(),
          3600L,
          2L,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> METRICS_ROLLING_INTERVAL_SETTING =
      Setting.longSetting(
          Key.METRICS_ROLLING_INTERVAL.getKeyValue(),
          60L,
          1L,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  // we are keeping this to not break upgrades if the config is already present.
  // This will be completely removed in 3.0.
  public static final Setting<InputStream> DATASOURCE_CONFIG =
      SecureSetting.secureFile(
          "plugins.query.federation.datasources.config", null, Setting.Property.Deprecated);

  public static final Setting<String> DATASOURCE_MASTER_SECRET_KEY =
      Setting.simpleString(
          ENCYRPTION_MASTER_KEY.getKeyValue(),
          Setting.Property.NodeScope,
          Setting.Property.Final,
          Setting.Property.Filtered);

  public static final Setting<List<String>> DATASOURCE_URI_HOSTS_DENY_LIST =
      Setting.listSetting(
          Key.DATASOURCES_URI_HOSTS_DENY_LIST.getKeyValue(),
          Collections.emptyList(),
          Function.identity(),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> DATASOURCE_ENABLED_SETTING =
      Setting.boolSetting(
          Key.DATASOURCES_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> ASYNC_QUERY_ENABLED_SETTING =
      Setting.boolSetting(
          Key.ASYNC_QUERY_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED_SETTING =
      Setting.boolSetting(
          Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<String> ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL_SETTING =
      Setting.simpleString(
          Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL.getKeyValue(),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<String> SPARK_EXECUTION_ENGINE_CONFIG =
      Setting.simpleString(
          Key.SPARK_EXECUTION_ENGINE_CONFIG.getKeyValue(),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> SPARK_EXECUTION_SESSION_LIMIT_SETTING =
      Setting.intSetting(
          Key.SPARK_EXECUTION_SESSION_LIMIT.getKeyValue(),
          10,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> SPARK_EXECUTION_REFRESH_JOB_LIMIT_SETTING =
      Setting.intSetting(
          Key.SPARK_EXECUTION_REFRESH_JOB_LIMIT.getKeyValue(),
          5,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<TimeValue> SESSION_INDEX_TTL_SETTING =
      Setting.positiveTimeSetting(
          Key.SESSION_INDEX_TTL.getKeyValue(),
          timeValueDays(30),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<TimeValue> RESULT_INDEX_TTL_SETTING =
      Setting.positiveTimeSetting(
          Key.RESULT_INDEX_TTL.getKeyValue(),
          timeValueDays(60),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> AUTO_INDEX_MANAGEMENT_ENABLED_SETTING =
      Setting.boolSetting(
          Key.AUTO_INDEX_MANAGEMENT_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  /** How often the cluster manager purges outdated request and result index documents. */
  public static final Setting<TimeValue> AUTO_INDEX_MANAGEMENT_INTERVAL_SETTING =
      Setting.timeSetting(
          Key.AUTO_INDEX_MANAGEMENT_INTERVAL.getKeyValue(),
          timeValueHours(24),
          timeValueSeconds(1),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> DATASOURCES_LIMIT_SETTING =
      Setting.intSetting(
          Key.DATASOURCES_LIMIT.getKeyValue(),
          20,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Long> SESSION_INACTIVITY_TIMEOUT_MILLIS_SETTING =
      Setting.longSetting(
          Key.SESSION_INACTIVITY_TIMEOUT_MILLIS.getKeyValue(),
          180000L,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<TimeValue> STREAMING_JOB_HOUSEKEEPER_INTERVAL_SETTING =
      Setting.positiveTimeSetting(
          Key.STREAMING_JOB_HOUSEKEEPER_INTERVAL.getKeyValue(),
          timeValueMinutes(15),
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<?> FIELD_TYPE_TOLERANCE_SETTING =
      Setting.boolSetting(
          Key.FIELD_TYPE_TOLERANCE.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Integer> FLAT_OBJECT_MAX_DEPTH_SETTING =
      Setting.intSetting(
          Key.FLAT_OBJECT_MAX_DEPTH.getKeyValue(),
          FlatObjectValues.DEFAULT_MAX_DEPTH,
          1,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  public static final Setting<Boolean> SQL_COMPLEX_WORKER_POOL_ENABLED_SETTING =
      Setting.boolSetting(
          Key.SQL_COMPLEX_WORKER_POOL_ENABLED.getKeyValue(),
          true,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  /** Construct OpenSearchSetting. The OpenSearchSetting must be singleton. */
  @SuppressWarnings("unchecked")
  public OpenSearchSettings(ClusterSettings clusterSettings) {
    ImmutableMap.Builder<Key, Setting<?>> settingBuilder = new ImmutableMap.Builder<>();
    register(
        settingBuilder,
        clusterSettings,
        Key.SQL_ENABLED,
        SQL_ENABLED_SETTING,
        new Updater(Key.SQL_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.SQL_SLOWLOG,
        SQL_SLOWLOG_SETTING,
        new Updater(Key.SQL_SLOWLOG));
    register(
        settingBuilder,
        clusterSettings,
        Key.SQL_CURSOR_KEEP_ALIVE,
        SQL_CURSOR_KEEP_ALIVE_SETTING,
        new Updater(Key.SQL_CURSOR_KEEP_ALIVE));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_ENABLED,
        PPL_ENABLED_SETTING,
        new Updater(Key.PPL_ENABLED));
    registerNonDynamicSettings(
        settingBuilder,
        clusterSettings,
        Key.PPL_REST_ALLOWED_ENDPOINTS,
        PPL_REST_ALLOWED_ENDPOINTS_SETTING);
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_WRITE_COMMANDS_ENABLED,
        PPL_WRITE_COMMANDS_ENABLED_SETTING,
        new Updater(Key.PPL_WRITE_COMMANDS_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_ENABLED,
        PPL_SUMMARIES_ENABLED_SETTING,
        new Updater(Key.PPL_SUMMARIES_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN,
        PPL_SUMMARIES_MAX_WINDOWS_PER_RUN_SETTING,
        new Updater(Key.PPL_SUMMARIES_MAX_WINDOWS_PER_RUN));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS,
        PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS_SETTING,
        new Updater(Key.PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_WINDOW_TIMEOUT,
        PPL_SUMMARIES_WINDOW_TIMEOUT_SETTING,
        new Updater(Key.PPL_SUMMARIES_WINDOW_TIMEOUT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES,
        PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES_SETTING,
        new Updater(Key.PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUMMARIES_MAX_BACKFILL_WINDOWS,
        PPL_SUMMARIES_MAX_BACKFILL_WINDOWS_SETTING,
        new Updater(Key.PPL_SUMMARIES_MAX_BACKFILL_WINDOWS));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_QUERY_TIMEOUT,
        PPL_QUERY_TIMEOUT_SETTING,
        new Updater(Key.PPL_QUERY_TIMEOUT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SYNTAX_LEGACY_PREFERRED,
        PPL_SYNTAX_LEGACY_PREFERRED_SETTING,
        new Updater(Key.PPL_SYNTAX_LEGACY_PREFERRED));
    register(
        settingBuilder,
        clusterSettings,
        Key.PATTERN_METHOD,
        DEFAULT_PATTERN_METHOD_SETTING,
        new Updater(Key.PATTERN_METHOD));
    register(
        settingBuilder,
        clusterSettings,
        Key.PATTERN_MODE,
        DEFAULT_PATTERN_MODE_SETTING,
        new Updater(Key.PATTERN_MODE));
    register(
        settingBuilder,
        clusterSettings,
        Key.PATTERN_MAX_SAMPLE_COUNT,
        DEFAULT_PATTERN_MAX_SAMPLE_COUNT_SETTING,
        new Updater(Key.PATTERN_MAX_SAMPLE_COUNT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PATTERN_BUFFER_LIMIT,
        DEFAULT_PATTERN_BUFFER_LIMIT_SETTING,
        new Updater(Key.PATTERN_BUFFER_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PATTERN_SHOW_NUMBERED_TOKEN,
        DEFAULT_PATTERN_SHOW_NUMBERED_TOKEN_SETTING,
        new Updater(Key.PATTERN_SHOW_NUMBERED_TOKEN));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_REX_MAX_MATCH_LIMIT,
        PPL_REX_MAX_MATCH_LIMIT_SETTING,
        new Updater(Key.PPL_REX_MAX_MATCH_LIMIT));
    Updater regexMatchLimitUpdater = new Updater(Key.PPL_REGEX_MATCH_LIMIT);
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_REGEX_MATCH_LIMIT,
        PPL_REGEX_MATCH_LIMIT_SETTING,
        // Keep the static guard in RegexCommonUtils (in the engine-agnostic core module) in sync
        // on both registration and dynamic change, since parse/rex matching is evaluated there.
        newValue -> {
          regexMatchLimitUpdater.accept(newValue);
          RegexCommonUtils.setMatchLimit(((Number) newValue).longValue());
        });
    // Seed the initial value: the update consumer above only fires on subsequent changes.
    Object regexMatchLimit = clusterSettings.get(PPL_REGEX_MATCH_LIMIT_SETTING);
    if (regexMatchLimit != null) {
      RegexCommonUtils.setMatchLimit(((Number) regexMatchLimit).longValue());
    }
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_VALUES_MAX_LIMIT,
        PPL_VALUES_MAX_LIMIT_SETTING,
        new Updater(Key.PPL_VALUES_MAX_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_SUBSEARCH_MAXOUT,
        PPL_SUBSEARCH_MAXOUT_SETTING,
        new Updater(Key.PPL_SUBSEARCH_MAXOUT));
    register(
        settingBuilder,
        clusterSettings,
        Key.PPL_JOIN_SUBSEARCH_MAXOUT,
        PPL_JOIN_SUBSEARCH_MAXOUT_SETTING,
        new Updater(Key.PPL_JOIN_SUBSEARCH_MAXOUT));
    register(
        settingBuilder,
        clusterSettings,
        Key.CALCITE_ENGINE_ENABLED,
        CALCITE_ENGINE_ENABLED_SETTING,
        new Updater(Key.CALCITE_ENGINE_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.CALCITE_FALLBACK_ALLOWED,
        CALCITE_FALLBACK_ALLOWED_SETTING,
        new Updater(Key.CALCITE_FALLBACK_ALLOWED));
    register(
        settingBuilder,
        clusterSettings,
        Key.CALCITE_PUSHDOWN_ENABLED,
        CALCITE_PUSHDOWN_ENABLED_SETTING,
        new Updater(Key.CALCITE_PUSHDOWN_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR,
        CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR_SETTING,
        new Updater(Key.CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR));
    register(
        settingBuilder,
        clusterSettings,
        Key.CALCITE_SUPPORT_ALL_JOIN_TYPES,
        CALCITE_SUPPORT_ALL_JOIN_TYPES_SETTING,
        new Updater(Key.CALCITE_SUPPORT_ALL_JOIN_TYPES));
    register(
        settingBuilder,
        clusterSettings,
        Key.QUERY_MEMORY_LIMIT,
        QUERY_MEMORY_LIMIT_SETTING,
        new Updater(Key.QUERY_MEMORY_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.QUERY_SIZE_LIMIT,
        QUERY_SIZE_LIMIT_SETTING,
        new Updater(Key.QUERY_SIZE_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.QUERY_ASYNC_MAX_RETAINED_JOBS,
        QUERY_ASYNC_MAX_RETAINED_JOBS_SETTING,
        new Updater(Key.QUERY_ASYNC_MAX_RETAINED_JOBS));
    register(
        settingBuilder,
        clusterSettings,
        Key.QUERY_PRUNING_ENABLED,
        QUERY_PRUNING_ENABLED_SETTING,
        new Updater(Key.QUERY_PRUNING_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.MAX_EXPRESSION_DEPTH,
        MAX_EXPRESSION_DEPTH_SETTING,
        new Updater(Key.MAX_EXPRESSION_DEPTH));
    register(
        settingBuilder,
        clusterSettings,
        Key.DESERIALIZATION_MAX_DEPTH,
        DESERIALIZATION_MAX_DEPTH_SETTING,
        new Updater(Key.DESERIALIZATION_MAX_DEPTH));
    register(
        settingBuilder,
        clusterSettings,
        Key.DESERIALIZATION_MAX_REFS,
        DESERIALIZATION_MAX_REFS_SETTING,
        new Updater(Key.DESERIALIZATION_MAX_REFS));
    register(
        settingBuilder,
        clusterSettings,
        Key.DESERIALIZATION_MAX_BYTES,
        DESERIALIZATION_MAX_BYTES_SETTING,
        new Updater(Key.DESERIALIZATION_MAX_BYTES));
    register(
        settingBuilder,
        clusterSettings,
        Key.QUERY_BUCKET_SIZE,
        QUERY_BUCKET_SIZE_SETTING,
        new Updater(Key.QUERY_BUCKET_SIZE));
    register(
        settingBuilder,
        clusterSettings,
        Key.SEARCH_MAX_BUCKETS,
        MultiBucketConsumerService.MAX_BUCKET_SETTING,
        new Updater(Key.SEARCH_MAX_BUCKETS));
    register(
        settingBuilder,
        clusterSettings,
        Key.METRICS_ROLLING_WINDOW,
        METRICS_ROLLING_WINDOW_SETTING,
        new Updater(Key.METRICS_ROLLING_WINDOW));
    register(
        settingBuilder,
        clusterSettings,
        Key.METRICS_ROLLING_INTERVAL,
        METRICS_ROLLING_INTERVAL_SETTING,
        new Updater(Key.METRICS_ROLLING_INTERVAL));
    register(
        settingBuilder,
        clusterSettings,
        Key.DATASOURCES_URI_HOSTS_DENY_LIST,
        DATASOURCE_URI_HOSTS_DENY_LIST,
        new Updater(Key.DATASOURCES_URI_HOSTS_DENY_LIST));
    register(
        settingBuilder,
        clusterSettings,
        Key.DATASOURCES_ENABLED,
        DATASOURCE_ENABLED_SETTING,
        new Updater(Key.DATASOURCES_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.ASYNC_QUERY_ENABLED,
        ASYNC_QUERY_ENABLED_SETTING,
        new Updater(Key.ASYNC_QUERY_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED,
        ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED_SETTING,
        new Updater(Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL,
        ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL_SETTING,
        new Updater(Key.ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL));
    register(
        settingBuilder,
        clusterSettings,
        Key.SPARK_EXECUTION_ENGINE_CONFIG,
        SPARK_EXECUTION_ENGINE_CONFIG,
        new Updater(Key.SPARK_EXECUTION_ENGINE_CONFIG));
    register(
        settingBuilder,
        clusterSettings,
        Key.SPARK_EXECUTION_SESSION_LIMIT,
        SPARK_EXECUTION_SESSION_LIMIT_SETTING,
        new Updater(Key.SPARK_EXECUTION_SESSION_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.SPARK_EXECUTION_REFRESH_JOB_LIMIT,
        SPARK_EXECUTION_REFRESH_JOB_LIMIT_SETTING,
        new Updater(Key.SPARK_EXECUTION_REFRESH_JOB_LIMIT));
    register(
        settingBuilder,
        clusterSettings,
        Key.SESSION_INDEX_TTL,
        SESSION_INDEX_TTL_SETTING,
        new Updater(Key.SESSION_INDEX_TTL));
    register(
        settingBuilder,
        clusterSettings,
        Key.RESULT_INDEX_TTL,
        RESULT_INDEX_TTL_SETTING,
        new Updater(Key.RESULT_INDEX_TTL));
    register(
        settingBuilder,
        clusterSettings,
        Key.AUTO_INDEX_MANAGEMENT_ENABLED,
        AUTO_INDEX_MANAGEMENT_ENABLED_SETTING,
        new Updater(Key.AUTO_INDEX_MANAGEMENT_ENABLED));
    register(
        settingBuilder,
        clusterSettings,
        Key.AUTO_INDEX_MANAGEMENT_INTERVAL,
        AUTO_INDEX_MANAGEMENT_INTERVAL_SETTING,
        new Updater(Key.AUTO_INDEX_MANAGEMENT_INTERVAL));
    register(
        settingBuilder,
        clusterSettings,
        Key.DATASOURCES_LIMIT,
        DATASOURCES_LIMIT_SETTING,
        new Updater(Key.DATASOURCES_LIMIT));
    registerNonDynamicSettings(
        settingBuilder, clusterSettings, Key.CLUSTER_NAME, ClusterName.CLUSTER_NAME_SETTING);
    register(
        settingBuilder,
        clusterSettings,
        Key.SESSION_INACTIVITY_TIMEOUT_MILLIS,
        SESSION_INACTIVITY_TIMEOUT_MILLIS_SETTING,
        new Updater(Key.SESSION_INACTIVITY_TIMEOUT_MILLIS));
    register(
        settingBuilder,
        clusterSettings,
        Key.STREAMING_JOB_HOUSEKEEPER_INTERVAL,
        STREAMING_JOB_HOUSEKEEPER_INTERVAL_SETTING,
        new Updater(Key.STREAMING_JOB_HOUSEKEEPER_INTERVAL));
    register(
        settingBuilder,
        clusterSettings,
        Key.FIELD_TYPE_TOLERANCE,
        FIELD_TYPE_TOLERANCE_SETTING,
        new Updater(Key.FIELD_TYPE_TOLERANCE));
    register(
        settingBuilder,
        clusterSettings,
        Key.FLAT_OBJECT_MAX_DEPTH,
        FLAT_OBJECT_MAX_DEPTH_SETTING,
        new Updater(Key.FLAT_OBJECT_MAX_DEPTH));
    register(
        settingBuilder,
        clusterSettings,
        Key.SQL_COMPLEX_WORKER_POOL_ENABLED,
        SQL_COMPLEX_WORKER_POOL_ENABLED_SETTING,
        new Updater(Key.SQL_COMPLEX_WORKER_POOL_ENABLED));
    defaultSettings = settingBuilder.build();
  }

  @SuppressWarnings("unchecked")
  @Override
  public <T> T getSettingValue(Settings.Key key) {
    return (T) latestSettings.getOrDefault(key, defaultSettings.get(key).getDefault(EMPTY));
  }

  /** Register the pair of {key, setting}. */
  private void register(
      ImmutableMap.Builder<Key, Setting<?>> settingBuilder,
      ClusterSettings clusterSettings,
      Settings.Key key,
      Setting setting,
      Consumer<Object> updater) {
    if (clusterSettings.get(setting) != null) {
      latestSettings.put(key, clusterSettings.get(setting));
    }
    settingBuilder.put(key, setting);
    clusterSettings.addSettingsUpdateConsumer(setting, updater);
  }

  /** Register Non Dynamic Settings without consumer. */
  private void registerNonDynamicSettings(
      ImmutableMap.Builder<Key, Setting<?>> settingBuilder,
      ClusterSettings clusterSettings,
      Settings.Key key,
      Setting setting) {
    settingBuilder.put(key, setting);
    if (clusterSettings.get(setting) != null) {
      latestSettings.put(key, clusterSettings.get(setting));
    }
  }

  /**
   * Add the inner class only for UT coverage purpose. Lambda could be much elegant solution. But
   * which is hard to test.
   */
  @VisibleForTesting
  @RequiredArgsConstructor
  class Updater implements Consumer {
    private final Settings.Key key;

    @Override
    public void accept(Object newValue) {
      log.debug("The value of setting [{}] changed to [{}]", key, newValue);
      latestSettings.put(key, newValue);
    }
  }

  /** Used by Plugin to init Setting. */
  public static List<Setting<?>> pluginSettings() {
    return new ImmutableList.Builder<Setting<?>>()
        .add(SQL_ENABLED_SETTING)
        .add(SQL_SLOWLOG_SETTING)
        .add(SQL_CURSOR_KEEP_ALIVE_SETTING)
        .add(MAX_EXPRESSION_DEPTH_SETTING)
        .add(DESERIALIZATION_MAX_DEPTH_SETTING)
        .add(DESERIALIZATION_MAX_REFS_SETTING)
        .add(DESERIALIZATION_MAX_BYTES_SETTING)
        .add(PPL_ENABLED_SETTING)
        .add(PPL_QUERY_TIMEOUT_SETTING)
        .add(PPL_SYNTAX_LEGACY_PREFERRED_SETTING)
        .add(PPL_SUMMARIES_ENABLED_SETTING)
        .add(PPL_SUMMARIES_MAX_WINDOWS_PER_RUN_SETTING)
        .add(PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS_SETTING)
        .add(PPL_SUMMARIES_WINDOW_TIMEOUT_SETTING)
        .add(PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES_SETTING)
        .add(PPL_SUMMARIES_MAX_BACKFILL_WINDOWS_SETTING)
        .add(CALCITE_ENGINE_ENABLED_SETTING)
        .add(CALCITE_FALLBACK_ALLOWED_SETTING)
        .add(CALCITE_PUSHDOWN_ENABLED_SETTING)
        .add(CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR_SETTING)
        .add(CALCITE_SUPPORT_ALL_JOIN_TYPES_SETTING)
        .add(DEFAULT_PATTERN_METHOD_SETTING)
        .add(DEFAULT_PATTERN_MODE_SETTING)
        .add(DEFAULT_PATTERN_MAX_SAMPLE_COUNT_SETTING)
        .add(DEFAULT_PATTERN_BUFFER_LIMIT_SETTING)
        .add(DEFAULT_PATTERN_SHOW_NUMBERED_TOKEN_SETTING)
        .add(PPL_REX_MAX_MATCH_LIMIT_SETTING)
        .add(PPL_REGEX_MATCH_LIMIT_SETTING)
        .add(PPL_VALUES_MAX_LIMIT_SETTING)
        .add(PPL_SUBSEARCH_MAXOUT_SETTING)
        .add(PPL_WRITE_COMMANDS_ENABLED_SETTING)
        .add(PPL_JOIN_SUBSEARCH_MAXOUT_SETTING)
        .add(QUERY_MEMORY_LIMIT_SETTING)
        .add(QUERY_SIZE_LIMIT_SETTING)
        .add(QUERY_ASYNC_MAX_RETAINED_JOBS_SETTING)
        .add(QUERY_PRUNING_ENABLED_SETTING)
        .add(QUERY_BUCKET_SIZE_SETTING)
        .add(METRICS_ROLLING_WINDOW_SETTING)
        .add(METRICS_ROLLING_INTERVAL_SETTING)
        .add(DATASOURCE_URI_HOSTS_DENY_LIST)
        .add(DATASOURCE_ENABLED_SETTING)
        .add(ASYNC_QUERY_ENABLED_SETTING)
        .add(ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED_SETTING)
        .add(ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL_SETTING)
        .add(SPARK_EXECUTION_ENGINE_CONFIG)
        .add(SPARK_EXECUTION_SESSION_LIMIT_SETTING)
        .add(SPARK_EXECUTION_REFRESH_JOB_LIMIT_SETTING)
        .add(SESSION_INDEX_TTL_SETTING)
        .add(RESULT_INDEX_TTL_SETTING)
        .add(AUTO_INDEX_MANAGEMENT_ENABLED_SETTING)
        .add(AUTO_INDEX_MANAGEMENT_INTERVAL_SETTING)
        .add(DATASOURCES_LIMIT_SETTING)
        .add(SESSION_INACTIVITY_TIMEOUT_MILLIS_SETTING)
        .add(STREAMING_JOB_HOUSEKEEPER_INTERVAL_SETTING)
        .add(FIELD_TYPE_TOLERANCE_SETTING)
        .add(FLAT_OBJECT_MAX_DEPTH_SETTING)
        .add(SQL_COMPLEX_WORKER_POOL_ENABLED_SETTING)
        .build();
  }

  /** Init Non Dynamic Plugin Settings. */
  public static List<Setting<?>> pluginNonDynamicSettings() {
    return new ImmutableList.Builder<Setting<?>>()
        .add(DATASOURCE_MASTER_SECRET_KEY)
        .add(DATASOURCE_CONFIG)
        .add(PPL_REST_ALLOWED_ENDPOINTS_SETTING)
        .build();
  }

  /** Used by local cluster to get settings from a setting instance. */
  public List<Setting<?>> getSettings() {
    return pluginSettings();
  }
}
