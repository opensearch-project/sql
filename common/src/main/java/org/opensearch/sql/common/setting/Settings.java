/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.setting;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/** Setting. */
public abstract class Settings {
  @RequiredArgsConstructor
  public enum Key {

    /** SQL Settings. */
    SQL_ENABLED("plugins.sql.enabled"),
    SQL_SLOWLOG("plugins.sql.slowlog"),
    SQL_CURSOR_KEEP_ALIVE("plugins.sql.cursor.keep_alive"),

    /** PPL Settings. */
    PPL_ENABLED("plugins.ppl.enabled"),
    PPL_QUERY_TIMEOUT("plugins.ppl.query.timeout"),
    PATTERN_METHOD("plugins.ppl.pattern.method"),
    PATTERN_MODE("plugins.ppl.pattern.mode"),
    PATTERN_MAX_SAMPLE_COUNT("plugins.ppl.pattern.max.sample.count"),
    PATTERN_BUFFER_LIMIT("plugins.ppl.pattern.buffer.limit"),
    PATTERN_SHOW_NUMBERED_TOKEN("plugins.ppl.pattern.show.numbered.token"),
    PPL_REX_MAX_MATCH_LIMIT("plugins.ppl.rex.max_match.limit"),
    PPL_REGEX_MATCH_LIMIT("plugins.ppl.regex.match.limit"),
    PPL_VALUES_MAX_LIMIT("plugins.ppl.values.max.limit"),
    PPL_SYNTAX_LEGACY_PREFERRED("plugins.ppl.syntax.legacy.preferred"),
    PPL_SUBSEARCH_MAXOUT("plugins.ppl.subsearch.maxout"),
    PPL_JOIN_SUBSEARCH_MAXOUT("plugins.ppl.join.subsearch_maxout"),
    PPL_REST_ALLOWED_ENDPOINTS("plugins.ppl.rest.allowed_endpoints"),
    PPL_WRITE_COMMANDS_ENABLED("plugins.ppl.write_commands.enable"),

    /** PPL summaries (experimental): scheduled PPL that writes window results to an index. */
    PPL_SUMMARIES_ENABLED("plugins.ppl.summaries.enabled"),
    PPL_SUMMARIES_MAX_WINDOWS_PER_RUN("plugins.ppl.summaries.max_windows_per_run"),
    PPL_SUMMARIES_MAX_CONCURRENT_WINDOWS("plugins.ppl.summaries.max_concurrent_windows"),
    PPL_SUMMARIES_WINDOW_TIMEOUT("plugins.ppl.summaries.window_timeout"),
    PPL_SUMMARIES_MAX_CONSECUTIVE_FAILURES("plugins.ppl.summaries.max_consecutive_failures"),
    PPL_SUMMARIES_MAX_BACKFILL_WINDOWS("plugins.ppl.summaries.max_backfill_windows"),

    /** Enable Calcite as execution engine */
    CALCITE_ENGINE_ENABLED("plugins.calcite.enabled"),
    CALCITE_FALLBACK_ALLOWED("plugins.calcite.fallback.allowed"),
    CALCITE_PUSHDOWN_ENABLED("plugins.calcite.pushdown.enabled"),
    CALCITE_PUSHDOWN_ROWCOUNT_ESTIMATION_FACTOR(
        "plugins.calcite.pushdown.rowcount.estimation.factor"),
    CALCITE_SUPPORT_ALL_JOIN_TYPES("plugins.calcite.all_join_types.allowed"),

    /** Query Settings. */
    FIELD_TYPE_TOLERANCE("plugins.query.field_type_tolerance"),
    FLAT_OBJECT_MAX_DEPTH("plugins.query.flat_object.max_depth"),

    /** Common Settings for SQL and PPL. */
    QUERY_MEMORY_LIMIT("plugins.query.memory_limit"),
    QUERY_SIZE_LIMIT("plugins.query.size_limit"),
    QUERY_ASYNC_MAX_RETAINED_JOBS("plugins.query.async.max_retained_jobs"),
    QUERY_PRUNING_ENABLED("plugins.query.pruning.enabled"),
    MAX_EXPRESSION_DEPTH("plugins.query.max_expression_depth"),
    DESERIALIZATION_MAX_DEPTH("plugins.query.deserialization.max_depth"),
    DESERIALIZATION_MAX_REFS("plugins.query.deserialization.max_refs"),
    DESERIALIZATION_MAX_BYTES("plugins.query.deserialization.max_bytes"),
    QUERY_BUCKET_SIZE("plugins.query.buckets"),
    SEARCH_MAX_BUCKETS("search.max_buckets"),
    ENCYRPTION_MASTER_KEY("plugins.query.datasources.encryption.masterkey"),
    DATASOURCES_URI_HOSTS_DENY_LIST("plugins.query.datasources.uri.hosts.denylist"),
    DATASOURCES_LIMIT("plugins.query.datasources.limit"),
    DATASOURCES_ENABLED("plugins.query.datasources.enabled"),

    METRICS_ROLLING_WINDOW("plugins.query.metrics.rolling_window"),
    METRICS_ROLLING_INTERVAL("plugins.query.metrics.rolling_interval"),
    SPARK_EXECUTION_ENGINE_CONFIG("plugins.query.executionengine.spark.config"),
    CLUSTER_NAME("cluster.name"),
    SPARK_EXECUTION_SESSION_LIMIT("plugins.query.executionengine.spark.session.limit"),
    SPARK_EXECUTION_REFRESH_JOB_LIMIT("plugins.query.executionengine.spark.refresh_job.limit"),
    SESSION_INDEX_TTL("plugins.query.executionengine.spark.session.index.ttl"),
    RESULT_INDEX_TTL("plugins.query.executionengine.spark.result.index.ttl"),
    AUTO_INDEX_MANAGEMENT_ENABLED(
        "plugins.query.executionengine.spark.auto_index_management.enabled"),
    AUTO_INDEX_MANAGEMENT_INTERVAL(
        "plugins.query.executionengine.spark.auto_index_management.interval"),
    SESSION_INACTIVITY_TIMEOUT_MILLIS(
        "plugins.query.executionengine.spark.session_inactivity_timeout_millis"),

    /** Async query Settings * */
    ASYNC_QUERY_ENABLED("plugins.query.executionengine.async_query.enabled"),
    ASYNC_QUERY_EXTERNAL_SCHEDULER_ENABLED(
        "plugins.query.executionengine.async_query.external_scheduler.enabled"),
    ASYNC_QUERY_EXTERNAL_SCHEDULER_INTERVAL(
        "plugins.query.executionengine.async_query.external_scheduler.interval"),
    STREAMING_JOB_HOUSEKEEPER_INTERVAL(
        "plugins.query.executionengine.spark.streamingjobs.housekeeper.interval"),

    /** Thread Pool Settings. */
    SQL_COMPLEX_WORKER_POOL_ENABLED("plugins.sql.complex_worker_pool.enabled");

    @Getter private final String keyValue;

    private static final Map<String, Key> ALL_KEYS;

    static {
      ImmutableMap.Builder<String, Key> builder = new ImmutableMap.Builder<>();
      for (Key key : Key.values()) {
        builder.put(key.getKeyValue(), key);
      }
      ALL_KEYS = builder.build();
    }

    public static Optional<Key> of(String keyValue) {
      String key = Strings.isNullOrEmpty(keyValue) ? "" : keyValue.toLowerCase();
      return Optional.ofNullable(ALL_KEYS.getOrDefault(key, null));
    }
  }

  /** Get Setting Value. */
  public abstract <T> T getSettingValue(Key key);

  public abstract List<?> getSettings();
}
