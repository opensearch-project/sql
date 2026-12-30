/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.prometheus.utils;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import okhttp3.OkHttpClient;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.sql.common.interceptors.AwsSigningInterceptor;
import org.opensearch.sql.common.interceptors.BasicAuthenticationInterceptor;
import org.opensearch.sql.common.interceptors.URIValidatorInterceptor;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.datasource.client.exceptions.DataSourceClientException;
import org.opensearch.sql.datasource.model.DataSourceMetadata;
import org.opensearch.sql.datasources.auth.AuthenticationType;
import org.opensearch.sql.prometheus.client.PrometheusClient;
import org.opensearch.sql.prometheus.client.PrometheusClientImpl;

/*
 * @opensearch.experimental
 */
public class PrometheusClientUtils {
  private PrometheusClientUtils() {}

  // Prometheus auth constants
  public static final String AUTH_TYPE = "prometheus.auth.type";
  public static final String USERNAME = "prometheus.auth.username";
  public static final String PASSWORD = "prometheus.auth.password";
  public static final String REGION = "prometheus.auth.region";
  public static final String ACCESS_KEY = "prometheus.auth.access_key";
  public static final String SECRET_KEY = "prometheus.auth.secret_key";

  // Prometheus URI constants
  public static final String PROMETHEUS_URI = "prometheus.uri";
  public static final String RULER_URI = "prometheus.ruler.uri";
  public static final String PROMETHEUS_TIMEOUT = "prometheus.timeout";
  public static final long DEFAULT_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(1);

  // AlertManager constants
  public static final String ALERTMANAGER_URI = "alertmanager.uri";
  public static final String ALERTMANAGER_AUTH_TYPE = "alertmanager.auth.type";
  public static final String ALERTMANAGER_USERNAME = "alertmanager.auth.username";
  public static final String ALERTMANAGER_PASSWORD = "alertmanager.auth.password";
  public static final String ALERTMANAGER_REGION = "alertmanager.auth.region";
  public static final String ALERTMANAGER_ACCESS_KEY = "alertmanager.auth.access_key";
  public static final String ALERTMANAGER_SECRET_KEY = "alertmanager.auth.secret_key";

  public static OkHttpClient getHttpClient(Map<String, String> config, Settings settings) {
    long timeoutMillis = resolveTimeoutMillis(config, settings);
    OkHttpClient.Builder okHttpClient = new OkHttpClient.Builder();
    okHttpClient.callTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    okHttpClient.readTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    okHttpClient.connectTimeout(30, TimeUnit.SECONDS);
    okHttpClient.followRedirects(false);
    okHttpClient.addInterceptor(
        new URIValidatorInterceptor(
            settings.getSettingValue(Settings.Key.DATASOURCES_URI_HOSTS_DENY_LIST)));
    if (config.get(AUTH_TYPE) != null) {
      AuthenticationType authenticationType =
          AuthenticationType.get(config.get(AUTH_TYPE));
      if (AuthenticationType.BASICAUTH.equals(authenticationType)) {
        okHttpClient.addInterceptor(
            new BasicAuthenticationInterceptor(
                config.get(USERNAME), config.get(PASSWORD)));
      } else if (AuthenticationType.AWSSIGV4AUTH.equals(authenticationType)) {
        okHttpClient.addInterceptor(
            new AwsSigningInterceptor(
                new AWSStaticCredentialsProvider(
                    new BasicAWSCredentials(
                        config.get(ACCESS_KEY), config.get(SECRET_KEY))),
                config.get(REGION),
                "aps"));
      } else {
        throw new IllegalArgumentException(
            String.format(
                "AUTH Type : %s is not supported with Prometheus Connector",
                config.get(AUTH_TYPE)));
      }
    }
    return okHttpClient.build();
  }

  /**
   * Resolves the HTTP timeout in milliseconds from datasource config, falling back to the cluster
   * setting and then the 1-minute default.
   *
   * @param config The datasource properties map
   * @param settings The cluster/plugin settings
   * @return Positive timeout duration in milliseconds
   */
  static long resolveTimeoutMillis(Map<String, String> config, Settings settings) {
    String configuredTimeout = config != null ? config.get(PROMETHEUS_TIMEOUT) : null;
    if (configuredTimeout != null) {
      TimeValue parsed = TimeValue.parseTimeValue(configuredTimeout, PROMETHEUS_TIMEOUT);
      if (parsed.millis() <= 0) {
        throw new IllegalArgumentException(
            String.format("%s must be positive, got: %s", PROMETHEUS_TIMEOUT, configuredTimeout));
      }
      return parsed.millis();
    }
    if (settings != null) {
      TimeValue clusterTimeout =
          settings.getSettingValue(Settings.Key.DATASOURCES_PROMETHEUS_TIMEOUT);
      if (clusterTimeout != null) {
        return clusterTimeout.millis();
      }
    }
    return DEFAULT_TIMEOUT_MILLIS;
  }

  /**
   * Creates a properties map for Alertmanager authentication based on the data source properties.
   *
   * @param properties The data source properties
   * @return A map containing Alertmanager authentication properties
   */
  public static Map<String, String> createAlertmanagerProperties(Map<String, String> properties) {
    Map<String, String> alertmanagerProperties = new HashMap<>();

    if (properties.containsKey(ALERTMANAGER_AUTH_TYPE)) {
      alertmanagerProperties.put(AUTH_TYPE, properties.get(ALERTMANAGER_AUTH_TYPE));

      String authType = properties.get(ALERTMANAGER_AUTH_TYPE);
      if (Objects.nonNull(authType)) {
        if (authType.equalsIgnoreCase("basicauth")) {
          alertmanagerProperties.put(USERNAME, properties.get(ALERTMANAGER_USERNAME));
          alertmanagerProperties.put(PASSWORD, properties.get(ALERTMANAGER_PASSWORD));
        } else if (authType.equalsIgnoreCase("awssigv4auth")) {
          alertmanagerProperties.put(ACCESS_KEY, properties.get(ALERTMANAGER_ACCESS_KEY));
          alertmanagerProperties.put(SECRET_KEY, properties.get(ALERTMANAGER_SECRET_KEY));
          alertmanagerProperties.put(REGION, properties.get(ALERTMANAGER_REGION));
        }
      }
    }

    return alertmanagerProperties;
  }

  /**
   * Checks if AlertManager configuration is present in the properties.
   *
   * @param properties The data source properties
   * @return true if Alertmanager URI is present, false otherwise
   */
  public static boolean hasAlertmanagerConfig(Map<String, String> properties) {
    return Objects.nonNull(properties.get(ALERTMANAGER_URI));
  }

  /**
   * Creates a PrometheusClient instance based on the provided data source metadata and settings. If
   * alertmanager settings are present, it creates an alertmanager client as well. Otherwise, it
   * reuses the prometheus http client for alertmanager calls with URI to be
   * {prometheus.url}/alertmanager.
   *
   * @param metadata The data source metadata
   * @param settings The application settings
   * @return A PrometheusClient instance
   * @throws DataSourceClientException if the host is not provided
   */
  public static PrometheusClient createPrometheusClient(
      DataSourceMetadata metadata, Settings settings) {
    String host = metadata.getProperties().get(PrometheusClientUtils.PROMETHEUS_URI);
    if (Objects.isNull(host)) {
      throw new DataSourceClientException("Host is required for Prometheus data source");
    }
    URI uri = URI.create(host);

    Map<String, String> properties = metadata.getProperties();
    OkHttpClient prometheusHttpClient = PrometheusClientUtils.getHttpClient(properties, settings);

    URI alertmanagerUri;
    OkHttpClient alertmanagerHttpClient = prometheusHttpClient;

    if (PrometheusClientUtils.hasAlertmanagerConfig(properties)) {
      String alertmanagerHost = properties.get(PrometheusClientUtils.ALERTMANAGER_URI);
      alertmanagerUri = URI.create(alertmanagerHost);

      Map<String, String> alertmanagerProperties =
          PrometheusClientUtils.createAlertmanagerProperties(properties);

      if (!alertmanagerProperties.isEmpty()) {
        alertmanagerHttpClient =
            PrometheusClientUtils.getHttpClient(alertmanagerProperties, settings);
      }
    } else {
      alertmanagerUri = URI.create(host.replaceAll("/$", "") + "/alertmanager");
    }

    // Ruler URI defaults to prometheus.uri when not explicitly configured
    String rulerHost = properties.get(PrometheusClientUtils.RULER_URI);
    URI rulerUri = rulerHost != null ? URI.create(rulerHost) : uri;

    return new PrometheusClientImpl(
        prometheusHttpClient, uri, alertmanagerHttpClient, alertmanagerUri, rulerUri);
  }
}
