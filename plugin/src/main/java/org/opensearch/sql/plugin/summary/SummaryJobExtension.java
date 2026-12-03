/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary;

import org.opensearch.jobscheduler.spi.JobSchedulerExtension;
import org.opensearch.jobscheduler.spi.ScheduledJobParser;
import org.opensearch.jobscheduler.spi.ScheduledJobRunner;
import org.opensearch.sql.plugin.SQLPlugin;

/**
 * Second {@link JobSchedulerExtension} in the SQL plugin, with its own job index next to Flint's
 * {@code .async-query-scheduler}. Core's PluginsService hands the real plugin instance to a
 * one-argument constructor whose parameter is the plugin class.
 */
public class SummaryJobExtension implements JobSchedulerExtension {
  public static final String JOB_INDEX = ".plugins-ppl-summaries";
  public static final String STATE_INDEX = ".plugins-ppl-summaries-state";
  public static final String JOB_TYPE = "ppl-summary";

  public SummaryJobExtension(SQLPlugin plugin) {}

  @Override
  public String getJobType() {
    return JOB_TYPE;
  }

  @Override
  public String getJobIndex() {
    return JOB_INDEX;
  }

  @Override
  public ScheduledJobRunner getJobRunner() {
    // shortcut: no runner yet, and no job can exist before the API; the runner replaces this.
    return (job, context) -> {};
  }

  @Override
  public ScheduledJobParser getJobParser() {
    return SummaryJobParser.parser();
  }
}
