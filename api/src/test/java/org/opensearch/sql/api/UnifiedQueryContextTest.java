/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.api;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.opensearch.sql.common.setting.Settings.Key.*;

import org.junit.Test;
import org.opensearch.sql.calcite.SysLimit;
import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.executor.QueryType;

public class UnifiedQueryContextTest extends UnifiedQueryTestBase {

  @Test
  public void testContextCreationWithDefaults() {
    UnifiedQueryContext context =
        UnifiedQueryContext.builder()
            .language(QueryType.PPL)
            .catalog("opensearch", testSchema)
            .defaultNamespace("opensearch")
            .build();

    assertNotNull("Context should be created", context);
    assertNotNull("PlanContext should be created", context.getPlanContext());
    assertNotNull("Settings should be created", context.getSettings());
    assertEquals(
        "Settings should have unlimited subsearch limits for clean logical plans",
        new SysLimit(
            SysLimit.DEFAULT.querySizeLimit(),
            0,
            0,
            new RuleCallLimit.Budget(
                RuleCallLimit.DEFAULT_LIMIT, RuleCallLimit.Enforcement.TRUNCATE)),
        SysLimit.fromSettings(context.getSettings()));
    assertEquals(
        "PPL_REX_MAX_MATCH_LIMIT default should be 10",
        Integer.valueOf(10),
        context.getSettings().getSettingValue(PPL_REX_MAX_MATCH_LIMIT));
  }

  @Test
  public void testContextCreationWithCustomConfig() {
    UnifiedQueryContext context =
        UnifiedQueryContext.builder()
            .language(QueryType.PPL)
            .catalog("opensearch", testSchema)
            .cacheMetadata(true)
            .setting("plugins.query.size_limit", 200)
            .setting("plugins.ppl.rex.max_match.limit", 5)
            .build();

    Integer querySizeLimit = context.getSettings().getSettingValue(QUERY_SIZE_LIMIT);
    assertEquals("Custom setting should be applied", Integer.valueOf(200), querySizeLimit);
    assertEquals(
        "Cluster-side override for PPL_REX_MAX_MATCH_LIMIT should reach the unified path",
        Integer.valueOf(5),
        context.getSettings().getSettingValue(PPL_REX_MAX_MATCH_LIMIT));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidSettingName() {
    UnifiedQueryContext.builder()
        .language(QueryType.PPL)
        .catalog("opensearch", testSchema)
        .setting("invalid.setting.name", 123)
        .build();
  }

  @Test(expected = NullPointerException.class)
  public void testMissingQueryType() {
    UnifiedQueryContext.builder().catalog("opensearch", testSchema).build();
  }

  @Test
  public void testSqlQueryType() {
    UnifiedQueryContext context =
        UnifiedQueryContext.builder()
            .language(QueryType.SQL)
            .catalog("opensearch", testSchema)
            .build();
    UnifiedQueryPlanner planner = new UnifiedQueryPlanner(context);
    assertNotNull("SQL planner should be created", planner);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidDefaultNamespace() {
    UnifiedQueryContext.builder()
        .language(QueryType.PPL)
        .catalog("opensearch", testSchema)
        .defaultNamespace("nonexistent")
        .build();
  }

  @Test
  public void testContextClose() throws Exception {
    // Create a separate context for this test to avoid affecting other tests
    UnifiedQueryContext testContext =
        UnifiedQueryContext.builder()
            .language(QueryType.PPL)
            .catalog("opensearch", testSchema)
            .defaultNamespace("opensearch")
            .build();

    assertFalse(testContext.getPlanContext().connection.isClosed());
    testContext.close();
    assertTrue(testContext.getPlanContext().connection.isClosed());
  }
}
