/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.opensearch.sql.calcite.utils.OpenSearchTypeFactory.TYPE_FACTORY;

import java.sql.Connection;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.calcite.tools.FrameworkConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.opensearch.sql.calcite.plan.RequestBudget;
import org.opensearch.sql.calcite.plan.RequestBudget.Limits;
import org.opensearch.sql.calcite.plan.RequestBudget.Mode;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper;
import org.opensearch.sql.calcite.utils.CalciteToolsHelper.OpenSearchRelBuilder;
import org.opensearch.sql.common.setting.Settings;
import org.opensearch.sql.executor.QueryType;

class CalcitePlanContextBudgetTest {
  private MockedStatic<CalciteToolsHelper> helper;
  private final AtomicReference<RequestBudget> seenByPlannerCreation = new AtomicReference<>();

  @BeforeEach
  void setUp() {
    OpenSearchRelBuilder relBuilder = mock(OpenSearchRelBuilder.class);
    when(relBuilder.getRexBuilder()).thenReturn(mock(ExtendedRexBuilder.class));
    when(relBuilder.getRexBuilder().getTypeFactory()).thenReturn(TYPE_FACTORY);
    helper = mockStatic(CalciteToolsHelper.class);
    helper.when(() -> CalciteToolsHelper.connect(any(), any())).thenReturn(mock(Connection.class));
    helper
        .when(() -> CalciteToolsHelper.create(any(), any(), any()))
        .thenAnswer(
            inv -> {
              // the first planner is created here; it reaches the token through current()
              seenByPlannerCreation.set(RequestBudget.current());
              return relBuilder;
            });
  }

  @AfterEach
  void tearDown() {
    helper.close();
  }

  private CalcitePlanContext create(SysLimit limit) {
    return CalcitePlanContext.create(mock(FrameworkConfig.class), limit, QueryType.PPL);
  }

  @Test
  void tokenExistsAndIsInstalledBeforeTheFirstPlannerIsCreated() {
    CalcitePlanContext context = create(SysLimit.DEFAULT);
    assertNotNull(context.requestBudget);
    assertSame(context.requestBudget, seenByPlannerCreation.get());
    assertNull(RequestBudget.current(), "the install window closes with the constructor");
  }

  @Test
  void clonesShareOneToken() {
    CalcitePlanContext context = create(SysLimit.DEFAULT);
    assertSame(context.requestBudget, context.clone().requestBudget);
    assertSame(context.requestBudget, context.clone().clone().requestBudget);
  }

  @Test
  void tokenSnapshotsThePlanningSettingsAtRequestStart() {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.PLANNING_MODE)).thenReturn("enforce");
    when(settings.getSettingValue(Settings.Key.PLANNING_TIMEOUT_MS)).thenReturn(250L);
    when(settings.getSettingValue(Settings.Key.PLANNING_MAX_ALLOCATED_BYTES)).thenReturn(1L << 20);
    CalcitePlanContext context = create(SysLimit.fromSettings(settings));
    when(settings.getSettingValue(Settings.Key.PLANNING_MODE)).thenReturn("off"); // changed later
    assertEquals(new Limits(Mode.ENFORCE, 250, 1L << 20), context.requestBudget.limits());
  }

  @Test
  void unsetSettingsDefaultToLogOnlyAndUnlimited() {
    Settings settings = mock(Settings.class);
    assertEquals(Limits.DEFAULT, SysLimit.fromSettings(settings).planningLimits());
    assertEquals(new Limits(Mode.LOG_ONLY, 0, 0), Limits.DEFAULT);
  }

  @Test
  void invalidModeIsRejected() {
    Settings settings = mock(Settings.class);
    when(settings.getSettingValue(Settings.Key.PLANNING_MODE)).thenReturn("loud");
    org.junit.jupiter.api.Assertions.assertThrows(
        IllegalArgumentException.class, () -> SysLimit.fromSettings(settings));
  }
}
