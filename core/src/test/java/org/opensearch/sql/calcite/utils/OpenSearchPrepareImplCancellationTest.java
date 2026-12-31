/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite.utils;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.sql.Connection;
import org.apache.calcite.jdbc.CalcitePrepare;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.server.CalciteServerStatement;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.calcite.plan.CheckedRexBuilder;
import org.opensearch.sql.calcite.plan.PlanningCheckpoints;
import org.opensearch.sql.executor.QueryCancellation;

/**
 * The cluster and planner that {@code prepareStatement} creates carry the query's cancellation, as
 * the analysis cluster does.
 */
class OpenSearchPrepareImplCancellationTest {

  private final QueryCancellation cancellation = () -> null;

  /** Exposes the cluster and planner {@code prepareStatement} creates. */
  private static final class Probe extends CalciteToolsHelper.OpenSearchPrepareImpl {
    Probe(QueryCancellation cancellation) {
      super(cancellation);
    }

    RelOptPlanner planner(CalcitePrepare.Context context) {
      return createPlanner(context);
    }

    RelOptCluster preparingCluster(CalcitePrepare.Context context) {
      CalciteCatalogReader reader =
          new CalciteCatalogReader(
              context.getRootSchema(),
              context.getDefaultSchemaPath(),
              context.getTypeFactory(),
              context.config());
      return ((CalciteToolsHelper.OpenSearchCalcitePreparingStmt)
              getPreparingStmt(context, Object[].class, reader, planner(context)))
          .cluster;
    }
  }

  private static CalcitePrepare.Context prepareContext(Connection connection) throws Exception {
    return connection.createStatement().unwrap(CalciteServerStatement.class).createPrepareContext();
  }

  @Test
  void thePreparingClusterAndPlannerCarryTheCancellation() throws Exception {
    FrameworkConfig config =
        Frameworks.newConfigBuilder().context(Contexts.of(cancellation)).build();
    try (Connection connection =
        CalciteToolsHelper.connect(config, OpenSearchTypeFactory.TYPE_FACTORY)) {
      Probe prepare = new Probe(cancellation);
      CalcitePrepare.Context context = prepareContext(connection);
      assertSame(cancellation, PlanningCheckpoints.cancellationOf(prepare.planner(context)));
      RexBuilder rexBuilder = prepare.preparingCluster(context).getRexBuilder();
      assertInstanceOf(CheckedRexBuilder.class, rexBuilder);
      assertSame(cancellation, CheckedRexBuilder.cancellationOf(rexBuilder));
    }
  }

  @Test
  void withoutCancellationThePreparingClusterIsCalcites() throws Exception {
    FrameworkConfig config = Frameworks.newConfigBuilder().build();
    try (Connection connection =
        CalciteToolsHelper.connect(config, OpenSearchTypeFactory.TYPE_FACTORY)) {
      Probe prepare = new Probe(QueryCancellation.NONE);
      CalcitePrepare.Context context = prepareContext(connection);
      assertSame(
          QueryCancellation.NONE, PlanningCheckpoints.cancellationOf(prepare.planner(context)));
      assertSame(RexBuilder.class, prepare.preparingCluster(context).getRexBuilder().getClass());
    }
  }
}
