/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

/*
 * This file contains code from the Apache Calcite project (original license below).
 * It contains modifications, which are licensed as above:
 */

/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.opensearch.sql.calcite.utils;

import static java.util.Objects.requireNonNull;

import com.google.common.collect.ImmutableList;
import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.avatica.AvaticaConnection;
import org.apache.calcite.avatica.AvaticaFactory;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.UnregisteredDriver;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.interpreter.BindableConvention;
import org.apache.calcite.interpreter.Bindables;
import org.apache.calcite.jdbc.CalciteFactory;
import org.apache.calcite.jdbc.CalciteJdbc41Factory;
import org.apache.calcite.jdbc.CalcitePrepare;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.Driver;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.DelegatingEnumerator;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.Convention;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCostFactory;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptTable.ViewExpander;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.prepare.CalcitePrepareImpl;
import org.apache.calcite.prepare.Prepare.CatalogReader;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.RelShuttle;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.FilterMergeRule;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.runtime.Typed;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.server.CalciteServerStatement;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql2rel.RelFieldTrimmer;
import org.apache.calcite.sql2rel.SqlRexConvertletTable;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.tools.RelRunner;
import org.apache.calcite.util.Holder;
import org.apache.calcite.util.Util;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.calcite.plan.RuleCallLimit;
import org.opensearch.sql.calcite.plan.Scannable;
import org.opensearch.sql.calcite.plan.metadata.EmptyValuesFactory;
import org.opensearch.sql.calcite.plan.metadata.EmptyValuesRules;
import org.opensearch.sql.calcite.plan.metadata.OpenSearchRelMetadataProvider;
import org.opensearch.sql.calcite.plan.rule.OpenSearchRules;
import org.opensearch.sql.calcite.plan.rule.PPLSimplifyDedupRule;
import org.opensearch.sql.calcite.plan.running.ResidualPlan;
import org.opensearch.sql.calcite.plan.running.ResidualPlanner;
import org.opensearch.sql.calcite.plan.running.RunningRowsSource;
import org.opensearch.sql.calcite.profile.PlanProfileBuilder;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.expression.function.PPLBuiltinOperators;
import org.opensearch.sql.monitor.profile.MetricName;
import org.opensearch.sql.monitor.profile.ProfileContext;
import org.opensearch.sql.monitor.profile.ProfileScope;
import org.opensearch.sql.monitor.profile.QueryProfiling;

/**
 * Calcite Tools Helper. This class is used to create customized: 1. Connection 2. JavaTypeFactory
 * 3. RelBuilder 4. RelRunner 5. CalcitePreparingStmt. TODO delete it in future if possible.
 */
public class CalciteToolsHelper {

  private static final Logger LOG = LogManager.getLogger(CalciteToolsHelper.class);

  /** Create a RelBuilder with testing */
  public static RelBuilder create(FrameworkConfig config) {
    return RelBuilder.create(config);
  }

  /** Create a RelBuilder with typeFactory */
  public static OpenSearchRelBuilder create(
      FrameworkConfig config, JavaTypeFactory typeFactory, Connection connection) {
    return withPrepare(
        config,
        typeFactory,
        connection,
        (cluster, relOptSchema, rootSchema, statement) ->
            new OpenSearchRelBuilder(config.getContext(), cluster, relOptSchema));
  }

  public static Connection connect(FrameworkConfig config, JavaTypeFactory typeFactory) {
    final Properties info = new Properties();
    if (config.getTypeSystem() != RelDataTypeSystem.DEFAULT) {
      info.setProperty(
          CalciteConnectionProperty.TYPE_SYSTEM.camelName(),
          config.getTypeSystem().getClass().getName());
    }
    try {
      return new OpenSearchDriver().connect("jdbc:calcite:", info, null, typeFactory);
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }
  }

  public static RelBuilderFactory proto(final Context context) {
    return (cluster, schema) -> new OpenSearchRelBuilder(context, cluster, schema);
  }

  /**
   * This method copied from {@link Frameworks#withPrepare(FrameworkConfig,
   * Frameworks.BasePrepareAction)}. The purpose is the method {@link
   * CalciteFactory#newConnection(UnregisteredDriver, AvaticaFactory, String, Properties)} create
   * connection with null instance of JavaTypeFactory. So we add a parameter JavaTypeFactory.
   */
  private static <R> R withPrepare(
      FrameworkConfig config,
      JavaTypeFactory typeFactory,
      Connection connection,
      Frameworks.BasePrepareAction<R> action) {
    try {
      final Properties info = new Properties();
      if (config.getTypeSystem() != RelDataTypeSystem.DEFAULT) {
        info.setProperty(
            CalciteConnectionProperty.TYPE_SYSTEM.camelName(),
            config.getTypeSystem().getClass().getName());
      }
      final CalciteServerStatement statement =
          connection.createStatement().unwrap(CalciteServerStatement.class);
      return new OpenSearchPrepareImpl().perform(statement, config, typeFactory, action);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public static class OpenSearchDriver extends Driver {

    public Connection connect(
        String url, Properties info, CalciteSchema rootSchema, JavaTypeFactory typeFactory)
        throws SQLException {
      // Add current timestamp in nanos as hook
      Instant now = Instant.now();
      long nanosSinceEpoch = now.getEpochSecond() * 1_000_000_000L + now.getNano();
      Hook.CURRENT_TIME.addThread((Consumer<Holder<Long>>) h -> h.set(nanosSinceEpoch));
      CalciteJdbc41Factory factory = new CalciteJdbc41Factory();
      AvaticaConnection connection =
          factory.newConnection((Driver) this, factory, url, info, rootSchema, typeFactory);
      this.handler.onConnectionInit(connection);
      return connection;
    }

    @Override
    public CalcitePrepare createPrepare() {
      if (prepareFactory != null) {
        return prepareFactory.get();
      }
      return new OpenSearchPrepareImpl();
    }
  }

  /** do nothing, just extend for a public construct for new */
  public static class OpenSearchRelBuilder extends RelBuilder {
    public OpenSearchRelBuilder(Context context, RelOptCluster cluster, RelOptSchema relOptSchema) {
      super(withEmptyValuesFactory(context), cluster, relOptSchema);
    }

    /**
     * Put {@link EmptyValuesFactory} ahead of the given context, so {@code empty()} (e.g. for an
     * always-false filter) does not derive O(n^2) collations on a wide row type.
     */
    private static Context withEmptyValuesFactory(@Nullable Context context) {
      Context factory = Contexts.of(EmptyValuesFactory.INSTANCE);
      return context == null ? factory : Contexts.chain(factory, context);
    }

    /**
     * Calcite's {@code project_} turns an identity project that only renames (possibly after
     * merging into the project below) into a "virtual" rename: the frame's field names change, but
     * no RelNode is created, so the plan's row type (the response schema, and what planner rules
     * rebuild from) keeps the old names. A later rename back to the old names is then seen as a
     * no-op, and the frame and the RelNode disagree (#5985, #6017, #6018, #6019). Materialize such
     * a rename as a real project.
     */
    @Override
    public RelBuilder project(
        Iterable<? extends RexNode> nodes,
        Iterable<? extends @Nullable String> fieldNames,
        boolean force,
        Iterable<CorrelationId> variablesSet) {
      List<RexNode> exprs = ImmutableList.copyOf(nodes);
      List<@Nullable String> given = new ArrayList<>();
      fieldNames.forEach(given::add);
      RelNode before = peek();
      super.project(exprs, given, force, variablesSet);
      RelNode after = peek();
      boolean noNewRel = after == before || (before instanceof Project p && after == p.getInput());
      if (force || !noNewRel || after.getRowType().getFieldCount() != exprs.size()) {
        return this;
      }
      // The names Calcite gave the virtual frame: explicit, else AS alias, else the input's name.
      List<String> beforeNames = before.getRowType().getFieldNames();
      List<String> afterNames = after.getRowType().getFieldNames();
      List<String> expected = new ArrayList<>(exprs.size());
      for (int i = 0; i < exprs.size(); i++) {
        RexNode e = exprs.get(i);
        String name = i < given.size() ? given.get(i) : null;
        if (name == null && e.getKind() == SqlKind.AS) {
          name = ((RexLiteral) ((RexCall) e).getOperands().get(1)).getValueAs(String.class);
        } else if (name == null && e instanceof RexInputRef ref) {
          name = beforeNames.get(ref.getIndex());
        }
        expected.add(name != null ? name : afterNames.get(i));
      }
      if (!expected.equals(afterNames) && new HashSet<>(expected).size() == expected.size()) {
        // Names come from the virtual frame; force keeps Calcite from eliding the project again.
        super.project(fields(), ImmutableList.of(), true, variablesSet);
      }
      return this;
    }

    @Override
    public AggCall avg(boolean distinct, String alias, RexNode operand) {
      return aggregateCall(
          SqlParserPos.ZERO,
          PPLBuiltinOperators.AVG_NULLABLE,
          distinct,
          false,
          false,
          null,
          null,
          ImmutableList.of(),
          alias,
          ImmutableList.of(),
          ImmutableList.of(operand));
    }
  }

  public static class OpenSearchPrepareImpl extends CalcitePrepareImpl {
    /**
     * Similar to {@link CalcitePrepareImpl#perform(CalciteServerStatement, FrameworkConfig,
     * Frameworks.BasePrepareAction)}, but with a custom typeFactory.
     */
    public <R> R perform(
        CalciteServerStatement statement,
        FrameworkConfig config,
        JavaTypeFactory typeFactory,
        Frameworks.BasePrepareAction<R> action) {
      final CalcitePrepare.Context prepareContext = statement.createPrepareContext();
      SchemaPlus defaultSchema = config.getDefaultSchema();
      final CalciteSchema schema =
          defaultSchema != null
              ? CalciteSchema.from(defaultSchema)
              : prepareContext.getRootSchema();
      CalciteCatalogReader catalogReader =
          new CalciteCatalogReader(
              schema.root(), schema.path(null), typeFactory, prepareContext.config());
      final RexBuilder rexBuilder = new RexBuilder(typeFactory);
      final RelOptPlanner planner =
          createPlanner(
              prepareContext, Contexts.of(prepareContext.config()), config.getCostFactory());
      registerCustomizedRules(planner);
      final RelOptCluster cluster = createCluster(planner, rexBuilder);
      return action.apply(cluster, catalogReader, prepareContext.getRootSchema().plus(), statement);
    }

    /**
     * Replace Calcite's empty-pruning and values conversion rules with ones that do not derive
     * O(n^2) collations for empty values. Covers both the analysis planner and the planner that
     * {@code RelRunner.prepareStatement} creates.
     */
    @Override
    protected RelOptPlanner createPlanner(
        CalcitePrepare.Context prepareContext,
        org.apache.calcite.plan.@Nullable Context externalContext,
        @Nullable RelOptCostFactory costFactory) {
      // The cancel flag must be in the context when the planner is constructed; it is read once.
      org.apache.calcite.plan.Context context =
          RuleCallLimit.withCancelFlag(
              externalContext != null ? externalContext : Contexts.of(prepareContext.config()));
      RelOptPlanner planner = super.createPlanner(prepareContext, context, costFactory);
      RuleCallLimit.attach(planner);
      EmptyValuesRules.register(planner);
      // Expand distinct aggregates with joins, not GROUPING SETS. The GROUPING() call that the
      // grouping-sets form adds breaks other rules (PPLAggGroupMergeRule drops the sets;
      // AggregateReduceFunctionsRule re-types the call) or leaves no enumerable implementation
      // (opensearch-project/sql#6016, #6023). The rule has to stay registered for
      // the whole planning: removing it when a scan registers leaves aggregates that were already
      // reduced with no implementation.
      planner.removeRule(CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES);
      planner.addRule(
          CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES
              .config
              .withUsingGroupingSets(false)
              .toRule());
      return planner;
    }

    /** Use {@link OpenSearchRelMetadataProvider} so OpenSearch metadata overrides apply. */
    @Override
    protected RelOptCluster createCluster(RelOptPlanner planner, RexBuilder rexBuilder) {
      RelOptCluster cluster = super.createCluster(planner, rexBuilder);
      cluster.setMetadataProvider(OpenSearchRelMetadataProvider.INSTANCE);
      return cluster;
    }

    private void registerCustomizedRules(RelOptPlanner planner) {
      OpenSearchRules.OPEN_SEARCH_OPT_RULES.forEach(planner::addRule);
    }

    /**
     * Customize CalcitePreparingStmt. Override {@link CalcitePrepareImpl#getPreparingStmt} and
     * return {@link OpenSearchCalcitePreparingStmt}
     */
    @Override
    protected CalcitePrepareImpl.CalcitePreparingStmt getPreparingStmt(
        CalcitePrepare.Context context,
        Type elementType,
        CalciteCatalogReader catalogReader,
        RelOptPlanner planner) {
      final JavaTypeFactory typeFactory = context.getTypeFactory();
      final EnumerableRel.Prefer prefer;
      if (elementType == Object[].class) {
        prefer = EnumerableRel.Prefer.ARRAY;
      } else {
        prefer = EnumerableRel.Prefer.CUSTOM;
      }
      final Convention resultConvention =
          enableBindable ? BindableConvention.INSTANCE : EnumerableConvention.INSTANCE;
      return new OpenSearchCalcitePreparingStmt(
          this,
          context,
          catalogReader,
          typeFactory,
          context.getRootSchema(),
          prefer,
          createCluster(planner, new RexBuilder(typeFactory)),
          resultConvention,
          createConvertletTable());
    }
  }

  /**
   * Similar to {@link CalcitePrepareImpl.CalcitePreparingStmt}. Customize the logic to convert an
   * EnumerableTableScan to BindableTableScan.
   */
  public static class OpenSearchCalcitePreparingStmt
      extends CalcitePrepareImpl.CalcitePreparingStmt {

    protected final RelOptCluster cluster;

    public OpenSearchCalcitePreparingStmt(
        CalcitePrepareImpl prepare,
        CalcitePrepare.Context context,
        CatalogReader catalogReader,
        RelDataTypeFactory typeFactory,
        CalciteSchema schema,
        EnumerableRel.Prefer prefer,
        RelOptCluster cluster,
        Convention resultConvention,
        SqlRexConvertletTable convertletTable) {
      super(
          prepare,
          context,
          catalogReader,
          typeFactory,
          schema,
          prefer,
          cluster,
          resultConvention,
          convertletTable);
      this.cluster = cluster;
    }

    @Override
    protected PreparedResult implement(RelRoot root) {
      ProfileContext profileContext = QueryProfiling.current();
      if (profileContext.isEnabled()) {
        PlanProfileBuilder.ProfilePlan plan = PlanProfileBuilder.profile(root.rel);
        profileContext.setPlanRoot(plan.planRoot());
        root = root.withRel(plan.rel());
      }
      if (root.rel instanceof Scannable scannable) {
        Hook.PLAN_BEFORE_IMPLEMENTATION.run(root);
        RelDataType resultType = root.rel.getRowType();
        return prepared(
            root,
            cursorFactory -> dataContext -> scannable.scanAsRoot(),
            resultType.getFieldList().size() == 1 ? Object.class : Object[].class,
            () -> {
              throw new UnsupportedOperationException();
            });
      }
      Optional<RunningRowsSource> leaf = ResidualPlanner.runningLeaf(root.rel);
      if (leaf.isEmpty()) {
        return super.implement(root);
      }
      // Compiled before the primary plan, so that the primary plan fires the implementation hooks
      // last and explain reports its plan and code, not the residual's.
      ResidualPlan residual = null;
      try {
        RelRoot base = root;
        residual =
            ResidualPlanner.plan(
                root.rel,
                leaf.get(),
                root.validatedRowType,
                rel -> super.implement(base.withRel(rel)).getBindable(Meta.CursorFactory.ARRAY));
      } catch (RuntimeException | AssertionError | LinkageError | StackOverflowError e) {
        // The query still runs; it only has no current result while running.
        LOG.debug("Failed to compile the steps above a running leaf", e);
      }
      PreparedResult primary = super.implement(root);
      if (residual == null) {
        return primary;
      }
      leaf.get().reportRunningRowsThrough(residual);
      return withResidual(root, primary, residual);
    }

    /** The primary result, binding the residual plan to the query's data context on execution. */
    private PreparedResult withResidual(
        RelRoot root, PreparedResult primary, ResidualPlan residual) {
      return prepared(
          root,
          cursorFactory -> withResidual(primary.getBindable(cursorFactory), residual),
          ((Typed) primary).getElementType(),
          primary::getCode);
    }

    /**
     * Binds the residual plan with the query, and closes it when the query's rows close, or when
     * the query fails to start.
     */
    private static Bindable<Object> withResidual(Bindable<Object> bindable, ResidualPlan residual) {
      return dataContext -> {
        residual.bind(dataContext);
        Enumerable<Object> rows;
        try {
          rows = bindable.bind(dataContext);
        } catch (RuntimeException | Error e) {
          residual.close();
          throw e;
        }
        return new AbstractEnumerable<>() {
          @Override
          public Enumerator<Object> enumerator() {
            try {
              return new ClosingEnumerator<>(rows.enumerator(), residual::close);
            } catch (RuntimeException | Error e) {
              residual.close();
              throw e;
            }
          }
        };
      };
    }

    /**
     * A prepared result that runs the bindable for a cursor factory, as {@link #implement} does.
     */
    private PreparedResult prepared(
        RelRoot root,
        Function<Meta.CursorFactory, Bindable> bindable,
        Type elementType,
        Supplier<String> code) {
      return new PreparedResultImpl(
          root.rel.getRowType(),
          requireNonNull(parameterRowType, "parameterRowType"),
          requireNonNull(fieldOrigins, "fieldOrigins"),
          collations(root),
          root.rel,
          mapTableModOp(root.kind.belongsTo(SqlKind.DML), root.kind),
          root.kind.belongsTo(SqlKind.DML)) {
        @Override
        public String getCode() {
          return code.get();
        }

        @Override
        public Bindable getBindable(Meta.CursorFactory cursorFactory) {
          return bindable.apply(cursorFactory);
        }

        @Override
        public Type getElementType() {
          return elementType;
        }
      };
    }

    private static List<RelCollation> collations(RelRoot root) {
      return root.collation.getFieldCollations().isEmpty()
          ? ImmutableList.of()
          : ImmutableList.of(root.collation);
    }

    @Override
    protected SqlToRelConverter getSqlToRelConverter(
        SqlValidator validator, CatalogReader catalogReader, SqlToRelConverter.Config config) {
      return new OpenSearchSqlToRelConverter(
          this, validator, catalogReader, this.cluster, convertletTable, config);
    }

    @Override
    protected RelRoot trimUnusedFields(RelRoot root) {
      final SqlToRelConverter.Config config =
          SqlToRelConverter.config()
              // Trimming an empty Values must not derive O(n^2) collations either.
              .withRelBuilderFactory(proto(Contexts.empty()))
              .withTrimUnusedFields(shouldTrim(root.rel))
              .withExpand(THREAD_EXPAND.get())
              .withInSubQueryThreshold(requireNonNull(THREAD_INSUBQUERY_THRESHOLD.get()));
      // PPL analyzes into a pre-built RelNode before prepareStatement(rel). Reuse the incoming
      // RelNode's cluster here so prepare-time trimming does not create replacement nodes under a
      // different planner than the rest of the tree.
      final SqlToRelConverter converter =
          new OpenSearchSqlToRelConverter(
              this,
              getSqlValidator(),
              catalogReader,
              root.rel.getCluster(),
              convertletTable,
              config);
      final boolean ordered = !root.collation.getFieldCollations().isEmpty();
      final boolean dml = SqlKind.DML.contains(root.kind);
      return root.withRel(converter.trimUnusedFields(dml || ordered, root.rel));
    }

    private static boolean shouldTrim(RelNode rootRel) {
      // For now, don't trim if there are more than 3 joins. The projects
      // near the leaves created by trim migrate past joins and seem to
      // prevent join-reordering.
      return THREAD_TRIM.get() || RelOptUtil.countJoins(rootRel) < 2;
    }
  }

  /** Delegates to an enumerator and runs an action when it closes. */
  private static final class ClosingEnumerator<T> extends DelegatingEnumerator<T> {
    private final Runnable onClose;

    private ClosingEnumerator(Enumerator<T> delegate, Runnable onClose) {
      super(delegate);
      this.onClose = onClose;
    }

    @Override
    public void close() {
      try {
        delegate.close();
      } finally {
        onClose.run();
      }
    }
  }

  public static class OpenSearchSqlToRelConverter extends SqlToRelConverter {
    protected final RelBuilder relBuilder;

    public OpenSearchSqlToRelConverter(
        ViewExpander viewExpander,
        @Nullable SqlValidator validator,
        CatalogReader catalogReader,
        RelOptCluster cluster,
        SqlRexConvertletTable convertletTable,
        Config config) {
      this(
          viewExpander,
          validator,
          catalogReader,
          cluster,
          convertletTable,
          preserveHintStrategies(cluster, config),
          true);
    }

    private OpenSearchSqlToRelConverter(
        ViewExpander viewExpander,
        @Nullable SqlValidator validator,
        CatalogReader catalogReader,
        RelOptCluster cluster,
        SqlRexConvertletTable convertletTable,
        Config effectiveConfig,
        boolean ignored) {
      super(viewExpander, validator, catalogReader, cluster, convertletTable, effectiveConfig);
      this.relBuilder =
          effectiveConfig
              .getRelBuilderFactory()
              .create(
                  cluster,
                  validator != null
                      ? validator.getCatalogReader().unwrap(RelOptSchema.class)
                      : null)
              .transform(effectiveConfig.getRelBuilderConfigTransform());
    }

    @Override
    protected RelFieldTrimmer newFieldTrimmer() {
      return new OpenSearchRelFieldTrimmer(validator, this.relBuilder);
    }

    // SqlToRelConverter always installs the hint strategy table from its config onto the cluster.
    // When prepare-time trimming reuses an incoming RelNode cluster, preserve any PPL-specific
    // aggregate hint strategies that were already registered during analysis.
    private static Config preserveHintStrategies(RelOptCluster cluster, Config config) {
      if (config.getHintStrategyTable() == HintStrategyTable.EMPTY
          && cluster.getHintStrategies() != HintStrategyTable.EMPTY) {
        return config.withHintStrategyTable(cluster.getHintStrategies());
      }
      return config;
    }
  }

  public static class OpenSearchRelRunners {
    // Duplicated in the response layer, since neither module depends on the other.
    private static final String PLAN_PREPARATION_PREFIX = "Error while preparing plan [";

    private static boolean isNonPushdownEnumerableAggregate(String message) {
      return message.contains("Error while preparing plan")
          && message.contains("CalciteEnumerableNestedAggregate");
    }

    // Detect if error is due to window functions in unsupported context (bins on time fields)
    private static boolean isWindowBinOnTimeField(SQLException e) {
      String errorMsg = e.getMessage();
      return errorMsg != null
          && errorMsg.contains("Error while preparing plan")
          && errorMsg.contains("WIDTH_BUCKET");
    }

    // Traverse Calcite SQL exceptions in search of the root cause, since Calcite's outer error
    // messages aren't really usable for users
    private static String rootCauseMessage(Throwable e) {
      String rc = null;
      if (e.getCause() != null) {
        rc = rootCauseMessage(e.getCause());
      }
      for (int i = 0; rc == null && i < e.getSuppressed().length; i++) {
        rc = rootCauseMessage(e.getSuppressed()[i]);
      }
      return rc != null ? rc : e.getMessage();
    }

    /**
     * Rethrows a planning failure, reporting it as a rule call limit error when the query reached
     * the limit: under reject the limit itself failed the query, and under truncate the cheapest
     * plan found by then may be incomplete.
     */
    private static <E extends Exception> E ruleCallLimitError(E e, RuleCallLimit.Scope ruleCalls) {
      if (!ruleCalls.exceeded()) {
        return e;
      }
      Throwable cause = e;
      while (cause != null && !(cause instanceof RuleCallLimit.ExceededException)) {
        cause = cause.getCause();
      }
      RuleCallLimit.ExceededException exceeded =
          cause != null
              ? (RuleCallLimit.ExceededException) cause
              : new RuleCallLimit.ExceededException(ruleCalls.budget().limit());
      if (cause == null) {
        exceeded.initCause(e);
      }
      throw ErrorReport.wrap(exceeded)
          .location("while optimizing the query plan")
          .code(ErrorCode.RESOURCE_LIMIT_EXCEEDED)
          .details(
              exceeded.getMessage()
                  + " Raise "
                  + RuleCallLimit.LIMIT_SETTING
                  + " or simplify the query.")
          .build();
    }

    private static ErrorReport findErrorReport(Throwable e) {
      for (Throwable t = e.getCause(); t != null && t != t.getCause(); t = t.getCause()) {
        if (t instanceof ErrorReport report) {
          return report;
        }
      }
      return null;
    }

    private static void enrichErrorsForSpecialCases(ErrorReport.Builder report, SQLException e) {
      String message = e.getMessage();
      if (message != null && message.contains(PLAN_PREPARATION_PREFIX) && e.getCause() != null) {
        // Generic 'something went wrong' planning error, try to get the cause. rootCauseMessage
        // falls back to this exception's own message when every deeper message is null, and on this
        // branch that message is the plan. Overwrite it, do not skip, since the builder already
        // defaults details to that same message and skipping would publish the plan.
        String rootCause = rootCauseMessage(e);
        if (rootCause != null && !rootCause.contains(PLAN_PREPARATION_PREFIX)) {
          report.details(rootCause);
        } else {
          report.details(
              "The engine could not prepare this query plan for execution. The plan is in the"
                  + " OpenSearch node log.");
        }
      }
      if (isWindowBinOnTimeField(e)) {
        report
            .reason("The 'bins' parameter is not supported on a timestamp field in this context.")
            .details(
                "The 'bins' parameter on timestamp fields requires: (1) pushdown to be enabled"
                    + " (controlled by plugins.calcite.pushdown.enabled, enabled by default), and"
                    + " (2) the timestamp field to be used as an aggregation bucket (e.g., 'stats"
                    + " count() by @timestamp').")
            .code(ErrorCode.UNSUPPORTED_OPERATION)
            .context("is_window_bin_on_time_field", true)
            .suggestion("check pushdown is enabled and review the aggregation");
      }
    }

    /**
     * Runs a relational expression by existing connection. This class copied from {@link
     * org.apache.calcite.tools.RelRunners#run(RelNode)}
     */
    public static PreparedStatement run(CalcitePlanContext context, RelNode rel) {
      try (ProfileScope optimizePhase = ProfileScope.open(MetricName.OPTIMIZE)) {
        final RelShuttle shuttle =
            new RelHomogeneousShuttle() {
              @Override
              public RelNode visit(TableScan scan) {
                final RelOptTable table = scan.getTable();
                if (scan instanceof LogicalTableScan
                    && Bindables.BindableTableScan.canHandle(table)) {
                  // Always replace the LogicalTableScan with BindableTableScan
                  // because it's implementation does not require a "schema" as context.
                  return Bindables.BindableTableScan.create(scan.getCluster(), table);
                }
                return super.visit(scan);
              }
            };
        rel = rel.accept(shuttle);

        final RuleCallLimit.Scope ruleCalls = context.ruleCallScope;
        try (Connection connection = context.connection;
            RuleCallLimit.Installation ignored = RuleCallLimit.install(ruleCalls)) {
          final RelRunner runner = connection.unwrap(RelRunner.class);
          try {
            return runner.prepareStatement(rel);
          } catch (SQLException e) {
            throw ruleCallLimitError(e, ruleCalls);
          } catch (RuntimeException e) {
            throw ruleCallLimitError(e, ruleCalls);
          }
        } catch (SQLException e) {
          // A rule that rejected the query reported it itself; keep its reason and status.
          ErrorReport rejected = findErrorReport(e);
          if (rejected != null) {
            throw ErrorReport.wrap(rejected).location("while optimizing the query plan").build();
          }
          // Detect if error is due to window functions in unsupported context (bins on time fields)
          ErrorReport.Builder report =
              ErrorReport.wrap(e)
                  .location("while compiling the optimized query plan for physical execution")
                  .code(ErrorCode.PLANNING_ERROR);
          enrichErrorsForSpecialCases(report, e);
          throw report.build();
        }
      }
    }
  }

  /** Try to optimize the plan by using HepPlanner */
  private static final List<RelOptRule> hepRuleList =
      List.of(
          // Build with OpenSearchRelBuilder so a merged always-false filter goes through
          // EmptyValuesFactory instead of deriving O(n^2) collations.
          FilterMergeRule.Config.DEFAULT
              .withRelBuilderFactory(proto(Contexts.empty()))
              .as(FilterMergeRule.Config.class)
              .toRule(),
          PPLSimplifyDedupRule.DEDUP_SIMPLIFY_RULE,
          PPLSimplifyDedupRule.DEDUP_SIMPLIFY_UNDER_AGGREGATE_RULE);

  private static final HepProgram HEP_PROGRAM =
      new HepProgramBuilder().addRuleCollection(hepRuleList).build();

  // PPLSimplifyDedupRule collapses the ROW_NUMBER window form of dedup into a LogicalDedup so
  // DedupPushdownRule can push it into a Lucene scan. The analytics engine has no such pushdown and
  // cannot plan a LogicalDedup, so its optimization runs the standard window form directly.
  private static final HepProgram ANALYTICS_HEP_PROGRAM =
      new HepProgramBuilder()
          .addRuleCollection(
              hepRuleList.stream().filter(rule -> !(rule instanceof PPLSimplifyDedupRule)).toList())
          .build();

  public static RelNode optimize(RelNode plan, CalcitePlanContext context) {
    Util.discard(context);
    HepPlanner planner = new HepPlanner(HEP_PROGRAM);
    planner.setRoot(plan);
    return planner.findBestExp();
  }

  public static RelNode optimizeForAnalytics(RelNode plan, CalcitePlanContext context) {
    Util.discard(context);
    HepPlanner planner = new HepPlanner(ANALYTICS_HEP_PROGRAM);
    planner.setRoot(plan);
    return planner.findBestExp();
  }
}
