/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.script;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.enumerable.RexToLixTranslator;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.opensearch.sql.calcite.utils.CalciteClassLoaderHelper;

/**
 * Checks that {@link CalciteScriptEngine#translate} hoists function objects such as {@code
 * SqlFunctions.LikeFunction}, which own a compiled {@code Pattern} cache, out of the per-document
 * {@code apply()} method.
 */
class CalciteScriptEngineTranslateTest {

  private final JavaTypeFactory typeFactory = new JavaTypeFactoryImpl();
  private final RexBuilder rexBuilder = new RexBuilder(typeFactory);
  private final RexToLixTranslator.InputGetter getter =
      (blockBuilder, i, type) -> {
        throw new IllegalStateException("no input refs expected");
      };

  private RexNode varchar(String s) {
    return rexBuilder.makeLiteral(s);
  }

  private RexNode param() {
    RelDataType varcharType =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.VARCHAR), true);
    return rexBuilder.makeDynamicParam(varcharType, 0);
  }

  private String translate(RexNode node) {
    return CalciteScriptEngine.translate(
        rexBuilder, List.of(node), getter, new RelRecordType(List.of()));
  }

  /** Returns the text of the apply method, i.e. what runs once per document. */
  private static String applyBody(String code) {
    int idx = code.indexOf("apply(");
    assertTrue(idx >= 0, code);
    int end = code.indexOf("static final", idx);
    return end < 0 ? code.substring(idx) : code.substring(idx, end);
  }

  private static Function1<DataContext, Object[]> compile(String code) {
    return CalciteClassLoaderHelper.withCalciteClassLoader(
        () -> new org.apache.calcite.rex.RexExecutable(code, "test").getFunction(),
        CalciteScriptEngine.class);
  }

  @Test
  void like_function_object_is_hoisted_out_of_apply() {
    RexNode like = rexBuilder.makeCall(SqlLibraryOperators.ILIKE, param(), varchar("A%"));
    String code = translate(like);

    assertFalse(
        Pattern.compile("new\\s+[\\w.$]*Function\\(").matcher(applyBody(code)).find(),
        "apply() must not instantiate function objects per document:\n" + code);
    assertTrue(code.contains("static final"), code);
    assertTrue(code.contains("LikeFunction"), code);
  }

  @Test
  void plain_like_function_object_is_hoisted_out_of_apply() {
    RexNode like = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, param(), varchar("A%"));
    String code = translate(like);

    assertFalse(
        Pattern.compile("new\\s+[\\w.$]*Function\\(").matcher(applyBody(code)).find(),
        "apply() must not instantiate function objects per document:\n" + code);
    assertTrue(code.contains("static final"), code);
    assertTrue(code.contains("LikeFunction"), code);
  }

  @Test
  void plain_like_compiles_and_evaluates() {
    RexNode like = rexBuilder.makeCall(SqlStdOperatorTable.LIKE, param(), varchar("a%"));
    Function1<DataContext, Object[]> fn = compile(translate(like));
    assertEquals(Boolean.TRUE, fn.apply(contextOf("abc"))[0]);
    assertEquals(Boolean.FALSE, fn.apply(contextOf("Abc"))[0]);
    assertEquals(Boolean.TRUE, fn.apply(contextOf("abc"))[0]);
  }

  @Test
  void regexp_function_object_is_hoisted_out_of_apply() {
    RexNode contains =
        rexBuilder.makeCall(SqlLibraryOperators.REGEXP_CONTAINS, param(), varchar("a[0-9]+$"));
    RexNode replace =
        rexBuilder.makeCall(
            SqlLibraryOperators.REGEXP_REPLACE_3, param(), varchar("[0-9]+"), varchar("N"));
    for (RexNode node : List.of(contains, replace)) {
      String code = translate(node);
      Matcher m = Pattern.compile("new\\s+[\\w.$]*Function\\(").matcher(applyBody(code));
      assertFalse(m.find(), "apply() must not instantiate function objects:\n" + code);
      assertTrue(code.contains("static final"), code);
    }
  }

  @Test
  void hoisted_code_compiles_and_evaluates() {
    RexNode like = rexBuilder.makeCall(SqlLibraryOperators.ILIKE, param(), varchar("a%"));
    Function1<DataContext, Object[]> fn = compile(translate(like));
    assertEquals(Boolean.TRUE, fn.apply(contextOf("Abc"))[0]);
    assertEquals(Boolean.FALSE, fn.apply(contextOf("xbc"))[0]);
    assertEquals(Boolean.TRUE, fn.apply(contextOf("Abc"))[0]);
  }

  private static DataContext contextOf(String value) {
    return new DataContext() {
      @Override
      public org.apache.calcite.schema.SchemaPlus getRootSchema() {
        return null;
      }

      @Override
      public JavaTypeFactory getTypeFactory() {
        return null;
      }

      @Override
      public org.apache.calcite.linq4j.QueryProvider getQueryProvider() {
        return null;
      }

      @Override
      public Object get(String name) {
        return "?0".equals(name) ? value : null;
      }
    };
  }
}
