/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.script.core;

import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.opensearch.sql.expression.DSL.literal;
import static org.opensearch.sql.expression.parse.RegexCommonUtils.RECURSION_ABORTED_MESSAGE;

import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.opensearch.index.fielddata.ScriptDocValues;
import org.opensearch.sql.data.model.ExprValue;
import org.opensearch.sql.expression.Expression;
import org.opensearch.sql.expression.env.Environment;

class ExpressionScriptTest {

  private final Supplier<Map<String, ScriptDocValues<?>>> docProvider = () -> emptyMap();

  @Test
  void execute_converts_stack_overflow_to_illegal_argument_exception() {
    ExpressionScript script = new ExpressionScript(literal(1));
    BiFunction<Expression, Environment<Expression, ExprValue>, ExprValue> overflowing =
        (expr, env) -> {
          throw new StackOverflowError("deep recursion");
        };

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> script.execute(docProvider, overflowing));
    assertNull(thrown.getCause());
    assertEquals(RECURSION_ABORTED_MESSAGE, thrown.getMessage());
  }

  @Test
  void execute_returns_evaluator_result_when_no_error() {
    ExpressionScript script = new ExpressionScript(literal(42));
    BiFunction<Expression, Environment<Expression, ExprValue>, ExprValue> evaluator =
        Expression::valueOf;

    ExprValue result = script.execute(docProvider, evaluator);
    assertEquals(42, result.integerValue());
  }
}
