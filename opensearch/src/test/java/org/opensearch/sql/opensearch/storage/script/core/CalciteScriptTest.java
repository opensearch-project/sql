/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.script.core;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.opensearch.sql.expression.parse.RegexCommonUtils.RECURSION_ABORTED_MESSAGE;
import static org.opensearch.sql.opensearch.storage.serde.ScriptParameterHelper.DIGESTS;
import static org.opensearch.sql.opensearch.storage.serde.ScriptParameterHelper.SOURCES;

import java.util.HashMap;
import java.util.Map;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.function.Function1;
import org.junit.jupiter.api.Test;
import org.opensearch.search.lookup.SourceLookup;

class CalciteScriptTest {

  private Map<String, Object> params() {
    Map<String, Object> params = new HashMap<>();
    params.put(DataContext.Variable.UTC_TIMESTAMP.camelName, 0L);
    params.put(SOURCES, emptyList());
    params.put(DIGESTS, emptyList());
    return params;
  }

  @Test
  void execute_converts_stack_overflow_to_illegal_argument_exception() {
    Function1<DataContext, Object[]> overflowing =
        ctx -> {
          throw new StackOverflowError("deep recursion");
        };
    CalciteScript script = new CalciteScript(overflowing, params());

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () -> script.execute(emptyMap(), mock(SourceLookup.class), emptyMap()));
    assertNull(thrown.getCause());
    assertEquals(RECURSION_ABORTED_MESSAGE, thrown.getMessage());
  }

  @Test
  void execute_returns_function_result_when_no_error() {
    Function1<DataContext, Object[]> ok = ctx -> new Object[] {42};
    CalciteScript script = new CalciteScript(ok, params());

    Object[] result = script.execute(emptyMap(), mock(SourceLookup.class), emptyMap());
    assertEquals(42, result[0]);
  }
}
