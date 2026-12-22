/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.storage.script.core;

import java.util.Map;
import lombok.EqualsAndHashCode;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.index.fielddata.ScriptDocValues;
import org.opensearch.search.lookup.SourceLookup;
import org.opensearch.sql.expression.parse.RegexCommonUtils;
import org.opensearch.sql.opensearch.storage.script.CalciteScriptEngine.ScriptDataContext;

/**
 * Calcite script executor that executes the generated code on each document and determine if the
 * document is supposed to be filtered out or not.
 */
@EqualsAndHashCode(callSuper = false)
public class CalciteScript {

  private static final Logger LOG = LogManager.getLogger(CalciteScript.class);

  /** Function to execute. */
  private final Function1<DataContext, Object[]> function;

  private final Map<String, Object> params;

  /** Expression constructor. */
  public CalciteScript(Function1<DataContext, Object[]> function, Map<String, Object> params) {
    this.function = function;
    this.params = params;
  }

  /**
   * Evaluate on the doc generate by the doc provider.
   *
   * @param docProvider doc look up
   * @param sourceLookup source look up
   * @return expr value
   */
  public Object[] execute(
      Map<String, ScriptDocValues<?>> docProvider,
      SourceLookup sourceLookup,
      Map<String, Integer> parametersToIndex) {
    try {
      return function.apply(
          new ScriptDataContext(docProvider, sourceLookup, params, parametersToIndex));
    } catch (StackOverflowError e) {
      // Convert the Error to a query error so a per-document regex/expression that recurses too
      // deeply does not reach the uncaught handler and halt the node.
      LOG.warn(
          "Aborted a query whose expression evaluation overflowed the stack (StackOverflowError).");
      throw new IllegalArgumentException(RegexCommonUtils.RECURSION_ABORTED_MESSAGE);
    }
  }
}
