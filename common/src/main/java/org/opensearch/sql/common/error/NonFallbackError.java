/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.common.error;

/**
 * Marks a failure that must reach the client as is: retrying the query on the legacy (V2) engine
 * would repeat the work that just ran out of budget, or run a query the client already gave up on.
 * Test a failure with {@code NonFallbackErrors.isNonFallback}, which also looks through wrappers.
 */
public interface NonFallbackError {}
