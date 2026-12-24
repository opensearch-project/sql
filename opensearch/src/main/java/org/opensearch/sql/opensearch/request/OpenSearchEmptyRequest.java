/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.opensearch.request;

import java.util.function.Consumer;
import java.util.function.Function;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.ToString;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.sql.opensearch.data.value.OpenSearchExprValueFactory;
import org.opensearch.sql.opensearch.response.OpenSearchResponse;

/** A read known to find nothing, so it searches nothing and holds no PIT. */
@EqualsAndHashCode
@ToString
@RequiredArgsConstructor
public class OpenSearchEmptyRequest implements OpenSearchRequest {

  @Getter @EqualsAndHashCode.Exclude @ToString.Exclude
  private final OpenSearchExprValueFactory exprValueFactory;

  @Override
  public OpenSearchResponse search(
      Function<SearchRequest, SearchResponse> searchAction,
      Function<SearchScrollRequest, SearchResponse> scrollAction) {
    return OpenSearchResponse.EMPTY;
  }

  @Override
  public void clean(Consumer<String> cleanAction) {}

  @Override
  public void forceClean(Consumer<String> cleanAction) {}

  @Override
  public boolean hasAnotherBatch() {
    return false;
  }

  /** Never called: a scan writes its request only while it has another batch. */
  @Override
  public void writeTo(StreamOutput out) {
    throw new UnsupportedOperationException("An empty read has no cursor to serialize");
  }
}
