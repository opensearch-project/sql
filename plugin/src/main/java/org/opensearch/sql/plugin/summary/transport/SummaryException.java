/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.util.List;
import java.util.Map;
import lombok.Getter;
import org.opensearch.core.rest.RestStatus;

/**
 * An API error with one of the frozen {@code error.type} strings (summaries-kernel-v1 §2.2). {@code
 * details} lists every violation for {@code summary_invalid_query}.
 */
@Getter
public class SummaryException extends RuntimeException {
  public static final String INVALID_QUERY = "summary_invalid_query";
  public static final String INVALID_REQUEST = "summary_invalid_request";
  public static final String TARGET_CONFLICT = "summary_target_conflict";
  public static final String ALREADY_EXISTS = "summary_already_exists";
  public static final String NOT_FOUND = "summary_not_found";
  public static final String DISABLED = "summaries_disabled";
  public static final String IDENTITY_MISSING = "summary_identity_missing";
  public static final String CHANGED = "summary_changed";
  public static final String STATE_UNAVAILABLE = "summary_state_unavailable";

  private final RestStatus status;
  private final String type;
  private final List<Map<String, Object>> details;

  public SummaryException(RestStatus status, String type, String reason) {
    this(status, type, reason, List.of());
  }

  public SummaryException(
      RestStatus status, String type, String reason, List<Map<String, Object>> details) {
    super(reason);
    this.status = status;
    this.type = type;
    this.details = details;
  }

  public static SummaryException invalidRequest(String reason) {
    return new SummaryException(RestStatus.BAD_REQUEST, INVALID_REQUEST, reason);
  }

  public static SummaryException notFound(String id) {
    return new SummaryException(RestStatus.NOT_FOUND, NOT_FOUND, "summary [" + id + "] not found");
  }
}
