/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.expression.parse;

import com.google.common.collect.ImmutableList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Logger;
import org.opensearch.sql.common.error.ErrorCode;
import org.opensearch.sql.common.error.ErrorReport;

/**
 * Common utilities for regex operations. Provides pattern caching and consistent matching behavior.
 *
 * <p>Matches against user-supplied text go through {@link #boundedMatcher} to cap backtracking
 * work; see {@link LimitedCharSequence}.
 */
public class RegexCommonUtils {

  private static final Pattern NAMED_GROUP_PATTERN =
      Pattern.compile("\\(\\?<([a-zA-Z][a-zA-Z0-9]*)>");

  // Pattern to extract ANY named group (valid or invalid) for validation
  private static final Pattern ANY_NAMED_GROUP_PATTERN = Pattern.compile("\\(\\?<([^>]+)>");

  /**
   * Default absolute cap on the number of characters the regex engine may read in a single match
   * before it is aborted. Mirrors the default of PCRE2's {@code match_limit} as adopted by Splunk
   * {@code rex} (100000): high enough never to trip legitimate matches, low enough that a
   * catastrophic match aborts in well under a millisecond. Overridable via the {@code
   * plugins.ppl.regex.match.limit} setting through {@link #setMatchLimit(long)}.
   */
  public static final long DEFAULT_MATCH_LIMIT = 100_000L;

  /**
   * Query-error message used when a query overflows the stack while it is planned or evaluated, for
   * example a per-document regex that recurses on a long input. Shared by the Calcite and v2 script
   * boundaries and the coordinator error handlers so the wording cannot drift between them. The
   * {@link StackOverflowError} is logged, not chained as the cause: error reporting and the
   * concurrent search phase surface a chained cause in place of this message.
   */
  public static final String RECURSION_ABORTED_MESSAGE =
      "Query recursed too deeply and was aborted; simplify the regular expression or reduce the"
          + " nesting or length of the input.";

  static final int LOGGED_STACK_FRAMES = 10;

  /**
   * Logs a query aborted by a {@link StackOverflowError} with the top stack frames, which show
   * where it overflowed, and returns the client error carrying {@link #RECURSION_ABORTED_MESSAGE}.
   */
  public static IllegalArgumentException recursionAborted(Logger log, StackOverflowError e) {
    log.warn(
        "Aborted a query that overflowed the stack (StackOverflowError); top frames:\n{}",
        Arrays.stream(e.getStackTrace())
            .limit(LOGGED_STACK_FRAMES)
            .map(frame -> "\tat " + frame)
            .collect(Collectors.joining("\n")));
    return new IllegalArgumentException(RECURSION_ABORTED_MESSAGE);
  }

  // Node-scoped value, pushed in by the OpenSearch settings layer on register and on dynamic
  // change. volatile so updates are visible to matching threads.
  private static volatile long matchLimit = DEFAULT_MATCH_LIMIT;

  /**
   * Set the absolute per-match character-read cap. Called by the OpenSearch settings layer when
   * {@code plugins.ppl.regex.match.limit} is registered or changed. Non-positive values are ignored
   * (the previous value is kept) so a misconfiguration cannot disable the guard.
   */
  public static void setMatchLimit(long limit) {
    if (limit > 0) {
      matchLimit = limit;
    }
  }

  /** Current absolute per-match character-read cap. */
  public static long getMatchLimit() {
    return matchLimit;
  }

  private static final int MAX_CACHE_SIZE = 1000;

  private static final Map<String, Pattern> patternCache =
      Collections.synchronizedMap(
          new LinkedHashMap<>(MAX_CACHE_SIZE + 1, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Pattern> eldest) {
              return size() > MAX_CACHE_SIZE;
            }
          });

  /**
   * Get compiled pattern from cache or compile and cache it.
   *
   * @param regex The regex pattern string
   * @return Compiled Pattern object
   * @throws PatternSyntaxException if the regex is invalid
   */
  public static Pattern getCompiledPattern(String regex) {
    Pattern pattern = patternCache.get(regex);
    if (pattern == null) {
      pattern = Pattern.compile(regex);
      patternCache.put(regex, pattern);
    }
    return pattern;
  }

  /**
   * Extract list of named group candidates from a regex pattern. Validates that all group names
   * conform to Java regex named group requirements: must start with a letter and contain only
   * letters and digits.
   *
   * @param pattern The regex pattern string
   * @return List of valid named group names found in the pattern
   * @throws IllegalArgumentException if any named groups contain invalid characters
   */
  public static List<String> getNamedGroupCandidates(String pattern) {
    ImmutableList.Builder<String> namedGroups = ImmutableList.builder();

    Matcher anyGroupMatcher = ANY_NAMED_GROUP_PATTERN.matcher(pattern);
    while (anyGroupMatcher.find()) {
      String groupName = anyGroupMatcher.group(1);

      if (!isValidJavaRegexGroupName(groupName)) {
        throw ErrorReport.wrap(
                new IllegalArgumentException(
                    String.format("Invalid capture group name '%s'.", groupName)))
            .code(ErrorCode.SYNTAX_ERROR)
            .location("while validating the capture groups for the pattern")
            .suggestion(
                "Java Regex capture groups must be alphanumeric and start with a letter. Update the"
                    + " capture group to be alphanumeric.")
            .build();
      }
    }

    Matcher validGroupMatcher = NAMED_GROUP_PATTERN.matcher(pattern);
    while (validGroupMatcher.find()) {
      namedGroups.add(validGroupMatcher.group(1));
    }

    return namedGroups.build();
  }

  /**
   * Validates if a group name conforms to Java regex named group requirements. Java regex group
   * names must: - Start with a letter (a-z, A-Z) - Contain only letters (a-z, A-Z) and digits (0-9)
   *
   * @param groupName The group name to validate
   * @return true if valid, false otherwise
   */
  private static boolean isValidJavaRegexGroupName(String groupName) {
    if (groupName == null || groupName.isEmpty()) {
      return false;
    }
    return groupName.matches("^[A-Za-z][A-Za-z0-9]*$");
  }

  /**
   * Create a {@link Matcher} whose backtracking work is bounded by wrapping the input in a {@link
   * LimitedCharSequence}. All user-controlled matching (parse and rex) should use this.
   *
   * @param pattern the compiled pattern
   * @param text the input text to match against
   * @return a Matcher over a length-bounded view of the text
   */
  public static Matcher boundedMatcher(Pattern pattern, String text) {
    return pattern.matcher(new LimitedCharSequence(text, pattern, matchLimit));
  }

  /**
   * Match using find() for partial match semantics with string pattern.
   *
   * @param text The text to match against
   * @param patternStr The pattern string
   * @return true if pattern is found anywhere in the text
   * @throws PatternSyntaxException if the regex is invalid
   * @throws IllegalArgumentException if the match exceeds the backtracking bound
   */
  public static boolean matchesPartial(String text, String patternStr) {
    if (text == null || patternStr == null) {
      return false;
    }
    Pattern pattern = getCompiledPattern(patternStr);
    return boundedMatcher(pattern, text).find();
  }

  /**
   * Extract a specific named group from text using the pattern. Used by parse command regex method.
   *
   * @param text The text to extract from
   * @param pattern The compiled pattern with named groups
   * @param groupName The name of the group to extract
   * @return The extracted value or null if not found
   * @throws IllegalArgumentException if the match exceeds the backtracking bound
   */
  public static String extractNamedGroup(String text, Pattern pattern, String groupName) {
    if (text == null || pattern == null || groupName == null) {
      return null;
    }

    Matcher matcher = boundedMatcher(pattern, text);

    if (matcher.matches()) {
      try {
        return matcher.group(groupName);
      } catch (IllegalArgumentException e) {
        return null;
      }
    }

    return null;
  }
}
