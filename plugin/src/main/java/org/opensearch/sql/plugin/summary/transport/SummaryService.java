/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.summary.transport;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.json.JSONArray;
import org.json.JSONObject;
import org.opensearch.OpenSearchException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.indices.IndexClosedException;
import org.opensearch.sql.common.error.ErrorReport;
import org.opensearch.sql.job.Principal;
import org.opensearch.sql.plugin.rest.SyncErrorReportRenderer;
import org.opensearch.sql.plugin.summary.SummaryJob;
import org.opensearch.sql.plugin.summary.SummaryRunner;
import org.opensearch.sql.plugin.summary.SummaryState;
import org.opensearch.sql.ppl.summary.SummaryDuration;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator;
import org.opensearch.sql.ppl.summary.SummaryQueryValidator.SummaryQuery;
import org.opensearch.sql.ppl.summary.WindowPlanner;
import org.opensearch.sql.ppl.summary.WindowQueryRewriter;

/**
 * The summaries API (summaries-kernel-v1 §2, §3, §5): create (and dry run), get, list, delete,
 * start, stop. Blocking; {@link TransportSummaryAction} runs it off the transport threads.
 *
 * <p>Create checks everything before it writes anything, in this order: the request, the query (§3,
 * every violation reported at once), the id, the output schema (by running the empty-window probe
 * as the caller, which is also the source-read check), the target. Then it writes the target (as
 * the caller), the job doc and the state doc (as the plugin).
 */
public class SummaryService {
  /** Summary ids: also the job and state doc ids. */
  private static final Pattern ID = Pattern.compile("[a-z0-9][a-z0-9_-]{0,127}");

  private static final Set<String> CREATE_FIELDS =
      Set.of("query", "target", "start_time", "delay", "description");
  private static final String DEFAULT_DELAY = "2m";
  private static final int MAX_DESCRIPTION = 1000;
  private static final int FIRST_WINDOWS = 3;
  private static final int MAX_SCAN = 10_000;

  /**
   * shortcut: "admin" is the security plugin's {@code all_access} role. Upgrade to a configurable
   * admin role list (or the security plugin's admin check) when a customer needs another one.
   */
  static final String ADMIN_ROLE = "all_access";

  /** The {@code details[].rule} for a query PPL rejects when it runs the schema probe. */
  static final String RULE_SEMANTIC = "semantic";

  /** The {@code status.state} GET shows while {@code plugins.ppl.summaries.enabled} is false. */
  static final String STATE_DISABLED = "disabled";

  /** The latest start_time: the docs promise years 1970 to 9999. */
  private static final Instant MAX_START = Instant.parse("9999-12-31T23:59:59Z");

  private static final org.apache.logging.log4j.Logger LOG =
      org.apache.logging.log4j.LogManager.getLogger(SummaryService.class);

  /** The {@code last_error.type} GET shows when the state doc is missing or from another create. */
  static final String STATE_MISSING = "state_missing";

  /** PPL JDBC output types to target field types (kernel §4.2 step 2). Anything else is a 400. */
  static final Map<String, String> TARGET_TYPES =
      Map.ofEntries(
          Map.entry("timestamp", "date"),
          Map.entry("bigint", "long"),
          Map.entry("int", "long"),
          Map.entry("integer", "long"),
          Map.entry("long", "long"),
          Map.entry("smallint", "long"),
          Map.entry("tinyint", "long"),
          Map.entry("double", "double"),
          Map.entry("float", "double"),
          Map.entry("string", "keyword"),
          Map.entry("boolean", "boolean"));

  private final SummaryBackend backend;
  private final BooleanSupplier enabled;
  private final BooleanSupplier calciteEnabled;
  private final Supplier<TimeValue> windowTimeout;
  private final java.util.function.IntSupplier maxBackfillWindows;
  private final Supplier<Instant> clock;

  public SummaryService(
      SummaryBackend backend,
      BooleanSupplier enabled,
      BooleanSupplier calciteEnabled,
      Supplier<TimeValue> windowTimeout,
      java.util.function.IntSupplier maxBackfillWindows,
      Supplier<Instant> clock) {
    this.backend = backend;
    this.enabled = enabled;
    this.calciteEnabled = calciteEnabled;
    this.windowTimeout = windowTimeout;
    this.maxBackfillWindows = maxBackfillWindows;
    this.clock = clock;
  }

  /** As above, with the default backfill limit. */
  public SummaryService(
      SummaryBackend backend,
      BooleanSupplier enabled,
      BooleanSupplier calciteEnabled,
      Supplier<TimeValue> windowTimeout,
      Supplier<Instant> clock) {
    this(backend, enabled, calciteEnabled, windowTimeout, () -> DEFAULT_MAX_BACKFILL, clock);
  }

  /** The default of {@code plugins.ppl.summaries.max_backfill_windows}. */
  static final int DEFAULT_MAX_BACKFILL = 1000;

  /** A create body that passed the field rules (§2.1). */
  public record CreateBody(
      String query, String target, Instant startTime, Duration delay, String description) {}

  /** Strict on input: an unknown field, a wrong type or a bad value is a 400. */
  public static CreateBody parseCreateBody(String json) {
    if (json == null || json.isBlank()) {
      throw SummaryException.invalidRequest("a request body is required");
    }
    if (json.charAt(json.length() - json.stripLeading().length()) != '{') {
      throw SummaryException.invalidRequest("the body must be a JSON object");
    }
    Map<String, Object> m;
    try {
      m = XContentHelper.convertToMap(new BytesArray(json), true, XContentType.JSON).v2();
    } catch (RuntimeException e) {
      throw SummaryException.invalidRequest("the body is not a JSON object: " + e.getMessage());
    }
    List<String> unknown =
        m.keySet().stream().filter(k -> !CREATE_FIELDS.contains(k)).sorted().toList();
    if (!unknown.isEmpty()) {
      throw SummaryException.invalidRequest(
          "unknown field(s) "
              + unknown
              + "; allowed: [delay, description, query, start_time, target]");
    }
    String query = requiredString(m, "query");
    String target = requiredString(m, "target");
    String start = requiredString(m, "start_time");
    Instant startTime;
    try {
      startTime = OffsetDateTime.parse(start).toInstant();
      if (startTime.toEpochMilli() < 0 || startTime.isAfter(MAX_START)) {
        throw new ArithmeticException("out of range"); // the job and state docs store epoch millis
      }
    } catch (ArithmeticException e) {
      throw SummaryException.invalidRequest(
          "start_time [" + start + "] is out of range; use a time between years 1970 and 9999");
    } catch (DateTimeParseException e) {
      throw SummaryException.invalidRequest(
          "start_time [" + start + "] is not an ISO-8601 time such as 2026-11-01T00:00:00Z");
    }
    String delayText = optionalString(m, "delay");
    Duration delay;
    try {
      delay = SummaryDuration.parseDelay(delayText == null ? DEFAULT_DELAY : delayText);
    } catch (IllegalArgumentException e) {
      throw SummaryException.invalidRequest(e.getMessage());
    }
    String description = optionalString(m, "description");
    if (description != null && description.length() > MAX_DESCRIPTION) {
      throw SummaryException.invalidRequest(
          "description must be at most " + MAX_DESCRIPTION + " characters");
    }
    return new CreateBody(query, target, startTime, delay, description);
  }

  private static String requiredString(Map<String, Object> m, String field) {
    String v = optionalString(m, field);
    if (v == null || v.isBlank()) {
      throw SummaryException.invalidRequest("[" + field + "] is required");
    }
    return v;
  }

  private static String optionalString(Map<String, Object> m, String field) {
    Object v = m.get(field);
    if (v == null) return null;
    if (!(v instanceof String s)) {
      throw SummaryException.invalidRequest("[" + field + "] must be a string");
    }
    return s;
  }

  static void checkId(String id) {
    if (id == null || !ID.matcher(id).matches()) {
      throw SummaryException.invalidRequest(
          "summary id ["
              + id
              + "] must be 1-128 characters of a-z, 0-9, _ and -, starting with a letter or digit");
    }
  }

  // ---- create ----------------------------------------------------------------------------

  public SummaryResponse create(SummaryRequest r) {
    requireEnabled();
    if (!calciteEnabled.getAsBoolean()) {
      // Every window ends in collect, which only the Calcite engine runs (review B7).
      throw SummaryException.invalidRequest(
          "PPL summaries need the Calcite engine; set [plugins.calcite.enabled] to true");
    }
    checkId(r.getId());
    CreateBody body = parseCreateBody(r.getBody());
    SummaryQuery q = validQuery(body);
    User caller = authenticatedCaller();
    if (backend.getJob(r.getId()).isPresent()) {
      throw new SummaryException(
          RestStatus.CONFLICT,
          SummaryException.ALREADY_EXISTS,
          "summary [" + r.getId() + "] already exists");
    }

    Map<String, Object> properties = targetProperties(q);
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("ppl_summary_id", r.getId());
    meta.put("query", body.query());
    Optional<SummaryBackend.TargetIndex> existing =
        closedAware(body.target(), () -> backend.getTarget(body.target()));
    boolean ours =
        existing.map(t -> r.getId().equals(t.meta().get("ppl_summary_id"))).orElse(false);
    existing.ifPresent(
        t ->
            closedAware(
                body.target(),
                () -> {
                  checkTarget(r.getId(), body.target(), body.query(), t, properties, ours);
                  return null;
                }));

    Duration window = q.window();
    Instant start = WindowPlanner.align(body.startTime(), window);
    // A re-create on its own target resumes at the newest window already in it, because that
    // window may be half written. Its rows are overwritten by id. An earlier start_time does not
    // backfill (delete the target for that), so the response says where the summary resumes.
    Instant checkpoint =
        ours
            ? closedAware(body.target(), () -> backend.maxTime(body.target(), q.spanName()))
                .map(t -> WindowPlanner.align(t, window))
                .filter(t -> t.isAfter(start))
                .orElse(null)
            : null;
    checkBackfill(window, start, checkpoint, body.delay());
    if (existing.isEmpty()) {
      // Creating the index would fail (or make a data stream): say so on the dry run too.
      backend
          .dataStreamTemplate(body.target())
          .ifPresent(
              t -> {
                throw targetConflict(
                    body.target(),
                    // No template name: it came from a read the caller may not be allowed.
                    "the target would be created as a data stream (an index template matches"
                        + " it); a summary target must be a concrete index name");
              });
    }
    if (r.isDryRun()) {
      return dryRun(
          r.getId(),
          body,
          q,
          checkpoint == null ? start : checkpoint,
          checkpoint,
          properties,
          existing.isPresent());
    }

    if (existing.isEmpty()) {
      createTarget(body.target(), properties, meta);
    } else {
      // Also on its own target: the put runs as the caller, so a re-create by someone who can't
      // change the target is a 403 here, not a summary that fails every window. It is idempotent.
      backend.putTargetMapping(body.target(), properties, meta);
    }
    Instant now = clock.get();
    SummaryJob job =
        SummaryJob.builder()
            .name(r.getId())
            .enabled(true)
            .enabledTime(now)
            .lastUpdateTime(now)
            .schedule(
                // The first tick that has a window to run: not before the first window ends.
                SummaryJob.intervalFor(
                    window.toSeconds(),
                    max(
                        firstTick(now, window, body.delay()),
                        start.plus(window).plus(body.delay()))))
            .lockDurationSeconds(windowTimeout.get().seconds() + 60)
            .query(body.query())
            .target(body.target())
            .timeField(q.timeField())
            .groupBy(groupBy(q))
            .windowSeconds(window.toSeconds())
            .delaySeconds(body.delay().toSeconds())
            .startTime(start)
            .createdAt(now)
            .createdBy(caller == null ? null : caller.getName())
            .description(body.description())
            .runAsUser(caller == null ? null : caller.getName())
            .runAsRoles(caller == null ? null : List.copyOf(caller.getRoles()))
            .runAsBackendRoles(caller == null ? null : List.copyOf(caller.getBackendRoles()))
            .runAsTenant(caller == null ? null : caller.getRequestedTenant())
            .build();
    if (!backend.createJob(job)) {
      throw new SummaryException(
          RestStatus.CONFLICT,
          SummaryException.ALREADY_EXISTS,
          "summary [" + r.getId() + "] already exists");
    }
    // The runner drops a tick whose job doc's created_at differs from this (delete + re-create).
    SummaryState state =
        SummaryState.builder().id(r.getId()).checkpoint(checkpoint).jobCreatedAt(now).build();
    try {
      if (!writeNewState(job, state)) {
        throw new IllegalStateException(
            "another writer created the state doc of [" + r.getId() + "]");
      }
    } catch (RuntimeException e) {
      // Without its state doc the summary never runs: take the job back so nothing stays
      // scheduled, and give the target its previous _meta back so no other id is locked out.
      try {
        backend.deleteJob(r.getId());
        backend.putTargetMapping(
            body.target(),
            Map.of(),
            existing.map(SummaryBackend.TargetIndex::meta).orElse(Map.of()));
      } catch (RuntimeException cleanup) {
        e.addSuppressed(cleanup);
      }
      LOG.warn("summary state write failed at create id=" + r.getId(), e);
      throw new SummaryException(
          RestStatus.SERVICE_UNAVAILABLE,
          SummaryException.STATE_UNAVAILABLE,
          "the summary's progress could not be saved, so it was not created; try again");
    }
    Map<String, Object> created = view(job, Optional.of(state));
    created.put("resumed_at", iso(checkpoint));
    return new SummaryResponse(RestStatus.CREATED, json(created));
  }

  /**
   * A run catches up at most {@code max_windows_per_run} windows and runs once per window, so a far
   * start_time (a typo, or 1970) would take years to reach the present. Refuse it loudly.
   */
  private void checkBackfill(Duration window, Instant start, Instant checkpoint, Duration delay) {
    long behind =
        WindowPlanner.plan(window, start, checkpoint, clock.get(), delay, 1).windowsBehind();
    int max = maxBackfillWindows.getAsInt();
    if (behind > max && checkpoint != null) {
      throw SummaryException.invalidRequest(
          "the summary would resume at the newest window in its target, "
              + checkpoint
              + ", which is "
              + behind
              + " windows behind; at most ["
              + max
              + "] are allowed (plugins.ppl.summaries.max_backfill_windows). Delete the target"
              + " to start over from a later start_time");
    }
    if (behind > max) {
      throw SummaryException.invalidRequest(
          "start_time is "
              + behind
              + " windows behind; a summary may start at most ["
              + max
              + "] windows back (plugins.ppl.summaries.max_backfill_windows). Each run catches"
              + " up at most plugins.ppl.summaries.max_windows_per_run windows, once per window;"
              + " choose a later start_time");
    }
  }

  /**
   * The first tick: the earliest window close plus delay at or after now. Every later tick is one
   * window apart, so each window runs {@code delay} after it closes.
   */
  private static Instant max(Instant a, Instant b) {
    return a.isAfter(b) ? a : b;
  }

  static Instant firstTick(Instant now, Duration window, Duration delay) {
    return WindowPlanner.align(now.minus(delay), window).plus(window).plus(delay);
  }

  /** Creates the target as the caller; an index the cluster refuses is a target conflict. */
  private void createTarget(
      String index, Map<String, Object> properties, Map<String, Object> meta) {
    try {
      backend.createTarget(index, properties, meta);
    } catch (RuntimeException e) {
      for (Throwable t : ExceptionUtils.getThrowableList(e)) {
        if (t instanceof org.opensearch.indices.InvalidIndexNameException) {
          throw targetConflict(index, t.getMessage());
        }
        if (t instanceof org.opensearch.ResourceAlreadyExistsException) {
          throw targetConflict(
              index, "another request created it at the same time; try again to see who owns it");
        }
        if (t instanceof IllegalArgumentException
            && String.valueOf(t.getMessage()).contains("creates data streams only")) {
          throw targetConflict(
              index,
              "the target would be created as a data stream (an index template matches it); a"
                  + " summary target must be a concrete index name");
        }
      }
      throw e;
    }
  }

  private void requireEnabled() {
    if (!enabled.getAsBoolean()) {
      throw new SummaryException(
          RestStatus.BAD_REQUEST,
          SummaryException.DISABLED,
          "PPL summaries are disabled by [plugins.ppl.summaries.enabled]");
    }
  }

  private static SummaryQuery validQuery(CreateBody body) {
    SummaryQueryValidator.Result result =
        SummaryQueryValidator.validate(body.query(), body.target());
    if (!result.valid()) {
      List<Map<String, Object>> details = new ArrayList<>();
      for (SummaryQueryValidator.Violation v : result.violations()) {
        details.add(detail(v.rule(), v.command(), v.reason(), v.hint()));
      }
      throw new SummaryException(
          RestStatus.BAD_REQUEST,
          SummaryException.INVALID_QUERY,
          details.size() + " summary rule(s) failed; see details",
          details);
    }
    return result.query();
  }

  private static Map<String, Object> detail(
      String rule, String command, String reason, String hint) {
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("rule", rule);
    d.put("command", command);
    d.put("reason", reason);
    d.put("hint", hint);
    return d;
  }

  /** Runs the empty-window probe as the caller and maps its output schema to target mappings. */
  private Map<String, Object> targetProperties(SummaryQuery q) {
    JSONArray schema = new JSONObject(probe(q)).getJSONArray("schema");
    Map<String, Object> properties = new LinkedHashMap<>();
    List<Map<String, Object>> problems = new ArrayList<>();
    for (int i = 0; i < schema.length(); i++) {
      String name = schema.getJSONObject(i).getString("name");
      String type = schema.getJSONObject(i).getString("type");
      if (name.equals(q.spanName()) && !"timestamp".equals(type)) {
        problems.add(
            detail(
                SummaryQueryValidator.RULE_WINDOW_STATS,
                "stats",
                "the span field [" + q.timeField() + "] is [" + type + "], not a date",
                "span on a date or date_nanos field"));
        continue;
      }
      String target = TARGET_TYPES.get(type);
      if (target == null) {
        problems.add(
            detail(
                "output_types",
                "stats",
                "output column [" + name + "] has type [" + type + "], which a summary can't store",
                "summaries store " + TARGET_TYPES.keySet().stream().sorted().toList()));
        continue;
      }
      properties.put(name, Map.of("type", target));
    }
    if (!problems.isEmpty()) {
      throw new SummaryException(
          RestStatus.BAD_REQUEST,
          SummaryException.INVALID_QUERY,
          problems.size()
              + " summary rule(s) failed: "
              + problems.stream().map(p -> (String) p.get("reason")).toList(),
          problems);
    }
    return properties;
  }

  /**
   * The schema probe. A query PPL itself rejects as the user's mistake (an unknown field, a type
   * error: what the PPL endpoint answers 400) is a {@code summary_invalid_query} with one detail
   * (review B8). OpenSearch errors such as a 403 or a missing index keep their own status.
   */
  private String probe(SummaryQuery q) {
    try {
      return backend.runPpl(WindowQueryRewriter.schemaProbe(q));
    } catch (RuntimeException e) {
      if (ExceptionUtils.getThrowableList(e).stream()
          .anyMatch(t -> t instanceof IndexNotFoundException)) {
        // The source is the only index the probe reads.
        IndexNotFoundException missing =
            (IndexNotFoundException)
                ExceptionUtils.getThrowableList(e).stream()
                    .filter(t -> t instanceof IndexNotFoundException)
                    .findFirst()
                    .get();
        String reason = "the source index [" + missing.getIndex().getName() + "] does not exist";
        throw new SummaryException(
            RestStatus.BAD_REQUEST,
            SummaryException.INVALID_QUERY,
            reason,
            List.of(detail(RULE_SEMANTIC, "source", reason, "check the index name in the query")));
      }
      boolean openSearchError =
          ExceptionUtils.getThrowableList(e).stream()
              .anyMatch(t -> t instanceof OpenSearchException);
      if (openSearchError || SyncErrorReportRenderer.statusCodeFor(e) != 400) throw e;
      String hint =
          e instanceof ErrorReport report && report.getSuggestion() != null
              ? report.getSuggestion()
              : "check the field names and types against the source index mapping";
      throw new SummaryException(
          RestStatus.BAD_REQUEST,
          SummaryException.INVALID_QUERY,
          "the query failed PPL's checks: " + e.getMessage(),
          List.of(detail(RULE_SEMANTIC, "", String.valueOf(e.getMessage()), hint)));
    }
  }

  private void checkTarget(
      String id,
      String index,
      String query,
      SummaryBackend.TargetIndex t,
      Map<String, Object> properties,
      boolean ours) {
    if (!t.aliasOf().isEmpty()
        && t.aliasOf().stream().allMatch(i -> i.startsWith(".ds-" + index + "-"))) {
      throw targetConflict(
          index, "it is a data stream; a summary target must be a concrete index name");
    }
    if (!t.aliasOf().isEmpty()) {
      // An alias would let a summary stamp, or write into, an index that another summary owns, and
      // a multi-index alias has no write index at all. The target is a concrete index name.
      throw targetConflict(
          index,
          // No backing index names: the caller may not be allowed to see them.
          "the target is an alias; a summary target must be a concrete index name (an alias"
              + " resolves to indices that may belong to another summary)");
    }
    Object owner = t.meta().get("ppl_summary_id");
    if (owner != null && !ours) {
      throw targetConflict(index, "it was built by summary [" + owner + "]");
    }
    if (!ours) {
      long docs = backend.countDocs(index);
      if (docs > 0) {
        throw targetConflict(
            index, "it already holds " + docs + " documents and no summary owns it");
      }
    }
    if (ours && t.meta().get("query") instanceof String stored && !same(stored, query)) {
      // Re-creating with another query would mix two queries' rows in the resumed window and
      // keep the old mapping. Changing a summary's query means a new target.
      throw targetConflict(
          index,
          "it was built by a different query than this one. To change the query, delete the"
              + " target or choose another");
    }
    List<String> conflicts = new ArrayList<>();
    properties.forEach(
        (name, spec) -> {
          String want = (String) ((Map<?, ?>) spec).get("type");
          String have = t.fieldTypes().get(name);
          if (have != null && !have.equals(want)) {
            conflicts.add("[" + name + "] is [" + have + "], the summary writes [" + want + "]");
          }
        });
    if (!conflicts.isEmpty()) {
      throw targetConflict(index, "its mapping conflicts: " + String.join("; ", conflicts));
    }
  }

  /**
   * Runs a read of the target; a closed index (which the mapping read may not report) is a
   * conflict.
   */
  private static <T> T closedAware(String index, Supplier<T> read) {
    try {
      return read.get();
    } catch (RuntimeException e) {
      if (ExceptionUtils.getThrowableList(e).stream()
          .anyMatch(t -> t instanceof IndexClosedException)) {
        throw targetConflict(index, "it is closed; open it or choose another target");
      }
      throw e;
    }
  }

  private static boolean same(String a, String b) {
    return normalize(a).equals(normalize(b));
  }

  /** Collapses whitespace outside quoted literals and identifiers; text inside quotes is kept. */
  static String normalize(String q) {
    StringBuilder out = new StringBuilder();
    char quote = 0;
    boolean space = false;
    boolean escaped = false;
    for (char ch : q.trim().toCharArray()) {
      if (escaped) {
        out.append(ch); // the character after a backslash inside a quote never ends it
        escaped = false;
      } else if (quote != 0) {
        out.append(ch);
        if (ch == '\\') escaped = true;
        else if (ch == quote) quote = 0;
      } else if (Character.isWhitespace(ch)) {
        space = true;
      } else {
        if (space && out.length() > 0) out.append(' ');
        space = false;
        out.append(ch);
        if (ch == '\'' || ch == '"' || ch == '`') quote = ch;
      }
    }
    return out.toString();
  }

  private static SummaryException targetConflict(String index, String why) {
    return new SummaryException(
        RestStatus.BAD_REQUEST,
        SummaryException.TARGET_CONFLICT,
        "target ["
            + index
            + "] can't be used: "
            + why
            + (why.contains("choose another") || why.contains("delete the target")
                ? "."
                : ". Choose another target or delete it."));
  }

  private SummaryResponse dryRun(
      String id,
      CreateBody body,
      SummaryQuery q,
      Instant first,
      Instant resumedAt,
      Map<String, Object> properties,
      boolean targetExists) {
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("id", id);
    summary.put("query", body.query());
    summary.put("target", body.target());
    summary.put("window", duration(q.window().toSeconds()));
    summary.put("delay", duration(body.delay().toSeconds()));
    summary.put("start_time", WindowPlanner.align(body.startTime(), q.window()).toString());
    summary.put("description", body.description());
    summary.put("time_field", q.timeField());
    summary.put("group_by", groupBy(q));
    List<String> firstWindows = new ArrayList<>();
    for (int i = 0; i < FIRST_WINDOWS; i++) {
      firstWindows.add(first.plus(q.window().multipliedBy(i)).toString());
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("valid", true);
    out.put("summary", summary);
    out.put("target_mappings", Map.of("properties", properties));
    out.put("target_exists", targetExists);
    out.put("first_windows", firstWindows);
    out.put("resumed_at", iso(resumedAt));
    return new SummaryResponse(RestStatus.OK, json(out));
  }

  private static List<String> groupBy(SummaryQuery q) {
    List<String> g = new ArrayList<>();
    g.add(q.spanName());
    g.addAll(q.groupKeys());
    return g;
  }

  // ---- get / list / delete / start / stop ---------------------------------------------------

  public SummaryResponse get(SummaryRequest r) {
    SummaryJob job = visibleJob(r.getId());
    return new SummaryResponse(RestStatus.OK, json(view(job, backend.getState(job.getName()))));
  }

  public SummaryResponse list(SummaryRequest r) {
    List<Map<String, Object>> rows = new ArrayList<>();
    User caller = authenticatedCaller();
    // Ownership is checked here, so a non-admin's page must be cut after the filter, not before.
    // shortcut: a non-admin scans at most MAX_SCAN jobs; filter in the search (index run_as.user)
    // when a cluster holds more summaries than that.
    // `total` counts every summary the caller can see (within the scan), not only this page.
    int total = 0;
    for (SummaryJob job : backend.listJobs(MAX_SCAN)) {
      if (!visible(job, caller)) continue;
      total++;
      if (rows.size() >= r.getSize()) continue;
      Map<String, Object> v = view(job, backend.getState(job.getName()));
      @SuppressWarnings("unchecked")
      Map<String, Object> status = (Map<String, Object>) v.get("status");
      @SuppressWarnings("unchecked")
      Map<String, Object> error = (Map<String, Object>) status.get("last_error");
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("id", job.getName());
      row.put("target", job.getTarget());
      row.put("window", duration(job.getWindowSeconds()));
      row.put("state", status.get("state"));
      row.put("checkpoint", status.get("checkpoint"));
      row.put("windows_behind", status.get("windows_behind"));
      row.put("last_error_reason", error == null ? null : error.get("reason"));
      rows.add(row);
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("summaries", rows);
    out.put("total", total);
    return new SummaryResponse(RestStatus.OK, json(out));
  }

  public SummaryResponse delete(SummaryRequest r) {
    SummaryJob job = visibleJob(r.getId());
    backend.deleteJob(job.getName());
    backend.deleteState(job.getName());
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("id", job.getName());
    out.put("deleted", true);
    out.put("target", job.getTarget());
    return new SummaryResponse(RestStatus.OK, json(out));
  }

  public SummaryResponse start(SummaryRequest r) {
    requireEnabled();
    SummaryJob job = visibleJob(r.getId());
    Optional<SummaryState> stored = backend.getState(job.getName());
    SummaryState state;
    Instant resumedAt = null;
    boolean rebuilt = stored.filter(s -> SummaryRunner.sameSummary(job, s)).isEmpty();
    if (rebuilt) {
      // Missing (a failed write at create, a lost or restored state index) or from another
      // create: rebuild it for this job and resume the way a re-create does, with the same
      // checks: the target must still be this summary's, and the backfill limit holds.
      checkOwnTarget(job);
      resumedAt = resumePoint(job);
      checkBackfill(
          Duration.ofSeconds(job.getWindowSeconds()),
          job.getStartTime(),
          resumedAt,
          Duration.ofSeconds(job.getDelaySeconds()));
      state =
          SummaryState.builder()
              .id(job.getName())
              .checkpoint(resumedAt)
              .jobCreatedAt(job.getCreatedAt())
              .build();
      if (!writeNewState(job, state)) throw changed(job.getName());
    } else if (SummaryState.RUNNING.equals(stored.get().getState())
        && stored.get().getConsecutiveFailures() == 0) {
      // Already running with no failures: nothing to change. Rewriting it would bump its seq_no
      // and make a run in flight lose its checkpoint.
      state = stored.get();
    } else {
      state =
          setState(
              job.getName(),
              s -> s.toBuilder().state(SummaryState.RUNNING).consecutiveFailures(0).build());
    }
    backend.setJobEnabled(job.getName(), true, clock.get());
    Map<String, Object> out =
        view(job.toBuilder().enabled(true).enabledTime(clock.get()).build(), Optional.of(state));
    if (rebuilt) out.put("resumed_at", iso(resumedAt));
    return new SummaryResponse(RestStatus.OK, json(out));
  }

  /** The target exists and its _meta names this summary, or a target conflict. */
  private void checkOwnTarget(SummaryJob job) {
    Optional<SummaryBackend.TargetIndex> t =
        closedAware(job.getTarget(), () -> backend.getTarget(job.getTarget()));
    if (t.isEmpty()) {
      throw targetConflict(
          job.getTarget(), "it no longer exists; delete the summary and create it again");
    }
    if (!t.get().aliasOf().isEmpty()
        || !job.getName().equals(t.get().meta().get("ppl_summary_id"))) {
      throw targetConflict(
          job.getTarget(),
          "it no longer belongs to this summary; delete the summary and create it again");
    }
  }

  /** As at create on its own target: the newest window already in the target, if after start. */
  private Instant resumePoint(SummaryJob job) {
    Duration window = Duration.ofSeconds(job.getWindowSeconds());
    String span = job.getGroupBy().get(0);
    return closedAware(job.getTarget(), () -> backend.maxTime(job.getTarget(), span))
        .map(t -> WindowPlanner.align(t, window))
        .filter(t -> t.isAfter(job.getStartTime()))
        .orElse(null);
  }

  public SummaryResponse stop(SummaryRequest r) {
    SummaryJob job = visibleJob(r.getId());
    backend.setJobEnabled(job.getName(), false, clock.get());
    Optional<SummaryState> stored = backend.getState(job.getName());
    Optional<SummaryState> state =
        stored.isPresent() && SummaryRunner.sameSummary(job, stored.get())
            ? Optional.of(
                setState(
                    job.getName(),
                    s ->
                        s.toBuilder()
                            .state(SummaryState.STOPPED)
                            .currentRunStartedAt(null)
                            .build()))
            : stored; // never create or overwrite a state doc here; GET shows state_missing
    return new SummaryResponse(
        RestStatus.OK, json(view(job.toBuilder().enabled(false).build(), state)));
  }

  /**
   * Writes the state doc of a summary that has none of its own, without overwriting one written
   * meanwhile. A doc left by an older summary of the same id (a delete that failed on it) is
   * replaced, but only that exact doc, by compare-and-set. False when another writer got there.
   */
  private boolean writeNewState(SummaryJob job, SummaryState fresh) {
    if (backend.writeState(fresh)) return true;
    Optional<SummaryState> there = backend.getState(job.getName());
    if (there.isEmpty() || SummaryRunner.sameSummary(job, there.get())) return false;
    return backend.writeState(
        fresh.toBuilder()
            .seqNo(there.get().getSeqNo())
            .primaryTerm(there.get().getPrimaryTerm())
            .build());
  }

  /** Read-modify-write of the state doc with compare-and-set, retried on a lost race. */
  private SummaryState setState(String id, java.util.function.UnaryOperator<SummaryState> change) {
    for (int attempt = 0; attempt < 5; attempt++) {
      SummaryState current =
          backend.getState(id).orElseGet(() -> SummaryState.builder().id(id).build());
      SummaryState next = change.apply(current);
      if (backend.writeState(next)) return next;
    }
    throw changed(id);
  }

  private static SummaryException changed(String id) {
    return new SummaryException(
        RestStatus.CONFLICT,
        SummaryException.CHANGED,
        "summary ["
            + id
            + "] changed while this request ran (another _start, _stop or run); try"
            + " again");
  }

  private SummaryJob visibleJob(String id) {
    checkId(id);
    User caller = authenticatedCaller();
    return backend
        .getJob(id)
        .filter(job -> visible(job, caller))
        .orElseThrow(() -> SummaryException.notFound(id));
  }

  /**
   * The caller, or null without the security plugin. With it, a request with no user is refused:
   * the super-admin certificate reaches the action that way, and a summary belongs to a user
   * (review M2). Fail closed rather than treat a missing user as an admin.
   */
  private User authenticatedCaller() {
    User caller = backend.caller();
    if (backend.securityEnabled() && caller == null) {
      throw new SummaryException(
          RestStatus.FORBIDDEN,
          SummaryException.IDENTITY_MISSING,
          "the security plugin is enabled but the request has no authenticated user (the admin"
              + " certificate has none). Summaries belong to the user who created them; call as a"
              + " user, or as a user with ["
              + ADMIN_ROLE
              + "] to see every summary");
    }
    return caller;
  }

  /**
   * The creator or an admin. A summary another user can't see is answered as not found, so its
   * existence isn't leaked (kernel §2.2). The tenant is not part of ownership: summaries are not
   * tenant objects, and Dashboards sends a tenant header that REST calls don't (review B6).
   */
  private static boolean visible(SummaryJob job, User caller) {
    if (caller != null && caller.getRoles().contains(ADMIN_ROLE)) return true;
    // No caller means no security (authenticatedCaller refuses a missing user when secured):
    // every request sees every summary, including ones created while security was on.
    if (caller == null) return true;
    // By user name only, as the docs promise: backend roles come from LDAP/SAML groups and change,
    // and an owner who loses one must still be able to see and stop their own summary.
    Principal owner = new Principal(job.getRunAsUser(), null, List.of());
    Principal me = new Principal(caller.getName(), null, List.of());
    return owner.allows(me);
  }

  // ---- the GET body (§2.2) -------------------------------------------------------------

  private Map<String, Object> view(SummaryJob job, Optional<SummaryState> stored) {
    Instant now = clock.get();
    // The runner drops every tick of a summary whose state doc is missing or from another create,
    // so show that as a failure instead of a running summary that never moves.
    SummaryState s =
        stored
            .filter(st -> SummaryRunner.sameSummary(job, st))
            .orElseGet(
                () ->
                    SummaryState.builder()
                        .id(job.getName())
                        .state(SummaryState.FAILED)
                        .lastError(
                            SummaryState.LastError.builder()
                                .type(STATE_MISSING)
                                .reason(
                                    "the summary's state doc is missing or belongs to an earlier"
                                        + " summary with this id, so no window runs. POST _start"
                                        + " rebuilds it and resumes at the newest window in the"
                                        + " target")
                                .build())
                        .build());
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("query", job.getQuery());
    summary.put("target", job.getTarget());
    summary.put("window", duration(job.getWindowSeconds()));
    summary.put("delay", duration(job.getDelaySeconds()));
    summary.put("start_time", iso(job.getStartTime()));
    summary.put("description", job.getDescription());
    summary.put("created_at", iso(job.getCreatedAt()));
    summary.put("created_by", job.getCreatedBy());
    summary.put("schema_version", job.getSchemaVersion());

    Map<String, Object> status = new LinkedHashMap<>();
    // With the kill switch off the runner does nothing, so don't show a running summary with a
    // next run (review M3). The stored state is kept for when it is turned back on.
    boolean on = enabled.getAsBoolean();
    status.put("state", on ? s.getState() : STATE_DISABLED);
    status.put("checkpoint", iso(s.getCheckpoint()));
    // A summary whose state is missing makes no progress: no backlog figure to watch.
    boolean stateMissing =
        s.getLastError() != null && STATE_MISSING.equals(s.getLastError().getType());
    status.put("windows_behind", stateMissing ? null : windowsBehind(job, s.getCheckpoint(), now));
    status.put(
        "lag_seconds",
        s.getCheckpoint() == null ? null : Duration.between(s.getCheckpoint(), now).toSeconds());
    status.put("current_run_started_at", iso(s.getCurrentRunStartedAt()));
    status.put("skipped_ticks", s.getSkippedTicks());
    status.put("last_skipped_at", iso(s.getLastSkippedAt()));
    status.put(
        "next_run_at",
        on
                && job.isEnabled()
                && SummaryState.RUNNING.equals(s.getState())
                && job.getSchedule() != null
            ? iso(job.getSchedule().getNextExecutionTime(now))
            : null);
    SummaryState.LastRun run = s.getLastRun();
    if (run == null) {
      status.put("last_run", null);
    } else {
      Map<String, Object> lr = new LinkedHashMap<>();
      lr.put("started_at", iso(run.getStartedAt()));
      lr.put("finished_at", iso(run.getFinishedAt()));
      lr.put("windows_completed", run.getWindowsCompleted());
      lr.put("rows_written", run.getRowsWritten());
      lr.put("took_ms", run.getTookMs());
      status.put("last_run", lr);
    }
    SummaryState.LastError err = s.getLastError();
    if (err == null) {
      status.put("last_error", null);
    } else {
      Map<String, Object> le = new LinkedHashMap<>();
      le.put("at", iso(err.getAt()));
      le.put("window_start", iso(err.getWindowStart()));
      le.put("type", err.getType());
      le.put("reason", err.getReason());
      status.put("last_error", le);
    }
    status.put("consecutive_failures", s.getConsecutiveFailures());
    status.put("empty_windows_streak", s.getEmptyWindowsStreak());

    Map<String, Object> out = new LinkedHashMap<>();
    out.put("id", job.getName());
    out.put("summary", summary);
    out.put("status", status);
    return out;
  }

  private static Long windowsBehind(SummaryJob job, Instant checkpoint, Instant now) {
    try {
      return WindowPlanner.plan(
              Duration.ofSeconds(job.getWindowSeconds()),
              job.getStartTime(),
              checkpoint,
              now,
              Duration.ofSeconds(job.getDelaySeconds()),
              1)
          .windowsBehind();
    } catch (RuntimeException e) {
      return null; // e.g. an unaligned checkpoint; GET still answers
    }
  }

  /** {@code 300} as {@code 5m}: the largest of d, h, m that divides it. */
  static String duration(long seconds) {
    if (seconds % 86400 == 0) return seconds / 86400 + "d";
    if (seconds % 3600 == 0) return seconds / 3600 + "h";
    return seconds / 60 + "m";
  }

  private static String iso(Instant t) {
    return t == null ? null : t.toString();
  }

  private static String json(Map<String, Object> m) {
    try (XContentBuilder b = XContentFactory.jsonBuilder()) {
      return org.opensearch.core.common.bytes.BytesReference.bytes(b.map(m)).utf8ToString();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
