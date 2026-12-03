/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.security;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Test;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.sql.legacy.TestUtils;
import org.opensearch.sql.util.ClusterPlugins;

/**
 * Security behavior of PPL summaries (S7, summaries-kernel-v1 §5). A summary runs as its creator,
 * so every case here is a creator with a different role. Each test that needs a run waits for real
 * scheduler ticks (W=1m).
 */
public class PPLSummariesSecurityIT extends SecurityTestBase {

  static final String RAW = "sumsec_raw";
  static final String AGG =
      "stats count() as total, max(status) as max_status by span(@timestamp, 1m) as ts, svc";
  static final String QUERY = "source=" + RAW + " | where status >= 500 | " + AGG;
  static final long WAIT_MILLIS = 4 * 60_000L;
  static final String[] SUMMARY_CLUSTER = {
    "cluster:admin/opensearch/ppl",
    "cluster:admin/opensearch/ppl/summary/*",
    "indices:data/write/bulk"
  };

  final List<String> created = new ArrayList<>();
  final List<String> targets = new ArrayList<>();

  @Override
  protected void init() throws Exception {
    ClusterPlugins.requirePluginOrAssume(
        client(),
        ClusterPlugins.SECURITY_PLUGIN,
        "opensearch-security plugin not installed on test cluster; skipping summaries security IT");
    super.init();
    enableCalcite(); // collect, and so every summary window, needs Calcite
    if (!exists(RAW)) seedRaw();
  }

  @After
  public void cleanUp() throws IOException {
    for (String id : created) {
      try {
        client().performRequest(new Request("DELETE", "/_plugins/_ppl/_summaries/" + id));
      } catch (ResponseException ignored) {
        // already deleted
      }
    }
    for (String t : targets) {
      try {
        client().performRequest(new Request("DELETE", "/" + t));
      } catch (ResponseException ignored) {
        // never created
      }
    }
  }

  // ---- tests -----------------------------------------------------------------------------

  /** A creator who cannot read the source gets 403 at create; nothing is created. */
  @Test
  public void creatorWithoutSourceReadIsRefusedAtCreate() throws Exception {
    makeUser("sumsec_noread", role("sumsec_noread_role", null));
    String id = "sec_noread";
    track(id);

    int status = putAs("sumsec_noread", id, start(5)).getStatusLine().getStatusCode();

    assertEquals(403, status);
    assertEquals("no job doc", 404, statusAs(null, new Request("GET", path(id))));
    assertFalse("no target", exists(target(id)));
  }

  /**
   * A DLS creator: the summary holds aggregates of the creator's documents only, and still does
   * after an admin has looked at it.
   */
  @Test
  public void dlsCreatorTargetHoldsDlsRowsOnlyAndAdminViewDoesNotChangeTheIdentity()
      throws Exception {
    makeUser("sumsec_dls", role("sumsec_dls_role", "{\\\"term\\\":{\\\"svc\\\":\\\"a\\\"}}"));
    String id = "sec_dls";
    track(id);
    Instant start = start(4);
    createAs("sumsec_dls", id, start);

    // An admin views it: that must not make the next run use the admin's identity.
    assertEquals(200, statusAs(null, new Request("GET", path(id))));
    JSONObject s = awaitStatus(id, st -> !st.isNull("checkpoint"));
    s = awaitStatus(id, st -> st.isNull("current_run_started_at") && !st.isNull("last_run"));
    Instant wm = Instant.parse(s.getString("checkpoint"));

    Set<String> svcs = distinct("source=" + target(id) + " | stats count() by svc", 1);
    assertEquals("only the DLS rows", Set.of("a"), svcs);
    Set<String> rawSvcs =
        distinct("source=" + RAW + " | where status >= 500 | stats count() by svc", 1);
    assertTrue("the raw index has other services too", rawSvcs.size() > 1);
    // equal to the raw aggregates of svc a
    assertEquals(
        rows(
            "source="
                + RAW
                + " | where svc = 'a' and status >= 500 and @timestamp >= '"
                + ppl(start)
                + "' and @timestamp < '"
                + ppl(wm)
                + "' | "
                + AGG
                + " | fields ts, svc, total, max_status"),
        rows(
            "source="
                + target(id)
                + " | where ts >= '"
                + ppl(start)
                + "' and ts < '"
                + ppl(wm)
                + "' | fields ts, svc, total, max_status"));
  }

  /** Only the creator and all_access can delete: another user is refused and the summary stays. */
  @Test
  public void nonOwnerDeleteIsRefused() throws Exception {
    makeUser("sumsec_owner", role("sumsec_owner_role", null));
    makeUser("sumsec_other", role("sumsec_other_role", null));
    String id = "sec_owned";
    track(id);
    createAs("sumsec_owner", id, start(5));

    Request del = new Request("DELETE", path(id));
    assertEquals(404, statusAs("sumsec_other", del));
    assertEquals(404, statusAs("sumsec_other", new Request("POST", path(id) + "/_stop")));
    assertEquals(
        "still there for the owner", 200, statusAs("sumsec_owner", new Request("GET", path(id))));
    assertEquals("still there for an admin", 200, statusAs(null, new Request("GET", path(id))));
    assertEquals(
        "the other user lists nothing",
        0,
        new JSONObject(
                body(performAs("sumsec_other", new Request("GET", "/_plugins/_ppl/_summaries"))))
            .getJSONArray("summaries")
            .length());
  }

  /**
   * C2: a DLS rule on ${user.name} resolves against whoever runs the query. The doc says such a
   * summary may come out empty. This pins what the node does: it must never write rows of another
   * owner.
   */
  @Test
  public void userNameDlsCreatorNeverLeaksOtherOwnersRows() throws Exception {
    makeUser(
        "sumsec_uname",
        role("sumsec_uname_role", "{\\\"term\\\":{\\\"owner\\\":\\\"${user.name}\\\"}}"));
    String id = "sec_uname";
    track(id);
    Response created = putAs("sumsec_uname", id, start(4));
    int createStatus = created.getStatusLine().getStatusCode();
    // The kernel allows either "rejected at create" or "accepted and documented"; v1 accepts.
    assertTrue(
        "accepted or rejected, never 5xx: " + createStatus,
        createStatus == 201 || createStatus == 400);
    if (createStatus == 400) return;

    JSONObject s = awaitStatus(id, st -> !st.isNull("checkpoint"));
    s = awaitStatus(id, st -> st.isNull("current_run_started_at") && !st.isNull("last_run"));

    // owner is not a group key, so check through svc: svc "a" rows are owned by sumsec_uname,
    // the other services by someone else.
    Set<String> svcs = distinct("source=" + target(id) + " | stats count() by svc", 1);
    System.out.println("USERNAME_DLS rows written for services " + svcs);
    assertFalse("never rows owned by someone else", svcs.contains("b") || svcs.contains("c"));
  }

  /** Removing the creator's role mapping does not stop the summary (documented). */
  @Test
  public void revokedRoleMappingKeepsTheSummaryRunning() throws Exception {
    makeUser("sumsec_revoked", role("sumsec_revoked_role", null));
    String id = "sec_revoked";
    track(id);
    Instant start = start(6);
    createAs("sumsec_revoked", id, start);
    JSONObject s = awaitStatus(id, st -> !st.isNull("checkpoint"));
    s = awaitStatus(id, st -> st.isNull("current_run_started_at") && !st.isNull("last_run"));
    Instant before = Instant.parse(s.getString("checkpoint"));

    client()
        .performRequest(
            new Request("DELETE", "/_plugins/_security/api/rolesmapping/sumsec_revoked_role"));
    assertEquals(
        "the user can no longer call the API",
        403,
        statusAs("sumsec_revoked", new Request("GET", path(id))));

    JSONObject later =
        awaitStatus(
            id,
            st ->
                !st.isNull("checkpoint")
                    && Instant.parse(st.getString("checkpoint")).isAfter(before));
    assertTrue("no error", later.isNull("last_error"));
    assertEquals("running", later.getString("state"));
  }

  /**
   * R4: a creator with exactly the permissions in the docs' table can create and get the first
   * window written. The role is built from the doc, so the doc and the code can't drift apart.
   */
  @Test
  public void documentedCreatorRoleWritesTheFirstWindow() throws Exception {
    String[] cluster = documentedPermissions("Cluster");
    String[] source = documentedPermissions("Source indices");
    String[] target = documentedPermissions("Target index");
    Request r = new Request("PUT", "/_plugins/_security/api/roles/sumsec_doc_role");
    r.setJsonEntity(
        new JSONObject()
            .put("cluster_permissions", new org.json.JSONArray(cluster))
            .put(
                "index_permissions",
                new org.json.JSONArray()
                    .put(
                        new JSONObject()
                            .put("index_patterns", new org.json.JSONArray(new String[] {RAW}))
                            .put("allowed_actions", new org.json.JSONArray(source)))
                    .put(
                        new JSONObject()
                            .put(
                                "index_patterns",
                                new org.json.JSONArray(new String[] {"sumsec_t_*"}))
                            .put("allowed_actions", new org.json.JSONArray(target))))
            .toString());
    client().performRequest(r);
    makeUser("sumsec_doc", "sumsec_doc_role");
    String id = "sec_doc";
    track(id);
    createAs("sumsec_doc", id, start(5));

    JSONObject s = awaitStatus(id, st -> !st.isNull("checkpoint"));
    assertTrue("a window was written: " + s, s.isNull("last_error"));
    assertTrue(exists(target(id)));
  }

  /**
   * Re-creating a deleted summary on its own target needs write on the target, as a first create
   * does: a user who can only read it gets 403 and nothing is created.
   */
  @Test
  public void reCreateOnOwnTargetWithoutWriteIs403() throws Exception {
    makeUser("sumsec_writer", role("sumsec_writer_role", null));
    String id = "sec_take";
    track(id);
    createAs("sumsec_writer", id, start(5));
    client().performRequest(new Request("DELETE", path(id)));

    Request r = new Request("PUT", "/_plugins/_security/api/roles/sumsec_reader_role");
    r.setJsonEntity(
        new JSONObject()
            .put("cluster_permissions", new org.json.JSONArray(SUMMARY_CLUSTER))
            .put(
                "index_permissions",
                new org.json.JSONArray()
                    .put(
                        new JSONObject()
                            .put("index_patterns", new org.json.JSONArray(new String[] {RAW}))
                            .put(
                                "allowed_actions",
                                new org.json.JSONArray(documentedPermissions("Source indices"))))
                    .put(
                        new JSONObject()
                            .put(
                                "index_patterns",
                                new org.json.JSONArray(new String[] {"sumsec_t_*"}))
                            .put(
                                "allowed_actions",
                                new org.json.JSONArray(
                                    new String[] {"read", "indices:admin/mappings/get"}))))
            .toString());
    client().performRequest(r);
    makeUser("sumsec_reader", "sumsec_reader_role");

    Response resp = putAs("sumsec_reader", id, start(5));
    assertEquals(body(resp), 403, resp.getStatusLine().getStatusCode());
    assertEquals("no summary was created", 404, statusAs(null, new Request("GET", path(id))));
  }

  /** The template check runs on a secured cluster too: a dry run must not say valid. */
  @Test
  public void targetMatchingADataStreamTemplateIsATargetConflictOnDryRun() throws Exception {
    Request t = new Request("PUT", "/_index_template/sumsec_ds_tpl");
    t.setJsonEntity(
        "{\"index_patterns\":[\"sumsec_ds*\"],\"data_stream\":{},\"priority\":500,\"template\":{}}");
    client().performRequest(t);
    try {
      String id = "sec_dstpl";
      created.add(id);
      Request req = new Request("PUT", path(id));
      req.addParameter("dry_run", "true");
      req.setJsonEntity(
          new JSONObject()
              .put("query", QUERY)
              .put("target", "sumsec_ds_new")
              .put("start_time", start(5).toString())
              .put("delay", "1m")
              .toString());
      Response resp;
      try {
        resp = client().performRequest(req);
      } catch (ResponseException e) {
        resp = e.getResponse();
      }
      String out = body(resp);
      assertEquals(out, 400, resp.getStatusLine().getStatusCode());
      assertEquals(
          out,
          "summary_target_conflict",
          new JSONObject(out).getJSONObject("error").getString("type"));
    } finally {
      client().performRequest(new Request("DELETE", "/_index_template/sumsec_ds_tpl"));
    }
  }

  /** The permissions in the row of the docs' security table that starts with {@code where}. */
  static String[] documentedPermissions(String where) throws IOException {
    java.nio.file.Path dir = java.nio.file.Paths.get("").toAbsolutePath();
    java.nio.file.Path doc = null;
    for (java.nio.file.Path d = dir; d != null && doc == null; d = d.getParent()) {
      java.nio.file.Path c = d.resolve("docs/user/ppl/admin/summaries.md");
      if (java.nio.file.Files.exists(c)) doc = c;
    }
    org.junit.Assume.assumeTrue("docs/user/ppl/admin/summaries.md not found", doc != null);
    for (String line : java.nio.file.Files.readAllLines(doc)) {
      if (line.startsWith("| " + where + " |")) {
        String cell = line.split("\\|")[2];
        return java.util.Arrays.stream(cell.split(","))
            .map(x -> x.trim().replace("`", ""))
            .filter(x -> !x.isEmpty())
            .toArray(String[]::new);
      }
    }
    throw new AssertionError("no [" + where + "] row in the docs' permissions table");
  }

  // ---- helpers ---------------------------------------------------------------------------

  static String path(String id) {
    return "/_plugins/_ppl/_summaries/" + id;
  }

  static String target(String id) {
    return "sumsec_t_" + id;
  }

  void track(String id) {
    created.add(id);
    targets.add(target(id));
  }

  static Instant start(int minutesBack) {
    return Instant.now().minus(minutesBack, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MINUTES);
  }

  static String ppl(Instant t) {
    return java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT)
        .withZone(java.time.ZoneOffset.UTC)
        .format(t);
  }

  static String body(Response r) throws IOException {
    return TestUtils.getResponseBody(r, true);
  }

  /** A role that can create summaries over {@code sumsec_raw} into {@code sumsec_t_*}. */
  String role(String name, String dls) throws IOException {
    boolean hasSource = !name.contains("noread");
    StringBuilder perms = new StringBuilder();
    String[] src = {
      "read",
      "indices:admin/mappings/get",
      "indices:monitor/settings/get",
      "indices:data/read/point_in_time/create",
      "indices:data/read/point_in_time/delete",
      "indices:admin/resolve/index",
      "indices:data/read/field_caps*"
    };
    StringBuilder srcJson = new StringBuilder();
    for (String a : src)
      srcJson.append(srcJson.length() > 0 ? "," : "").append('"').append(a).append('"');
    StringBuilder clusterJson = new StringBuilder();
    for (String a : SUMMARY_CLUSTER)
      clusterJson.append(clusterJson.length() > 0 ? "," : "").append('"').append(a).append('"');
    String sourcePerm =
        hasSource
            ? String.format(
                Locale.ROOT,
                "{\"index_patterns\":[\"%s\"],\"allowed_actions\":[%s]%s},",
                RAW,
                srcJson,
                dls == null ? "" : ",\"dls\":\"" + dls + "\"")
            : "";
    Request r = new Request("PUT", "/_plugins/_security/api/roles/" + name);
    r.setJsonEntity(
        String.format(
            Locale.ROOT,
            "{\"cluster_permissions\":[%s],\"index_permissions\":[%s"
                + "{\"index_patterns\":[\"sumsec_t_*\"],\"allowed_actions\":[\"crud\","
                + "\"indices:admin/create\",\"indices:admin/mapping/put\","
                + "\"indices:admin/mappings/get\",\"indices:monitor/settings/get\"]}]}",
            clusterJson,
            sourcePerm));
    client().performRequest(r);
    return name;
  }

  void makeUser(String user, String role) throws IOException {
    createUser(user, role);
  }

  RequestOptions auth(String user) {
    return RequestOptions.DEFAULT.toBuilder()
        .addHeader("Authorization", createBasicAuthHeader(user, STRONG_PASSWORD))
        .build();
  }

  Request requestAs(String user, Request req) {
    req.setOptions(auth(user));
    return req;
  }

  Response performAs(String user, Request r) throws IOException {
    return client().performRequest(user == null ? r : requestAs(user, r));
  }

  /** Status of a request run as {@code user}, or as the admin when null. */
  int statusAs(String user, Request req) throws IOException {
    try {
      return performAs(user, req).getStatusLine().getStatusCode();
    } catch (ResponseException e) {
      return e.getResponse().getStatusLine().getStatusCode();
    }
  }

  /** Creates as {@code user} and asserts 201, with the error body in the message. */
  void createAs(String user, String id, Instant start) throws IOException {
    Response r = putAs(user, id, start);
    assertEquals(body(r), 201, r.getStatusLine().getStatusCode());
  }

  Response putAs(String user, String id, Instant start) throws IOException {
    Request req = new Request("PUT", path(id));
    req.setJsonEntity(
        new JSONObject()
            .put("query", QUERY)
            .put("target", target(id))
            .put("start_time", start.toString())
            .put("delay", "1m")
            .toString());
    try {
      return client().performRequest(requestAs(user, req));
    } catch (ResponseException e) {
      return e.getResponse();
    }
  }

  JSONObject status(String id) throws IOException {
    Response r = client().performRequest(new Request("GET", path(id)));
    return new JSONObject(body(r)).getJSONObject("status");
  }

  interface Cond {
    boolean test(JSONObject status) throws Exception;
  }

  JSONObject awaitStatus(String id, Cond cond) throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_MILLIS;
    JSONObject s = null;
    while (System.currentTimeMillis() < deadline) {
      s = status(id);
      if (cond.test(s)) return s;
      Thread.sleep(500);
    }
    throw new AssertionError("timed out waiting on summary " + id + ", last status: " + s);
  }

  boolean exists(String index) throws IOException {
    try {
      return client()
              .performRequest(new Request("HEAD", "/" + index))
              .getStatusLine()
              .getStatusCode()
          == 200;
    } catch (ResponseException e) {
      return false;
    }
  }

  List<String> rows(String ppl) throws IOException {
    client().performRequest(new Request("POST", "/_refresh"));
    Request r = new Request("POST", "/_plugins/_ppl");
    r.setJsonEntity(new JSONObject().put("query", ppl).toString());
    JSONArray data = new JSONObject(body(client().performRequest(r))).getJSONArray("datarows");
    List<String> out = new ArrayList<>();
    for (int i = 0; i < data.length(); i++) out.add(data.getJSONArray(i).toString());
    java.util.Collections.sort(out);
    return out;
  }

  /** The distinct values of column {@code col} in a PPL result. */
  Set<String> distinct(String ppl, int col) throws IOException {
    Set<String> out = new TreeSet<>();
    for (String row : rows(ppl)) out.add(new JSONArray(row).get(col).toString());
    return out;
  }

  void seedRaw() throws IOException {
    Request mapping = new Request("PUT", "/" + RAW);
    mapping.setJsonEntity(
        "{\"mappings\":{\"properties\":{\"@timestamp\":{\"type\":\"date\"},"
            + "\"svc\":{\"type\":\"keyword\"},\"owner\":{\"type\":\"keyword\"},"
            + "\"status\":{\"type\":\"integer\"}}}}");
    client().performRequest(mapping);
    StringBuilder bulk = new StringBuilder();
    Instant now = Instant.now().truncatedTo(ChronoUnit.MINUTES);
    String[] svcs = {"a", "b", "c"};
    for (int m = 25; m >= -60; m--) {
      for (int j = 0; j < svcs.length; j++) {
        for (int k = 0; k < (m + j) % 3 + 1; k++) {
          bulk.append("{\"index\":{}}\n")
              .append(
                  new JSONObject()
                      .put(
                          "@timestamp",
                          now.minus(m, ChronoUnit.MINUTES).plusSeconds(10 + k * 5L).toString())
                      .put("svc", svcs[j])
                      .put("owner", j == 0 ? "sumsec_uname" : "someone_else")
                      .put("status", 500 + k % 2))
              .append('\n');
        }
      }
    }
    Request b = new Request("POST", "/" + RAW + "/_bulk");
    b.addParameter("refresh", "true");
    b.setJsonEntity(bulk.toString());
    assertFalse(new JSONObject(body(client().performRequest(b))).getBoolean("errors"));
  }
}
