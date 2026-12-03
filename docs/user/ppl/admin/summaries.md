# PPL Summaries (experimental)

## Introduction

A PPL summary is a saved PPL query that runs on a schedule and writes its results to an index. Each run covers one closed time window, so a dashboard or another query can read small pre-computed rows instead of scanning raw data.

You give the summary a query that ends in `stats … by span(<time field>, <W>)`. Every `W`, the plugin runs the query for each window that has closed, oldest first, and writes the rows to the target index. Each row's document id is derived from its group values, so running a window again overwrites its rows instead of adding duplicates.

Summaries need the Calcite engine (`plugins.calcite.enabled: true`), because each window is written with `collect`. With Calcite off, create and dry run fail with `summary_invalid_request`. If you turn Calcite off later, every window of every summary fails until you turn it back on.

This feature is **experimental**. The paths, request fields, `state` values and `error.type` strings are intended to stay stable, but they may still change based on feedback.

## Create a summary

```bash
curl -sS -H 'Content-Type: application/json' \
-X PUT localhost:9200/_plugins/_ppl/_summaries/errors_by_service \
-d '{
  "query": "source=logs-* | where status >= 500 | stats count() as total_errors, avg(latency_ms) as avg_latency by span(@timestamp, 5m) as ts, service",
  "target": "summary-errors",
  "start_time": "2026-11-01T00:00:00Z",
  "delay": "2m",
  "description": "5xx per service"
}'
```

| Field | Required | Description |
| --- | --- | --- |
| `query` | yes | The PPL query. See [Query rules](#query-rules). |
| `target` | yes | The index the rows are written to. A concrete lower-case index name: no alias or data stream (nor a name an index template would make a data stream), no wildcard, no date math (`<...>`), not starting with `.`, `_`, `-` or `+`, at most 255 bytes, none of `\ / ? " < > | : # , ` and no spaces or backticks, and not matching the source pattern. Any other legal index name works, including `2026-sales` and `a.b`. |
| `start_time` | yes | ISO-8601 time of the first window, between years 1970 and 9999. It is rounded down to a multiple of the window, counted from the Unix epoch in UTC (so `7d` windows start on Thursdays). It may be at most `plugins.ppl.summaries.max_backfill_windows` windows in the past (default 1000); see [Limitations](#limitations) for the catch-up rate. |
| `delay` | no | How long to wait after a window ends before running it, so late documents can arrive. It must exceed your worst ingest lag: a document that arrives after its window has run is not counted. From `1m` to `24h`; the default is `2m`. |
| `description` | no | Up to 1000 characters. |

Any other field is rejected with `summary_invalid_request`. The summary id is 1 to 128 characters of `a-z`, `0-9`, `_` and `-`, starting with a letter or digit.

The response is `201` with the same body as `GET`, plus `resumed_at`: `null` for a new target, or the window the summary resumes at when it reuses its own target (see [Target index](#target-index)).

Add `?dry_run=true` (or a bare `?dry_run`) to check a summary without creating anything. The response is `200` and shows the normalized definition, the target mapping that would be created, whether the target exists, and the first three windows:

```json
{
  "valid": true,
  "summary": { "id": "errors_by_service", "window": "5m", "delay": "2m", "start_time": "2026-11-01T00:00:00Z", "group_by": ["ts", "service"], "...": "..." },
  "target_mappings": { "properties": { "ts": {"type": "date"}, "service": {"type": "keyword"}, "total_errors": {"type": "long"}, "avg_latency": {"type": "double"} } },
  "target_exists": false,
  "resumed_at": null,
  "first_windows": ["2026-11-01T00:00:00Z", "2026-11-01T00:05:00Z", "2026-11-01T00:10:00Z"]
}
```

When the target is this summary's own from before, `resumed_at` is the window it resumes at, and `first_windows` start there instead of at `start_time`. A dry run checks the query rules and the read on the source. It does not check that you may write the target, so a user without write permission on it gets `valid: true` and then `403` at create. It does read the target's mapping, so a dry run needs `indices:admin/mappings/get` on the target.

## Query rules

A create request is checked against every rule, and every violation is returned at once in `error.details`, each as `{rule, command, reason, hint}`.

1. The last command is `stats <aggregations> by span(<field>, <W>) [as <name>], <keys…>`. The span field must be a `date` or `date_nanos` field that no earlier command writes (`eval`, `rename`, including a wildcard `rename` whose source or target pattern matches its name; this is decided on the patterns, not on the source's fields, so `rename latency* as @timestamp*` is refused too, `rex`, `parse`). `W` is a whole number of minutes (`m`), hours (`h`) or days (`d`), at least `1m`. Months, quarters and years are not fixed lengths and are rejected.
2. Before the `stats`, only `source` (one index pattern, no remote cluster, no date math such as `<logs-{now/d}>`), `where`, `eval`, `rex`, `parse`, `fields` and `rename` are allowed. Commands such as `head`, `sort`, `dedup`, `top`, `rare`, `eventstats`, `join`, `lookup` and `append` give different answers per window than over the whole range, or read outside the window, so they are rejected.
3. Nothing comes after the `stats`.
4. Functions that read the clock or are random (`now()`, `curdate()`, `rand()` and similar) are rejected, because running the same window again would give a different answer.
5. No output column (span, by key or aggregation) may have the name of the span's time field, for example `span(@timestamp, 5m) as @timestamp`. If the source also reads the target (an alias over both), such rows would fall into later windows and be counted again.
6. Every output column must have a type the target can store: `timestamp` (stored as `date`), integer types (`long`), `double` and `float` (`double`), `string` (`keyword`) and `boolean`.

After these rules pass, create plans the query against the source as the caller. An error PPL itself reports, such as a field the source doesn't have, is also `summary_invalid_query`, with one entry in `details` whose `rule` is `semantic`. Only the first semantic problem is reported, because that is how PPL's analyzer fails: fix it and create again to see the next one. The other rules above list every violation.

The `rule` values are `syntax`, `allowed_commands`, `window_stats`, `nothing_after_stats`, `deterministic_functions`, `target`, `output_types` and `semantic`.

## Target index

- If the target doesn't exist, it is created as the caller, with typed mappings from the query's output and `_meta.ppl_summary_id` set to the summary id.
- If it exists, it must be empty and not owned by another summary, or be this summary's own target from before (`_meta.ppl_summary_id` matches). Field types must match.
- The target must be an index, not an alias: an alias could point at an index that another summary owns, or at several indices. An alias is refused with `summary_target_conflict`, as is a closed index.
- Two creates with different ids on the same existing empty index can both pass the ownership check if they land within milliseconds; the last one's `_meta` wins. Create on a new index is safe.
- One target belongs to one summary. The target's `_meta` holds `ppl_summary_id` and the `query` that built it.
- Deleting the target index while the summary exists makes every window fail (`window_failed`, "collect destination index ... does not exist"); `_start` does not repair it. Delete the summary and create it again.
- Deleting a summary keeps the target and its rows. Creating a summary with the same id and target again resumes at the latest window already in the target, which is written again in full because it may have been only partly written. The create response and the dry run report that window as `resumed_at`. Rows written in the last second before the re-create may not be searchable yet; the summary then resumes at an earlier window, or at `start_time`, and writes those windows again (same ids, no duplicates).
- A re-create does not backfill. If its `start_time` is earlier than `resumed_at`, the windows in between are not computed. To backfill, delete the target and create the summary again.
- If its `start_time` is later than the newest window in the target, `resumed_at` is `null` and the summary starts at `start_time`, leaving a gap after the old rows.
- A re-create runs the target mapping update as the caller, so it needs the same target permissions as a first create; a user who can only read the target gets `403`.
- A target with `_meta.ppl_summary_id` but no `_meta.query` (made by hand) is taken as the summary's own and accepts any query.
- A re-create with a different query on the same target is refused with `summary_target_conflict`: the rows already in the target belong to the old query. To change the query, delete the target or choose another.

## Manage summaries

```
GET    /_plugins/_ppl/_summaries/<id>
GET    /_plugins/_ppl/_summaries?size=<n>        # your own summaries; default 100, at most 1000; `total` counts all you can see
DELETE /_plugins/_ppl/_summaries/<id>            # keeps the target index
POST   /_plugins/_ppl/_summaries/<id>/_start     # enable, and reset consecutive_failures (no write if already running cleanly)
POST   /_plugins/_ppl/_summaries/<id>/_stop      # disable; progress is kept
```

There is no update. To change a summary, delete it and create it again.

`GET` returns the definition and its status:

```json
{
  "id": "errors_by_service",
  "summary": { "query": "...", "target": "summary-errors", "window": "5m", "delay": "2m",
               "start_time": "2026-11-01T00:00:00Z", "description": "5xx per service",
               "created_at": "...", "created_by": "alice", "schema_version": 1 },
  "status": { "state": "running",
              "checkpoint": "2026-11-23T21:55:00Z",
              "windows_behind": 0,
              "lag_seconds": 600,
              "current_run_started_at": null,
              "skipped_ticks": 0, "last_skipped_at": null,
              "next_run_at": "2026-11-23T22:05:00Z",
              "last_run": { "started_at": "...", "finished_at": "...", "windows_completed": 1, "rows_written": 42, "took_ms": 380 },
              "last_error": null,
              "consecutive_failures": 0,
              "empty_windows_streak": 0 }
}
```

| Status field | Meaning |
| --- | --- |
| `state` | `running`, `stopped` or `failed`, or `disabled` while `plugins.ppl.summaries.enabled` is `false`. `disabled` is shown in place of the stored state, which comes back when the setting is turned on again; `next_run_at` is `null` meanwhile. |
| `checkpoint` | End of the last completed window: every window ending at or before it is fully written. `null` before the first. |
| `windows_behind` | Windows that are due (ended at least `delay` ago) and not yet written. |
| `lag_seconds` | Time since the checkpoint. |
| `last_error` | The latest failure: `at`, `window_start`, `type`, `reason`. Cleared by the next successful window. `type` is one of `window_failed`, `window_forbidden` (a 403 on the source read or the target write), `window_timeout`, `collect_result_missing`, `state_write_failed`, `summary_identity_missing`, `summary_target_conflict` and `state_missing` (shown by `GET`, see Known limits). |
| `consecutive_failures` | Failed runs in a row. When the summary has failed continuously for `max(5h, 5 × window)`, it stops itself with `state: failed`. |
| `empty_windows_streak` | Windows in a row that succeeded but wrote 0 rows. A value that keeps growing usually means the query's filter matches nothing, for example a keyword field compared with a number. Reset by the first window that writes a row. |
| `skipped_ticks` | Runs skipped because the previous run of this summary was still going, because no slot (`max_concurrent_windows`) freed up within half a window (at most a minute), or because the job scheduler's lock could not be taken (for example while its index recovers on a new cluster). A skip counted while a run is going is written with that run's next state, so a run that is stopped or loses a race can drop it. |

A failed window is not skipped: the next run tries the same window again, and later windows wait for it. Every failure counts the same, whether it is permanent (a bad mapping) or passing (a node restart, a red shard, a `429`). A summary keeps retrying once per window and stops itself, with `state: failed`, only after it has failed continuously for `max(5h, 5 × window)`: five hours for windows of up to `1h`, and five windows for longer ones. There is no other backoff. After a stop, fix the cause and call `_start`.

A `last_error` with `type` `state_write_failed` means the window was written but the checkpoint could not be saved. The next run writes that window again.

### Terms for streaming readers

The same parts exist in Spark Structured Streaming and in Flint, OpenSearch's Spark integration, under other names. The `checkpoint` is not a Spark watermark.

| Summaries | Spark / Flint | Difference |
| --- | --- | --- |
| `checkpoint` (a timestamp in the summary's state) | checkpoint location: the offset log and commit log | A single commit cursor. Every window ending at or before it is fully written. There is no offset log, because a window's input is fixed by its time bounds. |
| `delay` | watermark, `watermark_delay` | Spark's watermark follows event time: the newest event seen minus the delay. `delay` follows the clock: a window closes at `now - delay`, so a stalled source still closes windows on time, and they come out empty. |
| window start | micro-batch id | Batch ids come from the time grid, not from a counter. |
| `collect id=<span>,<group keys>` | `id_expression`, for example `sha1(concat_ws('\0', startTime, status))` | The id hashes the group columns, never the aggregate values, so a retry overwrites a row instead of duplicating it. In Flint `id_expression` is optional and written by the user. Here it is generated. |

## Known limits

**Orphan rows.** A run writes rows by group id. It does not replace the whole window. If a failed run wrote a group that the retry no longer produces, the row from the failed run stays in the target. That happens when source documents are deleted, or updated so that they leave the query's `where` or move to another group, between the attempts. Append-only sources such as logs don't hit this, because a retry reads the source as it is at that moment.

**Missing state.** Each summary has a state doc, written at create (a create whose state write fails answers `503 summary_state_unavailable`, takes its job back and gives the target its previous `_meta`, so nothing stays scheduled and no id is locked out). If the state doc is lost, for example by a restored or rewritten state index, `GET` shows `state: failed` with `last_error.type: state_missing` and no window runs. `POST _start` rebuilds it and resumes at the newest window in the target, the way a re-create does, and reports `resumed_at`. The rebuild needs the target to exist and still be this summary's (else `summary_target_conflict`), and it obeys `max_backfill_windows`. `_stop` never writes a state doc.

**A `_start` during a failing run.** If the runner stops a failing summary while a `_start` is in flight, the summary can end with `state: running` but the job disabled; `_start` again repairs it.

**Delete and re-create.** A run that was waiting for a slot, or whose job doc is stale, checks that the summary was not deleted or re-created in the meantime (by the job's `created_at`, which the state doc carries) and does nothing if it was. A window already running when the summary is deleted still writes its rows to the old target.

**Target taken over.** Before every window, the runner checks that the target's `_meta.ppl_summary_id` still names this summary. If the target was deleted and created again by another summary (or by hand, with no owner), no further window is written and the summary stops with `last_error.type: summary_target_conflict`. Windows already written stay. A deleted target that nobody re-created keeps the plain window-failure path (`window_failed`, "collect destination index ... does not exist"). The one window that is writing at the moment of the takeover can still land its rows (the check and the write are separate calls). Each window's write runs as the creator, with the creator's roles as the security plugin has them at that moment, so a revoked write permission stops the next window; nothing in the summaries code caches permissions across windows.

**Settings mid-run.** A run reads the settings once, when its tick starts: after `plugins.ppl.summaries.enabled: false`, a run already waiting for a slot or writing windows can still finish (at most one slot wait plus one window span).

**A crashed node holds the lock.** The job lock lasts one run budget (slot wait + one window + `window_timeout` + 60 s), so after a node dies mid-run the summary waits that long before another node runs it; windows are late, not lost.

**Dotted by keys on re-create.** The mapping-conflict check on a re-create compares top-level fields only; a conflict on a dotted by key (`o.k`) shows up as OpenSearch's mapping error instead of `summary_target_conflict`.

**Lost state races on several nodes.** When the state index's primary is on another node, a lost compare-and-set on the state doc can arrive wrapped and be recorded as `state_write_failed` instead of being dropped quietly. The window's rows are correct either way; the next run writes the window again.

## Errors

Errors use the PPL error format, `{"error": {"type", "reason", "details"}, "status"}`. An unknown URL parameter (for example `size` on `GET <id>`) is refused by OpenSearch itself, in its own error format.

| Case | Status | `error.type` |
| --- | --- | --- |
| The query breaks a rule, or the target name is not one a summary can use (`rule`: `target`) | 400 | `summary_invalid_query` |
| A bad, missing or unknown field, a body that is not a JSON object, a `dry_run` other than `true` or `false`, or Calcite is off | 400 | `summary_invalid_request` |
| The source index doesn't exist | 400 | `summary_invalid_query` (`rule`: `semantic`) |
| The target is an alias, a data stream or closed, is an index name the cluster refuses, was built by another summary or another query, holds other data, has a conflicting mapping, or was created by another request at the same moment | 400 | `summary_target_conflict` |
| The id already exists | 409 | `summary_already_exists` |
| The id doesn't exist, or you can't see it | 404 | `summary_not_found` |
| You lack a permission (see below) | 403 | the security plugin's message |
| The security plugin is on but the request has no user (for example the admin certificate) | 403 | `summary_identity_missing` |
| `plugins.ppl.summaries.enabled` is `false` | 400 | `summaries_disabled` |
| Another `_start`, `_stop` or run changed the summary while the request ran | 409 | `summary_changed` (retry) |
| The summary's progress could not be saved at create | 503 | `summary_state_unavailable` (retry) |

## Security

A summary runs **as the user who created it**. At create time the plugin stores the creator's user name and security role names, and every run uses those roles. The summary definitions and their progress are stored in system indices that users can't edit.

Only the creator and users with the `all_access` role can see, list, stop, start or delete a summary. Anyone else gets `404`, as if it didn't exist. Ids are cluster-wide, so creating an id another user holds answers `409 summary_already_exists`. Ownership is the user name, not the security tenant or backend roles: the creator keeps access when their backend roles change, and sees their summaries from any tenant, including from Dashboards.

The super-admin (admin certificate) request carries no user, so it can't own or see summaries: every summaries call with it returns `403 summary_identity_missing`. Use a user with `all_access` to manage every summary.

The creator needs these permissions:

| Where | Permissions |
| --- | --- |
| Cluster | `cluster:admin/opensearch/ppl`, `cluster:admin/opensearch/ppl/summary/*`, `indices:data/write/bulk` |
| Source indices | `read`, `indices:admin/mappings/get`, `indices:monitor/settings/get` |
| Target index | `crud`, `indices:admin/create`, `indices:admin/mapping/put`, `indices:admin/mappings/get`, `indices:monitor/settings/get` |

The security plugin counts as on when its settings are present and neither `plugins.security.disabled` nor `plugins.security.ssl_only` is `true`. With the plugin installed but disabled, or in SSL-only mode (no authentication), summaries work as on a cluster without it: no user is stored and every request can see every summary.

Create checks read access by planning the query as the caller, so a creator without read on the source gets `403` and nothing is created.

The summary actions are `cluster:admin/opensearch/ppl/summary/{create,get,list,delete,start,stop}`, so you can grant them separately, for example to let a user create but not delete. These permissions only allow the call: a user still sees only their own summaries, or every summary with `all_access`. Granting `get` and `list` alone does not let a user read anyone else's summaries.

Things to know:

- **Role names are captured at create time; role contents are read at run time.** Removing the creator's role mapping does **not** stop the summary. To cut off a summary, stop or delete it.
- **The target does not inherit document-level security from the source.** If the creator sees only some documents, the summary holds aggregates of those documents, and anyone who can read the target sees them.
- **A DLS rule that uses `${user.name}`** resolves against the scheduler's identity at run time, not the creator, so such a summary can come out empty.
- Fields hidden by field-level security can produce values such as `-Infinity` in aggregations.

## Limitations

- **Late data.** A window runs once, `delay` after it ends: runs fall at each window end plus `delay`. Documents that arrive later are not counted, and a closed window is never recomputed (see **No re-run**). Set `delay` above your worst ingest lag; a summary does not show how many late documents it missed.
- **No re-run.** v1 has no way to recompute a past window. To recompute, delete the summary and its target index, then create the summary again with the `start_time` you want.
- **`dc()` is approximate**, and so are percentiles. A distinct count per window can't be added across windows to get the distinct count of a longer range.
- The tick interval is the window `W`, starting at the first window end plus `delay` after create, so a window that is already due at create waits for that first tick. A window is at most `366d`.
- **Catch-up rate.** Each run writes at most `plugins.ppl.summaries.max_windows_per_run` windows (default 12) and runs once per window, so a summary `N` windows behind needs about `N / 12` windows of wall time to catch up: 1000 windows of `5m` take about 7 hours, 30 windows of `1d` about 3 days. Create refuses a `start_time` more than `plugins.ppl.summaries.max_backfill_windows` windows back.
- One source index pattern; no cross-cluster or multiple data sources.
- `plugins.ppl.summaries.max_concurrent_windows` limits runs, not single windows: a run holds its slot for all the windows it catches up (up to `max_windows_per_run`). Summaries with the same window tick at the same instant; a run that finds no free slot waits for one (up to half a window, at most a minute) before it counts as a skipped tick.
- `_stop` and `DELETE` work while `plugins.ppl.summaries.enabled` is `false`; create and `_start` do not.

## Settings

All settings are dynamic cluster settings.

| Setting | Default | Description |
| --- | --- | --- |
| `plugins.ppl.summaries.enabled` | `true` | Turns the summaries API and runner on or off. When off, create and `_start` return `summaries_disabled`, no window runs, and `GET` and list show `state: disabled`. |
| `plugins.ppl.summaries.max_windows_per_run` | `12` | Most windows one run computes. At least 1. |
| `plugins.ppl.summaries.max_concurrent_windows` | `4` | Most summary runs at once on a node; a run holds its slot for every window it writes. At least 1. |
| `plugins.ppl.summaries.window_timeout` | `5m` | How long one window may run before it fails with `window_timeout`. At least `1ms`. |
| `plugins.ppl.summaries.max_backfill_windows` | `1000` | Most windows a summary's `start_time` may be behind at create. At least 1. |

```bash
curl -sS -H 'Content-Type: application/json' \
-X PUT localhost:9200/_cluster/settings \
-d '{"persistent": {"plugins.ppl.summaries.max_windows_per_run": 6}}'
```
