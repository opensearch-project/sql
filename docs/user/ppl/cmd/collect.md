# collect

> **Experimental**: `collect` is experimental. Its syntax and result format may change in a later release.

The `collect` command writes the rows of the pipeline into a pre-existing destination index. It returns one row with the number of rows written instead of the rows themselves.

`collect` must be the last command of the query. It is refused anywhere else, including inside a subsearch such as `append [ ... ]`.

## Syntax

The `collect` command has the following syntax:

```syntax
collect index=<destination> [id=<field>[, <field>...]] [testmode=<boolean>]
```

## Parameters

The `collect` command supports the following parameters.

| Parameter | Required/Optional | Description |
| --- | --- | --- |
| `<destination>` | Required | The pre-existing index or alias to write rows to. `collect` never creates it. It must name one index or alias: wildcards, comma-separated lists, `_all` and names starting with `_` are refused. The name is resolved the way the write resolves it (aliases and date math), and a destination that resolves to a system or hidden index (dot-prefixed, `index.hidden: true`, or a registered system index) is refused. A data stream is not supported: its backing indices are hidden, so it is refused with that message. For an alias, only its write index is checked, since the write goes there; older indices behind a rollover alias may be write-blocked. If the user may not read the alias (`indices:admin/aliases/get`), every index behind it is checked. |
| `id` | Optional | One or more columns whose values determine the document `_id`. Rows with the same values get the same `_id`, so the later row overwrites the earlier one and re-running the same query does not add duplicates. Without `id`, every row gets an auto-generated `_id` and every run appends. The `_id` is a hash of the listed fields' values in the order listed, so `id=a,b` and `id=b,a` produce different ids. Values keep their type: the number `1` and the string `"1"` give different ids, and so do decimals of different scale (`1.10` and `1.1`). Avoid `id` over decimals. Each `id` field must be a column of the rows `collect` receives: an object member such as ``id=`h`.`ts` `` is one when the query has no `fields` command, but not after `fields h, a`. Rows where every `id` field is null are not supported: such a row fails the query with `400`, because those rows would all get the same id. The check runs row by row while writing, so it can fail after earlier batches (1,000 rows each, or fewer when that reaches about 5 MB) were written: those rows stay, and the error gives `rows_written`. Filter them with `where isnotnull(a)` or give them a value with `fillnull`. A null in only some of the `id` fields is allowed. Metadata columns such as `_id` are not written, but they are accepted as `id` fields. |
| `testmode` | Optional | When `true`, nothing is written: the query runs the same checks as a write on the destination and the input (the destination exists, is not a system or hidden index, is not an alias without a write index, and has no index write block, and the `id` fields are columns of the input) and returns the rows that would be written. A cluster-wide block (`cluster.blocks.read_only`, `cluster.blocks.read_only_allow_delete`) is not checked: `testmode` returns the preview and the write fails with `403`. Rows whose columns are all null are left out, as the write skips them. An input the planner proves empty (`head 0`, `where 1=0`, also followed by other commands such as `eval`, `sort`, `stats ... by`, `expand` or `mvexpand`) writes nothing and returns `[[0, 0]]`; `testmode` returns no rows. Such a query sends no write, so a user without write permission on the destination also gets `[[0, 0]]` (the setting and block checks still run). The preview does not check for rows whose `id` fields are all null, which the write refuses; find them with `where isnull(a)` before writing. The preview is capped by `plugins.query.size_limit` (10,000 rows by default); the write itself is not capped. `testmode` does not check write permission: a user without write permission on the destination gets the preview, and the write fails with `403`. Default is `false`. Any value other than `true` or `false` is a syntax error. |

Each parameter may be given once. A repeated parameter is a syntax error.

## Result

On success the result is a single row:

| Column | Description |
| --- | --- |
| `rows_written` | Number of rows the cluster accepted as index operations. Rows whose columns are all null are skipped and not counted. With `id`, a row that overwrites an existing document, or another row of the same run, still counts. A re-run reports the same number while the index grows by less. |
| `rows_failed` | Always `0` on success: any rejected row fails the whole query (see below). |

## Failures

A missing destination, a destination that is not an index, a refused system or hidden index, or an `id` field that is not a column of the input fails the query with `400` before anything is written. A destination with a write block (`index.blocks.write`, `index.blocks.read_only` or `index.blocks.read_only_allow_delete`) also fails before anything is written, with the error OpenSearch returns for an index request to a blocked index: a `ClusterBlockException` with status `403`, or `429` for `index.blocks.read_only_allow_delete`, and a message such as `index [d] blocked by: [FORBIDDEN/8/index write (api)];`.

If the destination rejects any row (for example a mapping conflict, a strict mapping, a block set while the query runs, a closed index, the total-fields limit, a missing write permission, or a destination deleted while the query runs, which gives `404`), the query fails. The error has the status of the first rejected row (for example `400` for a mapping conflict, `403` for a missing permission or a write block). Its message gives `rows_written=<n>` (rows written before the failure), `rows_failed=<n>` (rows rejected in the failing bulk request) and the first rejection reason.

If the whole write request fails, for example because of a cluster-wide block or a rejection of the whole request, the query fails with that error's status (`404` for a missing index, `403` or `429` for a block). If earlier batches were written, the error's `reason` ends with `; collect stopped after rows_written=<n>; those rows stay in the destination.` A failure before the first batch is sent writes nothing and comes back without that suffix. OpenSearch errors are returned as OpenSearch returns them for a plain request, with their own type and status (for example `ClusterBlockException`, `IndexNotFoundException`, `OpenSearchRejectedExecutionException`) and without the `java.sql.SQLException` prefix, also when they carry the count. This holds for every PPL query, not only `collect`. A failed search, whose own message is `all shards failed`, keeps its type and status, and its shards' root causes are appended to the message. Other exceptions raised inside the query engine keep the prefix and `RuntimeException`. A query that runs out of memory part-way through (`plugins.query.memory_limit`) fails with `500` and its own message, which gives `rows_written=<n>` at its end.

A cancelled query (for example with `POST _tasks/_cancel`) stops writing and fails with `500` and `TaskCancelledException`. The status is the same as for any cancelled PPL query; the type differs, since a plain query reports `OpenSearchStatusException: all shards failed`. If earlier batches were written, its message gives `rows_written=<n>`; rows read but not yet sent in a batch are not written.

Rows written before the failure stay in the destination: `collect` does not roll back. With `id`, re-running the query after fixing the cause overwrites those rows instead of duplicating them.

Rejections because the cluster is overloaded (HTTP 429) are retried with exponential backoff, both when single rows are rejected and when the whole bulk request is rejected (a full write queue or indexing pressure, `rejected_execution_exception`). Both kinds share one budget: the retries of a batch wait at most 5 seconds in total. The wait happens on the query's worker thread. A rejected row without `id` is resent with the `_id` its first attempt got and op type `create`, so it goes to the same shard and a resend cannot write it twice. If the cluster is still rejecting writes after the retries, the query fails with `429`. Other `429` errors, such as an `index.blocks.read_only_allow_delete` block set while the query runs, are not retried and fail at once.

## Value conversion

- Timestamps are written as ISO-8601 UTC strings (`2026-11-23T10:00:00Z`), which a `date` field accepts with its default format. Dates are written as `2026-11-23`. A destination date field with a custom `format` (for example `yyyy/MM/dd`) rejects these unless its format also accepts ISO-8601, such as `strict_date_optional_time||yyyy/MM/dd`. `collect` does not read the destination's `format`.
- `ip` values are written as strings, `geo_point` values as `{"lat": ..., "lon": ...}`, binary values as base64, and intervals as ISO-8601 durations or periods in the interval's own unit (`INTERVAL 5 MINUTE` is `PT5M`, `INTERVAL 2 DAY` is `P2D`, `INTERVAL 1 MONTH` is `P1M`). Map `interval` values to a `keyword` field.
- Object and `nested` fields are written once, as the object (or array of objects), not also as dotted keys, also after `rename h as k`. A dotted column the query computes next to its object is written into the object: ``eval `h.x` = ...`` then `fields h, h.x` adds a new member `x`, and `fillnull with 0 in h.n` then `fields h, h.n` replaces the object's own member `n`. `eval` cannot recompute a member the object already has: PPL fails such a query with `Field [h] not found`. When the column before the dot is not an object (`host.sub` next to a keyword `host`), the column is written under its dotted name and the destination's mapping decides; a keyword `host` rejects it with `400`.
- Timestamps inside objects are written in ISO-8601 like top-level ones, also when the object is selected alone (`fields h`), renamed or copied (`eval k = h`), computed from source objects (`coalesce(h, g)`), or an element of a `nested` field after `expand`. A multi-valued date field is written as an array of ISO-8601 strings, and so is `array(ts)`. `stats list(ts)` and `stats values(ts)` return their values as strings, so their elements are written as ISO-8601 timestamps only into a destination field mapped as `date` or `date_nanos`; into an unmapped field they are written as PPL strings (`2026-11-23 10:00:00`), which dynamic mapping makes `text`. A multi-valued field inside `array()` or `list()` arrives as the text of its list (`[2026-11-23 10:00:00, ...]`), as in a plain PPL query, and is written as that text. `json_object` builds a JSON string, which is written as that string. Timestamps in nested arrays (`array(array(ts))`) are written in ISO-8601 too, but `testmode` fails for such a column, as a plain PPL query does (`unsupported object class ...ArrayImpl`). Intervals inside objects or arrays are ISO-8601 durations, like top-level ones (`array(i, i)` is `["PT5M", "PT5M"]`). `time` values are written as text (`"10:00:00"`). With `plugins.calcite.pushdown.enabled=false`, a multi-valued date field arrives as the text of its list, as in a plain query, and is written as that text.
- Columns are written under the names the query gives them: after `rename x as y` the field is `y`.
- `NaN` is written as the string `"NaN"`, which makes a dynamically mapped destination field `text` and is rejected by a `double` field. `testmode` shows `null` for it, as a plain query does. A number that does not fit the type OpenSearch infers (for example `eval n = pow(10, 300)` in a dynamic index) is rejected by the destination. Map such fields explicitly.
- Metadata columns (`_id`, `_index`, ...) are not written: `fields _id, x` writes only `x`.

## Permissions

The user running `collect` needs read permission on the source, the `indices:data/write/bulk` cluster permission, write permission on the destination (the tests grant `indices:data/write/bulk*`, `indices:data/write/index` and `indices:admin/mapping/put`), and `indices:admin/mappings/get` and `indices:monitor/settings/get` on the destination (used to check it before writing). Write commands can be turned off for the whole cluster with the `plugins.ppl.write_commands.enable` setting (see [settings](../admin/settings.md)). When it is `false`, `collect`, `collect ... testmode=true` and `explain` of a `collect` query are refused with `400`, and the message naming the setting is in both `reason` and `details`.

`collect` reads the source as the calling user, so document-level and field-level security on the source decide what is written: rows the user cannot see are not written, fields hidden from the user are absent from the written documents, and masked fields are written masked. A masked `ip` field is left out of the written document, because its masked value is not a valid IP address and reads as null. Security on the source does not carry over to the destination: anyone who can read the destination sees every row and field the writing user could see.

## Example 1: Write a summary with an idempotent id

The following query counts errors per host and writes one document per host. Running it again overwrites the same documents:

```ppl ignore
source=otellogs
| where severityText = 'ERROR'
| stats count() as errors by `resource.attributes.host.name`
| collect index=errors_by_host id=`resource.attributes.host.name`
```

The query returns one row:

```text
fetched rows / total rows = 1/1
+--------------+-------------+
| rows_written | rows_failed |
|--------------+-------------|
| 3            | 0           |
+--------------+-------------+
```

## Example 2: Dry run with testmode

The following query previews the rows that would be written, without writing them:

```ppl ignore
source=otellogs
| where severityText = 'ERROR'
| fields severityText, body
| collect index=errors_summary testmode=true
```

## Limitations

- The destination index must already exist. `testmode` does not check whether it is closed or whether the user may write to it: a closed destination passes `testmode` and fails the write with `400`, and a destination the user cannot write to fails the write with `403`.
- Writes are not refreshed. A `source=<destination>` query right after `collect` can miss the new rows until the index refreshes (by default within one second), or until you call `_refresh`.
- The request is synchronous: the query returns after the last row is written. Large inputs hold the request open for the whole write (about 6 to 8 seconds for 300,000 two-column rows on one node).
- `rows_written` is the number of rows accepted as index operations, not the number of documents added (see Result).
- A failure partway through, or a node failure, leaves the rows written so far in the destination.
- `collect` is not covered by the doctest harness, because its examples need a pre-existing destination index. `CalcitePPLCollectIT` tests it end to end.
