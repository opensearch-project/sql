# Endpoint  

## Introduction  

To send query request to PPL plugin, you MUST use HTTP POST request. POST request doesn't have length limitation and allows for other parameters passed to plugin for other functionality such as prepared statement. And also the explain endpoint is used very often for query translation and troubleshooting.
## POST  

### Description  

You can send HTTP POST request to endpoint **/_plugins/_ppl** with your query in request body.

When the SQL worker thread pools on the node are full, the query fails with `429` and the message `thread pool is saturated; retry later`. Retry the query later.
### Example  
  
```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl \
-d '{"query" : "source=accounts | fields firstname, lastname"}'
```
  
Expected output:
  
```json
{
  "schema": [
    {
      "name": "firstname",
      "type": "string"
    },
    {
      "name": "lastname",
      "type": "string"
    }
  ],
  "datarows": [
    [
      "Amber",
      "Duke"
    ],
    [
      "Hattie",
      "Bond"
    ],
    [
      "Nanette",
      "Bates"
    ],
    [
      "Dale",
      "Adams"
    ]
  ],
  "total": 4,
  "size": 4
}
```
  
## Explain  

### Description  

You can send HTTP explain request to endpoint **/_plugins/_ppl/_explain** with your query in request body to understand the execution plan for the PPL query. The explain endpoint is useful when user want to get insight how the query is executed in the engine.
### Description  

To translate your query, send it to explain endpoint. The explain output is OpenSearch domain specific language (DSL) in JSON format. You can just copy and paste it to your console to run it against OpenSearch directly.
Explain API supports various mode: `standard` (the default format), `simple`, `extended`, `cost`.
And the explain output could be shown in different formats: `json` (the default format), `yaml`
### Example 1 default (standard) format  

Explain query
  
```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl/_explain \
-d '{"query" : "source=state_country | where age>30"}'
```
  
Expected output:
  
```json
{
  "calcite": {
    "logical": "LogicalSystemLimit(fetch=[10000], type=[QUERY_SIZE_LIMIT])\n  LogicalProject(name=[$0], country=[$1], state=[$2], month=[$3], year=[$4], age=[$5])\n    LogicalFilter(condition=[>($5, 30)])\n      CalciteLogicalIndexScan(table=[[OpenSearch, state_country]])\n",
    "physical": "CalciteEnumerableIndexScan(table=[[OpenSearch, state_country]], PushDownContext=[[PROJECT->[name, country, state, month, year, age], FILTER->>($5, 30), LIMIT->10000], OpenSearchRequestBuilder(sourceBuilder={\"from\":0,\"size\":10000,\"timeout\":\"1m\",\"query\":{\"range\":{\"age\":{\"from\":30,\"to\":null,\"include_lower\":false,\"include_upper\":true,\"boost\":1.0}}},\"_source\":{\"includes\":[\"name\",\"country\",\"state\",\"month\",\"year\",\"age\"]}}, requestedTotalSize=10000, pageSize=null, startFrom=0)])\n"
  }
}

```
  
### Example 2 simple mode  

Explain query
  
```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl/_explain?mode=simple \
-d '{"query" : "source=state_country | where age>30"}'
```
  
Expected output:
  
```json
{
  "calcite": {
    "logical": "LogicalSystemLimit\n  LogicalProject\n    LogicalFilter\n      CalciteLogicalIndexScan\n"
  }
}
```
  
### Example 3 extended mode

Explain query
  
```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl/_explain?mode=extended \
-d '{"query" : "source=state_country | head 10 | where age>30"}'
```
  
Expected output:
  
```json
{
  "calcite": {
    "logical": "LogicalSystemLimit(fetch=[10000], type=[QUERY_SIZE_LIMIT])\n  LogicalProject(name=[$0], country=[$1], state=[$2], month=[$3], year=[$4], age=[$5])\n    LogicalFilter(condition=[>($5, 30)])\n      LogicalSort(fetch=[10])\n        CalciteLogicalIndexScan(table=[[OpenSearch, state_country]])\n",
    "physical": "EnumerableLimit(fetch=[10000])\n  EnumerableCalc(expr#0..5=[{inputs}], expr#6=[30], expr#7=[>($t5, $t6)], proj#0..5=[{exprs}], $condition=[$t7])\n    CalciteEnumerableIndexScan(table=[[OpenSearch, state_country]], PushDownContext=[[PROJECT->[name, country, state, month, year, age], LIMIT->10], OpenSearchRequestBuilder(sourceBuilder={\"from\":0,\"size\":10,\"timeout\":\"1m\",\"_source\":{\"includes\":[\"name\",\"country\",\"state\",\"month\",\"year\",\"age\"]}}, requestedTotalSize=10, pageSize=null, startFrom=0)])\n",
    "extended": "public org.apache.calcite.linq4j.Enumerable bind(final org.apache.calcite.DataContext root) {\n  final org.opensearch.sql.opensearch.storage.scan.CalciteEnumerableIndexScan v1stashed = (org.opensearch.sql.opensearch.storage.scan.CalciteEnumerableIndexScan) root.get(\"v1stashed\");\n  final org.apache.calcite.linq4j.Enumerable _inputEnumerable = v1stashed.scan();\n  final org.apache.calcite.linq4j.AbstractEnumerable child = new org.apache.calcite.linq4j.AbstractEnumerable(){\n    public org.apache.calcite.linq4j.Enumerator enumerator() {\n      return new org.apache.calcite.linq4j.Enumerator(){\n          public final org.apache.calcite.linq4j.Enumerator inputEnumerator = _inputEnumerable.enumerator();\n          public void reset() {\n            inputEnumerator.reset();\n          }\n\n          public boolean moveNext() {\n            while (inputEnumerator.moveNext()) {\n              final Long input_value = (Long) ((Object[]) inputEnumerator.current())[5];\n              final Boolean binary_call_value = input_value == null ? null : Boolean.valueOf(input_value.longValue() > (long) 30);\n              if (binary_call_value != null && org.apache.calcite.runtime.SqlFunctions.toBoolean(binary_call_value)) {\n                return true;\n              }\n            }\n            return false;\n          }\n\n          public void close() {\n            inputEnumerator.close();\n          }\n\n          public Object current() {\n            final Object[] current = (Object[]) inputEnumerator.current();\n            final Object input_value = current[0];\n            final Object input_value0 = current[1];\n            final Object input_value1 = current[2];\n            final Object input_value2 = current[3];\n            final Object input_value3 = current[4];\n            final Object input_value4 = current[5];\n            return new Object[] {\n                input_value,\n                input_value0,\n                input_value1,\n                input_value2,\n                input_value3,\n                input_value4};\n          }\n\n        };\n    }\n\n  };\n  return child.take(10000);\n}\n\n\npublic Class getElementType() {\n  return java.lang.Object[].class;\n}\n\n\n"
  }
}
```
  
### Example 4 YAML format (experimental)  

   YAML explain output is an experimental feature and not intended for
   production use. The interface and output may change without notice.
Return Explain response in `yaml` format.
Explain query
  
```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl/_explain?format=yaml \
-d '{"query" : "source=state_country | where age>30"}'
```
  
Expected output:
  
```yaml
calcite:
  logical: |
    LogicalSystemLimit(fetch=[10000], type=[QUERY_SIZE_LIMIT])
      LogicalProject(name=[$0], country=[$1], state=[$2], month=[$3], year=[$4], age=[$5])
        LogicalFilter(condition=[>($5, 30)])
          CalciteLogicalIndexScan(table=[[OpenSearch, state_country]])
  physical: |
    CalciteEnumerableIndexScan(table=[[OpenSearch, state_country]], PushDownContext=[[PROJECT->[name, country, state, month, year, age], FILTER->>($5, 30), LIMIT->10000], OpenSearchRequestBuilder(sourceBuilder={"from":0,"size":10000,"timeout":"1m","query":{"range":{"age":{"from":30,"to":null,"include_lower":false,"include_upper":true,"boost":1.0}}},"_source":{"includes":["name","country","state","month","year","age"]}}, requestedTotalSize=10000, pageSize=null, startFrom=0)])
```
## Analyze (Experimental)

You can enable analysis on the PPL endpoint to capture query execution details including per-phase timings, logical and physical plans, and optimization recommendations. Analysis is returned only for regular query execution (not explain) and only when using the default `format=jdbc`.

### Example

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
  -X POST localhost:9200/_plugins/_ppl \
  -d '{
        "query": "source=test_data | where bytes_sent < 30 | eval full_trip =  client_city + \" \" + client_country | fields full_trip",
        "analyze": true
      }'
```

Expected output (trimmed):

```json
{
  "logicalPlan": [
    "LogicalSystemLimit(fetch=[10000], type=[QUERY_SIZE_LIMIT]): rowcount = 5000.0, cumulative cost = {645000.0 rows, 95000.0 cpu, 0.0 io}, id = 15952",
    "LogicalProject(full_trip=[||(||($22, ' '), $59)]): rowcount = 5000.0, cumulative cost = {640000.0 rows, 15000.0 cpu, 0.0 io}, id = 15951",
    "LogicalFilter(condition=[<($50, 30)]): rowcount = 5000.0, cumulative cost = {635000.0 rows, 10000.0 cpu, 0.0 io}, id = 15949",
    "CalciteLogicalIndexScan(table=[[OpenSearch, test_data]]): rowcount = 10000.0, cumulative cost = {630000.0 rows, 0.0 cpu, 0.0 io}, id = 15948"
  ],
  "physicalPlan": [
    "EnumerableCalc(expr#0..1=[{inputs}], expr#2=[' '], expr#3=[||($t0, $t2)], expr#4=[||($t3, $t1)], full_trip=[$t4]): rowcount = 5000.0, cumulative cost = {13998.2 rows, 30000.0 cpu, 0.0 io}, id = 16035",
    "CalciteEnumerableIndexScan(table=[[OpenSearch, test_data]], PushDownContext=[[PROJECT->[client_city, bytes_sent, client_country], FILTER-><($1, 30), LIMIT->10000, PROJECT->[client_city, client_country]], OpenSearchRequestBuilder(sourceBuilder={\"from\":0,\"size\":10000,\"timeout\":\"1m\",\"query\":{\"range\":{\"bytes_sent\":{\"from\":null,\"to\":30,\"include_lower\":true,\"include_upper\":false,\"boost\":1.0}}},\"_source\":{\"includes\":[\"client_city\",\"client_country\"]}}, requestedTotalSize=10000, pageSize=null, startFrom=0)]): rowcount = 5000.0, cumulative cost = {8998.2 rows, 0.0 cpu, 0.0 io}, id = 16027"
  ],
  "profile": {
    "summary": {
      "total_time_ms": 40.85
    },
    "phases": {
      "analyze": {
        "time_ms": 4.52
      },
      "optimize": {
        "time_ms": 20.04
      },
      "execute": {
        "time_ms": 16.17
      },
      "format": {
        "time_ms": 0.0
      }
    },
    "plan": {
      "node": "EnumerableCalc",
      "time_ms": 14.4,
      "rows": 0,
      "children": [
        {
          "node": "CalciteEnumerableIndexScan",
          "time_ms": 14.19,
          "rows": 0
        }
      ]
    },
    "thread_pool": "sql-worker"
  },
  "recommendations": [
    {
      "severity": "INFO",
      "rule": "Bottleneck Stage",
      "message": "CalciteEnumerableIndexScan took 14.19 ms (88% of execution)",
      "affected_node": "CalciteEnumerableIndexScan"
    }
  ],
  "schema": [
    {
      "name": "full_trip",
      "type": "STRING"
    }
  ],
  "datarows": [],
  "total": 0,
  "size": 0
}
```

### Response fields

| Field | Type | Description |
|-------|------|-------------|
| `logicalPlan` | Array | Calcite logical plan nodes (top-down). |
| `physicalPlan` | Array | Calcite physical plan nodes after optimization. |
| `recommendations` | Array | Optimization suggestions generated from the execution profile. |
| `profile` | Object | Per-phase timing breakdown (same format as the profile endpoint). |
| `schema` | Array | Column names and types of the query result. |
| `datarows` | Array | Query result rows. |
| `total` | Integer | Total number of result rows. |
| `size` | Integer | Number of result rows returned. |


### Rules For Recommendations
| Rule | Severity | Trigger | Default threshold | Suggestion |
|------|----------|---------------|-------------------|------------|
| Ineffective Filter | WARNING | An in-memory filter operator passes through nearly all of its input rows (`rows_out / rows_in`). | ratio > 0.95 | Consider removing the filter or making it more selective. |
| Join Row Explosion | WARNING / CRITICAL | A join produces far more rows than its combined inputs (`rows_out / rows_in`). | ratio > 5 (WARNING); ≥ 20 (CRITICAL) | Add filters to the subqueries before the join to reduce rows. |
| Expensive Sort | WARNING | A sort (including a limit-fused top-N) runs in-memory over a large input and consumes a large share of execution time. | self-time > 20% of execute and input rows > 50,000 | Filter or limit rows before sorting (e.g. add `head` or a `where`). |
| Bottleneck Stage | INFO | A single operator's self-time dominates total execution time. | self-time > 75% of execute | — |
| Optimize Phase Dominates | INFO | Query planning takes longer than execution. | optimize > execute **and** optimize > 75 ms | — |


### Notes
- Analyze output is only returned when the query finishes successfully.
- Analyze requires the Calcite engine to be enabled (`plugins.calcite.enabled=true`).
- The `profile` section uses the same format as the `profile` endpoint.
- In rule calculation: `rows_in` is the sum of an operator's child row counts; self-time is an operator's own duration (`time_ms − max(child time_ms)`), since profile `time_ms` is cumulative
  wall-time.


## Profile (Experimental) (Deprecated)

You can enable profiling on the PPL endpoint to capture per-stage timings in milliseconds. Profiling is returned only for regular query execution (not explain) and only when using the default `format=jdbc`.

### Example

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
  -X POST localhost:9200/_plugins/_ppl \
  -d '{
        "profile": true,
        "query" : "source=accounts | fields firstname, lastname"
      }'
```

Expected output (trimmed):

```json
{
   "profile": {
      "summary": {
         "total_time_ms": 33.34
      },
      "phases": {
         "analyze": { "time_ms": 8.68 },
         "optimize": { "time_ms": 18.2 },
         "execute": { "time_ms": 4.87 },
         "format": { "time_ms": 0.05 }
      },
      "plan": {
         "node": "EnumerableCalc",
         "time_ms": 4.82,
         "rows": 2,
         "children": [
            { "node": "CalciteEnumerableIndexScan", "time_ms": 4.12, "rows": 2 }
         ]
      },
      "thread_pool": "sql-worker"
   }
}
```

### Notes

- Profile output is only returned when the query finishes successfully.
- Profiling runs only when Calcite is enabled.
- Plan node names use Calcite physical operator names (for example, `EnumerableCalc` or `CalciteEnumerableIndexScan`).
- Plan `time_ms` is inclusive of child operators and represents wall-clock time; overlapping work can make summed plan times exceed `summary.total_time_ms`.
- Scan nodes reflect operator wall-clock time; background prefetch can make scan time smaller than total request latency.
- `thread_pool` indicates which thread pool executed the query. Possible values are `sql-worker` (default, pushdown-only queries) and `sql-complex-worker` (queries requiring in-memory evaluation such as scripted fields).

## Highlight

You can add a `highlight` parameter to the PPL request body to enable search-result highlighting. This parameter follows the same semantics as the [OpenSearch highlight API](https://docs.opensearch.org/latest/search-plugins/searching-data/highlight/). When enabled, the response includes a `_highlight` column in `schema` and `datarows` containing matching fragments with the specified tags. Each `_highlight` value in a datarow is an object whose keys are field names and whose values are arrays of highlight fragments for the corresponding row.

Two formats are supported:

### Simple array format

Pass a JSON array of field names or wildcards. Use `["*"]` to highlight all fields that match the search query.

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
  -X POST localhost:9200/_plugins/_ppl \
  -d '{
        "query": "source=accounts \"Holmes\"",
        "highlight": ["*"]
      }'
```

### Object format (OpenSearch Dashboards)

Pass a JSON object with `fields`, `pre_tags`, `post_tags`, and `fragment_size`. This is the format used by OpenSearch Dashboards.

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
  -X POST localhost:9200/_plugins/_ppl \
  -d '{
        "query": "source=accounts \"Holmes\"",
        "highlight": {
          "pre_tags": ["@opensearch-dashboards-highlighted-field@"],
          "post_tags": ["@/opensearch-dashboards-highlighted-field@"],
          "fields": {"*": {}},
          "fragment_size": 2147483647
        }
      }'
```

Expected output (trimmed):

```json
{
  "schema": [
    { "name": "account_number", "type": "bigint" },
    { "name": "firstname", "type": "string" },
    { "name": "lastname", "type": "string" },
    { "name": "_highlight", "type": "struct" }
  ],
  "datarows": [
    [578, "Holmes", "Mcknight", {
      "firstname": ["@opensearch-dashboards-highlighted-field@Holmes@/opensearch-dashboards-highlighted-field@"],
      "firstname.keyword": ["@opensearch-dashboards-highlighted-field@Holmes@/opensearch-dashboards-highlighted-field@"]
    }],
    [828, "Blanche", "Holmes", {
      "lastname": ["@opensearch-dashboards-highlighted-field@Holmes@/opensearch-dashboards-highlighted-field@"],
      "lastname.keyword": ["@opensearch-dashboards-highlighted-field@Holmes@/opensearch-dashboards-highlighted-field@"]
    }],
    [1, "Amber", "Duke", {
      "address": ["880 @opensearch-dashboards-highlighted-field@Holmes@/opensearch-dashboards-highlighted-field@ Lane"]
    }]
  ],
  "total": 3,
  "size": 3
}
```

### Parameters (object format)

| Parameter       | Type            | Required | Description                                                                                                  |
|-----------------|-----------------|----------|--------------------------------------------------------------------------------------------------------------|
| `fields`        | Object          | Yes      | An object whose keys are field names or wildcards to highlight. Each value is an object of per-field options (see Notes). Use `{}` for defaults. Example: `{"*": {}}` or `{"title": {"fragment_size": 200}}`. |
| `pre_tags`      | Array of string | No       | Tags inserted before highlighted tokens. Defaults to `<em>`.                                                 |
| `post_tags`     | Array of string | No       | Tags inserted after highlighted tokens. Defaults to `</em>`.                                                 |
| `fragment_size` | Integer         | No       | Maximum character size of a highlight fragment. Defaults to `100`.                                            |

### Limits

| Constraint | Max value | Description |
|---|---|---|
| Highlight fields | 100 | Maximum number of fields in the `highlight` array or `fields` object. |
| Pre/post tags | 10 | Maximum number of entries in each `pre_tags` or `post_tags` array. |
| Fragment size | > 0 | Must be a positive integer. |

Exceeding these limits returns an error.

### Notes

- Highlighting requires a search term in the PPL statement (e.g. `source=accounts "Holmes"`). Without a search term (e.g. just `source=accounts`), the `_highlight` values in datarows will be empty objects.
- The `_highlight` column appears in `schema` and `datarows` as a regular column. Each `_highlight` value is an object whose keys are field names and whose values are arrays of highlight fragments.
- In the simple array format, `["*"]` highlights all fields. Specific field names like `["firstname", "lastname"]` scope highlighting to those fields only.
- In the object format, each key in the `fields` object is a field name or wildcard. Each value is an object of per-field highlight options. Supported per-field options: `fragment_size`, `number_of_fragments`, `type` (`plain`, `unified`, `fvh`), `pre_tags`, `post_tags`, `require_field_match`, `no_match_size`, `order`. Use `{}` for defaults. Example: `{"title": {"fragment_size": 200}, "body": {"type": "plain"}}`.
- Highlights may include fields that are not explicitly projected in the other columns. For example, using `{"*": {}}` highlights all fields that matched the search query, including fields not selected by `| fields`. In the example above, the `address` field appears in `_highlight` because it contains a match ("880 Holmes Lane") even though only `account_number`, `firstname`, and `lastname` are projected as separate columns.

## Grammar (Experimental)

### Description

You can send an HTTP GET request to endpoint **/_plugins/_ppl/_grammar** to fetch serialized PPL grammar metadata used by autocomplete clients.

### Example

```bash ppl ignore
curl -sS -X GET localhost:9200/_plugins/_ppl/_grammar
```

Expected output (trimmed):

```json
{
  "bundleVersion": "1.0",
  "antlrVersion": "4.13.2",
  "grammarHash": "sha256:...",
  "startRuleIndex": 0,
  "lexerSerializedATN": [4, ...],
  "parserSerializedATN": [4, ...],
  "lexerRuleNames": ["SEARCH", "..."],
  "parserRuleNames": ["root", "..."],
  "literalNames": [null, "'SEARCH'", "..."],
  "symbolicNames": [null, "SEARCH", "..."],
  "tokenDictionary": {"PIPE": 196, "...": 0},
  "ignoredTokens": [472, 473, "..."],
  "rulesToVisit": [200, 201, "..."]
}
```

## Include Metadata

### Description

You can add an `include_metadata` parameter to control whether metadata fields (`_id`, `_index`, `_score`, `_maxscore`, `_sort`, `_routing`) are returned. This parameter can be specified either as a URL parameter or in the request body JSON.

It applies whenever a query returns all columns, which happens in two cases: an explicit `source=... | fields *`, or a query with no `fields` clause at all (such as `source=... | head 1`), where an all-columns projection is added implicitly. It does not affect explicitly listed fields.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `include_metadata` | boolean | `false` | When `true`, metadata fields are returned alongside data fields for all-columns selections. When `false` (default), they are excluded. Can be specified as a URL parameter or in the request body JSON. |

### Behavior

- **Default behavior (`include_metadata=false`)**: all-columns selections return only data fields; the metadata fields listed above are excluded.
- **With `include_metadata=true`**: all-columns selections return both data fields and all six metadata fields.
- **Queries with no `fields` clause**: also affected, because an all-columns projection is added implicitly. For example, `source=accounts | head 1` returns metadata fields when the parameter is `true`.
- **Explicit field selection**: not affected. `fields _id, firstname` returns `_id` regardless of the `include_metadata` setting.
- **Aggregations**: not affected; aggregation results never contain metadata fields.

### Example 1: Include metadata fields (URL parameter)

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
-X POST "localhost:9200/_plugins/_ppl?include_metadata=true" \
-d '{"query" : "source=accounts | fields * | head 1"}'
```

This produces the same result as Example 2 below.

### Example 2: Include metadata fields (request body)

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl \
-d '{"query" : "source=accounts | fields * | head 1", "include_metadata": true}'
```

Expected output (metadata fields included):

```json
{
  "schema": [
    {
      "name": "account_number",
      "type": "bigint"
    },
    {
      "name": "firstname",
      "type": "string"
    },
    {
      "name": "address",
      "type": "string"
    },
    {
      "name": "balance",
      "type": "bigint"
    },
    {
      "name": "gender",
      "type": "string"
    },
    {
      "name": "city",
      "type": "string"
    },
    {
      "name": "employer",
      "type": "string"
    },
    {
      "name": "state",
      "type": "string"
    },
    {
      "name": "age",
      "type": "bigint"
    },
    {
      "name": "email",
      "type": "string"
    },
    {
      "name": "lastname",
      "type": "string"
    },
    {
      "name": "_id",
      "type": "string"
    },
    {
      "name": "_index",
      "type": "string"
    },
    {
      "name": "_score",
      "type": "float"
    },
    {
      "name": "_maxscore",
      "type": "float"
    },
    {
      "name": "_sort",
      "type": "bigint"
    },
    {
      "name": "_routing",
      "type": "string"
    }
  ],
  "datarows": [
    [
      1,
      "Amber",
      "880 Holmes Lane",
      39225,
      "M",
      "Brogan",
      "Pyrami",
      "IL",
      32,
      "amberduke@pyrami.com",
      "Duke",
      "<document id>",
      "accounts",
      1.0,
      1.0,
      -2,
      "<routing value>"
    ]
  ],
  "total": 1,
  "size": 1
}
```

`_id` and `_routing` are shown as placeholders: their values are generated per document and per cluster, so they differ on every run.

### Example 3: Explicit field selection (unaffected by include_metadata)

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
-X POST "localhost:9200/_plugins/_ppl?include_metadata=true" \
-d '{"query" : "source=accounts | fields firstname, lastname | head 1"}'
```

Expected output (only explicitly selected fields):

```json
{
  "schema": [
    {
      "name": "firstname",
      "type": "string"
    },
    {
      "name": "lastname",
      "type": "string"
    }
  ],
  "datarows": [
    [
      "Amber",
      "Duke"
    ]
  ],
  "total": 1,
  "size": 1
}
```

### Example 4: Explicit metadata field selection (works with the parameter off)

```bash ppl ignore
curl -sS -H 'Content-Type: application/json' \
-X POST "localhost:9200/_plugins/_ppl?include_metadata=false" \
-d '{"query" : "source=accounts | fields firstname, _id | head 1"}'
```

Expected output (the explicitly selected metadata field is returned even though `include_metadata` is `false`):

```json
{
  "schema": [
    {
      "name": "firstname",
      "type": "string"
    },
    {
      "name": "_id",
      "type": "string"
    }
  ],
  "datarows": [
    [
      "Amber",
      "<document id>"
    ]
  ],
  "total": 1,
  "size": 1
}
```

### Notes

- The `include_metadata` parameter applies only to selections that return all columns, either an explicit `fields *` or a query with no `fields` clause. It never adds fields to an explicitly listed selection.
- Explicitly selected metadata fields are always returned, regardless of this parameter. For example, `source=accounts | fields firstname, _id` returns `_id` whether `include_metadata` is `true`, `false`, or unset.
- The metadata fields are `_id`, `_index`, `_score`, `_maxscore`, `_sort` and `_routing`. All six are part of the index schema, so `include_metadata=true` returns all of them, not only `_id` and `_index`.
- `_score` is returned even when the query does not search (for example `source=accounts | fields *`); it only carries a meaningful relevance value for scoring queries such as `source=accounts "Holmes"`.
- Aggregation queries are not affected by this parameter, as they never include metadata fields in their results.
- The parameter can be specified as a URL parameter (`?include_metadata=true`) or in the request body JSON (`{"include_metadata": true}`).
- When both URL parameter and request body specify the parameter, the request body takes precedence.

## Async submit — `wait_for_completion_timeout` and `keep_alive`

### Description

`POST /_plugins/_ppl` accepts two optional body fields that let a client submit a long-running query and return before it finishes. If the query completes inside the configured wait, the response is identical to a synchronous PPL response. If the wait expires first, the response carries an opaque `id` and the client fetches the final result later via `GET /_plugins/_async_query/{id}`.

Results returned inline, including explain output and errors, are not retained. Retention applies only when the submit response returns an `id` for polling.

Parameters:

| Field | Type | Default | Limit | Description |
|---|---|---|---|---|
| `wait_for_completion_timeout` | time value string (e.g. `"5s"`, `"0"`) | `30s` when either async field is present | `0s` – `60s` (inclusive); values outside the range are rejected with `400`. | Maximum time the submit response will wait for the query to finish. For complex queries, the submit response may take slightly longer than this value. |
| `keep_alive` | time value string (e.g. `"5m"`) | `5m` | `> 0`, `≤ 24h`; values outside the range are rejected with `400`. | How long a terminal result is retained after completion. A subsequent GET on the id succeeds within this window and returns `404` afterwards, or as soon as the job is deleted. |

### Limitations

- Async submit is only available for standard PPL queries. The following request shapes always run synchronously and ignore `wait_for_completion_timeout` / `keep_alive`: the `/_plugins/_ppl/_explain` endpoint, requests with `"profile": true`, and non-JSON response formats (`format=csv`, `format=raw`, `format=viz`).
- Results are retained in memory on the owner node for the duration of `keep_alive`, unless the job is deleted first. Set it as low as practical for your polling cadence; the default is `5m`.
- Submitting an async query requires `cluster:admin/opensearch/ppl`; fetching requires `cluster:admin/opensearch/ql/async_query/result`; deleting requires `cluster:admin/opensearch/ql/async_query/delete`. Users on custom roles must be granted each action they use — a submit without the fetch grant produces an id that returns `403` on GET.
- When the security plugin is enabled, only the user who submitted a query can fetch or delete it; other users receive `403`.
- When the SQL worker thread pools on the node are full, the submit fails with `429`. If the query's id was already returned, GET reports it `FAILED` with the same error.

### Example

Submit a query with a wait budget large enough for completion. The response is the same shape as a synchronous PPL response — no `id`, no polling needed:

```bash ppl
curl -sS -H 'Content-Type: application/json' \
-X POST localhost:9200/_plugins/_ppl \
-d '{"query" : "source=accounts | stats count() as c", "wait_for_completion_timeout": "30s"}'
```

Expected output:

```json
{
  "schema": [
    {
      "name": "c",
      "type": "bigint"
    }
  ],
  "datarows": [
    [
      4
    ]
  ],
  "total": 1,
  "size": 1
}
```

If the query is still running when the wait expires, the response is:

```json
{
  "id": "<opaque-id>",
  "status": "RUNNING",
  "progress": {"fraction_done": 0.42},
  "schema": [{"name": "n", "type": "int"}],
  "datarows": [[0], [1], [2]],
  "total": 3,
  "size": 3
}
```

`schema`, `datarows`, and `total` hold the rows the query has produced so far. They are final rows in final order: each response is a complete view whose rows are a prefix of the final result, and a later response only adds rows, unless the query falls back to the legacy engine: then its rows are dropped and none are returned until it finishes. A step that must see all rows first (for example `eventstats`, `stats` without `by`, or a `sort` that cannot be pushed down to OpenSearch) returns rows only after it has read its whole input, and `timewrap` queries return none while running. A `stats` whose aggregation runs entirely in OpenSearch is the exception, alone or followed only by `eval`, `fields`, `where`, `sort` or `head`: until its result arrives, each response holds a running aggregation of some of the shards that have answered, and a later response replaces it. Those rows are not final. A running result is built at the next merge after a poll asks for one, so it can cover fewer shards than `progress.fraction_done` suggests. Only aggregations whose result does not depend on the merge order return a running result (see `plugins.query.async.batched_reduce_size`); their final result is the same as a synchronous query's, except that an integer `sum` or `avg` above 2^53 can differ in its last digits. A `stats count()` alone is answered from the hit count, so it returns no rows until it finishes. A `stats ... by` that reads its groups page by page returns each page's rows as they arrive, as a scan does. The exception is a `stats ... by span(field, interval)` with no other group, over a range of `field` that the query's filter bounds on both sides, with few enough buckets between the bounds to fit in one page, such as the histogram a dashboard draws for a time range: it runs as a single search, so each running response holds every bucket, counted over the shards that have answered so far. See `plugins.query.async.batched_reduce_size`. `GET` on a running job returns the same shape without `id`.

`progress.fraction_done` is a best-effort estimate of the work done, derived from the shards and pages the query's index scans have completed. It is always within `[0.0, 1.0]` and never decreases between polls. It stays below `1.0` while the job is `RUNNING`, is `1.0` once the job `SUCCEEDED`, and keeps its last running value when the job `FAILED`. Progress counts only index scans run by the Calcite engine: a query with no such scan reports `0.0` until it finishes, a query that falls back to the legacy engine keeps the value it reached before the fallback, and `graphlookup` traversals are not counted. On a remote cluster, a single-request search (such as `stats` without `by`) and each composite aggregation page report progress only when their response arrives, not per shard. Queries that finish inside the submit wait return the synchronous response, which has no `progress` field.

The client then polls `GET /_plugins/_async_query/{id}` until it returns a terminal status (`SUCCEEDED` or `FAILED`):

```
GET    /_plugins/_async_query/<id>
```

Both terminal states return HTTP `200`. The body shape differs by state:

- `SUCCEEDED` — a row-shaped response (`status`, `progress`, `schema`, `datarows`, `total`, `size`, and `warnings` when present) with the same schema and rows as the synchronous response, or the explain body when the submitted query starts with `explain`.
- `FAILED` — `status: "FAILED"`, `progress`, and an `error` object whose fields match the body a synchronous PPL request would have returned on the same failure. Typical fields: `type`, `reason`, `details`, `code`, `context.stage`, `location[]`, and `suggestion` when applicable. Example:

```
{
  "status": "FAILED",
  "progress": {"fraction_done": 0.0},
  "error": {
    "type": "IllegalArgumentException",
    "reason": "Field [nonexistent_field] not found.",
    "details": "Field [nonexistent_field] not found.",
    "code": "FIELD_NOT_FOUND",
    "context": {
      "stage": "analyzing",
      "stage_description": "Parsing and validating the query"
    },
    "location": ["while preparing and validating the query plan"]
  }
}
```

The GET HTTP status is `200` whenever the poll itself succeeds. `404` from GET means the id is unknown or has expired beyond `keep_alive`; `403` means the caller is not the job's owner.

To cancel a running query or discard a retained result, send `DELETE /_plugins/_async_query/{id}`. The job is removed, so a later GET or DELETE on the id returns `404`. A successful request returns `200` with the job's final status: `CANCELLED` if the query was still running, which also stops its execution, or the existing `SUCCEEDED` or `FAILED` status if it had already finished. An unknown, expired, or already-deleted id returns `404`.

```
DELETE /_plugins/_async_query/<id>
```

Example response for a query that was still running:

```json
{
  "status": "CANCELLED"
}
```
