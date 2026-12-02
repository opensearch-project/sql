.. highlight:: sh

===============
Plugin Settings
===============

.. rubric:: Table of contents

.. contents::
   :local:
   :depth: 1


Introduction
============

When OpenSearch bootstraps, SQL plugin will register a few settings in OpenSearch cluster settings. Most of the settings are able to change dynamically so you can control the behavior of SQL plugin without need to bounce your cluster. You can update the settings by sending requests to either ``_cluster/settings`` or ``_plugins/_query/settings`` endpoint, though the examples are sending to the latter.

plugins.sql.enabled
======================

Version
-------
1.0

Description
-----------

You can disable SQL plugin to reject all coming requests.

1. The default value is true.
2. This setting is node scope.
3. This setting can be updated dynamically.


Example 1
---------

You can update the setting with a new value like this.

SQL query::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.sql.enabled" : "false"
	  }
	}'

Result set::

	{
	  "acknowledged" : true,
	  "persistent" : { },
	  "transient" : {
	    "plugins" : {
	      "sql" : {
	        "enabled" : "false"
	      }
	    }
	  }
	}

Example 2
---------

Query result after the setting updated is like:

SQL query::

	>> curl -H 'Content-Type: application/json' -X POST localhost:9200/_plugins/_sql -d '{
	  "query" : "SELECT * FROM accounts"
	}'

Result set::

	{
	  "error" : {
	    "reason" : "Invalid SQL query",
	    "details" : "Either plugins.sql.enabled or rest.action.multi.allow_explicit_index setting is false",
	    "type" : "SQLFeatureDisabledException"
	  },
	  "status" : 400
	}

plugins.sql.slowlog
============================

Version
-------
1.0

Description
-----------

You can configure the time limit (seconds) for slow query which would be logged as 'Slow query: elapsed=xxx (ms)' in opensearch.log.

1. The default value is 2.
2. This setting is node scope.
3. This setting can be updated dynamically.


Example
-------

You can update the setting with a new value like this.

SQL query::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.slowlog" : "10"
	  }
	}'

Result set::

	{
	  "acknowledged" : true,
	  "persistent" : { },
	  "transient" : {
	    "plugins" : {
	      "query" : {
	        "slowlog" : "10"
	      }
	    }
	  }
	}

plugins.sql.cursor.keep_alive
================================

Version
-------
1.0

Description
-----------

User can set this value to indicate how long the cursor context should be kept open. Cursor contexts are resource heavy, and a lower value should be used if possible.

1. The default value is 1m.
2. This setting is node scope.
3. This setting can be updated dynamically.


Example
-------

You can update the setting with a new value like this.

SQL query::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.sql.cursor.keep_alive" : "5m"
	  }
	}'

Result set::

	{
	  "acknowledged" : true,
	  "persistent" : { },
	  "transient" : {
	    "plugins" : {
	      "sql" : {
	        "cursor" : {
	          "keep_alive" : "5m"
	        }
	      }
	    }
	  }
	}

plugins.query.size_limit
========================

Version
-------
1.0

Description
-----------

The new engine fetches a default size of index from OpenSearch set by this setting, the default value equals to max result window in index level (10000 by default). You can change the value to any value not greater than the max result window value in index level (`index.max_result_window`), here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.size_limit" : 500
	  }
	}'

Result set::

    {
      "acknowledged" : true,
      "persistent" : { },
      "transient" : {
        "plugins" : {
          "query" : {
            "size_limit" : "500"
          }
        }
      }
    }

plugins.query.pruning.enabled (Experimental)
============================================

Version
-------
3.9

Description
-----------

Prunes a wildcard index expression or an explicitly named data stream down to the concrete indices that can hold data in the query's time range, so fewer indices and shards are touched. A wildcard can match regular indices, data streams, or both. Pruning selects from the regular indices and the backing indices of each matched data stream. For an explicitly named data stream, it selects from that stream's backing indices. The primary use currently is to avoid exhausting the open point-in-time (PIT) context limit when a query would otherwise open a reader context over many indices. Enabled by default.

Pruning needs a time range to prune on. It takes one from either of two places:

1. A range on ``@timestamp``, ``timestamp``, or ``time`` in the query itself. Nothing to configure -- any query that filters on one of them is pruned.
2. The ``start_time`` and ``end_time`` request parameters described below, for a query whose range is not on ``@timestamp``, or whose client would rather state the window than have it inferred.

Anything else is left untouched, and any failure while probing the cluster falls back to querying the full expression. Weigh these limitations before turning it off:

1. An index whose shards are all unavailable is pruned rather than reported, because ``_field_caps`` does not surface per-index failures. Such a query returns fewer rows instead of an error.
2. Pruning fixes the list of index names, so an index created or deleted between pruning and PIT creation, by a rollover or retention policy for instance, is missed or fails the query. The interval between the two is short, so this is unlikely in practice.
3. An expression that matches an alias is never pruned, because a filtered alias contributes a filter and routing that are resolved from the expression itself and so would be silently dropped.
4. Pruning probes the cluster with the ``indices:admin/resolve/index`` and ``indices:data/read/field_caps*`` actions, both granted by the ``ppl_full_access`` role of the security plugin since 3.9. A principal lacking either permission falls back to querying the full expression silently, so pruning simply never takes effect.

Request-level time bounds
~~~~~~~~~~~~~~~~~~~~~~~~~

``start_time`` and ``end_time`` declare the window a request is asking about. Both are required, and both are inclusive. ``time_field`` names the field they constrain and defaults to ``@timestamp``; a caller querying an index pattern whose time field is named something else has to give it for request-level pruning to use that field.

Both accept these literals, whatever format the field itself is mapped with:

.. list-table::
   :header-rows: 1
   :widths: 34 66

   * - Literal
     - Example
   * - OpenSearch date math
     - ``now``, ``now-7d``, ``now-1d/d``
   * - ISO-8601 date and time, zone optional
     - ``2026-09-14T12:00:00.000Z``, ``2026-09-14T12:00:00+08:00``, ``2026-09-14T12:00:00``
   * - ISO-8601 date only
     - ``2026-09-14``
   * - Epoch **milliseconds**
     - ``1789329600000``
   * - Date and time separated by a space
     - ``2026-09-14 12:00:00.000``, ``2026-09-14 12:00:00``

Epoch seconds are not accepted -- a ten-digit number is read as milliseconds, so ``1789329600`` means January 1970. Anything else, malformed values included, is ignored rather than rejected, and nothing is pruned.

They select indices, not rows: an index wholly outside the window is not read. That happens whether or not the query filters on time, so send them only for a window the query's own ``where`` already restricts -- then every index dropped is one the clause had excluded anyway, and the answer is unchanged.

Only the outermost ``source=`` is narrowed. A ``join``'s other side, a subsearch's source, a ``multisearch`` dataset and a ``lookup``'s dimension table are left alone, because the client's own time filter is not known to constrain them -- narrowing one would drop indices nothing filtered, and so drop rows.

How they rank against the query's own time filters
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Three time ranges can reach one query. They do different jobs rather than competing for one:

.. list-table::
   :header-rows: 1
   :widths: 40 18 42

   * - Written as
     - Filters rows
     - Selects indices
   * - ``where`` on a time field
     - yes
     - only a range on ``@timestamp``, as above
   * - ``earliest=`` / ``latest=`` in the search command, always on ``@timestamp``
     - yes
     - no
   * - ``start_time`` / ``end_time``
     - no
     - yes

The two row filters combine: a query may carry both a ``where`` clause and ``earliest=``/``latest=``, and every one of them applies. Neither overrides the other.

The bounds never filter a row, so they have to cover at least what the row filters restrict. A query whose own range is **wider** than the bounds loses rows: the indices outside the bounds are not read, whatever the query text asked for.

Request body::

    {
      "query" : "source=logs-* | where `event_time` >= '2026-09-07 00:00:00.000' and `event_time` <= '2026-09-14 00:00:00.000' | stats count() by span(event_time, 1h)",
      "time_field" : "event_time",
      "start_time" : "2026-09-07 00:00:00.000",
      "end_time" : "2026-09-14 00:00:00.000"
    }


Disable it with::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.pruning.enabled" : false
	  }
	}'

Result set::

    {
      "acknowledged" : true,
      "persistent" : { },
      "transient" : {
        "plugins" : {
          "query" : {
            "pruning" : {
              "enabled" : "false"
            }
          }
        }
      }
    }

Settings:

1. The default value is true.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.query.max_expression_depth
==================================

Version
-------
3.8

Description
-----------

This setting bounds the maximum nesting depth of an expression while a query is parsed into its abstract syntax tree, keeping parsing bounded for very large or deeply nested expressions. A query exceeding the limit is rejected with a 400 error. The default value is 1000. Set it to 0 to disable the limit (unlimited). Here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.max_expression_depth" : 500
	  }
	}'

Result set::

    {
      "acknowledged" : true,
      "persistent" : { },
      "transient" : {
        "plugins" : {
          "query" : {
            "max_expression_depth" : "500"
          }
        }
      }
    }

plugins.query.deserialization.max_depth, max_refs, max_bytes
============================================================

Version
-------
3.9

Description
-----------

These settings bound the structure of the object graph that the SQL plugin deserializes, for expressions pushed down to data nodes as scripts and for pagination cursors. A payload exceeding any limit fails with ``Failed to deserialize expression code`` (or ``Failed to deserialize object`` for cursors), and the data node logs ``Deserialization filter rejected: depth=.., refs=.., bytes=..``. The class allowlist applied to the same payloads is not configurable.

1. ``plugins.query.deserialization.max_depth``: maximum nesting depth of the object graph. The default value is 150. Each level of expression nesting costs 3 to 4 levels, so the default admits about 45 levels of nesting.
2. ``plugins.query.deserialization.max_refs``: maximum number of object references. The default value is 10000.
3. ``plugins.query.deserialization.max_bytes``: maximum size of the serialized payload in bytes. The default value is 65536.

Raise ``max_refs`` and ``max_bytes`` if queries with very large ``IN`` lists or many conditions are rejected. Avoid raising ``max_depth`` far beyond the default: very deep payloads can exhaust the thread stack during deserialization. Here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.deserialization.max_refs" : 20000
	  }
	}'

Result set::

    {
      "acknowledged" : true,
      "persistent" : { },
      "transient" : {
        "plugins" : {
          "query" : {
            "deserialization" : {
              "max_refs" : "20000"
            }
          }
        }
      }
    }

Settings:

1. These settings are node scope.
2. These settings can be updated dynamically.

plugins.query.buckets
=====================

Version
-------
3.4

Description
-----------

This configuration indicates how many aggregation buckets will return in a single response. The default value equals to ``plugins.query.size_limit``.
You can change the value to any value not greater than the maximum number of aggregation buckets allowed in a single response (`search.max_buckets`), here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.buckets" : 1000
	  }
	}'

Result set::

    {
      "acknowledged" : true,
      "persistent" : { },
      "transient" : {
        "plugins" : {
          "query" : {
            "buckets" : "1000"
          }
        }
      }
    }

Limitations
-----------
The number of aggregation buckets is fixed to ``1000`` in v2. ``plugins.query.buckets`` can only effect the number of aggregation buckets when calcite enabled.

plugins.query.memory_limit
==========================

Version
-------
1.0

Description
-----------

You can set heap memory usage limit for the query engine. When query running, it will detected whether the heap memory usage under the limit, if not, it will terminated the current query. The default value is: 85%. Here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.memory_limit" : "80%"
	  }
	}'

Result set::

    {
      "acknowledged": true,
      "persistent": {
        "plugins": {
          "query": {
            "memory_limit": "80%"
          }
        }
      },
      "transient": {}
    }

Thread Pool Settings
====================

Version
-------
3.4

The SQL plugin is integrated with the `OpenSearch Thread Pool Settings <https://docs.opensearch.org/latest/install-and-configure/configuring-opensearch/thread-pool-settings/>`_.
There are two thread pools which can be configured on cluster setup via `settings.yml`::

    thread_pool:
      sql-worker:
        size: 30
        queue_size: 100
      sql_background_io:
        size: 30
        queue_size: 1000

The ``sql-worker`` pool corresponds to compute resources related to running queries, such as compute-heavy evaluations on result sets.
This directly maps to the number of queries that can be run concurrently.
This is the primary pool you interact with externally.
``sql_background_io`` is a low-footprint pool for IO requests the plugin makes,
and can be used to limit indirect load that SQL places on your cluster for Calcite-enabled operations.
A ``sql-worker`` thread may spawn multiple background threads.

plugins.query.executionengine.spark.session.limit
==================================================

Version
-------
2.12

Description
-----------

Each cluster can have maximum 10 sessions running in parallel by default. You can increase limit by this setting.

1. The default value is 10.
2. This setting is node scope.
3. This setting can be updated dynamically.

You can update the setting with a new value like this.

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.session.limit":200}}'
    {
      "acknowledged": true,
      "persistent": {},
      "transient": {
        "plugins": {
          "query": {
            "executionengine": {
              "spark": {
                "session": {
                  "limit": "200"
                }
              }
            }
          }
        }
      }
    }


plugins.query.executionengine.spark.refresh_job.limit
=====================================================

Version
-------
2.12

Description
-----------

Each cluster can have maximum 5 refresh job running concurrently. You can increase limit by this setting.

1. The default value is 5.
2. This setting is node scope.
3. This setting can be updated dynamically.

You can update the setting with a new value like this.

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.refresh_job.limit":200}}'
    {
      "acknowledged": true,
      "persistent": {},
      "transient": {
        "plugins": {
          "query": {
            "executionengine": {
              "spark": {
                "refresh_job": {
                  "limit": "200"
                }
              }
            }
          }
        }
      }
    }


plugins.query.datasources.limit
===============================

Version
-------
2.12

Description
-----------

Each cluster can have maximum 20 datasources. You can increase limit by this setting.

1. The default value is 20.
2. This setting is node scope.
3. This setting can be updated dynamically.

You can update the setting with a new value like this.

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.datasources.limit":25}}'
    {
      "acknowledged": true,
      "persistent": {},
      "transient": {
        "plugins": {
          "query": {
            "datasources": {
              "limit": "25"
            }
          }
        }
      }
    }


plugins.query.executionengine.spark.session_inactivity_timeout_millis
=====================================================================

Version
-------
2.12

Description
-----------

This setting determines the duration after which a session is considered stale if there has been no update. The default
timeout is 3 minutes (180,000 milliseconds).

1. Default Value: 180000 (milliseconds)
2. Scope: Node-level
3. Dynamic Update: Yes, this setting can be updated dynamically.

To change the session inactivity timeout to 10 minutes for example, use the following command:

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.session_inactivity_timeout_millis":600000}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "spark": {
                            "session_inactivity_timeout_millis": "600000"
                        }
                    }
                }
            }
        }
    }


plugins.query.executionengine.spark.auto_index_management.enabled
=================================================================

Version
-------
2.12

Description
-----------
This setting controls the automatic management of request and result indices for each data source. When enabled, it
deletes outdated index documents.

* Default State: Enabled (true)
* Purpose: Manages auto index management for request and result indices.

To disable auto index management, use the following command:

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.auto_index_management.enabled":false}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "spark": {
                            "auto_index_management": {
                                "enabled": "false"
                            }
                        }
                    }
                }
            }
        }
    }


plugins.query.executionengine.spark.auto_index_management.interval
==================================================================

Version
-------
3.10

Description
-----------
This setting controls how often the cluster manager deletes outdated request and result index documents when
plugins.query.executionengine.spark.auto_index_management.enabled is true. The first run starts one interval after the
node becomes cluster manager or a retention setting changes.

* Default Value: 24 hours
* Minimum Value: 1 second

To run it every 12 hours for example, use this command:

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.auto_index_management.interval":"12h"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "spark": {
                            "auto_index_management": {
                                "interval": "12h"
                            }
                        }
                    }
                }
            }
        }
    }


plugins.query.executionengine.spark.session.index.ttl
=====================================================

Version
-------
2.12

Description
-----------
This setting defines the time-to-live (TTL) for request indices when plugins.query.executionengine.spark.auto_index_management.enabled
is true. By default, request indices older than 14 days are deleted.

* Default Value: 30 days

To change the TTL to 60 days for example, execute the following command:

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.session.index.ttl":"60d"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "spark": {
                            "session": {
                                "index": {
                                    "ttl": "60d"
                                }
                            }
                        }
                    }
                }
            }
        }
    }


plugins.query.executionengine.spark.result.index.ttl
====================================================

Version
-------
2.12

Description
-----------
This setting specifies the TTL for result indices when plugins.query.executionengine.spark.auto_index_management.enabled
is set to true. The default setting is to delete result indices older than 60 days.

* Default Value: 60 days

To modify the TTL to 30 days for example, use this command:

SQL query::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.result.index.ttl":"30d"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "spark": {
                            "result": {
                                "index": {
                                    "ttl": "30d"
                                }
                            }
                        }
                    }
                }
            }
        }
    }

plugins.query.executionengine.async_query.enabled
=================================================

Version
-------
2.12

Description
-----------
You can disable submit async query to reject all coming requests.

1. The default value is true.
2. This setting is node scope.
3. This setting can be updated dynamically.

Request::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.async_query.enabled":"false"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "async_query": {
                            "enabled": "false"
                        }
                    }
                }
            }
        }
    }

plugins.query.executionengine.async_query.external_scheduler.enabled
=====================================================================

Version
-------
2.17

Description
-----------
This setting controls whether the external scheduler is enabled for async queries.

* Default Value: true
* Scope: Node-level
* Dynamic Update: Yes, this setting can be updated dynamically. 

To disable the external scheduler, use the following command:

Request ::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.async_query.external_scheduler.enabled":"false"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "async_query": {
                            "external_scheduler": {
                                "enabled": "false"
                            }
                        }
                    }
                }
            }
        }
    }

plugins.query.executionengine.async_query.external_scheduler.interval
=====================================================================

Version
-------
2.17

Description
-----------
This setting defines the interval at which the external scheduler applies for auto refresh queries. It optimizes Spark applications by allowing them to automatically decide whether to use the Spark scheduler or the external scheduler.

* Default Value: None (must be explicitly set)
* Format: A string representing a time duration follows Spark `CalendarInterval <https://spark.apache.org/docs/latest/api/java/org/apache/spark/unsafe/types/CalendarInterval.html>`__ format (e.g., ``10 minutes`` for 10 minutes, ``1 hour`` for 1 hour).

To modify the interval to 10 minutes for example, use this command:

Request ::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.async_query.external_scheduler.interval":"10 minutes"}}'
    {
        "acknowledged": true,
        "persistent": {},
        "transient": {
            "plugins": {
                "query": {
                    "executionengine": {
                        "async_query": {
                            "external_scheduler": {
                                "interval": "10 minutes"
                            }
                        }
                    }
                }
            }
        }
    }

plugins.query.executionengine.spark.streamingjobs.housekeeper.interval
======================================================================

Version
-------
2.13

Description
-----------
This setting specifies the interval at which the streaming job housekeeper runs to clean up streaming jobs associated with deleted and disabled data sources.
The default configuration executes this cleanup every 15 minutes.

* Default Value: 15 minutes

To modify the TTL to 30 minutes for example, use this command:

Request ::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT localhost:9200/_cluster/settings \
    ... -d '{"transient":{"plugins.query.executionengine.spark.streamingjobs.housekeeper.interval":"30m"}}'
    {
    "acknowledged": true,
    "persistent": {},
    "transient": {
        "plugins": {
            "query": {
                "executionengine": {
                    "spark": {
                        "streamingjobs": {
                            "housekeeper": {
                                "interval": "30m"
                            }
                        }
                    }
                }
            }
        }
      }
    }

plugins.query.datasources.enabled
=================================

Version
-------
2.16

Description
-----------

This setting controls whether datasources are enabled.

1. The default value is true
2. This setting is node scope
3. This setting can be updated dynamically

Update Settings Request::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT 'localhost:9200/_cluster/settings?pretty' \
    ... -d '{"transient":{"plugins.query.datasources.enabled":"false"}}'
    {
      "acknowledged": true,
      "persistent": {},
      "transient": {
        "plugins": {
          "query": {
            "datasources": {
              "enabled": "false"
            }
          }
        }
      }
    }

When Attempting to Call Data Source APIs::

    sh$ curl -sS -H 'Content-Type: application/json' -X GET 'localhost:9200/_plugins/_query/_datasources'
    {
      "status": 400,
      "error": {
        "type": "OpenSearchStatusException",
        "reason": "Invalid Request",
        "details": "plugins.query.datasources.enabled setting is false"
      }
    }

When Attempting to List Data Source::

    sh$ curl -sS -H 'Content-Type: application/json' -X POST 'localhost:9200/_plugins/_ppl' \
    ... -d '{"query":"show datasources"}'
    {
      "schema": [
        {
          "name": "DATASOURCE_NAME",
          "type": "string"
        },
        {
          "name": "CONNECTOR_TYPE",
          "type": "string"
        }
      ],
      "datarows": [],
      "total": 0,
      "size": 0
    }

To Re-enable Data Sources:::

    sh$ curl -sS -H 'Content-Type: application/json' -X PUT 'localhost:9200/_cluster/settings?pretty' \
    ... -d '{"transient":{"plugins.query.datasources.enabled":"true"}}'
    {
      "acknowledged": true,
      "persistent": {},
      "transient": {
        "plugins": {
          "query": {
            "datasources": {
              "enabled": "true"
            }
          }
        }
      }
    }

plugins.query.field_type_tolerance
==================================

Version
-------
2.19

Description
-----------

This setting controls whether preserve arrays. If this setting is set to false, then an array is reduced
to the first non array value of any level of nesting.

1. The default value is true (preserve arrays)
2. This setting is node scope
3. This setting can be updated dynamically

Querying a field containing array values will return the full array values::

    os> SELECT accounts FROM people;
    fetched rows / total rows = 1/1
    +-----------------------+
    | accounts              |
    +-----------------------+
    | [{'id': 1},{'id': 2}] |
    +-----------------------+

Disable field type tolerance::

    >> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	    "transient" : {
	      "plugins.query.field_type_tolerance" : false
	    }
	  }'

When field type tolerance is disabled, arrays are collapsed to the first non array value::

    os> SELECT accounts FROM people;
    fetched rows / total rows = 1/1
    +-----------+
    | accounts  |
    +-----------+
    | {'id': 1} |
    +-----------+

Reenable field type tolerance::

    >> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	    "transient" : {
	      "plugins.query.field_type_tolerance" : true
	    }
	  }'

Limitations:
------------
OpenSearch does not natively support the ARRAY data type but does allow multi-value fields implicitly. The
SQL/PPL plugin adheres strictly to the data type semantics defined in index mappings. When parsing OpenSearch
responses, it expects data to match the declared type and does not account for data in array format. If the
plugins.query.field_type_tolerance setting is enabled, the SQL/PPL plugin will handle array datasets by returning
scalar data types, allowing basic queries (e.g., SELECT * FROM tbl WHERE condition). However, using multi-value
fields in expressions or functions will result in exceptions. If this setting is disabled or absent, only the
first element of an array is returned, preserving the default behavior.

plugins.query.flat_object.max_depth
===================================

Version
-------
3.10

Description
-----------

A ``flat_object`` field is read as a struct keyed by the dotted path of each leaf. This setting is how many levels of objects are descended to reach a leaf. Past it, the object that would have been descended into is kept as one leaf under the path reached so far, holding its own JSON; nothing is dropped.

1. The default value is 20, the default of the index setting ``index.mapping.depth.limit``, so a flat_object is read as deeply as a mapped object is allowed.
2. This setting is node scope.
3. This setting can be updated dynamically.

Raise it if a flat_object holds leaves deeper than the default. Here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.query.flat_object.max_depth" : 30
	  }
	}'

plugins.calcite.enabled
=======================

Version
-------
3.0

Description
-----------

You can enable Calcite as new query optimizer and execution engine to all coming requests.

1. The default value is false in 3.0, 3.1 and 3.2.
2. The default value is true since 3.3.0.
3. This setting is node scope.
4. This setting can be updated dynamically.

Check `introduce v3 engine <../../../dev/intro-v3-engine.md>`_ for more details.
Check `join doc <../../ppl/cmd/join.rst>`_ for example.

plugins.calcite.fallback.allowed
================================

Version
-------
3.1

Description
-----------

If Calcite is enabled, you can use this setting to decide whether to allow fallback to v2 engine for some queries which are not supported by v3 engine.

1. The default value is false since 3.2.0.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.calcite.pushdown.enabled
================================

Version
-------
3.1

Description
-----------

If Calcite is enabled, you can use this setting to decide whether to enable the operator pushdown optimization for v3 engine.

1. The default value is true since 3.0.0.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.calcite.pushdown.rowcount.estimation.factor
===================================================

Version
-------
3.1

Description
-----------

If Calcite pushdown optimization is enabled, this setting is used to estimate the row count of the query plan. The value is a factor to multiply the row count of the table scan to get the estimated row count.

1. The default value is 0.9 since 3.1.0.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.calcite.all_join_types.allowed
======================================

Version
-------
3.3

Description
-----------

Join types ``inner``, ``left``, ``outer`` (alias of ``left``), ``semi`` and ``anti`` are supported by default. ``right``, ``full``, ``cross`` are performance sensitive join types which are disabled by default. Set config ``plugins.calcite.all_join_types.allowed = true`` to enable.

1. The default value is false since 3.3.0.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.calcite.planner.rule_call_limit
=======================================

Version
-------
3.10

Description
-----------

The maximum number of planner rule calls while optimizing one query. It stops planner rules that don't converge from running until the node runs out of memory. What happens when a query reaches the limit is set by ``plugins.calcite.planner.rule_call_limit_enforcement``. Most queries use under a few thousand rule calls; queries with many joins can use more.

1. The default value is 100000. ``0`` disables the limit.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.calcite.planner.rule_call_limit_enforcement
===================================================

Version
-------
3.10

Description
-----------

What happens when a query reaches ``plugins.calcite.planner.rule_call_limit``:

- ``truncate``: stop optimizing and run the cheapest plan found so far. The query returns the same results, though the plan may be less efficient. If no complete plan was found yet, the query fails with a rule call limit error.
- ``reject``: fail the query with a 400 error that names the limit.

1. The default value is ``truncate``.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.query.planning.mode
===========================

Version
-------
3.10

Description
-----------

Controls the per-query planning budget. Every query carries a budget that planning code checks as it works.

- ``off``: nothing is checked.
- ``log_only``: a query that is cancelled, or that runs past ``plugins.ppl.query.timeout``, stops. A query that goes over ``plugins.query.planning.timeout_ms`` or ``plugins.query.planning.max_allocated_bytes`` is logged once at WARN and keeps running.
- ``enforce``: a query that goes over a planning limit fails with a 429 error that names the limit. A query that runs past ``plugins.ppl.query.timeout`` fails with a 408 error.

A query that fails for any of these reasons is not retried on the legacy engine, even when ``plugins.calcite.fallback.allowed`` is true.

1. The default value is ``log_only``.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.query.planning.timeout_ms
=================================

Version
-------
3.10

Description
-----------

The wall time in milliseconds one query may spend, counted from when its planning starts. What happens at the limit is set by ``plugins.query.planning.mode``.

1. The default value is ``0``, which means no limit.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.query.planning.max_allocated_bytes
==========================================

Version
-------
3.10

Description
-----------

The number of bytes one query may allocate on its threads. The count includes memory that is freed again, so it caps the work a query does, not the heap it holds. What happens at the limit is set by ``plugins.query.planning.mode``.

1. The default value is ``0``, which means no limit.
2. This setting is node scope.
3. This setting can be updated dynamically.

plugins.ppl.regex.match.limit
=============================

Version
-------
3.10

Description
-----------

The PPL ``parse`` and ``rex`` commands evaluate a user-supplied regular expression against each row with ``java.util.regex``. Some pattern and input combinations cause catastrophic backtracking, where a single match does an enormous amount of work and ties up a worker thread, since neither the resource circuit breaker nor the query timeout can stop a match in progress. This setting bounds that work: it caps the total number of characters a single match may read and aborts the match with a client-side error once the cap is exceeded.

1. The default value is 100000, matching the ``match_limit`` default used by Splunk ``rex`` and PCRE2.
2. The cap is an absolute count for the whole match, not scaled by input length, so it cannot be evaded by shrinking the input.
3. This setting is node scope.
4. This setting can be updated dynamically.
5. Non-positive values are ignored so the guard cannot be disabled by misconfiguration.

Legitimate matches read each character a small constant number of times and are unaffected. Raise it only if a legitimately heavy pattern needs more headroom. Here is an example::

	>> curl -H 'Content-Type: application/json' -X PUT localhost:9200/_plugins/_query/settings -d '{
	  "transient" : {
	    "plugins.ppl.regex.match.limit" : 200000
	  }
	}'
