{#-
  Incremental shim: the config that makes a model replace whole groups of rows by one key.

  replace_by_key_config(key_column)
      Returns the incremental configs, as a dict, for a model that keeps what it already holds and
      replaces every row that shares a `key_column` value with the incoming rows. A key that is
      not in the incoming rows is left alone. Use it as
      `config(materialized='incremental', **starter.replace_by_key_config('_source_file'))`.

  The engines need different strategies for the same result:

  - DuckDB: `delete+insert` with the column as `unique_key`. dbt deletes the incoming keys and
    inserts the incoming rows in one transaction. The key may repeat, so it is a group key here.
  - Fabric Spark: `insert_overwrite` with the column as `partition_by`. dbt-fabricspark 1.12 has
    no `delete+insert`. It sets `spark.sql.sources.partitionOverwriteMode` to DYNAMIC, so Delta
    replaces only the partitions in the incoming rows, in one commit. Without `partition_by` the
    same strategy replaces the whole table, which is why the two configs are only given together.
    `merge` is not used: it updates and adds rows but never removes one, so a file delivered
    again with fewer rows would leave its old rows behind.

  The column becomes a partition column on Fabric, so it must have few values, each with many
  rows: a file name or a month, never a row id.

  Same three parts as the other shims: a public dispatcher, a raising `default__`, and an explicit
  `duckdb__` and `fabricspark__` body. Each body returns a dict, not SQL.
-#}

{% macro replace_by_key_config(key_column) %}
  {{- return(adapter.dispatch('replace_by_key_config', 'starter')(key_column)) -}}
{% endmacro %}

{% macro default__replace_by_key_config(key_column) %}
  {{- exceptions.raise_compiler_error('starter.replace_by_key_config is not implemented for target type ' ~ target.type) -}}
{% endmacro %}

{% macro duckdb__replace_by_key_config(key_column) %}
  {{- return({'incremental_strategy': 'delete+insert', 'unique_key': key_column}) -}}
{% endmacro %}

{% macro fabricspark__replace_by_key_config(key_column) %}
  {{- return({'incremental_strategy': 'insert_overwrite', 'partition_by': key_column}) -}}
{% endmacro %}
