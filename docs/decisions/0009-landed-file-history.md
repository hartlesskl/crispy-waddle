# 0009. A named incremental model keeps files that landing no longer holds

- **Date:** 2027-01-01
- **Status:** accepted
- **Changes:** the ban on incremental models in decision 4 of [ADR 0006](0006-fabric-lakehouse-retarget.md), which now has named exceptions. The ban on ephemeral models stays.
- **Reversibility:** costly once landing holds one file at a time. The history table is then the only table that holds the earlier files, so they must be landed again before the model can go.

## Context

The template's loader keeps every file in landing and replaces one file at a time. Other ways to
load do not. A Fabric pipeline or notebook is simplest when it overwrites its table on each run, so
landing then holds only the latest file. Every model was a full rebuild, so the earlier files would
vanish from every layer on the next build.

ADR 0006 banned incremental models because dbt-duckdb and dbt-fabricspark implement the strategies
differently. That difference is real, and a shim is how this project handles one.

## Evidence

| Finding | Result |
|---------|--------|
| Strategies of dbt-fabricspark 1.12.2 | Read from its source: `append`, `merge`, `insert_overwrite` and `microbatch`. There is no `delete+insert` |
| Strategies of dbt-duckdb | `delete+insert` is there, and `insert_overwrite` is not, so no one strategy name replaces a file on both engines |
| DuckDB | A convention test makes landing hold one file at a time: files build up, a file loaded again is replaced even when it has fewer rows, and a full refresh and an empty landing table change nothing |
| Spark | The same steps passed on 2027-01-01 with dbt-fabricspark 1.12.2 writing to a local Spark 4.1.1 with Delta 4.1.0, with schema-enabled (three-part) names. It was a manual run and is not part of the gate |
| Fabric | The live check below passed on 2027-01-01 on a Fabric Lakehouse: after a second file overwrote landing, the history held both files with their full row counts. Loading a file again has not been run there |

## Decision

1. **A history model sits between landing and the entity's bronze model.** It copies the landed
   text and replaces rows by `_source_file`. The entity's bronze model reads it and stays a full
   rebuild, because its duplicate rule compares rows across files.
2. **The strategy comes from a shim.** `starter.replace_by_key_config` gives `delete+insert` with a
   `unique_key` on DuckDB, and `insert_overwrite` with `partition_by` on Fabric. `merge` was not
   chosen because it never removes a row, so a file delivered again with fewer rows would keep its
   old ones.
3. **`full_refresh: false` is required.** A rebuild from landing would lose every file that landing
   no longer holds.
4. **Each incremental model is named.** `ALLOWED_INCREMENTAL` in
   `tests/conventions/test_fabric_compile.py` lists them, and the check also requires
   `full_refresh: false` and, for Fabric, `insert_overwrite` with `partition_by`. Without the
   partition, that strategy replaces the whole table.

## Consequences

- The loader and the demo work as before. When landing holds every file, the history is a copy of
  it, which costs the space of one more copy of the text.
- Deleting a file from landing no longer removes it from the later layers. Delete its rows from the
  history table too.
- Dropping the `bronze` schema drops the history. `demo` does that on DuckDB, and `demo --target
  fabric --clean` does it on Fabric. Keep the source files, so they can be landed again.
- dbt must finish with one file before the next one overwrites landing.

### Live check

- `history-keeps-files`: on a Fabric Lakehouse, build with one file in landing, overwrite landing
  with a second file and build again. The history then holds both files with their landed counts
  (passed 2027-01-01).
