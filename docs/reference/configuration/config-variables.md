---
description: OndatraSQL loads runtime variables from the config/variables/ directory. Define pipeline configuration as SQL across constant, global, and per-model scopes.
draft: false
title: variables/
weight: 7
---
**Variables: runtime configuration loaded from `config/variables/`**

**Phase:** Post-catalog | **Order:** 6 | **Required:** No

Variables define pipeline configuration as SQL. Access via `getvariable('name')` in SQL.

## Directory Structure

| File | Scope | When Loaded |
|---|---|---|
| `config/variables/constants.sql` | Constants | Once at session init |
| `config/variables/global.sql` | Global | Once at session init (can use subqueries) |
| `config/variables/local.sql` | Per-model | Before each model's warning validation step |

## Constants

```sql
SET VARIABLE default_currency = 'SEK';
SET VARIABLE vat_rate = 0.25;
SET VARIABLE alert_amount_threshold = 1000000;
```

## Global

```sql
SET VARIABLE total_models = (
    SELECT COUNT(DISTINCT commit_extra_info->>'model')
    FROM snapshots()
    WHERE commit_extra_info->>'model' IS NOT NULL
);
```

## Per-Model

```sql
-- current_model is set by the runtime before this file loads
-- temp.main.ondatra_model_commits is the session's cached copy of this
-- catalog's snapshots() (model = lowercased commit_extra_info->>'model').
-- Reading snapshots() here instead re-reads the whole snapshot history from
-- the catalog database once per model.
SET VARIABLE prev_model_snapshot = COALESCE(
  (SELECT snapshot_id FROM (
    SELECT snapshot_id, ROW_NUMBER() OVER (ORDER BY snapshot_id DESC) AS rn
    FROM temp.main.ondatra_model_commits
    WHERE model = LOWER(getvariable('current_model'))
  ) WHERE rn = 2), 0);
```

## Built-in Variables

| Variable | Description |
|---|---|
| `ondatra_run_time` | Run start time (UTC) |
| `ondatra_load_id` | Unique run identifier |
| `curr_snapshot` | Current DuckLake snapshot ID |
| `prev_snapshot` | Previous snapshot ID (for CDC) |
| `dag_start_snapshot` | Snapshot at DAG start |
| `current_model` | Target name of the current model (set per-model) |

## Commit history per model

`local.sql` runs once per model, so a `snapshots()` scan in it reads the
catalog's whole snapshot history once per model. With a Postgres catalog that
is network traffic proportional to models × history. When `local.sql`
mentions `ondatra_model_commits`, the runtime refreshes the temp view
`temp.main.ondatra_model_commits` before the file runs: the active catalog's
`snapshots()` rows (`snapshot_id`, `snapshot_time`, `author`,
`commit_message`, `commit_extra_info`) plus `model`, the lowercased
`commit_extra_info->>'model'`. The session loads the history once and then
fetches only newer snapshots.

For DuckDB variable syntax, see the [DuckDB variable documentation](https://duckdb.org/docs/stable/sql/statements/set_variable).
