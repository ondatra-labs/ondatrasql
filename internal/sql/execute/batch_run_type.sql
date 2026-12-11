-- Batch query for run_type decisions (dependency-aware)
-- Computes run_type for ALL models in one query instead of N individual queries
-- Args: 1) VALUES list like ('t1','h1','k1',f1,'c1'),('t2','h2','k2',f2,'c2')
--       2) the session's commit cache table (snapshots() mirrored, see
--          internal/duckdb/commits.go), 3) the current snapshot id
-- Logic: table kind uses dependency tracking to skip when nothing changed
-- current_config_hash is compared separately from current_hash so a config
-- edit reports 'config changed' instead of being blamed on the model SQL.
WITH model_input AS (
    SELECT * FROM (VALUES %s) AS t(target, current_hash, kind, is_fetch, current_config_hash)
),
-- Get ALL latest commits in one scan (instead of N individual lookups)
latest_commits AS (
    SELECT
        commit_extra_info->>'model' AS model,
        commit_extra_info->>'sql_hash' AS prev_hash,
        commit_extra_info->>'config_hash' AS prev_config_hash,
        -- Set when the last run kept the target's rows instead of rebuilding
        -- from an empty result; the rebuild is still owed.
        COALESCE(TRY_CAST(commit_extra_info->>'rebuild_pending' AS BOOLEAN), false) AS rebuild_pending,
        commit_extra_info->>'depends' AS depends_raw,
        snapshot_id,
        -- Partition on lowercased model so case-variant commits are deduped
        -- to a single row (matches the case-insensitive lookup story).
        ROW_NUMBER() OVER (PARTITION BY LOWER(commit_extra_info->>'model')
                          ORDER BY snapshot_id DESC) AS rn
    FROM temp.main.%s
    WHERE commit_extra_info->>'model' IS NOT NULL
      AND snapshot_id <= %d
),
model_status AS (
    SELECT
        m.target,
        m.current_hash,
        m.kind,
        m.is_fetch,
        m.current_config_hash,
        COALESCE(lc.prev_hash, '') AS prev_hash,
        COALESCE(lc.prev_config_hash, '') AS prev_config_hash,
        -- Commits written before config_hash existed have no such key at all,
        -- which `->>` reports as NULL (an empty value comes back as ''). That
        -- distinguishes a pre-upgrade commit from a model that simply uses no
        -- config, so the one-time rebuild can name itself instead of posing
        -- as an ordinary "sql changed".
        lc.prev_config_hash IS NULL AS prev_config_hash_missing,
        COALESCE(lc.rebuild_pending, false) AS rebuild_pending,
        lc.depends_raw,
        TRY_CAST(lc.depends_raw AS VARCHAR[]) AS depends_array,
        CASE
            WHEN lc.depends_raw IS NOT NULL AND TRY_CAST(lc.depends_raw AS VARCHAR[]) IS NULL THEN true
            ELSE false
        END AS depends_invalid,
        lc.snapshot_id AS model_snapshot_id
    FROM model_input m
    LEFT JOIN latest_commits lc ON LOWER(lc.model) = LOWER(m.target) AND lc.rn = 1
),
-- Unnest table dependencies for models with valid depends arrays
table_deps AS (
    SELECT DISTINCT
        ms.target,
        UNNEST(ms.depends_array) AS dep
    FROM model_status ms
    WHERE ms.kind = 'table'
      AND ms.depends_array IS NOT NULL
      AND len(ms.depends_array) > 0
),
-- Check each dependency's latest snapshot against the model's snapshot
dep_status AS (
    SELECT
        td.target,
        td.dep,
        CASE
            WHEN lc.snapshot_id IS NULL THEN 'unverifiable'
            WHEN lc.snapshot_id > ms.model_snapshot_id THEN 'changed'
            ELSE 'unchanged'
        END AS status
    FROM table_deps td
    JOIN model_status ms ON LOWER(ms.target) = LOWER(td.target)
    LEFT JOIN latest_commits lc ON LOWER(lc.model) = LOWER(td.dep) AND lc.rn = 1
),
-- Summarize dependency status per table model
table_dep_summary AS (
    SELECT
        target,
        COUNT(*) AS dep_count,
        COUNT(*) FILTER (WHERE status = 'unverifiable') AS unverifiable_dep_count,
        COUNT(*) FILTER (WHERE status = 'changed') AS changed_dep_count,
        MIN(CASE WHEN status = 'changed' THEN dep END) AS first_changed_dep,
        MIN(CASE WHEN status = 'unverifiable' THEN dep END) AS first_unverifiable_dep
    FROM dep_status
    GROUP BY target
)
SELECT
    ms.target,
    ms.current_hash,
    ms.kind,
    ms.prev_hash,
    CASE
        -- Non-table kinds: standard logic
        WHEN ms.kind != 'table' AND ms.prev_hash = '' THEN 'backfill'
        WHEN ms.kind != 'table' AND ms.rebuild_pending THEN 'backfill'
        WHEN ms.kind != 'table' AND ms.prev_hash != ms.current_hash AND ms.prev_config_hash_missing THEN 'backfill'
        WHEN ms.kind != 'table' AND ms.prev_hash != ms.current_hash THEN 'backfill'
        WHEN ms.kind != 'table' AND ms.prev_config_hash != ms.current_config_hash THEN 'backfill'
        WHEN ms.kind != 'table' THEN 'incremental'
        -- Table kind: dependency-aware skip logic
        WHEN ms.prev_hash = '' THEN 'backfill'
        WHEN ms.rebuild_pending THEN 'backfill'
        WHEN ms.prev_hash != ms.current_hash AND ms.prev_config_hash_missing THEN 'backfill'
        WHEN ms.prev_hash != ms.current_hash THEN 'backfill'
        WHEN ms.prev_config_hash != ms.current_config_hash THEN 'backfill'
        -- @kind: table @fetch pulls from external APIs whose state isn't
        -- visible to the runtime — never skip, always do a full re-fetch.
        WHEN ms.is_fetch THEN 'full'
        WHEN ms.depends_raw IS NULL THEN 'full'
        WHEN ms.depends_invalid THEN 'full'
        WHEN tds.dep_count IS NULL OR tds.dep_count = 0 THEN 'skip'
        WHEN tds.unverifiable_dep_count > 0 THEN 'full'
        WHEN tds.changed_dep_count > 0 THEN 'full'
        ELSE 'skip'
    END AS run_type,
    CASE
        -- Non-table kinds
        WHEN ms.kind != 'table' AND ms.prev_hash = '' THEN 'first run'
        WHEN ms.kind != 'table' AND ms.rebuild_pending THEN 'rebuild pending'
        WHEN ms.kind != 'table' AND ms.prev_hash != ms.current_hash AND ms.prev_config_hash_missing THEN 'hash format changed (upgrade)'
        WHEN ms.kind != 'table' AND ms.prev_hash != ms.current_hash THEN 'sql changed'
        WHEN ms.kind != 'table' AND ms.prev_config_hash != ms.current_config_hash THEN 'config changed'
        -- For incremental kinds (append/merge/scd2/tracked) the SQL being
        -- unchanged doesn't mean nothing happens — the model still runs
        -- to ingest new source rows. (Bug 15)
        WHEN ms.kind != 'table' THEN 'incremental run'
        -- Table kind
        WHEN ms.prev_hash = '' THEN 'first run'
        WHEN ms.rebuild_pending THEN 'rebuild pending'
        WHEN ms.prev_hash != ms.current_hash AND ms.prev_config_hash_missing THEN 'hash format changed (upgrade)'
        WHEN ms.prev_hash != ms.current_hash THEN 'sql changed'
        WHEN ms.prev_config_hash != ms.current_config_hash THEN 'config changed'
        WHEN ms.is_fetch THEN 'fetch source'
        WHEN ms.depends_raw IS NULL THEN 'missing depends metadata'
        WHEN ms.depends_invalid THEN 'invalid depends metadata'
        WHEN tds.dep_count IS NULL OR tds.dep_count = 0 THEN 'no dependencies'
        WHEN tds.unverifiable_dep_count > 0 THEN 'unverifiable dep: ' || tds.first_unverifiable_dep
        WHEN tds.changed_dep_count > 0 THEN 'dep changed: ' || tds.first_changed_dep
        ELSE 'deps unchanged'
    END AS run_reason
FROM model_status ms
LEFT JOIN table_dep_summary tds ON tds.target = ms.target
