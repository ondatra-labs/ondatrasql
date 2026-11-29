-- MERGE INTO for upsert operations
-- Args: target, source, quoted key, quoted key, SET clause
--
-- NOTE: Uses IS NOT DISTINCT FROM (not =) so that NULL = NULL is TRUE for the
-- merge match. With plain `=`, NULL keys would never match each other and the
-- merge would silently duplicate NULL-keyed rows on every run (Bug 22). Users
-- who want to enforce no-NULL keys should add @constraint: <key> NOT NULL.
--
-- NOTE: INSERT * binds by POSITION. A source whose column order differs from
-- the existing target's (a column added by schema evolution, which DuckLake
-- appends at the end, but placed mid-select in the model) then fails or, with
-- compatible types, silently writes values into the wrong columns
-- (INFRA-1613). INSERT BY NAME matches each source column to the target column
-- of the same name, as the backfill path's INSERT ... BY NAME does. The
-- WHEN MATCHED SET clause is already per-column (`col = source.col`), so it
-- binds by name; DuckDB's `UPDATE SET *` would bind by position like INSERT *.
-- `INSERT BY NAME` is the form the 2.0 grammar documents (INSERT | INSERT BY
-- NAME | INSERT VALUES (...)); a trailing `*` is accepted but undocumented.
MERGE INTO %s AS target
USING %s AS source
ON (target.%s IS NOT DISTINCT FROM source.%s)
WHEN MATCHED THEN UPDATE %s
WHEN NOT MATCHED THEN INSERT BY NAME
