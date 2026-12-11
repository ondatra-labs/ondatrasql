// OndatraSQL - A data pipeline runtime for DuckDB and DuckLake
// Copyright (C) 2026 Marcus Hernandez
// Licensed under the GNU AGPL v3 - see LICENSE file

package duckdb

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ModelCommitsView is the temp view over the commit cache of the catalog a
// per-model variables file (config/variables/local.sql) runs against. It has
// the columns of snapshots() that ondatrasql reads (snapshot_id,
// snapshot_time, author, commit_message, commit_extra_info) plus model, the
// lowercased commit_extra_info->>'model'. LoadPerModelVars refreshes it
// before the file runs.
const ModelCommitsView = "ondatra_model_commits"

// commitCache mirrors a DuckLake catalog's snapshots() in a temp table so
// that per-model lookups ("latest commit of model X") do not re-read the
// whole snapshot history from the metadata database each time.
//
// Why: snapshots() reads ducklake_snapshot LEFT JOIN ducklake_snapshot_changes
// in full on every call, and a filter on commit_extra_info->>'model' cannot be
// pushed down to the metadata backend. With a Postgres catalog the runner
// called it several times per model, which moved the whole history (150 MB
// for 43k snapshots) over the network thousands of times a day.
//
// The cache loads the history once and then appends only snapshots newer
// than the highest one it holds, reading the metadata tables directly with
// constant snapshot_id bounds that the postgres and sqlite scanners push down.
// Snapshot expiry is detected by comparing the cached row count against the
// metadata table's count up to the same id; a mismatch reloads the cache.
// Catalogs the direct read cannot serve (branch-aware metadata, a missing
// __ducklake_metadata_<alias> database, any read error) fall back to
// re-reading snapshots() on every refresh, which is what the lookups cost
// before the cache existed.
//
// The cached range lives only in the temp table (its max snapshot_id), never
// in Go: a refresh inside BEGIN ... ROLLBACK rolls the table back, and the
// next refresh then fetches that range again.
type commitCache struct {
	table  string // temp table holding the cached rows
	probed bool   // whether direct has been decided
	direct bool   // read the metadata tables directly
}

type commitCaches struct {
	mu     sync.Mutex
	byName map[string]*commitCache
}

// commitCacheTable returns the temp table name for alias.
func commitCacheTable(alias string) string {
	return "ondatra_commits_" + sanitizeSchemaAlias(alias)
}

// RefreshModelCommits brings the commit cache of the DuckLake catalog alias
// up to the catalog's current snapshot and returns the (unqualified) temp
// table name together with that snapshot id. Lookups must filter
// snapshot_id <= the returned id: the cache can hold snapshots newer than
// what a transaction opened earlier sees.
func (s *Session) RefreshModelCommits(alias string) (string, int64, error) {
	s.commits.mu.Lock()
	defer s.commits.mu.Unlock()
	c, err := s.commitCacheLocked(alias)
	if err != nil {
		return "", 0, err
	}

	cur, err := s.currentSnapshotOf(alias)
	if err != nil {
		return "", 0, err
	}

	if !c.probed {
		c.direct = s.metadataReadable(alias)
		c.probed = true
	}
	if c.direct {
		// An error here is returned, not turned into a switch to the
		// snapshots() fallback: a passing network error must not silently
		// bring back the full scans for the rest of the run.
		if err := s.refreshCommitsDirect(alias, c, cur); err != nil {
			return "", 0, fmt.Errorf("refresh commit cache for %s: %w", alias, err)
		}
		return c.table, cur, nil
	}
	if err := s.refreshCommitsViaSnapshots(alias, c); err != nil {
		return "", 0, err
	}
	return c.table, cur, nil
}

// commitCacheLocked returns alias's cache, creating its temp table on first
// use. Caller holds s.commits.mu.
func (s *Session) commitCacheLocked(alias string) (*commitCache, error) {
	if s.commits.byName == nil {
		s.commits.byName = make(map[string]*commitCache)
	}
	if c := s.commits.byName[alias]; c != nil {
		return c, nil
	}
	c := &commitCache{table: commitCacheTable(alias)}
	if err := s.Exec(fmt.Sprintf(`CREATE OR REPLACE TEMP TABLE %s (
		snapshot_id BIGINT,
		snapshot_time TIMESTAMP WITH TIME ZONE,
		author VARCHAR,
		commit_message VARCHAR,
		commit_extra_info VARCHAR,
		model VARCHAR)`, c.table)); err != nil {
		return nil, fmt.Errorf("create commit cache for %s: %w", alias, err)
	}
	s.commits.byName[alias] = c
	return c, nil
}

// currentSnapshotOf returns the id of alias's current snapshot.
func (s *Session) currentSnapshotOf(alias string) (int64, error) {
	v, err := s.QueryValue(fmt.Sprintf("SELECT COALESCE((SELECT id FROM %s.current_snapshot()), 0)", QuoteIdentifier(alias)))
	if err != nil {
		return 0, fmt.Errorf("current snapshot of %s: %w", alias, err)
	}
	id, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse current snapshot %q of %s: %w", v, alias, err)
	}
	return id, nil
}

// metadataReadable reports whether alias's metadata database is attached
// with the unbranched DuckLake snapshot layout the direct read assumes. The
// __ducklake_metadata_<alias> databases are internal, so duckdb_columns()
// does not list them; DESCRIBE reads only the backend's table definition.
func (s *Session) metadataReadable(alias string) bool {
	meta := "__ducklake_metadata_" + sanitizeSchemaAlias(alias)
	need := map[string][]string{
		"ducklake_snapshot":         {"snapshot_id", "snapshot_time"},
		"ducklake_snapshot_changes": {"snapshot_id", "author", "commit_message", "commit_extra_info"},
	}
	for table, cols := range need {
		names, err := s.QueryRows(fmt.Sprintf("SELECT column_name FROM (DESCRIBE %s.%s)", meta, table))
		if err != nil {
			return false
		}
		have := make(map[string]bool, len(names))
		for _, n := range names {
			have[strings.TrimSpace(n)] = true
		}
		if have["branch_id"] {
			return false
		}
		for _, c := range cols {
			if !have[c] {
				return false
			}
		}
	}
	return true
}

// refreshCommitsDirect appends snapshots (cached max, cur] from the metadata
// tables, reloading from scratch when snapshots the cache holds have expired.
func (s *Session) refreshCommitsDirect(alias string, c *commitCache, cur int64) error {
	meta := "__ducklake_metadata_" + sanitizeSchemaAlias(alias)

	rows, err := s.QueryRowsMap(fmt.Sprintf(
		"SELECT COALESCE(max(snapshot_id), -1) AS max_id, count(*) AS n FROM temp.main.%s", c.table))
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return fmt.Errorf("read commit cache bounds: %d rows", len(rows))
	}
	maxID, err := strconv.ParseInt(strings.TrimSpace(rows[0]["max_id"]), 10, 64)
	if err != nil {
		return fmt.Errorf("parse commit cache max %q: %w", rows[0]["max_id"], err)
	}

	if maxID >= 0 {
		// Expiry deletes ducklake_snapshot rows; the cache holds exactly the
		// snapshots <= maxID that existed when it read them, so equal counts
		// mean nothing it holds has gone. Only snapshot_id crosses the
		// network here.
		live, err := s.QueryValue(fmt.Sprintf(
			"SELECT count(*) FROM %s.ducklake_snapshot WHERE snapshot_id <= %d", meta, maxID))
		if err != nil {
			return err
		}
		if strings.TrimSpace(live) != strings.TrimSpace(rows[0]["n"]) {
			if err := s.Exec(fmt.Sprintf("DELETE FROM temp.main.%s", c.table)); err != nil {
				return err
			}
			maxID = -1
		}
	}
	if cur <= maxID {
		return nil
	}

	// Constant bounds on both sides of the join so each scan gets them
	// pushed down; the LEFT JOIN from ducklake_snapshot matches snapshots().
	return s.Exec(fmt.Sprintf(`INSERT INTO temp.main.%[1]s
		SELECT s.snapshot_id, s.snapshot_time, c.author, c.commit_message, c.commit_extra_info,
		       LOWER(c.commit_extra_info->>'model')
		FROM (SELECT snapshot_id, snapshot_time FROM %[2]s.ducklake_snapshot
		      WHERE snapshot_id > %[3]d AND snapshot_id <= %[4]d) s
		LEFT JOIN (SELECT snapshot_id, author, commit_message, commit_extra_info
		           FROM %[2]s.ducklake_snapshot_changes
		           WHERE snapshot_id > %[3]d AND snapshot_id <= %[4]d) c
		USING (snapshot_id)`, c.table, meta, maxID, cur))
}

// refreshCommitsViaSnapshots reloads the cache from snapshots(). It reloads
// on every call: snapshot expiry does not move the current snapshot, and
// snapshots() offers no cheaper way to see it, so this path costs what the
// per-lookup snapshots() scans it replaces cost.
func (s *Session) refreshCommitsViaSnapshots(alias string, c *commitCache) error {
	if err := s.Exec(fmt.Sprintf("DELETE FROM temp.main.%s", c.table)); err != nil {
		return fmt.Errorf("reset commit cache for %s: %w", alias, err)
	}
	err := s.Exec(fmt.Sprintf(`INSERT INTO temp.main.%s
		SELECT snapshot_id, snapshot_time, author, commit_message, commit_extra_info::VARCHAR,
		       LOWER(commit_extra_info->>'model')
		FROM %s.snapshots()`, c.table, QuoteIdentifier(alias)))
	if err != nil {
		return fmt.Errorf("load commit cache for %s from snapshots(): %w", alias, err)
	}
	return nil
}

// LatestModelCommit returns the latest snapshot of alias that committed
// model (case-insensitive), as the value of column (snapshot_id or
// snapshot_time::VARCHAR). Empty when the model has never been committed.
func (s *Session) LatestModelCommit(alias, model, column string) (string, error) {
	table, cur, err := s.RefreshModelCommits(alias)
	if err != nil {
		return "", err
	}
	return s.QueryValue(fmt.Sprintf(`SELECT %s FROM temp.main.%s
		WHERE model = LOWER('%s') AND snapshot_id <= %d
		ORDER BY snapshot_id DESC LIMIT 1`, column, table, EscapeSQL(model), cur))
}

// exposeModelCommits refreshes alias's commit cache and points the temp view
// ModelCommitsView at it.
func (s *Session) exposeModelCommits(alias string) error {
	if alias == "" {
		alias = s.CatalogAlias()
	}
	table, cur, err := s.RefreshModelCommits(alias)
	if err != nil {
		return err
	}
	return s.Exec(fmt.Sprintf(
		"CREATE OR REPLACE TEMP VIEW %s AS SELECT * FROM temp.main.%s WHERE snapshot_id <= %d",
		ModelCommitsView, table, cur))
}
