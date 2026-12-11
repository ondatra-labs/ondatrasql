// OndatraSQL - A data pipeline runtime for DuckDB and DuckLake
// Copyright (C) 2026 Marcus Hernandez
// Licensed under the GNU AGPL v3 - see LICENSE file

package duckdb

// SetProdAliasForTest sets the prodAlias field for testing sandbox code paths.
func (s *Session) SetProdAliasForTest(alias string) {
	s.prodAlias = alias
}

// CommitCacheDirectForTest reports whether alias's commit cache reads the
// DuckLake metadata tables directly (true) or falls back to snapshots().
// The second result is false until the cache has been refreshed once.
func (s *Session) CommitCacheDirectForTest(alias string) (direct, probed bool) {
	s.commits.mu.Lock()
	defer s.commits.mu.Unlock()
	c := s.commits.byName[alias]
	if c == nil {
		return false, false
	}
	return c.direct, c.probed
}

// ForceCommitCacheFallbackForTest makes alias's commit cache use the
// snapshots() fallback from its next refresh on.
func (s *Session) ForceCommitCacheFallbackForTest(alias string) error {
	s.commits.mu.Lock()
	defer s.commits.mu.Unlock()
	c, err := s.commitCacheLocked(alias)
	if err != nil {
		return err
	}
	c.probed, c.direct = true, false
	return nil
}
